"""Killable process isolation for non-main worker handler callbacks."""

from __future__ import annotations

import math
import os
import time
from typing import Any, Callable

from quality.worker_sender import (
    FrameError,
    FrameReader,
    SenderSignatureError,
    _close_owned,
    _leader_exited_without_reap,
    _refund_unstarted_send,
    close_extra_fds,
    defer_sigalrm,
    extract_frame,
    prepare_sender_call,
    run_prepared_sender_in_process,
    terminate_process_group,
    write_frame,
)


def _reap_after_result(pid: int, timeout: float = 0.05) -> bool:
    _leader_exited_without_reap(pid, max(0.05, timeout))
    return terminate_process_group(pid)


class _NoSqlite:
    def __getattr__(self, name: str) -> Any:
        raise RuntimeError("worker handler child cannot access SQLite directly")


class _HandlerRpc:
    def __init__(self, read_fd: int, write_fd: int) -> None:
        self._reader = FrameReader(read_fd)
        self._write_fd = write_fd
        self._next_id = 1

    def call(self, method: str, **kwargs: Any) -> Any:
        request_id = self._next_id
        self._next_id += 1
        write_frame(self._write_fd, ("request", request_id, method, kwargs))
        reader = self._reader
        while True:
            frame = reader.read_frame(deadline=None)
            if (
                frame[0] != "response"
                or len(frame) != 4
                or frame[1] != request_id
            ):
                raise RuntimeError("invalid handler RPC response")
            if not frame[2]:
                raise RuntimeError(str(frame[3]))
            return frame[3]


class _RpcArxivAttemptState:
    """Child-side attempt state facade backed only by parent RPC."""

    def __init__(self, rpc: _HandlerRpc) -> None:
        self._rpc = rpc

    def read(self, **kwargs: Any) -> dict[str, Any]:
        deadline = kwargs.get("deadline_mono")
        reply = (
            self._rpc.call("arxiv_state_read", deadline_mono=deadline)
            if deadline is not None
            else self._rpc.call("arxiv_state_read")
        )
        if not isinstance(reply, dict):
            raise RuntimeError("invalid remote arxiv state")
        return dict(reply)

    def write(
        self,
        state: dict[str, Any],
        *,
        deadline_mono: float | None = None,
        mono_fn: Any = None,
    ) -> None:
        del mono_fn
        reply = self._rpc.call(
            "arxiv_state_write",
            state=dict(state),
            deadline_mono=deadline_mono,
        )
        if not isinstance(reply, dict) or reply.get("ok") is not True:
            from acquisition.arxiv import ArxivStorageBusy

            raise ArxivStorageBusy("remote article attempt state write failed")

    def allocate_token(self, now_ms: int, **kwargs: Any) -> int:
        del now_ms, kwargs
        raise RuntimeError("child token allocation requires parent admission")


class HandlerContextProxy:
    """WorkerContext-compatible child proxy whose admission RPCs stay in parent."""

    def __init__(self, base: Any, rpc: _HandlerRpc) -> None:
        self.run_id = base.run_id
        self.owner_id = base.owner_id
        self.lease_token = base.lease_token
        self.now_ms = base.now_ms
        self.store_dir = base.store_dir
        self.item = base.item
        self._policy = base._policy
        self._conn = _NoSqlite()
        self._rpc = rpc
        self._send_state: dict[str, Any] = {}
        self._next_send_id = 0

    def _apply_state(self, state: dict[str, Any]) -> None:
        self._send_state = {
            "fetch_token": state.get("fetch_token"),
            "admitted_at_ms": state.get("admitted_at_ms"),
            "send_tokens": list(state.get("send_tokens", [])),
            "grants": list(state.get("grants", [])),
        }

    @property
    def policy(self) -> Any:
        return self._policy

    @property
    def fetch_token(self) -> int | None:
        value = self._send_state.get("fetch_token")
        return int(value) if value is not None else None

    @property
    def last_fetch_token(self) -> int | None:
        return self.fetch_token

    @property
    def admitted_at_ms(self) -> int | None:
        value = self._send_state.get("admitted_at_ms")
        return int(value) if value is not None else None

    @property
    def send_tokens(self) -> tuple[int, ...]:
        return tuple(int(t) for t in self._send_state.get("send_tokens", ()))

    @property
    def grants(self) -> tuple[Any, ...]:
        return tuple(self._send_state.get("grants", ()))

    @property
    def current_grant(self) -> Any:
        grants = self.grants
        return grants[-1] if grants else None

    @property
    def dispatch_deadline_mono(self) -> float:
        return float(self._rpc.call("dispatch_deadline"))

    def remaining_dispatch_ms(self) -> int:
        return int(self._rpc.call("remaining_dispatch_ms"))

    def current_time_ms(self) -> int:
        return int(self._rpc.call("current_time_ms"))

    def consume_send(
        self,
        provider: str | None = None,
        *,
        binding: tuple[int, str] | list[Any] | None = None,
        association_id: int | None = None,
        repo_key: str | None = None,
        operation_deadline_mono: float | None = None,
    ) -> bool:
        reply = self._rpc.call(
            "consume_send",
            provider=provider,
            binding=binding,
            association_id=association_id,
            repo_key=repo_key,
            operation_deadline_mono=operation_deadline_mono,
        )
        self._apply_state(reply["state"])
        return bool(reply["result"])

    def run_sender(
        self,
        sender: Callable[..., Any],
        provider: str | None = None,
        *,
        binding: tuple[int, str] | list[Any] | None = None,
        association_id: int | None = None,
        repo_key: str | None = None,
        operation_deadline_mono: float | None = None,
    ) -> Any:
        from quality.worker import WorkerError

        if not callable(sender):
            raise WorkerError("sender must be callable")
        try:
            prepared = prepare_sender_call(sender)
        except SenderSignatureError:
            return None
        self._next_send_id += 1
        send_id = self._next_send_id
        reply = self._rpc.call(
            "authorize_send",
            provider=provider,
            binding=binding,
            association_id=association_id,
            repo_key=repo_key,
            operation_deadline_mono=operation_deadline_mono,
            send_id=send_id,
        )
        self._apply_state(reply["state"])
        if not reply["allowed"]:
            return None
        deadline = float(reply["deadline_mono"])
        if time.monotonic() >= deadline:
            refund = self._rpc.call("refund_send", send_id=send_id)
            self._apply_state(refund["state"])
            return None

        def acknowledge_start() -> None:
            write_frame(self._rpc._write_fd, ("send_started", send_id))

        started, result = run_prepared_sender_in_process(
            prepared, deadline_mono=deadline, on_start=acknowledge_start
        )
        if not started:
            refund = self._rpc.call("refund_send", send_id=send_id)
            self._apply_state(refund["state"])
            return None
        return result


    def admit_send(
        self,
        provider: str | None = None,
        *,
        binding: tuple[int, str] | list[Any] | None = None,
        association_id: int | None = None,
        repo_key: str | None = None,
        operation_deadline_mono: float | None = None,
    ) -> dict[str, Any]:
        reply = self._rpc.call(
            "admit_send",
            provider=provider,
            binding=binding,
            association_id=association_id,
            repo_key=repo_key,
            operation_deadline_mono=operation_deadline_mono,
        )
        state = reply.pop("state", None)
        if isinstance(state, dict):
            self._apply_state(state)
        return reply

    def refund_attempt(self, token: int) -> bool:
        reply = self._rpc.call("refund_send", token=int(token))
        state = reply.get("state")
        if isinstance(state, dict):
            self._apply_state(state)
        return bool(reply.get("ok"))

    def storage_connection(self) -> Any:
        raise RuntimeError("handler child cannot open SQLite directly")

    def prepare_repository_target(
        self, association_id: int, repo_key: str
    ) -> dict[str, Any] | None:
        reply = self._rpc.call(
            "prepare_repository_target",
            association_id=int(association_id),
            repo_key=str(repo_key),
        )
        return dict(reply) if isinstance(reply, dict) else None

    def arxiv_state_backend(self) -> _RpcArxivAttemptState:
        return _RpcArxivAttemptState(self._rpc)


def _send_state_snapshot(ctx: Any) -> dict[str, Any]:
    return {
        "fetch_token": ctx.fetch_token,
        "admitted_at_ms": ctx.admitted_at_ms,
        "send_tokens": list(ctx.send_tokens),
        "grants": list(ctx.grants),
    }


def _authorize_remote_send(ctx: Any, kwargs: dict[str, Any]) -> dict[str, Any]:
    from quality.worker import _dispatch_grant_allowed
    from quality.worker_sender import _refund_unstarted_send

    provider = kwargs.get("provider")
    binding = kwargs.get("binding")
    association_id = kwargs.get("association_id")
    repo_key = kwargs.get("repo_key")
    operation_deadline_mono = kwargs.get("operation_deadline_mono")
    if not ctx.consume_send(
        provider,
        binding=binding,
        association_id=association_id,
        repo_key=repo_key,
        operation_deadline_mono=operation_deadline_mono,
    ):
        return {"allowed": False, "state": _send_state_snapshot(ctx)}
    grant = ctx.current_grant
    if grant is None:
        return {"allowed": False, "state": _send_state_snapshot(ctx)}
    deadline_mono = ctx._operation_deadline_mono(operation_deadline_mono)
    chosen_provider = ctx.item.provider if provider is None else provider
    with defer_sigalrm():
        final_ms = int(ctx._clock())
        allowed = (
            final_ms < int(grant.lease_expires_at_ms)
            and time.monotonic() < deadline_mono
        )
        if allowed:
            try:
                allowed = bool(
                    _dispatch_grant_allowed(
                        ctx._conn,
                        run_id=ctx.run_id,
                        work_id=ctx.item.work_id,
                        owner_id=ctx.owner_id,
                        lease_token=ctx.lease_token,
                        provider=chosen_provider,
                        grant=grant,
                        now_ms=final_ms,
                        policy=ctx._policy,
                    )
                )
            except Exception:
                allowed = False
        after_ms = int(ctx._clock())
        allowed = bool(
            allowed
            and after_ms < int(grant.lease_expires_at_ms)
            and time.monotonic() < deadline_mono
        )
        if not allowed:
            _refund_unstarted_send(ctx, grant, now_ms=after_ms)
            return {"allowed": False, "state": _send_state_snapshot(ctx)}
    return {
        "allowed": True,
        "deadline_mono": deadline_mono,
        "state": _send_state_snapshot(ctx),
    }


def _handle_rpc(
    ctx: Any,
    method: str,
    kwargs: dict[str, Any],
    outstanding: dict[Any, Any] | None = None,
) -> Any:
    from quality.worker_sender import _refund_unstarted_send

    if method == "consume_send":
        result = ctx.consume_send(
            kwargs.get("provider"),
            binding=kwargs.get("binding"),
            association_id=kwargs.get("association_id"),
            repo_key=kwargs.get("repo_key"),
            operation_deadline_mono=kwargs.get("operation_deadline_mono"),
        )
        return {"result": bool(result), "state": _send_state_snapshot(ctx)}
    if method == "authorize_send":
        return _authorize_remote_send(ctx, kwargs)
    if method == "admit_send":
        from quality.worker import _admit_worker_send

        result = _admit_worker_send(
            ctx,
            kwargs.get("provider"),
            binding=kwargs.get("binding"),
            association_id=kwargs.get("association_id"),
            repo_key=kwargs.get("repo_key"),
            operation_deadline_mono=kwargs.get("operation_deadline_mono"),
        )
        result = dict(result)
        result["state"] = _send_state_snapshot(ctx)
        return result
    if method == "refund_send":
        send_id = kwargs.get("send_id")
        token = kwargs.get("token")
        grant = None
        if token is not None:
            try:
                wanted_token = int(token)
            except (TypeError, ValueError):
                wanted_token = -1
            grant = next(
                (g for g in ctx.grants if int(g.token) == wanted_token),
                None,
            )
        if grant is None and send_id is not None and outstanding is not None:
            grant = outstanding.pop(send_id, None)
        if grant is None and token is None:
            grant = ctx.current_grant
        ok = False
        if grant is not None:
            _refund_unstarted_send(ctx, grant, now_ms=int(ctx._clock()))
            ok = int(grant.token) not in ctx.send_tokens
        return {"ok": ok, "state": _send_state_snapshot(ctx)}
    if method == "prepare_repository_target":
        return ctx.prepare_repository_target(
            kwargs.get("association_id"),
            kwargs.get("repo_key"),
        )
    if method == "arxiv_state_read":
        from acquisition.arxiv import _read_attempt_state

        deadline = kwargs.get("deadline_mono")
        if deadline is not None and not isinstance(deadline, bool) and isinstance(deadline, (int, float)):
            from storage.db import apply_busy_timeout

            previous = int(ctx._conn.execute("PRAGMA busy_timeout").fetchone()[0])
            try:
                apply_busy_timeout(
                    ctx._conn, float(deadline), mono_fn=time.monotonic
                )
                return dict(_read_attempt_state(ctx._conn))
            finally:
                try:
                    ctx._conn.execute(f"PRAGMA busy_timeout={previous}")
                except Exception:
                    pass
        return dict(_read_attempt_state(ctx._conn))
    if method == "arxiv_state_write":
        import sqlite3

        from acquisition.arxiv import (
            _write_attempt_state,
            ARXIV_ATTEMPT_STATE_KEY,
        )
        from storage.db import write_tx

        state = kwargs.get("state")
        if not isinstance(state, dict):
            return {"ok": False}
        expected_keys = {
            "next_permitted_at_ms",
            "cooldown_until_ms",
            "active_mode",
            "active_token",
            "active_until_ms",
        }
        if set(state.keys()) != expected_keys:
            return {"ok": False}
        for key in ("next_permitted_at_ms", "cooldown_until_ms", "active_until_ms"):
            value = state.get(key)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                return {"ok": False}
        if state.get("active_mode") not in (None, "producer", "backfill"):
            return {"ok": False}
        active_token = state.get("active_token")
        if active_token is not None and (
            isinstance(active_token, bool)
            or not isinstance(active_token, int)
            or active_token <= 0
        ):
            return {"ok": False}
        deadline = kwargs.get("deadline_mono")
        if deadline is not None and (
            isinstance(deadline, bool)
            or not isinstance(deadline, (int, float))
            or deadline != deadline
        ):
            deadline = None
        try:
            with write_tx(
                ctx._conn,
                deadline_mono=float(deadline) if deadline is not None else None,
                mono_fn=time.monotonic,
            ):
                _write_attempt_state(ctx._conn, dict(state))
            return {"ok": True}
        except Exception:
            return {"ok": False}
    if method == "dispatch_deadline":
        return ctx.dispatch_deadline_mono
    if method == "remaining_dispatch_ms":
        return ctx.remaining_dispatch_ms()
    if method == "current_time_ms":
        return ctx.current_time_ms()
    raise RuntimeError(f"unknown handler RPC method: {method}")


def _reap_or_kill(pid: int, *, timeout: float = 0.05) -> bool:
    return _reap_after_result(pid, timeout)


def run_handler_in_child(
    ctx: Any, handler: Callable[[Any], Any], *, deadline_mono: float
) -> Any:
    """Run one blocking handler in a killable process with parent-side admission."""
    from quality.worker import (
        DEFAULT_RETRY_DELAY_MS,
        WORK_OUTCOME_FAILED,
        WORK_OUTCOME_RETRYABLE,
        WorkerFetchResult,
    )

    def timeout_result() -> WorkerFetchResult:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class="deadline_exceeded",
            retry_after_ms=DEFAULT_RETRY_DELAY_MS,
        )

    if not math.isfinite(float(deadline_mono)) or time.monotonic() >= deadline_mono:
        return timeout_result()
    result_r = result_w = control_r = control_w = -1
    try:
        result_r, result_w = os.pipe()
        control_r, control_w = os.pipe()
    except OSError:
        for fd in (result_r, result_w, control_r, control_w):
            _close_owned(fd)
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED, error_class="handler_error"
        )
    try:
        pid = os.fork()
    except OSError:
        for fd in (result_r, result_w, control_r, control_w):
            _close_owned(fd)
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED, error_class="handler_error"
        )

    if pid == 0:
        result_r = _close_owned(result_r)
        control_w = _close_owned(control_w)
        try:
            try:
                os.setsid()
            except OSError:
                write_frame(result_w, ("not_started", "setsid"))
                os._exit(0)
            close_extra_fds({result_w, control_r})
            rpc = _HandlerRpc(control_r, result_w)
            write_frame(result_w, ("ready",))
            start = FrameReader(control_r).read_frame(deadline=None)
            if not start or start[0] != "start":
                os._exit(0)
            if time.monotonic() >= deadline_mono:
                write_frame(result_w, ("not_started",))
                os._exit(0)
            write_frame(result_w, ("started",))
            proxy = HandlerContextProxy(ctx, rpc)
            try:
                result = handler(proxy)
                write_frame(result_w, ("ok", result))
            except BaseException as exc:
                write_frame(
                    result_w,
                    (
                        "error",
                        type(exc).__name__,
                        str(exc)[:512],
                        isinstance(exc, Exception),
                    ),
                )
        except BaseException:
            pass
        finally:
            result_w = _close_owned(result_w)
            control_r = _close_owned(control_r)
            os._exit(0)

    result_w = _close_owned(result_w)
    control_r = _close_owned(control_r)
    reader = FrameReader(result_r)
    cleanup_attempted = False
    outstanding: dict[Any, Any] = {}

    def consume_send_frame(frame: tuple[Any, ...]) -> bool:
        if len(frame) < 2:
            return False
        kind = frame[0]
        send_id = frame[1]
        if kind == "send_started":
            outstanding.pop(send_id, None)
            return True
        if kind == "send_not_started":
            grant = outstanding.pop(send_id, None)
            if grant is not None:
                try:
                    _refund_unstarted_send(ctx, grant, now_ms=int(ctx._clock()))
                except Exception:
                    pass
            return True
        return False

    def drain_queued_frames() -> list[tuple[Any, ...]]:
        import select

        frames: list[tuple[Any, ...]] = []
        while True:
            try:
                frame = extract_frame(reader.buffer)
            except FrameError:
                return frames
            if frame is None:
                break
            frames.append(frame)
        while True:
            try:
                ready = select.select([reader.fd], [], [], 0)[0]
            except Exception:
                return frames
            if not ready:
                return frames
            try:
                chunk = os.read(reader.fd, 65536)
            except InterruptedError:
                continue
            except OSError:
                return frames
            if not chunk:
                return frames
            reader.buffer.extend(chunk)
            while True:
                try:
                    frame = extract_frame(reader.buffer)
                except FrameError:
                    return frames
                if frame is None:
                    break
                frames.append(frame)

    def refund_outstanding() -> None:
        for grant in list(outstanding.values()):
            try:
                _refund_unstarted_send(ctx, grant, now_ms=int(ctx._clock()))
            except Exception:
                pass
        outstanding.clear()

    def consume_queued_frames() -> None:
        for queued in drain_queued_frames():
            consume_send_frame(queued)

    try:
        try:
            ready = reader.read_frame(deadline_mono)
        except (TimeoutError, EOFError, FrameError):
            return timeout_result()
        if not ready or ready[0] != "ready":
            return timeout_result()
        if time.monotonic() >= deadline_mono:
            return timeout_result()
        try:
            write_frame(control_w, ("start",))
        except OSError:
            return timeout_result()
        while True:
            try:
                frame = reader.read_frame(deadline_mono, poll_available=True)
            except (TimeoutError, EOFError, FrameError):
                consume_queued_frames()
                return timeout_result()
            kind = frame[0]
            if consume_send_frame(frame):
                continue
            if kind == "started":
                continue
            if kind == "not_started":
                return timeout_result()
            if kind == "request" and len(frame) == 4:
                request_id, method, kwargs = frame[1], frame[2], frame[3]
                try:
                    if not isinstance(method, str) or not isinstance(kwargs, dict):
                        raise RuntimeError("invalid handler RPC request")
                    response = _handle_rpc(ctx, method, kwargs, outstanding)
                except Exception as exc:
                    try:
                        write_frame(
                            control_w,
                            ("response", request_id, False, str(exc)[:512]),
                        )
                    except OSError:
                        return timeout_result()
                    continue
                if (
                    method == "authorize_send"
                    and isinstance(response, dict)
                    and response.get("allowed")
                ):
                    send_id = kwargs.get("send_id")
                    if send_id is not None:
                        grant = ctx.current_grant
                        if grant is not None:
                            outstanding[send_id] = grant
                try:
                    write_frame(
                        control_w, ("response", request_id, True, response)
                    )
                except OSError:
                    return timeout_result()
                continue
            if kind == "ok" and len(frame) == 2:
                consume_queued_frames()
                cleanup_attempted = True
                try:
                    cleaned = bool(_reap_or_kill(pid))
                except BaseException:
                    cleaned = False
                refund_outstanding()
                if not cleaned:
                    raise RuntimeError("worker handler cleanup failed")
                result = frame[1]
                if isinstance(result, WorkerFetchResult):
                    return result
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_FAILED, error_class="invalid_result"
                )
            if kind == "error":
                consume_queued_frames()
                cleanup_attempted = True
                try:
                    cleaned = bool(_reap_or_kill(pid))
                except BaseException:
                    cleaned = False
                refund_outstanding()
                if not cleaned:
                    raise RuntimeError("worker handler cleanup failed")
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_FAILED, error_class="handler_error"
                )
            return timeout_result()
    finally:
        import sys

        if not cleanup_attempted:
            consume_queued_frames()
            refund_outstanding()
            result_r = _close_owned(result_r)
            control_w = _close_owned(control_w)
            cleanup_attempted = True
            pending = sys.exc_info()[1]
            try:
                cleaned = bool(terminate_process_group(pid))
            except BaseException:
                cleaned = False
            if not cleaned:
                raise RuntimeError("worker handler cleanup failed") from pending
        else:
            refund_outstanding()
            result_r = _close_owned(result_r)
            control_w = _close_owned(control_w)


__all__ = [
    "HandlerContextProxy",
    "run_handler_in_child",
]
