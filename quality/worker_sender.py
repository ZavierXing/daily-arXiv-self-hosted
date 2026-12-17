"""Process-supervised sender and frame IPC helpers for the quality worker."""

from __future__ import annotations

import inspect
import math
import os
import pickle
import signal
import stat
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator, Mapping

_MAX_FRAME_BYTES = 8 * 1024 * 1024


class FrameError(RuntimeError):
    """Invalid or oversized worker/sender IPC frame."""


class SenderNotStartedError(TimeoutError):
    """The supervised sender deadline elapsed before the child was authorized."""


class SenderLaunchError(RuntimeError):
    """The supervised sender process could not be created."""


class SenderSignatureError(ValueError):
    """A sender callback signature cannot be prepared before charging."""


class SenderCleanupError(RuntimeError):
    """The supervised child could not be fully terminated and reaped."""

    def __init__(self, message: str, *, started: bool = False) -> None:
        super().__init__(message)
        self.started = bool(started)


def _close_owned(fd: int) -> int:
    if fd >= 0:
        try:
            os.close(fd)
        except OSError:
            pass
    return -1


def _write_all(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    while view:
        try:
            written = os.write(fd, view)
        except InterruptedError:
            continue
        if written <= 0:
            raise OSError("short IPC write")
        view = view[written:]


def write_frame(fd: int, frame: tuple[Any, ...]) -> None:
    try:
        payload = pickle.dumps(frame, protocol=4)
    except Exception:
        payload = pickle.dumps(("error", "unserializable", ""), protocol=4)
    if len(payload) > _MAX_FRAME_BYTES:
        payload = pickle.dumps(("error", "frame_too_large", ""), protocol=4)
    _write_all(fd, len(payload).to_bytes(4, "big") + payload)


def extract_frame(buffer: bytearray) -> tuple[Any, ...] | None:
    if len(buffer) < 4:
        return None
    length = int.from_bytes(buffer[:4], "big")
    if length <= 0 or length > _MAX_FRAME_BYTES:
        raise FrameError("invalid worker frame length")
    if len(buffer) < 4 + length:
        return None
    payload = bytes(buffer[4 : 4 + length])
    del buffer[: 4 + length]
    try:
        frame = pickle.loads(payload)
    except Exception as exc:
        raise FrameError("invalid worker frame payload") from exc
    if not isinstance(frame, tuple) or not frame:
        raise FrameError("invalid worker frame")
    return frame


class FrameReader:
    """Buffered frame reader with optional monotonic deadline."""

    def __init__(self, fd: int) -> None:
        self.fd = fd
        self.buffer = bytearray()

    def read_frame(
        self, deadline: float | None = None, *, poll_available: bool = False
    ) -> tuple[Any, ...]:
        import select

        while True:
            frame = extract_frame(self.buffer)
            if frame is not None:
                return frame
            if deadline is None:
                try:
                    chunk = os.read(self.fd, 65536)
                except InterruptedError:
                    continue
                if not chunk:
                    raise EOFError("worker IPC closed")
                self.buffer.extend(chunk)
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if not poll_available:
                    raise TimeoutError("IPC deadline exceeded")
                poll_available = False
                readable = select.select([self.fd], [], [], 0)[0]
                if not readable:
                    raise TimeoutError("IPC deadline exceeded")
            else:
                readable = select.select(
                    [self.fd], [], [], min(remaining, 0.05)
                )[0]
                if not readable:
                    continue
            try:
                chunk = os.read(self.fd, 65536)
            except InterruptedError:
                continue
            if not chunk:
                raise EOFError("worker IPC closed")
            self.buffer.extend(chunk)


@contextmanager
def defer_sigalrm() -> Iterator[None]:
    """Suspend a pending handler SIGALRM timer during a short DB/IPC section."""
    import signal as signal_module

    if not hasattr(signal_module, "getitimer") or not hasattr(
        signal_module, "setitimer"
    ):
        yield
        return
    try:
        remaining, interval = signal_module.getitimer(signal_module.ITIMER_REAL)
    except Exception:
        yield
        return
    if remaining <= 0:
        yield
        return
    signal_module.setitimer(signal_module.ITIMER_REAL, 0)
    started = time.monotonic()
    try:
        yield
    finally:
        elapsed = time.monotonic() - started
        signal_module.setitimer(
            signal_module.ITIMER_REAL,
            max(0.001, remaining - elapsed),
            interval,
        )


def threading_main_thread() -> bool:
    import threading

    return threading.current_thread() is threading.main_thread()


def close_extra_fds(keep: set[int]) -> None:
    try:
        entries = os.listdir("/proc/self/fd")
    except OSError:
        return
    for name in entries:
        try:
            fd = int(name)
        except ValueError:
            continue
        if fd <= 2 or fd in keep:
            continue
        try:
            mode = os.fstat(fd).st_mode
        except OSError:
            continue
        if stat.S_ISSOCK(mode) or stat.S_ISFIFO(mode) or stat.S_ISCHR(mode):
            continue
        try:
            os.close(fd)
        except OSError:
            pass


def _wait_reaped(pid: int, timeout: float) -> bool:
    deadline = time.monotonic() + max(0.0, timeout)
    while True:
        try:
            waited, _status = os.waitpid(pid, os.WNOHANG)
        except InterruptedError:
            continue
        except ChildProcessError:
            return True
        if waited == pid:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.001)


def _leader_exited_without_reap(pid: int, timeout: float) -> bool:
    """Wait without reaping until the leader exits or timeout elapses."""
    deadline = time.monotonic() + max(0.0, timeout)
    waitid = getattr(os, "waitid", None)
    if waitid is None or not hasattr(os, "P_PID") or not hasattr(os, "WNOWAIT"):
        # Without WNOWAIT there is no safe way to keep the PID reserved while
        # observing exit; report the deadline immediately and let the caller
        # signal and reap explicitly.
        time.sleep(max(0.0, timeout))
        return False
    while True:
        try:
            info = waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            return True
        except InterruptedError:
            continue
        except OSError:
            return False
        if info is not None:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.001)


def _signal_group_and_leader(pid: int, extra_pids: tuple[int, ...] = ()) -> None:
    try:
        os.killpg(pid, signal.SIGKILL)
    except OSError:
        pass
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass
    for member in extra_pids:
        if member != pid:
            try:
                os.kill(member, signal.SIGKILL)
            except OSError:
                pass


def _live_group_members(pid: int) -> tuple[int, ...] | None:
    """Return live (non-zombie) PIDs in process group ``pid`` excluding leader.

    Linux /proc is used so the leader can stay unreaped (identity reserved)
    while descendant cleanup is verified without sending group signals after
    waitpid releases the group identity.
    """
    try:
        names = os.listdir("/proc")
    except OSError:
        return None
    live: list[int] = []
    for name in names:
        if not name.isdigit():
            continue
        member = int(name)
        if member == pid:
            continue
        try:
            with open(f"/proc/{name}/stat", "rb") as handle:
                raw = handle.read(4096)
        except OSError:
            continue
        rparen = raw.rfind(b")")
        if rparen < 0:
            continue
        fields = raw[rparen + 2 :].split()
        if len(fields) < 3:
            continue
        state = fields[0]
        try:
            pgrp = int(fields[2])
        except ValueError:
            continue
        if pgrp == pid and state not in (b"Z", b"X"):
            live.append(member)
    return tuple(live)


def _cleanup_owned_process(
    pid: int, *, grace_timeout: float, wait_timeout: float
) -> bool:
    """Terminate a reserved leader/group, then reap the direct child once.

    The leader is never reaped until the group has been signaled/checked, so
    no group signal can target a released/reused PID; after reap no signals are
    sent.
    """
    deadline = time.monotonic() + max(0.0, wait_timeout)
    exited = (
        _leader_exited_without_reap(pid, grace_timeout)
        if grace_timeout > 0
        else _leader_exited_without_reap(pid, 0.0)
    )
    if not exited:
        _signal_group_and_leader(pid)
    else:
        # Leader is a reserved zombie; kill any remaining group members.
        try:
            os.killpg(pid, signal.SIGKILL)
        except OSError:
            pass
    members_clear = False
    while True:
        leader_exited = _leader_exited_without_reap(pid, 0.0)
        live = _live_group_members(pid)
        if live is None:
            # No /proc: best-effort signal while reserved, then approve exit.
            if not leader_exited:
                _signal_group_and_leader(pid)
                leader_exited = _leader_exited_without_reap(
                    pid, max(0.0, deadline - time.monotonic())
                )
            members_clear = leader_exited
            break
        if leader_exited and not live:
            members_clear = True
            break
        if not leader_exited:
            _signal_group_and_leader(pid, live)
        elif live:
            _signal_group_and_leader(pid, live)
        if time.monotonic() >= deadline:
            members_clear = False
            break
        time.sleep(0.001)
    # Reap the direct child exactly once; never signal after this point.
    reaped = _wait_reaped(pid, max(0.05, min(0.2, max(0.0, deadline - time.monotonic()))))
    return reaped and members_clear


def terminate_process_group(pid: int, *, wait_timeout: float = 0.5) -> bool:
    return _cleanup_owned_process(
        pid, grace_timeout=0.0, wait_timeout=max(0.05, wait_timeout)
    )


def _reap_after_result(pid: int, timeout: float = 0.05) -> bool:
    # Give the child a short grace period to finish its post-result shutdown,
    # then route cleanup through the public reserved-identity teardown helper.
    _leader_exited_without_reap(pid, max(0.05, timeout))
    return terminate_process_group(pid)


class PreparedSenderCall:
    """A sender callback validated and bound for a single deadline invocation."""

    __slots__ = ("_sender", "_args", "_kwargs")

    def __init__(
        self,
        sender: Callable[..., Any],
        args: tuple[Any, ...] = (),
        kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        self._sender = sender
        self._args = tuple(args)
        self._kwargs = dict(kwargs or {})

    def invoke(self, deadline_mono: float) -> Any:
        args = tuple(
            deadline_mono if value is _DEADLINE_SENTINEL else value
            for value in self._args
        )
        kwargs = {
            key: (deadline_mono if value is _DEADLINE_SENTINEL else value)
            for key, value in self._kwargs.items()
        }
        return self._sender(*args, **kwargs)


_DEADLINE_SENTINEL = object()
_DEADLINE_PARAM_NAMES = frozenset({"deadline_mono", "deadline"})


def prepare_sender_call(sender: Callable[..., Any]) -> PreparedSenderCall:
    """Validate and bind callback compatibility before admission/charging."""
    if not callable(sender):
        raise SenderSignatureError("sender must be callable")
    try:
        signature = inspect.signature(sender)
    except (TypeError, ValueError):
        return PreparedSenderCall(sender)
    params = list(signature.parameters.values())
    empty = inspect.Parameter.empty
    positional = [
        p
        for p in params
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
    ]
    keyword_only = [
        p for p in params if p.kind == inspect.Parameter.KEYWORD_ONLY
    ]
    varargs = any(
        p.kind == inspect.Parameter.VAR_POSITIONAL for p in params
    )
    varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params)
    required_pos = [p for p in positional if p.default is empty]
    required_kw = [p for p in keyword_only if p.default is empty]
    deadline_params = [
        p
        for p in params
        if p.name in _DEADLINE_PARAM_NAMES
        and p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    ]
    if len(deadline_params) > 1:
        raise SenderSignatureError("sender has ambiguous deadline parameters")

    def validated(args: tuple[Any, ...], kwargs: dict[str, Any]) -> PreparedSenderCall:
        try:
            signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise SenderSignatureError("incompatible sender signature") from exc
        return PreparedSenderCall(sender, args, kwargs)

    if deadline_params:
        only = deadline_params[0]
        required = required_pos + required_kw
        if required and not (len(required) == 1 and required[0] is only):
            raise SenderSignatureError("sender has conflicting required arguments")
        if only.kind == inspect.Parameter.POSITIONAL_ONLY:
            args: list[Any] = []
            for param in positional:
                if param is only:
                    args.append(_DEADLINE_SENTINEL)
                    break
                if param.default is empty:
                    raise SenderSignatureError(
                        "sender has required positional before deadline"
                    )
                args.append(param.default)
            return validated(tuple(args), {})
        if (
            only.kind == inspect.Parameter.POSITIONAL_OR_KEYWORD
            and required
        ):
            return validated((), {only.name: _DEADLINE_SENTINEL})
        return validated((), {only.name: _DEADLINE_SENTINEL})

    if len(required_pos) + len(required_kw) > 1:
        raise SenderSignatureError("sender signature has multiple required arguments")
    if required_kw:
        raise SenderSignatureError("sender has unsupported required keyword")
    if required_pos:
        only = required_pos[0]
        if only.kind == inspect.Parameter.POSITIONAL_ONLY or (
            only.kind == inspect.Parameter.POSITIONAL_OR_KEYWORD
        ):
            return validated((_DEADLINE_SENTINEL,), {})
        raise SenderSignatureError("incompatible sender signature")
    if varargs:
        args = []
        for param in positional:
            if param.default is empty:
                raise SenderSignatureError("incompatible sender signature")
            args.append(param.default)
        args.append(_DEADLINE_SENTINEL)
        return validated(tuple(args), {})
    if varkw:
        return validated((), {"deadline_mono": _DEADLINE_SENTINEL})
    return validated((), {})


def invoke_sender(sender: Callable[..., Any], deadline_mono: float) -> Any:
    """Invoke a sender, supplying the fixed deadline when explicitly supported."""
    return prepare_sender_call(sender).invoke(deadline_mono)


def _set_child_process_group() -> None:
    os.setsid()


def run_supervised_sender(
    sender: Callable[[], Any],
    *,
    deadline_mono: float,
    authorize: Callable[[], bool] | None = None,
) -> Any:
    """Prepare in child, authorize once in parent, then invoke under deadline."""
    try:
        deadline = float(deadline_mono)
    except (TypeError, ValueError) as exc:
        raise SenderNotStartedError("sender deadline is invalid") from exc
    if not math.isfinite(deadline) or deadline - time.monotonic() <= 0:
        raise SenderNotStartedError("sender deadline exceeded")
    result_r = result_w = start_r = start_w = -1
    try:
        result_r, result_w = os.pipe()
        start_r, start_w = os.pipe()
    except OSError as exc:
        for fd in (result_r, result_w, start_r, start_w):
            _close_owned(fd)
        raise SenderLaunchError("cannot create sender IPC pipe") from exc
    try:
        pid = os.fork()
    except OSError as exc:
        for fd in (result_r, result_w, start_r, start_w):
            _close_owned(fd)
        raise SenderLaunchError("cannot fork supervised sender") from exc

    if pid == 0:
        result_r = _close_owned(result_r)
        start_w = _close_owned(start_w)
        try:
            try:
                _set_child_process_group()
            except OSError:
                write_frame(result_w, ("not_started", "setsid"))
                os._exit(0)
            close_extra_fds({result_w, start_r})
            try:
                prepared = prepare_sender_call(sender)
            except SenderSignatureError:
                write_frame(result_w, ("invalid", "signature"))
                os._exit(0)
            write_frame(result_w, ("ready",))
            received = b""
            while not received:
                try:
                    received = os.read(start_r, 1)
                except InterruptedError:
                    continue
                if not received:
                    os._exit(0)
            if time.monotonic() >= deadline:
                write_frame(result_w, ("not_started", "deadline"))
                os._exit(0)
            write_frame(result_w, ("started",))
            try:
                result = prepared.invoke(deadline)
                write_frame(result_w, ("ok", result))
            except BaseException as exc:
                write_frame(
                    result_w,
                    ("error", type(exc).__name__, str(exc)[:512]),
                )
        except BaseException:
            pass
        finally:
            result_w = _close_owned(result_w)
            start_r = _close_owned(start_r)
            os._exit(0)

    result_w = _close_owned(result_w)
    start_r = _close_owned(start_r)
    reader = FrameReader(result_r)
    started = False
    cleanup_attempted = False
    try:
        try:
            frame = reader.read_frame(deadline)
        except (TimeoutError, EOFError, FrameError) as exc:
            raise SenderNotStartedError("sender child did not become ready") from exc
        if frame[0] == "invalid":
            raise SenderSignatureError("sender signature is incompatible")
        if frame[0] == "not_started":
            raise SenderNotStartedError("sender child failed before ready")
        if frame[0] != "ready":
            raise SenderNotStartedError("sender child failed before ready")
        if time.monotonic() >= deadline:
            raise SenderNotStartedError("sender deadline exceeded before authorization")
        if authorize is not None:
            try:
                allowed = bool(authorize())
            except Exception:
                allowed = False
            if not allowed or time.monotonic() >= deadline:
                raise SenderNotStartedError("sender authorization refused")
        try:
            _write_all(start_w, b"1")
        except OSError as exc:
            raise SenderNotStartedError("sender start authorization failed") from exc
        start_w = _close_owned(start_w)
        while True:
            try:
                frame = reader.read_frame(deadline, poll_available=True)
            except TimeoutError as exc:
                if started:
                    raise TimeoutError("sender deadline exceeded") from exc
                raise SenderNotStartedError(
                    "sender deadline exceeded before start"
                ) from exc
            except (EOFError, FrameError) as exc:
                if started:
                    raise RuntimeError("supervised sender exited without result") from exc
                raise SenderNotStartedError(
                    "supervised sender failed before start"
                ) from exc
            kind = frame[0]
            if kind == "started":
                started = True
                continue
            if kind == "not_started":
                raise SenderNotStartedError("sender expired before invocation")
            if kind == "ok" and len(frame) == 2:
                cleanup_attempted = True
                try:
                    cleaned = bool(_reap_after_result(pid))
                except BaseException:
                    cleaned = False
                if not cleaned:
                    raise SenderCleanupError(
                        "supervised sender cleanup failed", started=started
                    )
                return frame[1]
            if kind == "error":
                cleanup_attempted = True
                try:
                    cleaned = bool(_reap_after_result(pid))
                except BaseException:
                    cleaned = False
                if not cleaned:
                    raise SenderCleanupError(
                        "supervised sender cleanup failed", started=started
                    )
                if started:
                    reason = frame[1] if len(frame) > 1 else "error"
                    raise RuntimeError(f"supervised sender failed: {reason}")
                raise SenderNotStartedError("sender failed before start")
            raise SenderNotStartedError("invalid sender response")
    finally:
        import sys

        result_r = _close_owned(result_r)
        start_r = _close_owned(start_r)
        start_w = _close_owned(start_w)
        if not cleanup_attempted:
            cleanup_attempted = True
            pending = sys.exc_info()[1]
            try:
                cleaned = bool(terminate_process_group(pid))
            except BaseException:
                cleaned = False
            if not cleaned:
                raise SenderCleanupError(
                    "supervised sender cleanup failed", started=started
                ) from pending


def _drop_send_state_grant(ctx: Any, grant: Any) -> None:
    tokens = list(ctx._send_state.get("send_tokens", []))
    grants = list(ctx._send_state.get("grants", []))
    if tokens and int(tokens[-1]) == int(grant.token):
        tokens.pop()
    if grants and int(grants[-1].token) == int(grant.token):
        grants.pop()
    ctx._send_state["send_tokens"] = tokens
    ctx._send_state["grants"] = grants
    if ctx._send_state.get("fetch_token") == int(grant.token):
        ctx._send_state["fetch_token"] = int(tokens[-1]) if tokens else None


def _refund_unstarted_send(ctx: Any, grant: Any, *, now_ms: int) -> None:
    from quality.worker import _revoke_worker_send

    try:
        _revoke_worker_send(
            ctx._conn,
            run_id=ctx.run_id,
            work_id=ctx.item.work_id,
            owner_id=ctx.owner_id,
            lease_token=ctx.lease_token,
            token=grant.token,
            now_ms=now_ms,
            allow_started=True,
        )
    finally:
        _drop_send_state_grant(ctx, grant)


def supervised_context_sender(
    ctx: Any,
    sender: Callable[[], Any],
    provider: str | None = None,
    *,
    binding: Any = None,
    association_id: int | None = None,
    repo_key: str | None = None,
    operation_deadline_mono: float | None = None,
) -> Any:
    """Prepare in child, authorize once in the parent, then invoke under deadline."""
    from quality.worker import WorkerError, _dispatch_grant_allowed

    if not callable(sender):
        raise WorkerError("sender must be callable")
    chosen_provider = ctx.item.provider if provider is None else provider
    with defer_sigalrm():
        deadline_mono = ctx._operation_deadline_mono(operation_deadline_mono)
        grant_box: list[Any] = [None]

        def authorize() -> bool:
            if not ctx.consume_send(
                provider,
                binding=binding,
                association_id=association_id,
                repo_key=repo_key,
                operation_deadline_mono=operation_deadline_mono,
            ):
                return False
            grant = ctx.current_grant
            if grant is None:
                return False
            grant_box[0] = grant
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
                grant_box[0] = None
                return False
            return True

        try:
            return run_supervised_sender(
                sender, deadline_mono=deadline_mono, authorize=authorize
            )
        except SenderSignatureError:
            return None
        except SenderCleanupError as exc:
            if not exc.started and grant_box[0] is not None:
                _refund_unstarted_send(
                    ctx, grant_box[0], now_ms=int(ctx._clock())
                )
                grant_box[0] = None
            raise
        except (SenderNotStartedError, SenderLaunchError):
            if grant_box[0] is not None:
                _refund_unstarted_send(
                    ctx, grant_box[0], now_ms=int(ctx._clock())
                )
                grant_box[0] = None
            return None
        except TimeoutError:
            return None


def run_prepared_sender_in_process(
    prepared: PreparedSenderCall,
    *,
    deadline_mono: float,
    on_start: Callable[[], None] | None = None,
) -> tuple[bool, Any]:
    """Run a prepared callback inside an isolated child; report whether invoked."""
    if time.monotonic() >= deadline_mono:
        return False, None
    previous_handler = None
    use_alarm = False

    class _SenderDeadline(BaseException):
        pass

    try:
        import signal as signal_module

        if hasattr(signal_module, "setitimer"):
            previous_handler = signal_module.getsignal(signal_module.SIGALRM)

            def _interrupt(signum: int, frame: Any) -> None:
                raise _SenderDeadline()

            signal_module.signal(signal_module.SIGALRM, _interrupt)
            signal_module.setitimer(
                signal_module.ITIMER_REAL,
                max(0.001, deadline_mono - time.monotonic()),
            )
            use_alarm = True
    except Exception:
        use_alarm = False
    if time.monotonic() >= deadline_mono:
        if use_alarm:
            import signal as signal_module

            signal_module.setitimer(signal_module.ITIMER_REAL, 0)
            if previous_handler is not None:
                signal_module.signal(signal_module.SIGALRM, previous_handler)
        return False, None
    if on_start is not None:
        try:
            on_start()
        except BaseException:
            if use_alarm:
                import signal as signal_module

                signal_module.setitimer(signal_module.ITIMER_REAL, 0)
                if previous_handler is not None:
                    signal_module.signal(signal_module.SIGALRM, previous_handler)
            return False, None
    try:
        return True, prepared.invoke(deadline_mono)
    except _SenderDeadline:
        return True, None
    finally:
        if use_alarm:
            import signal as signal_module

            signal_module.setitimer(signal_module.ITIMER_REAL, 0)
            if previous_handler is not None:
                signal_module.signal(signal_module.SIGALRM, previous_handler)


def run_sender_in_process(
    sender: Callable[[], Any], *, deadline_mono: float
) -> Any:
    """Run a sender callback inside an already-isolated handler child process."""
    try:
        prepared = prepare_sender_call(sender)
    except SenderSignatureError:
        return None
    started, result = run_prepared_sender_in_process(
        prepared, deadline_mono=deadline_mono
    )
    return result if started else None


__all__ = [
    "FrameError",
    "FrameReader",
    "PreparedSenderCall",
    "SenderLaunchError",
    "SenderNotStartedError",
    "SenderSignatureError",
    "close_extra_fds",
    "defer_sigalrm",
    "extract_frame",
    "invoke_sender",
    "prepare_sender_call",
    "run_prepared_sender_in_process",
    "run_sender_in_process",
    "run_supervised_sender",
    "supervised_context_sender",
    "terminate_process_group",
    "threading_main_thread",
    "write_frame",
]
