"""Process-supervised sender helper for the quality worker (no network imports)."""

from __future__ import annotations

import os
import pickle
import select
import signal
import stat
import time
import threading
from contextlib import contextmanager
from typing import Any, Callable, Iterator

_MAX_FRAME_BYTES = 4 * 1024 * 1024

_SLEEP_PATCH_LOCK = threading.RLock()
_ORIGINAL_SLEEP = time.sleep
_ORIGINAL_SELECT = select.select
_ORIGINAL_EVENT_WAIT = threading.Event.wait
_SLEEP_PATCH_DEPTH = 0
_SLEEP_TOKENS: dict[int, "SleepCancellation"] = {}


class SleepCancellation:
    def __init__(self, exception_class: type[BaseException], deadline_mono: float) -> None:
        self.exception_class = exception_class
        self.deadline_mono = float(deadline_mono)
        self.event = threading.Event()
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True
        self.event.set()

    def raise_if_cancelled(self) -> None:
        if self.cancelled:
            raise self.exception_class()
        if time.monotonic() >= self.deadline_mono:
            raise self.exception_class()


def register_sleep_token(token: SleepCancellation) -> None:
    _SLEEP_TOKENS[threading.get_ident()] = token


def unregister_sleep_token() -> None:
    _SLEEP_TOKENS.pop(threading.get_ident(), None)


def _intercepted_sleep(seconds: float) -> None:
    token = _SLEEP_TOKENS.get(threading.get_ident())
    if token is None:
        _ORIGINAL_SLEEP(seconds)
        return
    try:
        duration = max(0.0, float(seconds))
    except (TypeError, ValueError):
        _ORIGINAL_SLEEP(seconds)
        return
    end = time.monotonic() + duration
    while True:
        token.raise_if_cancelled()
        remaining = min(end, token.deadline_mono) - time.monotonic()
        if remaining <= 0:
            token.raise_if_cancelled()
            return
        if token.event.wait(timeout=remaining):
            token.raise_if_cancelled()


def _intercepted_select(rlist: Any, wlist: Any, xlist: Any, timeout: Any = None) -> Any:
    token = _SLEEP_TOKENS.get(threading.get_ident())
    if token is None:
        return _ORIGINAL_SELECT(rlist, wlist, xlist, timeout)
    if timeout == 0:
        return _ORIGINAL_SELECT(rlist, wlist, xlist, 0)
    try:
        wait_seconds = (
            None if timeout is None else max(0.0, float(timeout))
        )
    except (TypeError, ValueError):
        return _ORIGINAL_SELECT(rlist, wlist, xlist, timeout)
    end = (
        token.deadline_mono
        if wait_seconds is None
        else min(token.deadline_mono, time.monotonic() + wait_seconds)
    )
    while True:
        token.raise_if_cancelled()
        remaining = end - time.monotonic()
        if remaining <= 0:
            return ([], [], [])
        try:
            readable, writable, exceptional = _ORIGINAL_SELECT(
                rlist, wlist, xlist, min(remaining, 0.02)
            )
        except InterruptedError:
            continue
        if readable or writable or exceptional:
            return (readable, writable, exceptional)
        if token.event.is_set():
            token.raise_if_cancelled()


def _intercepted_event_wait(self: Any, timeout: Any = None) -> bool:
    token = _SLEEP_TOKENS.get(threading.get_ident())
    if token is None or self is token.event:
        return _ORIGINAL_EVENT_WAIT(self, timeout)
    if self.is_set():
        return True
    try:
        wait_seconds = (
            None if timeout is None else max(0.0, float(timeout))
        )
    except (TypeError, ValueError):
        return _ORIGINAL_EVENT_WAIT(self, timeout)
    end = (
        token.deadline_mono
        if wait_seconds is None
        else min(token.deadline_mono, time.monotonic() + wait_seconds)
    )
    while True:
        if self.is_set():
            return True
        token.raise_if_cancelled()
        remaining = end - time.monotonic()
        if remaining <= 0:
            return self.is_set()
        try:
            if _ORIGINAL_EVENT_WAIT(self, min(remaining, 0.02)):
                return True
        except InterruptedError:
            continue


@contextmanager
def sleep_cancellation_hook() -> Iterator[None]:
    global _SLEEP_PATCH_DEPTH
    with _SLEEP_PATCH_LOCK:
        if _SLEEP_PATCH_DEPTH == 0:
            time.sleep = _intercepted_sleep  # type: ignore[assignment]
            select.select = _intercepted_select  # type: ignore[assignment]
            threading.Event.wait = _intercepted_event_wait  # type: ignore[assignment]
        _SLEEP_PATCH_DEPTH += 1
    try:
        yield
    finally:
        with _SLEEP_PATCH_LOCK:
            _SLEEP_PATCH_DEPTH -= 1
            if _SLEEP_PATCH_DEPTH == 0:
                time.sleep = _ORIGINAL_SLEEP  # type: ignore[assignment]
                select.select = _ORIGINAL_SELECT  # type: ignore[assignment]
                threading.Event.wait = _ORIGINAL_EVENT_WAIT  # type: ignore[assignment]


@contextmanager
def defer_sigalrm() -> Iterator[None]:
    """Defer SIGALRM and handler sleep cancellation during a short DB section."""
    import signal as signal_module

    ident = threading.get_ident()
    token = _SLEEP_TOKENS.pop(ident, None)
    try:
        if (
            threading.current_thread() is not threading.main_thread()
            or not hasattr(signal_module, "pthread_sigmask")
            or not hasattr(signal_module, "sigtimedwait")
            or not hasattr(signal_module, "SIGALRM")
        ):
            yield
            return
        old_mask = signal_module.pthread_sigmask(
            signal_module.SIG_BLOCK, {signal_module.SIGALRM}
        )
        try:
            yield
        finally:
            try:
                while (
                    signal_module.sigtimedwait({signal_module.SIGALRM}, 0)
                    is not None
                ):
                    pass
            except (InterruptedError, OSError):
                pass
            signal_module.pthread_sigmask(signal_module.SIG_SETMASK, old_mask)
    finally:
        if token is not None:
            _SLEEP_TOKENS[ident] = token


def _write_all(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    while view:
        try:
            written = os.write(fd, view)
        except InterruptedError:
            continue
        if written <= 0:
            raise OSError("short sender IPC write")
        view = view[written:]


def _close_extra_fds(keep: set[int]) -> None:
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


def _terminate_and_reap(pid: int) -> None:
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        pass
    while True:
        try:
            os.waitpid(pid, 0)
            return
        except InterruptedError:
            continue
        except ChildProcessError:
            return


class SenderNotStartedError(TimeoutError):
    """The supervised sender deadline elapsed before the child started."""


class SenderLaunchError(RuntimeError):
    """The supervised sender process could not be created."""


def run_supervised_sender(
    sender: Callable[[], Any], *, deadline_mono: float
) -> Any:
    """Run a transport-like sender in a child process bounded by an absolute deadline."""
    try:
        deadline = float(deadline_mono)
    except (TypeError, ValueError) as exc:
        raise SenderNotStartedError("sender deadline is invalid") from exc
    if not (deadline == deadline) or deadline - time.monotonic() <= 0:
        raise SenderNotStartedError("sender deadline exceeded")
    try:
        read_fd, write_fd = os.pipe()
    except OSError as exc:
        raise SenderLaunchError("cannot create sender IPC pipe") from exc
    try:
        pid = os.fork()
    except OSError as exc:
        os.close(read_fd)
        os.close(write_fd)
        raise SenderLaunchError("cannot fork supervised sender") from exc
    if pid == 0:
        try:
            os.close(read_fd)
            _SLEEP_TOKENS.clear()
            time.sleep = _ORIGINAL_SLEEP  # type: ignore[assignment]
            select.select = _ORIGINAL_SELECT  # type: ignore[assignment]
            threading.Event.wait = _ORIGINAL_EVENT_WAIT  # type: ignore[assignment]
            _close_extra_fds({write_fd})
            try:
                result = sender()
                payload = pickle.dumps(("ok", result), protocol=4)
            except BaseException as exc:
                try:
                    payload = pickle.dumps(
                        ("error", type(exc).__name__, str(exc)[:512]),
                        protocol=4,
                    )
                except Exception:
                    payload = pickle.dumps(
                        ("error", "sender_error", ""), protocol=4
                    )
            if len(payload) > _MAX_FRAME_BYTES:
                payload = pickle.dumps(
                    ("error", "sender_result_too_large", ""), protocol=4
                )
            _write_all(write_fd, len(payload).to_bytes(4, "big") + payload)
        except BaseException:
            pass
        finally:
            try:
                os.close(write_fd)
            except OSError:
                pass
            os._exit(0)

    os.close(write_fd)
    reaped = False
    try:
        buffer = bytearray()
        expected: int | None = None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("sender deadline exceeded")
            if expected is None and len(buffer) >= 4:
                expected = int.from_bytes(buffer[:4], "big")
                if expected <= 0 or expected > _MAX_FRAME_BYTES:
                    raise RuntimeError("invalid sender frame")
            if expected is not None and len(buffer) >= 4 + expected:
                payload = bytes(buffer[4 : 4 + expected])
                frame = pickle.loads(payload)
                if not isinstance(frame, tuple) or not frame:
                    raise RuntimeError("invalid sender frame")
                if frame[0] == "ok" and len(frame) == 2:
                    result = frame[1]
                    break
                if frame[0] == "error" and len(frame) == 3:
                    raise RuntimeError(
                        f"supervised sender failed: {frame[1]}"
                    )
                raise RuntimeError("invalid sender frame")
            try:
                readable, _, _ = select.select([read_fd], [], [], remaining)
            except InterruptedError:
                continue
            if not readable:
                raise TimeoutError("sender deadline exceeded")
            chunk = os.read(read_fd, 65536)
            if not chunk:
                raise RuntimeError("supervised sender exited without a result")
            buffer.extend(chunk)
        try:
            os.waitpid(pid, 0)
            reaped = True
        except ChildProcessError:
            reaped = True
        return result
    finally:
        try:
            os.close(read_fd)
        except OSError:
            pass
        if not reaped:
            _terminate_and_reap(pid)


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
        ctx._send_state["fetch_token"] = (
            int(tokens[-1]) if tokens else None
        )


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
    """Perform final admission in the parent, then run the sender in a reaped child."""
    from quality.worker import WorkerError, _dispatch_grant_allowed

    if not callable(sender):
        raise WorkerError("sender must be callable")
    chosen_provider = ctx.item.provider if provider is None else provider
    if not ctx.consume_send(
        provider,
        binding=binding,
        association_id=association_id,
        repo_key=repo_key,
        operation_deadline_mono=operation_deadline_mono,
    ):
        return None
    grant = ctx.current_grant
    if grant is None:
        return None
    deadline_mono = ctx._operation_deadline_mono(operation_deadline_mono)
    if time.monotonic() >= deadline_mono:
        _refund_unstarted_send(ctx, grant, now_ms=int(ctx._clock()))
        return None
    # Recheck durable admission and both clocks immediately before the child
    # is launched, after any delay between grant approval and sender handoff.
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
        if (
            not allowed
            or after_ms >= int(grant.lease_expires_at_ms)
            or time.monotonic() >= deadline_mono
        ):
            _refund_unstarted_send(ctx, grant, now_ms=after_ms)
            return None
    try:
        return run_supervised_sender(sender, deadline_mono=deadline_mono)
    except (SenderNotStartedError, SenderLaunchError):
        _refund_unstarted_send(ctx, grant, now_ms=int(ctx._clock()))
        return None
    except TimeoutError:
        return None


__all__ = [
    "SenderLaunchError",
    "SenderNotStartedError",
    "SleepCancellation",
    "defer_sigalrm",
    "register_sleep_token",
    "run_supervised_sender",
    "sleep_cancellation_hook",
    "supervised_context_sender",
    "unregister_sleep_token",
]
