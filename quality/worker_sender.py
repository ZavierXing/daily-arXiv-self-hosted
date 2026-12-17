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
from typing import Any, Callable, Iterator

_MAX_FRAME_BYTES = 8 * 1024 * 1024


class FrameError(RuntimeError):
    """Invalid or oversized worker/sender IPC frame."""


class SenderNotStartedError(TimeoutError):
    """The supervised sender deadline elapsed before the child was authorized."""


class SenderLaunchError(RuntimeError):
    """The supervised sender process could not be created."""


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


def terminate_process_group(pid: int) -> None:
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        try:
            os.kill(pid, signal.SIGKILL)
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


def invoke_sender(sender: Callable[..., Any], deadline_mono: float) -> Any:
    """Invoke a sender, supplying the fixed deadline when its signature accepts it."""
    try:
        signature = inspect.signature(sender)
    except (TypeError, ValueError):
        return sender()
    params = list(signature.parameters.values())
    positional = [
        p
        for p in params
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
    ]
    has_varargs = any(
        p.kind == inspect.Parameter.VAR_POSITIONAL for p in params
    )
    if positional or has_varargs:
        return sender(deadline_mono)
    keyword_only = [
        p for p in params if p.kind == inspect.Parameter.KEYWORD_ONLY
    ]
    if keyword_only:
        name = (
            "deadline_mono"
            if any(p.name == "deadline_mono" for p in keyword_only)
            else keyword_only[0].name
        )
        return sender(**{name: deadline_mono})
    return sender()


def _set_child_process_group() -> None:
    try:
        os.setsid()
    except OSError:
        pass


def run_supervised_sender(
    sender: Callable[[], Any],
    *,
    deadline_mono: float,
    authorize: Callable[[], bool] | None = None,
) -> Any:
    """Wait for child readiness, authorize once in the parent, then start sender."""
    try:
        deadline = float(deadline_mono)
    except (TypeError, ValueError) as exc:
        raise SenderNotStartedError("sender deadline is invalid") from exc
    if not math.isfinite(deadline) or deadline - time.monotonic() <= 0:
        raise SenderNotStartedError("sender deadline exceeded")
    try:
        result_r, result_w = os.pipe()
        start_r, start_w = os.pipe()
    except OSError as exc:
        raise SenderLaunchError("cannot create sender IPC pipe") from exc
    try:
        pid = os.fork()
    except OSError as exc:
        for fd in (result_r, result_w, start_r, start_w):
            try:
                os.close(fd)
            except OSError:
                pass
        raise SenderLaunchError("cannot fork supervised sender") from exc

    if pid == 0:
        try:
            os.close(result_r)
            os.close(start_w)
            _set_child_process_group()
            close_extra_fds({result_w, start_r})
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
                result = invoke_sender(sender, deadline)
                write_frame(result_w, ("ok", result))
            except BaseException as exc:
                write_frame(
                    result_w,
                    (
                        "error",
                        type(exc).__name__,
                        str(exc)[:512],
                    ),
                )
        except BaseException:
            pass
        finally:
            for fd in (result_w, start_r):
                try:
                    os.close(fd)
                except OSError:
                    pass
            os._exit(0)

    os.close(result_w)
    os.close(start_r)
    reader = FrameReader(result_r)
    started = False
    reaped = False
    try:
        try:
            frame = reader.read_frame(deadline)
        except (TimeoutError, EOFError, FrameError) as exc:
            raise SenderNotStartedError("sender child did not become ready") from exc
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
        try:
            os.close(start_w)
        except OSError:
            pass
        start_w = -1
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
                while True:
                    try:
                        os.waitpid(pid, 0)
                        break
                    except InterruptedError:
                        continue
                    except ChildProcessError:
                        break
                reaped = True
                return frame[1]
            if kind == "error":
                if started:
                    reason = frame[1] if len(frame) > 1 else "error"
                    raise RuntimeError(f"supervised sender failed: {reason}")
                raise SenderNotStartedError("sender failed before start")
            raise SenderNotStartedError("invalid sender response")
    finally:
        for fd in (result_r, start_r, start_w):
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
        if not reaped:
            terminate_process_group(pid)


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
    """Perform final admission in the parent, then authorize a reaped child."""
    from quality.worker import WorkerError, _dispatch_grant_allowed

    if not callable(sender):
        raise WorkerError("sender must be callable")
    chosen_provider = ctx.item.provider if provider is None else provider
    with defer_sigalrm():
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

        def authorize() -> bool:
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
            return bool(
                allowed
                and after_ms < int(grant.lease_expires_at_ms)
                and time.monotonic() < deadline_mono
            )

        try:
            return run_supervised_sender(
                sender, deadline_mono=deadline_mono, authorize=authorize
            )
        except (SenderNotStartedError, SenderLaunchError):
            _refund_unstarted_send(ctx, grant, now_ms=int(ctx._clock()))
            return None
        except TimeoutError:
            return None


def run_sender_in_process(
    sender: Callable[[], Any], *, deadline_mono: float
) -> Any:
    """Run a sender callback inside an already-isolated handler child process."""
    if time.monotonic() >= deadline_mono:
        return None
    previous_handler = None
    use_alarm = False

    class _SenderDeadline(BaseException):
        pass

    if threading_main_thread():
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
    try:
        return invoke_sender(sender, deadline_mono)
    except _SenderDeadline:
        return None
    finally:
        if use_alarm:
            import signal as signal_module

            signal_module.setitimer(signal_module.ITIMER_REAL, 0)
            if previous_handler is not None:
                signal_module.signal(signal_module.SIGALRM, previous_handler)


__all__ = [
    "FrameError",
    "FrameReader",
    "SenderLaunchError",
    "SenderNotStartedError",
    "close_extra_fds",
    "defer_sigalrm",
    "extract_frame",
    "invoke_sender",
    "run_sender_in_process",
    "run_supervised_sender",
    "supervised_context_sender",
    "terminate_process_group",
    "threading_main_thread",
    "write_frame",
]
