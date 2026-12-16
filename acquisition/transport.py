"""Bounded one-attempt HTTPS transport shared by provider acquisition adapters."""

from __future__ import annotations

import errno
import functools
import http.client
import json
import os
import pickle
import select
import signal
import socket
import stat
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from quality.models import MAX_PROVIDER_RESPONSE_BYTES

MAX_RESPONSE_HEADERS = 64
MAX_HEADER_VALUE_LENGTH = 1024
MAX_IPC_RESULT_BYTES = MAX_PROVIDER_RESPONSE_BYTES + 512 * 1024


@dataclass(frozen=True)
class HttpRequest:
    method: str
    scheme: str
    host: str
    port: int
    path: str
    # Credential-bearing request headers stay off repr() and other diagnostics.
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    max_response_bytes: int = field(default=MAX_PROVIDER_RESPONSE_BYTES, repr=False)

    @property
    def url(self) -> str:
        default_port = (self.scheme == "https" and self.port == 443) or (
            self.scheme == "http" and self.port == 80
        )
        authority = self.host if default_port else f"{self.host}:{self.port}"
        return f"{self.scheme}://{authority}{self.path}"


@dataclass(frozen=True)
class HttpResponse:
    status: int | None
    headers: Mapping[str, Any] = field(default_factory=dict)
    body: Any = b""
    text: str | None = None
    error_class: str | None = None


Transport = Callable[[HttpRequest, int], Any]


def bounded_response_headers(headers: Any) -> dict[str, str]:
    if not isinstance(headers, Mapping):
        return {}
    result: dict[str, str] = {}
    for index, (key, value) in enumerate(headers.items()):
        if index >= MAX_RESPONSE_HEADERS:
            break
        if not isinstance(key, str) or not key or len(key) > 128:
            continue
        if value is None:
            continue
        text_value = str(value)
        if len(text_value) > MAX_HEADER_VALUE_LENGTH:
            text_value = text_value[:MAX_HEADER_VALUE_LENGTH]
        result[key] = text_value
    return result


def response_wire_size(response: HttpResponse) -> int | None:
    if response.text is not None:
        try:
            return len(str(response.text).encode("utf-8", errors="strict"))
        except UnicodeEncodeError:
            return None
    body = response.body
    if isinstance(body, (bytes, bytearray)):
        return len(body)
    if isinstance(body, str):
        try:
            return len(body.encode("utf-8", errors="strict"))
        except UnicodeEncodeError:
            return None
    if isinstance(body, (dict, list)):
        try:
            raw = json.dumps(
                body,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8", errors="strict")
        except (TypeError, ValueError, UnicodeEncodeError):
            return None
        return len(raw)
    return 0


def response_text_prefix(response: HttpResponse, limit: int) -> str:
    """Return at most ``limit`` characters from a response without unbounded work."""
    bound = max(0, int(limit))
    if response.text is not None:
        return response.text[:bound]
    body = response.body
    if isinstance(body, (bytes, bytearray)):
        return bytes(body[:bound]).decode("utf-8", errors="ignore")
    if isinstance(body, str):
        return body[:bound]
    if isinstance(body, (dict, list)):
        try:
            raw = json.dumps(
                body,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            )
        except (TypeError, ValueError, RecursionError):
            return ""
        return raw[:bound]
    if body is None:
        return ""
    return str(body)[:bound]


class _CappedSocketReader:
    """Minimal file facade that never reads ahead from headers into the body."""

    def __init__(self, raw: Any, max_body_bytes: int) -> None:
        self._raw = raw
        self._max_body_bytes = max(0, int(max_body_bytes))
        self._body_consumed = 0

    def _body_remaining(self) -> int:
        return max(0, self._max_body_bytes - self._body_consumed)

    def readline(self, limit: int = -1) -> bytes:
        max_length = None if limit is None or int(limit) < 0 else int(limit)
        chunks = bytearray()
        while max_length is None or len(chunks) < max_length:
            byte = self._raw.read(1)
            if not byte:
                break
            chunks.extend(byte)
            if byte == b"\n":
                break
        return bytes(chunks)

    def read1(self, size: int = -1) -> bytes:
        if size is None or int(size) < 0:
            wanted = min(65536, self._body_remaining())
        else:
            wanted = min(int(size), self._body_remaining())
        if wanted <= 0:
            return b""
        data = self._raw.read(wanted)
        if not data:
            return b""
        if len(data) > wanted:
            data = data[:wanted]
        self._body_consumed += len(data)
        return data

    def read(self, size: int = -1) -> bytes:
        if size is None or int(size) < 0:
            wanted = self._body_remaining()
        else:
            wanted = min(int(size), self._body_remaining())
        if wanted <= 0:
            return b""
        chunks: list[bytes] = []
        total = 0
        while total < wanted:
            chunk = self._raw.read(wanted - total)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        data = b"".join(chunks)
        self._body_consumed += len(data)
        return data

    def close(self) -> None:
        try:
            self._raw.close()
        except Exception:
            pass


class _CappedHTTPResponse(http.client.HTTPResponse):
    def __init__(
        self,
        sock: Any,
        debuglevel: int = 0,
        method: str | None = None,
        url: str | None = None,
        *,
        response_limit: int,
    ) -> None:
        super().__init__(sock, debuglevel=debuglevel, method=method, url=url)
        buffered = self.fp
        detach = getattr(buffered, "detach", None)
        if callable(detach):
            raw = detach()
            try:
                buffered.close()
            except Exception:
                pass
            self.fp = _CappedSocketReader(raw, response_limit)
        else:
            self.fp = _CappedSocketReader(buffered, response_limit)


def _socket_for_connection(connection: Any, response: Any) -> Any:
    sock = getattr(connection, "sock", None)
    if sock is not None:
        return sock
    fp = getattr(response, "fp", None)
    raw = getattr(fp, "raw", getattr(fp, "_raw", None))
    return getattr(raw, "_sock", None)


def _set_socket_timeout(sock: Any, remaining_seconds: float) -> None:
    if sock is None:
        return
    try:
        sock.settimeout(max(0.001, float(remaining_seconds)))
    except OSError:
        pass


def _read_response_body(
    connection: Any,
    response: Any,
    *,
    cap: int,
    deadline: float,
    allow_partial: bool,
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    sock = _socket_for_connection(connection, response)
    read1 = getattr(response, "read1", None)
    reader = read1 if callable(read1) else response.read
    while total < cap:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if allow_partial:
                return b"".join(chunks)
            raise TimeoutError("response deadline exceeded")
        _set_socket_timeout(sock, remaining)
        amount = min(65536, cap - total)
        try:
            chunk = reader(amount)
        except (TimeoutError, socket.timeout, OSError, http.client.IncompleteRead):
            if allow_partial:
                return b"".join(chunks)
            raise
        if not chunk:
            break
        if not isinstance(chunk, (bytes, bytearray)):
            chunk = bytes(str(chunk), "utf-8", errors="ignore")
        remaining_bytes = cap - total
        if len(chunk) > remaining_bytes:
            chunk = chunk[:remaining_bytes]
        chunks.append(bytes(chunk))
        total += len(chunk)
        if time.monotonic() >= deadline:
            if allow_partial:
                return b"".join(chunks)
            raise TimeoutError("response deadline exceeded")
    if not allow_partial and total < cap:
        length = getattr(response, "length", None)
        if isinstance(length, int) and length > 0:
            raise http.client.IncompleteRead(b"".join(chunks))
    return b"".join(chunks)


def _child_exchange(
    request: HttpRequest,
    timeout_seconds: float,
    effective_limit: int,
) -> tuple[int | None, dict[str, str], bytes, str | None]:
    connection = None
    response = None
    try:
        connection = http.client.HTTPSConnection(
            request.host,
            request.port,
            timeout=max(0.001, timeout_seconds),
        )
        connection.response_class = functools.partial(
            _CappedHTTPResponse, response_limit=effective_limit + 1
        )
        connection.connect()
        connection.request(
            request.method,
            request.path,
            headers=dict(request.headers),
        )
        response = connection.getresponse()
        status = int(response.status)
        headers = bounded_response_headers(
            {key: value for key, value in response.getheaders()}
        )
        if status == 200:
            body = _read_response_body(
                connection,
                response,
                cap=effective_limit + 1,
                deadline=time.monotonic() + timeout_seconds,
                allow_partial=False,
            )
            return status, headers, body, None
        if status == 403:
            margin = min(0.25, max(0.03, timeout_seconds * 0.1))
            body = _read_response_body(
                connection,
                response,
                cap=effective_limit + 1,
                deadline=time.monotonic() + max(0.0, timeout_seconds - margin),
                allow_partial=True,
            )
            return status, headers, body, None
        # Status-only dispositions do not wait for a body that may stall.
        return status, headers, b"", None
    except (TimeoutError, socket.timeout):
        return None, {}, b"", "timeout"
    except http.client.IncompleteRead:
        return None, {}, b"", "network_error"
    except Exception:
        return None, {}, b"", "network_error"
    finally:
        try:
            if response is not None:
                response.close()
        except Exception:
            pass
        try:
            if connection is not None:
                connection.close()
        except Exception:
            pass


def _close_inherited_store_descriptors(keep_fds: set[int]) -> None:
    """Drop inherited regular-file store descriptors while preserving sockets/IPC."""
    keep = set(keep_fds) | {0, 1, 2}
    try:
        entries = os.listdir("/proc/self/fd")
    except OSError:
        return
    for name in entries:
        try:
            fd = int(name)
        except ValueError:
            continue
        if fd in keep:
            continue
        try:
            mode = os.fstat(fd).st_mode
        except OSError:
            continue
        if stat.S_ISSOCK(mode) or stat.S_ISCHR(mode) or stat.S_ISFIFO(mode):
            continue
        try:
            os.close(fd)
        except OSError:
            pass


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        try:
            written = os.write(fd, view)
        except InterruptedError:
            continue
        if written <= 0:
            raise OSError("short IPC write")
        view = view[written:]


def _child_send_result(fd: int, result: tuple[Any, ...]) -> None:
    try:
        payload = pickle.dumps(result, protocol=4)
    except Exception:
        payload = pickle.dumps((None, {}, b"", "network_error"), protocol=4)
    if len(payload) > MAX_IPC_RESULT_BYTES:
        payload = pickle.dumps((None, {}, b"", "network_error"), protocol=4)
    _write_all(fd, len(payload).to_bytes(4, "big") + payload)


def _wait_readable(fd: int, timeout: float) -> bool:
    if timeout <= 0:
        return False
    while True:
        try:
            readable, _, _ = select.select([fd], [], [], timeout)
            return bool(readable)
        except InterruptedError:
            continue
        except OSError as exc:
            if exc.errno == errno.EINTR:
                continue
            return False


def _reap_until(pid: int, deadline: float) -> bool:
    while True:
        try:
            waited, _status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            return True
        except InterruptedError:
            continue
        if waited == pid:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.001)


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


def https_transport(
    request: HttpRequest,
    timeout_ms: int,
    *,
    allowed_host: str,
    allowed_port: int = 443,
    max_response_bytes: int | None = None,
    monotonic: Callable[[], float] | None = None,
) -> HttpResponse:
    """Send one restricted GET with a hard child-process deadline and byte cap."""
    if (
        request.method != "GET"
        or request.scheme != "https"
        or request.host != allowed_host
        or request.port != allowed_port
        or not isinstance(request.path, str)
        or not request.path.startswith("/")
        or any(ch in request.path for ch in ("\r", "\n"))
    ):
        return HttpResponse(status=None, error_class="network_error")
    requested_limit = (
        int(max_response_bytes)
        if max_response_bytes is not None
        else int(getattr(request, "max_response_bytes", MAX_PROVIDER_RESPONSE_BYTES))
    )
    effective_limit = max(1, min(requested_limit, MAX_PROVIDER_RESPONSE_BYTES))
    timeout_seconds = max(1, int(timeout_ms)) / 1000.0
    mono = monotonic if monotonic is not None else time.monotonic
    real_deadline = time.monotonic() + timeout_seconds
    logical_deadline = mono() + timeout_seconds
    try:
        read_fd, write_fd = os.pipe()
    except OSError:
        return HttpResponse(status=None, error_class="network_error")
    try:
        pid = os.fork()
    except OSError:
        os.close(read_fd)
        os.close(write_fd)
        return HttpResponse(status=None, error_class="network_error")

    if pid == 0:
        try:
            os.close(read_fd)
            _close_inherited_store_descriptors({write_fd})
            result = _child_exchange(request, timeout_seconds, effective_limit)
            _child_send_result(write_fd, result)
        except BaseException:
            pass
        finally:
            try:
                os.close(write_fd)
            except OSError:
                pass
            os._exit(0)

    os.close(write_fd)
    child_reaped = False
    try:
        # Poll against both the real and injected monotonic clocks.
        buffer_result: tuple[Any, ...] | None = None
        timed_out = False
        malformed = False
        payload_buffer = bytearray()
        expected: int | None = None
        while True:
            remaining_real = real_deadline - time.monotonic()
            remaining_logical = logical_deadline - mono()
            remaining = min(remaining_real, remaining_logical)
            if remaining <= 0:
                timed_out = True
                break
            if not _wait_readable(read_fd, remaining):
                continue
            try:
                chunk = os.read(read_fd, 65536)
            except InterruptedError:
                continue
            except OSError:
                malformed = True
                break
            if not chunk:
                malformed = True
                break
            payload_buffer.extend(chunk)
            if expected is None and len(payload_buffer) >= 4:
                expected = int.from_bytes(payload_buffer[:4], "big")
                if expected <= 0 or expected > MAX_IPC_RESULT_BYTES:
                    malformed = True
                    break
            if expected is not None and len(payload_buffer) >= 4 + expected:
                try:
                    loaded = pickle.loads(bytes(payload_buffer[4 : 4 + expected]))
                except Exception:
                    malformed = True
                    break
                if isinstance(loaded, tuple) and len(loaded) == 4:
                    buffer_result = loaded
                else:
                    malformed = True
                break
        if timed_out or malformed or buffer_result is None:
            _terminate_and_reap(pid)
            child_reaped = True
            if timed_out:
                return HttpResponse(status=None, error_class="timeout")
            return HttpResponse(status=None, error_class="network_error")
        reaped = _reap_until(pid, min(real_deadline, time.monotonic() + 0.05))
        if not reaped:
            _terminate_and_reap(pid)
        child_reaped = True
        status, headers, body, error_class = buffer_result
        if error_class:
            return HttpResponse(status=None, error_class=str(error_class))
        return HttpResponse(
            status=status,
            headers=bounded_response_headers(headers),
            body=body,
        )
    finally:
        try:
            os.close(read_fd)
        except OSError:
            pass
        if not child_reaped:
            _terminate_and_reap(pid)
