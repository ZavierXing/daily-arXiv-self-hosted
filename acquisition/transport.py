"""Bounded one-attempt HTTPS transport shared by provider acquisition adapters."""

from __future__ import annotations

import errno
import functools
import http.client
import json
import math
import os
import pickle
import re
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
MAX_IPC_FRAME_BYTES = MAX_PROVIDER_RESPONSE_BYTES + 128 * 1024
MAX_HTTP_FRAMING_BYTES = 64 * 1024
MAX_CHUNK_SIZE_LINE_BYTES = 1024
MAX_TRAILER_LINE_BYTES = 8192
MAX_BODY_CHUNK_BYTES = 4096
_HEX_CHUNK_SIZE_RE = re.compile(rb"\A[0-9A-Fa-f]+\Z")
_TRAILER_FIELD_NAME_RE = re.compile(rb"\A[!#$%&'*+\-.^_`|~0-9A-Za-z]+\Z")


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


_PROTOCOL_HEADER_NAMES = frozenset(
    {
        "retry-after",
        "x-ratelimit-remaining",
        "x-ratelimit-reset",
        "x-ratelimit-limit",
        "x-ratelimit-used",
        "location",
    }
)


def bounded_response_headers(headers: Any) -> dict[str, str]:
    if not isinstance(headers, Mapping):
        return {}
    entries: list[tuple[str, str, str]] = []
    for key, value in headers.items():
        if not isinstance(key, str) or not key or len(key) > 128:
            continue
        if value is None:
            continue
        text_value = str(value)
        if len(text_value) > MAX_HEADER_VALUE_LENGTH:
            text_value = text_value[:MAX_HEADER_VALUE_LENGTH]
        entries.append((key, text_value, key.strip().lower()))
    ordered = [
        entry for entry in entries if entry[2] in _PROTOCOL_HEADER_NAMES
    ] + [entry for entry in entries if entry[2] not in _PROTOCOL_HEADER_NAMES]
    result: dict[str, str] = {}
    for key, text_value, _lower in ordered:
        if len(result) >= MAX_RESPONSE_HEADERS:
            break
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


class _HeaderSocketReader:
    """Header file facade that consumes exactly one byte at a time (no body read-ahead)."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw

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

    def read(self, size: int = -1) -> bytes:
        if size is None or int(size) < 0:
            size = 1
        return self._raw.read(int(size))

    def close(self) -> None:
        try:
            self._raw.close()
        except Exception:
            pass


def _read_validated_headers(fp: Any) -> list[tuple[str, str]]:
    """Read and strictly validate the complete initial header block."""
    headers: list[tuple[str, str]] = []
    while True:
        line = fp.readline(http.client._MAXLINE + 1)
        if len(line) > http.client._MAXLINE:
            raise http.client.LineTooLong("header line")
        if not line:
            raise _BodyStreamError("network_error")
        if line in (b"\r\n", b"\n"):
            break
        if line.endswith(b"\r\n"):
            content = line[:-2]
        elif line.endswith(b"\n"):
            content = line[:-1]
        else:
            raise _BodyStreamError("network_error")
        if b"\r" in content or b"\n" in content:
            raise _BodyStreamError("network_error")
        if content.startswith((b" ", b"\t")):
            if not headers:
                raise _BodyStreamError("network_error")
            continuation_bytes = content.lstrip(b" \t")
            if any(
                (byte < 0x20 and byte != 0x09) or byte == 0x7F
                for byte in continuation_bytes
            ):
                raise _BodyStreamError("network_error")
            continuation = content.strip(b" \t").decode("iso-8859-1")
            name, value = headers[-1]
            headers[-1] = (name, (value + " " + continuation).strip())
            continue
        colon = content.find(b":")
        if colon <= 0:
            raise _BodyStreamError("network_error")
        raw_name = content[:colon]
        if _TRAILER_FIELD_NAME_RE.fullmatch(raw_name) is None:
            raise _BodyStreamError("network_error")
        raw_value = content[colon + 1 :]
        if any(
            (byte < 0x20 and byte != 0x09) or byte == 0x7F
            for byte in raw_value
        ):
            raise _BodyStreamError("network_error")
        headers.append(
            (
                raw_name.decode("ascii"),
                raw_value.decode("iso-8859-1").strip(" \t"),
            )
        )
        if len(headers) > http.client._MAXHEADERS:
            raise http.client.HTTPException("got too many headers")
    return headers


class _HeaderHTTPResponse(http.client.HTTPResponse):
    def __init__(
        self,
        sock: Any,
        debuglevel: int = 0,
        method: str | None = None,
        url: str | None = None,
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
            self.fp = _HeaderSocketReader(raw)
        else:
            self.fp = _HeaderSocketReader(buffered)
        self._validated_headers: list[tuple[str, str]] = []

    def begin(self) -> None:
        if self.headers is not None:
            return
        while True:
            version, status, reason = self._read_status()
            if status != http.client.CONTINUE:
                break
            _read_validated_headers(self.fp)
        self.code = self.status = status
        self.reason = reason.strip()
        if version in ("HTTP/1.0", "HTTP/0.9"):
            self.version = 10
        elif version.startswith("HTTP/1."):
            self.version = 11
        else:
            raise http.client.UnknownProtocol(version)
        validated = _read_validated_headers(self.fp)
        self._validated_headers = validated
        message = http.client.HTTPMessage()
        for name, value in validated:
            message.add_header(name, value)
        self.headers = self.msg = message
        tr_enc = self.headers.get("transfer-encoding")
        if tr_enc and tr_enc.lower() == "chunked":
            self.chunked = True
            self.chunk_left = None
        else:
            self.chunked = False
        self.will_close = self._check_close()
        self.length = None
        length = self.headers.get("content-length")
        if length and not self.chunked:
            try:
                self.length = int(length)
            except ValueError:
                self.length = None
            else:
                if self.length < 0:
                    self.length = None
        else:
            self.length = None
        if (
            status == http.client.NO_CONTENT
            or status == http.client.NOT_MODIFIED
            or 100 <= status < 200
            or self._method == "HEAD"
        ):
            self.length = 0
        if (
            not self.will_close
            and not self.chunked
            and self.length is None
        ):
            self.will_close = True


def _raw_from_response(response: Any) -> Any:
    fp = getattr(response, "fp", None)
    raw = getattr(fp, "_raw", None)
    return raw if raw is not None else fp


def _socket_for_connection(connection: Any) -> Any:
    return getattr(connection, "sock", None)


def _set_socket_timeout(sock: Any, remaining_seconds: float) -> None:
    if sock is None:
        return
    try:
        sock.settimeout(max(0.001, float(remaining_seconds)))
    except OSError:
        pass


class _BodyStreamError(Exception):
    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


def _read_raw_chunk(
    raw: Any,
    sock: Any,
    amount: int,
    deadline: float,
) -> bytes:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise _BodyStreamError("timeout")
    _set_socket_timeout(sock, remaining)
    try:
        data = raw.read(amount)
    except (TimeoutError, socket.timeout):
        raise _BodyStreamError("timeout")
    except (OSError, ValueError):
        raise _BodyStreamError("network_error")
    if not data:
        return b""
    if not isinstance(data, (bytes, bytearray)):
        data = bytes(str(data), "utf-8", errors="ignore")
    return bytes(data)


def _read_line_crlf(
    raw: Any,
    sock: Any,
    *,
    max_length: int,
    deadline: float,
    framing: list[int],
) -> bytes:
    chunks = bytearray()
    while len(chunks) <= max_length:
        byte = _read_raw_chunk(raw, sock, 1, deadline)
        if not byte:
            raise _BodyStreamError("network_error")
        framing[0] += len(byte)
        if framing[0] > MAX_HTTP_FRAMING_BYTES:
            raise _BodyStreamError("network_error")
        chunks.extend(byte)
        if byte == b"\n":
            if not chunks.endswith(b"\r\n"):
                raise _BodyStreamError("network_error")
            return bytes(chunks[:-2])
    raise _BodyStreamError("network_error")


def _read_exact_framing(
    raw: Any,
    sock: Any,
    amount: int,
    *,
    deadline: float,
    framing: list[int],
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while total < amount:
        data = _read_raw_chunk(raw, sock, amount - total, deadline)
        if not data:
            raise _BodyStreamError("network_error")
        framing[0] += len(data)
        if framing[0] > MAX_HTTP_FRAMING_BYTES:
            raise _BodyStreamError("network_error")
        chunks.append(data)
        total += len(data)
    return b"".join(chunks)


def _stream_entity_exact(
    raw: Any,
    sock: Any,
    amount: int,
    *,
    deadline: float,
    on_data: Callable[[bytes], None],
) -> None:
    remaining_amount = amount
    while remaining_amount > 0:
        piece = _read_raw_chunk(
            raw, sock, min(MAX_BODY_CHUNK_BYTES, remaining_amount), deadline
        )
        if not piece:
            raise _BodyStreamError("network_error")
        if len(piece) > remaining_amount:
            piece = piece[:remaining_amount]
        remaining_amount -= len(piece)
        on_data(piece)


def _stream_entity_until_eof_or_cap(
    raw: Any,
    sock: Any,
    cap: int,
    *,
    deadline: float,
    on_data: Callable[[bytes], None],
) -> None:
    total = 0
    while total < cap:
        piece = _read_raw_chunk(raw, sock, min(MAX_BODY_CHUNK_BYTES, cap - total), deadline)
        if not piece:
            return
        if len(piece) > cap - total:
            piece = piece[: cap - total]
        total += len(piece)
        on_data(piece)


def _extract_framing_headers(
    raw_headers: list[tuple[str, str]],
) -> tuple[bool, int | None]:
    content_lengths: list[str] = []
    transfer_encodings: list[str] = []
    for raw_name, raw_value in raw_headers:
        name = str(raw_name).strip().lower()
        value = str(raw_value).strip()
        if name == "content-length":
            content_lengths.append(value)
        elif name == "transfer-encoding":
            transfer_encodings.append(value.lower())
    if content_lengths and transfer_encodings:
        raise _BodyStreamError("network_error")
    chunked = False
    if transfer_encodings:
        if len(transfer_encodings) != 1 or transfer_encodings[0] != "chunked":
            raise _BodyStreamError("network_error")
        chunked = True
    content_length: int | None = None
    if content_lengths:
        tokens: list[str] = []
        for value in content_lengths:
            for token in value.split(","):
                stripped = token.strip()
                if not stripped or not stripped.isdigit():
                    raise _BodyStreamError("network_error")
                tokens.append(stripped)
        if not tokens or len(set(tokens)) != 1:
            raise _BodyStreamError("network_error")
        content_length = int(tokens[0])
    return chunked, content_length


def _stream_response_body(
    response: Any,
    *,
    chunked: bool,
    content_length: int | None,
    cap: int,
    deadline: float,
    sock: Any,
    allow_partial: bool,
    on_data: Callable[[bytes], None],
) -> None:
    """Stream a complete (or bounded-partial for 403) decoded entity body."""
    raw = _raw_from_response(response)

    try:
        if chunked:
            body_total = 0
            framing = [0]
            while True:
                line = _read_line_crlf(
                    raw,
                    sock,
                    max_length=MAX_CHUNK_SIZE_LINE_BYTES,
                    deadline=deadline,
                    framing=framing,
                )
                size_token = line.split(b";", 1)[0].strip()
                if _HEX_CHUNK_SIZE_RE.fullmatch(size_token) is None:
                    raise _BodyStreamError("network_error")
                chunk_size = int(size_token, 16)
                if chunk_size == 0:
                    while True:
                        trailer = _read_line_crlf(
                            raw,
                            sock,
                            max_length=MAX_TRAILER_LINE_BYTES,
                            deadline=deadline,
                            framing=framing,
                        )
                        if trailer == b"":
                            return
                        colon = trailer.find(b":")
                        if colon <= 0:
                            raise _BodyStreamError("network_error")
                        if (
                            _TRAILER_FIELD_NAME_RE.fullmatch(trailer[:colon])
                            is None
                        ):
                            raise _BodyStreamError("network_error")
                remaining_cap = cap - body_total
                if remaining_cap <= 0:
                    return
                if chunk_size >= remaining_cap:
                    _stream_entity_exact(
                        raw,
                        sock,
                        remaining_cap,
                        deadline=deadline,
                        on_data=on_data,
                    )
                    return
                _stream_entity_exact(
                    raw,
                    sock,
                    chunk_size,
                    deadline=deadline,
                    on_data=on_data,
                )
                body_total += chunk_size
                delimiter = _read_exact_framing(
                    raw, sock, 2, deadline=deadline, framing=framing
                )
                if delimiter != b"\r\n":
                    raise _BodyStreamError("network_error")

        if content_length is not None:
            target = min(content_length, cap)
            _stream_entity_exact(
                raw,
                sock,
                target,
                deadline=deadline,
                on_data=on_data,
            )
            return

        _stream_entity_until_eof_or_cap(
            raw,
            sock,
            cap,
            deadline=deadline,
            on_data=on_data,
        )
    except _BodyStreamError:
        if allow_partial:
            return
        raise


def _set_parent_death_signal(parent_pid: int) -> None:
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG
    except Exception:
        pass
    try:
        if os.getppid() != parent_pid:
            os._exit(0)
    except Exception:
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


def _child_send_frame(fd: int, frame: tuple[Any, ...]) -> None:
    payload = pickle.dumps(frame, protocol=4)
    if len(payload) > MAX_IPC_FRAME_BYTES:
        payload = pickle.dumps(("error", "network_error"), protocol=4)
    _write_all(fd, len(payload).to_bytes(4, "big") + payload)


def _child_exchange(
    request: HttpRequest,
    timeout_seconds: float,
    effective_limit: int,
    write_fd: int,
    *,
    deadline_mono: float | None = None,
) -> None:
    connection = None
    response = None
    deadline = (
        float(deadline_mono)
        if deadline_mono is not None
        else time.monotonic() + max(0.001, timeout_seconds)
    )
    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("child request deadline exceeded")
        connection_cls = (
            http.client.HTTPSConnection
            if request.scheme == "https"
            else http.client.HTTPConnection
        )
        connection = connection_cls(
            request.host,
            request.port,
            timeout=max(0.001, remaining),
        )
        connection.response_class = _HeaderHTTPResponse
        connection.connect()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("child request deadline exceeded")
        sock = _socket_for_connection(connection)
        if sock is not None:
            try:
                sock.settimeout(max(0.001, remaining))
            except OSError:
                pass
        connection.request(
            request.method,
            request.path,
            headers=dict(request.headers),
        )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("child request deadline exceeded")
        if sock is not None:
            try:
                sock.settimeout(max(0.001, remaining))
            except OSError:
                pass
        response = connection.getresponse()
        status = int(response.status)
        raw_headers = list(
            getattr(response, "_validated_headers", None)
            or list(response.getheaders())
        )
        chunked, content_length = _extract_framing_headers(raw_headers)
        headers = bounded_response_headers(
            {key: value for key, value in raw_headers}
        )
        _child_send_frame(write_fd, ("headers", status, headers))
        if status in (200, 403):
            _stream_response_body(
                response,
                chunked=chunked,
                content_length=content_length,
                cap=effective_limit + 1,
                deadline=deadline,
                sock=sock,
                allow_partial=(status == 403),
                on_data=lambda chunk: _child_send_frame(write_fd, ("body", chunk)),
            )
        _child_send_frame(write_fd, ("end", None))
    except _BodyStreamError as exc:
        try:
            _child_send_frame(write_fd, ("error", exc.kind))
        except Exception:
            pass
    except (TimeoutError, socket.timeout):
        try:
            _child_send_frame(write_fd, ("error", "timeout"))
        except Exception:
            pass
    except Exception:
        try:
            _child_send_frame(write_fd, ("error", "network_error"))
        except Exception:
            pass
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
    allowed_scheme: str = "https",
    max_response_bytes: int | None = None,
    allowed_max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES,
    monotonic: Callable[[], float] | None = None,
    inherited_lock_fds: tuple[int, ...] = (),
    deadline_mono: float | None = None,
) -> HttpResponse:
    """Send one restricted GET with a hard child-process deadline and byte cap."""
    if (
        request.method != "GET"
        or request.scheme != allowed_scheme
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
    try:
        hard_limit = int(allowed_max_response_bytes)
    except (TypeError, ValueError):
        return HttpResponse(status=None, error_class="network_error")
    if hard_limit <= 0:
        return HttpResponse(status=None, error_class="network_error")
    effective_limit = max(1, min(requested_limit, hard_limit))
    try:
        timeout_int = int(timeout_ms)
    except (TypeError, ValueError):
        return HttpResponse(status=None, error_class="network_error")
    if timeout_int <= 0 and deadline_mono is None:
        return HttpResponse(status=None, error_class="timeout")
    timeout_seconds = max(0.0, timeout_int / 1000.0)
    mono = monotonic if monotonic is not None else time.monotonic
    if deadline_mono is not None:
        try:
            absolute_deadline = float(deadline_mono)
        except (TypeError, ValueError):
            return HttpResponse(status=None, error_class="network_error")
        if not math.isfinite(absolute_deadline):
            return HttpResponse(status=None, error_class="network_error")
        remaining = absolute_deadline - time.monotonic()
        if remaining <= 0:
            return HttpResponse(status=None, error_class="timeout")
        timeout_seconds = min(timeout_seconds, remaining)
        real_deadline = absolute_deadline
        logical_deadline = min(
            mono() + max(0.0, remaining), absolute_deadline
        )
    else:
        if timeout_seconds <= 0:
            return HttpResponse(status=None, error_class="timeout")
        real_deadline = time.monotonic() + timeout_seconds
        logical_deadline = mono() + timeout_seconds
    try:
        read_fd, write_fd = os.pipe()
    except OSError:
        return HttpResponse(status=None, error_class="network_error")
    parent_pid = os.getpid()
    try:
        pid = os.fork()
    except OSError:
        os.close(read_fd)
        os.close(write_fd)
        return HttpResponse(status=None, error_class="network_error")

    if pid == 0:
        try:
            os.close(read_fd)
            _set_parent_death_signal(parent_pid)
            _close_inherited_store_descriptors(
                {write_fd, *inherited_lock_fds}
            )
            _child_exchange(
                request,
                timeout_seconds,
                effective_limit,
                write_fd,
                deadline_mono=real_deadline if deadline_mono is not None else None,
            )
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
        payload_buffer = bytearray()
        headers_frame: tuple[int | None, dict[str, str]] | None = None
        body_parts: list[bytes] = []
        body_total = 0
        final_kind: str | None = None
        final_error: str | None = None
        timed_out = False
        malformed = False

        def drain_frames() -> bool:
            nonlocal headers_frame, body_total, final_kind, final_error, malformed
            while len(payload_buffer) >= 4:
                frame_length = int.from_bytes(payload_buffer[:4], "big")
                if frame_length <= 0 or frame_length > MAX_IPC_FRAME_BYTES:
                    malformed = True
                    return True
                if len(payload_buffer) < 4 + frame_length:
                    return False
                payload = bytes(payload_buffer[4 : 4 + frame_length])
                del payload_buffer[: 4 + frame_length]
                try:
                    frame = pickle.loads(payload)
                except Exception:
                    malformed = True
                    return True
                if not isinstance(frame, tuple) or not frame:
                    malformed = True
                    return True
                kind = frame[0]
                if kind == "headers" and len(frame) == 3:
                    status, header_map = frame[1], frame[2]
                    if status is not None and (
                        isinstance(status, bool) or not isinstance(status, int)
                    ):
                        malformed = True
                        return True
                    headers_frame = (
                        status,
                        bounded_response_headers(header_map),
                    )
                elif kind == "body" and len(frame) == 2 and isinstance(
                    frame[1], (bytes, bytearray)
                ):
                    chunk = bytes(frame[1])
                    remaining_cap = effective_limit + 1 - body_total
                    if remaining_cap > 0 and chunk:
                        chunk = chunk[:remaining_cap]
                        body_parts.append(chunk)
                        body_total += len(chunk)
                elif kind == "end" and len(frame) == 2:
                    final_kind = "end"
                    return True
                elif kind == "error" and len(frame) == 2:
                    final_kind = "error"
                    final_error = str(frame[1])
                    return True
                else:
                    malformed = True
                    return True
            return False

        while True:
            if drain_frames():
                break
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

        if final_kind is not None and not malformed:
            reaped = _reap_until(
                pid, min(real_deadline, time.monotonic() + 0.05)
            )
            if not reaped:
                _terminate_and_reap(pid)
            child_reaped = True
            body = b"".join(body_parts)
            if final_kind == "end":
                if headers_frame is None:
                    return HttpResponse(status=None, error_class="network_error")
                status, headers = headers_frame
                return HttpResponse(status=status, headers=headers, body=body)
            if headers_frame is not None and headers_frame[0] != 200:
                status, headers = headers_frame
                return HttpResponse(status=status, headers=headers, body=body)
            code = final_error if final_error in ("timeout", "network_error") else "network_error"
            return HttpResponse(status=None, error_class=code)

        _terminate_and_reap(pid)
        child_reaped = True
        body = b"".join(body_parts)
        if headers_frame is not None and headers_frame[0] not in (None, 200):
            status, headers = headers_frame
            return HttpResponse(status=status, headers=headers, body=body)
        if timed_out and not malformed:
            return HttpResponse(status=None, error_class="timeout")
        return HttpResponse(status=None, error_class="network_error")
    finally:
        try:
            os.close(read_fd)
        except OSError:
            pass
        if not child_reaped:
            _terminate_and_reap(pid)
