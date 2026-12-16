"""Bounded one-attempt HTTPS transport shared by provider acquisition adapters."""

from __future__ import annotations

import http.client
import json
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from quality.models import MAX_PROVIDER_RESPONSE_BYTES

MAX_RESPONSE_HEADERS = 64
MAX_HEADER_VALUE_LENGTH = 1024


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


def _response_socket(connection: Any, response: Any) -> Any:
    sock = getattr(connection, "sock", None)
    if sock is not None:
        return sock
    fp = getattr(response, "fp", None)
    raw = getattr(fp, "raw", None)
    return getattr(raw, "_sock", None)


def _set_socket_timeout(sock: Any, remaining_seconds: float) -> None:
    if sock is None:
        return
    try:
        sock.settimeout(max(0.001, float(remaining_seconds)))
    except OSError:
        pass


class _DeadlineExceeded(Exception):
    pass


def _read_bounded_response(
    connection: Any,
    response: Any,
    *,
    effective_limit: int,
    deadline: float,
    mono: Callable[[], float],
    expired: threading.Event,
) -> bytes:
    cap = effective_limit + 1
    chunks: list[bytes] = []
    total = 0
    sock = _response_socket(connection, response)
    read1 = getattr(response, "read1", None)
    reader = read1 if callable(read1) else response.read
    while total < cap:
        remaining = deadline - mono()
        if remaining <= 0 or expired.is_set():
            raise _DeadlineExceeded()
        _set_socket_timeout(sock, remaining)
        amount = min(65536, cap - total)
        chunk = reader(amount)
        if not chunk:
            break
        if not isinstance(chunk, (bytes, bytearray)):
            chunk = bytes(str(chunk), "utf-8", errors="ignore")
        remaining_bytes = cap - total
        if len(chunk) > remaining_bytes:
            chunk = chunk[:remaining_bytes]
        chunks.append(bytes(chunk))
        total += len(chunk)
        if mono() >= deadline or expired.is_set():
            raise _DeadlineExceeded()
    return b"".join(chunks)


def https_transport(
    request: HttpRequest,
    timeout_ms: int,
    *,
    allowed_host: str,
    allowed_port: int = 443,
    max_response_bytes: int | None = None,
    monotonic: Callable[[], float] | None = None,
) -> HttpResponse:
    """Send one restricted GET and enforce both the byte cap and total deadline."""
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
    mono = monotonic if monotonic is not None else time.monotonic
    timeout_seconds = max(1, int(timeout_ms)) / 1000.0
    deadline = mono() + timeout_seconds
    expired = threading.Event()
    connection = http.client.HTTPSConnection(
        request.host,
        request.port,
        timeout=max(0.001, timeout_seconds),
    )

    def _abort() -> None:
        expired.set()
        try:
            connection.close()
        except Exception:
            pass

    timer = threading.Timer(timeout_seconds, _abort)
    timer.daemon = True
    timer.start()
    response = None
    try:
        if getattr(connection, "sock", None) is None and hasattr(connection, "connect"):
            remaining = deadline - mono()
            if remaining <= 0:
                return HttpResponse(status=None, error_class="timeout")
            try:
                connection.timeout = max(0.001, remaining)
            except Exception:
                pass
            connection.connect()
        if expired.is_set() or mono() >= deadline:
            return HttpResponse(status=None, error_class="timeout")
        sock = getattr(connection, "sock", None)
        _set_socket_timeout(sock, deadline - mono())
        connection.request(
            request.method,
            request.path,
            headers=dict(request.headers),
        )
        if expired.is_set() or mono() >= deadline:
            return HttpResponse(status=None, error_class="timeout")
        sock = getattr(connection, "sock", None)
        _set_socket_timeout(sock, deadline - mono())
        response = connection.getresponse()
        status = int(response.status)
        headers = bounded_response_headers(
            {key: value for key, value in response.getheaders()}
        )
        body = _read_bounded_response(
            connection,
            response,
            effective_limit=effective_limit,
            deadline=deadline,
            mono=mono,
            expired=expired,
        )
        if expired.is_set() or mono() >= deadline:
            return HttpResponse(status=None, error_class="timeout")
        return HttpResponse(status=status, headers=headers, body=body)
    except _DeadlineExceeded:
        return HttpResponse(status=None, error_class="timeout")
    except (TimeoutError, socket.timeout):
        return HttpResponse(status=None, error_class="timeout")
    except Exception:
        if expired.is_set() or mono() >= deadline:
            return HttpResponse(status=None, error_class="timeout")
        return HttpResponse(status=None, error_class="network_error")
    finally:
        timer.cancel()
        try:
            if response is not None:
                response.close()
        except Exception:
            pass
        try:
            connection.close()
        except Exception:
            pass
