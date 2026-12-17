"""Shared cross-process attempt pacing and session seam for arXiv HTTP requests."""

from __future__ import annotations

import email.utils
import json
import math
import os
import re
import signal
import sqlite3
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timezone
from typing import Any, Callable, Mapping
from urllib.parse import parse_qs, urljoin, urlsplit

import arxiv
import requests
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict

from quality.models import MAX_ARXIV_RESPONSE_BYTES
from quality.outcomes import parse_provider_arxiv_id
from quality.storage import allocate_fetch_token
from storage.config import get_lock_path
from acquisition.admission import SendRefused
from storage.db import write_tx
from acquisition.transport import HttpRequest, https_transport
from storage.locks import (
    BoundedIOTimeoutError,
    LockAcquisitionError,
    acquire_handoff_lock_fd,
    file_lock,
    release_handoff_lock_fd,
)
from storage.schema import dumps_json_strict, parse_json_strict

ARXIV_API_HOST = "export.arxiv.org"
ARXIV_API_PATH = "/api/query"
ARXIV_ADMISSION_LOCK = "arxiv-admission"
ARXIV_PRODUCER_INTENT_LOCK = "arxiv-producer-intent"
ARXIV_RUN_PERMIT_LOCK = "arxiv-attempt-permit"
ARXIV_ATTEMPT_STATE_KEY = "arxiv_attempt_state_v1"
ARXIV_COOLDOWN_HINT_FILENAME = "arxiv_attempt_cooldown_v1.json"
MAX_ARXIV_QUERY_URL_LENGTH = 4096
MAX_ARXIV_ID_LIST_ENTRIES = 200
MAX_ARXIV_QUERY_RESULTS = 2000
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_PRODUCER_QUERY_RE = re.compile(
    r"\Acat:[A-Za-z0-9._-]+(?: AND (?:submittedDate|lastUpdatedDate):"
    r"\[\d{12} TO \d{12}\])?\Z"
)
_ALLOWED_QUERY_KEYS = frozenset(
    {
        "search_query",
        "id_list",
        "sortBy",
        "sortOrder",
        "start",
        "max_results",
    }
)
_ALLOWED_SORT_BY = frozenset({"relevance", "lastUpdatedDate", "submittedDate"})
_ALLOWED_SORT_ORDER = frozenset({"ascending", "descending"})


class ArxivAttemptError(RuntimeError):
    """Base class for rejected or failed attempt-layer operations."""


class ArxivAttemptTimeout(TimeoutError):
    """Raised when an attempt or bounded backfill wait exceeds its deadline."""


class ArxivAttemptRejected(ArxivAttemptError):
    """Raised when a destination or query is not approved for arXiv metadata."""


class ArxivAttemptResponseTooLarge(ArxivAttemptError):
    """Raised when an arXiv Atom response exceeds the bounded page limit."""


@dataclass(frozen=True)
class ArxivAttemptConfig:
    spacing_ms: int = 3000
    timeout_ms: int = 45_000
    backfill_wait_ms: int = 30_000
    max_redirects: int = 3
    cooldown_429_ms: int = 60_000
    cooldown_503_ms: int = 10_000
    poll_interval_ms: int = 20
    max_retry_after_ms: int = 3_600_000

    def __post_init__(self) -> None:
        for name in (
            "spacing_ms",
            "cooldown_429_ms",
            "cooldown_503_ms",
            "max_retry_after_ms",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer")
        for name in ("timeout_ms", "backfill_wait_ms", "max_redirects", "poll_interval_ms"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")

    @classmethod
    def from_env(
        cls,
        *,
        default_spacing_ms: int | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> "ArxivAttemptConfig":
        env = os.environ if environ is None else environ

        def parse(name: str, default: int) -> int:
            raw = env.get(name, "").strip()
            if not raw:
                return default
            try:
                return int(raw)
            except ValueError as exc:
                raise ValueError(f"{name} must be an integer") from exc

        spacing_default = (
            cls.spacing_ms if default_spacing_ms is None else int(default_spacing_ms)
        )
        return cls(
            spacing_ms=parse("ARXIV_ATTEMPT_SPACING_MS", spacing_default),
            timeout_ms=parse("ARXIV_ATTEMPT_TIMEOUT_MS", cls.timeout_ms),
            backfill_wait_ms=parse(
                "ARXIV_ATTEMPT_BACKFILL_WAIT_MS", cls.backfill_wait_ms
            ),
            max_redirects=parse("ARXIV_ATTEMPT_MAX_REDIRECTS", cls.max_redirects),
            cooldown_429_ms=parse(
                "ARXIV_ATTEMPT_COOLDOWN_429_MS", cls.cooldown_429_ms
            ),
            cooldown_503_ms=parse(
                "ARXIV_ATTEMPT_COOLDOWN_503_MS", cls.cooldown_503_ms
            ),
            poll_interval_ms=parse(
                "ARXIV_ATTEMPT_POLL_INTERVAL_MS", cls.poll_interval_ms
            ),
        )


@dataclass(frozen=True)
class ArxivAttemptReceipt:
    url: str
    fetch_token: int
    received_at_ms: int
    status_code: int | None


@dataclass(frozen=True)
class ArxivAttemptRecord:
    url: str
    mode: str
    fetch_token: int
    admitted_at_ms: int
    received_at_ms: int | None
    status_code: int | None
    hop: int


def _default_epoch_ms() -> int:
    return int(time.time() * 1000)


def _extra_loopback_origin(client: Any) -> tuple[str, str, int | None] | None:
    fmt = str(getattr(client, "query_url_format", "") or "")
    if fmt:
        sample = fmt.split("{", 1)[0]
        try:
            parsed = urlsplit(sample)
        except ValueError:
            parsed = None
        if parsed is not None and parsed.scheme == "http":
            host = (parsed.hostname or "").lower()
            if host in ("127.0.0.1", "localhost") and parsed.path.rstrip(
                "/"
            ) == ARXIV_API_PATH.rstrip("/"):
                try:
                    port = parsed.port
                except ValueError:
                    port = None
                else:
                    return "http", host, port
    return None


def _normalize_loopback_origin(
    origin: str | tuple[str, str, int | None] | None,
) -> tuple[str, str, int | None] | None:
    if origin is None:
        return None
    if isinstance(origin, str):
        raw = origin.strip()
        try:
            parsed = urlsplit(raw)
            host = (parsed.hostname or "").lower()
            port = parsed.port
        except ValueError as exc:
            raise ValueError("invalid loopback origin") from exc
        scheme = parsed.scheme.lower()
        if (
            scheme not in ("http", "https")
            or host not in ("127.0.0.1", "localhost")
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in ("", "/")
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("loopback_origin must be an explicit loopback origin")
    else:
        try:
            raw_scheme, raw_host, port = origin
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid loopback origin tuple") from exc
        scheme = str(raw_scheme).lower()
        host = str(raw_host).lower()
        if scheme not in ("http", "https") or host not in (
            "127.0.0.1",
            "localhost",
        ):
            raise ValueError("loopback_origin must be an explicit loopback origin")
    if isinstance(port, bool) or (
        port is not None and (not isinstance(port, int) or port < 1 or port > 65535)
    ):
        raise ValueError("loopback origin port must be an integer in 1..65535")
    return scheme, host, port


def validate_arxiv_query_url(
    url: str,
    *,
    extra_loopback_origin: tuple[str, str, int | None] | None = None,
) -> str:
    """Validate an approved arXiv metadata endpoint and query shape."""
    if not isinstance(url, str) or not url or len(url) > MAX_ARXIV_QUERY_URL_LENGTH:
        raise ArxivAttemptRejected("invalid arXiv query URL")
    if any(ch.isspace() for ch in url) or "#" in url:
        raise ArxivAttemptRejected("invalid arXiv query URL")
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise ArxivAttemptRejected("invalid arXiv query URL") from exc
    if parsed.username is not None or parsed.password is not None:
        raise ArxivAttemptRejected("credentials are not allowed in arXiv URL")
    if parsed.fragment or parsed.path != ARXIV_API_PATH:
        raise ArxivAttemptRejected("unapproved arXiv metadata path")
    host = (parsed.hostname or "").lower()
    try:
        port = parsed.port
    except ValueError as exc:
        raise ArxivAttemptRejected("invalid arXiv port") from exc
    approved_https = (
        parsed.scheme == "https" and host == ARXIV_API_HOST and port in (None, 443)
    )
    approved_loopback = False
    if extra_loopback_origin is not None:
        origin_scheme, origin_host, origin_port = extra_loopback_origin
        approved_loopback = (
            origin_host in ("127.0.0.1", "localhost")
            and parsed.scheme == origin_scheme
            and host == origin_host
            and port == origin_port
        )
    if not approved_https and not approved_loopback:
        raise ArxivAttemptRejected("unapproved arXiv metadata host")

    raw_query = parsed.query
    if not raw_query:
        raise ArxivAttemptRejected("missing arXiv query parameters")
    try:
        params_raw = parse_qs(raw_query, keep_blank_values=True)
    except ValueError as exc:
        raise ArxivAttemptRejected("invalid arXiv query string") from exc
    for key, values in params_raw.items():
        if key not in _ALLOWED_QUERY_KEYS or len(values) != 1:
            raise ArxivAttemptRejected("unapproved arXiv query parameter")
    params = {key: values[0] for key, values in params_raw.items()}
    sort_by = params.get("sortBy")
    sort_order = params.get("sortOrder")
    if sort_by is not None and sort_by not in _ALLOWED_SORT_BY:
        raise ArxivAttemptRejected("unapproved arXiv sortBy")
    if sort_order is not None and sort_order not in _ALLOWED_SORT_ORDER:
        raise ArxivAttemptRejected("unapproved arXiv sortOrder")
    raw_start = params.get("start", "0")
    raw_max = params.get("max_results", "0")
    if not raw_start.isdigit() or not raw_max.isdigit():
        raise ArxivAttemptRejected("invalid arXiv pagination parameters")
    start = int(raw_start)
    max_results = int(raw_max)
    if start < 0 or max_results <= 0 or max_results > MAX_ARXIV_QUERY_RESULTS:
        raise ArxivAttemptRejected("invalid arXiv pagination bounds")

    search_query = params.get("search_query", "").strip()
    id_list = params.get("id_list", "").strip()
    if id_list and not search_query:
        ids = [part.strip() for part in id_list.split(",")]
        if not ids or len(ids) > MAX_ARXIV_ID_LIST_ENTRIES:
            raise ArxivAttemptRejected("invalid arXiv id_list shape")
        for token in ids:
            parsed_id = parse_provider_arxiv_id(token)
            if parsed_id is None or not parsed_id[2] or parsed_id[1] < 1:
                raise ArxivAttemptRejected("id_list requires explicit versions")
        if start != 0 or max_results < len(ids):
            raise ArxivAttemptRejected("invalid backfill query bounds")
        return "id_list"
    if search_query and not id_list and _PRODUCER_QUERY_RE.fullmatch(search_query):
        return "producer_query"
    raise ArxivAttemptRejected("unapproved arXiv query shape")


def _producer_intent_active(store_dir: str | os.PathLike[str]) -> bool:
    path = get_lock_path(ARXIV_PRODUCER_INTENT_LOCK, store_dir=store_dir)
    try:
        fd = acquire_handoff_lock_fd(
            path,
            store_dir=store_dir,
            deadline_mono=time.monotonic(),
            mono_fn=time.monotonic,
        )
    except BoundedIOTimeoutError:
        return True
    release_handoff_lock_fd(fd)
    return False


def _cooldown_hint_path(store_dir: str | os.PathLike[str]) -> str:
    return os.path.join(str(store_dir), ARXIV_COOLDOWN_HINT_FILENAME)


def _read_cooldown_hint(store_dir: str | os.PathLike[str]) -> int:
    path = _cooldown_hint_path(store_dir)
    try:
        if os.path.getsize(path) > 1024:
            return 0
        with open(path, "r", encoding="utf-8") as handle:
            parsed = parse_json_strict(handle.read())
    except Exception:
        return 0
    if not isinstance(parsed, dict):
        return 0
    raw = parsed.get("cooldown_until_ms")
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        return 0
    return int(raw)


def _write_cooldown_hint(
    store_dir: str | os.PathLike[str], cooldown_until_ms: int
) -> None:
    if isinstance(cooldown_until_ms, bool) or not isinstance(
        cooldown_until_ms, int
    ) or cooldown_until_ms <= 0:
        return
    current = _read_cooldown_hint(store_dir)
    value = max(current, int(cooldown_until_ms))
    payload = dumps_json_strict({"cooldown_until_ms": value}).encode("utf-8")
    tmp_path: str | None = None
    try:
        os.makedirs(str(store_dir), mode=0o700, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(
            prefix=".arxiv-cooldown-", dir=str(store_dir)
        )
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, _cooldown_hint_path(store_dir))
        tmp_path = None
    except Exception:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def _remove_cooldown_hint_if_covered(
    store_dir: str | os.PathLike[str], cooldown_until_ms: int
) -> None:
    if cooldown_until_ms <= 0:
        return
    try:
        if _read_cooldown_hint(store_dir) <= cooldown_until_ms:
            os.unlink(_cooldown_hint_path(store_dir))
    except OSError:
        pass


def _read_attempt_state(conn: sqlite3.Connection) -> dict[str, int | str | None]:
    default: dict[str, int | str | None] = {
        "next_permitted_at_ms": 0,
        "cooldown_until_ms": 0,
        "active_mode": None,
        "active_token": None,
        "active_until_ms": 0,
    }
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (ARXIV_ATTEMPT_STATE_KEY,)
    ).fetchone()
    if row is None:
        return default
    try:
        parsed = parse_json_strict(str(row["value"]))
    except Exception:
        return default
    if not isinstance(parsed, dict):
        return default
    for key in ("next_permitted_at_ms", "cooldown_until_ms", "active_until_ms"):
        value = parsed.get(key, 0)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            default[key] = 0
        else:
            default[key] = int(value)
    mode = parsed.get("active_mode")
    default["active_mode"] = mode if mode in ("producer", "backfill") else None
    token = parsed.get("active_token")
    default["active_token"] = (
        int(token)
        if isinstance(token, int) and not isinstance(token, bool) and token > 0
        else None
    )
    return default


def _write_attempt_state(
    conn: sqlite3.Connection, state: dict[str, int | str | None]
) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (ARXIV_ATTEMPT_STATE_KEY, dumps_json_strict(state)),
    )


class ArxivStorageBusy(RuntimeError):
    """A durable attempt-state write could not complete within its deadline."""


class LocalArxivAttemptState:
    """SQLite-backed attempt state for producer and direct backfill runs."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def read(
        self,
        *,
        deadline_mono: float | None = None,
        mono_fn: Any = None,
    ) -> dict[str, Any]:
        if deadline_mono is None:
            return _read_attempt_state(self.conn)
        from storage.db import apply_busy_timeout

        previous = int(
            self.conn.execute("PRAGMA busy_timeout").fetchone()[0]
        )
        try:
            apply_busy_timeout(
                self.conn,
                float(deadline_mono),
                mono_fn=mono_fn if mono_fn is not None else time.monotonic,
            )
            return _read_attempt_state(self.conn)
        finally:
            try:
                self.conn.execute(f"PRAGMA busy_timeout={previous}")
            except sqlite3.Error:
                pass

    def write(
        self,
        state: dict[str, Any],
        *,
        deadline_mono: float | None = None,
        mono_fn: Any = None,
    ) -> None:
        with write_tx(
            self.conn,
            deadline_mono=deadline_mono,
            mono_fn=mono_fn if mono_fn is not None else time.monotonic,
        ):
            _write_attempt_state(self.conn, state)

    def allocate_token(
        self,
        now_ms: int,
        *,
        deadline_mono: float | None = None,
        mono_fn: Any = None,
    ) -> int:
        with write_tx(
            self.conn,
            deadline_mono=deadline_mono,
            mono_fn=mono_fn if mono_fn is not None else time.monotonic,
        ):
            return allocate_fetch_token(self.conn, int(now_ms))


def _retry_after_ms(
    headers: Any, *, receipt_ms: int, max_ms: int
) -> int | None:
    if headers is None:
        return None
    raw = None
    try:
        if hasattr(headers, "get"):
            raw = headers.get("Retry-After")
            if raw is None:
                raw = headers.get("retry-after")
        if raw is None and hasattr(headers, "items"):
            for key, value in headers.items():
                if str(key).strip().lower() == "retry-after":
                    raw = value
                    break
    except Exception:
        raw = None
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or len(text) > 128:
        return None
    seconds: float | None = None
    try:
        numeric = float(text)
        if math.isfinite(numeric) and numeric >= 0:
            seconds = numeric
    except (ValueError, OverflowError):
        seconds = None
    if seconds is None:
        try:
            dt = email.utils.parsedate_to_datetime(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            delta = dt.timestamp() - (receipt_ms / 1000.0)
            if math.isfinite(delta) and delta >= 0:
                seconds = delta
        except Exception:
            seconds = None
    if seconds is None or not math.isfinite(seconds) or seconds < 0:
        return None
    try:
        ms = int(round(seconds * 1000.0))
    except (ValueError, OverflowError):
        return None
    if ms < 0 or ms > max_ms:
        return None
    return ms


@contextmanager
def _deadline_guard(deadline_mono: float, mono_fn: Callable[[], float]) -> Any:
    remaining = deadline_mono - mono_fn()
    if remaining <= 0:
        raise ArxivAttemptTimeout("arXiv request deadline exceeded")
    use_signal = (
        threading.current_thread() is threading.main_thread()
        and hasattr(signal, "setitimer")
        and hasattr(signal, "SIGALRM")
    )
    old_handler = None
    if use_signal:

        def _alarm(_signum: int, _frame: Any) -> None:
            raise ArxivAttemptTimeout("arXiv request deadline exceeded")

        old_handler = signal.getsignal(signal.SIGALRM)
        signal.signal(signal.SIGALRM, _alarm)
        signal.setitimer(signal.ITIMER_REAL, max(0.001, remaining))
    try:
        yield
    finally:
        if use_signal:
            try:
                signal.setitimer(signal.ITIMER_REAL, 0)
                if old_handler is not None:
                    signal.signal(signal.SIGALRM, old_handler)
            except Exception:
                pass


class ArxivAttemptSession:
    def __init__(
        self,
        client: Any,
        conn: sqlite3.Connection,
        *,
        store_dir: str | os.PathLike[str],
        mode: str = "producer",
        config: ArxivAttemptConfig | None = None,
        deadline_mono: float | None = None,
        clock_ms: Callable[[], int] | None = None,
        state_clock_ms: Callable[[], int] | None = None,
        monotonic: Callable[[], float] | None = None,
        loopback_origin: str | tuple[str, str, int | None] | None = None,
        token_supplier: Callable[[], int] | None = None,
        state_backend: Any = None,
        send_admission: Callable[[float], int] | None = None,
        refund_admission: Callable[[int], Any] | None = None,
    ) -> None:
        if mode not in ("producer", "backfill"):
            raise ValueError("mode must be 'producer' or 'backfill'")
        if token_supplier is not None and not callable(token_supplier):
            raise ValueError("token_supplier must be callable or None")
        if send_admission is not None and not callable(send_admission):
            raise ValueError("send_admission must be callable or None")
        if refund_admission is not None and not callable(refund_admission):
            raise ValueError("refund_admission must be callable or None")
        if state_backend is not None and (
            not callable(getattr(state_backend, "read", None))
            or not callable(getattr(state_backend, "write", None))
        ):
            raise ValueError("state_backend must provide read and write methods")
        self.token_supplier = token_supplier
        self.send_admission = send_admission
        self.refund_admission = refund_admission
        self.state = (
            state_backend
            if state_backend is not None
            else LocalArxivAttemptState(conn)
        )
        self.client = client
        self.conn = conn
        self.store_dir = str(store_dir)
        self.mode = mode
        self.config = config if config is not None else ArxivAttemptConfig()
        self.deadline_mono = deadline_mono
        self.clock_ms = clock_ms if clock_ms is not None else _default_epoch_ms
        self.state_clock_ms = (
            state_clock_ms if state_clock_ms is not None else _default_epoch_ms
        )
        self.monotonic = monotonic if monotonic is not None else time.monotonic
        existing_controller = getattr(client, "_arxiv_attempt_session", None)
        if isinstance(existing_controller, ArxivAttemptSession):
            existing_controller.restore()
        if loopback_origin is not None:
            self.extra_loopback_origin = _normalize_loopback_origin(loopback_origin)
        else:
            self.extra_loopback_origin = _extra_loopback_origin(client)
        self.session = getattr(client, "_session", None)
        if self.session is None or not hasattr(self.session, "get"):
            raise ValueError("arXiv client is missing its requests session get seam")
        current_get = self.session.get
        current_bound = getattr(current_get, "__self__", None)
        current_func = getattr(current_get, "__func__", None)
        if (
            isinstance(current_bound, ArxivAttemptSession)
            and current_func is ArxivAttemptSession.get
        ):
            self._original_get = current_bound._original_get
        else:
            self._original_get = current_get
        self._had_session_get_attr = "get" in getattr(self.session, "__dict__", {})
        self._old_session_get_attr = getattr(self.session, "__dict__", {}).get("get")
        self._had_controller_attr = "_arxiv_attempt_session" in getattr(
            client, "__dict__", {}
        )
        self._old_controller_attr = getattr(client, "__dict__", {}).get(
            "_arxiv_attempt_session"
        )
        self._restored = False
        self._custom_adapters = any(
            prefix in ("http://", "https://") and type(adapter) is not HTTPAdapter
            for prefix, adapter in getattr(self.session, "adapters", {}).items()
        )
        self.last_attempt: ArxivAttemptReceipt | None = None
        self.last_cooldown_ms: int | None = None
        self.attempts: list[ArxivAttemptRecord] = []

    def restore(self) -> None:
        if self._restored:
            return
        self._restored = True
        current_controller = getattr(self.client, "_arxiv_attempt_session", None)
        bound_method = getattr(self.session, "__dict__", {}).get("get")
        bound_self = getattr(bound_method, "__self__", None)
        if bound_self is self:
            try:
                if self._had_session_get_attr:
                    self.session.get = self._old_session_get_attr
                elif "get" in getattr(self.session, "__dict__", {}):
                    del self.session.__dict__["get"]
            except Exception:
                pass
        if current_controller is self:
            try:
                if self._had_controller_attr:
                    self.client._arxiv_attempt_session = self._old_controller_attr
                elif "_arxiv_attempt_session" in getattr(self.client, "__dict__", {}):
                    del self.client.__dict__["_arxiv_attempt_session"]
            except Exception:
                pass

    def reset_last_attempt(self) -> None:
        self.last_attempt = None
        self.last_cooldown_ms = None

    def _try_lock_fd(self, lock_name: str) -> int | None:
        path = get_lock_path(lock_name, store_dir=self.store_dir)
        try:
            return acquire_handoff_lock_fd(
                path,
                store_dir=self.store_dir,
                deadline_mono=self.monotonic(),
                mono_fn=self.monotonic,
            )
        except BoundedIOTimeoutError:
            return None

    def _release_permit(self, permit_fd: int | None) -> None:
        if permit_fd is None:
            return
        release_handoff_lock_fd(permit_fd)

    def _refund_admission(self, token: int | None) -> None:
        if token is None or self.refund_admission is None:
            return
        try:
            self.refund_admission(int(token))
        except Exception:
            pass

    def _admit_send(
        self,
        *,
        deadline_mono: float,
        intent_held: bool,
    ) -> tuple[int, int, int, int]:
        permit_wait_cap: float | None = None
        while True:
            now_mono = self.monotonic()
            if now_mono >= deadline_mono:
                raise ArxivAttemptTimeout("arXiv attempt deadline exceeded")
            if permit_wait_cap is not None and now_mono >= permit_wait_cap:
                raise ArxivAttemptTimeout("producer permit wait exceeded")
            remaining = deadline_mono - now_mono
            if remaining <= 0:
                raise ArxivAttemptTimeout("arXiv attempt deadline exceeded")
            decision: tuple[str, Any] | None = None
            permit_fd: int | None = None
            try:
                try:
                    with file_lock(
                        ARXIV_ADMISSION_LOCK,
                        store_dir=self.store_dir,
                        timeout=remaining,
                    ):
                        try:
                            if self.monotonic() >= deadline_mono:
                                raise ArxivAttemptTimeout(
                                    "arXiv attempt deadline exceeded"
                                )
                            now_ms = int(self.state_clock_ms())
                            try:
                                state = self.state.read(
                                    deadline_mono=deadline_mono,
                                    mono_fn=self.monotonic,
                                )
                            except TypeError:
                                state = self.state.read()
                            hint_cooldown = _read_cooldown_hint(self.store_dir)
                            state_changed = False
                            if hint_cooldown > int(
                                state.get("cooldown_until_ms") or 0
                            ):
                                state["cooldown_until_ms"] = hint_cooldown
                                state_changed = True
                            available_ms = max(
                                int(state.get("next_permitted_at_ms") or 0),
                                int(state.get("cooldown_until_ms") or 0),
                            )
                            if (
                                self.mode == "backfill"
                                and _producer_intent_active(self.store_dir)
                            ):
                                decision = ("wait_intent", None)
                            elif now_ms < available_ms:
                                if state_changed:
                                    self.state.write(
                                        state,
                                        deadline_mono=deadline_mono,
                                        mono_fn=self.monotonic,
                                    )
                                decision = (
                                    "wait_time",
                                    max(0, available_ms - now_ms),
                                )
                            else:
                                permit_fd = self._try_lock_fd(
                                    ARXIV_RUN_PERMIT_LOCK
                                )
                                if permit_fd is None:
                                    if self.mode == "producer":
                                        active_until = int(
                                            state.get("active_until_ms") or 0
                                        )
                                        remaining_ms = max(
                                            0, active_until - now_ms
                                        )
                                        if permit_wait_cap is None:
                                            permit_wait_cap = min(
                                                deadline_mono,
                                                self.monotonic()
                                                + (
                                                    remaining_ms
                                                    + self.config.spacing_ms
                                                )
                                                / 1000.0,
                                            )
                                    if state_changed:
                                        self.state.write(
                                            state,
                                            deadline_mono=deadline_mono,
                                            mono_fn=self.monotonic,
                                        )
                                    decision = ("wait_permit", None)
                                else:
                                    try:
                                        if (
                                            self.mode == "backfill"
                                            and _producer_intent_active(
                                                self.store_dir
                                            )
                                        ):
                                            self._release_permit(permit_fd)
                                            permit_fd = None
                                            if state_changed:
                                                self.state.write(
                                                    state,
                                                    deadline_mono=deadline_mono,
                                                    mono_fn=self.monotonic,
                                                )
                                            decision = ("wait_intent", None)
                                        else:
                                            if self.monotonic() >= deadline_mono:
                                                raise ArxivAttemptTimeout(
                                                    "arXiv attempt deadline exceeded"
                                                )
                                            now_ms = int(
                                                self.state_clock_ms()
                                            )
                                            available_ms = max(
                                                int(
                                                    state.get(
                                                        "next_permitted_at_ms"
                                                    )
                                                    or 0
                                                ),
                                                int(
                                                    state.get(
                                                        "cooldown_until_ms"
                                                    )
                                                    or 0
                                                ),
                                            )
                                            if now_ms < available_ms:
                                                self._release_permit(permit_fd)
                                                permit_fd = None
                                                if state_changed:
                                                    self.state.write(
                                                        state,
                                                        deadline_mono=deadline_mono,
                                                        mono_fn=self.monotonic,
                                                    )
                                                decision = (
                                                    "wait_time",
                                                    max(0, available_ms - now_ms),
                                                )
                                            else:
                                                rem_seconds = (
                                                    deadline_mono
                                                    - self.monotonic()
                                                )
                                                if rem_seconds <= 0:
                                                    raise ArxivAttemptTimeout(
                                                        "arXiv attempt deadline exceeded"
                                                    )
                                                rem_ms = int(rem_seconds * 1000)
                                                if rem_ms <= 0:
                                                    raise ArxivAttemptTimeout(
                                                        "arXiv attempt deadline exceeded"
                                                    )
                                                send_timeout_ms = min(
                                                    self.config.timeout_ms,
                                                    rem_ms,
                                                )
                                                if send_timeout_ms <= 0:
                                                    raise ArxivAttemptTimeout(
                                                        "arXiv attempt deadline exceeded"
                                                    )
                                                token: int | None = None
                                                if self.send_admission is not None:
                                                    try:
                                                        token = self.send_admission(
                                                            deadline_mono
                                                        )
                                                    except SendRefused:
                                                        self._release_permit(
                                                            permit_fd
                                                        )
                                                        permit_fd = None
                                                        if state_changed:
                                                            self.state.write(
                                                                state,
                                                                deadline_mono=(
                                                                    deadline_mono
                                                                ),
                                                                mono_fn=(
                                                                    self.monotonic
                                                                ),
                                                            )
                                                        raise
                                                    if (
                                                        isinstance(token, bool)
                                                        or not isinstance(
                                                            token, int
                                                        )
                                                        or token <= 0
                                                    ):
                                                        raise ArxivAttemptRejected(
                                                            "invalid admitted fetch token"
                                                        )
                                                    token = int(token)
                                                    if self.monotonic() >= deadline_mono:
                                                        try:
                                                            if self.refund_admission is not None:
                                                                self.refund_admission(token)
                                                        except Exception:
                                                            pass
                                                        raise ArxivAttemptTimeout(
                                                            "arXiv attempt deadline exceeded"
                                                        )
                                                elif self.token_supplier is not None:
                                                    token = self.token_supplier()
                                                    if (
                                                        isinstance(token, bool)
                                                        or not isinstance(
                                                            token, int
                                                        )
                                                        or token <= 0
                                                    ):
                                                        raise ArxivAttemptRejected(
                                                            "invalid preauthorized fetch token"
                                                        )
                                                    token = int(token)
                                                else:
                                                    allocate = getattr(
                                                        self.state,
                                                        "allocate_token",
                                                        None,
                                                    )
                                                    if not callable(allocate):
                                                        raise ArxivAttemptRejected(
                                                            "token allocation is unavailable"
                                                        )
                                                    token = int(
                                                        allocate(
                                                            now_ms,
                                                            deadline_mono=deadline_mono,
                                                            mono_fn=self.monotonic,
                                                        )
                                                    )
                                                if token is None or token <= 0:
                                                    raise ArxivAttemptRejected(
                                                        "missing admitted fetch token"
                                                    )
                                                try:
                                                    state["next_permitted_at_ms"] = (
                                                        now_ms
                                                        + max(
                                                            0,
                                                            self.config.spacing_ms,
                                                        )
                                                    )
                                                    state["active_mode"] = self.mode
                                                    state["active_token"] = token
                                                    state["active_until_ms"] = (
                                                        now_ms + send_timeout_ms
                                                    )
                                                    self.state.write(
                                                        state,
                                                        deadline_mono=deadline_mono,
                                                        mono_fn=self.monotonic,
                                                    )
                                                    if self.monotonic() >= deadline_mono:
                                                        raise ArxivAttemptTimeout(
                                                            "arXiv attempt deadline exceeded"
                                                        )
                                                except BaseException:
                                                    self._refund_admission(token)
                                                    raise
                                                decision = (
                                                    "send",
                                                    (
                                                        token,
                                                        now_ms,
                                                        send_timeout_ms,
                                                    ),
                                                )
                                    except BaseException:
                                        if permit_fd is not None:
                                            self._release_permit(permit_fd)
                                        permit_fd = None
                                        raise
                        except sqlite3.OperationalError:
                            if permit_fd is not None:
                                self._release_permit(permit_fd)
                            permit_fd = None
                            if self.monotonic() >= deadline_mono:
                                raise ArxivAttemptTimeout(
                                    "arXiv admission storage deadline exceeded"
                                )
                            decision = ("wait_busy", None)
                        except ArxivStorageBusy:
                            if permit_fd is not None:
                                self._release_permit(permit_fd)
                            permit_fd = None
                            if self.monotonic() >= deadline_mono:
                                raise ArxivAttemptTimeout(
                                    "arXiv admission storage deadline exceeded"
                                )
                            decision = ("wait_busy", None)
                except LockAcquisitionError:
                    self._release_permit(permit_fd)
                    permit_fd = None
                    if self.monotonic() >= deadline_mono:
                        raise ArxivAttemptTimeout(
                            "arXiv admission lock deadline exceeded"
                        )
                    decision = ("wait_busy", None)
            except BaseException:
                self._release_permit(permit_fd)
                permit_fd = None
                raise
            assert decision is not None
            kind, payload = decision
            if kind == "send":
                owned_permit_fd = permit_fd
                permit_fd = None
                if owned_permit_fd is None:
                    raise RuntimeError("arXiv admission missing send permit")
                token, admitted_ms, send_timeout_ms = payload
                return (
                    owned_permit_fd,
                    int(token),
                    int(admitted_ms),
                    int(send_timeout_ms),
                )
            self._release_permit(permit_fd)
            permit_fd = None
            if kind == "timeout":
                raise ArxivAttemptTimeout("arXiv attempt deadline exceeded")
            remaining = deadline_mono - self.monotonic()
            if remaining <= 0:
                raise ArxivAttemptTimeout("arXiv attempt deadline exceeded")
            if kind == "wait_time":
                wait_ms = int(payload)
                sleep_s = min(
                    max(0.001, wait_ms / 1000.0),
                    remaining,
                    max(0.001, self.config.poll_interval_ms / 1000.0),
                )
                time.sleep(max(0.001, sleep_s))
            else:
                time.sleep(
                    max(
                        0.001,
                        min(self.config.poll_interval_ms / 1000.0, remaining),
                    )
                )

    def _finish_attempt(
        self,
        *,
        token: int,
        receipt_ms: int,
        state_receipt_ms: int,
        response: Any | None,
        deadline_mono: float,
    ) -> bool:
        cooldown_ms = 0
        if response is not None:
            try:
                status = int(getattr(response, "status_code", 0) or 0)
            except Exception:
                status = 0
            headers = getattr(response, "headers", None)
            retry_ms = _retry_after_ms(
                headers,
                receipt_ms=receipt_ms,
                max_ms=self.config.max_retry_after_ms,
            )
            if status == 429:
                cooldown_ms = (
                    retry_ms
                    if retry_ms is not None and retry_ms > 0
                    else self.config.cooldown_429_ms
                )
            elif status == 503:
                cooldown_ms = (
                    retry_ms
                    if retry_ms is not None and retry_ms > 0
                    else self.config.cooldown_503_ms
                )
            elif retry_ms is not None and retry_ms > 0 and status >= 400:
                cooldown_ms = retry_ms
        cooldown_ms = min(max(0, cooldown_ms), self.config.max_retry_after_ms)
        self.last_cooldown_ms = int(cooldown_ms) if cooldown_ms > 0 else None
        cooldown_until_ms = (
            state_receipt_ms + cooldown_ms if cooldown_ms else 0
        )
        if cooldown_until_ms:
            try:
                _write_cooldown_hint(self.store_dir, cooldown_until_ms)
            except Exception:
                pass
        remaining = deadline_mono - self.monotonic()
        if remaining <= 0:
            return False
        applied_cooldown = 0
        try:
            with file_lock(
                ARXIV_ADMISSION_LOCK,
                store_dir=self.store_dir,
                timeout=remaining,
            ):
                remaining = deadline_mono - self.monotonic()
                if remaining <= 0:
                    return False
                try:
                    try:
                        state = self.state.read(
                            deadline_mono=deadline_mono,
                            mono_fn=self.monotonic,
                        )
                    except TypeError:
                        state = self.state.read()
                    if state.get("active_token") == token:
                        state["active_mode"] = None
                        state["active_token"] = None
                        state["active_until_ms"] = 0
                    hint_cooldown = _read_cooldown_hint(self.store_dir)
                    if hint_cooldown > int(
                        state.get("cooldown_until_ms") or 0
                    ):
                        state["cooldown_until_ms"] = hint_cooldown
                    if cooldown_until_ms:
                        state["cooldown_until_ms"] = max(
                            int(state.get("cooldown_until_ms") or 0),
                            cooldown_until_ms,
                        )
                    applied_cooldown = int(
                        state.get("cooldown_until_ms") or 0
                    )
                    self.state.write(
                        state,
                        deadline_mono=deadline_mono,
                        mono_fn=self.monotonic,
                    )
                    _remove_cooldown_hint_if_covered(
                        self.store_dir, applied_cooldown
                    )
                    return True
                except (sqlite3.OperationalError, ArxivStorageBusy):
                    if self.monotonic() >= deadline_mono:
                        return False
                    return False
        except LockAcquisitionError:
            return False

    def _supervised_http_get(
        self,
        url: str,
        headers: Any,
        *,
        timeout_ms: int,
        permit_fd: int,
    ) -> Any:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").lower()
        scheme = parsed.scheme
        port = parsed.port or (443 if scheme == "https" else 80)
        path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        request = HttpRequest(
            method="GET",
            scheme=scheme,
            host=host,
            port=port,
            path=path,
            headers=dict(headers or {}),
            max_response_bytes=MAX_ARXIV_RESPONSE_BYTES,
        )
        self._send_attempted = True
        http_response = https_transport(
            request,
            timeout_ms,
            allowed_host=host,
            allowed_port=port,
            allowed_scheme=scheme,
            allowed_max_response_bytes=MAX_ARXIV_RESPONSE_BYTES,
            inherited_lock_fds=(permit_fd,),
        )
        if http_response.error_class:
            if http_response.error_class == "timeout":
                raise ArxivAttemptTimeout("arXiv request deadline exceeded")
            raise requests.exceptions.ConnectionError(url)
        body = bytes(http_response.body or b"")
        if (
            int(http_response.status or 0) == 200
            and len(body) > MAX_ARXIV_RESPONSE_BYTES
        ):
            raise ArxivAttemptResponseTooLarge(
                "arXiv Atom response exceeded the bounded page limit"
            )
        response = requests.Response()
        response.status_code = (
            int(http_response.status) if http_response.status is not None else 0
        )
        response._content = body
        response.headers = CaseInsensitiveDict(
            {str(k): str(v) for k, v in http_response.headers.items()}
        )
        response.url = url
        response.encoding = "utf-8"
        return response

    def _send_once(
        self,
        current_url: str,
        headers: Any,
        *,
        send_timeout_ms: int,
        attempt_deadline_mono: float,
        permit_fd: int,
    ) -> Any:
        if not self._custom_adapters:
            remaining_ms = int(
                (attempt_deadline_mono - self.monotonic()) * 1000
            )
            if remaining_ms <= 0:
                raise ArxivAttemptTimeout("arXiv request deadline exceeded")
            return self._supervised_http_get(
                current_url,
                headers,
                timeout_ms=remaining_ms,
                permit_fd=permit_fd,
            )
        remaining_seconds = attempt_deadline_mono - self.monotonic()
        if remaining_seconds <= 0:
            raise ArxivAttemptTimeout("arXiv request deadline exceeded")
        timeout_s = remaining_seconds
        if threading.current_thread() is threading.main_thread():
            with _deadline_guard(attempt_deadline_mono, self.monotonic):
                self._send_attempted = True
                response = self._original_get(
                    current_url,
                    headers=headers,
                    allow_redirects=False,
                    timeout=(timeout_s, timeout_s),
                )
        else:
            self._send_attempted = True
            response = self._original_get(
                current_url,
                headers=headers,
                allow_redirects=False,
                timeout=(timeout_s, timeout_s),
            )
        if self.monotonic() > attempt_deadline_mono:
            raise ArxivAttemptTimeout("arXiv request deadline exceeded")
        return response

    def get(self, url: str, **kwargs: Any) -> Any:
        headers = kwargs.get("headers")
        outer_deadline = self.deadline_mono
        if outer_deadline is None:
            outer_deadline = self.monotonic() + (
                self.config.timeout_ms + self.config.spacing_ms
            ) / 1000.0
        current_url = str(url)
        validate_arxiv_query_url(
            current_url, extra_loopback_origin=self.extra_loopback_origin
        )
        intent_fd: int | None = None
        if self.mode == "producer":
            intent_path = get_lock_path(
                ARXIV_PRODUCER_INTENT_LOCK, store_dir=self.store_dir
            )
            intent_fd = acquire_handoff_lock_fd(
                intent_path,
                store_dir=self.store_dir,
                deadline_mono=outer_deadline,
                mono_fn=self.monotonic,
            )
        try:
            visited: set[str] = set()
            hops = 0
            while True:
                if current_url in visited:
                    raise ArxivAttemptRejected("redirect loop rejected")
                visited.add(current_url)
                validate_arxiv_query_url(
                    current_url, extra_loopback_origin=self.extra_loopback_origin
                )
                permit_fd, token, admitted_ms, send_timeout_ms = self._admit_send(
                    deadline_mono=outer_deadline,
                    intent_held=intent_fd is not None,
                )
                response = None
                receipt_ms: int | None = None
                self._send_attempted = False
                try:
                    now_mono = self.monotonic()
                    attempt_deadline = min(
                        outer_deadline,
                        now_mono + send_timeout_ms / 1000.0,
                    )
                    if attempt_deadline <= now_mono:
                        raise ArxivAttemptTimeout(
                            "arXiv attempt deadline exceeded"
                        )
                    response = self._send_once(
                        current_url,
                        headers,
                        send_timeout_ms=send_timeout_ms,
                        attempt_deadline_mono=attempt_deadline,
                        permit_fd=permit_fd,
                    )
                    receipt_ms = int(self.clock_ms())
                    state_receipt_ms = int(self.state_clock_ms())
                    self._finish_attempt(
                        token=token,
                        receipt_ms=receipt_ms,
                        state_receipt_ms=state_receipt_ms,
                        response=response,
                        deadline_mono=attempt_deadline,
                    )
                except BaseException:
                    if not getattr(self, "_send_attempted", False):
                        self._refund_admission(token)
                        raise
                    if receipt_ms is None:
                        receipt_ms = int(self.clock_ms())
                    try:
                        self._finish_attempt(
                            token=token,
                            receipt_ms=receipt_ms,
                            state_receipt_ms=int(self.state_clock_ms()),
                            response=response,
                            deadline_mono=outer_deadline,
                        )
                    except Exception:
                        pass
                    try:
                        self.attempts.append(
                            ArxivAttemptRecord(
                                url=current_url,
                                mode=self.mode,
                                fetch_token=token,
                                admitted_at_ms=admitted_ms,
                                received_at_ms=receipt_ms,
                                status_code=None,
                                hop=hops,
                            )
                        )
                    except Exception:
                        pass
                    raise
                finally:
                    release_handoff_lock_fd(permit_fd)

                status = getattr(response, "status_code", None)
                try:
                    status_int = int(status) if status is not None else None
                except Exception:
                    status_int = None
                self.attempts.append(
                    ArxivAttemptRecord(
                        url=current_url,
                        mode=self.mode,
                        fetch_token=token,
                        admitted_at_ms=admitted_ms,
                        received_at_ms=receipt_ms,
                        status_code=status_int,
                        hop=hops,
                    )
                )
                if status_int in _REDIRECT_STATUSES:
                    if hops >= self.config.max_redirects:
                        raise ArxivAttemptRejected("too many arXiv redirects")
                    location = None
                    try:
                        location = response.headers.get("Location")
                    except Exception:
                        location = None
                    if not isinstance(location, str) or not location.strip():
                        raise ArxivAttemptRejected("missing redirect destination")
                    next_url = urljoin(current_url, location.strip())
                    validate_arxiv_query_url(
                        next_url, extra_loopback_origin=self.extra_loopback_origin
                    )
                    hops += 1
                    current_url = next_url
                    continue
                self.last_attempt = ArxivAttemptReceipt(
                    url=current_url,
                    fetch_token=token,
                    received_at_ms=int(receipt_ms),
                    status_code=status_int,
                )
                return response
        finally:
            if intent_fd is not None:
                release_handoff_lock_fd(intent_fd)


def install_arxiv_attempt_session(
    client: Any,
    conn: sqlite3.Connection,
    *,
    store_dir: str | os.PathLike[str],
    mode: str = "producer",
    config: ArxivAttemptConfig | None = None,
    deadline_mono: float | None = None,
    clock_ms: Callable[[], int] | None = None,
    state_clock_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    loopback_origin: str | tuple[str, str, int | None] | None = None,
    token_supplier: Callable[[], int] | None = None,
    state_backend: Any = None,
    send_admission: Callable[[float], int] | None = None,
    refund_admission: Callable[[int], Any] | None = None,
) -> ArxivAttemptSession:
    controller = ArxivAttemptSession(
        client,
        conn,
        store_dir=store_dir,
        mode=mode,
        config=config,
        deadline_mono=deadline_mono,
        clock_ms=clock_ms,
        state_clock_ms=state_clock_ms,
        monotonic=monotonic,
        loopback_origin=loopback_origin,
        token_supplier=token_supplier,
        state_backend=state_backend,
        send_admission=send_admission,
        refund_admission=refund_admission,
    )
    client._session.get = controller.get
    client._arxiv_attempt_session = controller
    return controller


@contextmanager
def arxiv_attempt_session(
    client: Any,
    conn: sqlite3.Connection,
    *,
    store_dir: str | os.PathLike[str],
    mode: str = "producer",
    config: ArxivAttemptConfig | None = None,
    deadline_mono: float | None = None,
    clock_ms: Callable[[], int] | None = None,
    state_clock_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    loopback_origin: str | tuple[str, str, int | None] | None = None,
    token_supplier: Callable[[], int] | None = None,
    state_backend: Any = None,
    send_admission: Callable[[float], int] | None = None,
    refund_admission: Callable[[int], Any] | None = None,
) -> Any:
    controller = install_arxiv_attempt_session(
        client,
        conn,
        store_dir=store_dir,
        mode=mode,
        config=config,
        deadline_mono=deadline_mono,
        clock_ms=clock_ms,
        state_clock_ms=state_clock_ms,
        monotonic=monotonic,
        loopback_origin=loopback_origin,
        token_supplier=token_supplier,
        state_backend=state_backend,
        send_admission=send_admission,
        refund_admission=refund_admission,
    )
    try:
        yield controller
    finally:
        controller.restore()




def fetch_exact_arxiv_versions(*args: Any, **kwargs: Any) -> Any:
    """Delegate exact-version fetch to the producer implementation."""
    from producer.producer import fetch_exact_arxiv_versions as _impl

    return _impl(*args, **kwargs)


def fetch_exact_arxiv_version(*args: Any, **kwargs: Any) -> Any:
    from producer.producer import fetch_exact_arxiv_version as _impl

    return _impl(*args, **kwargs)
