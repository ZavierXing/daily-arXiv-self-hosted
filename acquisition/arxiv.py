"""Shared cross-process attempt pacing and session seam for arXiv HTTP requests."""

from __future__ import annotations

import email.utils
import json
import os
import re
import signal
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timezone
from typing import Any, Callable, Mapping
from urllib.parse import parse_qs, urljoin, urlsplit

import arxiv

from quality.outcomes import parse_provider_arxiv_id
from quality.storage import allocate_fetch_token
from storage.config import get_lock_path
from storage.db import write_tx
from storage.locks import (
    BoundedIOTimeoutError,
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
    # Offline fixtures may subclass the pinned client's _format_url to emit a
    # loopback metadata endpoint while leaving query_url_format at its default.
    if getattr(client, "_format_url", None).__func__ is not getattr(
        arxiv.Client, "_format_url", None
    ):
        return "http", "__loopback__", None
    return None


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
    if extra_loopback_origin is not None and parsed.scheme == extra_loopback_origin[0]:
        if extra_loopback_origin[1] == "__loopback__":
            approved_loopback = host in ("127.0.0.1", "localhost")
        else:
            approved_loopback = (
                host == extra_loopback_origin[1]
                and port == extra_loopback_origin[2]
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


def _retry_after_ms(headers: Any, *, receipt_ms: int) -> int | None:
    if headers is None:
        return None
    try:
        raw = headers.get("Retry-After") if hasattr(headers, "get") else None
    except Exception:
        raw = None
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or len(text) > 64:
        return None
    seconds: float | None = None
    try:
        seconds = float(text)
    except ValueError:
        try:
            dt = email.utils.parsedate_to_datetime(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            delta = dt.timestamp() - (receipt_ms / 1000.0)
            if delta >= 0:
                seconds = delta
        except Exception:
            seconds = None
    if seconds is None or seconds < 0:
        return None
    ms = int(round(seconds * 1000.0))
    if ms < 0 or ms > 3_600_000:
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
    ) -> None:
        if mode not in ("producer", "backfill"):
            raise ValueError("mode must be 'producer' or 'backfill'")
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
        self.extra_loopback_origin = _extra_loopback_origin(client)
        self.session = getattr(client, "_session", None)
        if self.session is None or not hasattr(self.session, "get"):
            raise ValueError("arXiv client is missing its requests session get seam")
        self._original_get = self.session.get
        self.last_attempt: ArxivAttemptReceipt | None = None
        self.attempts: list[ArxivAttemptRecord] = []

    def reset_last_attempt(self) -> None:
        self.last_attempt = None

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

            decision: tuple[str, Any] | None = None
            with file_lock(
                ARXIV_ADMISSION_LOCK,
                store_dir=self.store_dir,
                timeout=max(0.001, min(1.0, deadline_mono - now_mono)),
            ):
                with write_tx(self.conn):
                    now_ms = int(self.state_clock_ms())
                    state = _read_attempt_state(self.conn)
                    if self.mode == "backfill" and _producer_intent_active(
                        self.store_dir
                    ):
                        decision = ("wait_intent", None)
                    else:
                        permit_fd = self._try_lock_fd(ARXIV_RUN_PERMIT_LOCK)
                        if permit_fd is None:
                            if self.mode == "producer":
                                active_until = int(state.get("active_until_ms") or 0)
                                remaining_ms = max(0, active_until - now_ms)
                                if permit_wait_cap is None:
                                    permit_wait_cap = min(
                                        deadline_mono,
                                        self.monotonic()
                                        + (remaining_ms + self.config.spacing_ms) / 1000.0,
                                    )
                            decision = ("wait_permit", None)
                        else:
                            available_ms = max(
                                int(state.get("next_permitted_at_ms") or 0),
                                int(state.get("cooldown_until_ms") or 0),
                            )
                            if now_ms < available_ms:
                                release_handoff_lock_fd(permit_fd)
                                decision = (
                                    "wait_time",
                                    max(0, available_ms - now_ms),
                                )
                            else:
                                remaining_ms_mono = max(
                                    1,
                                    int((deadline_mono - self.monotonic()) * 1000),
                                )
                                send_timeout_ms = max(
                                    1,
                                    min(self.config.timeout_ms, remaining_ms_mono),
                                )
                                token = allocate_fetch_token(self.conn, now_ms)
                                state["next_permitted_at_ms"] = now_ms + max(
                                    0, self.config.spacing_ms
                                )
                                state["active_mode"] = self.mode
                                state["active_token"] = token
                                state["active_until_ms"] = now_ms + send_timeout_ms
                                _write_attempt_state(self.conn, state)
                                decision = (
                                    "send",
                                    (permit_fd, token, now_ms, send_timeout_ms),
                                )

            assert decision is not None
            kind, payload = decision
            if kind == "send":
                permit_fd, token, admitted_ms, send_timeout_ms = payload
                return permit_fd, token, admitted_ms, send_timeout_ms
            if kind == "wait_time":
                wait_ms = int(payload)
                remaining = deadline_mono - self.monotonic()
                if remaining <= 0:
                    raise ArxivAttemptTimeout("arXiv attempt deadline exceeded")
                sleep_s = min(
                    max(0.001, wait_ms / 1000.0),
                    remaining,
                    max(0.001, self.config.poll_interval_ms / 1000.0),
                )
                time.sleep(max(0.001, sleep_s))
            else:
                remaining = deadline_mono - self.monotonic()
                if remaining <= 0:
                    raise ArxivAttemptTimeout("arXiv attempt deadline exceeded")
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
    ) -> None:
        cooldown_ms = 0
        if response is not None:
            try:
                status = int(getattr(response, "status_code", 0) or 0)
            except Exception:
                status = 0
            headers = getattr(response, "headers", None)
            retry_ms = _retry_after_ms(headers, receipt_ms=receipt_ms)
            if status == 429:
                cooldown_ms = (
                    retry_ms
                    if retry_ms is not None
                    else self.config.cooldown_429_ms
                )
            elif status == 503:
                cooldown_ms = (
                    retry_ms
                    if retry_ms is not None
                    else self.config.cooldown_503_ms
                )
            elif retry_ms is not None and status >= 400:
                cooldown_ms = retry_ms
        cooldown_ms = min(max(0, cooldown_ms), self.config.max_retry_after_ms)
        with file_lock(
            ARXIV_ADMISSION_LOCK,
            store_dir=self.store_dir,
            timeout=max(0.05, min(1.0, self.config.timeout_ms / 1000.0)),
        ):
            with write_tx(self.conn):
                state = _read_attempt_state(self.conn)
                if state.get("active_token") == token:
                    state["active_mode"] = None
                    state["active_token"] = None
                    state["active_until_ms"] = 0
                if cooldown_ms:
                    state["cooldown_until_ms"] = max(
                        int(state.get("cooldown_until_ms") or 0),
                        state_receipt_ms + cooldown_ms,
                    )
                _write_attempt_state(self.conn, state)

    def get(self, url: str, **kwargs: Any) -> Any:
        headers = kwargs.get("headers")
        deadline = self.deadline_mono
        if deadline is None:
            deadline = self.monotonic() + (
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
                deadline_mono=deadline,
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
                    deadline_mono=deadline,
                    intent_held=intent_fd is not None,
                )
                response = None
                receipt_ms: int | None = None
                try:
                    timeout_s = max(0.001, send_timeout_ms / 1000.0)
                    with _deadline_guard(deadline, self.monotonic):
                        try:
                            response = self._original_get(
                                current_url,
                                headers=headers,
                                allow_redirects=False,
                                timeout=(timeout_s, timeout_s),
                            )
                        except TypeError as exc:
                            message = str(exc)
                            if (
                                "allow_redirects" not in message
                                and "timeout" not in message
                            ):
                                raise
                            response = self._original_get(
                                current_url, headers=headers
                            )
                    receipt_ms = int(self.clock_ms())
                    state_receipt_ms = int(self.state_clock_ms())
                    self._finish_attempt(
                        token=token,
                        receipt_ms=receipt_ms,
                        state_receipt_ms=state_receipt_ms,
                        response=response,
                    )
                except BaseException:
                    if receipt_ms is None:
                        receipt_ms = int(self.clock_ms())
                    try:
                        self._finish_attempt(
                            token=token,
                            receipt_ms=receipt_ms,
                            state_receipt_ms=int(self.state_clock_ms()),
                            response=response,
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
    )
    client._session.get = controller.get
    client._arxiv_attempt_session = controller
    return controller


def fetch_exact_arxiv_versions(*args: Any, **kwargs: Any) -> Any:
    """Delegate exact-version fetch to the producer implementation."""
    from producer.producer import fetch_exact_arxiv_versions as _impl

    return _impl(*args, **kwargs)


def fetch_exact_arxiv_version(*args: Any, **kwargs: Any) -> Any:
    from producer.producer import fetch_exact_arxiv_version as _impl

    return _impl(*args, **kwargs)
