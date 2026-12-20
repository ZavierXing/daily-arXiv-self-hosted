"""Consumer SQLite queue state machine, recovery ordering, claim, and fencing."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Sequence

from quality.authorization import (
    check_claim_authorization,
    resolve_active_registry,
)
from quality.identity_models import (
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
)
from storage.config import get_store_dir
from storage.db import apply_busy_timeout, remaining_budget_ms, write_tx
from storage.locks import (
    BoundedIOHandle,
    BoundedIOTimeoutError,
    LockAcquisitionError,
    LockOrderError,
    acquire_handoff_lock_fd,
    canonical_confined_relpath,
    file_lock,
    is_lock_held,
    list_confined_files,
    read_confined_file_bytes,
    release_handoff_lock_fd,
    stat_confined_file,
    unlink_confined_file,
    wait_handoff_lock_released,
    write_confined_file,
)

logger = logging.getLogger(__name__)

DEFAULT_QUOTA_COOLDOWN_SECONDS = 18600  # 5h10m
DEFAULT_QUOTA_CONFIRM_RETRY_SECONDS = 60
DEFAULT_RATE_LIMIT_MIN_BACKOFF_SECONDS = 900
DEFAULT_RATE_LIMIT_MAX_BACKOFF_SECONDS = 21600
DEFAULT_SHORT_ACCOUNT_BACKOFF_SECONDS = 60
DEFAULT_RETRY_BASE_SECONDS = 60
DEFAULT_RETRY_MAX_SECONDS = 900
DEFAULT_AUTHORIZATION_HELD_BACKOFF_SECONDS = 3600
_DURATION_TOKEN_RE = re.compile(r"(\d+)\s*([hms]?)", re.IGNORECASE)

CONNECTIVITY_PROVING_OUTCOMES = frozenset(
    {
        "success",
        "quota_exhausted",
        "suspected_quota",
        "rate_limited",
        "batch_context_limit",
        "batch_output_limit",
        "paper_context_limit",
        "paper_output_limit",
        "network_post_send",
        "json",
        "review_failed",
        "review_parse_error",
    }
)

ACCOUNT_RECOVERY_OUTCOMES = (
    "quota_exhausted",
    "suspected_quota",
    "rate_limited",
    "auth",
    "service_unavailable",
    "network_pre_send",
)

FORBIDDEN_GENERIC_FAIL_CLASSES = frozenset(
    {
        "batch_context_limit",
        "batch_output_limit",
        "quota_exhausted",
        "suspected_quota",
        "rate_limited",
        "auth",
        "service_unavailable",
        "network_pre_send",
    }
)


class AttemptJournalAbortError(RuntimeError):
    """Raised when pre-call journal contention or lease fencing aborts launch."""


def _is_sqlite_busy_or_locked(exc: sqlite3.Error) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    if code in (5, 6):
        return True
    msg = str(exc).lower()
    return "database is locked" in msg or "database schema is locked" in msg or "busy" in msg


@dataclass
class ClaimedJob:
    job_id: int
    arxiv_id: str
    version: int
    analysis_profile: str
    attempt_count: int
    max_attempts: int
    lease_token: int
    lease_until: int
    worker_id: str
    run_id: str
    created_at: int


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _resolve_now_ms(
    now_ms: int | None, now_ms_fn: Callable[[], int] | None
) -> int:
    """Resolve timestamp inside an already-acquired write transaction."""
    if now_ms_fn is not None:
        return int(now_ms_fn())
    if now_ms is not None:
        return int(now_ms)
    return _default_now_ms()


@dataclass(frozen=True)
class QueueClaimabilityReport:
    claimable: int
    held: int
    held_reasons: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "claimable": self.claimable,
            "held": self.held,
            "held_reasons": dict(sorted(self.held_reasons.items())),
        }


@dataclass(frozen=True)
class CompleteResult:
    committed: bool
    superseded: bool


@dataclass(frozen=True)
class StartupState:
    run_id: str
    run_max_job_id: int
    recovered_outcomes: int
    superseded_profiles: int
    superseded_versions: int
    recovered_leases: int
    released_deferred: int
    baseline_ext_seq: int = 0


def _parse_duration_seconds(raw: str | None, default_seconds: int) -> int:
    if raw is None or not raw.strip():
        return default_seconds
    txt = raw.strip()
    if txt.isdigit():
        return max(1, int(txt))
    total = 0
    pos = 0
    for m in _DURATION_TOKEN_RE.finditer(txt):
        if m.start() != pos or not m.group(0):
            return default_seconds
        pos = m.end()
        val = int(m.group(1))
        unit = m.group(2).lower()
        if unit == "h":
            total += val * 3600
        elif unit == "m":
            total += val * 60
        else:
            total += val
    return max(1, total) if pos == len(txt) and total > 0 else default_seconds


def parse_retry_after_ms(raw: str | None, *, now_ms: int) -> int | None:
    """Parse untruncated Retry-After seconds or HTTP-date into absolute epoch ms."""
    if raw is None:
        return None
    txt = str(raw).strip()
    if not txt:
        return None
    if re.fullmatch(r"\d+", txt):
        return int(now_ms) + int(txt) * 1000
    try:
        dt = parsedate_to_datetime(txt)
    except (TypeError, ValueError):
        logger.warning(
            "Invalid Retry-After header %r; ignoring and falling back to local backoff",
            raw,
        )
        return None
    if dt is None:
        logger.warning(
            "Unparseable Retry-After header %r; ignoring and falling back to local backoff",
            raw,
        )
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    target_ms = int(dt.timestamp() * 1000)
    return max(int(now_ms), target_ms)


def compute_exponential_backoff_ms(
    attempt_count: int,
    *,
    base_seconds: int = DEFAULT_RETRY_BASE_SECONDS,
    max_seconds: int = DEFAULT_RETRY_MAX_SECONDS,
) -> int:
    """Compute bounded exponential retry delay in ms: clamp(base * 2^(attempt-1), base, max)."""
    eff_att = max(1, int(attempt_count))
    base_s = max(1, int(base_seconds))
    max_s = max(base_s, int(max_seconds))
    delay_s = max(base_s, min(max_s, base_s * (2 ** (eff_att - 1))))
    return delay_s * 1000


_PRE_SEND_STREAK_META_KEY = "consumer_pre_send_streak"
_PENDING_BATCH_META_PREFIX = "pending_account_batch:"
_BATCH_CALL_SEQ_META_PREFIX = "batch_call_seq:"
_BATCH_ROSTER_META_PREFIX = "account_batch_roster:"
_ACCOUNT_CALL_SEQ_META_KEY = "consumer_account_call_seq"
_ACCOUNT_WATERMARKS_META_KEY = "consumer_account_watermarks"
_SUSPECTED_QUOTA_PROBE_META_KEY = "consumer_suspected_quota_probe"
_ACCOUNT_SESSION_META_KEY = "codex_account_session_binding"
_PRE_LAUNCH_ABORTS_DIR = "pre_launch_aborts"
_ACCOUNT_INTAKE_DIR = "account_intake_pending"
_SAFE_PROOF_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_ABORT_RETRY_WAIT_SECONDS = 60.0
_ABORT_RETRY_STEP_SECONDS = 0.2
_INFLIGHT_HANDOFFS_LOCK = threading.Lock()
_INFLIGHT_ACCOUNT_HANDOFFS: dict[str, list[tuple[BoundedIOHandle, frozenset[int]]]] = {}


def _read_int_meta(c: sqlite3.Connection, key: str, default: int = 0) -> int:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        (key,),
    ).fetchone()
    if row is None:
        return default
    try:
        return max(0, int(str(row["value"]).strip()))
    except (TypeError, ValueError):
        return default


def _write_meta_in_tx(c: sqlite3.Connection, key: str, value: str) -> None:
    c.execute(
        """INSERT INTO schema_meta (key, value) VALUES (?, ?)
           ON CONFLICT (key) DO UPDATE SET value = excluded.value""",
        (key, value),
    )


def _read_pre_send_streak(c: sqlite3.Connection) -> int:
    return _read_int_meta(c, _PRE_SEND_STREAK_META_KEY, 0)


def _write_pre_send_streak_in_tx(c: sqlite3.Connection, streak: int) -> None:
    _write_meta_in_tx(c, _PRE_SEND_STREAK_META_KEY, str(max(0, int(streak))))


def read_account_session_binding(c: sqlite3.Connection) -> dict[str, object] | None:
    """Read the persisted codex-account.lock session binding from schema_meta."""
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        (_ACCOUNT_SESSION_META_KEY,),
    ).fetchone()
    if row is None:
        return None
    try:
        parsed = json.loads(str(row["value"]))
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def bind_account_session_in_tx(c: sqlite3.Connection, *, session_token: str) -> None:
    """Bind the active codex_session() acquisition token inside schema_meta."""
    if not session_token:
        raise ValueError("session_token must be non-empty")
    payload = json.dumps(
        {
            "session_token": str(session_token),
            "bound_batch_id": None,
            "launched": False,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    _write_meta_in_tx(c, _ACCOUNT_SESSION_META_KEY, payload)


def _bind_batch_to_session_in_tx(
    c: sqlite3.Connection, *, session_token: str, batch_id: str
) -> None:
    binding = read_account_session_binding(c)
    if not binding or str(binding.get("session_token") or "") != str(session_token):
        raise RuntimeError(
            "Attempt journal batch must be recorded within the active codex_session() lock acquisition"
        )
    if bool(binding.get("launched", False)):
        raise RuntimeError(
            "Active codex_session() lock acquisition has already launched a Codex CLI call"
        )
    existing_batch = binding.get("bound_batch_id")
    if existing_batch is not None and str(existing_batch) != str(batch_id):
        raise RuntimeError(
            f"Active codex_session() acquisition already bound to batch {existing_batch!r}"
        )
    payload = json.dumps(
        {
            "session_token": str(session_token),
            "bound_batch_id": str(batch_id),
            "launched": False,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    _write_meta_in_tx(c, _ACCOUNT_SESSION_META_KEY, payload)


def mark_session_batch_launched_in_tx(
    c: sqlite3.Connection,
    *,
    session_token: str,
    batch_id: str,
    attempt_ids: Sequence[int],
    source: str,
    expected_jobs: Sequence[Any] | None = None,
    expected_request_id: str | None = None,
    now_ms_fn: Callable[[], int] = _default_now_ms,
) -> dict[str, int]:
    """Revalidate committed attempts and live ownership after acquiring BEGIN IMMEDIATE, then mark batch launched."""
    att_list = [int(a) for a in attempt_ids]
    if not att_list:
        raise RuntimeError("CodexAccountSession cannot launch with empty attempt_ids")
    lock_now_ms = int(now_ms_fn())

    binding = read_account_session_binding(c)
    if (
        not binding
        or str(binding.get("session_token") or "") != str(session_token)
        or str(binding.get("bound_batch_id") or "") != str(batch_id)
        or bool(binding.get("launched", False))
    ):
        raise RuntimeError(
            "CodexAccountSession cannot launch without an unlaunched committed batch bound to this acquisition"
        )

    rows = c.execute(
        """SELECT attempt_id, batch_id, source, job_id, arxiv_id, worker_id, lease_token, run_id,
                  outcome, consumed_at, response_path
           FROM llm_attempts
           WHERE batch_id = ?""",
        (str(batch_id),),
    ).fetchall()
    if len(rows) != len(att_list) or {int(r["attempt_id"]) for r in rows} != set(att_list):
        raise RuntimeError(
            f"Launch fence mismatch on batch {batch_id!r}: expected attempts {att_list}, found {[int(r['attempt_id']) for r in rows]}"
        )
    for r in rows:
        if (
            str(r["source"] or "") != source
            or r["outcome"] is not None
            or r["consumed_at"] is not None
            or r["response_path"] is not None
        ):
            raise RuntimeError(
                f"Attempt {r['attempt_id']} is no longer open/owned at launch commit"
            )

    owner_deadlines: list[int] = []
    if source == "consumer":
        if expected_jobs is None:
            raise RuntimeError("Launch fence requires expected_jobs for consumer calls")
        exp_tuples = {
            (int(j.job_id), str(j.worker_id), int(j.lease_token), str(j.run_id))
            for j in expected_jobs
        }
        got_tuples = {
            (
                int(r["job_id"]) if r["job_id"] is not None else -1,
                str(r["worker_id"] or ""),
                int(r["lease_token"]) if r["lease_token"] is not None else -1,
                str(r["run_id"] or ""),
            )
            for r in rows
        }
        if len(exp_tuples) != len(expected_jobs) or got_tuples != exp_tuples:
            raise RuntimeError("Launch fence consumer attempt ownership mismatch")
        for r in rows:
            j_row = c.execute(
                "SELECT status, worker_id, lease_token, lease_until, run_id FROM analysis_jobs WHERE job_id = ?",
                (int(r["job_id"]),),
            ).fetchone()
            if (
                j_row is None
                or j_row["status"] != "PROCESSING"
                or j_row["worker_id"] != r["worker_id"]
                or j_row["lease_token"] != r["lease_token"]
                or j_row["run_id"] != r["run_id"]
                or j_row["lease_until"] is None
                or int(j_row["lease_until"]) < lock_now_ms
            ):
                raise RuntimeError(
                    f"Launch fence live lease expired or lost for job {r['job_id']}"
                )
            owner_deadlines.append(int(j_row["lease_until"]))
    elif source == "api_review":
        exp_req = str(expected_request_id or "").strip()
        if not exp_req:
            raise RuntimeError("Launch fence requires non-empty expected_request_id")
        inflight_row = c.execute(
            "SELECT request_id, arxiv_id, expires_at FROM review_inflight WHERE request_id = ?",
            (exp_req,),
        ).fetchone()
        for r in rows:
            if (
                str(r["run_id"] or "") != exp_req
                or str(r["worker_id"] or "") != exp_req
                or inflight_row is None
                or inflight_row["request_id"] != exp_req
                or inflight_row["arxiv_id"] != r["arxiv_id"]
                or int(inflight_row["expires_at"]) < lock_now_ms
            ):
                raise RuntimeError(
                    f"Launch fence Review reservation expired or lost for request_id {exp_req!r}"
                )
        assert inflight_row is not None
        owner_deadlines.append(int(inflight_row["expires_at"]))
    else:
        raise RuntimeError(f"Unsupported attempt source {source!r}")

    payload = json.dumps(
        {
            "session_token": str(session_token),
            "bound_batch_id": str(batch_id),
            "launched": True,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    _write_meta_in_tx(c, _ACCOUNT_SESSION_META_KEY, payload)
    return {
        "commit_now_ms": int(lock_now_ms),
        "owner_deadline_ms": min(owner_deadlines),
    }


def clear_account_session_binding(
    c: sqlite3.Connection, *, session_token: str | None = None
) -> None:
    """Best-effort cleanup of the active codex-account.lock session binding on session exit."""
    binding = read_account_session_binding(c)
    if binding is None:
        return
    if session_token is not None and str(binding.get("session_token") or "") != str(session_token):
        return
    with write_tx(c):
        cur = read_account_session_binding(c)
        if cur is None:
            return
        if session_token is not None and str(cur.get("session_token") or "") != str(session_token):
            return
        c.execute(
            "DELETE FROM schema_meta WHERE key = ?",
            (_ACCOUNT_SESSION_META_KEY,),
        )


def _root_batch_id(batch_id: str) -> str:
    raw = str(batch_id or "")
    return (
        raw[: -len(":sibling_release")]
        if raw.endswith(":sibling_release")
        else raw
    )


def _alloc_account_call_seq_in_tx(c: sqlite3.Connection) -> int:
    nxt = _read_int_meta(c, _ACCOUNT_CALL_SEQ_META_KEY, 0) + 1
    _write_meta_in_tx(c, _ACCOUNT_CALL_SEQ_META_KEY, str(nxt))
    return nxt


def _get_or_alloc_batch_call_seq_in_tx(
    c: sqlite3.Connection, *, root_batch: str | None
) -> int:
    if not root_batch:
        return _alloc_account_call_seq_in_tx(c)
    key = f"{_BATCH_CALL_SEQ_META_PREFIX}{root_batch}"
    existing = _read_int_meta(c, key, 0)
    if existing > 0:
        cur_counter = _read_int_meta(c, _ACCOUNT_CALL_SEQ_META_KEY, 0)
        if existing > cur_counter:
            _write_meta_in_tx(c, _ACCOUNT_CALL_SEQ_META_KEY, str(existing))
        return existing
    seq = _alloc_account_call_seq_in_tx(c)
    _write_meta_in_tx(c, key, str(seq))
    return seq


def _cleanup_batch_call_seq_in_tx(
    c: sqlite3.Connection, *, root_batch: str | None
) -> None:
    if root_batch:
        c.execute(
            "DELETE FROM schema_meta WHERE key = ?",
            (f"{_BATCH_CALL_SEQ_META_PREFIX}{root_batch}",),
        )
        c.execute(
            "DELETE FROM schema_meta WHERE key = ?",
            (f"{_BATCH_ROSTER_META_PREFIX}{root_batch}",),
        )


def _intake_event_digest(
    *,
    source: str,
    root_batch: str,
    call_seq: int | None,
    request_id: str | None,
    attempt_ids: Sequence[int],
    jobs_spec: Sequence[dict[str, Any]],
    sibs_spec: Sequence[dict[str, Any]],
    err_cls: str,
    retry_at: int,
    outcome_at: int,
) -> str:
    canonical = {
        "source": str(source),
        "root_batch": str(root_batch),
        "call_seq": int(call_seq) if call_seq is not None and int(call_seq) > 0 else None,
        "request_id": str(request_id) if request_id else None,
        "attempt_ids": sorted(int(a) for a in attempt_ids),
        "jobs": sorted(
            [
                int(j["job_id"]),
                str(j["worker_id"]),
                int(j["lease_token"]),
                str(j.get("run_id") or ""),
                str(j.get("arxiv_id") or ""),
                int(j.get("version") or 0),
                str(j.get("analysis_profile") or ""),
            ]
            for j in jobs_spec
        ),
        "sibs": sorted(
            [
                int(s["job_id"]),
                str(s["worker_id"]),
                int(s["lease_token"]),
                str(s.get("run_id") or ""),
                str(s.get("arxiv_id") or ""),
                int(s.get("version") or 0),
                str(s.get("analysis_profile") or ""),
            ]
            for s in sibs_spec
        ),
        "error_class": str(err_cls),
        "retry_at": int(retry_at),
        "outcome_at": int(outcome_at),
    }
    return hashlib.sha256(
        json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _write_batch_roster_in_tx(
    c: sqlite3.Connection,
    *,
    source: str,
    batch_id: str,
    request_id: str | None = None,
    attempt_ids: Sequence[int],
    jobs: Sequence[Any] = (),
    siblings: Sequence[Any] = (),
) -> None:
    root_batch = _root_batch_id(batch_id)
    if not root_batch:
        return
    call_seq = _read_int_meta(c, f"{_BATCH_CALL_SEQ_META_PREFIX}{root_batch}", 0)
    job_keys = [
        [
            int(j.job_id),
            str(j.worker_id or ""),
            int(j.lease_token),
            str(getattr(j, "run_id", "") or ""),
            str(getattr(j, "arxiv_id", "") or ""),
            int(getattr(j, "version", 0) or 0),
            str(getattr(j, "analysis_profile", "") or ""),
        ]
        for j in jobs
    ]
    sibling_keys = [
        [
            int(s.job_id),
            str(s.worker_id or ""),
            int(s.lease_token),
            str(getattr(s, "run_id", "") or ""),
            str(getattr(s, "arxiv_id", "") or ""),
            int(getattr(s, "version", 0) or 0),
            str(getattr(s, "analysis_profile", "") or ""),
        ]
        for s in siblings
    ]
    payload = {
        "source": str(source),
        "root_batch": root_batch,
        "call_seq": call_seq if call_seq > 0 else None,
        "request_id": str(request_id).strip() if request_id else None,
        "attempt_ids": sorted(int(a) for a in attempt_ids),
        "job_keys": sorted(job_keys),
        "sibling_keys": sorted(sibling_keys),
    }
    _write_meta_in_tx(
        c,
        f"{_BATCH_ROSTER_META_PREFIX}{root_batch}",
        json.dumps(payload, sort_keys=True, separators=(",", ":")),
    )


def _read_batch_roster(c: sqlite3.Connection, *, root_batch: str) -> dict[str, Any] | None:
    if not root_batch:
        return None
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        (f"{_BATCH_ROSTER_META_PREFIX}{root_batch}",),
    ).fetchone()
    if row is None:
        return None
    try:
        parsed = json.loads(row["value"])
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def _record_applied_intake_digest_in_tx(
    c: sqlite3.Connection, *, root_batch: str, digest: str, outcome_at: int
) -> None:
    if not root_batch or not digest:
        return
    wm = _read_account_watermarks(c)
    applied = wm.get("applied_batches")
    if not isinstance(applied, dict):
        applied = {}
    applied[str(root_batch)] = {"digest": str(digest), "applied_at": int(outcome_at)}
    if len(applied) > 256:
        ordered = sorted(
            applied.items(),
            key=lambda kv: int(kv[1].get("applied_at", 0)) if isinstance(kv[1], dict) else 0,
        )
        applied = dict(ordered[-256:])
    wm["applied_batches"] = applied
    _write_account_watermarks_in_tx(c, wm)


def _register_inflight_account_handoff(
    store_dir: str | os.PathLike[str],
    handle: BoundedIOHandle,
    job_ids: frozenset[int],
) -> None:
    canon = str(Path(store_dir).resolve())
    with _INFLIGHT_HANDOFFS_LOCK:
        lst = _INFLIGHT_ACCOUNT_HANDOFFS.setdefault(canon, [])
        lst[:] = [(h, j) for h, j in lst if not h.done()]
        lst.append((handle, job_ids))


def _active_inflight_handoff_job_ids(store_dir: Path | None) -> set[int]:
    if store_dir is None:
        return set()
    canon = str(store_dir.resolve())
    out: set[int] = set()
    with _INFLIGHT_HANDOFFS_LOCK:
        lst = _INFLIGHT_ACCOUNT_HANDOFFS.get(canon, [])
        alive = [(h, j) for h, j in lst if not h.done()]
        if alive:
            _INFLIGHT_ACCOUNT_HANDOFFS[canon] = alive
            for _h, jids in alive:
                out.update(jids)
        elif canon in _INFLIGHT_ACCOUNT_HANDOFFS:
            _INFLIGHT_ACCOUNT_HANDOFFS.pop(canon, None)
    return out


def await_inflight_account_handoffs(
    store_dir: str | os.PathLike[str] | None,
    *,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> None:
    """Await completion of any in-process or cross-process account durability handoffs for store_dir."""
    if store_dir is None:
        return
    canon = str(Path(store_dir).resolve())
    with _INFLIGHT_HANDOFFS_LOCK:
        pending = list(_INFLIGHT_ACCOUNT_HANDOFFS.get(canon, []))
    for handle, _jids in pending:
        if handle.done():
            continue
        try:
            handle.wait(deadline_mono=deadline_mono, mono_fn=mono_fn, op_name="account_handoff")
        except BoundedIOTimeoutError:
            raise
        except Exception:
            pass
    if pending:
        with _INFLIGHT_HANDOFFS_LOCK:
            cur = _INFLIGHT_ACCOUNT_HANDOFFS.get(canon, [])
            rem = [(h, j) for h, j in cur if not h.done()]
            if rem:
                _INFLIGHT_ACCOUNT_HANDOFFS[canon] = rem
            else:
                _INFLIGHT_ACCOUNT_HANDOFFS.pop(canon, None)
    wait_handoff_lock_released(
        "account-handoff",
        store_dir=store_dir,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
    )


def _read_account_watermarks(c: sqlite3.Connection) -> dict[str, Any]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        (_ACCOUNT_WATERMARKS_META_KEY,),
    ).fetchone()
    if row is None:
        return {}
    try:
        parsed = json.loads(row["value"])
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _write_account_watermarks_in_tx(
    c: sqlite3.Connection, watermarks: dict[str, Any]
) -> None:
    _write_meta_in_tx(
        c,
        _ACCOUNT_WATERMARKS_META_KEY,
        json.dumps(watermarks, sort_keys=True, separators=(",", ":")),
    )


def _read_suspected_quota_probe(c: sqlite3.Connection) -> dict[str, Any] | None:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        (_SUSPECTED_QUOTA_PROBE_META_KEY,),
    ).fetchone()
    if row is None:
        return None
    try:
        parsed = json.loads(row["value"])
        if isinstance(parsed, dict) and parsed.get("active") is True:
            return parsed
    except Exception:
        pass
    return None


def is_suspected_quota_probe_active(
    c: sqlite3.Connection, *, exclude_batch_id: str | None = None
) -> bool:
    """Return True if an earlier batch opened a durable suspected_quota 60s probe."""
    probe = _read_suspected_quota_probe(c)
    if probe is None:
        return False
    if exclude_batch_id:
        return str(probe.get("root_batch") or "") != _root_batch_id(exclude_batch_id)
    return True


def _clear_suspected_quota_probe_in_tx(c: sqlite3.Connection) -> None:
    c.execute(
        "DELETE FROM schema_meta WHERE key = ?",
        (_SUSPECTED_QUOTA_PROBE_META_KEY,),
    )


def _default_streak_op(error_class: str, *, connectivity_proved: bool | None) -> str:
    if error_class == "network_pre_send":
        return "increment"
    if connectivity_proved is True:
        return "reset"
    if connectivity_proved is False:
        return "noop"
    if error_class in ("quota_exhausted", "suspected_quota", "rate_limited"):
        return "reset"
    return "noop"


def get_consecutive_pre_send_failures(
    c: sqlite3.Connection, *, exclude_batch_id: str | None = None
) -> int:
    """Read durable account-level consecutive network_pre_send failure count."""
    _ = exclude_batch_id
    return _read_pre_send_streak(c)


def compute_account_error_retry_at(
    error_class: str,
    *,
    retry_after_raw: str | None = None,
    attempt_count: int = 1,
    now_ms: int,
    conn: sqlite3.Connection | None = None,
    exclude_batch_id: str | None = None,
) -> int:
    """Compute account/job retry_at epoch ms according to plan §4.3."""
    if error_class == "quota_exhausted":
        cooldown_s = _parse_duration_seconds(
            os.environ.get("QUOTA_COOLDOWN"), DEFAULT_QUOTA_COOLDOWN_SECONDS
        )
        return int(now_ms) + cooldown_s * 1000
    if error_class == "suspected_quota":
        confirm_s = _parse_duration_seconds(
            os.environ.get("QUOTA_CONFIRM_RETRY_DELAY"), DEFAULT_QUOTA_CONFIRM_RETRY_SECONDS
        )
        return int(now_ms) + confirm_s * 1000
    if error_class == "rate_limited":
        parsed = parse_retry_after_ms(retry_after_raw, now_ms=now_ms)
        max_s = _parse_duration_seconds(
            os.environ.get("RATE_LIMIT_MAX_BACKOFF_SECONDS"),
            DEFAULT_RATE_LIMIT_MAX_BACKOFF_SECONDS,
        )
        if parsed is not None:
            delay_s = max(0.0, (parsed - int(now_ms)) / 1000.0)
            if delay_s > max_s:
                logger.warning(
                    "Retry-After %r (%.0fs) exceeds RATE_LIMIT_MAX_BACKOFF_SECONDS=%ds; keeping exact server deadline without truncation",
                    retry_after_raw,
                    delay_s,
                    max_s,
                )
            return parsed
        min_s = _parse_duration_seconds(
            os.environ.get("RATE_LIMIT_MIN_BACKOFF_SECONDS"),
            DEFAULT_RATE_LIMIT_MIN_BACKOFF_SECONDS,
        )
        eff_att = max(1, int(attempt_count))
        raw_backoff_s = 60 * (2 ** (eff_att - 1))
        clamped_s = max(min_s, min(max_s, raw_backoff_s))
        return int(now_ms) + clamped_s * 1000
    if error_class == "network_pre_send":
        base_s = _parse_duration_seconds(
            os.environ.get("RETRY_BASE_SECONDS"), DEFAULT_RETRY_BASE_SECONDS
        )
        max_s = _parse_duration_seconds(
            os.environ.get("RETRY_MAX_SECONDS"), DEFAULT_RETRY_MAX_SECONDS
        )
        tier = (
            _read_pre_send_streak(conn) + 1
            if conn is not None
            else max(1, int(attempt_count))
        )
        return int(now_ms) + compute_exponential_backoff_ms(
            tier, base_seconds=base_s, max_seconds=max_s
        )
    return int(now_ms) + DEFAULT_SHORT_ACCOUNT_BACKOFF_SECONDS * 1000


def resolve_account_error_disposition(
    c: sqlite3.Connection | None,
    *,
    error_class: str,
    retry_after_raw: str | None = None,
    attempt_count: int = 1,
    now_ms: int,
    exclude_batch_id: str | None = None,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> tuple[str, int]:
    """Resolve suspected_quota probe repetition to rate_limited before persisting outcome."""
    if c is not None and deadline_mono is not None:
        apply_busy_timeout(c, deadline_mono, cap_ms=busy_cap_ms)
    eff_class = error_class
    if (
        error_class == "suspected_quota"
        and c is not None
        and is_suspected_quota_probe_active(c, exclude_batch_id=exclude_batch_id)
    ):
        eff_class = "rate_limited"
    retry_at = compute_account_error_retry_at(
        eff_class,
        retry_after_raw=retry_after_raw,
        attempt_count=attempt_count,
        now_ms=now_ms,
        conn=c,
        exclude_batch_id=exclude_batch_id,
    )
    return eff_class, retry_at


def compute_schedule_after_outcome(
    *,
    outcome: str,
    baseline: int | None,
    retry_at: int | None,
    now_ms: int,
) -> int:
    """Shared schedule merge rule between account outcomes and the baseline next run time."""
    target = int(retry_at) if retry_at is not None else now_ms
    # A due/past baseline (<= now_ms, e.g. the trigger that started this run) must not
    # pull a new +60s probe or short backoff back to immediate restart.
    if baseline is None or int(baseline) <= int(now_ms):
        return target
    base_val = int(baseline)

    if outcome == "quota_exhausted":
        return max(base_val, target)
    if outcome == "suspected_quota":
        return min(base_val, target)
    if outcome == "rate_limited":
        return target
    if outcome in ("network_pre_send", "service_unavailable"):
        return min(base_val, target)
    if outcome == "auth":
        return max(base_val, target)
    return target


def _job_rollback_target(outcome: str, retry_at: int) -> tuple[str, int | None]:
    if outcome in ("quota_exhausted", "suspected_quota"):
        return "DEFERRED_QUOTA", int(retry_at)
    if outcome == "auth":
        return "PENDING", None
    return "RETRY_WAIT", int(retry_at)


def _get_or_update_watermark_seq_in_tx(
    c: sqlite3.Connection,
    *,
    call_seq: int | None,
    outcome_at: int,
    allow_out_of_band_check: bool = True,
) -> tuple[bool, dict[str, Any]]:
    """Check whether (call_seq, outcome_at) is newer than all previously applied account updates."""
    wm = _read_account_watermarks(c)
    latest_seq = int(wm.get("latest_seq") or 0)
    latest_at = int(wm.get("latest_at") or 0)
    managed_ext_seq = int(wm.get("managed_external_seq") or 0)

    c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
    st = c.execute(
        "SELECT external_schedule_seq, quota_resume_at, rate_limit_until, next_run_at, updated_at "
        "FROM consumer_state WHERE id = 1"
    ).fetchone()
    if allow_out_of_band_check and st is not None:
        live_ext = int(st["external_schedule_seq"] or 0)
        st_updated = st["updated_at"]
        has_state_deadline = (
            st["rate_limit_until"] is not None
            or st["quota_resume_at"] is not None
            or st["next_run_at"] is not None
        )
        if (
            live_ext > managed_ext_seq
            and has_state_deadline
            and st_updated is not None
            and int(outcome_at) <= int(st_updated)
        ):
            return False, wm

    if call_seq is not None and latest_seq > 0:
        if int(call_seq) < latest_seq:
            return False, wm
    elif latest_at > 0 and int(outcome_at) < latest_at:
        return False, wm

    return True, wm


def _record_applied_watermark_in_tx(
    c: sqlite3.Connection,
    wm: dict[str, Any],
    *,
    call_seq: int | None,
    outcome_at: int,
    managed_ext_seq: int | None = None,
    root_batch: str | None = None,
) -> None:
    updated_wm = dict(wm)
    if call_seq is not None:
        updated_wm["latest_seq"] = max(int(updated_wm.get("latest_seq") or 0), int(call_seq))
    updated_wm["latest_at"] = max(int(updated_wm.get("latest_at") or 0), int(outcome_at))
    if managed_ext_seq is not None:
        updated_wm["managed_external_seq"] = max(
            int(updated_wm.get("managed_external_seq") or 0), int(managed_ext_seq)
        )
    if root_batch:
        recent = [
            str(x)
            for x in (updated_wm.get("recent_batches") or ())
            if isinstance(x, str) and x and x != root_batch
        ]
        recent.append(root_batch)
        updated_wm["recent_batches"] = recent[-128:]
    _write_account_watermarks_in_tx(c, updated_wm)


def _is_batch_account_event_applied_in_tx(
    c: sqlite3.Connection,
    *,
    root_batch: str | None,
) -> bool:
    if not root_batch:
        return False
    wm = _read_account_watermarks(c)
    recent = wm.get("recent_batches")
    if isinstance(recent, list) and root_batch in recent:
        return True
    meta_row = c.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        (f"{_PENDING_BATCH_META_PREFIX}{root_batch}",),
    ).fetchone()
    if meta_row is not None:
        try:
            if json.loads(meta_row["value"]).get("applied") is True:
                return True
        except Exception:
            pass
    placeholders = ",".join("?" for _ in ACCOUNT_RECOVERY_OUTCOMES)
    return bool(
        c.execute(
            f"""SELECT EXISTS(
                   SELECT 1 FROM llm_attempts
                   WHERE (batch_id = ? OR batch_id = ?)
                     AND outcome IN ({placeholders})
                     AND consumed_at IS NOT NULL
               )""",
            (root_batch, f"{root_batch}:sibling_release", *ACCOUNT_RECOVERY_OUTCOMES),
        ).fetchone()[0]
    )


def _apply_consumer_state_outcome_in_tx(
    c: sqlite3.Connection,
    *,
    outcome: str,
    retry_at: int,
    outcome_at: int,
    now_ms: int,
    schedule_source: str,
    root_batch: str | None = None,
    call_seq: int | None = None,
    clear_probe_quota_if_rate: bool = False,
    probe_quota_at: int | None = None,
) -> int:
    """Apply outcome cooldown, suspected_quota probe tracking, and computed next_run_at in write_tx."""
    c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
    state = c.execute(
        "SELECT next_run_at, last_run_finished_at, quota_exhausted_at, quota_resume_at, rate_limit_until, external_schedule_seq "
        "FROM consumer_state WHERE id = 1"
    ).fetchone()
    raw_next = state["next_run_at"] if state is not None else None
    raw_last_fin = state["last_run_finished_at"] if state is not None else None
    baseline: int | None = int(raw_next) if raw_next is not None else None
    if baseline is None or baseline <= int(now_ms):
        if raw_last_fin is not None:
            cooldown_ms = (
                _parse_duration_seconds(
                    os.environ.get("QUOTA_COOLDOWN"), DEFAULT_QUOTA_COOLDOWN_SECONDS
                )
                * 1000
            )
            fin_base = int(raw_last_fin) + cooldown_ms
            if fin_base > int(now_ms):
                baseline = fin_base
    cur_q_ex = state["quota_exhausted_at"] if state is not None else None
    cur_q_res = state["quota_resume_at"] if state is not None else None
    cur_rate = state["rate_limit_until"] if state is not None else None

    if outcome == "suspected_quota":
        cur_q_ex = int(outcome_at)
        cur_q_res = int(retry_at)
        _write_meta_in_tx(
            c,
            _SUSPECTED_QUOTA_PROBE_META_KEY,
            json.dumps(
                {
                    "active": True,
                    "root_batch": root_batch or "",
                    "probe_at": int(retry_at),
                    "started_at": int(outcome_at),
                    "call_seq": int(call_seq) if call_seq is not None else 0,
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
        )
    elif outcome == "quota_exhausted":
        cur_q_ex = int(outcome_at)
        cur_q_res = int(retry_at)
        _clear_suspected_quota_probe_in_tx(c)
    elif outcome == "rate_limited":
        cur_rate = int(retry_at)
        _clear_suspected_quota_probe_in_tx(c)
        if clear_probe_quota_if_rate and (
            probe_quota_at is None or (cur_q_res is not None and int(cur_q_res) == int(probe_quota_at))
        ):
            cur_q_ex = None
            cur_q_res = None
    elif outcome == "auth":
        _clear_suspected_quota_probe_in_tx(c)

    computed_next = compute_schedule_after_outcome(
        outcome=outcome,
        baseline=baseline,
        retry_at=retry_at,
        now_ms=now_ms,
    )
    c.execute(
        """UPDATE consumer_state
           SET quota_exhausted_at = ?,
               quota_resume_at = ?,
               rate_limit_until = ?,
               next_run_at = ?,
               external_schedule_seq = external_schedule_seq + 1,
               schedule_source = ?,
               updated_at = ?
           WHERE id = 1""",
        (cur_q_ex, cur_q_res, cur_rate, computed_next, schedule_source, now_ms),
    )
    return computed_next


def _rollback_fenced_job_in_tx(
    c: sqlite3.Connection,
    *,
    job_id: int,
    worker_id: str | None,
    lease_token: int | None,
    outcome: str,
    error_class: str,
    last_error: str | None,
    retry_at: int,
) -> int:
    new_status, new_next_retry = _job_rollback_target(outcome, retry_at)
    cur = c.execute(
        """UPDATE analysis_jobs
           SET status = ?,
               attempt_count = MAX(attempt_count - 1, 0),
               last_error = COALESCE(?, last_error, ?),
               error_class = ?,
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = ?
           WHERE job_id = ?
             AND status = 'PROCESSING'
             AND worker_id IS ?
             AND lease_token IS ?""",
        (
            new_status,
            last_error,
            error_class,
            error_class,
            new_next_retry,
            int(job_id),
            worker_id,
            lease_token,
        ),
    )
    return int(cur.rowcount or 0)


def persist_attempt_outcome(
    c: sqlite3.Connection,
    attempt_ids: Sequence[int],
    *,
    error_class: str,
    retry_at: int,
    now_ms: int,
    uncalled_siblings: Sequence[ClaimedJob] = (),
    sibling_ids_out: list[int] | None = None,
    connectivity_proved: bool | None = None,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> int:
    """Commit known account/service error outcome, sibling releases, and call-order metadata atomically."""
    if not attempt_ids and not uncalled_siblings:
        return 0
    if error_class not in ACCOUNT_RECOVERY_OUTCOMES:
        raise ValueError(f"Unsupported account outcome {error_class!r}")
    updated = 0
    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_cap_ms):
        parent_batch_id: str | None = None
        if attempt_ids:
            row_b = c.execute(
                "SELECT batch_id FROM llm_attempts WHERE attempt_id = ?",
                (int(attempt_ids[0]),),
            ).fetchone()
            if row_b is not None:
                parent_batch_id = _root_batch_id(str(row_b["batch_id"]))
        root_batch = parent_batch_id or f"batch-{int(now_ms)}-{uuid.uuid4().hex[:8]}"
        call_seq = _get_or_alloc_batch_call_seq_in_tx(c, root_batch=root_batch)

        eff_error_class = error_class
        eff_retry_at = int(retry_at)
        streak_op = _default_streak_op(eff_error_class, connectivity_proved=connectivity_proved)

        meta_key = f"{_PENDING_BATCH_META_PREFIX}{root_batch}"
        existing_meta = c.execute(
            "SELECT value FROM schema_meta WHERE key = ?",
            (meta_key,),
        ).fetchone()
        already_applied = False
        if existing_meta is not None:
            try:
                already_applied = bool(json.loads(existing_meta["value"]).get("applied", False))
            except Exception:
                already_applied = False
        meta_val = json.dumps(
            {
                "batch_id": root_batch,
                "call_seq": int(call_seq),
                "outcome": eff_error_class,
                "retry_at": eff_retry_at,
                "outcome_at": int(now_ms),
                "streak_op": streak_op,
                "applied": already_applied,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        _write_meta_in_tx(c, meta_key, meta_val)

        for att_id in attempt_ids:
            cur = c.execute(
                """UPDATE llm_attempts
                   SET outcome = ?,
                       error_class = ?,
                       retry_at = ?,
                       finished_at = ?,
                       outcome_at = ?
                   WHERE attempt_id = ?
                     AND consumed_at IS NULL""",
                (
                    eff_error_class,
                    eff_error_class,
                    eff_retry_at,
                    int(now_ms),
                    int(now_ms),
                    int(att_id),
                ),
            )
            updated += int(cur.rowcount or 0)
        if uncalled_siblings:
            sib_batch_id = f"{root_batch}:sibling_release"
            for sib in uncalled_siblings:
                row_s = c.execute(
                    """INSERT INTO llm_attempts (
                           batch_id, source, job_id, arxiv_id, version, analysis_profile,
                           run_id, worker_id, lease_token, started_at, finished_at,
                           outcome, error_class, retry_at, outcome_at, consumed_at
                       ) VALUES (?, 'consumer_sibling_release', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                       RETURNING attempt_id""",
                    (
                        sib_batch_id,
                        int(sib.job_id),
                        sib.arxiv_id,
                        int(sib.version),
                        sib.analysis_profile,
                        sib.run_id,
                        sib.worker_id,
                        int(sib.lease_token),
                        int(now_ms),
                        int(now_ms),
                        eff_error_class,
                        eff_error_class,
                        eff_retry_at,
                        int(now_ms),
                    ),
                ).fetchone()
                if row_s is not None:
                    if sibling_ids_out is not None:
                        sibling_ids_out.append(int(row_s["attempt_id"]))
                    updated += 1
    return updated


def record_account_connectivity_observation(
    c: sqlite3.Connection,
    *,
    batch_id: str | None,
    connectivity_proved: bool,
    now_ms: int,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> bool:
    """Persist and apply an upstream connectivity observation in monotonic call order inside account lock."""
    root_batch = _root_batch_id(batch_id) if batch_id else None
    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_cap_ms):
        call_seq = _get_or_alloc_batch_call_seq_in_tx(c, root_batch=root_batch)
        _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
        if not connectivity_proved:
            return False
        is_current, wm = _get_or_update_watermark_seq_in_tx(
            c, call_seq=call_seq, outcome_at=now_ms, allow_out_of_band_check=False
        )
        if not is_current:
            return False
        _write_pre_send_streak_in_tx(c, 0)
        _clear_suspected_quota_probe_in_tx(c)
        _record_applied_watermark_in_tx(
            c, wm, call_seq=call_seq, outcome_at=now_ms
        )
        return True


def close_batch_split_attempts(
    c: sqlite3.Connection,
    attempt_ids: Sequence[int],
    *,
    error_class: str,
    now_ms: int,
) -> int:
    """Close failed batch-split llm_attempts as terminal audit rows without modifying attempt_count."""
    if not attempt_ids:
        return 0
    if error_class not in ("batch_context_limit", "batch_output_limit"):
        raise ValueError(f"Unsupported batch split error_class {error_class!r}")
    updated = 0
    with write_tx(c):
        row_b = c.execute(
            "SELECT batch_id FROM llm_attempts WHERE attempt_id = ?",
            (int(attempt_ids[0]),),
        ).fetchone()
        root_batch = _root_batch_id(str(row_b["batch_id"])) if row_b is not None else None
        call_seq = _get_or_alloc_batch_call_seq_in_tx(c, root_batch=root_batch)
        for att_id in attempt_ids:
            cur = c.execute(
                """UPDATE llm_attempts
                   SET outcome = ?,
                       error_class = ?,
                       finished_at = ?,
                       outcome_at = ?,
                       consumed_at = ?
                   WHERE attempt_id = ?
                     AND consumed_at IS NULL""",
                (
                    error_class,
                    error_class,
                    int(now_ms),
                    int(now_ms),
                    int(now_ms),
                    int(att_id),
                ),
            )
            updated += int(cur.rowcount or 0)
        is_current, wm = _get_or_update_watermark_seq_in_tx(
            c, call_seq=call_seq, outcome_at=now_ms, allow_out_of_band_check=False
        )
        if is_current:
            _write_pre_send_streak_in_tx(c, 0)
            _clear_suspected_quota_probe_in_tx(c)
            _record_applied_watermark_in_tx(
                c, wm, call_seq=call_seq, outcome_at=now_ms
            )
        _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
    return updated


def release_unstarted_sibling_jobs(
    c: sqlite3.Connection,
    jobs: Sequence[ClaimedJob],
    *,
    outcome: str,
    last_error: str,
    retry_at: int | None,
) -> int:
    """Atomically release uncalled PROCESSING jobs (e.g. inter-batch cooldown rejection) with 0 attempts."""
    if not jobs:
        return 0
    new_status, new_next_retry = (
        ("DEFERRED_QUOTA", int(retry_at) if retry_at is not None else None)
        if outcome in ("quota_exhausted", "suspected_quota")
        else (
            ("PENDING", None)
            if outcome in ("auth", "codex_busy", "pending", "split_depth_limit")
            else ("RETRY_WAIT", int(retry_at) if retry_at is not None else None)
        )
    )
    released = 0
    with write_tx(c):
        for j in jobs:
            cur = c.execute(
                """UPDATE analysis_jobs
                   SET status = ?,
                       attempt_count = MAX(attempt_count - 1, 0),
                       last_error = ?,
                       error_class = ?,
                       lease_until = NULL,
                       lease_token = lease_token + 1,
                       worker_id = NULL,
                       next_retry_at = ?
                   WHERE job_id = ?
                     AND status = 'PROCESSING'
                     AND worker_id = ?
                     AND lease_token = ?""",
                (
                    new_status,
                    last_error[:500],
                    outcome,
                    new_next_retry,
                    j.job_id,
                    j.worker_id,
                    j.lease_token,
                ),
            )
            released += int(cur.rowcount or 0)
    return released


def _apply_batch_account_state_once_in_tx(
    c: sqlite3.Connection,
    *,
    root_batch: str | None,
    outcome: str,
    retry_at: int,
    outcome_at: int,
    now_ms: int,
    schedule_source: str,
    streak_op: str,
    call_seq: int | None = None,
    persist_pending_meta: bool = True,
) -> tuple[int | None, bool, str, int]:
    """Apply consumer_state cooldown and streak once per logical batch in monotonic call order."""
    eff_call_seq: int | None = call_seq if (call_seq is not None and int(call_seq) > 0) else None
    if root_batch:
        if _is_batch_account_event_applied_in_tx(c, root_batch=root_batch):
            meta_row = c.execute(
                "SELECT value FROM schema_meta WHERE key = ?",
                (f"{_PENDING_BATCH_META_PREFIX}{root_batch}",),
            ).fetchone()
            eff_o = outcome
            eff_r = int(retry_at)
            if meta_row is not None:
                try:
                    rec = json.loads(meta_row["value"])
                    eff_o = str(rec.get("outcome") or outcome)
                    if rec.get("retry_at") is not None:
                        eff_r = int(rec["retry_at"])
                except Exception:
                    pass
            return None, False, eff_o, eff_r

        meta_key = f"{_PENDING_BATCH_META_PREFIX}{root_batch}"
        meta_row = c.execute(
            "SELECT value FROM schema_meta WHERE key = ?",
            (meta_key,),
        ).fetchone()
        if meta_row is not None:
            try:
                rec = json.loads(meta_row["value"])
            except Exception:
                rec = {}
            eff_outcome = str(rec.get("outcome") or outcome)
            eff_retry_at = int(rec["retry_at"]) if rec.get("retry_at") is not None else int(retry_at)
            eff_outcome_at = (
                int(rec["outcome_at"]) if rec.get("outcome_at") is not None else int(outcome_at)
            )
            eff_streak_op = str(rec.get("streak_op") or streak_op)
            if rec.get("call_seq") is not None:
                eff_call_seq = int(rec["call_seq"])
            elif eff_call_seq is None:
                seq_meta = _read_int_meta(c, f"{_BATCH_CALL_SEQ_META_PREFIX}{root_batch}", 0)
                eff_call_seq = seq_meta if seq_meta > 0 else _alloc_account_call_seq_in_tx(c)
        else:
            if eff_call_seq is None:
                seq_meta = _read_int_meta(c, f"{_BATCH_CALL_SEQ_META_PREFIX}{root_batch}", 0)
                eff_call_seq = seq_meta if seq_meta > 0 else None
            eff_outcome = outcome
            eff_retry_at = int(retry_at)
            eff_outcome_at = int(outcome_at)
            eff_streak_op = streak_op
            rec = (
                {
                    "batch_id": root_batch,
                    "call_seq": eff_call_seq,
                    "outcome": eff_outcome,
                    "retry_at": eff_retry_at,
                    "outcome_at": eff_outcome_at,
                    "streak_op": eff_streak_op,
                }
                if persist_pending_meta
                else None
            )
    else:
        if eff_call_seq is None:
            eff_call_seq = _alloc_account_call_seq_in_tx(c)
        eff_outcome = outcome
        eff_retry_at = int(retry_at)
        eff_outcome_at = int(outcome_at)
        eff_streak_op = streak_op
        rec = None
        meta_key = ""

    probe = _read_suspected_quota_probe(c)
    clear_probe_quota_if_rate = eff_outcome == "rate_limited" and probe is not None
    probe_quota_at = (
        int(probe["probe_at"])
        if probe is not None and probe.get("probe_at") is not None
        else None
    )

    is_current, wm = _get_or_update_watermark_seq_in_tx(
        c, call_seq=eff_call_seq, outcome_at=eff_outcome_at, allow_out_of_band_check=True
    )
    if not is_current:
        if not persist_pending_meta and root_batch:
            _record_applied_watermark_in_tx(
                c,
                wm,
                call_seq=None,
                outcome_at=eff_outcome_at,
                root_batch=root_batch,
            )
            _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
        elif rec is not None and root_batch:
            rec["applied"] = True
            _write_meta_in_tx(
                c, meta_key, json.dumps(rec, sort_keys=True, separators=(",", ":"))
            )
            _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
        return None, False, eff_outcome, eff_retry_at

    computed_next = _apply_consumer_state_outcome_in_tx(
        c,
        outcome=eff_outcome,
        retry_at=eff_retry_at,
        outcome_at=eff_outcome_at,
        now_ms=now_ms,
        schedule_source=schedule_source,
        root_batch=root_batch,
        call_seq=eff_call_seq,
        clear_probe_quota_if_rate=clear_probe_quota_if_rate,
        probe_quota_at=probe_quota_at,
    )
    if eff_streak_op == "increment":
        _write_pre_send_streak_in_tx(c, _read_pre_send_streak(c) + 1)
    elif eff_streak_op == "reset":
        _write_pre_send_streak_in_tx(c, 0)

    post_ext_row = c.execute(
        "SELECT external_schedule_seq FROM consumer_state WHERE id = 1"
    ).fetchone()
    _record_applied_watermark_in_tx(
        c,
        wm,
        call_seq=eff_call_seq,
        outcome_at=eff_outcome_at,
        managed_ext_seq=(int(post_ext_row["external_schedule_seq"]) if post_ext_row is not None else None),
        root_batch=(root_batch if (root_batch and not persist_pending_meta) else None),
    )

    if not persist_pending_meta and root_batch:
        _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
    elif rec is not None and root_batch:
        rec["applied"] = True
        _write_meta_in_tx(
            c,
            meta_key,
            json.dumps(rec, sort_keys=True, separators=(",", ":")),
        )
        _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
    return computed_next, True, eff_outcome, eff_retry_at


def _cleanup_pending_batch_meta_if_fully_consumed_in_tx(
    c: sqlite3.Connection, *, root_batch: str
) -> None:
    if not root_batch:
        return
    placeholders = ",".join("?" for _ in ACCOUNT_RECOVERY_OUTCOMES)
    rem = c.execute(
        f"""SELECT EXISTS(
               SELECT 1 FROM llm_attempts
               WHERE (batch_id = ? OR batch_id = ?)
                 AND outcome IN ({placeholders})
                 AND consumed_at IS NULL
           )""",
        (root_batch, f"{root_batch}:sibling_release", *ACCOUNT_RECOVERY_OUTCOMES),
    ).fetchone()[0]
    if not rem:
        c.execute(
            "DELETE FROM schema_meta WHERE key = ?",
            (f"{_PENDING_BATCH_META_PREFIX}{root_batch}",),
        )
        _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)


def finalize_account_error(
    c: sqlite3.Connection,
    *,
    error_class: str,
    last_error: str,
    jobs: Sequence[ClaimedJob],
    attempt_ids: Sequence[int],
    retry_at: int,
    now_ms: int,
    schedule_source: str = "consumer",
    uncalled_siblings: Sequence[ClaimedJob] = (),
    connectivity_proved: bool | None = None,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> int:
    """Atomically roll back unconsumed fenced jobs + siblings, apply state once, and consume attempts."""
    if error_class not in ACCOUNT_RECOVERY_OUTCOMES:
        raise ValueError(f"Unsupported account outcome {error_class!r}")
    streak_op = _default_streak_op(error_class, connectivity_proved=connectivity_proved)
    att_id_list = [int(a) for a in attempt_ids]

    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_cap_ms):
        if att_id_list:
            att_ph = ",".join("?" for _ in att_id_list)
            unconsumed_rows = c.execute(
                f"""SELECT attempt_id, batch_id, job_id
                    FROM llm_attempts
                    WHERE attempt_id IN ({att_ph})
                      AND consumed_at IS NULL""",
                tuple(att_id_list),
            ).fetchall()
            if not unconsumed_rows:
                st = c.execute(
                    "SELECT next_run_at FROM consumer_state WHERE id = 1"
                ).fetchone()
                return int(st["next_run_at"]) if st is not None and st["next_run_at"] is not None else int(retry_at)
            unconsumed_job_ids = {
                int(r["job_id"]) for r in unconsumed_rows if r["job_id"] is not None
            }
            root_batches = sorted(
                {_root_batch_id(str(r["batch_id"])) for r in unconsumed_rows if r["batch_id"]}
            )
            root_batch = root_batches[0] if root_batches else None
            target_jobs = [j for j in (*jobs, *uncalled_siblings) if j.job_id in unconsumed_job_ids]
        else:
            unconsumed_rows = []
            root_batch = None
            target_jobs = list((*jobs, *uncalled_siblings))

        eff_class = error_class
        eff_retry_at = int(retry_at)
        computed_next, applied, eff_class, eff_retry_at = _apply_batch_account_state_once_in_tx(
            c,
            root_batch=root_batch,
            outcome=eff_class,
            retry_at=eff_retry_at,
            outcome_at=now_ms,
            now_ms=now_ms,
            schedule_source=schedule_source,
            streak_op=streak_op,
        )
        for j in target_jobs:
            _rollback_fenced_job_in_tx(
                c,
                job_id=j.job_id,
                worker_id=j.worker_id,
                lease_token=j.lease_token,
                outcome=eff_class,
                error_class=eff_class,
                last_error=last_error,
                retry_at=eff_retry_at,
            )
        if not applied:
            st = c.execute(
                "SELECT next_run_at FROM consumer_state WHERE id = 1"
            ).fetchone()
            computed_next = (
                int(st["next_run_at"])
                if st is not None and st["next_run_at"] is not None
                else int(eff_retry_at)
            )

        for r in unconsumed_rows:
            if eff_class != error_class:
                c.execute(
                    """UPDATE llm_attempts
                       SET outcome = ?,
                           error_class = ?,
                           retry_at = ?,
                           consumed_at = ?
                       WHERE attempt_id = ? AND consumed_at IS NULL""",
                    (eff_class, eff_class, int(eff_retry_at), int(now_ms), int(r["attempt_id"])),
                )
            else:
                c.execute(
                    "UPDATE llm_attempts SET consumed_at = ? WHERE attempt_id = ? AND consumed_at IS NULL",
                    (int(now_ms), int(r["attempt_id"])),
                )
        if root_batch:
            _cleanup_pending_batch_meta_if_fully_consumed_in_tx(c, root_batch=root_batch)
    assert computed_next is not None
    return computed_next


def _fsync_dir_best_effort(dir_path: Path) -> None:
    try:
        fd = os.open(dir_path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _resolve_store_dir_for_conn(
    c: sqlite3.Connection, store_dir: str | os.PathLike[str] | None = None
) -> Path | None:
    if store_dir is not None:
        return Path(store_dir)
    try:
        for row in c.execute("PRAGMA database_list").fetchall():
            name = row["name"] if isinstance(row, sqlite3.Row) else row[1]
            db_file = row["file"] if isinstance(row, sqlite3.Row) else row[2]
            if name == "main" and db_file:
                return Path(str(db_file)).parent
    except sqlite3.Error:
        pass
    env_dir = os.environ.get("ARXIV_STORE_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    try:
        return get_store_dir(None)
    except Exception:
        return None


def _resolve_abort_proof_stores(
    c: sqlite3.Connection, *, store_dir: str | os.PathLike[str] | None = None
) -> list[Path]:
    candidates: list[Path] = []
    if store_dir is not None:
        candidates.append(Path(store_dir))
    else:
        try:
            for row in c.execute("PRAGMA database_list").fetchall():
                name = row["name"] if isinstance(row, sqlite3.Row) else row[1]
                db_file = row["file"] if isinstance(row, sqlite3.Row) else row[2]
                if name == "main" and db_file:
                    candidates.append(Path(str(db_file)).parent)
        except sqlite3.Error:
            pass
        env_dir = os.environ.get("ARXIV_STORE_DIR", "").strip()
        if env_dir:
            candidates.append(Path(env_dir))

    seen: set[Path] = set()
    stores: list[Path] = []
    for base in candidates:
        resolved_base = base.resolve()
        if resolved_base in seen or not resolved_base.is_dir():
            continue
        seen.add(resolved_base)
        stores.append(resolved_base)
    return stores


def record_pre_launch_abort_proof(
    store_dir: str | os.PathLike[str] | None,
    *,
    batch_id: str | None,
    attempt_ids: Sequence[int] = (),
    jobs: Sequence[ClaimedJob] = (),
    attempt_map: dict[int, int] | None = None,
    error_class: str = "heartbeat_lost",
    reason: str = "Lease lost before Codex launch",
    now_ms: int | None = None,
) -> Path | None:
    """Persist positive no-launch proof atomically in confined ARXIV_STORE_DIR/pre_launch_aborts."""
    if store_dir is None or (not attempt_ids and not jobs and not attempt_map):
        return None
    eff_now_ms = int(now_ms) if now_ms is not None else _default_now_ms()
    eff_batch = (batch_id or f"preabort-{eff_now_ms}-{uuid.uuid4().hex[:8]}").strip()
    safe_stem = _SAFE_PROOF_NAME_RE.sub("_", eff_batch).strip("._") or f"abort-{eff_now_ms}"

    jobs_by_id = {int(j.job_id): j for j in jobs}
    attempt_entries: list[dict[str, Any]] = []
    seen_att: set[int] = set()
    if attempt_map:
        for jid, att_id in attempt_map.items():
            jb = jobs_by_id.get(int(jid))
            seen_att.add(int(att_id))
            attempt_entries.append(
                {
                    "attempt_id": int(att_id),
                    "batch_id": eff_batch if batch_id else None,
                    "job_id": int(jid),
                    "worker_id": jb.worker_id if jb is not None else None,
                    "lease_token": int(jb.lease_token) if jb is not None else None,
                }
            )
    for idx, att_id in enumerate(attempt_ids):
        aid = int(att_id)
        if aid in seen_att:
            continue
        jb = jobs[idx] if idx < len(jobs) else None
        attempt_entries.append(
            {
                "attempt_id": aid,
                "batch_id": eff_batch if batch_id else None,
                "job_id": int(jb.job_id) if jb is not None else None,
                "worker_id": jb.worker_id if jb is not None else None,
                "lease_token": int(jb.lease_token) if jb is not None else None,
            }
        )

    payload = {
        "batch_id": eff_batch,
        "exact_batch_id": batch_id,
        "error_class": str(error_class or "heartbeat_lost"),
        "reason": str(reason or "Lease lost before Codex launch")[:500],
        "recorded_at": eff_now_ms,
        "attempts": attempt_entries,
        "jobs": [
            {
                "job_id": int(j.job_id),
                "worker_id": j.worker_id,
                "lease_token": int(j.lease_token),
            }
            for j in jobs
        ],
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return write_confined_file(
        store_dir,
        _PRE_LAUNCH_ABORTS_DIR,
        f"{safe_stem}.json",
        raw,
        dir_mode=0o700,
        file_mode=0o600,
    )


def _unlink_confined_proof_entries(entries: Sequence[tuple[Path, str]]) -> None:
    for base_dir, rel_name in entries:
        try:
            unlink_confined_file(base_dir, _PRE_LAUNCH_ABORTS_DIR, rel_name)
        except OSError:
            pass


def _replay_pre_launch_aborts_in_tx(
    c: sqlite3.Connection,
    *,
    now_ms: int,
    store_dir: str | os.PathLike[str] | None = None,
    current_profile: str | None = None,
) -> tuple[int, list[tuple[Path, str]]]:
    """Replay verified pre-launch abort proofs inside an active write_tx before ordinary lease expiry."""
    proof_stores = _resolve_abort_proof_stores(c, store_dir=store_dir)
    if not proof_stores:
        return 0, []

    released_total = 0
    to_unlink: list[tuple[Path, str]] = []
    st_row = c.execute(
        "SELECT quota_resume_at, rate_limit_until FROM consumer_state WHERE id = 1"
    ).fetchone()
    q_res = st_row["quota_resume_at"] if st_row is not None else None
    r_lim = st_row["rate_limit_until"] if st_row is not None else None

    for store_base in proof_stores:
        proof_names = list_confined_files(store_base, _PRE_LAUNCH_ABORTS_DIR, suffix=".json")
        for rel_name in proof_names:
            try:
                raw_bytes = read_confined_file_bytes(
                    store_base, _PRE_LAUNCH_ABORTS_DIR, rel_name
                )
                data = json.loads(raw_bytes.decode("utf-8"))
            except ValueError:
                raise
            except Exception as exc:
                logger.warning(
                    "Skipping unreadable pre-launch abort proof %s/%s/%s: %s",
                    store_base,
                    _PRE_LAUNCH_ABORTS_DIR,
                    rel_name,
                    exc,
                )
                continue
            if not isinstance(data, dict):
                continue

            att_entries = list(data.get("attempts") or [])
            job_entries = list(data.get("jobs") or [])
            if not att_entries and not job_entries:
                to_unlink.append((store_base, rel_name))
                continue

            if att_entries:
                matched_any_attempt = False
                mismatch = False
                for entry in att_entries:
                    aid = int(entry["attempt_id"])
                    row = c.execute(
                        "SELECT batch_id, job_id, worker_id, lease_token, outcome FROM llm_attempts WHERE attempt_id = ?",
                        (aid,),
                    ).fetchone()
                    if row is None:
                        continue
                    exp_batch = entry.get("batch_id") or data.get("exact_batch_id")
                    if exp_batch is not None and str(row["batch_id"]) != str(exp_batch):
                        mismatch = True
                        break
                    if entry.get("job_id") is not None and row["job_id"] != int(entry["job_id"]):
                        mismatch = True
                        break
                    if entry.get("worker_id") is not None and row["worker_id"] != entry["worker_id"]:
                        mismatch = True
                        break
                    if entry.get("lease_token") is not None and row["lease_token"] != int(entry["lease_token"]):
                        mismatch = True
                        break
                    matched_any_attempt = True
                if mismatch or not matched_any_attempt:
                    continue

            err_cls = str(data.get("error_class") or "heartbeat_lost")
            reason = str(data.get("reason") or "Lease lost before Codex launch")[:500]
            if q_res is not None and int(q_res) > int(now_ms):
                rel_status, rel_retry, rel_err = "DEFERRED_QUOTA", int(q_res), "quota_exhausted"
            elif r_lim is not None and int(r_lim) > int(now_ms):
                rel_status, rel_retry, rel_err = "RETRY_WAIT", int(r_lim), "rate_limited"
            else:
                rel_status, rel_retry, rel_err = "PENDING", None, err_cls

            for entry in att_entries:
                aid = int(entry["attempt_id"])
                exp_batch = entry.get("batch_id") or data.get("exact_batch_id")
                if exp_batch is not None:
                    c.execute(
                        """UPDATE llm_attempts
                           SET outcome = 'aborted_before_launch',
                               error_class = ?,
                               finished_at = ?,
                               outcome_at = ?,
                               consumed_at = ?
                           WHERE attempt_id = ?
                             AND batch_id = ?
                             AND outcome IS NULL
                             AND consumed_at IS NULL""",
                        (err_cls, int(now_ms), int(now_ms), int(now_ms), aid, str(exp_batch)),
                    )
                else:
                    c.execute(
                        """UPDATE llm_attempts
                           SET outcome = 'aborted_before_launch',
                               error_class = ?,
                               finished_at = ?,
                               outcome_at = ?,
                               consumed_at = ?
                           WHERE attempt_id = ?
                             AND outcome IS NULL
                             AND consumed_at IS NULL""",
                        (err_cls, int(now_ms), int(now_ms), int(now_ms), aid),
                    )
                if data.get("exact_batch_id"):
                    _cleanup_batch_call_seq_in_tx(c, root_batch=_root_batch_id(str(data["exact_batch_id"])))

            for j_entry in job_entries:
                jid = int(j_entry["job_id"])
                wid = j_entry["worker_id"]
                ltok = int(j_entry["lease_token"])
                j_row = c.execute(
                    """SELECT aj.analysis_profile, aj.version, p.latest_version
                       FROM analysis_jobs aj
                       JOIN papers p ON p.arxiv_id = aj.arxiv_id
                       WHERE aj.job_id = ?
                         AND aj.status = 'PROCESSING'
                         AND aj.worker_id IS ?
                         AND aj.lease_token IS ?""",
                    (jid, wid, ltok),
                ).fetchone()
                if j_row is None:
                    continue
                if int(j_row["version"]) < int(j_row["latest_version"]):
                    eff_st, eff_retry, eff_err = "SUPERSEDED", None, "version_superseded"
                elif current_profile is not None and str(j_row["analysis_profile"]) != current_profile:
                    eff_st, eff_retry, eff_err = "SUPERSEDED", None, "profile_superseded"
                else:
                    eff_st, eff_retry, eff_err = rel_status, rel_retry, rel_err
                cur_j = c.execute(
                    """UPDATE analysis_jobs
                       SET status = ?,
                           attempt_count = MAX(attempt_count - 1, 0),
                           last_error = ?,
                           error_class = ?,
                           lease_until = NULL,
                           lease_token = lease_token + 1,
                           worker_id = NULL,
                           next_retry_at = ?
                       WHERE job_id = ?
                         AND status = 'PROCESSING'
                         AND worker_id IS ?
                         AND lease_token IS ?""",
                    (eff_st, reason, eff_err, eff_retry, jid, wid, ltok),
                )
                released_total += int(cur_j.rowcount or 0)
            to_unlink.append((store_base, rel_name))
    return released_total, to_unlink


def replay_pre_launch_aborts(
    c: sqlite3.Connection,
    *,
    now_ms: int,
    store_dir: str | os.PathLike[str] | None = None,
    current_profile: str | None = None,
) -> int:
    """Atomically replay durable pre-launch abort proofs and remove proofs only after COMMIT."""
    to_unlink: list[tuple[Path, str]] = []
    with write_tx(c):
        released, to_unlink = _replay_pre_launch_aborts_in_tx(
            c,
            now_ms=now_ms,
            store_dir=store_dir,
            current_profile=current_profile,
        )
    _unlink_confined_proof_entries(to_unlink)
    return released


def abort_unlaunched_attempts_and_release_jobs(
    c: sqlite3.Connection,
    *,
    attempt_ids: Sequence[int],
    jobs: Sequence[ClaimedJob],
    error_class: str = "heartbeat_lost",
    reason: str = "Lease lost before Codex launch",
    now_ms: int,
    max_wait_seconds: float = _ABORT_RETRY_WAIT_SECONDS,
    store_dir: str | os.PathLike[str] | None = None,
    batch_id: str | None = None,
    attempt_map: dict[int, int] | None = None,
) -> int:
    """Persist no-launch proof, retry contended SQLite writes, close open rows, and clear proof after COMMIT."""
    resolved_store_dir = _resolve_store_dir_for_conn(c, store_dir)
    proof_path = record_pre_launch_abort_proof(
        resolved_store_dir,
        batch_id=batch_id,
        attempt_ids=attempt_ids,
        jobs=jobs,
        attempt_map=attempt_map,
        error_class=error_class,
        reason=reason,
        now_ms=now_ms,
    )

    deadline = time.monotonic() + max(0.5, float(max_wait_seconds))
    prev_busy = int(c.execute("PRAGMA busy_timeout").fetchone()[0])
    committed_ok = False
    released = 0
    try:
        c.execute("PRAGMA busy_timeout=1000")
        while True:
            try:
                with write_tx(c):
                    released = 0
                    for att_id in attempt_ids:
                        c.execute(
                            """UPDATE llm_attempts
                               SET outcome = 'aborted_before_launch',
                                   error_class = ?,
                                   finished_at = ?,
                                   outcome_at = ?,
                                   consumed_at = ?
                               WHERE attempt_id = ?
                                 AND outcome IS NULL
                                 AND consumed_at IS NULL""",
                            (error_class, int(now_ms), int(now_ms), int(now_ms), int(att_id)),
                        )
                    if batch_id:
                        _cleanup_batch_call_seq_in_tx(c, root_batch=_root_batch_id(batch_id))
                    if jobs:
                        st_row = c.execute(
                            "SELECT quota_resume_at, rate_limit_until FROM consumer_state WHERE id = 1"
                        ).fetchone()
                        q_res = st_row["quota_resume_at"] if st_row is not None else None
                        r_lim = st_row["rate_limit_until"] if st_row is not None else None
                        if q_res is not None and int(q_res) > int(now_ms):
                            rel_status, rel_retry, rel_err = "DEFERRED_QUOTA", int(q_res), "quota_exhausted"
                        elif r_lim is not None and int(r_lim) > int(now_ms):
                            rel_status, rel_retry, rel_err = "RETRY_WAIT", int(r_lim), "rate_limited"
                        else:
                            rel_status, rel_retry, rel_err = "PENDING", None, error_class
                        for j in jobs:
                            cur = c.execute(
                                """UPDATE analysis_jobs
                                   SET status = ?,
                                       attempt_count = MAX(attempt_count - 1, 0),
                                       last_error = ?,
                                       error_class = ?,
                                       lease_until = NULL,
                                       lease_token = lease_token + 1,
                                       worker_id = NULL,
                                       next_retry_at = ?
                                   WHERE job_id = ?
                                     AND status = 'PROCESSING'
                                     AND worker_id = ?
                                     AND lease_token = ?""",
                                (
                                    rel_status,
                                    reason[:500],
                                    rel_err,
                                    rel_retry,
                                    j.job_id,
                                    j.worker_id,
                                    j.lease_token,
                                ),
                            )
                            released += int(cur.rowcount or 0)
                committed_ok = True
                return released
            except sqlite3.Error as exc:
                if _is_sqlite_busy_or_locked(exc) and time.monotonic() < deadline:
                    time.sleep(_ABORT_RETRY_STEP_SECONDS)
                    continue
                raise
    finally:
        if committed_ok and proof_path is not None and resolved_store_dir is not None:
            _unlink_confined_proof_entries(((resolved_store_dir.resolve(), proof_path.name),))
        try:
            c.execute(f"PRAGMA busy_timeout={prev_busy}")
        except sqlite3.Error:
            pass


def read_batch_call_seq_readonly(
    c: sqlite3.Connection, *, batch_id: str | None
) -> int | None:
    """Read persisted call_seq for a batch without mutating schema_meta."""
    root_batch = _root_batch_id(batch_id) if batch_id else ""
    if not root_batch:
        return None
    seq = _read_int_meta(c, f"{_BATCH_CALL_SEQ_META_PREFIX}{root_batch}", 0)
    return seq if seq > 0 else None


def _serialize_job_ref(job: Any) -> dict[str, Any]:
    if isinstance(job, dict):
        return {
            "job_id": int(job["job_id"]),
            "arxiv_id": str(job.get("arxiv_id") or ""),
            "version": int(job.get("version") or 0),
            "analysis_profile": str(job.get("analysis_profile") or ""),
            "worker_id": str(job.get("worker_id") or ""),
            "lease_token": int(job.get("lease_token") or 0),
            "run_id": str(job.get("run_id") or ""),
        }
    return {
        "job_id": int(job.job_id),
        "arxiv_id": str(getattr(job, "arxiv_id", "") or ""),
        "version": int(getattr(job, "version", 0) or 0),
        "analysis_profile": str(getattr(job, "analysis_profile", "") or ""),
        "worker_id": str(getattr(job, "worker_id", "") or ""),
        "lease_token": int(getattr(job, "lease_token", 0) or 0),
        "run_id": str(getattr(job, "run_id", "") or ""),
    }


def _is_valid_intake_text(val: Any, *, require_nonempty: bool = False) -> bool:
    if not isinstance(val, str) or "\x00" in val:
        return False
    if require_nonempty and not val.strip():
        return False
    try:
        val.encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        return False
    return True


def _validate_job_ref(obj: Any, *, require_full_sibling: bool = False) -> dict[str, Any] | None:
    if not isinstance(obj, dict):
        return None
    jid = obj.get("job_id")
    wid = obj.get("worker_id")
    ltok = obj.get("lease_token")
    if isinstance(jid, bool) or not isinstance(jid, int) or jid <= 0 or jid > 2**63 - 1:
        return None
    if not _is_valid_intake_text(wid, require_nonempty=True):
        return None
    if isinstance(ltok, bool) or not isinstance(ltok, int) or ltok < 0 or ltok > 2**63 - 1:
        return None
    aid = obj.get("arxiv_id")
    ver = obj.get("version")
    prof = obj.get("analysis_profile")
    rid = obj.get("run_id")
    if aid is not None and not _is_valid_intake_text(aid):
        return None
    if ver is not None and (isinstance(ver, bool) or not isinstance(ver, int) or ver < 0 or ver > 2**63 - 1):
        return None
    if prof is not None and not _is_valid_intake_text(prof):
        return None
    if rid is not None and not _is_valid_intake_text(rid):
        return None
    if require_full_sibling and (
        not _is_valid_intake_text(aid, require_nonempty=True)
        or ver is None
        or not _is_valid_intake_text(prof, require_nonempty=True)
    ):
        return None
    return {
        "job_id": int(jid),
        "arxiv_id": str(aid or ""),
        "version": int(ver) if ver is not None else 0,
        "analysis_profile": str(prof or ""),
        "worker_id": wid,
        "lease_token": int(ltok),
        "run_id": rid,
    }


def _consume_open_consumer_attempts_and_rollback_jobs_in_tx(
    c: sqlite3.Connection,
    *,
    att_ids: Sequence[int],
    root_batch: str,
    jobs_spec: Sequence[dict[str, Any]],
    sibs_spec: Sequence[dict[str, Any]],
    eff_outcome: str,
    err_cls: str,
    last_error: str | None,
    eff_retry_at: int,
    outcome_at: int,
    now_ms: int,
) -> int:
    consumed = 0
    job_rollback_targets: dict[tuple[int, str, int], None] = {}
    for js in jobs_spec:
        job_rollback_targets[(int(js["job_id"]), str(js["worker_id"]), int(js["lease_token"]))] = None

    for aid in att_ids:
        att_row = c.execute(
            """SELECT attempt_id, job_id, worker_id, lease_token, outcome, consumed_at
               FROM llm_attempts
               WHERE attempt_id = ? AND source = 'consumer' AND batch_id = ?""",
            (int(aid), root_batch),
        ).fetchone()
        if att_row is None:
            continue
        if (
            att_row["job_id"] is not None
            and att_row["worker_id"] is not None
            and att_row["lease_token"] is not None
        ):
            job_rollback_targets[
                (int(att_row["job_id"]), str(att_row["worker_id"]), int(att_row["lease_token"]))
            ] = None
        if att_row["outcome"] is None and att_row["consumed_at"] is None:
            cur = c.execute(
                """UPDATE llm_attempts
                   SET outcome = ?,
                       error_class = ?,
                       retry_at = ?,
                       finished_at = ?,
                       outcome_at = ?,
                       consumed_at = ?
                   WHERE attempt_id = ?
                     AND source = 'consumer'
                     AND batch_id = ?
                     AND outcome IS NULL
                     AND consumed_at IS NULL""",
                (
                    eff_outcome,
                    err_cls,
                    int(eff_retry_at),
                    int(outcome_at),
                    int(outcome_at),
                    int(now_ms),
                    int(aid),
                    root_batch,
                ),
            )
            consumed += int(cur.rowcount or 0)

    for jid, wid, ltok in job_rollback_targets:
        _rollback_fenced_job_in_tx(
            c,
            job_id=jid,
            worker_id=wid,
            lease_token=ltok,
            outcome=eff_outcome,
            error_class=err_cls,
            last_error=last_error,
            retry_at=int(eff_retry_at),
        )

    sib_batch_id = f"{root_batch}:sibling_release"
    for sib in sibs_spec:
        rb_cnt = _rollback_fenced_job_in_tx(
            c,
            job_id=int(sib["job_id"]),
            worker_id=str(sib["worker_id"]),
            lease_token=int(sib["lease_token"]),
            outcome=eff_outcome,
            error_class=err_cls,
            last_error=last_error,
            retry_at=int(eff_retry_at),
        )
        if rb_cnt > 0:
            aj_db = c.execute(
                """SELECT arxiv_id, version, analysis_profile, run_id
                   FROM analysis_jobs WHERE job_id = ?""",
                (int(sib["job_id"]),),
            ).fetchone()
            if aj_db is None:
                continue
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, finished_at,
                       outcome, error_class, retry_at, outcome_at, consumed_at
                   ) VALUES (?, 'consumer_sibling_release', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    sib_batch_id,
                    int(sib["job_id"]),
                    str(aj_db["arxiv_id"]),
                    int(aj_db["version"]),
                    str(aj_db["analysis_profile"]),
                    aj_db["run_id"],
                    str(sib["worker_id"]),
                    int(sib["lease_token"]),
                    int(outcome_at),
                    int(outcome_at),
                    eff_outcome,
                    err_cls,
                    int(eff_retry_at),
                    int(outcome_at),
                    int(now_ms),
                ),
            )
            consumed += 1
    return consumed


def persist_pending_account_intake(
    store_dir: str | os.PathLike[str],
    *,
    kind: str,
    batch_id: str | None,
    call_seq: int | None,
    outcome_at: int,
    source: str | None = None,
    attempt_ids: Sequence[int] = (),
    error_class: str | None = None,
    last_error: str | None = None,
    retry_at: int | None = None,
    connectivity_proved: bool | None = None,
    request_id: str | None = None,
    jobs: Sequence[Any] = (),
    uncalled_siblings: Sequence[Any] = (),
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
    register_inflight: bool = True,
) -> str:
    """Durably persist an ordered account outcome or connectivity proof under codex-account.lock when SQLite write fails."""
    if not is_lock_held("codex-account"):
        raise LockOrderError(
            "persist_pending_account_intake() requires holding codex-account.lock"
        )
    if kind not in ("account_error", "connectivity"):
        raise ValueError(f"Unsupported pending account intake kind {kind!r}")
    if kind == "account_error" and error_class not in ACCOUNT_RECOVERY_OUTCOMES:
        raise ValueError(f"Unsupported account outcome {error_class!r}")

    eff_seq = int(call_seq) if call_seq is not None and int(call_seq) > 0 else 0
    ts = int(outcome_at)
    safe_b = _SAFE_PROOF_NAME_RE.sub("_", str(batch_id or "acct"))[:24] or "acct"
    rel_name = f"{ts:016d}-{eff_seq:08d}-{safe_b}-{secrets.token_hex(4)}.json"
    eff_source = source if source in ("api_review", "consumer") else ("api_review" if request_id else "consumer")
    payload: dict[str, Any] = {
        "kind": kind,
        "batch_id": _root_batch_id(str(batch_id or "")) or None,
        "call_seq": eff_seq if eff_seq > 0 else None,
        "outcome_at": ts,
    }
    protected_jids: set[int] = set()
    if kind == "account_error":
        job_refs = [_serialize_job_ref(j) for j in jobs]
        sib_refs = [_serialize_job_ref(s) for s in uncalled_siblings]
        for jr in job_refs:
            protected_jids.add(int(jr["job_id"]))
        for sr in sib_refs:
            protected_jids.add(int(sr["job_id"]))
        payload.update(
            {
                "source": eff_source,
                "attempt_ids": [int(a) for a in attempt_ids],
                "error_class": error_class,
                "last_error": (last_error or "")[:500],
                "retry_at": int(retry_at if retry_at is not None else ts),
                "connectivity_proved": connectivity_proved,
                "request_id": request_id,
                "jobs": job_refs,
                "uncalled_siblings": sib_refs,
            }
        )
    else:
        payload["connectivity_proved"] = bool(connectivity_proved)

    raw_bytes = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")

    def _on_timeout(handle: BoundedIOHandle) -> None:
        if register_inflight:
            _register_inflight_account_handoff(store_dir, handle, frozenset(protected_jids))

    handoff_fd = acquire_handoff_lock_fd(
        "account-handoff",
        store_dir=store_dir,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
    )
    transferred = False
    try:
        transferred = True
        write_confined_file(
            store_dir,
            _ACCOUNT_INTAKE_DIR,
            rel_name,
            raw_bytes,
            dir_mode=0o700,
            file_mode=0o600,
            deadline_mono=deadline_mono,
            mono_fn=mono_fn,
            on_timeout=_on_timeout if register_inflight else None,
            handoff_lock_fd=handoff_fd,
        )
    except BaseException:
        if not transferred:
            release_handoff_lock_fd(handoff_fd)
        raise
    return rel_name


def _unlink_confined_account_intake_entries(
    store_dir: Path | None,
    filenames: Sequence[str],
    *,
    deadline_mono: float | None = None,
) -> None:
    if store_dir is None or not filenames:
        return
    for fname in filenames:
        try:
            unlink_confined_file(store_dir, _ACCOUNT_INTAKE_DIR, fname, deadline_mono=deadline_mono)
        except BoundedIOTimeoutError:
            raise
        except Exception as exc:
            logger.warning(
                "Deferred account intake cleanup failed for %s: %s (safe for idempotent retry)",
                fname,
                exc,
            )


def _is_intake_owner_expired_in_tx(
    c: sqlite3.Connection,
    *,
    eff_source: str,
    req_id: str | None,
    att_ids: Sequence[int],
    jobs_spec: Sequence[dict[str, Any]],
    sibs_spec: Sequence[dict[str, Any]],
    now_ms: int,
) -> tuple[bool, set[int]]:
    """Return (owner_expired, active_job_ids) for expired_only intake filtering."""
    if eff_source == "api_review":
        exp_req = str(req_id or "").strip()
        if not exp_req:
            return True, set()
        live = c.execute(
            "SELECT 1 FROM review_inflight WHERE request_id = ? AND expires_at >= ?",
            (exp_req, int(now_ms)),
        ).fetchone()
        return (live is None), set()

    live_jids: set[int] = set()
    checked_pairs: set[tuple[int, str, int]] = set()
    for ref in (*jobs_spec, *sibs_spec):
        checked_pairs.add((int(ref["job_id"]), str(ref["worker_id"]), int(ref["lease_token"])))
    for aid in att_ids:
        arow = c.execute(
            "SELECT job_id, worker_id, lease_token FROM llm_attempts WHERE attempt_id = ? AND source = 'consumer'",
            (int(aid),),
        ).fetchone()
        if arow is not None and arow["job_id"] is not None:
            checked_pairs.add(
                (int(arow["job_id"]), str(arow["worker_id"] or ""), int(arow["lease_token"] or 0))
            )

    for jid, wid, ltok in checked_pairs:
        jrow = c.execute(
            """SELECT status, worker_id, lease_token, lease_until
               FROM analysis_jobs WHERE job_id = ?""",
            (jid,),
        ).fetchone()
        if (
            jrow is not None
            and jrow["status"] == "PROCESSING"
            and jrow["worker_id"] == wid
            and jrow["lease_token"] == ltok
            and jrow["lease_until"] is not None
            and int(jrow["lease_until"]) >= int(now_ms)
        ):
            live_jids.add(jid)
    return (not live_jids), live_jids


def _validate_and_parse_account_intake_record(
    c: sqlite3.Connection,
    *,
    fname: str,
    rec: dict[str, Any],
) -> tuple[str, dict[str, Any]] | None:
    """Validate an account intake JSON record strictly against schema, roster, and attempt ownership."""
    kind = rec.get("kind")
    if kind == "connectivity":
        batch_id = rec.get("batch_id")
        if batch_id is not None and not _is_valid_intake_text(batch_id):
            return None
        call_seq = rec.get("call_seq")
        if call_seq is not None and (
            isinstance(call_seq, bool) or not isinstance(call_seq, int) or call_seq <= 0 or call_seq > 2**63 - 1
        ):
            return None
        outcome_at = rec.get("outcome_at")
        if isinstance(outcome_at, bool) or not isinstance(outcome_at, int) or outcome_at < 0 or outcome_at > 2**63 - 1:
            return None
        conn_proved = rec.get("connectivity_proved")
        if not isinstance(conn_proved, bool):
            return None
        return (
            "connectivity",
            {
                "batch_id": _root_batch_id(batch_id) if batch_id else None,
                "call_seq": call_seq,
                "outcome_at": int(outcome_at),
                "connectivity_proved": conn_proved,
            },
        )
    if kind != "account_error":
        return None

    eff_source = rec.get("source")
    err_cls = rec.get("error_class")
    att_ids = rec.get("attempt_ids")
    retry_at = rec.get("retry_at")
    outcome_at = rec.get("outcome_at")
    call_seq = rec.get("call_seq")
    batch_id = rec.get("batch_id")
    req_id = rec.get("request_id")
    conn_proved = rec.get("connectivity_proved")
    last_err_raw = rec.get("last_error")
    raw_jobs = rec.get("jobs") if rec.get("jobs") is not None else []
    raw_sibs = rec.get("uncalled_siblings") if rec.get("uncalled_siblings") is not None else []
    if (
        eff_source not in ("api_review", "consumer")
        or not _is_valid_intake_text(batch_id, require_nonempty=True)
        or not _root_batch_id(batch_id.strip())
        or err_cls not in ACCOUNT_RECOVERY_OUTCOMES
        or not isinstance(att_ids, list)
        or not all(isinstance(a, int) and not isinstance(a, bool) and 1 <= a <= 2**63 - 1 for a in att_ids)
        or len(att_ids) != len(set(att_ids))
        or isinstance(retry_at, bool)
        or not isinstance(retry_at, int)
        or retry_at < -(2**63)
        or retry_at > 2**63 - 1
        or isinstance(outcome_at, bool)
        or not isinstance(outcome_at, int)
        or outcome_at < 0
        or outcome_at > 2**63 - 1
        or (call_seq is not None and (isinstance(call_seq, bool) or not isinstance(call_seq, int) or call_seq <= 0 or call_seq > 2**63 - 1))
        or (conn_proved is not None and not isinstance(conn_proved, bool))
        or (last_err_raw is not None and not _is_valid_intake_text(last_err_raw))
        or (req_id is not None and not _is_valid_intake_text(req_id))
        or not isinstance(raw_jobs, list)
        or not isinstance(raw_sibs, list)
    ):
        return None

    root_batch = _root_batch_id(batch_id.strip())
    jobs_spec: list[dict[str, Any]] = []
    sibs_spec: list[dict[str, Any]] = []
    if eff_source == "api_review":
        if not _is_valid_intake_text(req_id, require_nonempty=True) or not att_ids or raw_jobs or raw_sibs:
            return None
        req_id = req_id.strip()
    else:
        bad_job_ref = False
        for jr in raw_jobs:
            vj = _validate_job_ref(jr, require_full_sibling=False)
            if vj is None:
                bad_job_ref = True
                break
            jobs_spec.append(vj)
        if not bad_job_ref:
            for sr in raw_sibs:
                vs = _validate_job_ref(sr, require_full_sibling=True)
                if vs is None:
                    bad_job_ref = True
                    break
                sibs_spec.append(vs)
        if bad_job_ref or (not att_ids and not sibs_spec):
            return None
        req_id = None

    # Validate against persisted batch_roster:{root_batch} OR already-applied digest (fallback to exact attempts only without siblings).
    roster = _read_batch_roster(c, root_batch=root_batch)
    intake_digest = _intake_event_digest(
        source=eff_source,
        root_batch=root_batch,
        call_seq=int(call_seq) if call_seq is not None else None,
        request_id=req_id,
        attempt_ids=[int(a) for a in att_ids],
        jobs_spec=jobs_spec,
        sibs_spec=sibs_spec,
        err_cls=str(err_cls),
        retry_at=int(retry_at),
        outcome_at=int(outcome_at),
    )
    already_applied = False
    if roster is not None:
        if str(roster.get("source") or "") != eff_source:
            logger.warning("Refusing intake %r: source mismatch against batch roster", fname)
            return None
        r_seq = roster.get("call_seq")
        if call_seq is not None and r_seq is not None and int(r_seq) != int(call_seq):
            logger.warning("Refusing intake %r: call_seq mismatch against batch roster", fname)
            return None
        if call_seq is None and r_seq is not None:
            call_seq = int(r_seq)
        r_atts = [int(a) for a in roster.get("attempt_ids", [])]
        if sorted(int(a) for a in att_ids) != sorted(r_atts):
            logger.warning("Refusing intake %r: attempt_ids mismatch against batch roster", fname)
            return None
        if eff_source == "api_review":
            if str(roster.get("request_id") or "") != req_id:
                logger.warning("Refusing intake %r: request_id mismatch against batch roster", fname)
                return None
        else:
            def _roster_meta(entry: Any) -> tuple[str, str, int | None, str]:
                r_run = str(entry[3] or "") if len(entry) > 3 else ""
                r_aid = str(entry[4] or "") if len(entry) > 4 else ""
                r_ver = (
                    int(entry[5])
                    if len(entry) > 5 and entry[5] is not None
                    else None
                )
                r_prof = str(entry[6] or "") if len(entry) > 6 else ""
                return (r_run, r_aid, r_ver, r_prof)

            r_job_map = {
                (int(k[0]), str(k[1]), int(k[2])): _roster_meta(k)
                for k in roster.get("job_keys", [])
            }
            r_sib_map = {
                (int(k[0]), str(k[1]), int(k[2])): _roster_meta(k)
                for k in roster.get("sibling_keys", [])
            }
            got_j_keys = [(int(j["job_id"]), str(j["worker_id"]), int(j["lease_token"])) for j in jobs_spec]
            got_s_keys = [(int(s["job_id"]), str(s["worker_id"]), int(s["lease_token"])) for s in sibs_spec]
            if len(got_j_keys) != len(set(got_j_keys)) or set(got_j_keys) != set(r_job_map.keys()):
                logger.warning("Refusing intake %r: extra or mismatched jobs against batch roster", fname)
                return None
            for j in jobs_spec:
                exp_run, exp_aid, exp_ver, exp_prof = r_job_map[(int(j["job_id"]), str(j["worker_id"]), int(j["lease_token"]))]
                if j.get("run_id") is not None and str(j["run_id"] or "") != exp_run:
                    logger.warning("Refusing intake %r: job run_id mismatch against batch roster", fname)
                    return None
                if (
                    (exp_aid and j["arxiv_id"] and str(j["arxiv_id"]) != exp_aid)
                    or (exp_ver is not None and int(j["version"] or 0) != exp_ver)
                    or (exp_prof and j["analysis_profile"] and str(j["analysis_profile"]) != exp_prof)
                ):
                    logger.warning("Refusing intake %r: job identity mismatch against batch roster", fname)
                    return None
            if len(got_s_keys) != len(set(got_s_keys)) or not (set(got_s_keys) <= set(r_sib_map.keys())):
                logger.warning("Refusing intake %r: extra or mismatched uncalled_siblings against batch roster", fname)
                return None
            for s in sibs_spec:
                exp_run, exp_aid, exp_ver, exp_prof = r_sib_map[(int(s["job_id"]), str(s["worker_id"]), int(s["lease_token"]))]
                if s.get("run_id") is not None and str(s["run_id"] or "") != exp_run:
                    logger.warning("Refusing intake %r: sibling run_id mismatch against batch roster", fname)
                    return None
                if (
                    (exp_aid and str(s["arxiv_id"]) != exp_aid)
                    or (exp_ver is not None and int(s["version"]) != exp_ver)
                    or (exp_prof and str(s["analysis_profile"]) != exp_prof)
                ):
                    logger.warning("Refusing intake %r: sibling identity mismatch against batch roster", fname)
                    return None
    else:
        wm = _read_account_watermarks(c)
        applied_entry = (wm.get("applied_batches") or {}).get(root_batch)
        if isinstance(applied_entry, dict) and str(applied_entry.get("digest") or "") == intake_digest:
            already_applied = True
        else:
            if not att_ids or sibs_spec:
                logger.warning("Refusing intake %r without durable batch roster", fname)
                return None
            found_job_keys: set[tuple[int, str, int]] = set()
            for aid in att_ids:
                arow = c.execute(
                    """SELECT source, batch_id, job_id, worker_id, lease_token, run_id
                       FROM llm_attempts WHERE attempt_id = ?""",
                    (int(aid),),
                ).fetchone()
                if arow is None or str(arow["source"] or "") != eff_source or _root_batch_id(str(arow["batch_id"] or "")) != root_batch:
                    return None
                if eff_source == "api_review":
                    if str(arow["run_id"] or "") != req_id or str(arow["worker_id"] or "") != req_id:
                        return None
                elif arow["job_id"] is not None:
                    found_job_keys.add(
                        (int(arow["job_id"]), str(arow["worker_id"] or ""), int(arow["lease_token"] or 0))
                    )
            if eff_source == "consumer":
                got_j_keys = {(int(j["job_id"]), str(j["worker_id"]), int(j["lease_token"])) for j in jobs_spec}
                if len(jobs_spec) != len(got_j_keys) or got_j_keys != found_job_keys:
                    return None

    # Validate consumer sibling and job metadata against committed analysis_jobs state.
    if eff_source == "consumer" and not already_applied:
        for s in sibs_spec:
            aj_row = c.execute(
                """SELECT arxiv_id, version, analysis_profile, status, worker_id, lease_token, run_id
                   FROM analysis_jobs WHERE job_id = ?""",
                (int(s["job_id"]),),
            ).fetchone()
            if aj_row is not None:
                if (
                    str(aj_row["arxiv_id"] or "") != str(s["arxiv_id"])
                    or int(aj_row["version"]) != int(s["version"])
                    or str(aj_row["analysis_profile"] or "") != str(s["analysis_profile"])
                ):
                    logger.warning("Refusing intake %r: sibling metadata mismatch against analysis_jobs", fname)
                    return None
                if (
                    aj_row["status"] == "PROCESSING"
                    and aj_row["worker_id"] == s["worker_id"]
                    and int(aj_row["lease_token"] or 0) == int(s["lease_token"])
                    and s.get("run_id") is not None
                    and str(aj_row["run_id"] or "") != str(s["run_id"] or "")
                ):
                    logger.warning("Refusing intake %r: sibling run_id mismatch against live analysis_jobs", fname)
                    return None
        for j in jobs_spec:
            if j["arxiv_id"] or int(j["version"] or 0) > 0 or j["analysis_profile"]:
                aj_row = c.execute(
                    """SELECT arxiv_id, version, analysis_profile
                       FROM analysis_jobs WHERE job_id = ?""",
                    (int(j["job_id"]),),
                ).fetchone()
                if aj_row is not None and (
                    (j["arxiv_id"] and str(aj_row["arxiv_id"] or "") != str(j["arxiv_id"]))
                    or (int(j["version"] or 0) > 0 and int(aj_row["version"]) != int(j["version"]))
                    or (j["analysis_profile"] and str(aj_row["analysis_profile"] or "") != str(j["analysis_profile"]))
                ):
                    logger.warning("Refusing intake %r: job metadata mismatch against analysis_jobs", fname)
                    return None

    # Ownership fence against any still-present llm_attempts rows before applying or mutating anything.
    expected_job_keys = {(j["job_id"], j["worker_id"], j["lease_token"]) for j in jobs_spec}
    for aid in att_ids:
        arow = c.execute(
            """SELECT source, batch_id, job_id, worker_id, lease_token, run_id
               FROM llm_attempts WHERE attempt_id = ?""",
            (int(aid),),
        ).fetchone()
        if arow is None:
            continue
        if (
            str(arow["source"] or "") != eff_source
            or _root_batch_id(str(arow["batch_id"] or "")) != root_batch
        ):
            return None
        if eff_source == "api_review":
            if str(arow["run_id"] or "") != req_id or str(arow["worker_id"] or "") != req_id:
                return None
        elif expected_job_keys:
            jkey = (
                int(arow["job_id"] if arow["job_id"] is not None else -1),
                str(arow["worker_id"] or ""),
                int(arow["lease_token"] if arow["lease_token"] is not None else -1),
            )
            if jkey not in expected_job_keys:
                return None

    return (
        "account_error",
        {
            "source": eff_source,
            "root_batch": root_batch,
            "call_seq": int(call_seq) if call_seq is not None else None,
            "att_ids": [int(a) for a in att_ids],
            "err_cls": str(err_cls),
            "retry_at": int(retry_at),
            "outcome_at": int(outcome_at),
            "connectivity_proved": conn_proved,
            "last_error": str(last_err_raw)[:500] if last_err_raw is not None else None,
            "request_id": req_id,
            "jobs": jobs_spec,
            "uncalled_siblings": sibs_spec,
            "intake_digest": intake_digest,
            "already_applied": already_applied,
        },
    )


def _replay_confined_account_intake_in_tx(
    c: sqlite3.Connection,
    *,
    now_ms: int,
    store_dir: Path | None,
    deadline_mono: float | None = None,
    expired_only: bool = False,
    unresolved_job_ids_out: set[int] | None = None,
) -> tuple[list[str], list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate and prepare confined durable account intake and connectivity events inside write_tx."""
    if store_dir is None:
        return [], [], []
    if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
        raise LockAcquisitionError("Stage budget exhausted before account intake replay")
    files = list_confined_files(
        store_dir, _ACCOUNT_INTAKE_DIR, suffix=".json", deadline_mono=deadline_mono
    )
    replayed_files: list[str] = []
    connectivity_events: list[dict[str, Any]] = []
    account_events: list[dict[str, Any]] = []
    for fname in files:
        if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
            raise LockAcquisitionError("Stage budget exhausted during account intake replay")
        try:
            raw = read_confined_file_bytes(
                store_dir, _ACCOUNT_INTAKE_DIR, fname, deadline_mono=deadline_mono
            )
        except BoundedIOTimeoutError:
            raise
        except FileNotFoundError:
            continue
        except Exception as exc:
            logger.warning("Skipping unreadable account intake record %r: %s", fname, exc)
            continue
        try:
            rec = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            logger.warning("Skipping unreadable account intake record %r: %s", fname, exc)
            continue
        if not isinstance(rec, dict):
            logger.warning("Skipping malformed non-dict account intake record %r", fname)
            continue

        try:
            validated = _validate_and_parse_account_intake_record(c, fname=fname, rec=rec)
        except (UnicodeError, ValueError, TypeError) as exc:
            logger.warning("Skipping invalid account intake record %r: %s", fname, exc)
            continue
        if validated is None:
            logger.warning("Skipping malformed or mismatched account intake record %r", fname)
            continue
        ev_kind, evt = validated
        if ev_kind == "connectivity":
            if expired_only:
                continue
            connectivity_events.append(evt)
            replayed_files.append(fname)
        else:
            if expired_only and not evt["already_applied"]:
                is_exp, live_jids = _is_intake_owner_expired_in_tx(
                    c,
                    eff_source=evt["source"],
                    req_id=evt["request_id"],
                    att_ids=evt["att_ids"],
                    jobs_spec=evt["jobs"],
                    sibs_spec=evt["uncalled_siblings"],
                    now_ms=now_ms,
                )
                if not is_exp:
                    if unresolved_job_ids_out is not None:
                        unresolved_job_ids_out.update(live_jids)
                    continue
            account_events.append(evt)
            replayed_files.append(fname)
    return replayed_files, connectivity_events, account_events


def _apply_connectivity_event_in_tx(
    c: sqlite3.Connection,
    *,
    root_batch: str | None,
    call_seq: int | None,
    connectivity_proved: bool,
    outcome_at: int,
) -> bool:
    eff_seq = call_seq if call_seq is not None else _get_or_alloc_batch_call_seq_in_tx(c, root_batch=root_batch)
    _cleanup_batch_call_seq_in_tx(c, root_batch=root_batch)
    if not connectivity_proved:
        return False
    is_current, wm = _get_or_update_watermark_seq_in_tx(
        c, call_seq=eff_seq, outcome_at=outcome_at, allow_out_of_band_check=False
    )
    if not is_current:
        return False
    _write_pre_send_streak_in_tx(c, 0)
    _clear_suspected_quota_probe_in_tx(c)
    _record_applied_watermark_in_tx(
        c, wm, call_seq=eff_seq, outcome_at=outcome_at
    )
    return True


def recover_pending_account_outcomes_in_tx(
    c: sqlite3.Connection,
    *,
    now_ms: int,
    expired_only: bool = False,
    store_dir: str | os.PathLike[str] | None = None,
    replayed_files_out: list[str] | None = None,
    deadline_mono: float | None = None,
) -> int:
    """Recover unconsumed account outcomes and confined fallback intakes inside an open write tx."""
    if not expired_only and not is_lock_held("codex-account"):
        raise LockOrderError(
            "Unrestricted recover_pending_account_outcomes(expired_only=False) requires holding codex-account.lock"
        )
    resolved_store = _resolve_store_dir_for_conn(c, store_dir)
    intake_files, connectivity_events, account_events = _replay_confined_account_intake_in_tx(
        c,
        now_ms=now_ms,
        store_dir=resolved_store,
        deadline_mono=deadline_mono,
        expired_only=expired_only,
    )
    if replayed_files_out is not None:
        replayed_files_out.extend(intake_files)

    placeholders = ",".join("?" for _ in ACCOUNT_RECOVERY_OUTCOMES)
    sql = (
        f"SELECT a.* FROM llm_attempts a "
        f"LEFT JOIN analysis_jobs j ON j.job_id = a.job_id "
        f"WHERE a.consumed_at IS NULL "
        f"  AND a.outcome IN ({placeholders}) "
    )
    params: list[object] = list(ACCOUNT_RECOVERY_OUTCOMES)
    if expired_only:
        sql += (
            "AND ( "
            "  (a.source IN ('consumer', 'consumer_sibling_release') AND (j.job_id IS NULL OR j.status <> 'PROCESSING' OR j.lease_until IS NULL OR j.lease_until < ?)) "
            "  OR (a.source = 'api_review' AND NOT EXISTS ( "
            "      SELECT 1 FROM review_inflight ri "
            "      WHERE ri.expires_at >= ? "
            "        AND ( "
            "          (a.run_id IS NOT NULL AND ri.request_id = a.run_id) "
            "          OR (a.worker_id IS NOT NULL AND ri.request_id = a.worker_id) "
            "          OR (a.run_id IS NULL AND a.worker_id IS NULL AND ri.arxiv_id = a.arxiv_id) "
            "        ) "
            "  )) "
            "  OR a.source NOT IN ('consumer', 'consumer_sibling_release', 'api_review') "
            ") "
        )
        params.extend([now_ms, now_ms])
    sql += "ORDER BY a.attempt_id ASC"

    rows = c.execute(sql, tuple(params)).fetchall()
    if not rows and not connectivity_events and not account_events:
        return 0

    def _consume_attempt_row(row: sqlite3.Row) -> tuple[int, str]:
        outcome = str(row["outcome"])
        err_cls = str(row["error_class"] or outcome)
        retry_at = int(row["retry_at"]) if row["retry_at"] is not None else now_ms
        outcome_at = int(row["outcome_at"]) if row["outcome_at"] is not None else now_ms

        root_batch = _root_batch_id(str(row["batch_id"] or ""))
        _, _, eff_outcome, eff_retry_at = _apply_batch_account_state_once_in_tx(
            c,
            root_batch=root_batch or None,
            outcome=outcome,
            retry_at=retry_at,
            outcome_at=outcome_at,
            now_ms=now_ms,
            schedule_source="account_recovery",
            streak_op=_default_streak_op(outcome, connectivity_proved=None),
        )

        if row["source"] in ("consumer", "consumer_sibling_release") and row["job_id"] is not None:
            _rollback_fenced_job_in_tx(
                c,
                job_id=int(row["job_id"]),
                worker_id=row["worker_id"],
                lease_token=row["lease_token"],
                outcome=eff_outcome,
                error_class=err_cls,
                last_error=None,
                retry_at=eff_retry_at,
            )

        cur_upd = c.execute(
            "UPDATE llm_attempts SET consumed_at = ? WHERE attempt_id = ? AND consumed_at IS NULL",
            (now_ms, int(row["attempt_id"])),
        )
        return int(cur_upd.rowcount or 0), root_batch

    def _consume_intake_account(evt: dict[str, Any]) -> int:
        if evt.get("already_applied"):
            return 0
        root_batch = str(evt["root_batch"])
        err_cls = str(evt["err_cls"])
        retry_at = int(evt["retry_at"])
        outcome_at = int(evt["outcome_at"])
        call_seq = evt["call_seq"]
        _, applied_now, eff_outcome, eff_retry_at = _apply_batch_account_state_once_in_tx(
            c,
            root_batch=root_batch,
            outcome=err_cls,
            retry_at=retry_at,
            outcome_at=outcome_at,
            now_ms=now_ms,
            schedule_source="account_recovery",
            streak_op=_default_streak_op(err_cls, connectivity_proved=evt["connectivity_proved"]),
            call_seq=call_seq,
            persist_pending_meta=False,
        )
        _record_applied_intake_digest_in_tx(
            c,
            root_batch=root_batch,
            digest=str(evt.get("intake_digest") or ""),
            outcome_at=outcome_at,
        )
        cnt = 1 if applied_now else 0
        if evt["source"] == "api_review":
            req_id = str(evt["request_id"])
            c.execute("DELETE FROM review_inflight WHERE request_id = ?", (req_id,))
            for aid in evt["att_ids"]:
                cur = c.execute(
                    """UPDATE llm_attempts
                       SET outcome = ?,
                           error_class = ?,
                           retry_at = ?,
                           finished_at = ?,
                           outcome_at = ?,
                           consumed_at = ?
                       WHERE attempt_id = ?
                         AND source = 'api_review'
                         AND batch_id = ?
                         AND run_id = ?
                         AND worker_id = ?
                         AND outcome IS NULL
                         AND consumed_at IS NULL""",
                    (
                        eff_outcome,
                        err_cls,
                        int(eff_retry_at),
                        outcome_at,
                        outcome_at,
                        now_ms,
                        int(aid),
                        root_batch,
                        req_id,
                        req_id,
                    ),
                )
                if cur.rowcount and not applied_now:
                    cnt += int(cur.rowcount or 0)
        else:
            job_cnt = _consume_open_consumer_attempts_and_rollback_jobs_in_tx(
                c,
                att_ids=evt["att_ids"],
                root_batch=root_batch,
                jobs_spec=evt["jobs"],
                sibs_spec=evt["uncalled_siblings"],
                eff_outcome=eff_outcome,
                err_cls=err_cls,
                last_error=evt["last_error"],
                eff_retry_at=eff_retry_at,
                outcome_at=outcome_at,
                now_ms=now_ms,
            )
            if not applied_now:
                cnt += job_cnt
        return cnt

    consumed = 0
    touched_batches: set[str] = set()
    if not connectivity_events and not account_events:
        for row in rows:
            cnt, rb = _consume_attempt_row(row)
            consumed += cnt
            if rb:
                touched_batches.add(rb)
    else:
        def _row_sort_key(row: sqlite3.Row, idx: int) -> tuple[int, int, int, int]:
            rb = _root_batch_id(str(row["batch_id"] or ""))
            seq = _read_int_meta(c, f"{_BATCH_CALL_SEQ_META_PREFIX}{rb}", 0) if rb else 0
            ts = int(row["outcome_at"]) if row["outcome_at"] is not None else now_ms
            return (seq if seq > 0 else 2**31 - 1, ts, 0, idx)

        timeline: list[tuple[tuple[int, int, int, int], str, Any]] = []
        for idx, row in enumerate(rows):
            timeline.append((_row_sort_key(row, idx), "row", row))
        for idx, evt in enumerate(account_events):
            a_seq = evt["call_seq"] if evt["call_seq"] is not None else 2**31 - 1
            timeline.append(((int(a_seq), int(evt["outcome_at"]), 1, idx), "intake_account", evt))
        for idx, evt in enumerate(connectivity_events):
            c_seq = evt["call_seq"] if evt["call_seq"] is not None else 2**31 - 1
            timeline.append(((int(c_seq), int(evt["outcome_at"]), 2, idx), "conn", evt))
        timeline.sort(key=lambda item: item[0])

        for _k, ev_type, obj in timeline:
            if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
                raise LockAcquisitionError("Stage budget exhausted during account timeline recovery")
            if ev_type == "conn":
                _apply_connectivity_event_in_tx(
                    c,
                    root_batch=obj["batch_id"],
                    call_seq=obj["call_seq"],
                    connectivity_proved=bool(obj["connectivity_proved"]),
                    outcome_at=int(obj["outcome_at"]),
                )
            elif ev_type == "intake_account":
                consumed += _consume_intake_account(obj)
            else:
                cnt, rb = _consume_attempt_row(obj)
                consumed += cnt
                if rb:
                    touched_batches.add(rb)

    for rb in sorted(touched_batches):
        _cleanup_pending_batch_meta_if_fully_consumed_in_tx(c, root_batch=rb)
    return consumed


def recover_pending_account_outcomes(
    c: sqlite3.Connection,
    *,
    now_ms: int,
    expired_only: bool = False,
    store_dir: str | os.PathLike[str] | None = None,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> int:
    """Recover persisted unconsumed account outcomes and confined fallbacks idempotently."""
    if not expired_only and not is_lock_held("codex-account"):
        raise LockOrderError(
            "Unrestricted recover_pending_account_outcomes(expired_only=False) requires holding codex-account.lock"
        )
    resolved_store = _resolve_store_dir_for_conn(c, store_dir)
    replayed_files: list[str] = []
    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_cap_ms):
        consumed = recover_pending_account_outcomes_in_tx(
            c,
            now_ms=now_ms,
            expired_only=expired_only,
            store_dir=resolved_store,
            replayed_files_out=replayed_files,
            deadline_mono=deadline_mono,
        )
    if replayed_files:
        _unlink_confined_account_intake_entries(
            resolved_store, replayed_files, deadline_mono=deadline_mono
        )
    return consumed


def supersede_stale_profiles_in_tx(c: sqlite3.Connection, *, current_profile: str) -> int:
    """Supersede unstarted jobs whose analysis_profile differs from current_profile inside write_tx."""
    cur = c.execute(
        """UPDATE analysis_jobs
           SET status = 'SUPERSEDED',
               last_error = 'profile_superseded',
               error_class = 'profile_superseded',
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = NULL
           WHERE analysis_profile <> ?
             AND status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')""",
        (current_profile,),
    )
    return int(cur.rowcount or 0)


def supersede_stale_profiles(c: sqlite3.Connection, *, current_profile: str) -> int:
    """Supersede unstarted jobs whose analysis_profile differs from current_profile."""
    with write_tx(c):
        return supersede_stale_profiles_in_tx(c, current_profile=current_profile)


def supersede_obsolete_versions_in_tx(c: sqlite3.Connection) -> int:
    """Supersede unstarted jobs targeting a version strictly older than papers.latest_version inside write_tx."""
    cur = c.execute(
        """UPDATE analysis_jobs
           SET status = 'SUPERSEDED',
               last_error = 'version_superseded',
               error_class = 'version_superseded',
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = NULL
           WHERE status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')
             AND version < (
                 SELECT p.latest_version
                 FROM papers p
                 WHERE p.arxiv_id = analysis_jobs.arxiv_id
             )"""
    )
    return int(cur.rowcount or 0)


def supersede_obsolete_versions(c: sqlite3.Connection) -> int:
    """Supersede unstarted jobs targeting a version strictly older than papers.latest_version."""
    with write_tx(c):
        return supersede_obsolete_versions_in_tx(c)


def _collect_unresolved_account_job_ids_in_tx(
    c: sqlite3.Connection, *, store_dir: Path | None
) -> set[int]:
    """Return job_ids protected by unconsumed account attempts, unresolved intake files, or inflight handoffs."""
    protected: set[int] = set()
    placeholders = ",".join("?" for _ in ACCOUNT_RECOVERY_OUTCOMES)
    for row in c.execute(
        f"""SELECT DISTINCT job_id FROM llm_attempts
            WHERE consumed_at IS NULL AND outcome IN ({placeholders}) AND job_id IS NOT NULL""",
        tuple(ACCOUNT_RECOVERY_OUTCOMES),
    ).fetchall():
        protected.add(int(row["job_id"]))
    protected.update(_active_inflight_handoff_job_ids(store_dir))
    if store_dir is not None:
        try:
            files = list_confined_files(store_dir, _ACCOUNT_INTAKE_DIR, suffix=".json")
        except Exception:
            files = []
        for fname in files:
            try:
                raw = read_confined_file_bytes(store_dir, _ACCOUNT_INTAKE_DIR, fname)
                rec = json.loads(raw.decode("utf-8"))
            except Exception:
                continue
            if not isinstance(rec, dict) or rec.get("kind") != "account_error":
                continue
            try:
                validated = _validate_and_parse_account_intake_record(c, fname=fname, rec=rec)
            except (UnicodeError, ValueError, TypeError):
                continue
            if validated is None:
                continue
            _ev_k, evt = validated
            if evt.get("already_applied") or evt["source"] != "consumer":
                continue
            for jr in evt["jobs"]:
                protected.add(int(jr["job_id"]))
            for sr in evt["uncalled_siblings"]:
                protected.add(int(sr["job_id"]))
            for aid in evt["att_ids"]:
                arow = c.execute(
                    "SELECT job_id FROM llm_attempts WHERE attempt_id = ? AND source = 'consumer'",
                    (int(aid),),
                ).fetchone()
                if arow is not None and arow["job_id"] is not None:
                    protected.add(int(arow["job_id"]))
    return protected


def recover_expired_leases_in_tx(
    c: sqlite3.Connection,
    *,
    current_profile: str,
    now_ms: int,
    store_dir: str | os.PathLike[str] | None = None,
) -> tuple[int, list[tuple[Path, str]]]:
    """Recover pre-launch aborts and expired/NULL PROCESSING leases inside an active write_tx."""
    total, to_unlink = _replay_pre_launch_aborts_in_tx(
        c,
        now_ms=now_ms,
        store_dir=store_dir,
        current_profile=current_profile,
    )
    resolved_store = _resolve_store_dir_for_conn(c, store_dir)
    protected_jids = sorted(_collect_unresolved_account_job_ids_in_tx(c, store_dir=resolved_store))
    protect_clause = (
        f" AND job_id NOT IN ({','.join('?' for _ in protected_jids)})"
        if protected_jids
        else ""
    )
    cur1 = c.execute(
        """UPDATE analysis_jobs
           SET status = 'SUPERSEDED',
               last_error = 'version_superseded_after_lease',
               error_class = 'version_superseded',
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = NULL
           WHERE status = 'PROCESSING'
             AND (lease_until IS NULL OR lease_until < ?)
             AND version < (
                 SELECT p.latest_version
                 FROM papers p
                 WHERE p.arxiv_id = analysis_jobs.arxiv_id
             )""",
        (now_ms,),
    )
    total += int(cur1.rowcount or 0)

    cur2 = c.execute(
        """UPDATE analysis_jobs
           SET status = 'SUPERSEDED',
               last_error = 'profile_superseded_after_lease',
               error_class = 'profile_superseded',
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = NULL
           WHERE status = 'PROCESSING'
             AND (lease_until IS NULL OR lease_until < ?)
             AND analysis_profile <> ?""",
        (now_ms, current_profile),
    )
    total += int(cur2.rowcount or 0)

    st_row = c.execute(
        "SELECT quota_resume_at, rate_limit_until FROM consumer_state WHERE id = 1"
    ).fetchone()
    q_res = st_row["quota_resume_at"] if st_row is not None else None
    r_lim = st_row["rate_limit_until"] if st_row is not None else None
    if q_res is not None and int(q_res) > now_ms:
        unstarted_status = "DEFERRED_QUOTA"
        unstarted_retry: int | None = int(q_res)
        unstarted_err = "quota_exhausted"
    elif r_lim is not None and int(r_lim) > now_ms:
        unstarted_status = "RETRY_WAIT"
        unstarted_retry = int(r_lim)
        unstarted_err = "rate_limited"
    else:
        unstarted_status = "PENDING"
        unstarted_retry = None
        unstarted_err = "unstarted_lease_released"

    cur_unstarted = c.execute(
        f"""UPDATE analysis_jobs
           SET status = ?,
               attempt_count = MAX(attempt_count - 1, 0),
               last_error = 'unstarted_lease_released',
               error_class = ?,
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = ?
           WHERE status = 'PROCESSING'
             AND (lease_until IS NULL OR lease_until < ?)
             AND analysis_profile = ?
             AND version = (
                 SELECT p.latest_version
                 FROM papers p
                 WHERE p.arxiv_id = analysis_jobs.arxiv_id
             )
             AND NOT EXISTS (
                 SELECT 1
                 FROM llm_attempts a
                 WHERE a.job_id = analysis_jobs.job_id
                   AND a.worker_id IS analysis_jobs.worker_id
                   AND a.lease_token IS analysis_jobs.lease_token
                   AND a.outcome IS NULL
             ){protect_clause}""",
        (unstarted_status, unstarted_err, unstarted_retry, now_ms, current_profile, *protected_jids),
    )
    total += int(cur_unstarted.rowcount or 0)

    cur3 = c.execute(
        f"""UPDATE analysis_jobs
           SET status = CASE
                   WHEN attempt_count >= max_attempts THEN 'FAILED'
                   ELSE 'RETRY_WAIT'
               END,
               last_error = 'lease_expired',
               error_class = 'timeout',
               lease_until = NULL,
               lease_token = lease_token + 1,
               worker_id = NULL,
               next_retry_at = ?
           WHERE status = 'PROCESSING'
             AND (lease_until IS NULL OR lease_until < ?)
             AND analysis_profile = ?
             AND version = (
                 SELECT p.latest_version
                 FROM papers p
                 WHERE p.arxiv_id = analysis_jobs.arxiv_id
             ){protect_clause}""",
        (now_ms, now_ms, current_profile, *protected_jids),
    )
    total += int(cur3.rowcount or 0)
    return total, to_unlink


def recover_expired_leases(
    c: sqlite3.Connection,
    *,
    current_profile: str,
    now_ms: int,
    store_dir: str | os.PathLike[str] | None = None,
) -> int:
    """Recover pre-launch aborts and NULL/expired PROCESSING leases split by version, profile, and attempts."""
    to_unlink: list[tuple[Path, str]] = []
    with write_tx(c):
        total, to_unlink = recover_expired_leases_in_tx(
            c,
            current_profile=current_profile,
            now_ms=now_ms,
            store_dir=store_dir,
        )
    _unlink_confined_proof_entries(to_unlink)
    return total


def recover_deferred_quota(
    c: sqlite3.Connection, *, current_profile: str, now_ms: int
) -> int:
    """Release eligible DEFERRED_QUOTA jobs back to PENDING for current_profile."""
    with write_tx(c):
        cur = c.execute(
            """UPDATE analysis_jobs
               SET status = 'PENDING',
                   next_retry_at = NULL,
                   last_error = NULL
               WHERE status = 'DEFERRED_QUOTA'
                 AND analysis_profile = ?
                 AND next_retry_at IS NOT NULL
                 AND next_retry_at <= ?""",
            (current_profile, now_ms),
        )
        return int(cur.rowcount or 0)


def init_consumer_run(
    c: sqlite3.Connection,
    *,
    run_id: str,
    now_ms: int,
    baseline_ext_seq_out: list[int] | None = None,
) -> int:
    """Record Consumer run identity, capture baseline external_schedule_seq, and set run_max_job_id."""
    with write_tx(c):
        c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
        row = c.execute(
            "SELECT COALESCE(MAX(job_id), 0) AS max_id FROM analysis_jobs"
        ).fetchone()
        run_max_job_id = int(row["max_id"]) if row is not None else 0
        seq_row = c.execute(
            "SELECT external_schedule_seq FROM consumer_state WHERE id = 1"
        ).fetchone()
        baseline_seq = int(seq_row["external_schedule_seq"] or 0) if seq_row is not None else 0
        if baseline_ext_seq_out is not None:
            baseline_ext_seq_out.append(baseline_seq)
        c.execute(
            """UPDATE consumer_state
               SET last_run_started_at = ?,
                   last_run_id = ?,
                   run_max_job_id = ?,
                   rate_limit_until = CASE
                       WHEN rate_limit_until IS NOT NULL AND ? >= rate_limit_until
                       THEN NULL
                       ELSE rate_limit_until
                   END,
                   updated_at = ?
               WHERE id = 1""",
            (now_ms, run_id, run_max_job_id, now_ms, now_ms),
        )
        return run_max_job_id


def finalize_consumer_run_exit(
    c: sqlite3.Connection,
    *,
    current_profile: str,
    baseline_ext_seq: int,
    finish_ms: int,
    queue_status: str = "completed",
    capped: bool = False,
    fallback_next_run_at: int | None = None,
    fallback_outcome_at: int | None = None,
) -> int:
    """Merge exit next_run_at cleanly inside BEGIN IMMEDIATE while honoring run-start external_schedule_seq."""
    cooldown_s = _parse_duration_seconds(
        os.environ.get("QUOTA_COOLDOWN"), DEFAULT_QUOTA_COOLDOWN_SECONDS
    )
    baseline_next = int(finish_ms) + cooldown_s * 1000
    with write_tx(c):
        c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
        st = c.execute(
            "SELECT next_run_at, quota_resume_at, rate_limit_until, external_schedule_seq, updated_at "
            "FROM consumer_state WHERE id = 1"
        ).fetchone()
        cur_next = st["next_run_at"] if st is not None else None
        q_res = st["quota_resume_at"] if st is not None else None
        r_lim = st["rate_limit_until"] if st is not None else None
        cur_ext_seq = int(st["external_schedule_seq"] or 0) if st is not None else 0
        cur_updated_at = (
            int(st["updated_at"])
            if st is not None and st["updated_at"] is not None
            else None
        )

        q_active = int(q_res) if q_res is not None and int(q_res) > int(finish_ms) else None
        r_active = int(r_lim) if r_lim is not None and int(r_lim) > int(finish_ms) else None
        probe = _read_suspected_quota_probe(c)
        is_suspected_probe = (
            q_active is not None
            and probe is not None
            and probe.get("probe_at") is not None
            and q_active == int(probe["probe_at"])
        )
        confirmed_quota_active = q_active if (q_active is not None and not is_suspected_probe) else None

        retry_sql = """SELECT MIN(aj.next_retry_at) AS min_retry
                       FROM analysis_jobs aj
                       JOIN papers p ON p.arxiv_id = aj.arxiv_id
                       WHERE aj.status IN ('RETRY_WAIT', 'DEFERRED_QUOTA')
                         AND aj.analysis_profile = ?
                         AND aj.version = p.latest_version
                         AND aj.next_retry_at IS NOT NULL"""
        retry_params: list[object] = [current_profile]
        if capped:
            retry_sql += " AND aj.next_retry_at > ?"
            retry_params.append(int(finish_ms))
        retry_row = c.execute(retry_sql, tuple(retry_params)).fetchone()
        earliest_retry: int | None = None
        if retry_row is not None and retry_row["min_retry"] is not None:
            earliest_retry = max(int(finish_ms), int(retry_row["min_retry"]))

        held_future_retry: int | None = None
        if queue_status == "held":
            future_row = c.execute(
                """SELECT MIN(aj.next_retry_at) AS min_retry
                   FROM analysis_jobs aj
                   JOIN papers p ON p.arxiv_id = aj.arxiv_id
                   WHERE aj.status IN ('RETRY_WAIT', 'DEFERRED_QUOTA')
                     AND aj.analysis_profile = ?
                     AND aj.version = p.latest_version
                     AND aj.next_retry_at IS NOT NULL
                     AND aj.next_retry_at > ?""",
                (current_profile, int(finish_ms)),
            ).fetchone()
            if future_row is not None and future_row["min_retry"] is not None:
                held_future_retry = int(future_row["min_retry"])

        short_candidates: list[int] = []
        if queue_status == "codex_busy":
            busy_target = int(finish_ms) + DEFAULT_SHORT_ACCOUNT_BACKOFF_SECONDS * 1000
            short_candidates.append(busy_target)
        elif queue_status == "held":
            if held_future_retry is not None:
                short_candidates.append(held_future_retry)
        elif earliest_retry is not None:
            short_candidates.append(earliest_retry)

        if queue_status.startswith("account_error_"):
            err_outcome = queue_status[len("account_error_"):]
            ext_changed = cur_ext_seq != int(baseline_ext_seq) and cur_next is not None
            ext_is_older_than_fallback = (
                ext_changed
                and fallback_outcome_at is not None
                and cur_updated_at is not None
                and cur_updated_at < int(fallback_outcome_at)
            )
            if ext_changed and not ext_is_older_than_fallback:
                eff_next = max(int(cur_next), int(confirmed_quota_active or 0))
            elif ext_is_older_than_fallback and fallback_next_run_at is not None:
                cand = compute_schedule_after_outcome(
                    outcome=err_outcome,
                    baseline=cur_next,
                    retry_at=int(fallback_next_run_at),
                    now_ms=int(finish_ms),
                )
                eff_next = max(cand, int(confirmed_quota_active or 0))
            elif confirmed_quota_active is not None:
                eff_next = confirmed_quota_active
            elif is_suspected_probe and q_active is not None:
                eff_next = q_active
            elif r_active is not None:
                eff_next = r_active
            elif fallback_next_run_at is not None:
                eff_next = compute_schedule_after_outcome(
                    outcome=err_outcome,
                    baseline=cur_next,
                    retry_at=int(fallback_next_run_at),
                    now_ms=int(finish_ms),
                )
            elif cur_next is not None:
                eff_next = int(cur_next)
            else:
                eff_next = baseline_next
        elif cur_ext_seq != int(baseline_ext_seq) and cur_next is not None:
            ext_next = int(cur_next)
            if confirmed_quota_active is not None:
                eff_next = max(ext_next, confirmed_quota_active)
            elif is_suspected_probe and q_active is not None:
                eff_next = min(ext_next, q_active)
            elif r_active is not None:
                eff_next = ext_next
            elif queue_status == "codex_busy":
                eff_next = ext_next if ext_next > int(finish_ms) else short_candidates[0]
            elif short_candidates:
                eff_next = min(ext_next, *short_candidates)
            else:
                eff_next = ext_next
        else:
            if confirmed_quota_active is not None:
                eff_next = max(baseline_next, confirmed_quota_active)
            elif is_suspected_probe and q_active is not None:
                eff_next = min(baseline_next, q_active)
            elif r_active is not None:
                eff_next = r_active
            elif short_candidates:
                eff_next = min(baseline_next, *short_candidates)
            else:
                eff_next = baseline_next

        has_account_constraint = (
            confirmed_quota_active is not None
            or r_active is not None
            or (is_suspected_probe and q_active is not None)
        )
        external_override = cur_ext_seq != int(baseline_ext_seq) and cur_next is not None
        if (
            queue_status == "held"
            and held_future_retry is None
            and not has_account_constraint
            and not external_override
        ):
            held_backoff_s = _parse_duration_seconds(
                os.environ.get("AUTHORIZATION_HELD_BACKOFF_SECONDS"),
                DEFAULT_AUTHORIZATION_HELD_BACKOFF_SECONDS,
            )
            held_target = int(finish_ms) + held_backoff_s * 1000
            due_held_retry = (
                earliest_retry is not None
                and int(earliest_retry) <= int(finish_ms)
            )
            if not capped and due_held_retry:
                eff_next = held_target
            else:
                eff_next = max(int(eff_next), held_target)

        c.execute(
            """UPDATE consumer_state
               SET last_run_finished_at = ?,
                   next_run_at = ?,
                   updated_at = ?
               WHERE id = 1""",
            (int(finish_ms), int(eff_next), int(finish_ms)),
        )
        return int(eff_next)


def prepare_consumer_startup(
    c: sqlite3.Connection,
    *,
    current_profile: str,
    now_ms: int,
    run_id: str | None = None,
    account_recovery_fn: Callable[[sqlite3.Connection, int], int] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
) -> StartupState:
    """Execute mandatory ordered startup sequence under consumer.lock prior to claim_jobs()."""
    effective_run_id = run_id or f"cons-{now_ms}-{uuid.uuid4().hex[:8]}"
    replayed_aborts = replay_pre_launch_aborts(
        c,
        now_ms=now_ms,
        store_dir=store_dir,
        current_profile=current_profile,
    )
    if account_recovery_fn is not None:
        recovered_outcomes = account_recovery_fn(c, now_ms)
    elif is_lock_held("codex-account"):
        recovered_outcomes = recover_pending_account_outcomes(
            c, now_ms=now_ms, expired_only=False
        )
    else:
        eff_store_dir = _resolve_store_dir_for_conn(c, store_dir)
        if eff_store_dir is not None and not is_lock_held("publish"):
            try:
                with file_lock("codex-account", store_dir=eff_store_dir, blocking=False):
                    recovered_outcomes = recover_pending_account_outcomes(
                        c, now_ms=now_ms, expired_only=False
                    )
            except LockAcquisitionError:
                recovered_outcomes = recover_pending_account_outcomes(
                    c, now_ms=now_ms, expired_only=True
                )
        else:
            recovered_outcomes = recover_pending_account_outcomes(
                c, now_ms=now_ms, expired_only=True
            )
    superseded_profiles = supersede_stale_profiles(c, current_profile=current_profile)
    superseded_versions = supersede_obsolete_versions(c)
    recovered_leases = replayed_aborts + recover_expired_leases(
        c, current_profile=current_profile, now_ms=now_ms, store_dir=store_dir
    )
    released_deferred = recover_deferred_quota(
        c, current_profile=current_profile, now_ms=now_ms
    )
    ext_seq_holder: list[int] = []
    run_max_job_id = init_consumer_run(
        c,
        run_id=effective_run_id,
        now_ms=now_ms,
        baseline_ext_seq_out=ext_seq_holder,
    )
    return StartupState(
        run_id=effective_run_id,
        run_max_job_id=run_max_job_id,
        recovered_outcomes=recovered_outcomes,
        superseded_profiles=superseded_profiles,
        superseded_versions=superseded_versions,
        recovered_leases=recovered_leases,
        released_deferred=released_deferred,
        baseline_ext_seq=(ext_seq_holder[0] if ext_seq_holder else 0),
    )


def claim_jobs(
    c: sqlite3.Connection,
    *,
    current_profile: str,
    worker_id: str,
    run_id: str,
    run_max_job_id: int,
    lease_seconds: int,
    now_ms: int,
    limit: int,
    supersede_obsolete_first: bool = True,
    authorization_enforcement: bool = False,
    active_registry_snapshot_id: str | None = None,
    registry: Any = None,
    registry_path: str | os.PathLike[str] | None = None,
    now_ms_fn: Callable[[], int] | None = None,
) -> list[ClaimedJob]:
    """Atomically claim up to limit eligible current-profile latest-version jobs."""
    if limit <= 0:
        return []
    enforcement_bundle = None
    if authorization_enforcement:
        enforcement_bundle, registry_reason = resolve_active_registry(
            registry,
            registry_path=registry_path,
            active_registry_snapshot_id=active_registry_snapshot_id,
        )
        if enforcement_bundle is None:
            return []
        effective_registry_snapshot_id = enforcement_bundle.snapshot_id
    else:
        effective_registry_snapshot_id = active_registry_snapshot_id
    with write_tx(c):
        lock_now_ms = _resolve_now_ms(now_ms, now_ms_fn)
        lease_until_ms = int(lock_now_ms) + int(lease_seconds) * 1000
        if supersede_obsolete_first:
            c.execute(
                """UPDATE analysis_jobs
                   SET status = 'SUPERSEDED',
                       last_error = 'version_superseded',
                       error_class = 'version_superseded',
                       lease_until = NULL,
                       lease_token = lease_token + 1,
                       worker_id = NULL,
                       next_retry_at = NULL
                   WHERE status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')
                     AND version < (
                         SELECT p.latest_version
                         FROM papers p
                         WHERE p.arxiv_id = analysis_jobs.arxiv_id
                     )"""
            )

        if not authorization_enforcement:
            rows = c.execute(
                """UPDATE analysis_jobs
                   SET status = 'PROCESSING',
                       worker_id = ?,
                       run_id = ?,
                       last_attempt_run_id = ?,
                       attempt_count = attempt_count + 1,
                       started_at = ?,
                       lease_until = ?,
                       lease_token = lease_token + 1,
                       next_retry_at = NULL
                   WHERE job_id IN (
                       SELECT job_id
                       FROM analysis_jobs
                       WHERE status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')
                         AND analysis_profile = ?
                         AND version = (
                             SELECT p.latest_version
                             FROM papers p
                             WHERE p.arxiv_id = analysis_jobs.arxiv_id
                         )
                         AND (next_retry_at IS NULL OR next_retry_at <= ?)
                         AND attempt_count < max_attempts
                         AND job_id <= ?
                         AND (last_attempt_run_id IS NULL OR last_attempt_run_id <> ?)
                       ORDER BY created_at, job_id
                       LIMIT ?
                   )
                   RETURNING job_id, arxiv_id, version, analysis_profile, attempt_count,
                             max_attempts, lease_token, lease_until, worker_id, run_id, created_at""",
                (
                    worker_id,
                    run_id,
                    run_id,
                    lock_now_ms,
                    lease_until_ms,
                    current_profile,
                    lock_now_ms,
                    run_max_job_id,
                    run_id,
                    limit,
                ),
            ).fetchall()
        else:
            candidate_rows = c.execute(
                """SELECT aj.*
                   FROM analysis_jobs aj
                   WHERE aj.status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')
                     AND aj.analysis_profile = ?
                     AND aj.version = (
                         SELECT p.latest_version FROM papers p
                         WHERE p.arxiv_id = aj.arxiv_id
                     )
                     AND (aj.next_retry_at IS NULL OR aj.next_retry_at <= ?)
                     AND aj.attempt_count < aj.max_attempts
                     AND aj.job_id <= ?
                     AND (aj.last_attempt_run_id IS NULL OR aj.last_attempt_run_id <> ?)
                     AND EXISTS (
                         SELECT 1
                         FROM quality_authorization_members m
                         JOIN quality_authorization_batches b
                           ON b.batch_id = m.batch_id
                          AND b.report_id = m.report_id
                          AND b.registry_snapshot_id = m.registry_snapshot_id
                          AND b.identity_rule_version = m.identity_rule_version
                          AND b.eligibility_rule_version = m.eligibility_rule_version
                         WHERE m.arxiv_id = aj.arxiv_id
                           AND m.version = aj.version
                           AND m.analysis_profile = aj.analysis_profile
                           AND m.state = 'active'
                           AND b.state = 'active'
                           AND (m.expires_at_ms IS NULL OR m.expires_at_ms > ?)
                           AND m.identity_rule_version = ?
                           AND m.eligibility_rule_version = ?
                           AND m.registry_snapshot_id = ?
                     )
                   ORDER BY aj.created_at, aj.job_id""",
                (
                    current_profile,
                    lock_now_ms,
                    run_max_job_id,
                    run_id,
                    lock_now_ms,
                    IDENTITY_RESOLUTION_RULE_VERSION,
                    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
                    effective_registry_snapshot_id,
                ),
            ).fetchall()
            selected_ids: list[int] = []
            for candidate in candidate_rows:
                ok, _reason = check_claim_authorization(
                    c,
                    arxiv_id=str(candidate["arxiv_id"]),
                    version=int(candidate["version"]),
                    analysis_profile=str(candidate["analysis_profile"]),
                    now_ms=int(lock_now_ms),
                    active_registry_snapshot_id=effective_registry_snapshot_id,
                    registry=enforcement_bundle,
                )
                if ok:
                    selected_ids.append(int(candidate["job_id"]))
                    if len(selected_ids) >= limit:
                        break
            if selected_ids and now_ms_fn is not None:
                final_now_ms = _resolve_now_ms(now_ms, now_ms_fn)
                if final_now_ms != lock_now_ms:
                    candidates_by_id = {
                        int(row["job_id"]): row for row in candidate_rows
                    }
                    selected_ids = [
                        job_id
                        for job_id in selected_ids
                        if check_claim_authorization(
                            c,
                            arxiv_id=str(candidates_by_id[job_id]["arxiv_id"]),
                            version=int(candidates_by_id[job_id]["version"]),
                            analysis_profile=str(
                                candidates_by_id[job_id]["analysis_profile"]
                            ),
                            now_ms=int(final_now_ms),
                            active_registry_snapshot_id=effective_registry_snapshot_id,
                            registry=enforcement_bundle,
                        )[0]
                    ]
                    lock_now_ms = final_now_ms
                    lease_until_ms = lock_now_ms + int(lease_seconds) * 1000
            if not selected_ids:
                rows = []
            else:
                placeholders = ",".join("?" for _ in selected_ids)
                rows = c.execute(
                    f"""UPDATE analysis_jobs
                        SET status = 'PROCESSING',
                            worker_id = ?,
                            run_id = ?,
                            last_attempt_run_id = ?,
                            attempt_count = attempt_count + 1,
                            started_at = ?,
                            lease_until = ?,
                            lease_token = lease_token + 1,
                            next_retry_at = NULL
                        WHERE job_id IN ({placeholders})
                        RETURNING job_id, arxiv_id, version, analysis_profile, attempt_count,
                                  max_attempts, lease_token, lease_until, worker_id, run_id, created_at""",
                    (
                        worker_id,
                        run_id,
                        run_id,
                        lock_now_ms,
                        lease_until_ms,
                        *selected_ids,
                    ),
                ).fetchall()

    claimed = [
        ClaimedJob(
            job_id=int(r["job_id"]),
            arxiv_id=str(r["arxiv_id"]),
            version=int(r["version"]),
            analysis_profile=str(r["analysis_profile"]),
            attempt_count=int(r["attempt_count"]),
            max_attempts=int(r["max_attempts"]),
            lease_token=int(r["lease_token"]),
            lease_until=int(r["lease_until"]),
            worker_id=str(r["worker_id"]),
            run_id=str(r["run_id"]),
            created_at=int(r["created_at"]),
        )
        for r in rows
    ]
    claimed.sort(key=lambda j: (j.created_at, j.job_id))
    return claimed


def report_queue_claimability(
    c: sqlite3.Connection,
    *,
    current_profile: str,
    now_ms: int,
    active_registry_snapshot_id: str | None = None,
    registry: Any = None,
    registry_path: str | os.PathLike[str] | None = None,
    run_max_job_id: int | None = None,
    run_id: str | None = None,
) -> QueueClaimabilityReport:
    """Report due current-profile jobs split into authorization-claimable vs held."""
    bundle, registry_reason = resolve_active_registry(
        registry,
        registry_path=registry_path,
        active_registry_snapshot_id=active_registry_snapshot_id,
    )
    sql = """SELECT aj.*
             FROM analysis_jobs aj
             WHERE aj.status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')
               AND aj.analysis_profile = ?
               AND aj.version = (
                   SELECT p.latest_version FROM papers p
                   WHERE p.arxiv_id = aj.arxiv_id
               )
               AND (aj.next_retry_at IS NULL OR aj.next_retry_at <= ?)
               AND aj.attempt_count < aj.max_attempts"""
    params: list[object] = [current_profile, int(now_ms)]
    if run_max_job_id is not None:
        sql += " AND aj.job_id <= ?"
        params.append(int(run_max_job_id))
    if run_id is not None:
        sql += " AND (aj.last_attempt_run_id IS NULL OR aj.last_attempt_run_id <> ?)"
        params.append(run_id)
    sql += " ORDER BY aj.created_at, aj.job_id"
    rows = c.execute(sql, tuple(params)).fetchall()
    claimable = 0
    held = 0
    held_reasons: dict[str, int] = {}
    if bundle is None:
        reason_key = registry_reason or "active_registry_unavailable"
        return QueueClaimabilityReport(
            claimable=0,
            held=len(rows),
            held_reasons={reason_key: len(rows)} if rows else {},
        )
    for row in rows:
        ok, reason = check_claim_authorization(
            c,
            arxiv_id=str(row["arxiv_id"]),
            version=int(row["version"]),
            analysis_profile=str(row["analysis_profile"]),
            now_ms=int(now_ms),
            active_registry_snapshot_id=bundle.snapshot_id,
            registry=bundle,
        )
        if ok:
            claimable += 1
        else:
            held += 1
            key = reason or "authorization_invalid"
            held_reasons[key] = held_reasons.get(key, 0) + 1
    return QueueClaimabilityReport(
        claimable=claimable,
        held=held,
        held_reasons=held_reasons,
    )


queue_claimability_report = report_queue_claimability


def _insert_consumer_attempt_rows_in_tx(
    c: sqlite3.Connection,
    *,
    jobs: Sequence[ClaimedJob],
    batch_id: str,
    started_at: int,
    fenced_jobs: Sequence[ClaimedJob] | None = None,
) -> dict[int, int]:
    _get_or_alloc_batch_call_seq_in_tx(c, root_batch=_root_batch_id(batch_id))
    attempt_map: dict[int, int] = {}
    for job in jobs:
        row = c.execute(
            """INSERT INTO llm_attempts (
                   batch_id, source, job_id, arxiv_id, version, analysis_profile,
                   run_id, worker_id, lease_token, started_at
               ) VALUES (?, 'consumer', ?, ?, ?, ?, ?, ?, ?, ?)
               RETURNING attempt_id""",
            (
                batch_id,
                job.job_id,
                job.arxiv_id,
                job.version,
                job.analysis_profile,
                job.run_id,
                job.worker_id,
                job.lease_token,
                started_at,
            ),
        ).fetchone()
        assert row is not None
        attempt_map[job.job_id] = int(row["attempt_id"])
    active_ids = {int(j.job_id) for j in jobs}
    siblings: list[Any] = []
    if fenced_jobs is not None:
        siblings = [fj for fj in fenced_jobs if int(fj.job_id) not in active_ids]
    elif jobs and getattr(jobs[0], "run_id", None):
        ph = ",".join("?" for _ in active_ids)
        siblings = [
            ClaimedJob(
                job_id=int(sr["job_id"]),
                arxiv_id=str(sr["arxiv_id"]),
                version=int(sr["version"]),
                analysis_profile=str(sr["analysis_profile"]),
                attempt_count=int(sr["attempt_count"]),
                max_attempts=int(sr["max_attempts"]),
                worker_id=str(sr["worker_id"]),
                lease_token=int(sr["lease_token"]),
                lease_until=int(sr["lease_until"] or 0),
                run_id=str(sr["run_id"] or ""),
                created_at=int(sr["created_at"]),
            )
            for sr in c.execute(
                f"""SELECT job_id, arxiv_id, version, analysis_profile, attempt_count, max_attempts,
                           worker_id, lease_token, lease_until, run_id, created_at
                    FROM analysis_jobs
                    WHERE status = 'PROCESSING'
                      AND worker_id = ?
                      AND run_id = ?
                      AND job_id NOT IN ({ph})""",
                (jobs[0].worker_id, jobs[0].run_id, *sorted(active_ids)),
            ).fetchall()
        ]
    _write_batch_roster_in_tx(
        c,
        source="consumer",
        batch_id=batch_id,
        attempt_ids=list(attempt_map.values()),
        jobs=jobs,
        siblings=siblings,
    )
    return attempt_map


def record_review_attempt(
    c: sqlite3.Connection,
    *,
    batch_id: str,
    arxiv_id: str,
    version: int,
    request_id: str,
    analysis_profile: str = "review",
    now_ms: int | None = None,
    now_ms_fn: Callable[[], int] | None = None,
    session_token: str | None = None,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> int:
    """Commit a pre-call api_review llm_attempts row sharing monotonic account call ordering."""
    if not batch_id or not batch_id.strip():
        raise ValueError("batch_id must be non-empty")
    if not request_id or not request_id.strip():
        raise ValueError("request_id must be non-empty")
    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_cap_ms):
        if session_token is not None:
            _bind_batch_to_session_in_tx(
                c, session_token=session_token, batch_id=batch_id
            )
        lock_now_ms = _resolve_now_ms(now_ms, now_ms_fn)
        _get_or_alloc_batch_call_seq_in_tx(c, root_batch=_root_batch_id(batch_id))
        row = c.execute(
            """INSERT INTO llm_attempts (
                   batch_id, source, job_id, arxiv_id, version, analysis_profile,
                   run_id, worker_id, lease_token, started_at
               ) VALUES (?, 'api_review', NULL, ?, ?, ?, ?, ?, NULL, ?)
               RETURNING attempt_id""",
            (
                batch_id,
                arxiv_id,
                int(version),
                analysis_profile,
                request_id,
                request_id,
                lock_now_ms,
            ),
        ).fetchone()
        assert row is not None
        att_id = int(row["attempt_id"])
        _write_batch_roster_in_tx(
            c,
            source="api_review",
            batch_id=batch_id,
            request_id=request_id,
            attempt_ids=[att_id],
        )
        return att_id


def record_and_finalize_account_error(
    c: sqlite3.Connection,
    *,
    error_class: str,
    last_error: str,
    attempt_ids: Sequence[int],
    jobs: Sequence[ClaimedJob] = (),
    uncalled_siblings: Sequence[ClaimedJob] = (),
    batch_id: str | None = None,
    retry_after_raw: str | None = None,
    connectivity_proved: bool | None = None,
    attempt_count: int = 1,
    now_ms: int,
    schedule_source: str = "consumer",
    deadline_mono: float | None = None,
    intake_deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
    request_id: str | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    call_seq: int | None = None,
    resolve_fn: Callable[..., tuple[str, int]] | None = None,
    persist_fn: Callable[..., int] | None = None,
    finalize_fn: Callable[..., int] | None = None,
    outcome_durable_out: list[bool] | None = None,
    allow_finalize_db_fallback: bool = True,
) -> tuple[str, int]:
    """Shared account-error disposition -> journal persist (with confined intake fallback) -> atomic finalize."""
    do_resolve = resolve_fn if resolve_fn is not None else resolve_account_error_disposition
    try:
        eff_error_class, retry_at = do_resolve(
            c,
            error_class=error_class,
            retry_after_raw=retry_after_raw,
            attempt_count=attempt_count,
            now_ms=now_ms,
            exclude_batch_id=batch_id,
            deadline_mono=deadline_mono,
            busy_cap_ms=busy_cap_ms,
        )
    except sqlite3.DatabaseError:
        eff_error_class, retry_at = resolve_account_error_disposition(
            None,
            error_class=error_class,
            retry_after_raw=retry_after_raw,
            attempt_count=attempt_count,
            now_ms=now_ms,
            exclude_batch_id=batch_id,
        )

    eff_seq = call_seq
    if eff_seq is None and batch_id:
        try:
            eff_seq = read_batch_call_seq_readonly(c, batch_id=batch_id)
        except sqlite3.Error:
            eff_seq = None

    sib_att_ids: list[int] = []
    do_persist = persist_fn if persist_fn is not None else persist_attempt_outcome
    do_finalize = finalize_fn if finalize_fn is not None else finalize_account_error
    try:
        do_persist(
            c,
            attempt_ids,
            error_class=eff_error_class,
            retry_at=retry_at,
            now_ms=now_ms,
            uncalled_siblings=uncalled_siblings,
            sibling_ids_out=sib_att_ids,
            connectivity_proved=connectivity_proved,
            deadline_mono=deadline_mono,
            busy_cap_ms=busy_cap_ms,
        )
    except sqlite3.DatabaseError as pexc:
        resolved_store = _resolve_store_dir_for_conn(c, store_dir)
        if resolved_store is None:
            raise
        logger.warning(
            "Persisting durable account_error intake after journal write failure "
            "(source=%s, batch_id=%s, err=%s): %s",
            schedule_source,
            batch_id,
            eff_error_class,
            pexc,
        )
        persist_pending_account_intake(
            resolved_store,
            kind="account_error",
            source="api_review" if (schedule_source == "api_review" or request_id) else "consumer",
            batch_id=batch_id,
            call_seq=eff_seq,
            outcome_at=now_ms,
            attempt_ids=attempt_ids,
            error_class=eff_error_class,
            last_error=last_error[:500],
            retry_at=retry_at,
            connectivity_proved=connectivity_proved,
            request_id=request_id,
            jobs=jobs,
            uncalled_siblings=uncalled_siblings,
            deadline_mono=(intake_deadline_mono if intake_deadline_mono is not None else deadline_mono),
            register_inflight=True,
        )
        if outcome_durable_out is not None:
            outcome_durable_out.append(True)
        return eff_error_class, retry_at

    if outcome_durable_out is not None:
        outcome_durable_out.append(True)

    try:
        do_finalize(
            c,
            error_class=eff_error_class,
            last_error=last_error[:500],
            jobs=jobs,
            attempt_ids=list(attempt_ids) + sib_att_ids,
            retry_at=retry_at,
            now_ms=now_ms,
            schedule_source=schedule_source,
            uncalled_siblings=uncalled_siblings,
            connectivity_proved=connectivity_proved,
            deadline_mono=deadline_mono,
            busy_cap_ms=busy_cap_ms,
        )
    except sqlite3.DatabaseError as fexc:
        if not allow_finalize_db_fallback:
            raise
        logger.warning(
            "Account finalize write failed after journal COMMIT; leaving outcome recoverable on next lock acquisition "
            "(source=%s, batch_id=%s, err=%s): %s",
            schedule_source,
            batch_id,
            eff_error_class,
            fexc,
        )
    return eff_error_class, retry_at


def attach_attempt_response_path(
    c: sqlite3.Connection,
    attempt_ids: Sequence[int],
    *,
    response_path: str,
    store_dir: str | os.PathLike[str],
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
) -> int:
    """Attach a canonical confined llm_responses/ path after verifying the artifact exists under the write boundary."""
    if not attempt_ids or not response_path:
        return 0
    canonical = canonical_confined_relpath(response_path)
    updated = 0
    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_cap_ms):
        if (
            stat_confined_file(
                store_dir,
                "llm_responses",
                canonical,
                deadline_mono=deadline_mono,
            )
            is None
        ):
            raise FileNotFoundError(
                f"Response artifact disappeared before attachment: {canonical!r}"
            )
        for att_id in attempt_ids:
            cur = c.execute(
                "UPDATE llm_attempts SET response_path = ? WHERE attempt_id = ?",
                (canonical, int(att_id)),
            )
            updated += int(cur.rowcount or 0)
    return updated


def record_consumer_attempts(
    c: sqlite3.Connection,
    *,
    jobs: Sequence[ClaimedJob],
    batch_id: str,
    now_ms: int | None = None,
    now_ms_fn: Callable[[], int] | None = None,
    fenced_jobs: Sequence[ClaimedJob] | None = None,
    safety_deadline_ms: int | None = None,
    busy_retry_seconds: float = 2.0,
    sqlite_timeout_seconds: float = 5.0,
    session_token: str | None = None,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> dict[int, int]:
    """Persist pre-call llm_attempts rows fenced by ownership and safety deadline under BEGIN IMMEDIATE."""
    if not jobs:
        return {}
    if not batch_id or not batch_id.strip():
        raise ValueError("batch_id must be non-empty")

    check_jobs = list(fenced_jobs) if fenced_jobs is not None else []
    pair_params: list[object] = []
    values_sql = ", ".join("(?, ?)" for _ in check_jobs)
    for fj in check_jobs:
        pair_params.extend([int(fj.job_id), int(fj.lease_token)])
    check_worker = check_jobs[0].worker_id if check_jobs else jobs[0].worker_id

    if safety_deadline_ms is None and not check_jobs:
        with write_tx(c, deadline_mono=deadline_mono, mono_fn=mono_fn):
            if session_token is not None:
                _bind_batch_to_session_in_tx(
                    c, session_token=session_token, batch_id=batch_id
                )
            lock_now_ms = _resolve_now_ms(now_ms, now_ms_fn)
            return _insert_consumer_attempt_rows_in_tx(
                c, jobs=jobs, batch_id=batch_id, started_at=lock_now_ms
            )

    prev_busy = int(c.execute("PRAGMA busy_timeout").fetchone()[0])
    try:
        while True:
            pre_now_ms = _resolve_now_ms(now_ms, now_ms_fn)
            clamped_ms = int(float(sqlite_timeout_seconds) * 1000)
            if safety_deadline_ms is not None:
                rem_ms = int(safety_deadline_ms) - pre_now_ms
                if rem_ms <= 0:
                    raise AttemptJournalAbortError(
                        f"Safety deadline expired before journal write lock (rem_ms={rem_ms})"
                    )
                clamped_ms = max(1, min(clamped_ms, rem_ms))
            if deadline_mono is not None:
                clamped_ms = remaining_budget_ms(deadline_mono, cap_ms=clamped_ms, mono_fn=mono_fn) or 1
            c.execute(f"PRAGMA busy_timeout={max(1, int(clamped_ms))}")

            try:
                c.execute("BEGIN IMMEDIATE")
            except sqlite3.Error as exc:
                if safety_deadline_ms is not None and _is_sqlite_busy_or_locked(exc):
                    after_err_ms = _resolve_now_ms(now_ms, now_ms_fn)
                    rem_after = int(safety_deadline_ms) - after_err_ms
                    if deadline_mono is not None:
                        rem_mono_ms = int((deadline_mono - mono_fn()) * 1000.0)
                        if rem_mono_ms <= 0:
                            raise
                        rem_after = min(rem_after, rem_mono_ms)
                    if rem_after <= 0:
                        raise AttemptJournalAbortError(
                            f"Safety deadline expired waiting for journal write lock ({exc})"
                        ) from exc
                    time.sleep(min(float(busy_retry_seconds), max(0.0, rem_after / 1000.0)))
                    continue
                raise

            try:
                lock_now_ms = _resolve_now_ms(now_ms, now_ms_fn)
                if safety_deadline_ms is not None and lock_now_ms >= int(safety_deadline_ms):
                    c.execute("ROLLBACK")
                    raise AttemptJournalAbortError(
                        f"Journal write lock acquired at lock_now_ms={lock_now_ms} >= safety_deadline_ms={safety_deadline_ms}"
                    )

                if check_jobs:
                    matched_row = c.execute(
                        f"""WITH claimed(job_id, lease_token) AS (VALUES {values_sql})
                            SELECT COUNT(*) FROM analysis_jobs aj
                            WHERE aj.status = 'PROCESSING'
                              AND aj.worker_id = ?
                              AND aj.lease_until >= ?
                              AND EXISTS (
                                  SELECT 1 FROM claimed cl
                                  WHERE cl.job_id = aj.job_id
                                    AND cl.lease_token = aj.lease_token
                              )""",
                        (*pair_params, check_worker, lock_now_ms),
                    ).fetchone()
                    matched = int(matched_row[0]) if matched_row is not None else 0
                    if matched != len(check_jobs):
                        c.execute("ROLLBACK")
                        raise AttemptJournalAbortError(
                            f"Journal fencing mismatch: {matched} of {len(check_jobs)} active jobs valid"
                        )

                if session_token is not None:
                    _bind_batch_to_session_in_tx(
                        c, session_token=session_token, batch_id=batch_id
                    )
                attempt_map = _insert_consumer_attempt_rows_in_tx(
                    c, jobs=jobs, batch_id=batch_id, started_at=lock_now_ms, fenced_jobs=check_jobs
                )
                if deadline_mono is not None:
                    apply_busy_timeout(
                        c,
                        deadline_mono,
                        cap_ms=int(float(sqlite_timeout_seconds) * 1000),
                        mono_fn=mono_fn,
                    )
                c.execute("COMMIT")
                return attempt_map
            except AttemptJournalAbortError:
                raise
            except Exception:
                try:
                    if c.in_transaction:
                        c.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
    finally:
        try:
            c.execute(f"PRAGMA busy_timeout={prev_busy}")
        except sqlite3.Error:
            pass


def complete_job(
    c: sqlite3.Connection,
    job: ClaimedJob,
    *,
    attempt_id: int,
    input_hash: str,
    prompt_version: str,
    decision: str,
    relevance: int | None,
    payload_json: str,
    now_ms: int | None = None,
    now_ms_fn: Callable[[], int] | None = None,
) -> CompleteResult:
    """Atomically finalize a job only when PROCESSING lease, latest_version, and open attempt fence hold."""
    if attempt_id is None or isinstance(attempt_id, bool) or int(attempt_id) <= 0:
        raise ValueError("complete_job() requires a valid positive integer attempt_id")
    att_id = int(attempt_id)

    with write_tx(c):
        lock_now_ms = _resolve_now_ms(now_ms, now_ms_fn)

        cur_sup = c.execute(
            """UPDATE analysis_jobs
               SET status = 'SUPERSEDED',
                   last_error = 'version_superseded',
                   error_class = 'version_superseded',
                   lease_until = NULL,
                   lease_token = lease_token + 1,
                   worker_id = NULL,
                   next_retry_at = NULL
               WHERE job_id = ?
                 AND status = 'PROCESSING'
                 AND worker_id = ?
                 AND lease_token = ?
                 AND lease_until >= ?
                 AND version < (
                     SELECT p.latest_version
                     FROM papers p
                     WHERE p.arxiv_id = analysis_jobs.arxiv_id
                 )""",
            (job.job_id, job.worker_id, job.lease_token, lock_now_ms),
        )
        if int(cur_sup.rowcount or 0) == 1:
            return CompleteResult(committed=False, superseded=True)

        cur_ok = c.execute(
            """UPDATE analysis_jobs
               SET status = 'SUCCEEDED',
                   completed_at = ?,
                   lease_until = NULL,
                   worker_id = NULL,
                   last_error = NULL,
                   error_class = NULL
               WHERE job_id = ?
                 AND status = 'PROCESSING'
                 AND worker_id = ?
                 AND lease_token = ?
                 AND lease_until >= ?
                 AND version = (
                     SELECT p.latest_version
                     FROM papers p
                     WHERE p.arxiv_id = analysis_jobs.arxiv_id
                 )""",
            (lock_now_ms, job.job_id, job.worker_id, job.lease_token, lock_now_ms),
        )
        if int(cur_ok.rowcount or 0) != 1:
            c.execute("ROLLBACK")
            return CompleteResult(committed=False, superseded=False)

        cur_att = c.execute(
            """UPDATE llm_attempts
               SET outcome = 'success',
                   finished_at = ?,
                   outcome_at = ?,
                   consumed_at = ?
               WHERE attempt_id = ?
                 AND job_id = ?
                 AND worker_id = ?
                 AND lease_token = ?
                 AND source = 'consumer'
                 AND outcome IS NULL
                 AND consumed_at IS NULL""",
            (
                lock_now_ms,
                lock_now_ms,
                lock_now_ms,
                att_id,
                job.job_id,
                job.worker_id,
                job.lease_token,
            ),
        )
        if int(cur_att.rowcount or 0) != 1:
            c.execute("ROLLBACK")
            return CompleteResult(committed=False, superseded=False)

        c.execute(
            """INSERT INTO analysis_results (
                   arxiv_id, version, analysis_profile, input_hash, prompt_version,
                   decision, relevance, payload_json, created_at, updated_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT (arxiv_id, version, analysis_profile) DO UPDATE SET
                   input_hash = excluded.input_hash,
                   prompt_version = excluded.prompt_version,
                   decision = excluded.decision,
                   relevance = excluded.relevance,
                   payload_json = excluded.payload_json,
                   updated_at = excluded.updated_at""",
            (
                job.arxiv_id,
                job.version,
                job.analysis_profile,
                input_hash,
                prompt_version,
                decision,
                relevance,
                payload_json,
                lock_now_ms,
                lock_now_ms,
            ),
        )
        c.execute(
            """INSERT INTO publisher_dirty_dates (paper_date, updated_at)
               SELECT p.paper_date, ?
               FROM papers p
               WHERE p.arxiv_id = ?
               ON CONFLICT (paper_date) DO UPDATE SET
                   updated_at = MAX(excluded.updated_at, publisher_dirty_dates.updated_at + 1)""",
            (lock_now_ms, job.arxiv_id),
        )
        return CompleteResult(committed=True, superseded=False)


def fail_job(
    c: sqlite3.Connection,
    job: ClaimedJob,
    *,
    error_class: str,
    last_error: str,
    attempt_id: int | None = None,
    next_retry_at: int | None = None,
    now_ms: int | None = None,
    now_ms_fn: Callable[[], int] | None = None,
    retry_delay_ms: int | None = None,
    connectivity_proved: bool | None = None,
) -> str | None:
    """Fail or schedule retry on a job while enforcing lease, version, and optional attempt fencing."""
    if error_class in FORBIDDEN_GENERIC_FAIL_CLASSES:
        raise AssertionError(
            f"fail_job() forbidden for special error_class={error_class!r}"
        )
    att_id: int | None = None
    if attempt_id is not None:
        if isinstance(attempt_id, bool) or int(attempt_id) <= 0:
            raise ValueError("fail_job() attempt_id must be a positive integer when provided")
        att_id = int(attempt_id)

    with write_tx(c):
        lock_now_ms = _resolve_now_ms(now_ms, now_ms_fn)

        sup_row = c.execute(
            """UPDATE analysis_jobs
               SET status = 'SUPERSEDED',
                   last_error = 'version_superseded',
                   error_class = 'version_superseded',
                   lease_until = NULL,
                   lease_token = lease_token + 1,
                   worker_id = NULL,
                   next_retry_at = NULL
               WHERE job_id = ?
                 AND status = 'PROCESSING'
                 AND worker_id = ?
                 AND lease_token = ?
                 AND lease_until >= ?
                 AND version < (
                     SELECT p.latest_version
                     FROM papers p
                     WHERE p.arxiv_id = analysis_jobs.arxiv_id
                 )
               RETURNING status""",
            (job.job_id, job.worker_id, job.lease_token, lock_now_ms),
        ).fetchone()
        if sup_row is not None:
            if att_id is not None:
                c.execute(
                    """UPDATE llm_attempts
                       SET outcome = 'version_superseded',
                           error_class = 'version_superseded',
                           finished_at = ?,
                           outcome_at = ?,
                           consumed_at = ?
                       WHERE attempt_id = ?
                         AND job_id = ?
                         AND worker_id = ?
                         AND lease_token = ?
                         AND source = 'consumer'
                         AND outcome IS NULL
                         AND consumed_at IS NULL""",
                    (
                        lock_now_ms,
                        lock_now_ms,
                        lock_now_ms,
                        att_id,
                        job.job_id,
                        job.worker_id,
                        job.lease_token,
                    ),
                )
            return str(sup_row["status"])

        if next_retry_at is not None:
            effective_retry_at = int(next_retry_at)
        elif retry_delay_ms is not None:
            effective_retry_at = lock_now_ms + int(retry_delay_ms)
        else:
            effective_retry_at = lock_now_ms

        row = c.execute(
            """UPDATE analysis_jobs
               SET status = CASE
                       WHEN ? IN ('paper_context_limit', 'paper_output_limit', 'invalid_input') THEN 'FAILED'
                       WHEN attempt_count >= max_attempts THEN 'FAILED'
                       ELSE 'RETRY_WAIT'
                   END,
                   last_error = ?,
                   error_class = ?,
                   lease_until = NULL,
                   worker_id = NULL,
                   next_retry_at = CASE
                       WHEN ? IN ('paper_context_limit', 'paper_output_limit', 'invalid_input') THEN NULL
                       WHEN attempt_count >= max_attempts THEN NULL
                       ELSE ?
                   END
               WHERE job_id = ?
                 AND status = 'PROCESSING'
                 AND worker_id = ?
                 AND lease_token = ?
                 AND lease_until >= ?
                 AND version = (
                     SELECT p.latest_version
                     FROM papers p
                     WHERE p.arxiv_id = analysis_jobs.arxiv_id
                 )
               RETURNING status""",
            (
                error_class,
                last_error,
                error_class,
                error_class,
                effective_retry_at,
                job.job_id,
                job.worker_id,
                job.lease_token,
                lock_now_ms,
            ),
        ).fetchone()
        if row is None:
            return None
        if att_id is not None:
            cur_att = c.execute(
                """UPDATE llm_attempts
                   SET outcome = ?,
                       error_class = ?,
                       finished_at = ?,
                       outcome_at = ?,
                       consumed_at = ?
                   WHERE attempt_id = ?
                     AND job_id = ?
                     AND worker_id = ?
                     AND lease_token = ?
                     AND source = 'consumer'
                     AND outcome IS NULL
                     AND consumed_at IS NULL""",
                (
                    error_class,
                    error_class,
                    lock_now_ms,
                    lock_now_ms,
                    lock_now_ms,
                    att_id,
                    job.job_id,
                    job.worker_id,
                    job.lease_token,
                ),
            )
            if int(cur_att.rowcount or 0) != 1:
                c.execute("ROLLBACK")
                return None
        return str(row["status"])
