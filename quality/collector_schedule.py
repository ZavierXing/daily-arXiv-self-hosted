"""Per-family collector selection persistence and stable displayed paging."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from typing import Any, Iterator, Mapping, Sequence

from publisher.selection import (
    SelectionContext,
    iter_displayed_records,
    iter_pre_gate_evidence_records,
)
from quality.targets import (
    MAX_TARGET_SET_SIZE,
    TARGET_MODES,
    TARGET_POLICIES,
    TARGET_POLICY_DISPLAYED,
    TARGET_POLICY_PRE_GATE,
    TargetRequest,
    TargetSet,
    TargetSetError,
    _normalize_explicit_targets,
    build_displayed_target_set,
    build_pre_gate_target_set,
    persist_target_set,
)
from quality.worker_state import WORKER_NAMESPACE, WORK_STATUS_TERMINAL
from storage.db import read_tx, write_tx
from storage.schema import dumps_json_strict, is_valid_date_str, parse_json_strict

COLLECTOR_NAMESPACE = "quality_collector_v1"
FAMILY_STATE_VERSION = 1
RUN_FAMILY_VERSION = 1
DEFAULT_FRESH_SHARE = 50
MAX_ACTIVE_FAMILY_RUNS = 8
_FAMILY_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_RUN_ID_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


class CollectorScheduleError(ValueError):
    """Invalid or corrupt per-family collector scheduling state."""


@dataclass(frozen=True)
class FamilySelection:
    family: str
    selector: dict[str, Any]
    selector_id: str
    state: dict[str, Any] | None


def _state_key(family: str) -> str:
    return f"{COLLECTOR_NAMESPACE}:family:{family}:state"


def _run_family_key(run_id: str) -> str:
    return f"{COLLECTOR_NAMESPACE}:run:{run_id}:family"


def _validate_family(family: Any) -> str:
    if not isinstance(family, str) or _FAMILY_RE.match(family) is None:
        raise CollectorScheduleError("invalid collector run family")
    return family


def _validate_run_id(run_id: Any) -> str:
    if not isinstance(run_id, str) or _RUN_ID_RE.match(run_id) is None:
        raise CollectorScheduleError("invalid collector worker run id")
    return run_id


def _selector_from(
    *,
    targets: Sequence[Any] | None,
    paper_date: str | None,
    policy: str = TARGET_POLICY_DISPLAYED,
) -> dict[str, Any]:
    if policy not in TARGET_POLICIES:
        raise TargetSetError(f"invalid target policy: {policy!r}")
    if paper_date is not None:
        if not isinstance(paper_date, str) or not is_valid_date_str(paper_date):
            raise TargetSetError(f"invalid paper_date: {paper_date!r}")
        if targets is not None:
            raise TargetSetError("paper_date is only valid for the displayed selector")
    if targets is not None:
        if policy != TARGET_POLICY_DISPLAYED:
            raise TargetSetError(
                "policy is only valid when explicit targets are not supplied"
            )
        requests = _normalize_explicit_targets(
            targets, max_targets=MAX_TARGET_SET_SIZE
        )
        return {
            "mode": "explicit",
            "paper_date": None,
            "targets": [
                [request.arxiv_id, request.version] for request in requests
            ],
        }
    return {
        "mode": policy,
        "paper_date": paper_date,
        "targets": None,
    }


def _selector_id(selector: Mapping[str, Any]) -> str:
    canonical = json.dumps(
        dict(selector), sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()[:32]


def _validate_family_state(raw: Any, family: str) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise CollectorScheduleError("corrupt collector family state")
    expected = {
        "format_version",
        "family",
        "selector",
        "selector_id",
        "cursor",
        "has_more",
        "updated_at_ms",
    }
    if set(raw.keys()) != expected:
        raise CollectorScheduleError("corrupt collector family state")
    if raw.get("format_version") != FAMILY_STATE_VERSION or raw.get("family") != family:
        raise CollectorScheduleError("corrupt collector family state")
    selector = raw.get("selector")
    if not isinstance(selector, Mapping):
        raise CollectorScheduleError("corrupt collector selector")
    if set(selector.keys()) != {"mode", "paper_date", "targets"}:
        raise CollectorScheduleError("corrupt collector selector")
    mode = selector.get("mode")
    if mode not in TARGET_MODES:
        raise CollectorScheduleError("corrupt collector selector mode")
    paper_date = selector.get("paper_date")
    targets = selector.get("targets")
    if mode in ("displayed", "pre_gate"):
        if targets is not None:
            raise CollectorScheduleError(f"corrupt {mode} selector")
        if paper_date is not None and (
            not isinstance(paper_date, str) or not is_valid_date_str(paper_date)
        ):
            raise CollectorScheduleError(f"corrupt {mode} selector date")
    else:
        if paper_date is not None or not isinstance(targets, list) or not targets:
            raise CollectorScheduleError("corrupt explicit selector")
        normalized: list[list[Any]] = []
        for item in targets:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or (
                    item[1] is not None
                    and (
                        isinstance(item[1], bool)
                        or not isinstance(item[1], int)
                        or item[1] < 0
                    )
                )
            ):
                raise CollectorScheduleError("corrupt explicit selector target")
            normalized.append([item[0], item[1]])
        targets = normalized
    if raw.get("selector_id") != _selector_id(selector):
        raise CollectorScheduleError("collector selector identity mismatch")
    cursor = raw.get("cursor")
    if cursor is not None:
        if (
            not isinstance(cursor, list)
            or len(cursor) != 3
            or not isinstance(cursor[0], str)
            or not is_valid_date_str(cursor[0])
            or not isinstance(cursor[2], str)
            or cursor[2] == ""
        ):
            raise CollectorScheduleError("corrupt collector cursor")
        rel = cursor[1]
        if rel is not None and (
            isinstance(rel, bool)
            or not isinstance(rel, (int, float))
            or not math.isfinite(float(rel))
        ):
            raise CollectorScheduleError("corrupt collector cursor relevance")
    has_more = raw.get("has_more")
    if not isinstance(has_more, bool):
        raise CollectorScheduleError("corrupt collector family state")
    updated = raw.get("updated_at_ms")
    if isinstance(updated, bool) or not isinstance(updated, int) or updated < 0:
        raise CollectorScheduleError("corrupt collector family state")
    return {
        "format_version": FAMILY_STATE_VERSION,
        "family": family,
        "selector": {
            "mode": mode,
            "paper_date": paper_date,
            "targets": targets,
        },
        "selector_id": str(raw["selector_id"]),
        "cursor": list(cursor) if cursor is not None else None,
        "has_more": has_more,
        "updated_at_ms": int(updated),
    }


def load_family_state(conn: sqlite3.Connection, family: str) -> dict[str, Any] | None:
    family = _validate_family(family)
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (_state_key(family),)
    ).fetchone()
    if row is None:
        return None
    try:
        parsed = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise CollectorScheduleError("corrupt collector family state") from exc
    return _validate_family_state(parsed, family)


@contextmanager
def _write_scope(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    with write_tx(conn):
        yield conn


def save_family_state(
    conn: sqlite3.Connection, family: str, state: Mapping[str, Any]
) -> dict[str, Any]:
    family = _validate_family(family)
    validated = _validate_family_state(dict(state), family)
    with _write_scope(conn):
        conn.execute(
            """INSERT INTO schema_meta(key, value) VALUES (?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (_state_key(family), dumps_json_strict(validated)),
        )
    return validated


def build_family_selection(
    conn: sqlite3.Connection,
    family: str,
    *,
    targets: Sequence[Any] | None = None,
    paper_date: str | None = None,
    now_ms: int,
    force_displayed: bool = False,
    policy: str | None = None,
    force_policy: str | None = None,
) -> FamilySelection:
    family = _validate_family(family)
    state = load_family_state(conn, family)
    if force_displayed:
        selector = _selector_from(
            targets=None,
            paper_date=None if paper_date is None else paper_date,
            policy=TARGET_POLICY_DISPLAYED,
        )
    elif force_policy is not None:
        if force_policy not in TARGET_POLICIES:
            raise TargetSetError(f"invalid target policy: {force_policy!r}")
        selector = _selector_from(
            targets=None, paper_date=paper_date, policy=force_policy
        )
    elif targets is not None or paper_date is not None or policy is not None:
        selector = _selector_from(
            targets=targets,
            paper_date=paper_date,
            policy=policy if policy is not None else TARGET_POLICY_DISPLAYED,
        )
    elif state is not None:
        selector = dict(state["selector"])
    else:
        selector = _selector_from(
            targets=None, paper_date=None, policy=TARGET_POLICY_DISPLAYED
        )
    selector_id = _selector_id(selector)
    return FamilySelection(
        family=family,
        selector=selector,
        selector_id=selector_id,
        state=state,
    )


def save_selection_progress(
    conn: sqlite3.Connection,
    *,
    family: str,
    selector: Mapping[str, Any],
    selector_id: str,
    cursor: list[Any] | None,
    has_more: bool,
    now_ms: int,
) -> dict[str, Any]:
    state = {
        "format_version": FAMILY_STATE_VERSION,
        "family": family,
        "selector": dict(selector),
        "selector_id": selector_id,
        "cursor": cursor,
        "has_more": bool(has_more),
        "updated_at_ms": int(now_ms),
    }
    return save_family_state(conn, family, state)


def record_run_family(
    conn: sqlite3.Connection, run_id: str, family: str, selector_id: str
) -> None:
    run_id = _validate_run_id(run_id)
    family = _validate_family(family)
    if not isinstance(selector_id, str) or not selector_id:
        raise CollectorScheduleError("invalid collector selector id")
    payload = {
        "format_version": RUN_FAMILY_VERSION,
        "family": family,
        "selector_id": selector_id,
    }
    with _write_scope(conn):
        conn.execute(
            """INSERT INTO schema_meta(key, value) VALUES (?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (_run_family_key(run_id), dumps_json_strict(payload)),
        )


def run_family_info(conn: sqlite3.Connection, run_id: str) -> dict[str, str] | None:
    if not isinstance(run_id, str) or _RUN_ID_RE.match(run_id) is None:
        return None
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (_run_family_key(run_id),)
    ).fetchone()
    if row is None:
        return None
    try:
        parsed = parse_json_strict(str(row["value"]))
    except Exception:
        return None
    if not isinstance(parsed, Mapping) or set(parsed.keys()) != {
        "format_version",
        "family",
        "selector_id",
    }:
        return None
    if parsed.get("format_version") != RUN_FAMILY_VERSION:
        return None
    family = parsed.get("family")
    selector_id = parsed.get("selector_id")
    if not isinstance(family, str) or not isinstance(selector_id, str) or not selector_id:
        return None
    return {"family": family, "selector_id": selector_id}


def _run_id_exists(conn: sqlite3.Connection, run_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM schema_meta WHERE key=?",
        (f"{WORKER_NAMESPACE}:run:{run_id}:meta",),
    ).fetchone()
    return row is not None


def next_available_run_id(
    conn: sqlite3.Connection, base: str, now_ms: int
) -> str:
    base = _validate_run_id(base)
    stamp = max(0, int(now_ms))
    root = base if len(base) <= 100 else base[:100]
    for suffix in range(1000):
        candidate = (
            f"{root}-{stamp}"
            if suffix == 0
            else f"{root}-{stamp}-{suffix}"
        )
        if not _run_id_exists(conn, candidate):
            return candidate
    raise CollectorScheduleError("unable to allocate a unique worker run id")


def family_unfinished_runs(
    conn: sqlite3.Connection,
    *,
    family: str,
    selector_id: str,
) -> list[Any]:
    """Return bounded resumable worker states for one family/selector."""
    prefix = f"{WORKER_NAMESPACE}:run:"
    rows = conn.execute(
        """SELECT key FROM schema_meta
           WHERE substr(key, 1, ?) = ? AND key LIKE '%:meta'
           ORDER BY key ASC""",
        (len(prefix), prefix),
    ).fetchall()
    from quality.worker import inspect_worker_run

    found: list[tuple[int, Any]] = []
    for row in rows:
        key = str(row["key"])
        run_id = key[len(prefix) : -len(":meta")]
        if not run_id:
            continue
        info = run_family_info(conn, run_id)
        if (
            info is None
            or info["family"] != family
            or info["selector_id"] != selector_id
        ):
            continue
        try:
            state = inspect_worker_run(conn, run_id)
        except Exception:
            continue
        if state.retired or state.successor_run_id is not None:
            continue
        if not any(item.status != WORK_STATUS_TERMINAL for item in state.items):
            continue
        found.append((int(state.created_at_ms), state))
    found.sort(key=lambda item: (item[0], item[1].run_id))
    return [state for _created, state in found[:MAX_ACTIVE_FAMILY_RUNS]]


def _relation_key(row: Mapping[str, Any]) -> tuple[str, tuple[int, float], str]:
    date_text = str(row.get("paper_date") or "")
    raw_relevance = row.get("relevance")
    try:
        value = float(raw_relevance)
    except (TypeError, ValueError):
        value = float("nan")
    if not math.isfinite(value):
        relevance_key = (1, 0.0)
    else:
        relevance_key = (0, -value)
    return (date_text, relevance_key, str(row.get("arxiv_id") or ""))


def _cursor_key(cursor: Any) -> tuple[str, tuple[int, float], str] | None:
    if cursor is None:
        return None
    return _relation_key(
        {
            "paper_date": cursor[0],
            "relevance": cursor[1],
            "arxiv_id": cursor[2],
        }
    )


def page_displayed_targets(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    cursor: list[Any] | None,
    limit: int,
    paper_date: str | None,
) -> tuple[TargetSet, list[Any] | None, bool]:
    """Page the shared displayed iterator in stable order without all-retained."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise CollectorScheduleError("displayed page limit must be positive")
    if limit > MAX_TARGET_SET_SIZE:
        limit = MAX_TARGET_SET_SIZE
    before = _cursor_key(cursor)
    selected: list[dict[str, Any]] = []
    has_more = False
    read_ctx = nullcontext() if conn.in_transaction else read_tx(conn)
    with read_ctx:
        for row in iter_displayed_records(
            conn, context, paper_date=paper_date
        ):
            key = _relation_key(row)
            if before is not None and key <= before:
                continue
            if len(selected) >= limit:
                has_more = True
                break
            selected.append(dict(row))
    built = build_displayed_target_set(selected)
    persisted = persist_target_set(
        conn, built, max_targets=MAX_TARGET_SET_SIZE
    )
    if selected:
        last = selected[-1]
        new_cursor = [
            str(last.get("paper_date") or ""),
            (
                float(last["relevance"])
                if isinstance(last.get("relevance"), (int, float))
                and not isinstance(last.get("relevance"), bool)
                and math.isfinite(float(last["relevance"]))
                else None
            ),
            str(last.get("arxiv_id") or ""),
        ]
    else:
        new_cursor = list(cursor) if cursor is not None else None
    return persisted, new_cursor, has_more


def page_pre_gate_targets(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    cursor: list[Any] | None,
    limit: int,
    paper_date: str | None,
) -> tuple[TargetSet, list[Any] | None, bool]:
    """Page the pre-gate retained-paper iterator in stable date/id order."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise CollectorScheduleError("pre_gate page limit must be positive")
    if limit > MAX_TARGET_SET_SIZE:
        limit = MAX_TARGET_SET_SIZE
    before = _cursor_key(cursor)
    selected: list[dict[str, Any]] = []
    has_more = False
    read_ctx = nullcontext() if conn.in_transaction else read_tx(conn)
    with read_ctx:
        for row in iter_pre_gate_evidence_records(
            conn, context, paper_date=paper_date
        ):
            key = _relation_key(row)
            if before is not None and key <= before:
                continue
            if len(selected) >= limit:
                has_more = True
                break
            selected.append(dict(row))
    built = build_pre_gate_target_set(selected)
    persisted = persist_target_set(
        conn, built, max_targets=MAX_TARGET_SET_SIZE
    )
    if selected:
        last = selected[-1]
        new_cursor = [
            str(last.get("paper_date") or ""),
            None,
            str(last.get("arxiv_id") or ""),
        ]
    else:
        new_cursor = list(cursor) if cursor is not None else None
    return persisted, new_cursor, has_more


def explicit_target_set_from_selector(
    conn: sqlite3.Connection, selector: Mapping[str, Any]
) -> list[Any]:
    targets = selector.get("targets")
    if not isinstance(targets, list):
        raise CollectorScheduleError("corrupt explicit selector")
    return [
        (TargetRequest(str(item[0]), item[1]))
        for item in targets
    ]


__all__ = [
    "COLLECTOR_NAMESPACE",
    "CollectorScheduleError",
    "DEFAULT_FRESH_SHARE",
    "FamilySelection",
    "build_family_selection",
    "explicit_target_set_from_selector",
    "family_unfinished_runs",
    "load_family_state",
    "next_available_run_id",
    "page_displayed_targets",
    "page_pre_gate_targets",
    "record_run_family",
    "run_family_info",
    "save_family_state",
    "save_selection_progress",
]
