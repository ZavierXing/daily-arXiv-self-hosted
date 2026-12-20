"""Per-date publication selection fingerprint persistence and computation."""

from __future__ import annotations

import hashlib
import sqlite3
from contextlib import nullcontext
from typing import Iterable, Mapping

from publisher.curated import (
    CuratedPublicationContext,
    _load_curated_evidence_cutoffs,
    curated_effective_cutoff_ms,
    curated_fingerprint_for_rows,
    select_curated_records,
)
from publisher.selection import SelectionContext, select_displayed_records
from storage.db import read_tx
from storage.schema import dumps_json_strict, is_valid_date_str, parse_json_strict

SUMMARY_SELECTION_KEY = "quality_manifest_selection_fingerprint_v1"


def _error(message: str) -> Exception:
    from publisher.publisher import PublisherError

    return PublisherError(message)


def _load_selection_fingerprints(c: sqlite3.Connection) -> dict[str, str]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (SUMMARY_SELECTION_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise _error("corrupt summary selection metadata") from exc
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "dates"}
        or payload.get("version") != 1
        or not isinstance(payload.get("dates"), dict)
    ):
        raise _error("corrupt summary selection metadata")
    result: dict[str, str] = {}
    for date_str, fingerprint in payload["dates"].items():
        if (
            not isinstance(date_str, str)
            or not is_valid_date_str(date_str)
            or not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or any(ch not in "0123456789abcdef" for ch in fingerprint)
        ):
            raise _error("corrupt summary selection metadata")
        result[date_str] = fingerprint
    return result


def _save_selection_fingerprints_if_changed(
    c: sqlite3.Connection,
    fingerprints: Mapping[str, str],
    dates: Iterable[str],
) -> None:
    existing = _load_selection_fingerprints(c)
    next_map = {
        str(date_str): str(fingerprints[date_str])
        for date_str in sorted(set(dates))
        if date_str in fingerprints
    }
    if next_map == existing:
        return
    payload = {"version": 1, "dates": next_map}
    c.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (SUMMARY_SELECTION_KEY, dumps_json_strict(payload)),
    )


def selection_fingerprint_state(
    c: sqlite3.Connection,
    selection_context: SelectionContext,
    dates: Iterable[str],
    *,
    curated_context: CuratedPublicationContext | None = None,
    as_of_ms: int | None = None,
    compute: bool = True,
) -> tuple[dict[str, str], set[str]]:
    if not compute:
        return {}, set()
    stored = _load_selection_fingerprints(c)
    fingerprints = _compute_selection_fingerprints(
        c,
        selection_context,
        dates,
        curated_context=curated_context,
        as_of_ms=as_of_ms,
    )
    changed = {
        date_str
        for date_str, fingerprint in fingerprints.items()
        if date_str in stored and stored[date_str] != fingerprint
    }
    return fingerprints, changed


def _compute_selection_fingerprints(
    c: sqlite3.Connection,
    selection_context: SelectionContext,
    dates: Iterable[str],
    *,
    curated_context: CuratedPublicationContext | None = None,
    as_of_ms: int | None = None,
) -> dict[str, str]:
    fingerprints: dict[str, str] = {}
    tx = nullcontext() if c.in_transaction else read_tx(c)
    with tx:
        pinned_cutoffs = (
            _load_curated_evidence_cutoffs(c)
            if curated_context is not None
            else {}
        )
        for date_str in sorted(set(dates)):
            if curated_context is not None:
                if as_of_ms is None:
                    raise _error("curated fingerprint requires as_of_ms")
                effective_cutoff = curated_effective_cutoff_ms(
                    c,
                    date_str,
                    int(as_of_ms),
                    cutoffs=pinned_cutoffs,
                )
                rows = select_curated_records(
                    c,
                    selection_context,
                    context=curated_context,
                    as_of_ms=int(as_of_ms),
                    paper_date=date_str,
                    pin_evidence_cutoff=True,
                )
                fingerprints[date_str] = curated_fingerprint_for_rows(
                    rows,
                    selection_context=selection_context,
                    context=curated_context,
                    as_of_ms=effective_cutoff,
                )
            else:
                rows = select_displayed_records(
                    c, selection_context, paper_date=date_str
                )
                payload = dumps_json_strict(rows).encode("utf-8")
                fingerprints[date_str] = hashlib.sha256(payload).hexdigest()
    return fingerprints
