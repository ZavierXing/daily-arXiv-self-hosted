"""Byte-bound plaintext summary provenance stored in namespaced schema_meta rows."""

from __future__ import annotations

import hashlib
import sqlite3
from dataclasses import dataclass
from typing import Any, Mapping

from storage.schema import dumps_json_strict, is_valid_date_str, parse_json_strict

SUMMARY_PROVENANCE_KEY = "quality_manifest_summary_provenance_v1"
SUMMARY_PROVENANCE_VERSION = 2
VALID_PROVENANCES = frozenset({"db_published", "preserved_snapshot"})
_HEX = frozenset("0123456789abcdef")


class ProvenanceError(ValueError):
    """Raised when persisted summary provenance metadata is corrupt."""


@dataclass(frozen=True)
class SummaryProvenance:
    provenance: str
    digest: str | None = None
    registered: bool = True


def payload_digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def provenance_exists(conn: sqlite3.Connection) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (SUMMARY_PROVENANCE_KEY,)
        ).fetchone()
        is not None
    )


def _validate_digest(value: Any) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(ch not in _HEX for ch in value)
    ):
        raise ProvenanceError("corrupt summary provenance metadata")
    return value


def load_summary_provenance_records(
    conn: sqlite3.Connection,
) -> dict[str, dict[str, SummaryProvenance]]:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (SUMMARY_PROVENANCE_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise ProvenanceError("corrupt summary provenance metadata") from exc
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "dates"}
        or not isinstance(payload.get("dates"), dict)
    ):
        raise ProvenanceError("corrupt summary provenance metadata")
    version = payload.get("version")
    if version not in (1, SUMMARY_PROVENANCE_VERSION):
        raise ProvenanceError("corrupt summary provenance metadata")
    result: dict[str, dict[str, SummaryProvenance]] = {}
    for date_str, entry in payload["dates"].items():
        if not isinstance(date_str, str) or not is_valid_date_str(date_str):
            raise ProvenanceError("corrupt summary provenance metadata")
        if not isinstance(entry, dict):
            raise ProvenanceError("corrupt summary provenance metadata")
        normalized: dict[str, SummaryProvenance] = {}
        for locale, value in entry.items():
            if locale not in ("English", "Chinese"):
                raise ProvenanceError("corrupt summary provenance metadata")
            if version == 1:
                if not isinstance(value, str) or value not in VALID_PROVENANCES:
                    raise ProvenanceError("corrupt summary provenance metadata")
                normalized[locale] = SummaryProvenance(value, None)
            else:
                if (
                    not isinstance(value, dict)
                    or not {"provenance", "digest"} <= set(value.keys())
                    or not set(value.keys()) <= {"provenance", "digest", "registered"}
                    or not isinstance(value.get("provenance"), str)
                    or value.get("provenance") not in VALID_PROVENANCES
                ):
                    raise ProvenanceError("corrupt summary provenance metadata")
                registered = value.get("registered", True)
                if not isinstance(registered, bool):
                    raise ProvenanceError("corrupt summary provenance metadata")
                normalized[locale] = SummaryProvenance(
                    str(value["provenance"]),
                    _validate_digest(value.get("digest")),
                    registered,
                )
        if normalized:
            result[date_str] = normalized
    return result


def save_summary_provenance_records(
    conn: sqlite3.Connection,
    records: Mapping[str, Mapping[str, SummaryProvenance]],
) -> None:
    payload = {
        "version": SUMMARY_PROVENANCE_VERSION,
        "dates": {
            date_str: {
                locale: {
                    "provenance": record.provenance,
                    "digest": _validate_digest(record.digest),
                    "registered": bool(record.registered),
                }
                for locale, record in sorted(entry.items())
            }
            for date_str, entry in sorted(records.items())
        },
    }
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (SUMMARY_PROVENANCE_KEY, dumps_json_strict(payload)),
    )


__all__ = [
    "SUMMARY_PROVENANCE_KEY",
    "SUMMARY_PROVENANCE_VERSION",
    "ProvenanceError",
    "SummaryProvenance",
    "load_summary_provenance_records",
    "payload_digest",
    "provenance_exists",
    "save_summary_provenance_records",
]
