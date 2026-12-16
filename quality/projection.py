"""Locale-neutral date evidence projection over selected and preserved members."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable, Mapping

from publisher.selection import (
    SelectionContext,
    resolve_selection_context,
    select_displayed_records,
)
from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    ELIGIBILITY_RULE_NAME,
    ELIGIBILITY_RULE_VERSION,
    FreshnessPolicy,
)
from quality.models import (
    MAX_ARXIV_VERSION_DIGITS,
    SEMANTIC_SCHOLAR_SOURCE,
    SQLITE_MAX_INT,
)
from quality.snapshot import (
    _read_snapshot,
    project_paper_evidence_snapshot,
)
from storage.jsonl import iter_jsonl_file_lines
from storage.schema import (
    is_valid_arxiv_id,
    is_valid_date_str,
    parse_json_strict,
)

DATE_EVIDENCE_SCHEMA_VERSION = 1
_MANAGED_LOCALE_RE = re.compile(
    r"\A(?P<date>\d{4}-\d{2}-\d{2})_AI_enhanced_(?P<locale>English|Chinese)\.jsonl\Z"
)


def _validate_version_number(value: Any) -> int | None:
    """Return a bounded non-negative version integer, or None when invalid."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value < 0 or value > SQLITE_MAX_INT:
            return None
        if len(str(value)) > MAX_ARXIV_VERSION_DIGITS:
            return None
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if re.fullmatch(r"v?[0-9]+", stripped) is None:
            return None
        digits = stripped[1:] if stripped.startswith("v") else stripped
        if not digits or len(digits) > MAX_ARXIV_VERSION_DIGITS:
            return None
        parsed = int(digits)
        if parsed < 0 or parsed > SQLITE_MAX_INT:
            return None
        return parsed
    return None


def _split_bounded_arxiv_identifier(
    raw_id: Any,
) -> tuple[str | None, int | None, str | None]:
    """Extract a base id and bounded optional version suffix without huge int conversion."""
    if not isinstance(raw_id, str):
        return None, None, "invalid_identity"
    text = raw_id.strip()
    if text.startswith("http://") or text.startswith("https://"):
        text = text.rstrip("/").rsplit("/", 1)[-1]
    if not text:
        return None, None, "invalid_identity"
    match = re.match(r"\A(?P<base>.+?)v(?P<digit>[0-9]+)\Z", text)
    if match is not None:
        base = match.group("base")
        digits = match.group("digit")
        if len(digits) > MAX_ARXIV_VERSION_DIGITS:
            return base, None, "invalid_explicit_version"
        parsed = int(digits)
        if parsed < 0 or parsed > SQLITE_MAX_INT:
            return base, None, "invalid_explicit_version"
        return base, parsed, None
    return text, None, None


def _decode_identity_fields(
    raw_id: Any,
    supplied_versions: list[Any],
) -> tuple[str | None, int | None, str | None]:
    """One bounded decoder for file rows and explicit resolver calls."""
    base, explicit, reason = _split_bounded_arxiv_identifier(raw_id)
    if base is None or not is_valid_arxiv_id(base):
        return None, None, "invalid_identity"
    if reason is not None:
        return base, None, reason
    for raw_value in supplied_versions:
        if raw_value is None:
            continue
        parsed = _validate_version_number(raw_value)
        if parsed is None:
            return base, None, "invalid_explicit_version"
        if explicit is not None and explicit != parsed:
            return base, None, "conflicting_version_identity"
        explicit = parsed
    return base, explicit, None


def date_evidence_version_key(arxiv_id: str, version: int) -> str:
    """Return the canonical exact identity key used for version evidence."""
    base, _parsed_version, _has_version = _split_bounded_arxiv_identifier(
        str(arxiv_id)
    )
    if base is None or not is_valid_arxiv_id(base):
        raise ValueError(f"Invalid arXiv identifier: {arxiv_id!r}")
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise ValueError(f"version must be a non-negative integer, got {version!r}")
    if version > SQLITE_MAX_INT or len(str(version)) > MAX_ARXIV_VERSION_DIGITS:
        raise ValueError(f"version must be a bounded non-negative integer, got {version!r}")
    return f"{base}@{version}"


def _validate_now_ms(now_ms: int | None) -> int:
    if now_ms is None:
        return int(time.time() * 1000)
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        raise ValueError(f"now_ms must be a non-negative integer, got {now_ms!r}")
    return int(now_ms)


def _infer_locale(path: Path) -> str:
    match = _MANAGED_LOCALE_RE.match(path.name)
    if match is not None:
        return match.group("locale")
    return "Preserved"


def _normalize_preserved_files(
    *,
    paper_date: str,
    preserved_files: Any,
    data_dir: str | os.PathLike[str] | None,
) -> list[tuple[str, Path]]:
    entries: list[tuple[str, Path]] = []

    def add(locale: str | None, raw_path: Any) -> None:
        if not isinstance(raw_path, (str, os.PathLike)):
            raise ValueError(f"invalid preserved summary path: {raw_path!r}")
        path = Path(raw_path)
        entries.append((locale or _infer_locale(path), path))

    if preserved_files is None:
        if data_dir is not None:
            candidate = (
                Path(data_dir)
                / f"{paper_date}_AI_enhanced_Chinese.jsonl"
            )
            if candidate.is_file():
                add("Chinese", candidate)
        return entries

    if isinstance(preserved_files, Mapping):
        for locale, value in preserved_files.items():
            if isinstance(value, (str, os.PathLike)):
                add(str(locale), value)
            else:
                for item in value:
                    add(str(locale), item)
        return entries

    if isinstance(preserved_files, (str, os.PathLike)):
        add(None, preserved_files)
        return entries
    for item in preserved_files:
        add(None, item)
    return entries


def _decode_preserved_row_identity(
    raw_id: str,
    item: Mapping[str, Any],
) -> tuple[str | None, int | None, str | None]:
    supplied = [
        item.get(field_name)
        for field_name in ("version", "displayed_version", "arxiv_version")
        if field_name in item and item.get(field_name) is not None
    ]
    return _decode_identity_fields(raw_id, supplied)

def _reject_preserved_json_constant(token: str) -> None:
    raise ValueError(f"Non-standard JSON constant {token!r} is forbidden")


def _parse_preserved_json_int(literal: str) -> Any:
    digits = literal[1:] if literal.startswith("-") else literal
    if len(digits) > 64:
        return literal
    return int(literal)


def _parse_preserved_json_line(raw_line: str) -> Any:
    return json.loads(
        raw_line,
        parse_constant=_reject_preserved_json_constant,
        parse_int=_parse_preserved_json_int,
    )


def _parse_preserved_rows(
    locale: str,
    path: Path,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.is_file():
        return rows
    for line_no, raw_line in iter_jsonl_file_lines(path):
        try:
            item = _parse_preserved_json_line(raw_line)
        except Exception:
            continue
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id")
        if not isinstance(raw_id, str) or not raw_id.strip():
            continue
        base_id, explicit_version, conflict_reason = _decode_preserved_row_identity(
            raw_id.strip(), item
        )
        if base_id is None or not is_valid_arxiv_id(base_id):
            continue
        rows.append(
            {
                "locale": locale,
                "file": path.name,
                "line_no": line_no,
                "raw_id": raw_id,
                "arxiv_id": base_id,
                "explicit_version": explicit_version,
                "version_conflict_reason": conflict_reason,
            }
        )
    return rows


def _version_evidence_entry(
    snapshot: Mapping[str, Any],
) -> dict[str, Any]:
    base = str(snapshot["paper_id"])
    version = int(snapshot["version"])
    key = date_evidence_version_key(base, version)
    entry = {
        "key": key,
        "exact_id": f"{base}v{version}",
        "arxiv_id": base,
        "paper_id": base,
        "version": version,
        "scope": "version",
        "rule_version": snapshot["rule_version"],
        "as_of": snapshot["as_of"],
        "recorded_publication": snapshot["recorded_publication"],
        "repositories": snapshot["repositories"],
        "repository_status": snapshot["repository_status"],
    }
    entry["sources"] = {
        "arxiv": snapshot["recorded_publication"],
        "github": snapshot["repository_status"],
    }
    return entry


def project_date_evidence(
    conn: sqlite3.Connection,
    paper_date: str,
    *,
    selection_context: SelectionContext | None = None,
    preserved_files: Any = None,
    preserved_paths: Any = None,
    data_dir: str | os.PathLike[str] | None = None,
    now_ms: int | None = None,
    as_of_ms: int | None = None,
    policy: FreshnessPolicy | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
    displayed_rows: Iterable[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build one locale-neutral evidence payload for a date from one read snapshot.

    Citations are keyed by base paper id. Version-scoped arXiv/GitHub evidence is
    keyed by ``base@version`` and attached to English DB-published rows from the
    shared publisher selector and to preserved rows only on an exact identity.
    """
    if not isinstance(paper_date, str) or not is_valid_date_str(paper_date):
        raise ValueError(f"paper_date must be a valid YYYY-MM-DD date, got {paper_date!r}")
    if now_ms is not None and as_of_ms is not None and now_ms != as_of_ms:
        raise ValueError("provide matching now_ms or as_of_ms, not conflicting values")
    if preserved_files is not None and preserved_paths is not None:
        raise ValueError("provide preserved_files or preserved_paths, not both")
    if preserved_files is None and preserved_paths is not None:
        preserved_files = preserved_paths
    effective_now = _validate_now_ms(now_ms if now_ms is not None else as_of_ms)
    if policy is None:
        from quality.publication_state import resolve_effective_policy

        policy = resolve_effective_policy(conn, None, persist=False)[0]
    context = (
        selection_context
        if selection_context is not None
        else resolve_selection_context()
    )
    normalized_preserved = _normalize_preserved_files(
        paper_date=paper_date,
        preserved_files=preserved_files,
        data_dir=data_dir,
    )
    preserved_rows: list[dict[str, Any]] = []
    for locale, path in normalized_preserved:
        preserved_rows.extend(_parse_preserved_rows(locale, path))

    with _read_snapshot(conn):
        if displayed_rows is None:
            displayed = select_displayed_records(
                conn, context, paper_date=paper_date
            )
        else:
            displayed = [dict(row) for row in displayed_rows]

        bases_in_order: list[str] = []
        seen_bases: set[str] = set()

        def register_base(base: str) -> None:
            if base not in seen_bases:
                seen_bases.add(base)
                bases_in_order.append(base)

        displayed_versions: list[tuple[str, int]] = []
        for row in displayed:
            base = str(row["arxiv_id"])
            version = int(row["version"])
            register_base(base)
            displayed_versions.append((base, version))
        for preserved in preserved_rows:
            register_base(str(preserved["arxiv_id"]))

        retained_bases: dict[str, bool] = {}
        for base in bases_in_order:
            retained_bases[base] = (
                conn.execute(
                    "SELECT 1 FROM papers WHERE arxiv_id=?", (base,)
                ).fetchone()
                is not None
            )

        needed_versions: list[tuple[str, int]] = []
        seen_versions: set[tuple[str, int]] = set()
        for pair in displayed_versions:
            if pair not in seen_versions:
                seen_versions.add(pair)
                needed_versions.append(pair)
        for preserved in preserved_rows:
            explicit_version = preserved["explicit_version"]
            if explicit_version is None:
                continue
            base = str(preserved["arxiv_id"])
            pair = (base, explicit_version)
            if pair in seen_versions:
                continue
            exists = conn.execute(
                """SELECT 1 FROM paper_versions
                   WHERE arxiv_id=? AND version=?""",
                pair,
            ).fetchone()
            if exists is not None:
                seen_versions.add(pair)
                needed_versions.append(pair)

        citations: dict[str, Any] = {}
        versions: dict[str, Any] = {}
        snapshots_by_base: dict[str, dict[str, Any]] = {}
        version_keys_by_base: dict[str, list[str]] = {
            base: [] for base in bases_in_order
        }
        for base in bases_in_order:
            if any(pair[0] == base for pair in needed_versions):
                continue
            snap = project_paper_evidence_snapshot(
                conn,
                arxiv_id=base,
                version=0,
                now_ms=effective_now,
                policy=policy,
                provider=provider,
            )
            snapshots_by_base[base] = snap
            citations[base] = snap["citation_count"]
        for base, version in needed_versions:
            snap = project_paper_evidence_snapshot(
                conn,
                arxiv_id=base,
                version=version,
                now_ms=effective_now,
                policy=policy,
                provider=provider,
            )
            snapshots_by_base.setdefault(base, snap)
            citations.setdefault(base, snap["citation_count"])
            key = date_evidence_version_key(base, version)
            if key not in versions:
                versions[key] = _version_evidence_entry(snap)
                version_keys_by_base[base].append(key)

    # Build deterministic member/locale descriptors in file and display order.
    locale_rows: dict[str, list[dict[str, Any]]] = {}
    member_rows: dict[str, list[dict[str, Any]]] = {
        base: [] for base in bases_in_order
    }

    def make_descriptor(
        *,
        locale: str,
        source: str,
        base: str,
        version: int | None,
        version_unavailable_reason: str | None,
        file_name: str | None = None,
        line_no: int | None = None,
        raw_id: str | None = None,
    ) -> dict[str, Any]:
        citation = citations.get(base)
        version_key = (
            date_evidence_version_key(base, version)
            if version is not None
            else None
        )
        version_entry = (
            versions.get(version_key) if version_key is not None else None
        )
        if version_entry is not None:
            available = True
            reason = None
        else:
            available = False
            reason = version_unavailable_reason or "version_unavailable"
        descriptor: dict[str, Any] = {
            "locale": locale,
            "source": source,
            "arxiv_id": base,
            "id": raw_id if raw_id is not None else base,
            "version": version,
            "displayed_version": version,
            "version_key": version_key if version_entry is not None else None,
            "version_available": available,
            "version_unavailable_reason": reason,
            "citation_key": base,
            "citations": citation,
            "citation_count": citation,
            "version_evidence": version_entry,
        }
        if file_name is not None:
            descriptor["file"] = file_name
        if line_no is not None:
            descriptor["line_no"] = line_no
        return descriptor

    for row in displayed:
        base = str(row["arxiv_id"])
        version = int(row["version"])
        descriptor = make_descriptor(
            locale="English",
            source="db_published",
            base=base,
            version=version,
            version_unavailable_reason=None,
            file_name=f"{paper_date}_AI_enhanced_English.jsonl",
        )
        locale_rows.setdefault("English", []).append(descriptor)
        member_rows[base].append(descriptor)

    for preserved in preserved_rows:
        base = str(preserved["arxiv_id"])
        explicit_version = preserved["explicit_version"]
        conflict_reason = preserved["version_conflict_reason"]
        if conflict_reason is not None:
            unavailable_reason = conflict_reason
        elif explicit_version is None:
            unavailable_reason = "no_explicit_version"
        else:
            key = date_evidence_version_key(base, explicit_version)
            unavailable_reason = (
                None if key in versions else "version_not_retained"
            )
        descriptor = make_descriptor(
            locale=str(preserved["locale"]),
            source="preserved_snapshot",
            base=base,
            version=explicit_version,
            version_unavailable_reason=unavailable_reason,
            file_name=str(preserved["file"]),
            line_no=int(preserved["line_no"]),
            raw_id=str(preserved["raw_id"]),
        )
        locale_rows.setdefault(str(preserved["locale"]), []).append(descriptor)
        member_rows[base].append(descriptor)

    members: dict[str, Any] = {}
    for base in bases_in_order:
        rows_for_base = member_rows[base]
        locales_for_base: dict[str, Any] = {}
        for descriptor in rows_for_base:
            locales_for_base.setdefault(descriptor["locale"], descriptor)
        members[base] = {
            "arxiv_id": base,
            "retained": retained_bases[base],
            "citation_key": base,
            "citations": citations.get(base),
            "citation_count": citations.get(base),
            "version_keys": list(version_keys_by_base.get(base, ())),
            "english": [
                row for row in rows_for_base if row["locale"] == "English"
            ],
            "preserved": [
                row for row in rows_for_base if row["source"] == "preserved_snapshot"
            ],
            "locales": locales_for_base,
            "locale_rows": list(rows_for_base),
        }

    locales: dict[str, dict[str, Any]] = {}
    for locale, rows in locale_rows.items():
        by_base: dict[str, Any] = {}
        for descriptor in rows:
            by_base.setdefault(descriptor["arxiv_id"], descriptor)
        locales[locale] = by_base

    return {
        "schema_version": DATE_EVIDENCE_SCHEMA_VERSION,
        "rule_version": ELIGIBILITY_RULE_VERSION,
        "rule_name": ELIGIBILITY_RULE_NAME,
        "as_of": effective_now,
        "date": paper_date,
        "citations": citations,
        "versions": versions,
        "version_evidence": versions,
        "members": members,
        "locales": locales,
        "locale_rows": locale_rows,
        "displayed_version_keys": [
            date_evidence_version_key(str(row["arxiv_id"]), int(row["version"]))
            for row in displayed
        ],
        "counts": {
            "displayed": len(displayed),
            "preserved_rows": len(preserved_rows),
            "members": len(bases_in_order),
            "citations": len(citations),
            "versions": len(versions),
        },
    }


project_date_evidence_snapshot = project_date_evidence
build_date_evidence_projection = project_date_evidence
build_date_evidence = project_date_evidence


def resolve_member_evidence(
    projection: Mapping[str, Any],
    *,
    arxiv_id: str,
    version: int | None = None,
) -> dict[str, Any]:
    """Resolve paper-scoped citations and exact-version evidence for one member.

    Uses the same bounded identity decoder as preserved-file projection. Invalid
    or conflicting version fields/arguments return an explicit unavailable reason
    while retaining paper-scoped citations.
    """
    supplied_versions = [] if version is None else [version]
    base, explicit, identity_reason = _decode_identity_fields(
        str(arxiv_id), supplied_versions
    )
    if base is None or not is_valid_arxiv_id(base):
        raise ValueError(f"Invalid arXiv identifier: {arxiv_id!r}")
    citations = projection.get("citations", {})
    versions = projection.get("versions", projection.get("version_evidence", {}))
    citation = citations.get(base) if isinstance(citations, Mapping) else None
    if identity_reason is not None:
        return {
            "arxiv_id": base,
            "version": None,
            "citation_key": base,
            "citations": citation,
            "citation_count": citation,
            "version_key": None,
            "version_evidence": None,
            "version_available": False,
            "version_unavailable_reason": identity_reason,
        }
    if explicit is None:
        return {
            "arxiv_id": base,
            "version": None,
            "citation_key": base,
            "citations": citation,
            "citation_count": citation,
            "version_key": None,
            "version_evidence": None,
            "version_available": False,
            "version_unavailable_reason": "no_explicit_version",
        }
    key = date_evidence_version_key(base, explicit)
    version_entry = versions.get(key) if isinstance(versions, Mapping) else None
    return {
        "arxiv_id": base,
        "version": explicit,
        "citation_key": base,
        "citations": citation,
        "citation_count": citation,
        "version_key": key if version_entry is not None else None,
        "version_evidence": version_entry,
        "version_available": version_entry is not None,
        "version_unavailable_reason": (
            None if version_entry is not None else "version_unavailable"
        ),
    }
