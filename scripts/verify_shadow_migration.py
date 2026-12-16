#!/usr/bin/env python3
"""Verify a migrated SQLite store against an immutable pre-migration backup."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from publisher.publisher import (  # noqa: E402
    PublisherError,
    build_appendix_c_sql,
    format_jsonl_record,
)
from publisher.selection import resolve_selection_context  # noqa: E402
from quality.projection import project_date_evidence  # noqa: E402
from storage.config import (  # noqa: E402
    get_analysis_profile,
    get_publish_legacy_profiles,
)
from storage.jsonl import (  # noqa: E402
    StrictJsonlError,
    iter_jsonl_file_lines,
    validate_and_parse_historical_line,
)
from storage.legacy_import import (  # noqa: E402
    LegacyImportError,
    _discover_managed_files,
)
from storage.schema import (  # noqa: E402
    LEGACY_REC,
    normalize_arxiv_id,
    parse_managed_english_filename,
)


class ShadowVerificationError(RuntimeError):
    """Raised when migrated marks/reviews or public output diverge from the backup."""


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path.expanduser().resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def _canonical_categories(raw: Any) -> tuple[str, str] | None:
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return ("raw", str(raw))
    return ("json", _canonical_json(parsed))


def _canonical_sections(raw: Any, *, normalize_legacy: bool) -> tuple[str, str]:
    """Canonicalize JSON sections; only source expectations apply legacy recommendation mapping."""
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return ("raw", "" if raw is None else str(raw))
    if (
        normalize_legacy
        and isinstance(parsed, dict)
        and parsed.get("recommend") is not None
    ):
        mapped = LEGACY_REC.get(parsed["recommend"], parsed["recommend"])
        if mapped != parsed["recommend"]:
            parsed = dict(parsed)
            parsed["recommend"] = mapped
    return ("json", _canonical_json(parsed))


def _mark_payload(row: sqlite3.Row) -> tuple[Any, ...]:
    return (
        row["title"],
        row["url"],
        row["date"],
        _canonical_categories(row["categories"]),
        row["relevance_score"],
        row["topic"],
        row["marked_at"],
    )


def _review_payload(
    row: sqlite3.Row, *, normalize_legacy: bool
) -> tuple[Any, ...]:
    recommend = row["recommend"]
    if normalize_legacy and recommend is not None:
        recommend = LEGACY_REC.get(recommend, recommend)
    return (
        row["venue"],
        row["model"],
        row["title"],
        _canonical_sections(row["sections"], normalize_legacy=normalize_legacy),
        row["rating"],
        recommend,
        row["confidence"],
        row["elapsed"],
        row["created_at"],
    )


_MARK_COLUMNS = (
    "rowid, user, id, title, url, date, categories, relevance_score, topic, marked_at"
)


def _expected_marks(source: sqlite3.Connection) -> tuple[dict[tuple[str, str], tuple[Any, ...]], int]:
    """Apply the migrator's (marked_at, rowid) first-wins coalescing rule."""
    rows = source.execute(
        f"SELECT {_MARK_COLUMNS} FROM marks ORDER BY marked_at ASC, rowid ASC"
    ).fetchall()
    kept: dict[tuple[str, str], tuple[Any, ...]] = {}
    merged = 0
    for row in rows:
        key = (str(row["user"]), normalize_arxiv_id(str(row["id"])))
        if key in kept:
            merged += 1
            continue
        kept[key] = _mark_payload(row)
    return kept, merged


def _target_marks(target: sqlite3.Connection) -> dict[tuple[str, str], tuple[Any, ...]]:
    actual: dict[tuple[str, str], tuple[Any, ...]] = {}
    for row in target.execute(f"SELECT {_MARK_COLUMNS} FROM marks"):
        raw_id = str(row["id"])
        if normalize_arxiv_id(raw_id) != raw_id:
            raise ShadowVerificationError(f"target mark id was not normalized: {raw_id!r}")
        key = (str(row["user"]), raw_id)
        if key in actual:
            raise ShadowVerificationError(f"duplicate target mark key {key!r}")
        actual[key] = _mark_payload(row)
    return actual


def _review_rows(
    source: sqlite3.Connection, *, coalesce_lang: bool
) -> list[sqlite3.Row]:
    columns = {row["name"] for row in source.execute("PRAGMA table_info(reviews)")}
    if "lang" not in columns:
        lang_select = "'zh-CN'" if coalesce_lang else "''"
    elif coalesce_lang:
        lang_select = "COALESCE(NULLIF(lang, ''), 'zh-CN')"
    else:
        lang_select = "lang"
    return source.execute(
        "SELECT rowid, user, id, mode, "
        f"{lang_select} AS lang, venue, model, title, sections, rating, "
        "recommend, confidence, elapsed, created_at FROM reviews"
    ).fetchall()


def _review_sort_key(row: sqlite3.Row) -> tuple[int, int, str, int]:
    non_empty = sum(1 for field in ("venue", "model", "sections") if row[field])
    return (
        -int(row["created_at"] or 0),
        -non_empty,
        str(row["id"]),
        int(row["rowid"]),
    )


def _expected_reviews(source: sqlite3.Connection) -> tuple[dict[tuple[str, str, str, str], tuple[Any, ...]], int]:
    """Apply the migrator's newest/most-populated first-wins coalescing rule."""
    kept: dict[tuple[str, str, str, str], tuple[Any, ...]] = {}
    merged = 0
    for row in sorted(_review_rows(source, coalesce_lang=True), key=_review_sort_key):
        key = (
            str(row["user"]),
            normalize_arxiv_id(str(row["id"])),
            str(row["mode"]),
            str(row["lang"]),
        )
        if key in kept:
            merged += 1
            continue
        kept[key] = _review_payload(row, normalize_legacy=True)
    return kept, merged


def _target_reviews(target: sqlite3.Connection) -> dict[tuple[str, str, str, str], tuple[Any, ...]]:
    actual: dict[tuple[str, str, str, str], tuple[Any, ...]] = {}
    for row in _review_rows(target, coalesce_lang=False):
        raw_id = str(row["id"])
        if normalize_arxiv_id(raw_id) != raw_id:
            raise ShadowVerificationError(f"target review id was not normalized: {raw_id!r}")
        key = (str(row["user"]), raw_id, str(row["mode"]), str(row["lang"]))
        if key in actual:
            raise ShadowVerificationError(f"duplicate target review key {key!r}")
        actual[key] = _review_payload(row, normalize_legacy=False)
    return actual


def _compare_rows(
    kind: str,
    expected: dict[Any, tuple[Any, ...]],
    actual: dict[Any, tuple[Any, ...]],
) -> None:
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    if missing:
        raise ShadowVerificationError(f"migrated {kind} missing key(s): {missing!r}")
    if extra:
        raise ShadowVerificationError(f"migrated {kind} has unexpected key(s): {extra!r}")
    mismatched = [key for key, payload in expected.items() if actual[key] != payload]
    if mismatched:
        raise ShadowVerificationError(
            f"migrated {kind} payload mismatch for key(s): {mismatched!r}"
        )


def _verify_legacy_rows(
    source: sqlite3.Connection, target: sqlite3.Connection
) -> dict[str, int]:
    expected_marks, marks_merged = _expected_marks(source)
    actual_marks = _target_marks(target)
    _compare_rows("marks", expected_marks, actual_marks)

    expected_reviews, reviews_merged = _expected_reviews(source)
    actual_reviews = _target_reviews(target)
    _compare_rows("reviews", expected_reviews, actual_reviews)

    return {
        "marks": len(actual_marks),
        "reviews": len(actual_reviews),
        "marks_merged": marks_merged,
        "reviews_merged": reviews_merged,
    }


def _normalize_manifest_name(raw: str) -> str:
    """Accept the legacy optional data/ prefix used by publisher manifest readers."""
    name = raw.strip()
    if name.startswith("data/"):
        name = name[len("data/") :]
    return name


def _read_manifest(path: Path) -> list[str]:
    if not path.is_file():
        raise ShadowVerificationError(f"missing manifest: {path}")
    entries = [
        _normalize_manifest_name(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    duplicates = sorted(name for name, count in Counter(entries).items() if count > 1)
    if duplicates:
        raise ShadowVerificationError(f"duplicate manifest entries: {duplicates}")
    return entries


def _managed_english_files(data_dir: Path) -> set[str]:
    return {
        entry.name
        for entry in data_dir.iterdir()
        if entry.is_file() and parse_managed_english_filename(entry.name) is not None
    }


def _preserved_names(manifest: Iterable[str]) -> list[str]:
    return [name for name in manifest if parse_managed_english_filename(name) is None]


def _existing_file(data_dir: Path, assets_dir: Path, name: str) -> Path | None:
    rel = Path(name)
    if rel.is_absolute() or any(part in ("", ".", "..") for part in rel.parts):
        return None
    for base in (data_dir, assets_dir):
        candidate = base / rel
        if candidate.is_file():
            return candidate
    return None


def _verify_preserved_against_backup(
    *,
    source_data_dir: Path,
    source_assets_dir: Path,
    target_data_dir: Path,
    target_assets_dir: Path,
    target_manifest: Iterable[str],
) -> int:
    source_manifest = _read_manifest(source_assets_dir / "file-list.txt")
    source_preserved = _preserved_names(source_manifest)
    target_preserved = set(_preserved_names(target_manifest))
    missing_from_manifest = sorted(set(source_preserved) - target_preserved)
    if missing_from_manifest:
        raise ShadowVerificationError(
            f"manifest lost preserved entries: {missing_from_manifest!r}"
        )
    unexpected_preserved = sorted(target_preserved - set(source_preserved))
    if unexpected_preserved:
        raise ShadowVerificationError(
            f"manifest gained unpreserved entries: {unexpected_preserved!r}"
        )
    for name in source_preserved:
        source_file = _existing_file(source_data_dir, source_assets_dir, name)
        if source_file is None:
            raise ShadowVerificationError(f"backup manifest references missing file: {name}")
        target_file = _existing_file(target_data_dir, target_assets_dir, name)
        if target_file is None:
            raise ShadowVerificationError(f"migrated tree lost preserved file: {name}")
        if source_file.read_bytes() != target_file.read_bytes():
            raise ShadowVerificationError(f"preserved file content changed: {name}")
    return len(source_preserved)


def _backup_selected_versions(source: sqlite3.Connection) -> dict[str, int]:
    """Return the publisher's selected version per paper from the backup database."""
    current_profile = os.environ.get("PUBLISH_PROFILE", "").strip() or get_analysis_profile()
    legacy_profiles = get_publish_legacy_profiles()
    try:
        rows = source.execute(
            build_appendix_c_sql(pushdown_date=False),
            {
                "current_profile": current_profile,
                "legacy_profiles_json": json.dumps(legacy_profiles),
            },
        ).fetchall()
    except sqlite3.Error:
        return {}
    selected: dict[str, int] = {}
    for row in rows:
        try:
            paper_id = str(row["arxiv_id"])
            version = int(row["version"])
        except (IndexError, KeyError, TypeError, ValueError):
            continue
        selected[paper_id] = version
    return selected


def _backup_selected_publications(
    source: sqlite3.Connection,
) -> dict[str, dict[str, Any]]:
    """Return the backup's publishable selected analysis per paper, if present."""
    current_profile = os.environ.get("PUBLISH_PROFILE", "").strip() or get_analysis_profile()
    legacy_profiles = get_publish_legacy_profiles()
    try:
        rows = source.execute(
            build_appendix_c_sql(pushdown_date=False),
            {
                "current_profile": current_profile,
                "legacy_profiles_json": json.dumps(legacy_profiles),
            },
        ).fetchall()
    except sqlite3.Error:
        return {}
    selected: dict[str, dict[str, Any]] = {}
    for row in rows:
        try:
            paper_id = str(row["arxiv_id"])
            version = int(row["version"])
            public = format_jsonl_record(row)
            decision = str(row["decision"] or "")
        except (PublisherError, IndexError, KeyError, TypeError, ValueError):
            continue
        selected[paper_id] = {
            "version": version,
            "public": public,
            "decision": decision,
        }
    return selected


def _backup_paper_metadata(
    source: sqlite3.Connection,
) -> dict[str, dict[str, Any]]:
    """Return authoritative paper-level metadata from the backup database."""
    try:
        rows = source.execute(
            "SELECT arxiv_id, paper_date, categories_json, primary_category, "
            "abs_url, pdf_url FROM papers"
        ).fetchall()
    except sqlite3.Error:
        return {}
    metadata: dict[str, dict[str, Any]] = {}
    for row in rows:
        try:
            paper_id = str(row["arxiv_id"])
            metadata[paper_id] = {
                "paper_date": str(row["paper_date"] or ""),
                "categories_json": row["categories_json"],
                "primary_category": str(row["primary_category"] or ""),
                "abs_url": str(row["abs_url"] or ""),
                "pdf_url": str(row["pdf_url"] or ""),
            }
        except (IndexError, KeyError, TypeError):
            continue
    return metadata


def _backup_publication_decisions(source: sqlite3.Connection) -> dict[str, str]:
    """Return the top-ranked backup analysis decision per paper (including EXCLUDE)."""
    current_profile = os.environ.get("PUBLISH_PROFILE", "").strip() or get_analysis_profile()
    legacy_profiles = get_publish_legacy_profiles()
    try:
        rows = source.execute(
            build_appendix_c_sql(pushdown_date=False, decision_filter=False),
            {
                "current_profile": current_profile,
                "legacy_profiles_json": json.dumps(legacy_profiles),
            },
        ).fetchall()
    except sqlite3.Error:
        return {}
    decisions: dict[str, str] = {}
    for row in rows:
        try:
            paper_id = str(row["arxiv_id"])
            decision = str(row["decision"] or "INCLUDE")
        except (IndexError, KeyError, TypeError):
            continue
        decisions[paper_id] = decision
    return decisions


def _resolve_backup_record_version(
    source: sqlite3.Connection,
    paper_id: str,
    record: dict[str, Any],
    selected_versions: dict[str, int] | None = None,
) -> int:
    """Resolve an implicit base-ID published record to the version stored in the backup DB."""
    explicit = int(record["version"])
    if explicit > 0:
        return explicit
    published_version = (selected_versions or {}).get(paper_id)
    if published_version is not None:
        try:
            row = source.execute(
                """SELECT content_hash FROM paper_versions
                   WHERE arxiv_id = ? AND version = ?""",
                (paper_id, int(published_version)),
            ).fetchone()
        except sqlite3.Error:
            row = None
        if row is not None:
            try:
                row_hash = row["content_hash"]
            except (IndexError, KeyError, TypeError):
                row_hash = row[0]
            if str(row_hash) == str(record["content_hash"]):
                return int(published_version)
    try:
        rows = source.execute(
            """SELECT version FROM paper_versions
               WHERE arxiv_id = ? AND content_hash = ?
               ORDER BY version DESC""",
            (paper_id, record["content_hash"]),
        ).fetchall()
    except sqlite3.Error:
        return explicit
    if rows:
        return int(rows[0][0])
    return explicit


def _backup_english_projection(
    source: sqlite3.Connection, source_data_dir: Path
) -> tuple[dict[str, dict[str, Any]], dict[tuple[str, int], dict[str, Any]]]:
    """Return per-ID projection metadata and every distinct backup (arxiv_id, version) record.

    Files are processed in the importer's ascending filename order, so the first
    dated file wins per ID/version unless the source database already has a paper row.
    """
    try:
        files = _discover_managed_files(source_data_dir)
    except (LegacyImportError, OSError) as exc:
        raise ShadowVerificationError(f"invalid backup English JSONL set: {exc}") from exc

    first_record_by_id: dict[str, tuple[str, dict[str, Any]]] = {}
    records_by_version: dict[tuple[str, int], dict[str, Any]] = {}
    selected_versions = _backup_selected_versions(source)
    publication_decisions = _backup_publication_decisions(source)
    selected_publications = _backup_selected_publications(source)
    paper_metadata = _backup_paper_metadata(source)
    for file_date, file_path in files:
        try:
            for line_no, raw_line in iter_jsonl_file_lines(file_path):
                record, _ = validate_and_parse_historical_line(
                    raw_line, file_path, line_no, file_date=file_date
                )
                paper_id = str(record["base_id"])
                first_record_by_id.setdefault(paper_id, (file_date, record))
                resolved_version = _resolve_backup_record_version(
                    source, paper_id, record, selected_versions
                )
                records_by_version.setdefault((paper_id, resolved_version), record)
        except StrictJsonlError as exc:
            raise ShadowVerificationError(str(exc)) from exc

    source_dates: dict[str, str] = {}
    try:
        for row in source.execute("SELECT arxiv_id, paper_date FROM papers"):
            paper_id = str(row["arxiv_id"])
            paper_date = row["paper_date"]
            if paper_date:
                source_dates[paper_id] = str(paper_date)
    except sqlite3.Error:
        pass

    winner_by_id: dict[str, tuple[int, dict[str, Any]]] = {}
    for (paper_id, version), record in records_by_version.items():
        current = winner_by_id.get(paper_id)
        if current is None or int(version) > current[0]:
            winner_by_id[paper_id] = (int(version), record)

    by_id = {}
    for paper_id, (file_date, record) in first_record_by_id.items():
        publication_decision = publication_decisions.get(paper_id)
        if publication_decision is None:
            winner = winner_by_id.get(paper_id)
            fallback_record = winner[1] if winner is not None else record
            publication_decision = str(
                fallback_record.get("decision") or "INCLUDE"
            )
        by_id[paper_id] = {
            "paper_date": source_dates.get(paper_id) or file_date,
            "record": record,
            "publication_decision": publication_decision,
            "selected_publication": selected_publications.get(paper_id),
            "paper_metadata": paper_metadata.get(paper_id),
        }
    return by_id, records_by_version


def _parse_json_value(raw: Any, label: str) -> Any:
    try:
        return json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ShadowVerificationError(f"invalid {label} JSON: {exc}") from exc


def _backup_public_record(record: dict[str, Any]) -> dict[str, Any]:
    try:
        return format_jsonl_record(
            {
                "arxiv_id": record["base_id"],
                "version": record["version"],
                "title": record["title"],
                "summary": record["summary"],
                "authors_json": record["authors_json"],
                "categories_json": record["cats_json"],
                "primary_category": record["primary_cat"],
                "abs": record["abs_url"],
                "pdf": record["pdf_url"],
                "payload_json": record["payload_json"],
                "decision": record["decision"],
                "relevance": record["relevance"],
            }
        )
    except PublisherError as exc:
        raise ShadowVerificationError(
            f"cannot build backup English record for {record['base_id']}: {exc}"
        ) from exc


def _selected_target_rows(
    target: sqlite3.Connection,
) -> dict[str, sqlite3.Row] | None:
    """Return the publisher-selected row per paper, or None for reduced test schemas."""
    current_profile = os.environ.get("PUBLISH_PROFILE", "").strip() or get_analysis_profile()
    legacy_profiles = get_publish_legacy_profiles()
    try:
        rows = target.execute(
            build_appendix_c_sql(pushdown_date=False),
            {
                "current_profile": current_profile,
                "legacy_profiles_json": json.dumps(legacy_profiles),
            },
        ).fetchall()
    except sqlite3.Error:
        return None
    return {str(row["arxiv_id"]): row for row in rows}


def _verify_backup_english_content(
    target: sqlite3.Connection,
    backup_by_id: dict[str, dict[str, Any]],
    backup_versions: dict[tuple[str, int], dict[str, Any]],
) -> int:
    """Require migrated paper/version/legacy-analysis rows to preserve backup English content."""
    version_fields = (
        "title",
        "summary",
        "authors",
        "AI",
        "relevance_score",
        "relevance_reason",
        "topic",
        "deep",
        "trend_tags",
    )
    for paper_id, entry in backup_by_id.items():
        record = entry["record"]
        meta = entry.get("paper_metadata")
        paper = target.execute(
            """SELECT categories_json, primary_category, abs_url, pdf_url
               FROM papers WHERE arxiv_id = ?""",
            (paper_id,),
        ).fetchone()
        if paper is None:
            raise ShadowVerificationError(
                f"backup English paper missing from migrated DB: {paper_id}"
            )
        expected_categories = (
            meta["categories_json"] if meta is not None else record["cats_json"]
        )
        expected_primary = (
            meta["primary_category"] if meta is not None else record["primary_cat"]
        )
        expected_abs = meta["abs_url"] if meta is not None else record["abs_url"]
        expected_pdf = meta["pdf_url"] if meta is not None else record["pdf_url"]
        if _parse_json_value(
            paper["categories_json"], "paper categories"
        ) != _parse_json_value(expected_categories, "backup categories"):
            raise ShadowVerificationError(
                f"backup categories changed in migrated DB: {paper_id}"
            )
        if str(paper["primary_category"] or "") != str(expected_primary or ""):
            raise ShadowVerificationError(
                f"backup primary category changed in migrated DB: {paper_id}"
            )
        if str(paper["abs_url"] or "") != str(expected_abs or ""):
            raise ShadowVerificationError(
                f"backup abs URL changed in migrated DB: {paper_id}"
            )
        if str(paper["pdf_url"] or "") != str(expected_pdf or ""):
            raise ShadowVerificationError(
                f"backup pdf URL changed in migrated DB: {paper_id}"
            )
        if meta is not None and meta["paper_date"]:
            try:
                date_row = target.execute(
                    "SELECT paper_date FROM papers WHERE arxiv_id = ?",
                    (paper_id,),
                ).fetchone()
            except sqlite3.Error:
                date_row = None
            if date_row is not None:
                try:
                    target_date = date_row["paper_date"]
                except (IndexError, KeyError, TypeError):
                    target_date = date_row[0]
                if str(target_date or "") != meta["paper_date"]:
                    raise ShadowVerificationError(
                        f"backup paper date changed in migrated DB: {paper_id}"
                    )

    verified = 0
    for (paper_id, version), record in backup_versions.items():
        version = int(version)
        pv_exists = target.execute(
            "SELECT 1 FROM paper_versions WHERE arxiv_id = ? AND version = ?",
            (paper_id, version),
        ).fetchone()
        if pv_exists is None:
            raise ShadowVerificationError(
                f"backup English paper version missing from migrated DB: {paper_id} v{version}"
            )
        expected_public = _backup_public_record(record)
        try:
            candidates = target.execute(
                """SELECT pv.arxiv_id, pv.version, pv.title, pv.summary, pv.authors_json,
                          p.categories_json, p.primary_category,
                          p.abs_url AS abs, p.pdf_url AS pdf,
                          ar.decision, ar.relevance, ar.payload_json,
                          ar.analysis_profile
                   FROM analysis_results ar
                   JOIN paper_versions pv
                     ON pv.arxiv_id = ar.arxiv_id AND pv.version = ar.version
                   JOIN papers p ON p.arxiv_id = ar.arxiv_id
                   WHERE ar.arxiv_id = ? AND ar.version = ?""",
                (paper_id, version),
            ).fetchall()
        except sqlite3.Error as exc:
            raise ShadowVerificationError(
                f"cannot query migrated analysis rows for {paper_id} v{version}: {exc}"
            ) from exc
        matched = False
        explicit_decision = bool(record.get("decision_explicit", True))
        expected_version = {key: expected_public[key] for key in version_fields}
        for candidate in candidates:
            candidate_decision = str(candidate["decision"] or "")
            if explicit_decision:
                if candidate_decision != str(record["decision"] or ""):
                    continue
            elif candidate_decision not in ("INCLUDE", "UNCERTAIN"):
                continue
            try:
                candidate_public = format_jsonl_record(candidate)
            except PublisherError as exc:
                raise ShadowVerificationError(
                    f"cannot build migrated analysis record for {paper_id} v{version}: {exc}"
                ) from exc
            if {key: candidate_public[key] for key in version_fields} == expected_version:
                matched = True
                break
        if not matched:
            raise ShadowVerificationError(
                f"backup English published analysis content missing at migrated version: "
                f"{paper_id} v{version}"
            )
        verified += 1

    selected_rows = _selected_target_rows(target)
    if selected_rows is not None:
        for paper_id in backup_by_id:
            selected = selected_rows.get(paper_id)
            if selected is None:
                continue
            selected_version = int(selected["version"])
            entry = backup_by_id[paper_id]
            backup_selected = entry.get("selected_publication")
            record = None
            if backup_selected is not None:
                expected_version = int(backup_selected["version"])
                if selected_version != expected_version:
                    raise ShadowVerificationError(
                        f"published target version changed from backup SQLite: "
                        f"{paper_id} v{selected_version} != v{expected_version}"
                    )
                expected_public = backup_selected["public"]
                expected_decision = str(backup_selected["decision"])
            else:
                record = backup_versions.get((paper_id, selected_version))
                if record is None:
                    raise ShadowVerificationError(
                        f"published target version has no backup English record: "
                        f"{paper_id} v{selected_version}"
                    )
                expected_public = _backup_public_record(record)
                expected_decision = str(record["decision"] or "")
            try:
                selected_public = format_jsonl_record(selected)
            except PublisherError as exc:
                raise ShadowVerificationError(
                    f"cannot build selected target record for {paper_id} "
                    f"v{selected_version}: {exc}"
                ) from exc
            if {
                key: selected_public[key] for key in version_fields
            } != {key: expected_public[key] for key in version_fields}:
                raise ShadowVerificationError(
                    f"published target analysis changed from backup: "
                    f"{paper_id} v{selected_version}"
                )
            selected_decision = str(selected["decision"] or "")
            if backup_selected is not None:
                if selected_decision != expected_decision:
                    raise ShadowVerificationError(
                        f"published target decision changed from backup SQLite: "
                        f"{paper_id} v{selected_version}"
                    )
            elif bool(record.get("decision_explicit", True)):
                if selected_decision != expected_decision:
                    raise ShadowVerificationError(
                        f"published target decision changed from backup: "
                        f"{paper_id} v{selected_version}"
                    )
            elif selected_decision not in ("INCLUDE", "UNCERTAIN"):
                raise ShadowVerificationError(
                    f"published target decision is not publishable: "
                    f"{paper_id} v{selected_version}"
                )
    return verified


def _verify_backup_sqlite_content(
    source: sqlite3.Connection, target: sqlite3.Connection
) -> int:
    """Compare every source paper/version row's metadata to the migrated target."""
    checked = 0
    try:
        papers = source.execute(
            "SELECT arxiv_id, paper_date, categories_json, primary_category, "
            "abs_url, pdf_url FROM papers"
        ).fetchall()
    except sqlite3.Error:
        papers = []
    for row in papers:
        paper_id = str(row["arxiv_id"])
        target_row = target.execute(
            "SELECT paper_date, categories_json, primary_category, abs_url, pdf_url "
            "FROM papers WHERE arxiv_id = ?",
            (paper_id,),
        ).fetchone()
        if target_row is None:
            raise ShadowVerificationError(
                f"backup paper missing from migrated DB: {paper_id}"
            )
        if _parse_json_value(
            target_row["categories_json"], "target categories"
        ) != _parse_json_value(row["categories_json"], "backup categories"):
            raise ShadowVerificationError(
                f"backup paper categories changed in migrated DB: {paper_id}"
            )
        if str(target_row["primary_category"] or "") != str(
            row["primary_category"] or ""
        ):
            raise ShadowVerificationError(
                f"backup paper primary category changed in migrated DB: {paper_id}"
            )
        if str(target_row["abs_url"] or "") != str(row["abs_url"] or ""):
            raise ShadowVerificationError(
                f"backup paper abs URL changed in migrated DB: {paper_id}"
            )
        if str(target_row["pdf_url"] or "") != str(row["pdf_url"] or ""):
            raise ShadowVerificationError(
                f"backup paper pdf URL changed in migrated DB: {paper_id}"
            )
        if str(row["paper_date"] or "") and str(
            target_row["paper_date"] or ""
        ) != str(row["paper_date"] or ""):
            raise ShadowVerificationError(
                f"backup paper date changed in migrated DB: {paper_id}"
            )
        checked += 1

    try:
        versions = source.execute(
            "SELECT arxiv_id, version, title, summary, authors_json "
            "FROM paper_versions"
        ).fetchall()
    except sqlite3.Error:
        versions = []
    for row in versions:
        paper_id = str(row["arxiv_id"])
        version = int(row["version"])
        target_row = target.execute(
            "SELECT title, summary, authors_json FROM paper_versions "
            "WHERE arxiv_id = ? AND version = ?",
            (paper_id, version),
        ).fetchone()
        if target_row is None:
            raise ShadowVerificationError(
                f"backup paper version missing from migrated DB: {paper_id} v{version}"
            )
        if str(target_row["title"] or "") != str(row["title"] or ""):
            raise ShadowVerificationError(
                f"backup paper title changed in migrated DB: {paper_id} v{version}"
            )
        if str(target_row["summary"] or "") != str(row["summary"] or ""):
            raise ShadowVerificationError(
                f"backup paper summary changed in migrated DB: {paper_id} v{version}"
            )
        if _parse_json_value(
            target_row["authors_json"], "target authors"
        ) != _parse_json_value(row["authors_json"], "backup authors"):
            raise ShadowVerificationError(
                f"backup paper authors changed in migrated DB: {paper_id} v{version}"
            )
        checked += 1
    return checked


def _verify_sqlite_inventory(
    source: sqlite3.Connection, target: sqlite3.Connection
) -> int:
    """Require every source paper/version/job key to exist in the migrated database."""
    checks = (
        ("papers", "SELECT arxiv_id FROM papers"),
        ("paper_versions", "SELECT arxiv_id, version FROM paper_versions"),
        (
            "analysis_jobs",
            "SELECT arxiv_id, version, analysis_profile FROM analysis_jobs",
        ),
        (
            "analysis_results",
            "SELECT arxiv_id, version, analysis_profile, decision "
            "FROM analysis_results",
        ),
    )
    checked = 0
    for label, sql in checks:
        try:
            source_keys = set(source.execute(sql).fetchall())
        except sqlite3.Error:
            continue
        try:
            target_keys = set(target.execute(sql).fetchall())
        except sqlite3.Error as exc:
            raise ShadowVerificationError(
                f"cannot query migrated {label} inventory: {exc}"
            ) from exc
        missing = sorted(source_keys - target_keys)
        if missing:
            raise ShadowVerificationError(
                f"migrated {label} missing source key(s): {missing[:20]}"
            )
        checked += 1
    return checked


def _verify_latest_version_pointers(target: sqlite3.Connection) -> int:
    """Require papers.latest_version to match the highest stored paper version."""
    rows = target.execute(
        """SELECT p.arxiv_id, p.latest_version, MAX(pv.version) AS max_version
           FROM papers p
           LEFT JOIN paper_versions pv ON pv.arxiv_id = p.arxiv_id
           GROUP BY p.arxiv_id, p.latest_version"""
    ).fetchall()
    for row in rows:
        latest = int(row["latest_version"] or 0)
        max_version = int(row["max_version"] or 0)
        if latest != max_version:
            raise ShadowVerificationError(
                f"latest-version pointer mismatch for {row['arxiv_id']}: "
                f"papers.latest_version={latest} max(paper_versions.version)={max_version}"
            )
    return len(rows)


def _verify_public_projection(
    target: sqlite3.Connection,
    *,
    data_dir: Path,
    assets_dir: Path,
    source_data_dir: Path | None = None,
    source_assets_dir: Path | None = None,
    backup_english: dict[str, dict[str, Any]] | None = None,
) -> dict[str, int]:
    current_profile = os.environ.get("PUBLISH_PROFILE", "").strip() or get_analysis_profile()
    legacy_profiles = get_publish_legacy_profiles()
    rows = target.execute(
        build_appendix_c_sql(pushdown_date=False),
        {
            "current_profile": current_profile,
            "legacy_profiles_json": json.dumps(legacy_profiles),
        },
    ).fetchall()
    selection_context = resolve_selection_context(
        current_profile=current_profile,
        legacy_profiles=legacy_profiles,
    )
    rows_by_date: dict[str, list[sqlite3.Row]] = defaultdict(list)
    for row in rows:
        rows_by_date[str(row["paper_date"])].append(row)

    def _published_as_of(date_str: str) -> int:
        evidence_path = data_dir / f"{date_str}_AI_enhanced_Evidence.json"
        if evidence_path.is_file():
            try:
                payload = json.loads(evidence_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                payload = None
            if isinstance(payload, dict):
                raw_as_of = payload.get("as_of")
                if isinstance(raw_as_of, int) and not isinstance(raw_as_of, bool):
                    return raw_as_of
        return int(time.time() * 1000)

    expected: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    required_quality_tables = {
        "quality_arxiv_metadata_attempts",
        "quality_arxiv_metadata_observations",
        "quality_citation_attempts",
        "quality_citation_observations",
        "quality_repository_associations",
        "quality_repository_attempts",
        "quality_repository_declarations",
        "quality_repository_observations",
    }
    existing_tables = {
        str(row[0]).lower()
        for row in target.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }
    quality_projection_available = required_quality_tables.issubset(existing_tables)
    try:
        for date_str, date_rows in rows_by_date.items():
            evidence = None
            if quality_projection_available:
                evidence = project_date_evidence(
                    target,
                    date_str,
                    selection_context=selection_context,
                    preserved_files=[],
                    now_ms=_published_as_of(date_str),
                )
            for row in date_rows:
                expected[date_str][str(row["arxiv_id"])] = format_jsonl_record(
                    row,
                    evidence=evidence,
                )
    except PublisherError as exc:
        raise ShadowVerificationError(
            f"cannot build expected English record from target DB: {exc}"
        ) from exc

    if backup_english:
        projected_pairs = {
            (date, paper_id)
            for date, paper_records in expected.items()
            for paper_id in paper_records
        }
        projected_ids = {paper_id for _, paper_id in projected_pairs}
        eligible_backup = {
            paper_id: entry
            for paper_id, entry in backup_english.items()
            if str(
                entry.get(
                    "publication_decision",
                    entry["record"].get("decision") or "INCLUDE",
                )
            )
            != "EXCLUDE"
        }
        missing_backup_ids = sorted(set(eligible_backup) - projected_ids)
        if missing_backup_ids:
            raise ShadowVerificationError(
                f"backup English paper IDs missing from migrated projection: {missing_backup_ids}"
            )
        excluded_backup = {
            paper_id
            for paper_id, entry in backup_english.items()
            if str(
                entry.get(
                    "publication_decision",
                    entry["record"].get("decision") or "INCLUDE",
                )
            )
            == "EXCLUDE"
        }
        published_excluded = sorted(excluded_backup & projected_ids)
        if published_excluded:
            raise ShadowVerificationError(
                f"backup excluded papers present in migrated projection: {published_excluded}"
            )
        missing_backup_dates = sorted(
            (paper_id, str(entry["paper_date"]))
            for paper_id, entry in eligible_backup.items()
            if paper_id in projected_ids
            and (str(entry["paper_date"]), paper_id) not in projected_pairs
        )
        if missing_backup_dates:
            raise ShadowVerificationError(
                f"backup English paper dates missing from migrated projection: {missing_backup_dates}"
            )

    expected_files = {f"{date}_AI_enhanced_English.jsonl" for date in expected}
    managed_english = _managed_english_files(data_dir)
    if managed_english != expected_files:
        raise ShadowVerificationError(
            f"managed English file set mismatch: expected={sorted(expected_files)} actual={sorted(managed_english)}"
        )
    for date, expected_records in expected.items():
        path = data_dir / f"{date}_AI_enhanced_English.jsonl"
        actual_records: dict[str, dict[str, Any]] = {}
        try:
            for line_no, raw in iter_jsonl_file_lines(path):
                if not raw.strip():
                    continue
                try:
                    record = json.loads(raw)
                except json.JSONDecodeError as exc:
                    raise ShadowVerificationError(
                        f"invalid JSON in {path}:{line_no}: {exc}"
                    ) from exc
                if not isinstance(record, dict) or record.get("id") is None:
                    raise ShadowVerificationError(f"missing record id in {path}:{line_no}")
                paper_id = str(record["id"])
                if paper_id in actual_records:
                    raise ShadowVerificationError(f"duplicate JSONL id in {path}: {paper_id}")
                actual_records[paper_id] = record
        except StrictJsonlError as exc:
            raise ShadowVerificationError(str(exc)) from exc
        if actual_records != expected_records:
            missing = sorted(set(expected_records) - set(actual_records))
            unexpected = sorted(set(actual_records) - set(expected_records))
            mismatched = sorted(
                paper_id
                for paper_id in set(actual_records) & set(expected_records)
                if actual_records[paper_id] != expected_records[paper_id]
            )
            raise ShadowVerificationError(
                f"JSONL record mismatch for {path}: "
                f"missing={missing} unexpected={unexpected} mismatched={mismatched}"
            )

    manifest = _read_manifest(assets_dir / "file-list.txt")
    manifest_set = set(manifest)
    missing_english = sorted(expected_files - manifest_set)
    if missing_english:
        raise ShadowVerificationError(f"manifest missing English entries: {missing_english}")
    stale_english = sorted(
        name
        for name in manifest
        if parse_managed_english_filename(name) is not None and name not in expected_files
    )
    if stale_english:
        raise ShadowVerificationError(f"manifest contains stale English entries: {stale_english}")
    preserved_non_english = _preserved_names(manifest)
    missing_preserved = sorted(
        name for name in preserved_non_english if _existing_file(data_dir, assets_dir, name) is None
    )
    if missing_preserved:
        raise ShadowVerificationError(
            f"manifest references missing preserved file(s): {missing_preserved}"
        )

    preserved_verified = 0
    if (source_data_dir is None) != (source_assets_dir is None):
        raise ShadowVerificationError(
            "source data and source assets directories must be supplied together"
        )
    if source_data_dir is not None and source_assets_dir is not None:
        preserved_verified = _verify_preserved_against_backup(
            source_data_dir=source_data_dir,
            source_assets_dir=source_assets_dir,
            target_data_dir=data_dir,
            target_assets_dir=assets_dir,
            target_manifest=manifest,
        )
    return {
        "english_files": len(expected_files),
        "manifest_entries": len(manifest),
        "preserved_non_english": preserved_verified or len(preserved_non_english),
    }


def verify_shadow_migration(
    *,
    source_db: str | Path,
    target_db: str | Path,
    data_dir: str | Path,
    assets_dir: str | Path,
    source_data_dir: str | Path | None = None,
    source_assets_dir: str | Path | None = None,
) -> dict[str, int]:
    source_path = Path(source_db)
    target_path = Path(target_db)
    data_path = Path(data_dir)
    assets_path = Path(assets_dir)
    source_data_path = Path(source_data_dir) if source_data_dir is not None else None
    source_assets_path = Path(source_assets_dir) if source_assets_dir is not None else None
    if not source_path.is_file():
        raise ShadowVerificationError(f"missing immutable backup: {source_path}")
    if not target_path.is_file():
        raise ShadowVerificationError(f"missing migrated database: {target_path}")
    if source_data_path is not None and not source_data_path.is_dir():
        raise ShadowVerificationError(f"missing backup data directory: {source_data_path}")
    if source_assets_path is not None and not source_assets_path.is_dir():
        raise ShadowVerificationError(f"missing backup assets directory: {source_assets_path}")
    source = _open_ro(source_path)
    target = _open_ro(target_path)
    try:
        legacy = _verify_legacy_rows(source, target)
        inventory_checks = _verify_sqlite_inventory(source, target)
        sqlite_content_checks = _verify_backup_sqlite_content(source, target)
        backup_english = None
        backup_versions = None
        if source_data_path is not None:
            backup_english, backup_versions = _backup_english_projection(
                source, source_data_path
            )
        public = _verify_public_projection(
            target,
            data_dir=data_path,
            assets_dir=assets_path,
            source_data_dir=source_data_path,
            source_assets_dir=source_assets_path,
            backup_english=backup_english,
        )
        backup_verified = (
            _verify_backup_english_content(target, backup_english, backup_versions)
            if backup_versions is not None and backup_english is not None
            else 0
        )
        latest_version_papers = _verify_latest_version_pointers(target)
    finally:
        source.close()
        target.close()
    return {
        **legacy,
        **public,
        "backup_english_versions": backup_verified,
        "latest_version_papers": latest_version_papers,
        "source_inventory_checks": inventory_checks,
        "source_content_checks": sqlite_content_checks,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", required=True)
    parser.add_argument("--target-db", required=True)
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--assets-dir", required=True)
    parser.add_argument("--source-data-dir")
    parser.add_argument("--source-assets-dir")
    args = parser.parse_args(argv)
    try:
        report = verify_shadow_migration(
            source_db=args.source_db,
            target_db=args.target_db,
            data_dir=args.data_dir,
            assets_dir=args.assets_dir,
            source_data_dir=args.source_data_dir,
            source_assets_dir=args.source_assets_dir,
        )
    except ShadowVerificationError as exc:
        print(f"SHADOW VERIFICATION FAILED: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
