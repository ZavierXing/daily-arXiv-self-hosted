"""Publisher for streaming SQLite analysis results into static JSONL snapshots."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import sqlite3
import stat
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, TextIO

from storage.config import (
    LEGACY_IMPORT_PROFILE,
    get_analysis_profile,
    get_assets_dir,
    get_data_dir,
    get_db_path,
    get_publish_legacy_profiles,
    get_store_dir,
)
from storage.db import conn as db_conn, read_tx, write_tx
from storage.jsonl import (
    StrictJsonlError,
    iter_jsonl_file_lines,
    validate_and_parse_historical_line,
)
from storage.locks import file_lock
from storage.schema import (
    dumps_json_strict,
    is_valid_date_str,
    parse_json_strict,
    parse_managed_english_filename,
)

from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.projection import (
    build_date_evidence,
    date_evidence_version_key,
    project_date_evidence,
    project_date_evidence_snapshot,
    resolve_member_evidence,
)
from quality.publication_state import (
    clear_evidence_dirty_token,
    configure_publication_policy,
    dates_with_retained_evidence,
    freshness_reconciliation_complete,
    has_due_freshness_events,
    load_evidence_dirty_tokens,
    load_fanout_membership,
    mark_dates_dirty,
    mark_freshness_reconciled,
    merge_active_membership,
    process_due_freshness_transitions,
    promote_staged_membership,
    reconcile_freshness_events,
    recover_staged_membership,
    replace_staged_membership,
    resolve_effective_policy,
)
from publisher.delivery import (
    ActiveManifest,
    DeliveryError,
    build_digest_manifest,
    detect_active_manifest,
    digest_manifest_bytes,
    install_object,
    read_object_bytes,
    reconcile_object_tracking,
    sync_objects_dir,
    update_unreferenced_objects,
    verify_manifest_objects,
)
from publisher.render import (
    evidence_filename_for_date,
    legacy_manifest_membership,
    membership_covers_rows,
    merge_membership_sources,
    parse_evidence_filename,
    render_date_publication,
)
from publisher.selection import (
    SelectionContext,
    TargetResolution,
    build_appendix_c_sql,
    iter_displayed_records,
    resolve_paper_target,
    resolve_selection_context,
    resolve_target,
    resolve_version_target,
    select_displayed_records,
)

_MANAGED_ZH_RE = re.compile(
    r"\A(?:data/)?(?P<name>(?P<date>\d{4}-\d{2}-\d{2})_AI_enhanced_Chinese\.jsonl)\Z"
)
_MANAGED_EN_LINE_RE = re.compile(
    r"\A(?:data/)?(?P<name>(?P<date>\d{4}-\d{2}-\d{2})_AI_enhanced_English\.jsonl)\Z"
)
_REQUIRED_CORE_AI_KEYS = ("tldr", "motivation", "method", "result", "conclusion")
_TOP_LEVEL_META_KEYS = {"topic", "relevance_reason", "deep", "trend_tags", "legacy_relevance_exact"}
SUMMARY_PROVENANCE_KEY = "quality_manifest_summary_provenance_v1"
SUMMARY_SELECTION_KEY = "quality_manifest_selection_fingerprint_v1"


_APPENDIX_C_BASE_SQL = build_appendix_c_sql(pushdown_date=False)


class PublisherError(RuntimeError):
    """Raised when publishing fails validation or file operations."""


@dataclass
class RebuildReport:
    dates_written: list[str] = field(default_factory=list)
    rows_written: int = 0
    files_deleted: list[str] = field(default_factory=list)
    chinese_preserved: list[str] = field(default_factory=list)
    evidence_written: list[str] = field(default_factory=list)


def _ensure_valid_public_destination(dest: Path) -> None:
    """Validate that a planned public destination is either absent or a regular file."""
    try:
        st = os.lstat(dest)
    except FileNotFoundError:
        return
    if not stat.S_ISREG(st.st_mode):
        raise PublisherError(
            f"Refusing non-regular public destination {dest} (expected absent or regular file)"
        )


def _open_exclusive_temp(
    parent_dir: Path, prefix: str, suffix: str, mode: int = 0o644
) -> tuple[Path, TextIO]:
    """Open an owned exclusive temporary file inside parent_dir."""
    last_exc: OSError | None = None
    for _ in range(16):
        candidate = parent_dir / f"{prefix}{secrets.token_hex(6)}{suffix}"
        try:
            fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
        except FileExistsError as exc:
            last_exc = exc
            continue
        try:
            os.fchmod(fd, mode)
            fh = os.fdopen(fd, "w", encoding="utf-8")
        except BaseException:
            try:
                os.close(fd)
            except OSError:
                pass
            try:
                candidate.unlink()
            except OSError:
                pass
            raise
        return candidate, fh
    raise PublisherError(f"Failed to create exclusive temporary file in {parent_dir}: {last_exc}")


def ensure_managed_english_filename(filename: str) -> str:
    """Validate that target filename is strictly a calendar-valid managed English JSONL file."""
    if parse_managed_english_filename(filename) is None:
        raise PublisherError(
            f"Refusing unmanaged filename {filename!r}; expected calendar-valid YYYY-MM-DD_AI_enhanced_English.jsonl"
        )
    return filename


def validate_existing_managed_jsonl(data_dir: str | os.PathLike[str]) -> int:
    """Stream and strictly validate all existing managed English JSONL files fail-closed."""
    resolved = Path(data_dir)
    if not resolved.exists():
        return 0
    if not resolved.is_dir():
        raise PublisherError(f"Managed data directory is not a directory: {resolved}")
    files_checked = 0
    for entry in sorted(resolved.iterdir(), key=lambda p: p.name):
        file_date = parse_managed_english_filename(entry.name)
        if file_date is None:
            continue
        _ensure_valid_public_destination(entry)
        files_checked += 1
        try:
            for line_no, raw_line in iter_jsonl_file_lines(entry):
                validate_and_parse_historical_line(raw_line, entry, line_no)
        except StrictJsonlError as exc:
            raise PublisherError(str(exc)) from exc
    return files_checked


def _validate_legacy_profiles(profiles: list[str]) -> list[str]:
    if LEGACY_IMPORT_PROFILE in profiles:
        idx = profiles.index(LEGACY_IMPORT_PROFILE)
        if idx != len(profiles) - 1:
            raise PublisherError(
                f"Invalid legacy profile priority {profiles!r}: "
                f"{LEGACY_IMPORT_PROFILE!r} must be last"
            )
    return profiles


def format_jsonl_record(
    row: sqlite3.Row | dict[str, Any],
    evidence: Mapping[str, Any] | None = None,
    *,
    date_evidence: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Convert a selected SQLite row into the frontend JSONL contract dict.

    The exact selected version (including synthetic ``0``) is exported on every
    fresh record. ``evidence`` is optional so legacy rows and callers remain
    byte/schema compatible; when a date evidence payload is supplied, only this
    record's paper-scoped citations and exact-version evidence slice is attached.
    """
    try:
        authors = parse_json_strict(row["authors_json"])
    except Exception as exc:
        raise PublisherError(f"Invalid authors_json for {row['arxiv_id']}: {exc}") from exc
    if not isinstance(authors, list):
        authors = [str(authors)]

    try:
        cats = parse_json_strict(row["categories_json"])
    except Exception as exc:
        raise PublisherError(f"Invalid categories_json for {row['arxiv_id']}: {exc}") from exc
    if not isinstance(cats, list):
        cats = [str(cats)]
    cats = [str(c).strip() for c in cats if str(c).strip()]

    primary = str(row["primary_category"] or "").strip()
    if not primary and cats:
        primary = cats[0]
    if not primary:
        raise PublisherError(f"Paper {row['arxiv_id']} missing primary_category and categories")
    if not cats or cats[0] != primary:
        cats = [primary] + [c for c in cats if c != primary]

    try:
        payload = parse_json_strict(row["payload_json"])
    except Exception as exc:
        raise PublisherError(f"Invalid payload_json for {row['arxiv_id']}: {exc}") from exc
    if not isinstance(payload, dict):
        raise PublisherError(f"payload_json must be an object for {row['arxiv_id']}")

    if isinstance(payload.get("AI"), dict):
        ai_obj = dict(payload["AI"])
        for k in _REQUIRED_CORE_AI_KEYS:
            if k not in ai_obj or ai_obj[k] is None:
                ai_obj[k] = ""
            else:
                ai_obj[k] = str(ai_obj[k])
    else:
        ai_obj = {
            k: str(payload.get(k) or "")
            for k in _REQUIRED_CORE_AI_KEYS
        }
        for k, v in payload.items():
            if k not in _REQUIRED_CORE_AI_KEYS and k not in _TOP_LEVEL_META_KEYS and k != "relevance":
                ai_obj[k] = v

    raw_topics = payload.get("topic")
    if raw_topics is None and isinstance(payload.get("topics"), list):
        topic = "; ".join(str(t) for t in payload["topics"] if t)
    elif raw_topics is None and payload.get("topics") is not None:
        topic = str(payload.get("topics"))
    else:
        topic = "" if raw_topics is None else str(raw_topics)

    raw_rel = row["relevance"]
    if "legacy_relevance_exact" in payload:
        exact_rel = payload["legacy_relevance_exact"]
        if exact_rel is not None and (isinstance(exact_rel, bool) or not isinstance(exact_rel, (int, float))):
            raise PublisherError(
                f"Invalid legacy_relevance_exact type for {row['arxiv_id']}: {type(exact_rel).__name__}"
            )
        relevance_score = exact_rel
    elif raw_rel is None:
        relevance_score = None
    elif isinstance(raw_rel, bool):
        raise PublisherError(f"Invalid boolean relevance for {row['arxiv_id']}")
    elif isinstance(raw_rel, (int, float)):
        relevance_score = raw_rel
    else:
        raise PublisherError(f"Invalid relevance type for {row['arxiv_id']}: {type(raw_rel).__name__}")

    relevance_reason = str(payload.get("relevance_reason") or "")
    deep = bool(payload.get("deep", False))
    raw_trend = payload.get("trend_tags")
    trend_tags = list(raw_trend) if isinstance(raw_trend, list) else []
    raw_content = payload.get("content_tags")
    content_tags = [str(tag) for tag in raw_content] if isinstance(raw_content, list) else []

    if evidence is not None and date_evidence is not None:
        raise PublisherError("provide evidence or date_evidence, not both")
    supplied_evidence = date_evidence if date_evidence is not None else evidence

    raw_version = row["version"] if "version" in row.keys() else 0
    if raw_version is None:
        raw_version = 0
    if (
        isinstance(raw_version, bool)
        or not isinstance(raw_version, int)
        or raw_version < 0
    ):
        raise PublisherError(
            f"Invalid displayed version for {row['arxiv_id']}: {raw_version!r}"
        )
    displayed_version = int(raw_version)

    record: dict[str, Any] = {
        "id": row["arxiv_id"],
        "version": displayed_version,
        "displayed_version": displayed_version,
        "title": row["title"],
        "summary": row["summary"],
        "authors": authors,
        "categories": cats,
        "primary_category": primary,
        "abs": row["abs"],
        "pdf": row["pdf"] or f"https://arxiv.org/pdf/{row['arxiv_id']}",
        "AI": ai_obj,
        "relevance_score": relevance_score,
        "relevance_reason": relevance_reason,
        "topic": topic,
        "content_tags": content_tags,
        "deep": deep,
        "trend_tags": trend_tags,
    }
    if supplied_evidence is not None:
        if not isinstance(supplied_evidence, Mapping):
            raise PublisherError(
                f"Invalid evidence payload for {row['arxiv_id']}: expected object"
            )
        if (
            "citations" in supplied_evidence
            or "versions" in supplied_evidence
            or "version_evidence" in supplied_evidence
        ):
            base = str(row["arxiv_id"])
            citations = supplied_evidence.get("citations", {})
            versions = supplied_evidence.get(
                "versions", supplied_evidence.get("version_evidence", {})
            )
            if not isinstance(citations, Mapping) or not isinstance(versions, Mapping):
                raise PublisherError(
                    f"Invalid evidence maps for {row['arxiv_id']}"
                )
            version_key = f"{base}@{displayed_version}"
            sliced: dict[str, Any] = {
                "citations": {},
                "versions": {},
            }
            if base in citations:
                sliced["citations"][base] = citations[base]
            if version_key in versions:
                sliced["versions"][version_key] = versions[version_key]
            record["evidence"] = sliced
        else:
            record["evidence"] = dict(supplied_evidence)
    return validate_jsonl_record(record)


def validate_jsonl_record(record: dict[str, Any]) -> dict[str, Any]:
    """Validate that a JSONL output object satisfies the frontend SPA contract."""
    required_top = (
        "id",
        "title",
        "summary",
        "authors",
        "categories",
        "primary_category",
        "abs",
        "pdf",
        "AI",
        "relevance_score",
        "relevance_reason",
        "topic",
        "content_tags",
        "deep",
        "trend_tags",
    )
    for k in required_top:
        if k not in record:
            raise PublisherError(f"Missing required JSONL field: {k}")

    cats = record["categories"]
    if not isinstance(cats, list) or not cats:
        raise PublisherError("categories must be a non-empty list")
    if cats[0] != record["primary_category"]:
        raise PublisherError(
            f"categories[0] ({cats[0]!r}) must equal primary_category ({record['primary_category']!r})"
        )
    if not isinstance(record["AI"], dict):
        raise PublisherError("AI must be an object")
    for k in _REQUIRED_CORE_AI_KEYS:
        if k not in record["AI"]:
            raise PublisherError(f"AI missing required key: {k}")
    if not isinstance(record["deep"], bool):
        raise PublisherError("deep must be a boolean")
    if not isinstance(record["content_tags"], list):
        raise PublisherError("content_tags must be a list")
    if not all(isinstance(tag, str) and tag for tag in record["content_tags"]):
        raise PublisherError("content_tags must contain non-empty strings")
    if not isinstance(record["trend_tags"], list):
        raise PublisherError("trend_tags must be a list")
    rel = record["relevance_score"]
    if rel is not None and (isinstance(rel, bool) or not isinstance(rel, (int, float))):
        raise PublisherError("relevance_score must be int, float, or null")
    version_present = "version" in record
    displayed_present = "displayed_version" in record
    for key in ("version", "displayed_version"):
        if key in record:
            value = record[key]
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 0
            ):
                raise PublisherError(f"{key} must be a non-negative integer")
    if (
        version_present
        and displayed_present
        and record["version"] != record["displayed_version"]
    ):
        raise PublisherError("version and displayed_version must match")
    if "evidence" in record and not isinstance(record["evidence"], dict):
        raise PublisherError("evidence must be an object")
    return record


def _fsync_dir(dir_path: Path) -> None:
    fd = os.open(dir_path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_replace_text(tmp_path: Path, target_path: Path) -> None:
    fd = os.open(tmp_path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, target_path)
    _fsync_dir(target_path.parent)


def _read_existing_manifest(
    file_list_path: Path, data_dir: Path
) -> tuple[list[str], list[str]]:
    """Read valid existing Chinese and English entries present in file-list.txt and on disk."""
    _ensure_valid_public_destination(file_list_path)
    if not file_list_path.exists():
        return [], []
    try:
        raw_text = file_list_path.read_bytes().decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise PublisherError(f"Invalid UTF-8 encoding in {file_list_path}: {exc}") from exc

    preserved_zh: list[str] = []
    preserved_en: list[str] = []
    seen_zh: set[str] = set()
    seen_en: set[str] = set()
    for line in raw_text.splitlines():
        tok = line.strip()
        m_zh = _MANAGED_ZH_RE.match(tok)
        if m_zh and is_valid_date_str(m_zh.group("date")):
            name = m_zh.group("name")
            if name not in seen_zh and (data_dir / name).is_file():
                seen_zh.add(name)
                preserved_zh.append(name)
            continue
        m_en = _MANAGED_EN_LINE_RE.match(tok)
        if m_en and is_valid_date_str(m_en.group("date")):
            name = m_en.group("name")
            if name not in seen_en and (data_dir / name).is_file():
                seen_en.add(name)
                preserved_en.append(name)
    return preserved_zh, preserved_en


def _read_preserved_chinese_entries(file_list_path: Path, data_dir: Path) -> list[str]:
    preserved_zh, _ = _read_existing_manifest(file_list_path, data_dir)
    return preserved_zh


def _managed_summary_info(name: str) -> tuple[str, str] | None:
    match_zh = _MANAGED_ZH_RE.match(name)
    if match_zh is not None and is_valid_date_str(match_zh.group("date")):
        return match_zh.group("date"), "Chinese"
    match_en = _MANAGED_EN_LINE_RE.match(name)
    if match_en is not None and is_valid_date_str(match_en.group("date")):
        return match_en.group("date"), "English"
    return None


def _summary_provenance_exists(c: sqlite3.Connection) -> bool:
    return (
        c.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (SUMMARY_PROVENANCE_KEY,)
        ).fetchone()
        is not None
    )


def _load_summary_provenance(c: sqlite3.Connection) -> dict[str, dict[str, str]]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (SUMMARY_PROVENANCE_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise PublisherError("corrupt summary provenance metadata") from exc
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "dates"}
        or payload.get("version") != 1
        or not isinstance(payload.get("dates"), dict)
    ):
        raise PublisherError("corrupt summary provenance metadata")
    out: dict[str, dict[str, str]] = {}
    for date_str, entry in payload["dates"].items():
        if not isinstance(date_str, str) or not is_valid_date_str(date_str):
            raise PublisherError("corrupt summary provenance metadata")
        if not isinstance(entry, dict):
            raise PublisherError("corrupt summary provenance metadata")
        normalized: dict[str, str] = {}
        for locale, provenance in entry.items():
            if locale not in ("English", "Chinese") or provenance not in (
                "db_published",
                "preserved_snapshot",
            ):
                raise PublisherError("corrupt summary provenance metadata")
            normalized[str(locale)] = str(provenance)
        if normalized:
            out[date_str] = normalized
    return out


def _save_summary_provenance(
    c: sqlite3.Connection, provenance: Mapping[str, Mapping[str, str]]
) -> None:
    payload = {
        "version": 1,
        "dates": {
            date_str: dict(sorted(entry.items()))
            for date_str, entry in sorted(provenance.items())
        },
    }
    c.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (SUMMARY_PROVENANCE_KEY, dumps_json_strict(payload)),
    )


def _load_selection_fingerprints(c: sqlite3.Connection) -> dict[str, str]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (SUMMARY_SELECTION_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise PublisherError("corrupt summary selection metadata") from exc
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "dates"}
        or payload.get("version") != 1
        or not isinstance(payload.get("dates"), dict)
    ):
        raise PublisherError("corrupt summary selection metadata")
    result: dict[str, str] = {}
    for date_str, fingerprint in payload["dates"].items():
        if (
            not isinstance(date_str, str)
            or not is_valid_date_str(date_str)
            or not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or any(ch not in "0123456789abcdef" for ch in fingerprint)
        ):
            raise PublisherError("corrupt summary selection metadata")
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


def _compute_selection_fingerprints(
    c: sqlite3.Connection,
    selection_context: SelectionContext,
    dates: Iterable[str],
) -> dict[str, str]:
    fingerprints: dict[str, str] = {}
    with read_tx(c):
        for date_str in sorted(set(dates)):
            rows = select_displayed_records(
                c, selection_context, paper_date=date_str
            )
            payload = dumps_json_strict(rows).encode("utf-8")
            fingerprints[date_str] = hashlib.sha256(payload).hexdigest()
    return fingerprints


def _save_summary_provenance_if_changed(
    c: sqlite3.Connection,
    manifest_entries: Iterable[str],
    written_names: set[str],
) -> None:
    existing = _load_summary_provenance(c)
    next_provenance: dict[str, dict[str, str]] = {}
    for name in manifest_entries:
        info = _managed_summary_info(name)
        if info is None:
            continue
        date_str, locale = info
        entry = next_provenance.setdefault(date_str, {})
        if locale == "Chinese":
            entry["Chinese"] = "preserved_snapshot"
        else:
            if name in written_names:
                entry["English"] = "db_published"
            else:
                prior = existing.get(date_str, {}).get("English")
                entry["English"] = (
                    prior
                    if prior in ("db_published", "preserved_snapshot")
                    else "preserved_snapshot"
                )
    if next_provenance != existing:
        _save_summary_provenance(c, next_provenance)


@dataclass
class CapturedManifestState:
    active: ActiveManifest
    preserved_zh: list[str]
    preserved_en: list[str]
    preserved_en_snapshots: list[str]
    preserved_paths_by_date: dict[str, list[Path]]
    bootstrap_data_dir: Path
    provenance: dict[str, dict[str, str]]
    selection_fingerprints: dict[str, str]
    selection_changed_dates: set[str]
    temp_context: tempfile.TemporaryDirectory[str] | None = None

    def cleanup(self) -> None:
        if self.temp_context is not None:
            try:
                self.temp_context.cleanup()
            except OSError:
                pass
            self.temp_context = None


def _resolve_active_manifest(file_list_path: Path) -> ActiveManifest:
    _ensure_valid_public_destination(file_list_path)
    try:
        return detect_active_manifest(file_list_path)
    except DeliveryError as exc:
        raise PublisherError(str(exc)) from exc


def _capture_manifest_state(
    c: sqlite3.Connection,
    file_list_path: Path,
    data_dir: Path,
    selection_context: SelectionContext,
    active: ActiveManifest,
) -> CapturedManifestState:
    """Capture manifest entries, provenance, and preserved bytes under publish lock."""
    if active.format == "digest":
        manifest = active.digest or {"schema_version": 1, "dates": {}}
        temp_context = tempfile.TemporaryDirectory(prefix="arxiv-preserved-")
        temp_dir = Path(temp_context.name)
        all_zh: list[str] = []
        all_en: list[str] = []
        preserved_en_snapshots: list[str] = []
        provenance: dict[str, dict[str, str]] = {}
        preserved_paths: dict[str, list[Path]] = {}
        for date_str, entry in sorted(manifest["dates"].items()):
            locale_map: dict[str, str] = {}
            for locale, summary in sorted(entry["summaries"].items()):
                name = f"{date_str}_AI_enhanced_{locale}.jsonl"
                if locale == "Chinese":
                    all_zh.append(name)
                elif locale == "English":
                    all_en.append(name)
                prov = str(summary["provenance"])
                locale_map[locale] = prov
                try:
                    payload = read_object_bytes(data_dir, str(summary["digest"]))
                except DeliveryError as exc:
                    temp_context.cleanup()
                    raise PublisherError(str(exc)) from exc
                target = temp_dir / name
                target.write_bytes(payload)
                if prov == "preserved_snapshot":
                    preserved_paths.setdefault(date_str, []).append(target)
                    if locale == "English":
                        preserved_en_snapshots.append(name)
            provenance[date_str] = locale_map
        for paths in preserved_paths.values():
            paths.sort(key=lambda p: p.name)
        manifest_dates = sorted(manifest["dates"].keys())
        stored_fingerprints = _load_selection_fingerprints(c)
        fingerprints = _compute_selection_fingerprints(
            c, selection_context, manifest_dates
        )
        changed_dates = {
            date_str
            for date_str, fingerprint in fingerprints.items()
            if date_str in stored_fingerprints
            and stored_fingerprints[date_str] != fingerprint
        }
        return CapturedManifestState(
            active=active,
            preserved_zh=all_zh,
            preserved_en=all_en,
            preserved_en_snapshots=preserved_en_snapshots,
            preserved_paths_by_date=preserved_paths,
            bootstrap_data_dir=temp_dir,
            provenance=provenance,
            selection_fingerprints=fingerprints,
            selection_changed_dates=changed_dates,
            temp_context=temp_context,
        )
    preserved_zh, preserved_en = _read_existing_manifest(file_list_path, data_dir)
    provenance_initialized = _summary_provenance_exists(c)
    stored = _load_summary_provenance(c)
    dates: dict[str, set[str]] = {}
    for name in [*preserved_zh, *preserved_en]:
        info = _managed_summary_info(name)
        if info is not None:
            dates.setdefault(info[0], set()).add(info[1])
    updated: dict[str, dict[str, str]] = {}
    for date_str in sorted(dates):
        locales = dates[date_str]
        entry: dict[str, str] = {}
        if "Chinese" in locales:
            entry["Chinese"] = "preserved_snapshot"
        if "English" in locales:
            prior = stored.get(date_str, {}).get("English")
            if prior in ("db_published", "preserved_snapshot"):
                entry["English"] = prior
            elif provenance_initialized:
                entry["English"] = "db_published"
            else:
                entry["English"] = "preserved_snapshot"
        if entry:
            updated[date_str] = entry
    if not provenance_initialized and not updated:
        with write_tx(c):
            _save_summary_provenance(c, {})
    if updated != stored:
        with write_tx(c):
            _save_summary_provenance(c, updated)
    preserved_en_snapshots = [
        name
        for name in preserved_en
        if updated.get(name[:10], {}).get("English") == "preserved_snapshot"
    ]
    manifest_dates = sorted(dates.keys())
    stored_fingerprints = _load_selection_fingerprints(c)
    fingerprints = _compute_selection_fingerprints(
        c, selection_context, manifest_dates
    )
    changed_dates = {
        date_str
        for date_str, fingerprint in fingerprints.items()
        if date_str in stored_fingerprints
        and stored_fingerprints[date_str] != fingerprint
    }
    return CapturedManifestState(
        active=active,
        preserved_zh=preserved_zh,
        preserved_en=preserved_en,
        preserved_en_snapshots=preserved_en_snapshots,
        preserved_paths_by_date=_preserved_paths_by_date(
            preserved_zh, preserved_en_snapshots, data_dir
        ),
        bootstrap_data_dir=data_dir,
        provenance=updated,
        selection_fingerprints=fingerprints,
        selection_changed_dates=changed_dates,
    )


def _plan_date_inputs(
    captured: CapturedManifestState,
    paper_date: str,
    selected_rows: list[dict[str, Any]],
    *,
    replace_all: bool,
    dirty_token: int | None,
    evidence_token: int | None,
) -> tuple[list[dict[str, Any]], list[Path]]:
    """Choose the final summary locale inputs for one date under the publish lock."""
    provenance_en = captured.provenance.get(paper_date, {}).get("English")
    preserved_paths = list(
        captured.preserved_paths_by_date.get(paper_date, ())
    )
    english_name = f"{paper_date}_AI_enhanced_English.jsonl"
    if provenance_en == "preserved_snapshot":
        selection_changed = paper_date in captured.selection_changed_dates
        evidence_only = (
            dirty_token is not None
            and evidence_token == dirty_token
            and not selection_changed
        )
        if selected_rows and (replace_all or not evidence_only):
            replace_with_db = True
        else:
            replace_with_db = False
    elif provenance_en == "db_published":
        replace_with_db = True
    else:
        replace_with_db = bool(selected_rows)
    if replace_with_db:
        paths = [p for p in preserved_paths if p.name != english_name]
        return (list(selected_rows) if selected_rows else []), paths
    return [], preserved_paths


def _preserved_paths_by_date(
    preserved_zh: Iterable[str],
    preserved_en_snapshots: Iterable[str],
    data_dir: Path,
) -> dict[str, list[Path]]:
    result: dict[str, list[Path]] = {}
    for name in [*preserved_zh, *preserved_en_snapshots]:
        info = _managed_summary_info(str(name))
        if info is None:
            continue
        date_str, _locale = info
        path = data_dir / Path(str(name)).name
        if path.is_file():
            result.setdefault(date_str, []).append(path)
    for paths in result.values():
        paths.sort(key=lambda p: p.name)
    return result


def _write_temp_bytes(
    parent_dir: Path,
    prefix: str,
    suffix: str,
    payload: bytes,
) -> Path:
    last_exc: OSError | None = None
    for _ in range(16):
        candidate = parent_dir / f"{prefix}{secrets.token_hex(6)}{suffix}"
        try:
            fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError as exc:
            last_exc = exc
            continue
        try:
            os.fchmod(fd, 0o644)
            view = memoryview(payload)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short write")
                view = view[written:]
            os.fsync(fd)
        except BaseException:
            try:
                os.close(fd)
            except OSError:
                pass
            try:
                candidate.unlink()
            except OSError:
                pass
            raise
        os.close(fd)
        return candidate
    raise PublisherError(
        f"Failed to create exclusive temporary file in {parent_dir}: {last_exc}"
    )





def _read_dirty_tokens(c: sqlite3.Connection) -> list[tuple[str, int]]:
    return [
        (str(row["paper_date"]), int(row["updated_at"]))
        for row in c.execute(
            "SELECT paper_date, updated_at FROM publisher_dirty_dates ORDER BY paper_date"
        ).fetchall()
    ]


def _stage_rendered_date(
    rendered: Any,
    *,
    resolved_data_dir: Path,
    summary_temp_files: list[tuple[str, Path, Path]],
    evidence_temp_files: list[tuple[str, Path, Path]],
    report: RebuildReport,
) -> None:
    pdate = rendered.paper_date
    if rendered.should_write_summary:
        target_path = resolved_data_dir / rendered.summary_filename
        _ensure_valid_public_destination(target_path)
        tmp_path = _write_temp_bytes(
            resolved_data_dir, f".tmp-{pdate}-", ".jsonl", rendered.summary_bytes
        )
        summary_temp_files.append((pdate, tmp_path, target_path))
        report.rows_written += rendered.rows_written
    if rendered.should_write_evidence:
        target_path = resolved_data_dir / rendered.evidence_filename
        _ensure_valid_public_destination(target_path)
        tmp_path = _write_temp_bytes(
            resolved_data_dir,
            f".tmp-{pdate}-evidence-",
            ".json",
            rendered.evidence_bytes,
        )
        evidence_temp_files.append((pdate, tmp_path, target_path))


def _logical_commit_time_ms(
    as_of_ms: int | None, operation_start_mono: float | None
) -> int:
    base_ms = int(as_of_ms if as_of_ms is not None else time.time() * 1000)
    if operation_start_mono is None:
        return base_ms
    elapsed_ms = max(0, int((time.monotonic() - operation_start_mono) * 1000))
    return base_ms + elapsed_ms


def _clear_observed_dirty_tokens(
    c: sqlite3.Connection,
    observed_dirty: list[tuple[str, int]],
    *,
    clear_rebuild_pending: bool,
) -> None:
    for pdate, obs_ts in observed_dirty:
        c.execute(
            "DELETE FROM publisher_dirty_dates WHERE paper_date=? AND updated_at=?",
            (pdate, obs_ts),
        )
        clear_evidence_dirty_token(c, pdate, obs_ts)
    if clear_rebuild_pending:
        c.execute(
            "DELETE FROM schema_meta WHERE key IN ('publisher_rebuild_pending', 'publisher_rebuild_pending_dates')"
        )


def _commit_digest_publish(
    c: sqlite3.Connection,
    *,
    resolved_data_dir: Path,
    file_list_path: Path,
    temp_files: list[tuple[str, Path, Path]],
    evidence_files: list[tuple[str, Path, Path]],
    active_manifest: ActiveManifest | None,
    affected_dates: Iterable[str],
    replace_digest_all: bool,
    observed_dirty: list[tuple[str, int]],
    clear_rebuild_pending: bool,
    report: RebuildReport,
    rendered_memberships: Mapping[str, Any] | None,
    replace_membership: bool,
    as_of_ms: int | None,
    operation_start_mono: float | None = None,
    selection_fingerprints: Mapping[str, str] | None = None,
) -> None:
    """Install immutable objects, then replace and sync the digest manifest."""
    tmp_manifest: Path | None = None
    manifest_replaced = False
    all_temp_paths = [tmp_path for _, tmp_path, _ in temp_files] + [
        tmp_path for _, tmp_path, _ in evidence_files
    ]
    try:
        rendered_summaries: dict[str, str] = {}
        rendered_evidence: dict[str, str] = {}
        for pdate, tmp_path, _target_path in temp_files:
            payload = tmp_path.read_bytes()
            rendered_summaries[pdate] = install_object(
                resolved_data_dir, payload
            )
        for pdate, tmp_path, _target_path in evidence_files:
            payload = tmp_path.read_bytes()
            rendered_evidence[pdate] = install_object(
                resolved_data_dir, payload
            )
        sync_objects_dir(resolved_data_dir)
        active_digest = active_manifest.digest if active_manifest else None
        new_manifest = build_digest_manifest(
            active_digest,
            affected_dates=affected_dates,
            rendered_summaries=rendered_summaries,
            rendered_evidence=rendered_evidence,
            replace_all=replace_digest_all,
        )
        verify_manifest_objects(resolved_data_dir, new_manifest)
        manifest_payload = digest_manifest_bytes(new_manifest)
        tmp_manifest = _write_temp_bytes(
            file_list_path.parent,
            ".tmp-file-list-",
            ".json",
            manifest_payload,
        )
        _ensure_valid_public_destination(file_list_path)
        commit_time_ms = _logical_commit_time_ms(
            as_of_ms, operation_start_mono
        )
        with write_tx(c):
            update_unreferenced_objects(
                c,
                old_manifest=active_digest,
                new_manifest=new_manifest,
                now_ms=commit_time_ms,
            )
        _atomic_replace_text(tmp_manifest, file_list_path)
        tmp_manifest = None
        manifest_replaced = True
        report.dates_written.extend(sorted(set(str(d) for d in affected_dates)))
        report.evidence_written.extend(
            target_path.name for _, _, target_path in evidence_files
        )
        with write_tx(c):
            _clear_observed_dirty_tokens(
                c,
                observed_dirty,
                clear_rebuild_pending=clear_rebuild_pending,
            )
            if rendered_memberships is not None:
                promote_staged_membership(
                    c,
                    rendered_memberships,
                    replace_all=replace_membership,
                )
            if selection_fingerprints is not None:
                _save_selection_fingerprints_if_changed(
                    c,
                    selection_fingerprints,
                    new_manifest["dates"].keys(),
                )
    except BaseException:
        if not manifest_replaced:
            try:
                reconcile_object_tracking(
                    c,
                    data_dir=resolved_data_dir,
                    manifest=(
                        active_manifest.digest
                        if active_manifest and active_manifest.format == "digest"
                        else None
                    ),
                    now_ms=_logical_commit_time_ms(
                        as_of_ms, operation_start_mono
                    ),
                )
            except Exception:
                pass
        raise
    finally:
        if tmp_manifest is not None:
            try:
                if tmp_manifest.exists():
                    tmp_manifest.unlink()
            except OSError:
                pass
        for tmp_path in all_temp_paths:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass


def _commit_staged_publish(
    c: sqlite3.Connection,
    *,
    resolved_data_dir: Path,
    file_list_path: Path,
    temp_files: list[tuple[str, Path, Path]],
    evidence_temp_files: list[tuple[str, Path, Path]] | None = None,
    manifest_entries: list[str],
    prune_paths: list[Path],
    observed_dirty: list[tuple[str, int]],
    clear_rebuild_pending: bool,
    report: RebuildReport,
    rendered_memberships: Mapping[str, Any] | None = None,
    replace_membership: bool = False,
    manifest_format: str = "plaintext",
    active_manifest: ActiveManifest | None = None,
    affected_dates: Iterable[str] = (),
    replace_digest_all: bool = False,
    as_of_ms: int | None = None,
    operation_start_mono: float | None = None,
    selection_fingerprints: Mapping[str, str] | None = None,
) -> None:
    """Stage manifest, atomically swap files -> manifest -> prune -> guarded cleanup."""
    evidence_files = list(evidence_temp_files or [])
    if manifest_format == "digest":
        _commit_digest_publish(
            c,
            resolved_data_dir=resolved_data_dir,
            file_list_path=file_list_path,
            temp_files=temp_files,
            evidence_files=evidence_files,
            active_manifest=active_manifest,
            affected_dates=affected_dates,
            replace_digest_all=replace_digest_all,
            observed_dirty=observed_dirty,
            clear_rebuild_pending=clear_rebuild_pending,
            report=report,
            rendered_memberships=rendered_memberships,
            replace_membership=replace_membership,
            as_of_ms=as_of_ms,
            operation_start_mono=operation_start_mono,
            selection_fingerprints=selection_fingerprints,
        )
        return
    tmp_manifest: Path | None = None
    all_temp_paths = [tmp_path for _, tmp_path, _ in temp_files] + [
        tmp_path for _, tmp_path, _ in evidence_files
    ]
    try:
        tmp_manifest, mf = _open_exclusive_temp(
            file_list_path.parent, ".tmp-file-list-", ".txt"
        )
        try:
            mf.write(("\n".join(manifest_entries) + "\n") if manifest_entries else "")
            mf.flush()
            os.fsync(mf.fileno())
        finally:
            mf.close()

        _ensure_valid_public_destination(file_list_path)
        for _, _, target_path in temp_files:
            _ensure_valid_public_destination(target_path)
        for _, _, target_path in evidence_files:
            _ensure_valid_public_destination(target_path)

        written_dates: list[str] = []
        for pdate, tmp_path, target_path in temp_files:
            os.replace(tmp_path, target_path)
            if pdate not in written_dates:
                written_dates.append(pdate)
        for pdate, tmp_path, target_path in evidence_files:
            os.replace(tmp_path, target_path)
            report.evidence_written.append(target_path.name)
        if temp_files or evidence_files:
            _fsync_dir(resolved_data_dir)
        report.dates_written.extend(written_dates)

        _atomic_replace_text(tmp_manifest, file_list_path)
        tmp_manifest = None

        deleted_any = False
        for entry in prune_paths:
            if entry.is_file():
                entry.unlink()
                report.files_deleted.append(entry.name)
                deleted_any = True
        if deleted_any:
            _fsync_dir(resolved_data_dir)

        with write_tx(c):
            _clear_observed_dirty_tokens(
                c,
                observed_dirty,
                clear_rebuild_pending=clear_rebuild_pending,
            )
            if rendered_memberships is not None:
                promote_staged_membership(
                    c,
                    rendered_memberships,
                    replace_all=replace_membership,
                )
            _save_summary_provenance_if_changed(
                c,
                manifest_entries,
                {target_path.name for _, _, target_path in temp_files},
            )
            if selection_fingerprints is not None:
                manifest_dates = [
                    info[0]
                    for name in manifest_entries
                    for info in (_managed_summary_info(name),)
                    if info is not None
                ]
                _save_selection_fingerprints_if_changed(
                    c,
                    selection_fingerprints,
                    manifest_dates,
                )
    finally:
        if tmp_manifest is not None:
            try:
                if tmp_manifest.exists():
                    tmp_manifest.unlink()
            except OSError:
                pass
        for tmp_path in all_temp_paths:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass


def _resolve_publish_context(
    *,
    db_path: str | os.PathLike[str] | None,
    store_dir: str | os.PathLike[str] | None,
    data_dir: str | os.PathLike[str] | None,
    assets_dir: str | os.PathLike[str] | None,
    current_profile: str | None,
    legacy_profiles: list[str] | None,
) -> tuple[Path, Path, Path, Path, str, list[str], SelectionContext]:
    resolved_data_dir = get_data_dir(data_dir)
    resolved_assets_dir = get_assets_dir(assets_dir)
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    resolved_current = (
        current_profile
        or os.environ.get("PUBLISH_PROFILE", "").strip()
        or get_analysis_profile()
    )
    resolved_legacy = _validate_legacy_profiles(
        list(legacy_profiles) if legacy_profiles is not None else get_publish_legacy_profiles()
    )
    selection_context = resolve_selection_context(
        current_profile=resolved_current,
        legacy_profiles=resolved_legacy,
    )
    return (
        resolved_data_dir,
        resolved_assets_dir,
        resolved_store_dir,
        resolved_db_path,
        resolved_current,
        resolved_legacy,
        selection_context,
    )


def _prepare_public_dirs(resolved_data_dir: Path, resolved_assets_dir: Path) -> Path:
    if resolved_data_dir.exists() and not resolved_data_dir.is_dir():
        raise PublisherError(f"Managed data path is not a directory: {resolved_data_dir}")
    if resolved_assets_dir.exists() and not resolved_assets_dir.is_dir():
        raise PublisherError(f"Managed assets path is not a directory: {resolved_assets_dir}")
    resolved_data_dir.mkdir(parents=True, exist_ok=True)
    resolved_assets_dir.mkdir(parents=True, exist_ok=True)
    file_list_path = resolved_assets_dir / "file-list.txt"
    active = _resolve_active_manifest(file_list_path)
    if active.format == "plaintext":
        validate_existing_managed_jsonl(resolved_data_dir)
    return file_list_path


def _cleanup_temp_files(temp_files: list[tuple[str, Path, Path]]) -> None:
    for _, tmp_path, _ in temp_files:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass


_MAX_PUBLICATION_COVERAGE_RETRIES = 4


def _bootstrap_publication_state(
    c: sqlite3.Connection,
    *,
    preserved_zh: list[str],
    preserved_en: list[str],
    preserved_en_snapshot_names: set[str] | None = None,
    data_dir: Path,
    as_of_ms: int,
    policy: FreshnessPolicy | None,
) -> FreshnessPolicy:
    with write_tx(c):
        recovered_dates = recover_staged_membership(c)
        if recovered_dates:
            mark_dates_dirty(c, recovered_dates, as_of_ms)
        legacy_membership = legacy_manifest_membership(
            preserved_zh,
            preserved_en,
            data_dir,
            preserved_en_snapshot_names=preserved_en_snapshot_names,
        )
        if legacy_membership:
            newly_indexed = merge_active_membership(c, legacy_membership)
            if newly_indexed:
                evidence_dates = dates_with_retained_evidence(c, newly_indexed)
                if evidence_dates:
                    mark_dates_dirty(
                        c, evidence_dates, as_of_ms, evidence_only=True
                    )
        effective_policy, policy_changed = configure_publication_policy(c, policy)
        needs_reconcile = policy_changed or not freshness_reconciliation_complete(
            c, effective_policy
        )
    if needs_reconcile:
        with write_tx(c):
            reconcile_freshness_events(c, now_ms=as_of_ms)
            mark_freshness_reconciled(c, effective_policy)
    batches = 0
    while has_due_freshness_events(c, as_of_ms) and batches < 100_000:
        process_due_freshness_transitions(c, as_of_ms)
        batches += 1
    return effective_policy


def rebuild_all_from_db(
    conn: sqlite3.Connection | None = None,
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    data_dir: str | os.PathLike[str] | None = None,
    assets_dir: str | os.PathLike[str] | None = None,
    assume_locked: bool = False,
    current_profile: str | None = None,
    legacy_profiles: list[str] | None = None,
    now_ms: int | None = None,
    policy: FreshnessPolicy | None = None,
) -> RebuildReport:
    """Rebuild all managed summary and evidence files from one guarded snapshot."""
    (
        resolved_data_dir,
        resolved_assets_dir,
        resolved_store_dir,
        resolved_db_path,
        resolved_current,
        resolved_legacy,
        selection_context,
    ) = _resolve_publish_context(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile=current_profile,
        legacy_profiles=legacy_profiles,
    )

    def _run_with_lock() -> RebuildReport:
        file_list_path = _prepare_public_dirs(resolved_data_dir, resolved_assets_dir)
        owns_conn = conn is None
        c = conn if conn is not None else db_conn(
            db_path=resolved_db_path, store_dir=resolved_store_dir
        )
        report = RebuildReport()
        summary_temp_files: list[tuple[str, Path, Path]] = []
        evidence_temp_files: list[tuple[str, Path, Path]] = []
        observed_dirty: list[tuple[str, int]] = []
        rendered_memberships: dict[str, Any] = {}
        as_of_ms = int(now_ms if now_ms is not None else time.time() * 1000)
        operation_start_mono = time.monotonic()
        captured: CapturedManifestState | None = None

        try:
            active_manifest = _resolve_active_manifest(file_list_path)
            reconcile_object_tracking(
                c,
                data_dir=resolved_data_dir,
                manifest=(
                    active_manifest.digest
                    if active_manifest.format == "digest"
                    else None
                ),
                now_ms=as_of_ms,
            )
            captured = _capture_manifest_state(
                c,
                file_list_path,
                resolved_data_dir,
                selection_context,
                active_manifest,
            )
            preserved_zh = captured.preserved_zh
            preserved_en = captured.preserved_en
            preserved_en_snapshots = captured.preserved_en_snapshots
            preserved_map = captured.preserved_paths_by_date
            effective_policy = _bootstrap_publication_state(
                c,
                preserved_zh=preserved_zh,
                preserved_en=preserved_en,
                preserved_en_snapshot_names=set(preserved_en_snapshots),
                data_dir=captured.bootstrap_data_dir,
                as_of_ms=as_of_ms,
                policy=policy,
            )
            candidate_dates: list[str] | None = None
            candidate_rows_by_date: dict[str, list[dict[str, Any]]] | None = None
            for attempt in range(_MAX_PUBLICATION_COVERAGE_RETRIES):
                if candidate_dates is None or candidate_rows_by_date is None:
                    with read_tx(c):
                        preliminary_rows = [
                            dict(row)
                            for row in select_displayed_records(
                                c, selection_context
                            )
                        ]
                    candidate_rows_by_date = {}
                    for row in preliminary_rows:
                        candidate_rows_by_date.setdefault(
                            str(row["paper_date"]), []
                        ).append(row)
                    candidate_dates = sorted(
                        set(candidate_rows_by_date.keys())
                        | set(preserved_map.keys())
                    )
                staged: dict[str, Any] = {}
                candidate_inputs: dict[str, tuple[list[dict[str, Any]], list[Path]]] = {}
                for pdate in candidate_dates:
                    final_rows, final_paths = _plan_date_inputs(
                        captured,
                        pdate,
                        candidate_rows_by_date.get(pdate, []),
                        replace_all=True,
                        dirty_token=None,
                        evidence_token=None,
                    )
                    candidate_inputs[pdate] = (final_rows, final_paths)
                    staged[pdate] = merge_membership_sources(
                        final_rows, final_paths
                    )
                with write_tx(c):
                    replace_staged_membership(c, staged)
                retry_data: tuple[
                    list[str], dict[str, list[dict[str, Any]]]
                ] | None = None
                with read_tx(c):
                    snapshot_rows_by_date: dict[str, list[dict[str, Any]]] = {}
                    for row in select_displayed_records(c, selection_context):
                        snapshot_rows_by_date.setdefault(
                            str(row["paper_date"]), []
                        ).append(dict(row))
                    snapshot_dates = sorted(
                        set(snapshot_rows_by_date.keys())
                        | set(preserved_map.keys())
                    )
                    final_inputs: dict[str, tuple[list[dict[str, Any]], list[Path]]] = {}
                    for pdate in snapshot_dates:
                        final_inputs[pdate] = _plan_date_inputs(
                            captured,
                            pdate,
                            snapshot_rows_by_date.get(pdate, []),
                            replace_all=True,
                            dirty_token=None,
                            evidence_token=None,
                        )
                    membership, _has_state = load_fanout_membership(c)
                    covered = True
                    for pdate in snapshot_dates:
                        final_rows, final_paths = final_inputs[pdate]
                        if not membership_covers_rows(
                            membership,
                            paper_date=pdate,
                            rows=final_rows,
                            preserved_paths=final_paths,
                        ):
                            covered = False
                            break
                    if not covered:
                        retry_data = (snapshot_dates, snapshot_rows_by_date)
                    else:
                        observed_dirty = _read_dirty_tokens(c)
                        for pdate in snapshot_dates:
                            final_rows, final_paths = final_inputs[pdate]
                            rendered = render_date_publication(
                                c,
                                paper_date=pdate,
                                selection_context=selection_context,
                                preserved_paths=final_paths,
                                as_of_ms=as_of_ms,
                                policy=effective_policy,
                                rows=final_rows,
                                formatter=format_jsonl_record,
                            )
                            rendered_memberships[pdate] = rendered.membership
                            _stage_rendered_date(
                                rendered,
                                resolved_data_dir=resolved_data_dir,
                                summary_temp_files=summary_temp_files,
                                evidence_temp_files=evidence_temp_files,
                                report=report,
                            )
                if retry_data is not None:
                    candidate_dates, _retry_rows = retry_data
                    candidate_rows_by_date = None
                    if attempt == _MAX_PUBLICATION_COVERAGE_RETRIES - 1:
                        raise PublisherError(
                            "publication membership coverage did not converge"
                        )
                    continue
                break

            written_names = {
                target_path.name
                for _, _, target_path in summary_temp_files
            }
            written_evidence_names = {
                target_path.name
                for _, _, target_path in evidence_temp_files
            }
            report.chinese_preserved = list(preserved_zh)
            preserved_kept_names = set(preserved_zh) | set(preserved_en_snapshots)
            manifest_entries = sorted(preserved_kept_names | written_names)
            if captured.active.format == "digest":
                prune_paths: list[Path] = []
            else:
                prune_paths = [
                    entry
                    for entry in sorted(
                        resolved_data_dir.iterdir(), key=lambda p: p.name
                    )
                    if (
                        entry.is_file()
                        and (
                            (
                                parse_managed_english_filename(entry.name)
                                is not None
                                and entry.name not in written_names
                                and entry.name not in preserved_kept_names
                            )
                            or (
                                parse_evidence_filename(entry.name) is not None
                                and entry.name not in written_evidence_names
                            )
                        )
                    )
                ]
            _commit_staged_publish(
                c,
                resolved_data_dir=resolved_data_dir,
                file_list_path=file_list_path,
                temp_files=summary_temp_files,
                evidence_temp_files=evidence_temp_files,
                manifest_entries=manifest_entries,
                prune_paths=prune_paths,
                observed_dirty=observed_dirty,
                clear_rebuild_pending=True,
                report=report,
                rendered_memberships=rendered_memberships,
                replace_membership=True,
                manifest_format=captured.active.format,
                active_manifest=captured.active,
                affected_dates=snapshot_dates,
                replace_digest_all=True,
                as_of_ms=as_of_ms,
                operation_start_mono=operation_start_mono,
                selection_fingerprints=captured.selection_fingerprints,
            )
            return report
        except BaseException:
            _cleanup_temp_files(summary_temp_files)
            _cleanup_temp_files(evidence_temp_files)
            raise
        finally:
            if captured is not None:
                captured.cleanup()
            if owns_conn:
                c.close()

    if assume_locked:
        return _run_with_lock()

    with file_lock("publish", store_dir=resolved_store_dir):
        return _run_with_lock()


def drain_dirty_from_db(
    conn: sqlite3.Connection | None = None,
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    data_dir: str | os.PathLike[str] | None = None,
    assets_dir: str | os.PathLike[str] | None = None,
    assume_locked: bool = False,
    current_profile: str | None = None,
    legacy_profiles: list[str] | None = None,
    now_ms: int | None = None,
    policy: FreshnessPolicy | None = None,
) -> RebuildReport:
    """Publish dirty dates incrementally through the shared guarded renderer."""
    (
        resolved_data_dir,
        resolved_assets_dir,
        resolved_store_dir,
        resolved_db_path,
        resolved_current,
        resolved_legacy,
        selection_context,
    ) = _resolve_publish_context(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile=current_profile,
        legacy_profiles=legacy_profiles,
    )

    def _run_with_lock() -> RebuildReport:
        owns_conn = conn is None
        c = conn if conn is not None else db_conn(
            db_path=resolved_db_path, store_dir=resolved_store_dir
        )
        report = RebuildReport()
        summary_temp_files: list[tuple[str, Path, Path]] = []
        evidence_temp_files: list[tuple[str, Path, Path]] = []
        observed_dirty: list[tuple[str, int]] = []
        rendered_memberships: dict[str, Any] = {}
        as_of_ms = int(now_ms if now_ms is not None else time.time() * 1000)
        operation_start_mono = time.monotonic()
        captured: CapturedManifestState | None = None

        try:
            needs_full_rebuild = False
            with read_tx(c):
                pend_row = c.execute(
                    "SELECT value FROM schema_meta WHERE key = 'publisher_rebuild_pending'"
                ).fetchone()
                if pend_row is not None and str(pend_row["value"]).strip().lower() in (
                    "1",
                    "true",
                    "yes",
                ):
                    needs_full_rebuild = True
            if needs_full_rebuild:
                return rebuild_all_from_db(
                    c,
                    db_path=resolved_db_path,
                    store_dir=resolved_store_dir,
                    data_dir=resolved_data_dir,
                    assets_dir=resolved_assets_dir,
                    assume_locked=True,
                    current_profile=resolved_current,
                    legacy_profiles=resolved_legacy,
                    now_ms=as_of_ms,
                    policy=policy,
                )

            file_list_path = resolved_assets_dir / "file-list.txt"
            _ensure_valid_public_destination(file_list_path)
            active_manifest = _resolve_active_manifest(file_list_path)
            reconcile_object_tracking(
                c,
                data_dir=resolved_data_dir,
                manifest=(
                    active_manifest.digest
                    if active_manifest.format == "digest"
                    else None
                ),
                now_ms=as_of_ms,
            )
            captured = _capture_manifest_state(
                c,
                file_list_path,
                resolved_data_dir,
                selection_context,
                active_manifest,
            )
            pinned_zh = captured.preserved_zh
            pinned_en = captured.preserved_en
            pinned_en_snapshots = captured.preserved_en_snapshots
            preserved_map = captured.preserved_paths_by_date
            report.chinese_preserved = list(pinned_zh)
            effective_policy = _bootstrap_publication_state(
                c,
                preserved_zh=pinned_zh,
                preserved_en=pinned_en,
                preserved_en_snapshot_names=set(pinned_en_snapshots),
                data_dir=captured.bootstrap_data_dir,
                as_of_ms=as_of_ms,
                policy=policy,
            )
            with read_tx(c):
                planned_dirty = _read_dirty_tokens(c)
            if not planned_dirty:
                with write_tx(c):
                    _save_selection_fingerprints_if_changed(
                        c,
                        captured.selection_fingerprints,
                        captured.selection_fingerprints.keys(),
                    )
                return report
            file_list_path = _prepare_public_dirs(
                resolved_data_dir, resolved_assets_dir
            )

            candidate_dates = [pdate for pdate, _ in planned_dirty]
            candidate_rows_by_date: dict[str, list[dict[str, Any]]] | None = None
            candidate_evidence_tokens: dict[str, int] | None = None
            for attempt in range(_MAX_PUBLICATION_COVERAGE_RETRIES):
                if candidate_rows_by_date is None:
                    candidate_rows_by_date = {}
                    with read_tx(c):
                        planned_map = dict(_read_dirty_tokens(c))
                        candidate_evidence_tokens = load_evidence_dirty_tokens(c)
                        for pdate in candidate_dates:
                            ensure_managed_english_filename(
                                f"{pdate}_AI_enhanced_English.jsonl"
                            )
                            candidate_rows_by_date[pdate] = [
                                dict(row)
                                for row in select_displayed_records(
                                    c,
                                    selection_context,
                                    paper_date=pdate,
                                )
                            ]
                else:
                    planned_map = {}
                evidence_tokens = candidate_evidence_tokens or {}
                staged: dict[str, Any] = {}
                for pdate in candidate_dates:
                    dirty_token = planned_map.get(pdate)
                    final_rows, final_paths = _plan_date_inputs(
                        captured,
                        pdate,
                        candidate_rows_by_date.get(pdate, []),
                        replace_all=False,
                        dirty_token=dirty_token,
                        evidence_token=evidence_tokens.get(pdate),
                    )
                    staged[pdate] = merge_membership_sources(
                        final_rows, final_paths
                    )
                with write_tx(c):
                    replace_staged_membership(c, staged)
                retry_data: tuple[
                    list[str], dict[str, list[dict[str, Any]]]
                ] | None = None
                with read_tx(c):
                    observed_dirty = _read_dirty_tokens(c)
                    dirty_map = dict(observed_dirty)
                    live_evidence_tokens = load_evidence_dirty_tokens(c)
                    dirty_dates = [pdate for pdate, _ in observed_dirty]
                    snapshot_rows_by_date: dict[str, list[dict[str, Any]]] = {}
                    for pdate in dirty_dates:
                        ensure_managed_english_filename(
                            f"{pdate}_AI_enhanced_English.jsonl"
                        )
                        snapshot_rows_by_date[pdate] = [
                            dict(row)
                            for row in select_displayed_records(
                                c,
                                selection_context,
                                paper_date=pdate,
                            )
                        ]
                    final_inputs: dict[str, tuple[list[dict[str, Any]], list[Path]]] = {}
                    for pdate in dirty_dates:
                        final_inputs[pdate] = _plan_date_inputs(
                            captured,
                            pdate,
                            snapshot_rows_by_date.get(pdate, []),
                            replace_all=False,
                            dirty_token=dirty_map.get(pdate),
                            evidence_token=live_evidence_tokens.get(pdate),
                        )
                    membership, _has_state = load_fanout_membership(c)
                    covered = True
                    for pdate in dirty_dates:
                        final_rows, final_paths = final_inputs[pdate]
                        if not membership_covers_rows(
                            membership,
                            paper_date=pdate,
                            rows=final_rows,
                            preserved_paths=final_paths,
                        ):
                            covered = False
                            break
                    if not covered:
                        retry_data = (dirty_dates, snapshot_rows_by_date)
                    else:
                        for pdate in dirty_dates:
                            final_rows, final_paths = final_inputs[pdate]
                            rendered = render_date_publication(
                                c,
                                paper_date=pdate,
                                selection_context=selection_context,
                                preserved_paths=final_paths,
                                as_of_ms=as_of_ms,
                                policy=effective_policy,
                                rows=final_rows,
                                formatter=format_jsonl_record,
                            )
                            rendered_memberships[pdate] = rendered.membership
                            _stage_rendered_date(
                                rendered,
                                resolved_data_dir=resolved_data_dir,
                                summary_temp_files=summary_temp_files,
                                evidence_temp_files=evidence_temp_files,
                                report=report,
                            )
                if retry_data is not None:
                    candidate_dates, _retry_rows = retry_data
                    candidate_rows_by_date = None
                    candidate_evidence_tokens = None
                    if attempt == _MAX_PUBLICATION_COVERAGE_RETRIES - 1:
                        raise PublisherError(
                            "publication membership coverage did not converge"
                        )
                    continue
                break

            if not observed_dirty:
                _cleanup_temp_files(summary_temp_files)
                _cleanup_temp_files(evidence_temp_files)
                return report

            written_names = {
                target_path.name
                for _, _, target_path in summary_temp_files
            }
            written_evidence_names = {
                target_path.name
                for _, _, target_path in evidence_temp_files
            }
            dirty_filenames = {
                ensure_managed_english_filename(
                    f"{pdate}_AI_enhanced_English.jsonl"
                )
                for pdate, _ in observed_dirty
            }
            preserved_kept_names = set(pinned_zh) | set(pinned_en_snapshots)
            if captured.active.format == "digest":
                prune_paths: list[Path] = []
            else:
                prune_paths = [
                    resolved_data_dir / fname
                    for fname in sorted(dirty_filenames)
                    if fname not in written_names
                    and fname not in preserved_kept_names
                ]
                for pdate, _ in observed_dirty:
                    ename = evidence_filename_for_date(pdate)
                    if ename not in written_evidence_names:
                        prune_paths.append(resolved_data_dir / ename)
            unaffected_en = {
                name for name in pinned_en if name not in dirty_filenames
            }
            manifest_entries = sorted(
                preserved_kept_names | unaffected_en | written_names
            )

            _commit_staged_publish(
                c,
                resolved_data_dir=resolved_data_dir,
                file_list_path=file_list_path,
                temp_files=summary_temp_files,
                evidence_temp_files=evidence_temp_files,
                manifest_entries=manifest_entries,
                prune_paths=prune_paths,
                observed_dirty=observed_dirty,
                clear_rebuild_pending=False,
                report=report,
                rendered_memberships=rendered_memberships,
                replace_membership=False,
                manifest_format=captured.active.format,
                active_manifest=captured.active,
                affected_dates=[pdate for pdate, _ in observed_dirty],
                replace_digest_all=False,
                as_of_ms=as_of_ms,
                operation_start_mono=operation_start_mono,
                selection_fingerprints=captured.selection_fingerprints,
            )
            return report
        except BaseException:
            _cleanup_temp_files(summary_temp_files)
            _cleanup_temp_files(evidence_temp_files)
            raise
        finally:
            if captured is not None:
                captured.cleanup()
            if owns_conn:
                c.close()

    if assume_locked:
        return _run_with_lock()

    with file_lock("publish", store_dir=resolved_store_dir):
        return _run_with_lock()


def cutover_to_digest(**kwargs: Any) -> RebuildReport:
    from publisher.cutover import cutover_to_digest as _cutover

    return _cutover(**kwargs)


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="Publish SQLite analysis results to static JSONL")
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--rebuild-all", action="store_true", help="Full rebuild from SQLite")
    group.add_argument(
        "--drain-dirty",
        action="store_true",
        help="Publish dirty dates incrementally (or full rebuild if rebuild pending)",
    )
    group.add_argument(
        "--cutover-digest",
        action="store_true",
        help="Explicitly cut over an active plaintext manifest to digest delivery",
    )
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument("--data-dir", default=None, help="Path to data directory")
    ap.add_argument("--assets-dir", default=None, help="Path to assets directory")
    args = ap.parse_args(argv)

    if args.cutover_digest:
        fn = cutover_to_digest
    else:
        fn = rebuild_all_from_db if args.rebuild_all else drain_dirty_from_db
    rep = fn(
        db_path=args.db_path,
        store_dir=args.store_dir,
        data_dir=args.data_dir,
        assets_dir=args.assets_dir,
    )
    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
