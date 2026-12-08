"""Publisher for streaming SQLite analysis results into static JSONL snapshots."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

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
from storage.locks import file_lock
from storage.schema import parse_managed_english_filename

_MANAGED_ZH_RE = re.compile(r"^(?:data/)?(?P<name>\d{4}-\d{2}-\d{2}_AI_enhanced_Chinese\.jsonl)$")
_FALLBACK_ID_RE = re.compile(r'"id"\s*:\s*"([^"]+)"')
_REQUIRED_CORE_AI_KEYS = ("tldr", "motivation", "method", "result", "conclusion")
_TOP_LEVEL_META_KEYS = {"topic", "relevance_reason", "deep", "trend_tags"}

_APPENDIX_C_BASE_SQL = """
WITH candidates AS (
    SELECT
        r.arxiv_id,
        r.version,
        r.analysis_profile,
        r.decision,
        r.relevance,
        r.payload_json,
        r.updated_at,
        CASE WHEN r.analysis_profile = :current_profile THEN 1 ELSE 0 END AS is_current,
        CASE
            WHEN r.analysis_profile = :current_profile THEN 0
            ELSE 1 + lp.key
        END AS profile_rank
    FROM analysis_results r
    LEFT JOIN json_each(:legacy_profiles_json) lp
           ON lp.value = r.analysis_profile
    WHERE r.analysis_profile = :current_profile
       OR r.analysis_profile IN (
            SELECT value FROM json_each(:legacy_profiles_json)
       )
),
ranked AS (
    SELECT
        c.*,
        ROW_NUMBER() OVER (
            PARTITION BY c.arxiv_id
            ORDER BY
                c.is_current DESC,
                CASE WHEN c.is_current = 1 THEN c.version END DESC,
                CASE WHEN c.is_current = 0 THEN c.version END DESC,
                c.profile_rank ASC,
                c.updated_at DESC,
                c.analysis_profile ASC
        ) AS rn
    FROM candidates c
)
SELECT
    p.arxiv_id,
    p.paper_date,
    pv.version,
    pv.title,
    pv.summary,
    pv.authors_json,
    p.categories_json,
    p.primary_category,
    p.abs_url AS abs,
    p.pdf_url AS pdf,
    x.payload_json,
    x.decision,
    x.relevance,
    x.analysis_profile
FROM ranked x
JOIN papers p
  ON p.arxiv_id = x.arxiv_id
JOIN paper_versions pv
  ON pv.arxiv_id = x.arxiv_id
 AND pv.version = x.version
WHERE x.rn = 1
  AND x.decision IN ('INCLUDE','UNCERTAIN')
{date_filter}
ORDER BY p.paper_date, x.relevance DESC, p.arxiv_id
"""


class PublisherError(RuntimeError):
    """Raised when publishing fails validation or file operations."""


@dataclass
class RebuildReport:
    dates_written: list[str] = field(default_factory=list)
    rows_written: int = 0
    files_deleted: list[str] = field(default_factory=list)
    chinese_preserved: list[str] = field(default_factory=list)


def ensure_managed_english_filename(filename: str) -> str:
    """Validate that target filename is strictly a calendar-valid managed English JSONL file."""
    if parse_managed_english_filename(filename) is None:
        raise PublisherError(
            f"Refusing unmanaged filename {filename!r}; expected calendar-valid YYYY-MM-DD_AI_enhanced_English.jsonl"
        )
    return filename


def validate_existing_managed_jsonl(data_dir: str | os.PathLike[str]) -> int:
    """Stream and validate all existing managed English JSONL files fail-closed."""
    resolved = Path(data_dir)
    if not resolved.is_dir():
        return 0
    files_checked = 0
    for entry in sorted(resolved.iterdir(), key=lambda p: p.name):
        if not entry.is_file():
            continue
        if parse_managed_english_filename(entry.name) is None:
            continue
        files_checked += 1
        with entry.open("r", encoding="utf-8") as fh:
            for line_no, raw_line in enumerate(fh, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError as exc:
                    m = _FALLBACK_ID_RE.search(line)
                    hint_id = m.group(1) if m else "unknown"
                    raise PublisherError(
                        f"Malformed managed JSONL at {entry}:{line_no} (id={hint_id}): {exc}"
                    ) from exc
                if not isinstance(obj, dict):
                    raise PublisherError(
                        f"Malformed managed JSONL at {entry}:{line_no} (id=unknown): expected JSON object"
                    )
                paper_id = obj.get("id")
                if not paper_id:
                    raise PublisherError(
                        f"Malformed managed JSONL at {entry}:{line_no} (id=missing): missing 'id'"
                    )
                if not isinstance(obj.get("categories"), list) or not obj["categories"]:
                    raise PublisherError(
                        f"Malformed managed JSONL at {entry}:{line_no} (id={paper_id}): invalid categories"
                    )
                if not isinstance(obj.get("AI"), dict):
                    raise PublisherError(
                        f"Malformed managed JSONL at {entry}:{line_no} (id={paper_id}): invalid AI object"
                    )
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


def format_jsonl_record(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    """Convert a selected SQLite row into the frontend JSONL contract dict."""
    try:
        authors = json.loads(row["authors_json"])
    except Exception as exc:
        raise PublisherError(f"Invalid authors_json for {row['arxiv_id']}: {exc}") from exc
    if not isinstance(authors, list):
        authors = [str(authors)]

    try:
        cats = json.loads(row["categories_json"])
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
        payload = json.loads(row["payload_json"])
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
    if raw_rel is None:
        relevance_score: int | float | None = None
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

    record: dict[str, Any] = {
        "id": row["arxiv_id"],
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
        "deep": deep,
        "trend_tags": trend_tags,
    }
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
    if not isinstance(record["trend_tags"], list):
        raise PublisherError("trend_tags must be a list")
    rel = record["relevance_score"]
    if rel is not None and (isinstance(rel, bool) or not isinstance(rel, (int, float))):
        raise PublisherError("relevance_score must be int, float, or null")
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


def _read_preserved_chinese_entries(file_list_path: Path, data_dir: Path) -> list[str]:
    if not file_list_path.is_file():
        return []
    preserved: list[str] = []
    seen: set[str] = set()
    for line in file_list_path.read_text(encoding="utf-8").splitlines():
        m = _MANAGED_ZH_RE.match(line.strip())
        if not m:
            continue
        name = m.group("name")
        if name not in seen and (data_dir / name).is_file():
            seen.add(name)
            preserved.append(name)
    return preserved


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
) -> RebuildReport:
    """Rebuild all managed English JSONL files and assets/file-list.txt from one snapshot."""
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

    def _run_with_lock() -> RebuildReport:
        resolved_data_dir.mkdir(parents=True, exist_ok=True)
        resolved_assets_dir.mkdir(parents=True, exist_ok=True)

        # Fail closed on any malformed existing managed English JSONL before touching any output.
        validate_existing_managed_jsonl(resolved_data_dir)

        owns_conn = conn is None
        c = conn if conn is not None else db_conn(db_path=resolved_db_path)
        report = RebuildReport()
        temp_files: list[tuple[str, Path, Path]] = []
        observed_dirty: list[tuple[str, int]] = []
        active_fh = None
        current_date: str | None = None

        try:
            with read_tx(c):
                observed_dirty = [
                    (r["paper_date"], int(r["updated_at"]))
                    for r in c.execute(
                        "SELECT paper_date, updated_at FROM publisher_dirty_dates ORDER BY paper_date"
                    ).fetchall()
                ]
                sql = _APPENDIX_C_BASE_SQL.format(date_filter="")
                cur = c.execute(
                    sql,
                    {
                        "current_profile": resolved_current,
                        "legacy_profiles_json": json.dumps(resolved_legacy),
                    },
                )
                for row in cur:
                    pdate = row["paper_date"]
                    if pdate != current_date:
                        if active_fh is not None:
                            active_fh.flush()
                            os.fsync(active_fh.fileno())
                            active_fh.close()
                            active_fh = None
                        current_date = pdate
                        target_name = ensure_managed_english_filename(
                            f"{pdate}_AI_enhanced_English.jsonl"
                        )
                        tmp_path = resolved_data_dir / f".tmp-{pdate}.jsonl"
                        target_path = resolved_data_dir / target_name
                        active_fh = tmp_path.open("w", encoding="utf-8")
                        temp_files.append((pdate, tmp_path, target_path))

                    rec = format_jsonl_record(row)
                    active_fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    report.rows_written += 1

                if active_fh is not None:
                    active_fh.flush()
                    os.fsync(active_fh.fileno())
                    active_fh.close()
                    active_fh = None

            # Snapshot committed cleanly; now perform atomic replacements.
            written_names: set[str] = set()
            for pdate, tmp_path, target_path in temp_files:
                os.replace(tmp_path, target_path)
                report.dates_written.append(pdate)
                written_names.add(target_path.name)
            if temp_files:
                _fsync_dir(resolved_data_dir)

            file_list_path = resolved_assets_dir / "file-list.txt"
            preserved_zh = _read_preserved_chinese_entries(file_list_path, resolved_data_dir)
            report.chinese_preserved = list(preserved_zh)
            manifest_entries = sorted(set(preserved_zh) | written_names)

            tmp_manifest = resolved_assets_dir / ".tmp-file-list.txt"
            tmp_manifest.write_text(
                ("\n".join(manifest_entries) + "\n") if manifest_entries else "",
                encoding="utf-8",
            )
            _atomic_replace_text(tmp_manifest, file_list_path)

            # Prune unreferenced managed English files only AFTER manifest replacement.
            for entry in sorted(resolved_data_dir.iterdir(), key=lambda p: p.name):
                if (
                    entry.is_file()
                    and parse_managed_english_filename(entry.name) is not None
                    and entry.name not in written_names
                ):
                    entry.unlink()
                    report.files_deleted.append(entry.name)

            # Conditionally clear observed dirty rows and pending rebuild flag.
            with write_tx(c):
                for pdate, obs_ts in observed_dirty:
                    c.execute(
                        "DELETE FROM publisher_dirty_dates WHERE paper_date=? AND updated_at=?",
                        (pdate, obs_ts),
                    )
                c.execute(
                    "DELETE FROM schema_meta WHERE key IN ('publisher_rebuild_pending', 'publisher_rebuild_pending_dates')"
                )

            return report
        except BaseException:
            if active_fh is not None:
                try:
                    active_fh.close()
                except OSError:
                    pass
            for _, tmp_path, _ in temp_files:
                try:
                    if tmp_path.exists():
                        tmp_path.unlink()
                except OSError:
                    pass
            raise
        finally:
            if owns_conn:
                c.close()

    if assume_locked:
        return _run_with_lock()

    lock_dir = (
        resolved_db_path.parent
        if db_path is not None and store_dir is None
        else resolved_store_dir
    )
    with file_lock("publish", store_dir=lock_dir):
        return _run_with_lock()


def main() -> int:
    import argparse

    ap = argparse.ArgumentParser(description="Publish SQLite analysis results to static JSONL")
    ap.add_argument("--rebuild-all", action="store_true", help="Full rebuild from SQLite")
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument("--data-dir", default=None, help="Path to data directory")
    ap.add_argument("--assets-dir", default=None, help="Path to assets directory")
    args = ap.parse_args()

    if not args.rebuild_all:
        ap.error("Specify --rebuild-all")

    rep = rebuild_all_from_db(
        db_path=args.db_path,
        store_dir=args.store_dir,
        data_dir=args.data_dir,
        assets_dir=args.assets_dir,
    )
    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
