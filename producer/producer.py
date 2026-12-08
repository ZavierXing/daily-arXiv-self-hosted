"""Official arXiv API Producer with bounded staging, window splitting, and atomic WAL ingest."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import sqlite3
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

import arxiv

from storage.config import (
    get_analysis_profile,
    get_db_path,
    get_repo_root,
    get_store_dir,
)
from storage.db import conn as db_conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database
from storage.schema import (
    compute_content_hash,
    dumps_json_strict,
    parse_arxiv_id_version,
    parse_json_strict,
)

logger = logging.getLogger(__name__)

DEFAULT_CATEGORIES = (
    "cs.LG",
    "cs.DC",
    "cs.AR",
    "cs.PF",
    "cs.AI",
    "cs.PL",
    "cs.OS",
    "cs.CL",
    "cs.NI",
    "cs.CE",
    "cs.SE",
)
DEFAULT_CATEGORY_INITIAL_LOOKBACK_DAYS = 3
DEFAULT_PRODUCER_OVERLAP_DAYS = 3
DEFAULT_MAX_RESULTS_PER_WINDOW = 5000
DEFAULT_WINDOW_OVERLAP_SECONDS = 60
DEFAULT_MAX_WINDOW_SPLIT_DEPTH = 8
DEFAULT_STAGING_TTL_HOURS = 24
STAGING_PAGE_SIZE = 200
MIN_ARXIV_DELAY_SECONDS = 3.0


class ProducerError(RuntimeError):
    """Base error raised on invalid Producer configuration or runtime failures."""


class CoverageError(ProducerError):
    """Raised when arXiv window or fallback coverage cannot be proven complete."""


@dataclass(frozen=True)
class ProducerConfig:
    categories: tuple[str, ...]
    initial_lookback_days: int = DEFAULT_CATEGORY_INITIAL_LOOKBACK_DAYS
    overlap_days: int = DEFAULT_PRODUCER_OVERLAP_DAYS
    max_results_per_window: int = DEFAULT_MAX_RESULTS_PER_WINDOW
    window_overlap_seconds: int = DEFAULT_WINDOW_OVERLAP_SECONDS
    max_window_split_depth: int = DEFAULT_MAX_WINDOW_SPLIT_DEPTH
    staging_ttl_hours: int = DEFAULT_STAGING_TTL_HOURS
    update_strategy: str = "sort_fallback"  # "sort_fallback" | "range"
    delay_seconds: float = MIN_ARXIV_DELAY_SECONDS


@dataclass
class ProducerReport:
    run_id: str
    categories: list[str] = field(default_factory=list)
    staged_rows: int = 0
    papers_inserted: int = 0
    papers_updated: int = 0
    versions_inserted: int = 0
    jobs_enqueued: int = 0
    jobs_superseded: int = 0
    version_conflicts: int = 0
    dirty_dates_marked: int = 0
    windows_queried: int = 0
    windows_split: int = 0
    warnings: list[str] = field(default_factory=list)


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _dt_to_ms(dt: datetime) -> int:
    aware = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return int(aware.timestamp() * 1000)


def _ms_to_dt(ts_ms: int) -> datetime:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)


def _collapse_ws(text: Any) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def _parse_pos_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
    except ValueError as exc:
        raise ProducerError(f"{name} must be an integer, got {raw!r}") from exc
    if val <= 0:
        raise ProducerError(f"{name} must be > 0, got {val}")
    return val


def _parse_nonneg_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
    except ValueError as exc:
        raise ProducerError(f"{name} must be an integer, got {raw!r}") from exc
    if val < 0:
        raise ProducerError(f"{name} must be >= 0, got {val}")
    return val


def _load_categories(override: list[str] | tuple[str, ...] | None = None) -> tuple[str, ...]:
    if override is not None:
        cats = tuple(dict.fromkeys(str(c).strip() for c in override if str(c).strip()))
        if not cats:
            raise ProducerError("Category list must not be empty")
        return cats

    env_cats = os.environ.get("CATEGORIES", "").strip()
    if env_cats:
        cats = tuple(dict.fromkeys(c.strip() for c in env_cats.split(",") if c.strip()))
        if cats:
            return cats

    cfg_path = get_repo_root() / "daily_arxiv" / "config.yaml"
    if cfg_path.is_file():
        parsed: list[str] = []
        in_cats = False
        for raw_line in cfg_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.split("#", 1)[0].rstrip()
            if re.match(r"^\s*categories\s*:", line):
                in_cats = True
                continue
            if in_cats:
                m = re.match(r"^\s*-\s*([A-Za-z0-9._-]+)\s*$", line)
                if m:
                    parsed.append(m.group(1))
                elif line.strip():
                    in_cats = False
        if parsed:
            return tuple(dict.fromkeys(parsed))

    return DEFAULT_CATEGORIES


def load_producer_config(
    *,
    categories: list[str] | tuple[str, ...] | None = None,
    update_strategy: str | None = None,
) -> ProducerConfig:
    strategy = (
        update_strategy
        or os.environ.get("PRODUCER_UPDATE_STRATEGY", "").strip()
        or "sort_fallback"
    )
    if strategy not in ("sort_fallback", "range"):
        raise ProducerError(
            f"Unsupported update_strategy {strategy!r}; expected 'sort_fallback' or 'range'"
        )
    raw_delay = os.environ.get("ARXIV_DELAY_SECONDS", "").strip()
    delay = MIN_ARXIV_DELAY_SECONDS
    if raw_delay:
        try:
            delay_val = float(raw_delay)
        except ValueError as exc:
            raise ProducerError(f"ARXIV_DELAY_SECONDS must be numeric, got {raw_delay!r}") from exc
        if not math.isfinite(delay_val):
            raise ProducerError(f"ARXIV_DELAY_SECONDS must be finite, got {raw_delay!r}")
        delay = max(MIN_ARXIV_DELAY_SECONDS, delay_val)

    return ProducerConfig(
        categories=_load_categories(categories),
        initial_lookback_days=_parse_pos_int(
            "CATEGORY_INITIAL_LOOKBACK_DAYS", DEFAULT_CATEGORY_INITIAL_LOOKBACK_DAYS
        ),
        overlap_days=_parse_pos_int("PRODUCER_OVERLAP_DAYS", DEFAULT_PRODUCER_OVERLAP_DAYS),
        max_results_per_window=_parse_pos_int(
            "MAX_RESULTS_PER_WINDOW", DEFAULT_MAX_RESULTS_PER_WINDOW
        ),
        window_overlap_seconds=_parse_nonneg_int(
            "WINDOW_OVERLAP_SECONDS", DEFAULT_WINDOW_OVERLAP_SECONDS
        ),
        max_window_split_depth=_parse_pos_int(
            "MAX_WINDOW_SPLIT_DEPTH", DEFAULT_MAX_WINDOW_SPLIT_DEPTH
        ),
        staging_ttl_hours=_parse_pos_int("STAGING_TTL_HOURS", DEFAULT_STAGING_TTL_HOURS),
        update_strategy=strategy,
        delay_seconds=delay,
    )


def _format_arxiv_minute_bounds(start_dt: datetime, end_dt: datetime) -> tuple[str, str]:
    """Convert UTC datetimes into inclusive arXiv minute bounds covering sub-minute endpoints."""
    s_utc = start_dt.replace(tzinfo=timezone.utc) if start_dt.tzinfo is None else start_dt.astimezone(timezone.utc)
    e_utc = end_dt.replace(tzinfo=timezone.utc) if end_dt.tzinfo is None else end_dt.astimezone(timezone.utc)

    start_min = s_utc.replace(second=0, microsecond=0)
    if e_utc.second > 0 or e_utc.microsecond > 0:
        end_min = e_utc.replace(second=0, microsecond=0) + timedelta(minutes=1)
    else:
        end_min = e_utc.replace(second=0, microsecond=0)
    if end_min <= start_min:
        end_min = start_min + timedelta(minutes=1)
    return start_min.strftime("%Y%m%d%H%M"), end_min.strftime("%Y%m%d%H%M")


def _extract_result_record(result: Any) -> dict[str, Any]:
    raw_id = result.get_short_id() if callable(getattr(result, "get_short_id", None)) else getattr(result, "entry_id", "")
    base_id, version, has_explicit = parse_arxiv_id_version(str(raw_id))
    if not has_explicit or version < 1:
        raise ProducerError(f"Expected explicit version >= 1 in arXiv result id {raw_id!r}")

    title = _collapse_ws(getattr(result, "title", ""))
    summary = _collapse_ws(getattr(result, "summary", ""))
    raw_authors = getattr(result, "authors", None) or []
    authors = [
        _collapse_ws(getattr(a, "name", a))
        for a in raw_authors
        if _collapse_ws(getattr(a, "name", a))
    ]
    raw_cats = [str(c).strip() for c in (getattr(result, "categories", None) or []) if str(c).strip()]
    primary_cat = str(getattr(result, "primary_category", None) or "").strip()
    if not primary_cat and raw_cats:
        primary_cat = raw_cats[0]
    if not primary_cat:
        raise ProducerError(f"Result {raw_id!r} missing primary_category and categories")
    cats = [primary_cat] + [c for c in raw_cats if c != primary_cat]

    pub_dt = getattr(result, "published", None)
    upd_dt = getattr(result, "updated", None) or pub_dt
    if not isinstance(pub_dt, datetime) or not isinstance(upd_dt, datetime):
        raise ProducerError(f"Result {raw_id!r} missing published/updated datetime")

    return {
        "arxiv_id": base_id,
        "version": version,
        "title": title,
        "summary": summary,
        "authors_json": dumps_json_strict(authors),
        "content_hash": compute_content_hash(title, summary, authors),
        "arxiv_published_at": _dt_to_ms(pub_dt),
        "arxiv_updated_at": _dt_to_ms(upd_dt),
        "updated_dt": upd_dt.replace(tzinfo=timezone.utc) if upd_dt.tzinfo is None else upd_dt.astimezone(timezone.utc),
        "primary_category": primary_cat,
        "categories_json": dumps_json_strict(cats),
    }


def _flush_staging_batch(
    c: sqlite3.Connection,
    run_id: str,
    category: str,
    batch: list[dict[str, Any]],
    fetched_ms: int,
) -> int:
    if not batch:
        return 0
    rows = [
        (
            run_id,
            category,
            item["arxiv_id"],
            item["version"],
            item["title"],
            item["summary"],
            item["authors_json"],
            item["content_hash"],
            item["arxiv_published_at"],
            item["arxiv_updated_at"],
            item["primary_category"],
            item["categories_json"],
            fetched_ms,
        )
        for item in batch
    ]
    with write_tx(c):
        c.executemany(
            """INSERT INTO staging_papers (
                run_id, category, arxiv_id, version, title, summary, authors_json,
                content_hash, arxiv_published_at, arxiv_updated_at,
                primary_category, categories_json, source_fetched_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (run_id, category, arxiv_id, version) DO UPDATE SET
                title = excluded.title,
                summary = excluded.summary,
                authors_json = excluded.authors_json,
                content_hash = excluded.content_hash,
                arxiv_published_at = excluded.arxiv_published_at,
                arxiv_updated_at = excluded.arxiv_updated_at,
                primary_category = excluded.primary_category,
                categories_json = excluded.categories_json,
                source_fetched_at = excluded.source_fetched_at""",
            rows,
        )
    return len(rows)


def _fetch_date_window(
    c: sqlite3.Connection,
    client: Any,
    run_id: str,
    category: str,
    date_field: str,
    start_dt: datetime,
    end_dt: datetime,
    cfg: ProducerConfig,
    report: ProducerReport,
    *,
    depth: int = 0,
) -> None:
    """Recursively fetch one splittable date-range window with bounded staging commits."""
    start_str, end_str = _format_arxiv_minute_bounds(start_dt, end_dt)
    sort_by = (
        arxiv.SortCriterion.SubmittedDate
        if date_field == "submittedDate"
        else arxiv.SortCriterion.LastUpdatedDate
    )
    search = arxiv.Search(
        query=f"cat:{category} AND {date_field}:[{start_str} TO {end_str}]",
        max_results=cfg.max_results_per_window,
        sort_by=sort_by,
        sort_order=arxiv.SortOrder.Descending,
    )

    report.windows_queried += 1
    count = 0
    batch: list[dict[str, Any]] = []
    cap_hit = False

    try:
        for res in client.results(search):
            rec = _extract_result_record(res)
            count += 1
            batch.append(rec)
            if len(batch) >= STAGING_PAGE_SIZE:
                report.staged_rows += _flush_staging_batch(
                    c, run_id, category, batch, _dt_to_ms(_now_utc())
                )
                batch.clear()
            if count >= cfg.max_results_per_window:
                cap_hit = True
                break
        if batch and not cap_hit:
            report.staged_rows += _flush_staging_batch(
                c, run_id, category, batch, _dt_to_ms(_now_utc())
            )
            batch.clear()
        elif batch and cap_hit:
            # Do not discard valid already-read rows, or wait to stage from split windows cleanly.
            report.staged_rows += _flush_staging_batch(
                c, run_id, category, batch, _dt_to_ms(_now_utc())
            )
            batch.clear()
    except ProducerError:
        raise
    except Exception as exc:
        raise CoverageError(
            f"arXiv {date_field} fetch failed for category={category} "
            f"[{start_dt.isoformat()}, {end_dt.isoformat()}] after {count} item(s): {exc}"
        ) from exc

    if not cap_hit:
        return

    span = end_dt - start_dt
    if depth >= cfg.max_window_split_depth or span <= timedelta(minutes=1):
        raise CoverageError(
            f"Window saturated (>= {cfg.max_results_per_window}) for category={category} "
            f"{date_field} at depth={depth} [{start_dt.isoformat()}, {end_dt.isoformat()}]"
        )

    mid_dt = start_dt + (span / 2)
    left_end = min(end_dt, mid_dt + timedelta(seconds=cfg.window_overlap_seconds))
    if (left_end - start_dt) >= span:
        left_end = mid_dt
    if left_end <= start_dt or mid_dt >= end_dt:
        raise CoverageError(
            f"Unsplittable window for category={category} {date_field} "
            f"at depth={depth} [{start_dt.isoformat()}, {end_dt.isoformat()}]"
        )

    report.windows_split += 1
    _fetch_date_window(
        c, client, run_id, category, date_field, start_dt, left_end, cfg, report, depth=depth + 1
    )
    _fetch_date_window(
        c, client, run_id, category, date_field, mid_dt, end_dt, cfg, report, depth=depth + 1
    )


def _fetch_descending_update_fallback(
    c: sqlite3.Connection,
    client: Any,
    run_id: str,
    category: str,
    target_lower_bound: datetime,
    cfg: ProducerConfig,
    report: ProducerReport,
) -> None:
    """Scan cat:<category> sorted descending by LastUpdatedDate; MUST NOT time-split on cap."""
    lower_utc = (
        target_lower_bound.replace(tzinfo=timezone.utc)
        if target_lower_bound.tzinfo is None
        else target_lower_bound.astimezone(timezone.utc)
    )
    search = arxiv.Search(
        query=f"cat:{category}",
        max_results=cfg.max_results_per_window,
        sort_by=arxiv.SortCriterion.LastUpdatedDate,
        sort_order=arxiv.SortOrder.Descending,
    )

    report.windows_queried += 1
    count = 0
    batch: list[dict[str, Any]] = []
    oldest_updated: datetime | None = None
    crossed_below_bound = False

    try:
        for res in client.results(search):
            rec = _extract_result_record(res)
            count += 1
            upd_dt = rec["updated_dt"]
            if oldest_updated is None or upd_dt < oldest_updated:
                oldest_updated = upd_dt

            if upd_dt < lower_utc:
                crossed_below_bound = True
                break

            batch.append(rec)
            if len(batch) >= STAGING_PAGE_SIZE:
                report.staged_rows += _flush_staging_batch(
                    c, run_id, category, batch, _dt_to_ms(_now_utc())
                )
                batch.clear()

            if count >= cfg.max_results_per_window:
                break

        if batch:
            report.staged_rows += _flush_staging_batch(
                c, run_id, category, batch, _dt_to_ms(_now_utc())
            )
            batch.clear()
    except ProducerError:
        raise
    except Exception as exc:
        raise CoverageError(
            f"arXiv fallback update scan failed for category={category} "
            f"target_lower_bound={lower_utc.isoformat()} after {count} item(s): {exc}"
        ) from exc

    if crossed_below_bound or count < cfg.max_results_per_window:
        return

    oldest_iso = oldest_updated.isoformat() if oldest_updated is not None else "none"
    raise CoverageError(
        f"Fallback sortBy=lastUpdatedDate saturated ({count}/{cfg.max_results_per_window}) for "
        f"category={category} without crossing below target_lower_bound: "
        f"gap=[{lower_utc.isoformat()}, {oldest_iso}]"
    )


def _merge_categories_union(rows: list[sqlite3.Row]) -> tuple[str, str]:
    """Combine primary and secondary categories deterministically across staged category rows."""
    primary = ""
    ordered_cats: list[str] = []
    seen: set[str] = set()
    for r in rows:
        p = str(r["primary_category"] or "").strip()
        if not primary and p:
            primary = p
        cats = parse_json_strict(r["categories_json"])
        for c_item in cats:
            cs = str(c_item).strip()
            if cs and cs not in seen:
                seen.add(cs)
                ordered_cats.append(cs)
    if primary:
        final_cats = [primary] + [c for c in ordered_cats if c != primary]
    else:
        final_cats = ordered_cats
        primary = final_cats[0] if final_cats else ""
    return primary, dumps_json_strict(final_cats)


def _upsert_dirty_date(c: sqlite3.Connection, paper_date: str, now_ms: int) -> bool:
    cur = c.execute(
        """INSERT INTO publisher_dirty_dates (paper_date, updated_at)
           VALUES (?, ?)
           ON CONFLICT (paper_date) DO UPDATE SET
               updated_at = MAX(excluded.updated_at, publisher_dirty_dates.updated_at + 1)""",
        (paper_date, now_ms),
    )
    return cur.rowcount > 0


def _apply_staged_ingest(
    c: sqlite3.Connection,
    run_id: str,
    category_watermarks_ms: dict[str, int],
    current_profile: str,
    now_ms: int,
    report: ProducerReport,
) -> None:
    """Atomically apply staged versions/metadata, jobs, superseding, dirty dates, and watermarks."""
    staged_rows = c.execute(
        """SELECT * FROM staging_papers
           WHERE run_id = ?
           ORDER BY arxiv_id ASC, version ASC, category ASC""",
        (run_id,),
    ).fetchall()

    # Aggregate cross-listed rows per (arxiv_id, version).
    by_paper: dict[str, dict[int, list[sqlite3.Row]]] = {}
    for r in staged_rows:
        by_paper.setdefault(r["arxiv_id"], {}).setdefault(int(r["version"]), []).append(r)

    dirty_dates_seen: set[str] = set()

    with write_tx(c):
        for arxiv_id, ver_map in by_paper.items():
            existing_paper = c.execute(
                """SELECT arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                          first_seen_at, latest_version_first_seen_at, latest_version,
                          categories_json, primary_category, abs_url, pdf_url, updated_at
                   FROM papers WHERE arxiv_id = ?""",
                (arxiv_id,),
            ).fetchone()

            best_nonconflicted_ver: int | None = None
            latest_ver_in_run = max(ver_map.keys())
            merged_by_ver: dict[int, dict[str, Any]] = {}
            conflicted_versions: set[int] = set()

            for ver in sorted(ver_map.keys()):
                rows_for_ver = ver_map[ver]
                hashes = {r["content_hash"] for r in rows_for_ver}
                if len(hashes) > 1:
                    raise ProducerError(
                        f"Inconsistent staged content hashes for {arxiv_id} v{ver}: {sorted(hashes)}"
                    )
                rep_row = rows_for_ver[0]
                primary_cat, cats_json = _merge_categories_union(rows_for_ver)
                merged_by_ver[ver] = {
                    "title": rep_row["title"],
                    "summary": rep_row["summary"],
                    "authors_json": rep_row["authors_json"],
                    "content_hash": rep_row["content_hash"],
                    "arxiv_published_at": min(int(x["arxiv_published_at"]) for x in rows_for_ver),
                    "arxiv_updated_at": max(int(x["arxiv_updated_at"]) for x in rows_for_ver),
                    "primary_category": primary_cat,
                    "categories_json": cats_json,
                }

                existing_ver = c.execute(
                    "SELECT content_hash, content_source FROM paper_versions WHERE arxiv_id=? AND version=?",
                    (arxiv_id, ver),
                ).fetchone()
                if existing_ver is not None and existing_ver["content_hash"] != rep_row["content_hash"]:
                    conflicted_versions.add(ver)
                    report.version_conflicts += 1
                    msg = (
                        f"Confirmed paper_versions content_hash mismatch for {arxiv_id} v{ver} "
                        f"(source={existing_ver['content_source']}); keeping existing version"
                    )
                    logger.warning(msg)
                    report.warnings.append(msg)
                    continue

                if best_nonconflicted_ver is None or ver > best_nonconflicted_ver:
                    best_nonconflicted_ver = ver

            if best_nonconflicted_ver is None:
                # Every staged version for this paper conflicted with an existing version row.
                continue

            meta_ver = (
                latest_ver_in_run
                if latest_ver_in_run not in conflicted_versions
                else best_nonconflicted_ver
            )
            meta = merged_by_ver[meta_ver]
            abs_url = f"https://arxiv.org/abs/{arxiv_id}"
            pdf_url = f"https://arxiv.org/pdf/{arxiv_id}"
            paper_date = _ms_to_dt(meta["arxiv_published_at"]).strftime("%Y-%m-%d")

            if existing_paper is None:
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url,
                        created_at, updated_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        arxiv_id,
                        paper_date,
                        meta["arxiv_published_at"],
                        meta["arxiv_updated_at"],
                        now_ms,
                        now_ms,
                        best_nonconflicted_ver,
                        meta["categories_json"],
                        meta["primary_category"],
                        abs_url,
                        pdf_url,
                        now_ms,
                        now_ms,
                    ),
                )
                report.papers_inserted += 1
                final_latest_ver = best_nonconflicted_ver
            else:
                old_latest = int(existing_paper["latest_version"])
                final_latest_ver = max(old_latest, best_nonconflicted_ver)
                apply_meta = best_nonconflicted_ver >= old_latest
                new_cats_json = meta["categories_json"] if apply_meta else existing_paper["categories_json"]
                new_primary = meta["primary_category"] if apply_meta else existing_paper["primary_category"]
                visible_changed = apply_meta and (
                    existing_paper["categories_json"] != new_cats_json
                    or existing_paper["primary_category"] != new_primary
                    or existing_paper["abs_url"] != abs_url
                    or existing_paper["pdf_url"] != pdf_url
                )
                updated_paper = (
                    visible_changed
                    or final_latest_ver > old_latest
                    or int(existing_paper["arxiv_updated_at"]) != meta["arxiv_updated_at"]
                )
                c.execute(
                    """UPDATE papers
                       SET arxiv_updated_at = MAX(arxiv_updated_at, ?),
                           latest_version = MAX(latest_version, ?),
                           latest_version_first_seen_at = CASE
                               WHEN ? > latest_version THEN ?
                               ELSE latest_version_first_seen_at
                           END,
                           categories_json = ?,
                           primary_category = ?,
                           abs_url = ?,
                           pdf_url = ?,
                           updated_at = ?
                       WHERE arxiv_id = ?""",
                    (
                        meta["arxiv_updated_at"],
                        best_nonconflicted_ver,
                        best_nonconflicted_ver,
                        now_ms,
                        new_cats_json,
                        new_primary,
                        abs_url if apply_meta else existing_paper["abs_url"],
                        pdf_url if apply_meta else existing_paper["pdf_url"],
                        now_ms if updated_paper else existing_paper["updated_at"],
                        arxiv_id,
                    ),
                )
                if updated_paper:
                    report.papers_updated += 1
                if visible_changed and existing_paper["paper_date"] not in dirty_dates_seen:
                    _upsert_dirty_date(c, existing_paper["paper_date"], now_ms)
                    dirty_dates_seen.add(existing_paper["paper_date"])
                    report.dirty_dates_marked += 1

            for ver, m in merged_by_ver.items():
                if ver in conflicted_versions:
                    continue
                cur_pv = c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?,?,?,?,?,?,'arxiv_api',?,?,?)
                    ON CONFLICT (arxiv_id, version) DO NOTHING""",
                    (
                        arxiv_id,
                        ver,
                        m["title"],
                        m["summary"],
                        m["authors_json"],
                        m["content_hash"],
                        m["arxiv_published_at"],
                        m["arxiv_updated_at"],
                        now_ms,
                    ),
                )
                if cur_pv.rowcount == 1:
                    report.versions_inserted += 1

            # Enqueue job ONLY for final_latest_version when not already solved for current_profile.
            if final_latest_ver not in conflicted_versions:
                has_res = c.execute(
                    """SELECT 1 FROM analysis_results
                       WHERE arxiv_id=? AND version=? AND analysis_profile=?""",
                    (arxiv_id, final_latest_ver, current_profile),
                ).fetchone()
                if has_res is None:
                    cur_job = c.execute(
                        """INSERT INTO analysis_jobs (
                            arxiv_id, version, analysis_profile, status, created_at
                        ) VALUES (?,?,?,'PENDING',?)
                        ON CONFLICT (arxiv_id, version, analysis_profile) DO NOTHING""",
                        (arxiv_id, final_latest_ver, current_profile, now_ms),
                    )
                    if cur_job.rowcount == 1:
                        report.jobs_enqueued += 1

            cur_sup = c.execute(
                """UPDATE analysis_jobs
                   SET status = 'SUPERSEDED',
                       completed_at = COALESCE(completed_at, ?)
                   WHERE arxiv_id = ?
                     AND version < ?
                     AND status IN ('PENDING', 'RETRY_WAIT', 'DEFERRED_QUOTA')""",
                (now_ms, arxiv_id, final_latest_ver),
            )
            report.jobs_superseded += int(cur_sup.rowcount or 0)

        for cat, new_wm_ms in category_watermarks_ms.items():
            c.execute(
                """INSERT INTO producer_state (
                    category, last_successful_watermark, last_run_at, last_success_at
                ) VALUES (?,?,?,?)
                ON CONFLICT (category) DO UPDATE SET
                    last_successful_watermark = MAX(
                        COALESCE(producer_state.last_successful_watermark, 0),
                        excluded.last_successful_watermark
                    ),
                    last_run_at = excluded.last_run_at,
                    last_success_at = excluded.last_success_at""",
                (cat, new_wm_ms, now_ms, now_ms),
            )

        c.execute("DELETE FROM staging_papers WHERE run_id = ?", (run_id,))
        c.execute(
            "UPDATE producer_runs SET finished_at = ?, status = 'committed' WHERE run_id = ?",
            (now_ms, run_id),
        )


def run_producer(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    categories: list[str] | tuple[str, ...] | None = None,
    backfill_days: int | None = None,
    update_strategy: str | None = None,
    focus_path: str | os.PathLike[str] | None = None,
    client_factory: Callable[[ProducerConfig], Any] | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> ProducerReport:
    """Execute one bounded Producer ingestion pass (--once or --backfill-category)."""
    if backfill_days is not None and backfill_days <= 0:
        raise ProducerError(f"--days must be > 0, got {backfill_days}")

    cfg = load_producer_config(categories=categories, update_strategy=update_strategy)
    current_profile = get_analysis_profile(focus_path)

    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)

    clock = now_fn or _now_utc
    end_dt = clock().astimezone(timezone.utc)
    end_ms = _dt_to_ms(end_dt)
    run_id = f"prod-{end_ms}-{uuid.uuid4().hex[:8]}"
    report = ProducerReport(run_id=run_id, categories=list(cfg.categories))

    client = (
        client_factory(cfg)
        if client_factory is not None
        else arxiv.Client(page_size=STAGING_PAGE_SIZE, delay_seconds=cfg.delay_seconds, num_retries=3)
    )

    with file_lock("producer", store_dir=resolved_store_dir):
        c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
        try:
            cutoff_ms = end_ms - cfg.staging_ttl_hours * 3600 * 1000
            with write_tx(c):
                c.execute(
                    "INSERT INTO producer_runs (run_id, started_at, status) VALUES (?, ?, 'running')",
                    (run_id, end_ms),
                )
                c.execute(
                    """DELETE FROM staging_papers
                       WHERE run_id <> ?
                         AND source_fetched_at < ?""",
                    (run_id, cutoff_ms),
                )

            category_watermarks_ms: dict[str, int] = {}
            try:
                for category in cfg.categories:
                    if backfill_days is not None:
                        start_dt = end_dt - timedelta(days=backfill_days)
                    else:
                        row = c.execute(
                            "SELECT last_successful_watermark FROM producer_state WHERE category = ?",
                            (category,),
                        ).fetchone()
                        wm_ms = row["last_successful_watermark"] if row else None
                        if wm_ms is None:
                            start_dt = end_dt - timedelta(days=cfg.initial_lookback_days)
                        else:
                            start_dt = _ms_to_dt(int(wm_ms)) - timedelta(days=cfg.overlap_days)

                    _fetch_date_window(
                        c, client, run_id, category, "submittedDate", start_dt, end_dt, cfg, report
                    )
                    if cfg.update_strategy == "range":
                        _fetch_date_window(
                            c,
                            client,
                            run_id,
                            category,
                            "lastUpdatedDate",
                            start_dt,
                            end_dt,
                            cfg,
                            report,
                        )
                    else:
                        _fetch_descending_update_fallback(
                            c, client, run_id, category, start_dt, cfg, report
                        )

                    category_watermarks_ms[category] = end_ms

                commit_ms = _dt_to_ms(clock())
                with file_lock("publish", store_dir=resolved_store_dir):
                    _apply_staged_ingest(
                        c, run_id, category_watermarks_ms, current_profile, commit_ms, report
                    )
            except BaseException as exc:
                fail_ms = _dt_to_ms(clock())
                try:
                    with write_tx(c):
                        c.execute(
                            "UPDATE producer_runs SET finished_at=?, status='failed', error=? WHERE run_id=?",
                            (fail_ms, str(exc)[:2000], run_id),
                        )
                        for cat in cfg.categories:
                            c.execute(
                                """INSERT INTO producer_state (category, last_successful_watermark, last_run_at)
                                   VALUES (?, NULL, ?)
                                   ON CONFLICT (category) DO UPDATE SET last_run_at = excluded.last_run_at""",
                                (cat, fail_ms),
                            )
                except Exception:
                    pass
                raise
        finally:
            c.close()

    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Official arXiv API Producer for daily-arXiv")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--once", action="store_true", help="Fetch configured categories from watermarks")
    mode.add_argument("--backfill-category", metavar="CAT", help="Backfill a single category")
    ap.add_argument("--days", type=int, default=None, help="Lookback days for --backfill-category")
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument(
        "--update-strategy",
        choices=("sort_fallback", "range"),
        default=None,
        help="Strategy for catching updates/cross-lists on older papers",
    )
    args = ap.parse_args(argv)

    if args.backfill_category is not None:
        if args.days is None or args.days <= 0:
            ap.error("--backfill-category requires positive --days N")
        cats = [args.backfill_category]
        days = args.days
    else:
        if args.days is not None:
            ap.error("--days is only valid with --backfill-category")
        cats = None
        days = None

    try:
        rep = run_producer(
            db_path=args.db_path,
            store_dir=args.store_dir,
            categories=cats,
            backfill_days=days,
            update_strategy=args.update_strategy,
        )
    except ProducerError as exc:
        print(f"PRODUCER ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
