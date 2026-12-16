"""Official arXiv API Producer with validated paging, bounded staging, and atomic WAL ingest."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import sqlite3
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator, Sequence
from urllib.parse import urlsplit

import arxiv

from acquisition.arxiv import (
    ArxivAttemptConfig,
    ArxivAttemptRejected,
    ArxivAttemptTimeout,
    arxiv_attempt_session,
    install_arxiv_attempt_session,
)

from quality.models import (
    MAX_ARXIV_COMMENTS_LENGTH,
    MAX_ARXIV_DOI_LENGTH,
    MAX_ARXIV_JOURNAL_REF_LENGTH,
    MAX_ARXIV_SUMMARY_LENGTH,
    MAX_ARXIV_TITLE_LENGTH,
)
from quality.outcomes import parse_provider_arxiv_id
from quality.storage import (
    allocate_fetch_token,
    record_arxiv_metadata_observation,
)
from storage.config import (
    ConfigError,
    get_analysis_profile,
    get_db_path,
    get_max_job_attempts,
    get_repo_root,
    get_store_dir,
)
from storage.db import conn as db_conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database
from storage.schema import (
    compute_content_hash,
    dumps_json_strict,
    is_valid_arxiv_id,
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
MAX_PRODUCER_WARNINGS = 50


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
    pages_fetched: int = 0
    warnings_suppressed: int = 0
    warnings: list[str] = field(default_factory=list)


def _record_warning(report: ProducerReport, msg: str) -> None:
    logger.warning(msg)
    if len(report.warnings) < MAX_PRODUCER_WARNINGS:
        report.warnings.append(msg)
    else:
        report.warnings_suppressed += 1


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


def _round_window_to_utc_minutes(start_dt: datetime, end_dt: datetime) -> tuple[datetime, datetime]:
    """Round arbitrary UTC bounds outward to whole-minute UTC endpoints."""
    s_utc = start_dt.replace(tzinfo=timezone.utc) if start_dt.tzinfo is None else start_dt.astimezone(timezone.utc)
    e_utc = end_dt.replace(tzinfo=timezone.utc) if end_dt.tzinfo is None else end_dt.astimezone(timezone.utc)

    start_min = s_utc.replace(second=0, microsecond=0)
    if e_utc.second > 0 or e_utc.microsecond > 0:
        end_min = e_utc.replace(second=0, microsecond=0) + timedelta(minutes=1)
    else:
        end_min = e_utc.replace(second=0, microsecond=0)
    if end_min <= start_min:
        end_min = start_min + timedelta(minutes=1)
    return start_min, end_min


def _format_arxiv_minute_bounds(start_dt: datetime, end_dt: datetime) -> tuple[str, str]:
    """Convert UTC datetimes into inclusive arXiv minute bounds covering sub-minute endpoints."""
    start_min, end_min = _round_window_to_utc_minutes(start_dt, end_dt)
    return start_min.strftime("%Y%m%d%H%M"), end_min.strftime("%Y%m%d%H%M")


def _sanitize_optional_field(
    value: Any, limit: int
) -> tuple[str | None, bool]:
    if value is None:
        return None, True
    if not isinstance(value, str):
        return None, False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None, False
    if "\x00" in value:
        return None, False
    if len(value) > limit:
        return None, False
    stripped = value.strip()
    return (stripped or None), True


def _sanitize_optional_text(value: Any, limit: int) -> str | None:
    cleaned, _valid = _sanitize_optional_field(value, limit)
    return cleaned


def _validate_atom_entry_id(
    raw_entry_id: Any, arxiv_id: str, version: int
) -> str | None:
    """Validate an approved modern/legacy arXiv abs URL for evidence identity."""
    if not isinstance(raw_entry_id, str):
        return None
    if not raw_entry_id or len(raw_entry_id) > 2048:
        return None
    if any(ch.isspace() for ch in raw_entry_id):
        return None
    try:
        parsed = urlsplit(raw_entry_id)
    except ValueError:
        return None
    if parsed.scheme not in ("http", "https"):
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    host = (parsed.hostname or "").lower()
    if host != "arxiv.org":
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port is not None and port != (443 if parsed.scheme == "https" else 80):
        return None
    if parsed.query or parsed.fragment or ";" in parsed.path:
        return None
    if not parsed.path.startswith("/abs/"):
        return None
    raw_id = parsed.path[len("/abs/") :]
    if not raw_id or raw_id.endswith("/") or "//" in raw_id:
        return None
    if any(part in ("", ".", "..") for part in raw_id.split("/")):
        return None
    parsed_id = parse_provider_arxiv_id(raw_id)
    if parsed_id is None:
        return None
    returned_base, returned_version, has_version = parsed_id
    if not has_version or returned_version < 1:
        return None
    if returned_base != arxiv_id or returned_version != version:
        return None
    return f"{returned_base}v{returned_version}"


def _extract_result_record(result: Any) -> dict[str, Any]:
    raw_id = result.get_short_id() if callable(getattr(result, "get_short_id", None)) else getattr(result, "entry_id", "")
    base_id, version, has_explicit = parse_arxiv_id_version(str(raw_id))
    if not has_explicit or version < 1:
        raise CoverageError(f"Expected explicit version >= 1 in arXiv result id {raw_id!r}")
    if not is_valid_arxiv_id(base_id):
        raise CoverageError(f"Invalid arXiv base identifier in result id {raw_id!r}")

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
        raise CoverageError(f"Result {raw_id!r} missing primary_category and categories")
    cats = [primary_cat] + [c for c in raw_cats if c != primary_cat]

    pub_dt = getattr(result, "published", None)
    upd_dt = getattr(result, "updated", None) or pub_dt
    if not isinstance(pub_dt, datetime) or not isinstance(upd_dt, datetime):
        raise CoverageError(f"Result {raw_id!r} missing published/updated datetime")

    pub_utc = pub_dt.replace(tzinfo=timezone.utc) if pub_dt.tzinfo is None else pub_dt.astimezone(timezone.utc)
    upd_utc = upd_dt.replace(tzinfo=timezone.utc) if upd_dt.tzinfo is None else upd_dt.astimezone(timezone.utc)
    validated_returned_id = _validate_atom_entry_id(
        getattr(result, "entry_id", None), base_id, version
    )
    comments_value, comments_valid = _sanitize_optional_field(
        getattr(result, "comment", None), MAX_ARXIV_COMMENTS_LENGTH
    )
    journal_value, journal_valid = _sanitize_optional_field(
        getattr(result, "journal_ref", None), MAX_ARXIV_JOURNAL_REF_LENGTH
    )
    doi_value, doi_valid = _sanitize_optional_field(
        getattr(result, "doi", None), MAX_ARXIV_DOI_LENGTH
    )
    evidence_title, title_valid = _sanitize_optional_field(
        title, MAX_ARXIV_TITLE_LENGTH
    )
    evidence_summary, summary_valid = _sanitize_optional_field(
        summary, MAX_ARXIV_SUMMARY_LENGTH
    )
    metadata_valid = all(
        (
            comments_valid,
            journal_valid,
            doi_valid,
            title_valid,
            summary_valid,
        )
    )

    return {
        "arxiv_id": base_id,
        "version": version,
        "title": title,
        "summary": summary,
        "authors_json": dumps_json_strict(authors),
        "content_hash": compute_content_hash(title, summary, authors),
        "arxiv_published_at": _dt_to_ms(pub_utc),
        "arxiv_updated_at": _dt_to_ms(upd_utc),
        "published_dt": pub_utc,
        "updated_dt": upd_utc,
        "primary_category": primary_cat,
        "categories": cats,
        "categories_json": dumps_json_strict(cats),
        "comments": comments_value,
        "journal_ref": journal_value,
        "doi": doi_value,
        "evidence_title": evidence_title,
        "evidence_summary": evidence_summary,
        "returned_id": validated_returned_id,
        "metadata_valid": metadata_valid,
        "evidence_valid": bool(metadata_valid and validated_returned_id is not None),
    }


def _parse_int_field(mapping: Any, key: str, *, context: str) -> int:
    raw = mapping.get(key) if hasattr(mapping, "get") else getattr(mapping, key, None)
    if raw is None or isinstance(raw, bool):
        raise CoverageError(f"Missing OpenSearch field {key!r} in {context}")
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise CoverageError(f"Invalid integer OpenSearch field {key!r}={raw!r} in {context}") from exc


def _union_category_lists(
    existing_primary: str,
    existing_cats: list[str],
    existing_rank: tuple[int, int],
    incoming_primary: str,
    incoming_cats: list[str],
    incoming_rank: tuple[int, int],
) -> tuple[str, list[str]]:
    chosen_primary = existing_primary
    if incoming_rank > existing_rank and incoming_primary:
        chosen_primary = incoming_primary
    elif not chosen_primary:
        chosen_primary = incoming_primary

    ordered: list[str] = []
    seen: set[str] = set()
    for c_item in existing_cats + incoming_cats:
        cs = str(c_item).strip()
        if cs and cs not in seen:
            seen.add(cs)
            ordered.append(cs)
    if chosen_primary:
        ordered = [chosen_primary] + [c for c in ordered if c != chosen_primary]
    return chosen_primary, ordered


def _ensure_staging_evidence_table(c: sqlite3.Connection) -> None:
    c.execute(
        """CREATE TEMP TABLE IF NOT EXISTS _staging_evidence (
               run_id TEXT NOT NULL,
               category TEXT NOT NULL,
               arxiv_id TEXT NOT NULL,
               version INTEGER NOT NULL,
               comments TEXT,
               journal_ref TEXT,
               doi TEXT,
               evidence_title TEXT,
               evidence_summary TEXT,
               returned_id TEXT,
               metadata_valid INTEGER NOT NULL,
               evidence_valid INTEGER NOT NULL,
               received_at_ms INTEGER NOT NULL,
               fetch_token INTEGER,
               PRIMARY KEY (run_id, category, arxiv_id, version)
           )"""
    )


def _evidence_payload_from_item(
    item: dict[str, Any], arxiv_id: str, version: int
) -> dict[str, Any]:
    raw_returned = item.get("returned_id")
    returned_id: str | None = None
    if isinstance(raw_returned, str):
        parsed_short = parse_provider_arxiv_id(raw_returned)
        if (
            parsed_short is not None
            and parsed_short[2]
            and parsed_short[1] == version
            and parsed_short[0] == arxiv_id
        ):
            returned_id = f"{arxiv_id}v{version}"
        else:
            returned_id = _validate_atom_entry_id(raw_returned, arxiv_id, version)
    comments, comments_valid = _sanitize_optional_field(
        item.get("comments"), MAX_ARXIV_COMMENTS_LENGTH
    )
    journal_ref, journal_valid = _sanitize_optional_field(
        item.get("journal_ref"), MAX_ARXIV_JOURNAL_REF_LENGTH
    )
    doi, doi_valid = _sanitize_optional_field(
        item.get("doi"), MAX_ARXIV_DOI_LENGTH
    )
    evidence_title, title_valid = _sanitize_optional_field(
        item.get("evidence_title", item.get("title")), MAX_ARXIV_TITLE_LENGTH
    )
    evidence_summary, summary_valid = _sanitize_optional_field(
        item.get("evidence_summary", item.get("summary")), MAX_ARXIV_SUMMARY_LENGTH
    )
    metadata_valid = all(
        (
            comments_valid,
            journal_valid,
            doi_valid,
            title_valid,
            summary_valid,
        )
    )
    explicit_metadata_valid = item.get("metadata_valid")
    if explicit_metadata_valid is False:
        metadata_valid = False
    explicit_valid = item.get("evidence_valid")
    evidence_valid = bool(
        metadata_valid
        and explicit_valid is not False
        and returned_id is not None
    )
    if not evidence_valid:
        returned_id = None
    return {
        "comments": comments,
        "journal_ref": journal_ref,
        "doi": doi,
        "evidence_title": evidence_title,
        "evidence_summary": evidence_summary,
        "returned_id": returned_id,
        "metadata_valid": metadata_valid,
        "evidence_valid": 1 if evidence_valid else 0,
    }


def _insert_staging_evidence(
    c: sqlite3.Connection,
    *,
    run_id: str,
    category: str,
    arxiv_id: str,
    version: int,
    payload: dict[str, Any],
    received_at_ms: int,
    fetch_token: int | None,
) -> None:
    c.execute(
        """INSERT INTO _staging_evidence (
               run_id, category, arxiv_id, version, comments, journal_ref, doi,
               evidence_title, evidence_summary, returned_id, metadata_valid,
               evidence_valid, received_at_ms, fetch_token
           ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(run_id, category, arxiv_id, version) DO UPDATE SET
               comments = excluded.comments,
               journal_ref = excluded.journal_ref,
               doi = excluded.doi,
               evidence_title = excluded.evidence_title,
               evidence_summary = excluded.evidence_summary,
               returned_id = excluded.returned_id,
               metadata_valid = excluded.metadata_valid,
               evidence_valid = excluded.evidence_valid,
               received_at_ms = excluded.received_at_ms,
               fetch_token = excluded.fetch_token""",
        (
            run_id,
            category,
            arxiv_id,
            version,
            payload["comments"],
            payload["journal_ref"],
            payload["doi"],
            payload["evidence_title"],
            payload["evidence_summary"],
            payload["returned_id"],
            int(payload.get("metadata_valid", payload["evidence_valid"])),
            int(payload["evidence_valid"]),
            int(received_at_ms),
            None if fetch_token is None else int(fetch_token),
        ),
    )


def _flush_staging_batch(
    c: sqlite3.Connection,
    run_id: str,
    category: str,
    batch: list[dict[str, Any]],
    fetched_ms: int,
) -> int:
    if not batch:
        return 0

    deduped: dict[tuple[str, int], dict[str, Any]] = {}
    for item in batch:
        k = (item["arxiv_id"], item["version"])
        item_payload = _evidence_payload_from_item(item, k[0], k[1])
        prev = deduped.get(k)
        if prev is None:
            copied = dict(item)
            copied["fetched_ms"] = fetched_ms
            copied["primary_fetched_at"] = fetched_ms
            copied["_evidence_payload"] = item_payload
            copied["_received_at_ms"] = item.get("_attempt_received_at_ms", fetched_ms)
            deduped[k] = copied
            continue
        if prev["content_hash"] != item["content_hash"]:
            raise ProducerError(
                f"Conflicting staged content_hash within batch for {k[0]} v{k[1]} "
                f"(category={category}): existing={prev['content_hash']} title={prev['title']!r} "
                f"vs incoming={item['content_hash']} title={item['title']!r}"
            )
        prev_cats = parse_json_strict(prev["categories_json"])
        inc_cats = parse_json_strict(item["categories_json"])
        prev_rank = (int(prev["arxiv_updated_at"]), int(prev["primary_fetched_at"]))
        inc_rank = (int(item["arxiv_updated_at"]), fetched_ms)
        win_pri, union_cats = _union_category_lists(
            prev["primary_category"],
            prev_cats,
            prev_rank,
            item["primary_category"],
            inc_cats,
            inc_rank,
        )
        prev["primary_category"] = win_pri
        prev["categories_json"] = dumps_json_strict(union_cats)
        prev["arxiv_published_at"] = min(int(prev["arxiv_published_at"]), int(item["arxiv_published_at"]))
        if inc_rank > prev_rank:
            prev["arxiv_updated_at"] = inc_rank[0]
            prev["primary_fetched_at"] = inc_rank[1]
            prev["_evidence_payload"] = item_payload
            prev["_received_at_ms"] = item.get("_attempt_received_at_ms", fetched_ms)
            prev["_attempt_fetch_token"] = item.get("_attempt_fetch_token")
            prev["_attempt_received_at_ms"] = item.get("_attempt_received_at_ms")
        prev["fetched_ms"] = max(int(prev["fetched_ms"]), fetched_ms)

    inserted_or_updated = 0
    _ensure_staging_evidence_table(c)
    with write_tx(c):
        for (arxiv_id, ver), item in deduped.items():
            existing = c.execute(
                """SELECT title, content_hash, arxiv_published_at, arxiv_updated_at,
                          primary_category, categories_json, source_fetched_at, primary_fetched_at
                   FROM staging_papers
                   WHERE run_id=? AND category=? AND arxiv_id=? AND version=?""",
                (run_id, category, arxiv_id, ver),
            ).fetchone()
            payload = item.get("_evidence_payload") or _evidence_payload_from_item(
                item, arxiv_id, ver
            )
            received_at_ms = int(
                item.get("_attempt_received_at_ms", item.get("_received_at_ms", fetched_ms))
            )
            attempt_token = item.get("_attempt_fetch_token")
            if attempt_token is not None:
                attempt_token = int(attempt_token)
            if existing is None:
                c.execute(
                    """INSERT INTO staging_papers (
                        run_id, category, arxiv_id, version, title, summary, authors_json,
                        content_hash, arxiv_published_at, arxiv_updated_at,
                        primary_category, categories_json, source_fetched_at, primary_fetched_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        run_id,
                        category,
                        arxiv_id,
                        ver,
                        item["title"],
                        item["summary"],
                        item["authors_json"],
                        item["content_hash"],
                        item["arxiv_published_at"],
                        item["arxiv_updated_at"],
                        item["primary_category"],
                        item["categories_json"],
                        item["fetched_ms"],
                        item["primary_fetched_at"],
                    ),
                )
                token = attempt_token
                if token is None and payload["evidence_valid"]:
                    token = allocate_fetch_token(c, received_at_ms)
                _insert_staging_evidence(
                    c,
                    run_id=run_id,
                    category=category,
                    arxiv_id=arxiv_id,
                    version=ver,
                    payload=payload,
                    received_at_ms=received_at_ms,
                    fetch_token=token,
                )
            else:
                if existing["content_hash"] != item["content_hash"]:
                    raise ProducerError(
                        f"Conflicting repeated staging observation for {arxiv_id} v{ver} "
                        f"(category={category}): existing hash={existing['content_hash']} "
                        f"title={existing['title']!r} vs incoming hash={item['content_hash']} "
                        f"title={item['title']!r}"
                    )
                ex_cats = parse_json_strict(existing["categories_json"])
                inc_cats = parse_json_strict(item["categories_json"])
                ex_pf = (
                    int(existing["primary_fetched_at"])
                    if existing["primary_fetched_at"] is not None
                    else int(existing["source_fetched_at"])
                )
                ex_rank = (int(existing["arxiv_updated_at"]), ex_pf)
                inc_rank = (int(item["arxiv_updated_at"]), int(item["primary_fetched_at"]))
                win_pri, union_cats = _union_category_lists(
                    existing["primary_category"],
                    ex_cats,
                    ex_rank,
                    item["primary_category"],
                    inc_cats,
                    inc_rank,
                )
                won = inc_rank > ex_rank
                win_upd_at, win_pri_fetched = inc_rank if won else ex_rank
                c.execute(
                    """UPDATE staging_papers
                       SET arxiv_published_at = MIN(arxiv_published_at, ?),
                           arxiv_updated_at = ?,
                           primary_category = ?,
                           categories_json = ?,
                           source_fetched_at = MAX(source_fetched_at, ?),
                           primary_fetched_at = ?
                       WHERE run_id=? AND category=? AND arxiv_id=? AND version=?""",
                    (
                        item["arxiv_published_at"],
                        win_upd_at,
                        win_pri,
                        dumps_json_strict(union_cats),
                        item["fetched_ms"],
                        win_pri_fetched,
                        run_id,
                        category,
                        arxiv_id,
                        ver,
                    ),
                )
                existing_evidence = c.execute(
                    """SELECT 1 FROM _staging_evidence
                       WHERE run_id=? AND category=? AND arxiv_id=? AND version=?""",
                    (run_id, category, arxiv_id, ver),
                ).fetchone()
                if existing_evidence is None or won:
                    token = attempt_token
                    if token is None and payload["evidence_valid"]:
                        token = allocate_fetch_token(c, received_at_ms)
                    _insert_staging_evidence(
                        c,
                        run_id=run_id,
                        category=category,
                        arxiv_id=arxiv_id,
                        version=ver,
                        payload=payload,
                        received_at_ms=received_at_ms,
                        fetch_token=token,
                    )
            inserted_or_updated += 1
    return inserted_or_updated


def _iter_validated_pages(
    client: arxiv.Client,
    search: arxiv.Search,
    cfg: ProducerConfig,
    report: ProducerReport,
    *,
    category: str,
    date_field: str | None,
    query_start: datetime | None,
    query_end: datetime | None,
    fallback_lower: datetime | None = None,
) -> Iterator[tuple[dict[str, Any], bool, int]]:
    """Fetch and strictly validate Atom/OpenSearch pages using the pinned arxiv.Client."""
    page_size = max(1, int(getattr(client, "page_size", STAGING_PAGE_SIZE) or STAGING_PAGE_SIZE))
    offset = 0
    seen_in_query: set[tuple[str, int]] = set()
    prev_updated: datetime | None = None
    expected_total: int | None = None
    seen_yielded = 0

    while True:
        page_url = client._format_url(search, offset, page_size)
        ctx = f"category={category} query={search.query!r} offset={offset}"
        controller = getattr(client, "_arxiv_attempt_session", None)
        if controller is not None:
            controller.reset_last_attempt()
        try:
            feed = client._parse_feed(page_url, first_page=(offset == 0))
        except ProducerError:
            raise
        except Exception as exc:
            raise CoverageError(f"arXiv HTTP/feed fetch failed ({ctx}): {exc}") from exc
        page_attempt = (
            getattr(controller, "last_attempt", None)
            if controller is not None
            else None
        )

        report.pages_fetched += 1
        if getattr(feed, "bozo", False):
            bozo_exc = getattr(feed, "bozo_exception", None)
            raise CoverageError(f"Malformed Atom feed ({ctx}): {bozo_exc}")

        feed_meta = getattr(feed, "feed", None)
        entries = getattr(feed, "entries", None)
        if feed_meta is None or entries is None:
            raise CoverageError(f"Missing Atom feed metadata/entries ({ctx})")

        total_results = _parse_int_field(feed_meta, "opensearch_totalresults", context=ctx)
        start_index = _parse_int_field(feed_meta, "opensearch_startindex", context=ctx)
        items_per_page = _parse_int_field(feed_meta, "opensearch_itemsperpage", context=ctx)

        if total_results < 0:
            raise CoverageError(f"Negative totalResults={total_results} ({ctx})")
        if expected_total is None:
            expected_total = total_results
        elif total_results != expected_total:
            raise CoverageError(
                f"Inconsistent OpenSearch totalResults across pages: expected {expected_total}, got {total_results} ({ctx})"
            )

        if start_index != offset:
            raise CoverageError(
                f"Mismatched OpenSearch startIndex={start_index}, expected {offset} ({ctx})"
            )
        if items_per_page != page_size:
            raise CoverageError(
                f"Mismatched OpenSearch itemsPerPage={items_per_page}, expected {page_size} ({ctx})"
            )

        if expected_total == 0:
            if len(entries) != 0:
                raise CoverageError(
                    f"Inconsistent feed: totalResults=0 but returned {len(entries)} entries ({ctx})"
                )
            return

        if offset >= expected_total:
            raise CoverageError(
                f"Unexpected offset={offset} >= totalResults={expected_total} ({ctx})"
            )

        expected_count = min(page_size, expected_total - offset)
        if len(entries) == 0:
            raise CoverageError(
                f"Empty page when remaining totalResults={expected_total - offset} ({ctx})"
            )
        if len(entries) != expected_count:
            raise CoverageError(
                f"Short/mismatched page entry count={len(entries)}, expected {expected_count} ({ctx})"
            )

        # Parse and validate the entire fetched page (IDs, category membership, duplicates,
        # date bounds, and sort order) before yielding any record or accepting a floor crossing.
        page_records: list[tuple[dict[str, Any], bool]] = []
        for idx_in_page, entry in enumerate(entries):
            try:
                res = arxiv.Result._from_feed_entry(entry)
                rec = _extract_result_record(res)
                if page_attempt is not None:
                    rec["_attempt_fetch_token"] = page_attempt.fetch_token
                    rec["_attempt_received_at_ms"] = page_attempt.received_at_ms
            except CoverageError as exc:
                raise CoverageError(f"{exc} (entry #{idx_in_page}, {ctx})") from exc
            except Exception as exc:
                raise CoverageError(
                    f"Malformed Atom entry #{idx_in_page} ({ctx}): {exc}"
                ) from exc

            key = (rec["arxiv_id"], rec["version"])
            if category not in rec["categories"]:
                raise CoverageError(
                    f"Category mismatch for {key[0]}v{key[1]}: expected {category!r} "
                    f"in categories={rec['categories']!r} ({ctx})"
                )
            if key in seen_in_query:
                raise CoverageError(
                    f"Duplicate/replayed entry {key[0]}v{key[1]} in paginated stream ({ctx})"
                )
            seen_in_query.add(key)

            if date_field is not None:
                ts_check = rec["published_dt"] if date_field == "submittedDate" else rec["updated_dt"]
                assert query_start is not None and query_end is not None
                if ts_check < query_start or ts_check > query_end:
                    raise CoverageError(
                        f"Out-of-range {date_field} record {key[0]}v{key[1]} "
                        f"ts={ts_check.isoformat()} outside [{query_start.isoformat()}, {query_end.isoformat()}] ({ctx})"
                    )
                page_records.append((rec, False))
            else:
                upd_dt = rec["updated_dt"]
                if prev_updated is not None and upd_dt > prev_updated:
                    raise CoverageError(
                        f"Non-descending LastUpdatedDate order in fallback: "
                        f"{upd_dt.isoformat()} > {prev_updated.isoformat()} ({ctx})"
                    )
                prev_updated = upd_dt
                assert fallback_lower is not None
                page_records.append((rec, upd_dt < fallback_lower))

        # In bounded date queries, total_results >= max_results_per_window proves window saturation immediately.
        if date_field is not None and expected_total >= cfg.max_results_per_window:
            yield (
                {
                    "cap_hit_only": True,
                    "total_results": expected_total,
                },
                True,
                expected_total,
            )
            return

        for rec, is_crossing in page_records:
            yield rec, is_crossing, expected_total
            seen_yielded += 1
            if is_crossing:
                return
            if seen_yielded >= cfg.max_results_per_window:
                return

        offset += len(entries)
        if offset >= expected_total:
            return


def _fetch_date_window(
    c: sqlite3.Connection,
    client: arxiv.Client,
    run_id: str,
    category: str,
    date_field: str,
    start_dt: datetime,
    end_dt: datetime,
    cfg: ProducerConfig,
    report: ProducerReport,
    *,
    now_fn: Callable[[], datetime] = _now_utc,
    depth: int = 0,
) -> None:
    """Recursively fetch one UTC minute-aligned date-range window with validated Atom pages."""
    s_min, e_min = _round_window_to_utc_minutes(start_dt, end_dt)
    total_mins = int((e_min - s_min).total_seconds() // 60)
    start_str = s_min.strftime("%Y%m%d%H%M")
    end_str = e_min.strftime("%Y%m%d%H%M")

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

    for rec, hit_cap, total_results in _iter_validated_pages(
        client,
        search,
        cfg,
        report,
        category=category,
        date_field=date_field,
        query_start=s_min,
        query_end=e_min,
    ):
        if rec.get("cap_hit_only"):
            cap_hit = True
            count = total_results
            break
        count += 1
        batch.append(rec)
        if len(batch) >= STAGING_PAGE_SIZE:
            report.staged_rows += _flush_staging_batch(
                c, run_id, category, batch, _dt_to_ms(now_fn())
            )
            batch.clear()
        if hit_cap or count >= cfg.max_results_per_window:
            cap_hit = True
            break

    if batch:
        report.staged_rows += _flush_staging_batch(
            c, run_id, category, batch, _dt_to_ms(now_fn())
        )
        batch.clear()

    if not cap_hit:
        return

    if depth >= cfg.max_window_split_depth or total_mins <= 1:
        raise CoverageError(
            f"Window saturated (>= {cfg.max_results_per_window}) for category={category} "
            f"{date_field} at depth={depth} [{s_min.isoformat()}, {e_min.isoformat()}]"
        )

    half_mins = total_mins // 2
    mid_min = s_min + timedelta(minutes=half_mins)
    if total_mins == 2:
        # Query the two adjacent individually representable minute buckets cleanly.
        left_end = mid_min
    else:
        overlap_mins = (cfg.window_overlap_seconds + 59) // 60
        max_left = e_min - timedelta(minutes=1)
        left_end = min(max_left, mid_min + timedelta(minutes=overlap_mins))

    report.windows_split += 1
    _fetch_date_window(
        c, client, run_id, category, date_field, s_min, left_end, cfg, report, now_fn=now_fn, depth=depth + 1
    )
    _fetch_date_window(
        c, client, run_id, category, date_field, mid_min, e_min, cfg, report, now_fn=now_fn, depth=depth + 1
    )


def _fetch_descending_update_fallback(
    c: sqlite3.Connection,
    client: arxiv.Client,
    run_id: str,
    category: str,
    target_lower_bound: datetime,
    cfg: ProducerConfig,
    report: ProducerReport,
    *,
    now_fn: Callable[[], datetime] = _now_utc,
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
    exhausted_eof = False
    total_results = 0

    for rec, is_crossing, tot in _iter_validated_pages(
        client,
        search,
        cfg,
        report,
        category=category,
        date_field=None,
        query_start=None,
        query_end=None,
        fallback_lower=lower_utc,
    ):
        total_results = tot
        count += 1
        upd_dt = rec["updated_dt"]
        if oldest_updated is None or upd_dt < oldest_updated:
            oldest_updated = upd_dt
        if is_crossing:
            crossed_below_bound = True
            break

        batch.append(rec)
        if len(batch) >= STAGING_PAGE_SIZE:
            report.staged_rows += _flush_staging_batch(
                c, run_id, category, batch, _dt_to_ms(now_fn())
            )
            batch.clear()

    if batch:
        report.staged_rows += _flush_staging_batch(
            c, run_id, category, batch, _dt_to_ms(now_fn())
        )
        batch.clear()

    if not crossed_below_bound and count < cfg.max_results_per_window and (total_results == 0 or count == total_results):
        exhausted_eof = True

    if crossed_below_bound or exhausted_eof:
        return

    oldest_iso = oldest_updated.isoformat() if oldest_updated is not None else "none"
    raise CoverageError(
        f"Fallback sortBy=lastUpdatedDate saturated ({count}/{cfg.max_results_per_window}) for "
        f"category={category} without crossing below target_lower_bound: "
        f"gap=[{lower_utc.isoformat()}, {oldest_iso}]"
    )


def _ordered_version_rows(rows: list[sqlite3.Row]) -> list[sqlite3.Row]:
    return sorted(
        rows,
        key=lambda r: (
            -int(r["arxiv_updated_at"]),
            -int(
                r["primary_fetched_at"]
                if r["primary_fetched_at"] is not None
                else r["source_fetched_at"]
            ),
            str(r["category"]),
        ),
    )


def _merge_paper_version_group(rows: list[sqlite3.Row]) -> dict[str, Any]:
    """Merge staged category rows for one (arxiv_id, version) deterministically."""
    # Sort descending by (arxiv_updated_at, winning_primary_fetched_at), ascending by category.
    ordered_rows = _ordered_version_rows(rows)
    winner = ordered_rows[0]
    chosen_primary = str(winner["primary_category"] or "").strip()
    seen_cats: set[str] = set()
    union_cats: list[str] = []
    for r in ordered_rows:
        for cs in parse_json_strict(r["categories_json"]):
            c_str = str(cs).strip()
            if c_str and c_str not in seen_cats:
                seen_cats.add(c_str)
                union_cats.append(c_str)
    if chosen_primary:
        union_cats = [chosen_primary] + [c for c in union_cats if c != chosen_primary]
    elif union_cats:
        chosen_primary = union_cats[0]

    return {
        "title": winner["title"],
        "summary": winner["summary"],
        "authors_json": winner["authors_json"],
        "content_hash": winner["content_hash"],
        "arxiv_published_at": min(int(r["arxiv_published_at"]) for r in ordered_rows),
        "arxiv_updated_at": max(int(r["arxiv_updated_at"]) for r in ordered_rows),
        "primary_category": chosen_primary,
        "categories_json": dumps_json_strict(union_cats),
    }


def _upsert_dirty_date(c: sqlite3.Connection, paper_date: str, now_ms: int) -> None:
    c.execute(
        """INSERT INTO publisher_dirty_dates (paper_date, updated_at)
           VALUES (?, ?)
           ON CONFLICT (paper_date) DO UPDATE SET
               updated_at = MAX(excluded.updated_at, publisher_dirty_dates.updated_at + 1)""",
        (paper_date, now_ms),
    )


def _process_one_paper_group(
    c: sqlite3.Connection,
    arxiv_id: str,
    ver_map: dict[int, list[sqlite3.Row]],
    current_profile: str,
    now_ms: int,
    report: ProducerReport,
    max_attempts: int = 3,
    run_id: str | None = None,
) -> None:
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
        merged = _merge_paper_version_group(ver_map[ver])
        merged_by_ver[ver] = merged
        existing_ver = c.execute(
            "SELECT content_hash, content_source FROM paper_versions WHERE arxiv_id=? AND version=?",
            (arxiv_id, ver),
        ).fetchone()
        if existing_ver is not None and existing_ver["content_hash"] != merged["content_hash"]:
            conflicted_versions.add(ver)
            report.version_conflicts += 1
            _record_warning(
                report,
                f"Confirmed paper_versions content_hash mismatch for {arxiv_id} v{ver} "
                f"(source={existing_ver['content_source']}); keeping existing version",
            )
            continue

        if best_nonconflicted_ver is None or ver > best_nonconflicted_ver:
            best_nonconflicted_ver = ver

    if best_nonconflicted_ver is None:
        return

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
        should_enqueue_latest = True
    else:
        old_latest = int(existing_paper["latest_version"])
        final_latest_ver = max(old_latest, best_nonconflicted_ver)
        should_enqueue_latest = final_latest_ver > old_latest
        apply_meta = best_nonconflicted_ver >= old_latest
        new_cats_json = meta["categories_json"] if apply_meta else existing_paper["categories_json"]
        new_primary = meta["primary_category"] if apply_meta else existing_paper["primary_category"]
        visible_changed = (final_latest_ver > old_latest) or (
            apply_meta
            and (
                existing_paper["categories_json"] != new_cats_json
                or existing_paper["primary_category"] != new_primary
                or existing_paper["abs_url"] != abs_url
                or existing_paper["pdf_url"] != pdf_url
            )
        )
        updated_paper = (
            visible_changed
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
        if visible_changed:
            cur_d = c.execute(
                "INSERT OR IGNORE INTO _run_dirty_dates(paper_date) VALUES (?)",
                (existing_paper["paper_date"],),
            )
            if cur_d.rowcount == 1:
                _upsert_dirty_date(c, existing_paper["paper_date"], now_ms)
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

    if run_id is not None:
        _ensure_staging_evidence_table(c)
        for ver, m in merged_by_ver.items():
            if ver in conflicted_versions:
                continue
            exact = c.execute(
                "SELECT content_hash FROM paper_versions WHERE arxiv_id=? AND version=?",
                (arxiv_id, ver),
            ).fetchone()
            if exact is None or exact["content_hash"] != m["content_hash"]:
                continue
            ordered = _ordered_version_rows(ver_map[ver])
            winner_category = str(ordered[0]["category"])
            evidence = c.execute(
                """SELECT comments, journal_ref, doi, evidence_title,
                          evidence_summary, returned_id, evidence_valid,
                          received_at_ms, fetch_token
                   FROM _staging_evidence
                   WHERE run_id=? AND category=? AND arxiv_id=? AND version=?""",
                (run_id, winner_category, arxiv_id, ver),
            ).fetchone()
            if (
                evidence is None
                or not int(evidence["evidence_valid"])
                or evidence["fetch_token"] is None
                or evidence["returned_id"] is None
            ):
                continue
            payload = {
                "comments": evidence["comments"],
                "journal_ref": evidence["journal_ref"],
                "doi": evidence["doi"],
                "evidence_title": evidence["evidence_title"],
                "evidence_summary": evidence["evidence_summary"],
                "returned_id": evidence["returned_id"],
            }
            received_at_ms = int(evidence["received_at_ms"])
            fetch_token = int(evidence["fetch_token"])
            record_arxiv_metadata_observation(
                c,
                arxiv_id=arxiv_id,
                version=ver,
                now_ms=received_at_ms,
                comments=payload["comments"],
                journal_ref=payload["journal_ref"],
                doi=payload["doi"],
                summary=payload["evidence_summary"],
                title=payload["evidence_title"],
                returned_id=payload["returned_id"],
                fetch_token=fetch_token,
            )

    if should_enqueue_latest and final_latest_ver not in conflicted_versions:
        has_res = c.execute(
            """SELECT 1 FROM analysis_results
               WHERE arxiv_id=? AND version=? AND analysis_profile=?""",
            (arxiv_id, final_latest_ver, current_profile),
        ).fetchone()
        if has_res is None:
            cur_job = c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, max_attempts, created_at
                ) VALUES (?,?,?,'PENDING',?,?)
                ON CONFLICT (arxiv_id, version, analysis_profile) DO NOTHING""",
                (arxiv_id, final_latest_ver, current_profile, max_attempts, now_ms),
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


def _apply_staged_ingest(
    c: sqlite3.Connection,
    run_id: str,
    category_watermarks_ms: dict[str, int],
    current_profile: str,
    now_ms: int,
    report: ProducerReport,
    max_attempts: int = 3,
) -> None:
    """Stream staged rows in O(1) Python memory within one atomic transaction."""
    conflict_row = c.execute(
        """SELECT arxiv_id, version, COUNT(DISTINCT content_hash) AS n_hashes
           FROM staging_papers
           WHERE run_id = ?
           GROUP BY arxiv_id, version
           HAVING n_hashes > 1
           LIMIT 1""",
        (run_id,),
    ).fetchone()
    if conflict_row is not None:
        details = [
            f"(category={r['category']}, hash={r['content_hash']}, title={r['title']!r})"
            for r in c.execute(
                """SELECT category, content_hash, title FROM staging_papers
                   WHERE run_id=? AND arxiv_id=? AND version=?
                   ORDER BY category ASC LIMIT 10""",
                (run_id, conflict_row["arxiv_id"], conflict_row["version"]),
            ).fetchall()
        ]
        msg = (
            f"Conflicting staged observations across categories for "
            f"{conflict_row['arxiv_id']} v{conflict_row['version']}: " + ", ".join(details)
        )
        logger.error(msg)
        raise ProducerError(msg)

    _ensure_staging_evidence_table(c)
    with write_tx(c):
        c.execute("CREATE TEMP TABLE IF NOT EXISTS _run_dirty_dates (paper_date TEXT PRIMARY KEY)")
        c.execute("DELETE FROM _run_dirty_dates")

        cur_stage = c.cursor()
        try:
            cur_stage.execute(
                """SELECT * FROM staging_papers
                   WHERE run_id = ?
                   ORDER BY arxiv_id ASC, version ASC, category ASC""",
                (run_id,),
            )
            current_id: str | None = None
            current_ver_map: dict[int, list[sqlite3.Row]] = {}

            while True:
                row = cur_stage.fetchone()
                if row is None:
                    break
                row_id = row["arxiv_id"]
                if current_id is not None and row_id != current_id:
                    _process_one_paper_group(
                        c, current_id, current_ver_map, current_profile, now_ms, report,
                        max_attempts=max_attempts, run_id=run_id,
                    )
                    current_ver_map = {}
                current_id = row_id
                current_ver_map.setdefault(int(row["version"]), []).append(row)

            if current_id is not None and current_ver_map:
                _process_one_paper_group(
                    c, current_id, current_ver_map, current_profile, now_ms, report,
                    max_attempts=max_attempts, run_id=run_id,
                )
        finally:
            cur_stage.close()

        c.execute("DROP TABLE IF EXISTS temp._run_dirty_dates")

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
        c.execute("DELETE FROM _staging_evidence WHERE run_id = ?", (run_id,))
        c.execute(
            "UPDATE producer_runs SET finished_at = ?, status = 'committed' WHERE run_id = ?",
            (now_ms, run_id),
        )


def _normalize_exact_targets(
    targets: Sequence[str | tuple[str, int] | dict[str, Any]],
) -> list[tuple[str, int]]:
    normalized: list[tuple[str, int]] = []
    seen: set[tuple[str, int]] = set()
    for target in targets:
        raw_id: Any = None
        raw_version: Any = None
        if isinstance(target, str):
            parsed = parse_provider_arxiv_id(target.strip())
            if parsed is None or not parsed[2]:
                raise ValueError(f"Exact backfill target requires explicit version: {target!r}")
            base, version, has_version = parsed
            if not has_version or version < 1:
                raise ValueError(f"Exact backfill target requires positive version: {target!r}")
            raw_id, raw_version = base, version
        elif isinstance(target, (tuple, list)) and len(target) == 2:
            raw_id, raw_version = target[0], target[1]
        elif isinstance(target, dict):
            raw_id = target.get("arxiv_id")
            raw_version = target.get("version")
        else:
            raise ValueError(f"Unsupported exact backfill target: {target!r}")
        base = str(raw_id or "").strip()
        parsed_base = parse_provider_arxiv_id(base)
        if parsed_base is None or parsed_base[2]:
            raise ValueError(f"Invalid base arXiv identifier: {raw_id!r}")
        if isinstance(raw_version, bool) or not isinstance(raw_version, int) or raw_version < 1:
            raise ValueError(f"Invalid exact arXiv version: {raw_version!r}")
        key = (parsed_base[0], int(raw_version))
        if key not in seen:
            seen.add(key)
            normalized.append(key)
    if not normalized or len(normalized) > 200:
        raise ValueError("Exact backfill requires between 1 and 200 targets")
    return normalized


def fetch_exact_arxiv_versions(
    conn: sqlite3.Connection,
    targets: Sequence[str | tuple[str, int] | dict[str, Any]],
    *,
    store_dir: str | os.PathLike[str],
    client: arxiv.Client | None = None,
    config: ArxivAttemptConfig | None = None,
    wait_timeout_ms: int | None = None,
    deadline_mono: float | None = None,
    clock_ms: Callable[[], int] | None = None,
    state_clock_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    loopback_origin: str | tuple[str, str, int | None] | None = None,
) -> list[dict[str, Any]]:
    """Fetch exact versioned arXiv entries through the shared attempt seam."""
    normalized = _normalize_exact_targets(targets)
    effective_config = config if config is not None else ArxivAttemptConfig()
    effective_mono = monotonic if monotonic is not None else time.monotonic
    if deadline_mono is None:
        wait_ms = (
            effective_config.backfill_wait_ms
            if wait_timeout_ms is None
            else int(wait_timeout_ms)
        )
        if wait_ms <= 0:
            raise ValueError("wait_timeout_ms must be positive")
        deadline_mono = effective_mono() + wait_ms / 1000.0
    if client is None:
        client = arxiv.Client(
            page_size=max(1, len(normalized)),
            delay_seconds=0.0,
            num_retries=0,
        )
    requested_ids = [f"{base}v{version}" for base, version in normalized]

    def _base_results() -> list[dict[str, Any]]:
        return [
            {
                "requested_arxiv_id": base,
                "requested_version": version,
                "status": "error",
                "entry": None,
                "fetch_token": None,
                "received_at_ms": None,
                "error_class": None,
            }
            for base, version in normalized
        ]

    results = _base_results()
    with arxiv_attempt_session(
        client,
        conn,
        store_dir=store_dir,
        mode="backfill",
        config=effective_config,
        deadline_mono=deadline_mono,
        clock_ms=clock_ms,
        state_clock_ms=state_clock_ms,
        monotonic=monotonic,
        loopback_origin=loopback_origin,
    ) as controller:
        try:
            search = arxiv.Search(
                id_list=requested_ids,
                max_results=len(requested_ids),
            )
            page_url = client._format_url(search, 0, len(requested_ids))
            controller.reset_last_attempt()
            feed = client._parse_feed(page_url, first_page=True)
        except ArxivAttemptTimeout:
            for result in results:
                result["status"] = "timeout"
                result["error_class"] = "timeout"
            return results
        except ArxivAttemptRejected:
            for result in results:
                result["status"] = "rejected"
                result["error_class"] = "rejected_destination"
            return results
        except Exception as exc:
            error_class = (
                "http_error" if isinstance(exc, arxiv.HTTPError) else "network_error"
            )
            for result in results:
                result["status"] = "error"
                result["error_class"] = error_class
            return results

        if getattr(feed, "bozo", False):
            for result in results:
                result["status"] = "protocol_error"
                result["error_class"] = "malformed_feed"
            return results
        receipt = controller.last_attempt
        attempts = getattr(controller, "attempts", None) or []
        receipt_ok = bool(
            receipt is not None
            and receipt.status_code == 200
            and receipt.fetch_token > 0
            and receipt.received_at_ms >= 0
            and any(
                attempt.fetch_token == receipt.fetch_token
                and attempt.status_code == 200
                for attempt in attempts
            )
        )
        if not receipt_ok:
            for result in results:
                result["status"] = "protocol_error"
                result["error_class"] = "missing_receipt"
            return results
        entries = getattr(feed, "entries", None) or []
        parsed_records: list[dict[str, Any]] = []
        for entry in entries:
            try:
                res = arxiv.Result._from_feed_entry(entry)
                rec = _extract_result_record(res)
            except Exception:
                continue
            parsed_records.append(rec)
        for result, (base, version) in zip(results, normalized):
            matches = [
                rec
                for rec in parsed_records
                if rec.get("arxiv_id") == base
                and rec.get("version") == version
                and rec.get("metadata_valid") is True
                and rec.get("evidence_valid") is True
                and rec.get("returned_id") == f"{base}v{version}"
            ]
            if len(matches) == 1:
                rec = dict(matches[0])
                rec["fetch_token"] = receipt.fetch_token if receipt else None
                rec["received_at_ms"] = receipt.received_at_ms if receipt else None
                result.update(
                    {
                        "status": "matched",
                        "entry": rec,
                        "fetch_token": receipt.fetch_token if receipt else None,
                        "received_at_ms": receipt.received_at_ms if receipt else None,
                        "error_class": None,
                    }
                )
                continue
            same_base = [
                rec
                for rec in parsed_records
                if rec.get("arxiv_id") == base
                and rec.get("metadata_valid") is True
                and rec.get("evidence_valid") is True
            ]
            invalid_metadata = [
                rec
                for rec in parsed_records
                if rec.get("arxiv_id") == base
                and rec.get("version") == version
                and rec.get("metadata_valid") is False
            ]
            invalid_identity = [
                rec for rec in parsed_records if rec.get("evidence_valid") is not True
            ]
            if len(matches) > 1:
                result["status"] = "duplicate_entry"
                result["error_class"] = "duplicate_exact_entry"
            elif invalid_metadata:
                result["status"] = "invalid_metadata"
                result["error_class"] = "invalid_metadata"
            elif invalid_identity:
                result["status"] = "invalid_identity"
                result["error_class"] = "invalid_returned_identity"
            elif same_base:
                result["status"] = "mismatched_entry"
                result["error_class"] = "mismatched_version"
            else:
                result["status"] = "missing_exact_entry"
                result["error_class"] = "missing_exact_entry"
            if receipt is not None:
                result["fetch_token"] = receipt.fetch_token
                result["received_at_ms"] = receipt.received_at_ms
    return results


def fetch_exact_arxiv_version(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    store_dir: str | os.PathLike[str],
    client: arxiv.Client | None = None,
    config: ArxivAttemptConfig | None = None,
    wait_timeout_ms: int | None = None,
    deadline_mono: float | None = None,
    clock_ms: Callable[[], int] | None = None,
    state_clock_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    loopback_origin: str | tuple[str, str, int | None] | None = None,
) -> dict[str, Any]:
    return fetch_exact_arxiv_versions(
        conn,
        [(arxiv_id, version)],
        store_dir=store_dir,
        client=client,
        config=config,
        wait_timeout_ms=wait_timeout_ms,
        deadline_mono=deadline_mono,
        clock_ms=clock_ms,
        state_clock_ms=state_clock_ms,
        monotonic=monotonic,
        loopback_origin=loopback_origin,
    )[0]


def run_producer(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    categories: list[str] | tuple[str, ...] | None = None,
    backfill_days: int | None = None,
    update_strategy: str | None = None,
    focus_path: str | os.PathLike[str] | None = None,
    client_factory: Callable[[ProducerConfig], arxiv.Client] | None = None,
    now_fn: Callable[[], datetime] | None = None,
    run_id: str | None = None,
) -> ProducerReport:
    """Execute one bounded Producer ingestion pass (--once or --backfill-category)."""
    if backfill_days is not None and backfill_days <= 0:
        raise ProducerError(f"--days must be > 0, got {backfill_days}")

    try:
        cfg = load_producer_config(categories=categories, update_strategy=update_strategy)
        current_profile = get_analysis_profile(focus_path)
        max_attempts = get_max_job_attempts()
    except ConfigError as exc:
        raise ProducerError(str(exc)) from exc

    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)

    clock = now_fn or _now_utc
    end_dt = clock().astimezone(timezone.utc)
    end_ms = _dt_to_ms(end_dt)
    if run_id is not None:
        effective_run_id = str(run_id).strip()
        if not effective_run_id:
            raise ProducerError("run_id must be non-empty when provided")
    else:
        effective_run_id = f"prod-{end_ms}-{uuid.uuid4().hex[:8]}"
    run_id = effective_run_id
    report = ProducerReport(run_id=run_id, categories=list(cfg.categories))

    client = (
        client_factory(cfg)
        if client_factory is not None
        else arxiv.Client(page_size=STAGING_PAGE_SIZE, delay_seconds=cfg.delay_seconds, num_retries=3)
    )

    with file_lock("producer", store_dir=resolved_store_dir):
        c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
        attempt_controller = None
        try:
            if hasattr(client, "_session") and hasattr(client, "_parse_feed"):
                try:
                    client_delay_ms = int(
                        round(
                            max(
                                0.0,
                                float(getattr(client, "delay_seconds", 3.0) or 0.0),
                            )
                            * 1000
                        )
                    )
                except (TypeError, ValueError):
                    client_delay_ms = 3000
                attempt_config = ArxivAttemptConfig.from_env(
                    default_spacing_ms=client_delay_ms
                )
                attempt_controller = install_arxiv_attempt_session(
                    client,
                    c,
                    store_dir=resolved_store_dir,
                    mode="producer",
                    config=attempt_config,
                    clock_ms=lambda: _dt_to_ms(clock()),
                    state_clock_ms=lambda: int(time.time() * 1000),
                )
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
                    row = c.execute(
                        "SELECT last_successful_watermark FROM producer_state WHERE category = ?",
                        (category,),
                    ).fetchone()
                    wm_ms = row["last_successful_watermark"] if row else None

                    if backfill_days is not None:
                        req_start = end_dt - timedelta(days=backfill_days)
                        if wm_ms is not None:
                            wm_start = _ms_to_dt(int(wm_ms)) - timedelta(days=cfg.overlap_days)
                            start_dt = min(req_start, wm_start)
                        else:
                            start_dt = req_start
                    else:
                        if wm_ms is None:
                            start_dt = end_dt - timedelta(days=cfg.initial_lookback_days)
                        else:
                            start_dt = _ms_to_dt(int(wm_ms)) - timedelta(days=cfg.overlap_days)

                    _fetch_date_window(
                        c, client, run_id, category, "submittedDate", start_dt, end_dt, cfg, report, now_fn=clock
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
                            now_fn=clock,
                        )
                    else:
                        _fetch_descending_update_fallback(
                            c, client, run_id, category, start_dt, cfg, report, now_fn=clock
                        )

                    category_watermarks_ms[category] = end_ms

                commit_ms = _dt_to_ms(clock())
                with file_lock("publish", store_dir=resolved_store_dir):
                    _apply_staged_ingest(
                        c, run_id, category_watermarks_ms, current_profile, commit_ms, report,
                        max_attempts=max_attempts,
                    )
            except BaseException as exc:
                fail_ms = _dt_to_ms(clock())
                try:
                    with write_tx(c):
                        c.execute(
                            "UPDATE producer_runs SET finished_at=?, status='failed', error=? WHERE run_id=?",
                            (fail_ms, str(exc)[:2000], run_id),
                        )
                except Exception:
                    pass
                try:
                    with write_tx(c):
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
            if attempt_controller is not None:
                attempt_controller.restore()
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
