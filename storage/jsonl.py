"""Shared strict UTF-8 JSONL decoding and historical record validation."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from storage.config import LEGACY_IMPORT_PROFILE
from storage.schema import (
    compute_content_hash,
    dumps_json_strict,
    is_valid_arxiv_id,
    parse_arxiv_id_version,
    parse_json_strict,
)

CORE_AI_KEYS = ("tldr", "motivation", "method", "result", "conclusion")
_DATE_RE = re.compile(r"\A\d{4}-\d{2}-\d{2}\Z")
_FALLBACK_ID_RE = re.compile(r'"id"\s*:\s*"([^"]+)"')


class StrictJsonlError(RuntimeError):
    """Raised when a JSONL line fails strict UTF-8, JSON, or schema validation."""


def date_to_utc_ms(date_str: str) -> int:
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def coerce_authors(raw_authors: Any) -> list[str]:
    if raw_authors is None:
        return []
    if isinstance(raw_authors, list):
        return [str(a) for a in raw_authors]
    if isinstance(raw_authors, str):
        return [a.strip() for a in raw_authors.split(",") if a.strip()]
    return [str(raw_authors)]


def coerce_categories(raw_cats: Any, raw_primary: Any) -> tuple[list[str], str]:
    if isinstance(raw_cats, list):
        cats = [str(c).strip() for c in raw_cats if str(c).strip()]
    elif isinstance(raw_cats, str) and raw_cats.strip():
        cats = [raw_cats.strip()]
    elif raw_cats is None:
        cats = []
    else:
        raise ValueError("categories must be a list or string")

    primary = str(raw_primary or "").strip()
    if not primary and cats:
        primary = cats[0]
    if primary:
        cats = [primary] + [c for c in cats if c != primary]
    return cats, primary


_MIN_SQLITE_I64 = -(1 << 63)
_MAX_SQLITE_I64 = (1 << 63) - 1


def _ensure_sqlite_i64(val: int, raw_rel: Any) -> int:
    if val < _MIN_SQLITE_I64 or val > _MAX_SQLITE_I64:
        raise ValueError(
            f"relevance_score {raw_rel!r} exceeds signed 64-bit SQLite integer range"
        )
    return val


def coerce_numeric_relevance(raw_rel: Any) -> int | float | None:
    import math

    if raw_rel is None:
        return None
    if isinstance(raw_rel, bool):
        raise ValueError("relevance_score must not be boolean")
    if isinstance(raw_rel, int):
        return _ensure_sqlite_i64(raw_rel, raw_rel)
    if isinstance(raw_rel, float):
        if math.isnan(raw_rel) or math.isinf(raw_rel):
            raise ValueError(f"relevance_score must be finite, got {raw_rel!r}")
        return raw_rel
    if isinstance(raw_rel, str):
        text = raw_rel.strip()
        if not text:
            return None
        try:
            ival = int(text)
        except ValueError:
            ival = None
        if ival is not None:
            return _ensure_sqlite_i64(ival, raw_rel)
        try:
            val = float(text)
        except ValueError as exc:
            raise ValueError(f"Invalid relevance_score {raw_rel!r}") from exc
        if math.isnan(val) or math.isinf(val):
            raise ValueError(f"relevance_score must be finite, got {raw_rel!r}")
        return val
    raise ValueError(f"Invalid relevance_score type: {type(raw_rel).__name__}")


def build_legacy_payload(row: dict[str, Any]) -> tuple[int | float | None, str]:
    display_relevance = coerce_numeric_relevance(row.get("relevance_score"))
    base_relevance = None
    if "base_relevance_score" in row and row.get("base_relevance_score") is not None:
        base_relevance = coerce_numeric_relevance(row.get("base_relevance_score"))
    relevance = base_relevance if base_relevance is not None else display_relevance
    boost = None
    if "trusted_relevance_boost" in row and row.get("trusted_relevance_boost") is not None:
        boost = coerce_numeric_relevance(row.get("trusted_relevance_boost"))
        if isinstance(boost, (int, float)) and boost < 0:
            raise ValueError("trusted_relevance_boost must be non-negative")

    raw_ai = row.get("AI")
    if raw_ai is None:
        ai_preserved: dict[str, Any] = {}
    elif isinstance(raw_ai, dict):
        ai_preserved = dict(raw_ai)
    else:
        raise ValueError("AI field must be an object")

    for k in CORE_AI_KEYS:
        if k not in ai_preserved or ai_preserved[k] is None:
            ai_preserved[k] = ""
        else:
            ai_preserved[k] = str(ai_preserved[k])

    raw_deep = row.get("deep", False)
    if not isinstance(raw_deep, bool):
        raise ValueError("deep must be a boolean")

    raw_tags = row.get("trend_tags")
    if raw_tags is None:
        trend_tags: list[str] = []
    elif isinstance(raw_tags, list):
        trend_tags = [str(t) for t in raw_tags]
    else:
        raise ValueError("trend_tags must be a list")

    payload: dict[str, Any] = {
        "AI": ai_preserved,
        "topic": "" if row.get("topic") is None else str(row.get("topic")),
        "relevance_reason": (
            "" if row.get("relevance_reason") is None else str(row.get("relevance_reason"))
        ),
        "deep": raw_deep,
        "trend_tags": trend_tags,
    }
    if base_relevance is not None:
        payload["base_relevance_score"] = base_relevance
    if boost is not None:
        payload["trusted_relevance_boost"] = boost
    for key in ("trusted_author_matches", "trusted_institution_matches"):
        if key in row and row.get(key) is not None:
            raw_matches = row.get(key)
            if not isinstance(raw_matches, list) or any(
                not isinstance(item, str) for item in raw_matches
            ):
                raise ValueError(f"{key} must be a list of strings")
            payload[key] = list(raw_matches)
    if isinstance(relevance, float) and relevance.is_integer():
        payload["legacy_relevance_exact"] = relevance
    return relevance, dumps_json_strict(payload)


def legacy_input_hash(content_hash: str) -> str:
    return hashlib.sha256(f"{content_hash}|{LEGACY_IMPORT_PROFILE}".encode("utf-8")).hexdigest()


def validate_and_parse_historical_line(
    raw_line: str,
    file_path: Path,
    line_no: int,
    *,
    file_date: str | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Strictly parse and validate one JSONL row shared by legacy import and Publisher preflight."""
    try:
        item = parse_json_strict(raw_line)
    except Exception as exc:
        m = _FALLBACK_ID_RE.search(raw_line)
        hint_id = m.group(1) if m else "unknown"
        raise StrictJsonlError(
            f"Malformed JSONL at {file_path}:{line_no} (id={hint_id}): {exc}"
        ) from exc

    if not isinstance(item, dict):
        raise StrictJsonlError(
            f"Malformed JSONL at {file_path}:{line_no} (id=unknown): expected JSON object"
        )
    if not item.get("id"):
        raise StrictJsonlError(
            f"Missing 'id' at {file_path}:{line_no} (id=missing)"
        )

    raw_id = str(item["id"]).strip()
    if not is_valid_arxiv_id(raw_id):
        raise StrictJsonlError(
            f"Invalid arXiv id {raw_id!r} at {file_path}:{line_no} (id={raw_id})"
        )

    base_id, parsed_ver, has_explicit = parse_arxiv_id_version(raw_id)
    version = parsed_ver if has_explicit else 0

    warning: str | None = None
    if file_date is not None:
        row_date = str(item.get("date") or "").strip()
        if row_date and _DATE_RE.match(row_date) and row_date != file_date:
            warning = (
                f"Date mismatch at {file_path}:{line_no} id={base_id}: "
                f"row_date={row_date} != file_date={file_date}; using file_date"
            )

    try:
        cats, primary_cat = coerce_categories(
            item.get("categories"), item.get("primary_category")
        )
        if not cats or not primary_cat:
            raise ValueError("categories/primary_category must be non-empty")
        authors = coerce_authors(item.get("authors"))
        relevance, payload_json = build_legacy_payload(item)
    except ValueError as exc:
        raise StrictJsonlError(
            f"Invalid publishable row at {file_path}:{line_no} (id={base_id}): {exc}"
        ) from exc

    effective_date = file_date or "1970-01-01"
    ts_ms = date_to_utc_ms(effective_date)
    title = str(item.get("title") or "")
    summary = str(item.get("summary") or "")
    c_hash = compute_content_hash(title, summary, authors)
    abs_url = str(item.get("abs") or f"https://arxiv.org/abs/{base_id}")
    pdf_url = str(item.get("pdf") or f"https://arxiv.org/pdf/{base_id}")
    diag_decision = item.get("decision")
    decision_explicit = diag_decision in ("INCLUDE", "EXCLUDE", "UNCERTAIN")
    decision = diag_decision if decision_explicit else "INCLUDE"

    normalized = {
        "base_id": base_id,
        "version": version,
        "file_date": effective_date,
        "ts_ms": ts_ms,
        "title": title,
        "summary": summary,
        "authors_json": dumps_json_strict(authors),
        "cats_json": dumps_json_strict(cats),
        "primary_cat": primary_cat,
        "content_hash": c_hash,
        "abs_url": abs_url,
        "pdf_url": pdf_url,
        "decision": decision,
        "decision_explicit": decision_explicit,
        "relevance": relevance,
        "payload_json": payload_json,
    }
    return normalized, warning


def iter_jsonl_file_lines(file_path: Path) -> Iterator[tuple[int, str]]:
    """Stream LF-delimited bytes, strip one optional file-leading UTF-8 BOM, and preserve non-JSON whitespace."""
    with file_path.open("rb") as fh:
        for line_no, raw_bytes in enumerate(fh, start=1):
            line_bytes = raw_bytes[:-1] if raw_bytes.endswith(b"\n") else raw_bytes
            if line_no == 1 and line_bytes.startswith(b"\xef\xbb\xbf"):
                line_bytes = line_bytes[3:]
            try:
                line_text = line_bytes.decode("utf-8", errors="strict")
            except UnicodeDecodeError as exc:
                lossy = line_bytes.decode("utf-8", errors="replace")
                m = _FALLBACK_ID_RE.search(lossy)
                hint_id = m.group(1) if m else "unknown"
                raise StrictJsonlError(
                    f"Invalid UTF-8 encoding at {file_path}:{line_no} (id={hint_id}): {exc}"
                ) from exc
            if line_text == "":
                continue
            yield line_no, line_text
