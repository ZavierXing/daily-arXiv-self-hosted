"""Bounded digest manifest parsing and schema validation for immutable publication.

Accepted shape (schema_version 1):
{
  "schema_version": 1,
  "dates": {
    "YYYY-MM-DD": {
      "summaries": {
        "English" | "Chinese": {
          "digest": "<64 lowercase hex sha256>",
          "provenance": "db_published" | "preserved_snapshot"
        }
      },
      "evidence_digest": "<64 lowercase hex sha256>"  # optional
    }
  }
}

Object paths are derived from digests; observation timestamps remain inside the
respective evidence objects rather than in this manifest. All invalid inputs raise
the single generic ManifestError rejection without partial results.
"""

from __future__ import annotations

import json
import math
import os
import re
from pathlib import Path
from typing import Any

from quality.models import (
    MAX_MANIFEST_JSON_BYTES,
    MAX_MANIFEST_JSON_COLLECTION_SIZE,
    MAX_MANIFEST_JSON_DEPTH,
    MAX_MANIFEST_JSON_STRING_LENGTH,
)
from storage.schema import is_valid_date_str

MANIFEST_SCHEMA_VERSION = 1
SUMMARY_LOCALES = frozenset({"English", "Chinese"})
MANIFEST_PROVENANCES = frozenset({"db_published", "preserved_snapshot"})
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_ASCII_DATE_RE = re.compile(r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
_OBJECTS_DIRNAME = "objects"


class ManifestError(ValueError):
    """Generic rejection for invalid or over-limit digest manifests."""


def _reject() -> None:
    raise ManifestError("invalid digest manifest")


def _require_digest(value: Any) -> str:
    if not isinstance(value, str) or not _SHA256_RE.match(value):
        _reject()
    return value


def manifest_object_relpath(digest: str) -> str:
    """Return the data-relative immutable object path derived from a digest."""
    _require_digest(digest)
    return f"{_OBJECTS_DIRNAME}/{digest}"


def manifest_object_path(
    data_dir: str | os.PathLike[str], digest: str
) -> Path:
    """Return the filesystem object path under the configured data directory."""
    return Path(data_dir) / manifest_object_relpath(digest)


def _validate_manifest_bounds(value: Any, *, decoded: bool) -> None:
    stack: list[tuple[Any, int]] = [(value, 1)]
    while stack:
        current, depth = stack.pop()
        if depth > MAX_MANIFEST_JSON_DEPTH:
            _reject()
        if isinstance(current, dict):
            if len(current) > MAX_MANIFEST_JSON_COLLECTION_SIZE:
                _reject()
            for key, item in current.items():
                if not isinstance(key, str):
                    _reject()
                if len(key) > MAX_MANIFEST_JSON_STRING_LENGTH:
                    _reject()
                try:
                    key.encode("utf-8", errors="strict")
                except UnicodeEncodeError:
                    _reject()
                stack.append((item, depth + 1))
        elif isinstance(current, list):
            if len(current) > MAX_MANIFEST_JSON_COLLECTION_SIZE:
                _reject()
            stack.extend((item, depth + 1) for item in current)
        elif isinstance(current, str):
            if len(current) > MAX_MANIFEST_JSON_STRING_LENGTH:
                _reject()
            try:
                current.encode("utf-8", errors="strict")
            except UnicodeEncodeError:
                _reject()
        elif isinstance(current, bool) or current is None:
            continue
        elif isinstance(current, int):
            continue
        elif isinstance(current, float):
            if not math.isfinite(current):
                _reject()
        else:
            _reject()
    if decoded:
        try:
            compact = json.dumps(
                value,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8", errors="strict")
        except (TypeError, ValueError, UnicodeEncodeError):
            _reject()
        if len(compact) > MAX_MANIFEST_JSON_BYTES:
            _reject()


def _validate_manifest_schema(document: Any) -> dict[str, Any]:
    if not isinstance(document, dict):
        _reject()
    if set(document) != {"schema_version", "dates"}:
        _reject()
    schema_version = document.get("schema_version")
    if type(schema_version) is not int or schema_version != MANIFEST_SCHEMA_VERSION:
        _reject()
    dates = document.get("dates")
    if not isinstance(dates, dict):
        _reject()
    normalized_dates: dict[str, Any] = {}
    for date_key, date_entry in dates.items():
        if (
            not isinstance(date_key, str)
            or not _ASCII_DATE_RE.match(date_key)
            or not is_valid_date_str(date_key)
        ):
            _reject()
        if not isinstance(date_entry, dict):
            _reject()
        date_keys = set(date_entry)
        if "summaries" not in date_keys or not date_keys <= {
            "summaries",
            "evidence_digest",
        }:
            _reject()
        summaries = date_entry.get("summaries")
        if not isinstance(summaries, dict) or not summaries:
            _reject()
        if not set(summaries) <= SUMMARY_LOCALES:
            _reject()
        normalized_summaries: dict[str, Any] = {}
        for locale, summary in summaries.items():
            if not isinstance(summary, dict) or set(summary) != {
                "digest",
                "provenance",
            }:
                _reject()
            digest = _require_digest(summary.get("digest"))
            provenance = summary.get("provenance")
            if not isinstance(provenance, str) or provenance not in MANIFEST_PROVENANCES:
                _reject()
            normalized_summaries[locale] = {
                "digest": digest,
                "provenance": provenance,
            }
        normalized_date: dict[str, Any] = {"summaries": normalized_summaries}
        if "evidence_digest" in date_entry:
            normalized_date["evidence_digest"] = _require_digest(
                date_entry.get("evidence_digest")
            )
        normalized_dates[date_key] = normalized_date
    return {"schema_version": MANIFEST_SCHEMA_VERSION, "dates": normalized_dates}


def validate_digest_manifest(value: Any) -> dict[str, Any]:
    """Validate an already-decoded manifest object and return a normalized copy."""
    if not isinstance(value, dict):
        _reject()
    _validate_manifest_bounds(value, decoded=True)
    return _validate_manifest_schema(value)


def _parse_json_no_duplicates(raw: str) -> Any:
    def object_pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, item in pairs:
            if key in result:
                _reject()
            result[key] = item
        return result

    def parse_constant(token: str) -> Any:
        raise ManifestError("invalid digest manifest")

    return json.loads(
        raw,
        object_pairs_hook=object_pairs_hook,
        parse_constant=parse_constant,
    )


def parse_digest_manifest(raw: Any) -> dict[str, Any]:
    """Parse and validate wire JSON or a decoded object; reject generically."""
    if isinstance(raw, dict):
        return validate_digest_manifest(raw)
    if isinstance(raw, (bytes, bytearray)):
        if len(raw) > MAX_MANIFEST_JSON_BYTES:
            _reject()
        try:
            text = bytes(raw).decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            _reject()
    elif isinstance(raw, str):
        try:
            encoded = raw.encode("utf-8", errors="strict")
        except UnicodeEncodeError:
            _reject()
        if len(encoded) > MAX_MANIFEST_JSON_BYTES:
            _reject()
        text = raw
    else:
        _reject()
    try:
        parsed = _parse_json_no_duplicates(text)
    except ManifestError:
        _reject()
    except (ValueError, TypeError, RecursionError, UnicodeDecodeError):
        _reject()
    _validate_manifest_bounds(parsed, decoded=False)
    return _validate_manifest_schema(parsed)
