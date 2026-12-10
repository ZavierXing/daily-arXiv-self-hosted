#!/usr/bin/env python3
"""Verify a migrated SQLite store against an immutable pre-migration backup."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from publisher.publisher import build_appendix_c_sql  # noqa: E402
from storage.config import get_analysis_profile, get_publish_legacy_profiles  # noqa: E402
from storage.schema import (  # noqa: E402
    LEGACY_REC,
    normalize_arxiv_id,
    parse_managed_english_filename,
)


class ShadowVerificationError(RuntimeError):
    """Raised when migrated marks/reviews or public output diverge from the backup."""


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _normalize_mark(row: sqlite3.Row) -> tuple[str, str, tuple[Any, ...]]:
    user = str(row["user"])
    base_id = normalize_arxiv_id(str(row["id"]))
    try:
        categories = json.loads(row["categories"]) if row["categories"] else None
    except (TypeError, ValueError):
        categories = row["categories"]
    payload = (
        row["title"],
        row["url"],
        row["date"],
        json.dumps(categories, sort_keys=True, ensure_ascii=False) if categories is not None else None,
        row["relevance_score"],
        row["topic"],
        row["marked_at"],
    )
    return user, base_id, payload


def _normalize_review(row: sqlite3.Row) -> tuple[str, str, str, str, tuple[Any, ...]]:
    user = str(row["user"])
    base_id = normalize_arxiv_id(str(row["id"]))
    mode = str(row["mode"])
    lang = str(row["lang"])
    try:
        sections = json.loads(row["sections"]) if row["sections"] else {}
    except (TypeError, ValueError):
        sections = {}
    if isinstance(sections, dict) and sections.get("recommend") is not None:
        sections["recommend"] = LEGACY_REC.get(sections["recommend"], sections["recommend"])
    recommend = LEGACY_REC.get(row["recommend"], row["recommend"])
    payload = (
        row["venue"],
        row["model"],
        row["title"],
        json.dumps(sections, sort_keys=True, ensure_ascii=False),
        row["rating"],
        recommend,
        row["confidence"],
        row["elapsed"],
        row["created_at"],
    )
    return user, base_id, mode, lang, payload


def _verify_legacy_rows(source: sqlite3.Connection, target: sqlite3.Connection) -> dict[str, int]:
    source_marks: dict[tuple[str, str], Counter[tuple[Any, ...]]] = defaultdict(Counter)
    for row in source.execute("SELECT * FROM marks"):
        user, base_id, payload = _normalize_mark(row)
        source_marks[(user, base_id)][payload] += 1
    target_marks: dict[tuple[str, str], Counter[tuple[Any, ...]]] = defaultdict(Counter)
    for row in target.execute("SELECT * FROM marks"):
        user, base_id, payload = _normalize_mark(row)
        target_marks[(user, base_id)][payload] += 1
    for key, payloads in source_marks.items():
        if key not in target_marks:
            raise ShadowVerificationError(f"migrated marks missing key {key!r}")
        if payloads - target_marks[key]:
            raise ShadowVerificationError(f"migrated mark payload mismatch for {key!r}")

    source_reviews: dict[tuple[str, str, str, str], Counter[tuple[Any, ...]]] = defaultdict(Counter)
    for row in source.execute("SELECT * FROM reviews"):
        user, base_id, mode, lang, payload = _normalize_review(row)
        source_reviews[(user, base_id, mode, lang)][payload] += 1
    target_reviews: dict[tuple[str, str, str, str], Counter[tuple[Any, ...]]] = defaultdict(Counter)
    for row in target.execute("SELECT * FROM reviews"):
        user, base_id, mode, lang, payload = _normalize_review(row)
        target_reviews[(user, base_id, mode, lang)][payload] += 1
    for key, payloads in source_reviews.items():
        if key not in target_reviews:
            raise ShadowVerificationError(f"migrated reviews missing key {key!r}")
        if payloads - target_reviews[key]:
            raise ShadowVerificationError(f"migrated review payload mismatch for {key!r}")

    return {
        "marks": sum(sum(c.values()) for c in target_marks.values()),
        "reviews": sum(sum(c.values()) for c in target_reviews.values()),
    }


def _verify_public_projection(
    target: sqlite3.Connection,
    *,
    data_dir: Path,
    assets_dir: Path,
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
    expected: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        expected[str(row["paper_date"])].add(str(row["arxiv_id"]))

    expected_files = {f"{date}_AI_enhanced_English.jsonl" for date in expected}
    managed_english = {
        entry.name
        for entry in data_dir.iterdir()
        if entry.is_file() and parse_managed_english_filename(entry.name) is not None
    }
    if managed_english != expected_files:
        raise ShadowVerificationError(
            f"managed English file set mismatch: expected={sorted(expected_files)} actual={sorted(managed_english)}"
        )
    for date, expected_ids in expected.items():
        path = data_dir / f"{date}_AI_enhanced_English.jsonl"
        if not path.is_file():
            raise ShadowVerificationError(f"missing managed JSONL {path}")
        actual_ids: set[str] = set()
        for line_no, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
            except json.JSONDecodeError as exc:
                raise ShadowVerificationError(f"invalid JSON in {path}:{line_no}: {exc}") from exc
            actual_ids.add(str(record.get("id")))
        if actual_ids != expected_ids:
            raise ShadowVerificationError(
                f"JSONL ids mismatch for {path}: expected={sorted(expected_ids)} actual={sorted(actual_ids)}"
            )

    manifest_path = assets_dir / "file-list.txt"
    manifest = [
        line.strip()
        for line in manifest_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    preserved_non_english = [
        name for name in manifest if parse_managed_english_filename(name) is None
    ]
    required = expected_files | set(preserved_non_english)
    missing = sorted(required - set(manifest))
    if missing:
        raise ShadowVerificationError(f"manifest missing entries: {missing}")
    for name in preserved_non_english:
        if not (data_dir / name).is_file() and not (assets_dir / name).is_file():
            raise ShadowVerificationError(f"manifest references missing preserved file: {name}")
    return {
        "english_files": len(expected_files),
        "manifest_entries": len(manifest),
        "preserved_non_english": len(preserved_non_english),
    }


def verify_shadow_migration(
    *,
    source_db: str | Path,
    target_db: str | Path,
    data_dir: str | Path,
    assets_dir: str | Path,
) -> dict[str, int]:
    source_path = Path(source_db)
    target_path = Path(target_db)
    data_path = Path(data_dir)
    assets_path = Path(assets_dir)
    if not source_path.is_file():
        raise ShadowVerificationError(f"missing immutable backup: {source_path}")
    if not target_path.is_file():
        raise ShadowVerificationError(f"missing migrated database: {target_path}")
    source = _open_ro(source_path)
    target = _open_ro(target_path)
    try:
        legacy = _verify_legacy_rows(source, target)
        public = _verify_public_projection(
            target,
            data_dir=data_path,
            assets_dir=assets_path,
        )
    finally:
        source.close()
        target.close()
    return {**legacy, **public}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", required=True)
    parser.add_argument("--target-db", required=True)
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--assets-dir", required=True)
    args = parser.parse_args(argv)
    try:
        report = verify_shadow_migration(
            source_db=args.source_db,
            target_db=args.target_db,
            data_dir=args.data_dir,
            assets_dir=args.assets_dir,
        )
    except ShadowVerificationError as exc:
        print(f"SHADOW VERIFICATION FAILED: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
