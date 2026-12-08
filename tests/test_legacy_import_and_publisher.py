"""Tests for legacy_import_v1 (v0 snapshots), v0->v1 isolation, and minimal Publisher round-trip."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from publisher.publisher import (
    PublisherError,
    ensure_managed_english_filename,
    format_jsonl_record,
    rebuild_all_from_db,
    validate_existing_managed_jsonl,
    validate_jsonl_record,
)
from storage.config import ConfigError, get_analysis_profile, get_publish_legacy_profiles
from storage.db import conn, write_tx
from storage.legacy_import import LegacyImportError, import_legacy_jsonl
from storage.migrate import initialize_database
from storage.schema import compute_content_hash


def _make_legacy_row(i: int, *, omit_optional: bool = False) -> dict:
    row: dict = {
        "id": f"2609.{i:05d}",
        "title": f"Paper Title {i}",
        "summary": f"Abstract body for paper {i}.",
        "authors": [f"Author {i}A", f"Author {i}B"],
        "categories": ["cs.DC", "cs.LG"],
        "abs": f"https://arxiv.org/abs/2609.{i:05d}",
        "pdf": f"https://arxiv.org/pdf/2609.{i:05d}",
        "AI": {
            "tldr": f"TLDR {i}",
            "motivation": f"Motivation {i}",
            "method": f"Method {i}",
            "result": f"Result {i}",
            "conclusion": f"Conclusion {i}",
        },
    }
    if not omit_optional:
        row["primary_category"] = "cs.LG"
        row["relevance_score"] = (i % 10) + 1
        row["relevance_reason"] = f"Reason {i}"
        row["topic"] = f"Topic {i % 5}"
        row["deep"] = (i % 3 == 0)
        row["trend_tags"] = [f"tag-{i % 4}", "distributed"]
    return row


def test_legacy_import_1050_rows_and_exact_publisher_roundtrip(
    isolated_env: dict[str, Path],
) -> None:
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    # Pre-existing Chinese data + file-list entry (plus one dangling non-existent entry)
    zh_name = "2026-08-30_AI_enhanced_Chinese.jsonl"
    (data_dir / zh_name).write_text('{"id":"2608.00001","categories":["cs.AI"]}\n', encoding="utf-8")
    (assets_dir / "file-list.txt").write_text(
        f"{zh_name}\n2026-08-29_AI_enhanced_Chinese.jsonl\n",
        encoding="utf-8",
    )

    # Write 1050 rows across 3 dates; include one row omitting optional/primary_category fields
    rows_by_id: dict[str, dict] = {}
    dates = ["2026-09-01", "2026-09-02", "2026-09-03"]
    for d_idx, d in enumerate(dates):
        lines = []
        for j in range(350):
            idx = d_idx * 350 + j + 1
            omit = idx == 1  # first row lacks primary_category and optional metadata
            r = _make_legacy_row(idx, omit_optional=omit)
            rows_by_id[r["id"]] = r
            lines.append(json.dumps(r, ensure_ascii=False))
        (data_dir / f"{d}_AI_enhanced_English.jsonl").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )

    dry = import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    assert dry.files_scanned == 3
    assert dry.lines_read == 1050
    assert dry.unique_ids == 1050

    c = conn(db_path=db_path)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
    finally:
        c.close()

    imp = import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)
    assert imp.papers_inserted == 1050
    assert imp.versions_inserted == 1050
    assert imp.results_inserted == 1050

    c = conn(db_path=db_path)
    try:
        # Un-suffixed legacy snapshots stored at version=0 with content_source='legacy_inferred'
        pv0 = c.execute(
            "SELECT version, content_source FROM paper_versions WHERE arxiv_id='2609.00001'"
        ).fetchone()
        assert pv0["version"] == 0
        assert pv0["content_source"] == "legacy_inferred"
    finally:
        c.close()

    # Rebuild from DB
    rep = rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert rep.rows_written == 1050
    assert sorted(rep.dates_written) == dates
    assert rep.chinese_preserved == [zh_name]

    manifest_lines = (assets_dir / "file-list.txt").read_text(encoding="utf-8").splitlines()
    assert zh_name in manifest_lines
    assert "2026-08-29_AI_enhanced_Chinese.jsonl" not in manifest_lines
    for d in dates:
        assert f"{d}_AI_enhanced_English.jsonl" in manifest_lines

    # Verify exact round-trip + app.js / statistic.js field parity
    emitted: dict[str, dict] = {}
    for d in dates:
        p = data_dir / f"{d}_AI_enhanced_English.jsonl"
        for line in p.read_text(encoding="utf-8").splitlines():
            obj = json.loads(line)
            emitted[obj["id"]] = obj

    assert len(emitted) == 1050

    # Verify EVERY paper's exact round-trip across all 1,050 rows
    for pid, orig in rows_by_id.items():
        got = emitted[pid]
        assert got["id"] == pid
        assert got["title"] == orig["title"]
        assert got["summary"] == orig["summary"]
        assert got["authors"] == orig["authors"]
        assert got["abs"] == orig["abs"]
        assert got["pdf"] == orig["pdf"]
        assert got["AI"] == orig["AI"]

        exp_primary = orig.get("primary_category") or orig["categories"][0]
        exp_cats = [exp_primary] + [c for c in orig["categories"] if c != exp_primary]
        assert got["primary_category"] == exp_primary
        assert got["categories"] == exp_cats  # exact ordered list!

        assert got["relevance_score"] == orig.get("relevance_score", None)
        assert got["relevance_reason"] == orig.get("relevance_reason", "")
        assert got["topic"] == orig.get("topic", "")
        assert got["deep"] is orig.get("deep", False)
        assert got["trend_tags"] == orig.get("trend_tags", [])

        # app.js / statistic.js contract checks
        assert isinstance(got["categories"], list) and len(got["categories"]) >= 1
        assert got["categories"][0] == got["primary_category"]
        assert isinstance(got["AI"]["tldr"], str) and got["AI"]["tldr"]
        assert isinstance(got["trend_tags"], list)
        assert isinstance(got["deep"], bool)
        assert got["relevance_score"] is None or isinstance(got["relevance_score"], (int, float))


def test_legacy_ai_inner_keys_and_float_relevance_preserved(
    isolated_env: dict[str, Path],
) -> None:
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    row = {
        "id": "2609.00999",
        "title": "Float & Inner AI Test",
        "summary": "Summary text",
        "authors": ["Alice"],
        "categories": ["cs.LG", "cs.AI"],
        "primary_category": "cs.AI",
        "abs": "https://arxiv.org/abs/2609.00999",
        "pdf": "https://arxiv.org/pdf/2609.00999",
        "relevance_score": 8.75,
        "relevance_reason": "Strong match",
        "topic": "outer-topic",
        "deep": True,
        "trend_tags": ["t1"],
        "AI": {
            "tldr": "tldr text",
            "motivation": "mot text",
            "method": "met text",
            "result": "res text",
            "conclusion": "con text",
            "topic": "inner-topic",
            "custom_extra": "keep-me",
        },
    }
    (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
        json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    import_legacy_jsonl(data_dir=data_dir, db_path=db_path)
    rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)

    emitted = json.loads(
        (data_dir / "2026-09-01_AI_enhanced_English.jsonl").read_text(encoding="utf-8").strip()
    )
    assert emitted["topic"] == "outer-topic"
    assert emitted["AI"]["topic"] == "inner-topic"
    assert emitted["AI"]["custom_extra"] == "keep-me"
    assert emitted["relevance_score"] == 8.75
    assert emitted["categories"] == ["cs.AI", "cs.LG"]

    # Flat payload representation backward compatibility
    flat_rec = format_jsonl_record(
        {
            "arxiv_id": "2609.00998",
            "title": "Flat",
            "summary": "Sum",
            "authors_json": '["Bob"]',
            "categories_json": '["cs.SE"]',
            "primary_category": "cs.SE",
            "abs": "https://arxiv.org/abs/2609.00998",
            "pdf": "https://arxiv.org/pdf/2609.00998",
            "relevance": 7,
            "payload_json": json.dumps(
                {
                    "tldr": "t",
                    "motivation": "m",
                    "method": "me",
                    "result": "r",
                    "conclusion": "c",
                    "topic": "flat-topic",
                    "relevance_reason": "rr",
                    "deep": False,
                    "trend_tags": ["x"],
                }
            ),
        }
    )
    assert flat_rec["AI"]["tldr"] == "t"
    assert flat_rec["topic"] == "flat-topic"


def test_v0_legacy_snapshot_isolated_from_api_v1(isolated_env: dict[str, Path]) -> None:
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    row = _make_legacy_row(42)
    (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
        json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    import_legacy_jsonl(data_dir=data_dir, db_path=db_path)

    # Simulate Producer discovering API-confirmed v1 with different title/summary
    c = conn(db_path=db_path)
    try:
        v1_title = "API Confirmed v1 Title"
        v1_summary = "API Confirmed v1 Abstract"
        v1_authors = ["Author 42A", "Author 42B"]
        v1_hash = compute_content_hash(v1_title, v1_summary, v1_authors)
        with write_tx(c):
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json,
                    content_hash, content_source, arxiv_published_at,
                    arxiv_updated_at, first_seen_at
                ) VALUES (?, 1, ?, ?, ?, ?, 'arxiv_api', 2000, 2000, 2000)""",
                ("2609.00042", v1_title, v1_summary, json.dumps(v1_authors), v1_hash),
            )
            c.execute(
                "UPDATE papers SET latest_version = 1, latest_version_first_seen_at = 2000 WHERE arxiv_id = '2609.00042'"
            )
    finally:
        c.close()

    # Before current-profile v1 finishes, legacy_import_v1 stays paired with v0 snapshot!
    rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    out1 = json.loads((data_dir / "2026-09-01_AI_enhanced_English.jsonl").read_text(encoding="utf-8").strip())
    assert out1["title"] == "Paper Title 42"
    assert out1["summary"] == "Abstract body for paper 42."

    # Once current-profile v1 finishes, it supersedes v0 cleanly with v1 title/summary
    prof = get_analysis_profile()
    c = conn(db_path=db_path)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_results (
                    arxiv_id, version, analysis_profile, input_hash, prompt_version,
                    decision, relevance, payload_json, created_at, updated_at
                ) VALUES (?, 1, ?, 'ih', 'pv', 'INCLUDE', 10, ?, 3000, 3000)""",
                (
                    "2609.00042",
                    prof,
                    json.dumps(
                        {
                            "tldr": "v1 tldr",
                            "motivation": "v1 mot",
                            "method": "v1 met",
                            "result": "v1 res",
                            "conclusion": "v1 con",
                            "topic": "v1 topic",
                            "relevance_reason": "v1 reason",
                            "deep": False,
                            "trend_tags": [],
                        }
                    ),
                ),
            )
    finally:
        c.close()

    rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    out2 = json.loads((data_dir / "2026-09-01_AI_enhanced_English.jsonl").read_text(encoding="utf-8").strip())
    assert out2["title"] == "API Confirmed v1 Title"
    assert out2["AI"]["tldr"] == "v1 tldr"


def test_negative_guards_publisher_and_legacy_import(isolated_env: dict[str, Path]) -> None:
    # Unmanaged / invalid calendar filename guard
    with pytest.raises(PublisherError):
        ensure_managed_english_filename("2026-09-01_AI_enhanced_Chinese.jsonl")
    with pytest.raises(PublisherError):
        ensure_managed_english_filename("2026-02-30_AI_enhanced_English.jsonl")
    with pytest.raises(PublisherError):
        ensure_managed_english_filename("../escape.jsonl")

    # Missing required JSONL fields rejected
    valid_base = {
        "id": "2609.00001",
        "title": "T",
        "summary": "S",
        "authors": ["A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2609.00001",
        "pdf": "https://arxiv.org/pdf/2609.00001",
        "AI": {"tldr": "t", "motivation": "m", "method": "m", "result": "r", "conclusion": "c"},
        "relevance_score": 5,
        "relevance_reason": "rr",
        "topic": "tp",
        "deep": False,
        "trend_tags": [],
    }
    for missing_key in ("relevance_score", "topic", "deep"):
        bad = dict(valid_base)
        bad.pop(missing_key)
        with pytest.raises(PublisherError):
            validate_jsonl_record(bad)

    bad_cat = dict(valid_base)
    bad_cat["categories"] = ["cs.AI", "cs.LG"]
    with pytest.raises(PublisherError):
        validate_jsonl_record(bad_cat)

    # Reversed PUBLISH_LEGACY_PROFILES rejected
    with pytest.raises(ConfigError):
        get_publish_legacy_profiles("legacy_import_v1,old_profile")

    # Malformed legacy JSONL aborts fail-closed in both dry-run and real import
    data_dir = isolated_env["data_dir"]
    store_dir = isolated_env["store_dir"]
    db_path = isolated_env["db_path"]

    bad_file = data_dir / "2026-09-05_AI_enhanced_English.jsonl"
    bad_file.write_text("{not-json\n", encoding="utf-8")
    with pytest.raises(LegacyImportError):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    # Zero files created in store_dir by dry-run
    assert list(store_dir.iterdir()) == []

    # Invalid calendar date rejected in both dry-run and real import
    bad_cal = data_dir / "2026-02-30_AI_enhanced_English.jsonl"
    bad_file.unlink()
    bad_cal.write_text(json.dumps(_make_legacy_row(10)) + "\n", encoding="utf-8")
    with pytest.raises(LegacyImportError, match="Invalid calendar date"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    with pytest.raises(LegacyImportError, match="Invalid calendar date"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)
    bad_cal.unlink()

    # Invalid publishable shape (missing categories) fails dry-run and real import before touching DB
    initialize_database(db_path=db_path)
    no_cat_row = _make_legacy_row(11)
    no_cat_row["categories"] = []
    no_cat_row.pop("primary_category", None)
    (data_dir / "2026-09-05_AI_enhanced_English.jsonl").write_text(
        json.dumps(no_cat_row) + "\n", encoding="utf-8"
    )
    with pytest.raises(LegacyImportError, match="categories"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    with pytest.raises(LegacyImportError, match="categories"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)

    # Same-version content_hash conflict in legacy import warns and skips entire row
    (data_dir / "2026-09-05_AI_enhanced_English.jsonl").write_text(
        json.dumps(_make_legacy_row(77)) + "\n", encoding="utf-8"
    )
    (data_dir / "2026-09-06_AI_enhanced_English.jsonl").write_text(
        json.dumps({**_make_legacy_row(77), "title": "Mutated Title"}) + "\n", encoding="utf-8"
    )
    rep = import_legacy_jsonl(data_dir=data_dir, db_path=db_path)
    assert rep.hash_conflicts == 1
    assert any("2609.00077" in w and "v0" in w and "2026-09-06" in w for w in rep.warnings)
    c = conn(db_path=db_path)
    try:
        title = c.execute(
            "SELECT title FROM paper_versions WHERE arxiv_id='2609.00077' AND version=0"
        ).fetchone()["title"]
        assert title == "Paper Title 77"
    finally:
        c.close()


def test_conflicting_legacy_row_skipped_without_attaching_result(
    isolated_env: dict[str, Path],
) -> None:
    """When a version exists without legacy_import_v1, conflicting incoming row must skip completely."""
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    api_title = "Official API v1 Title"
    api_summary = "Official API v1 Abstract"
    api_authors = ["Author A"]
    api_hash = compute_content_hash(api_title, api_summary, api_authors)

    inf_title = "Inferred v0 Title"
    inf_summary = "Inferred v0 Abstract"
    inf_authors = ["Author B"]
    inf_hash = compute_content_hash(inf_title, inf_summary, inf_authors)

    c = conn(db_path=db_path)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2609.00101', '2026-09-01', 1000, 1000, 1000, 1000, 1,
                          '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2609.00101',
                          'https://arxiv.org/pdf/2609.00101', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json,
                    content_hash, content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2609.00101', 1, ?, ?, ?, ?, 'arxiv_api', 1000, 1000, 1000)""",
                (api_title, api_summary, json.dumps(api_authors), api_hash),
            )
            c.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2609.00102', '2026-09-01', 1000, 1000, 1000, 1000, 0,
                          '["cs.DC"]', 'cs.DC', 'https://arxiv.org/abs/2609.00102',
                          'https://arxiv.org/pdf/2609.00102', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json,
                    content_hash, content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2609.00102', 0, ?, ?, ?, ?, 'legacy_inferred', 1000, 1000, 1000)""",
                (inf_title, inf_summary, json.dumps(inf_authors), inf_hash),
            )
    finally:
        c.close()

    # Legacy file attempts to attach different title/TLDR to v1 (arxiv_api) and v0 (legacy_inferred)
    r_v1 = {**_make_legacy_row(101), "id": "2609.00101v1", "title": "Conflicting Legacy v1"}
    r_v0 = {**_make_legacy_row(102), "id": "2609.00102", "title": "Conflicting Legacy v0"}
    (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
        json.dumps(r_v1) + "\n" + json.dumps(r_v0) + "\n",
        encoding="utf-8",
    )

    rep = import_legacy_jsonl(data_dir=data_dir, db_path=db_path)
    assert rep.hash_conflicts == 2
    assert rep.results_inserted == 0
    assert any("2609.00101" in w and "v1" in w for w in rep.warnings)
    assert any("2609.00102" in w and "v0" in w for w in rep.warnings)

    c = conn(db_path=db_path)
    try:
        assert c.execute("SELECT COUNT(*) FROM analysis_results").fetchone()[0] == 0
        assert (
            c.execute("SELECT primary_category FROM papers WHERE arxiv_id='2609.00101'").fetchone()[0]
            == "cs.LG"
        )
        assert (
            c.execute("SELECT title FROM paper_versions WHERE arxiv_id='2609.00101' AND version=1").fetchone()[0]
            == api_title
        )
    finally:
        c.close()

    # Publisher emits no mismatched pair
    pub_rep = rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert pub_rep.rows_written == 0


def test_publisher_fail_closed_on_malformed_managed_jsonl_and_impossible_date(
    isolated_env: dict[str, Path],
) -> None:
    """Publisher validates existing managed JSONLs before touching public outputs or pruning."""
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    # Seed one valid paper for 2026-09-01
    row = _make_legacy_row(1)
    (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
        json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    import_legacy_jsonl(data_dir=data_dir, db_path=db_path)

    # Seed valid Chinese file + manifest + dirty/pending markers + impossible-calendar file
    zh_name = "2026-08-30_AI_enhanced_Chinese.jsonl"
    (data_dir / zh_name).write_text('{"id":"2608.00001","categories":["cs.AI"]}\n', encoding="utf-8")
    manifest = assets_dir / "file-list.txt"
    manifest.write_text(f"{zh_name}\n2026-09-01_AI_enhanced_English.jsonl\n", encoding="utf-8")
    impossible_file = data_dir / "2026-02-30_AI_enhanced_English.jsonl"
    impossible_file.write_text("{keep-unmanaged-impossible-date\n", encoding="utf-8")

    c = conn(db_path=db_path)
    try:
        with write_tx(c):
            c.execute("INSERT INTO publisher_dirty_dates VALUES ('2026-09-01', 100)")
            c.execute("INSERT INTO schema_meta VALUES ('publisher_rebuild_pending', '1')")
    finally:
        c.close()

    # Case 1: Malformed line in a date being replaced (2026-09-01)
    target_01 = data_dir / "2026-09-01_AI_enhanced_English.jsonl"
    original_01_content = '{malformed {"id": "2609.00001"}\n'
    target_01.write_text(original_01_content, encoding="utf-8")

    with pytest.raises(PublisherError, match=r"2026-09-01_AI_enhanced_English\.jsonl:1.*2609\.00001"):
        rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)

    # Original file, manifest, dirty date, and rebuild marker are all preserved!
    assert target_01.read_text(encoding="utf-8") == original_01_content
    assert manifest.read_text(encoding="utf-8") == f"{zh_name}\n2026-09-01_AI_enhanced_English.jsonl\n"
    assert impossible_file.exists()
    c = conn(db_path=db_path)
    try:
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 1
        assert c.execute("SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'").fetchone()[0] == "1"
    finally:
        c.close()

    # Fix 2026-09-01, but corrupt an extra file (2026-09-09) that would be pruned
    target_01.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
    prune_corrupt = data_dir / "2026-09-09_AI_enhanced_English.jsonl"
    prune_corrupt.write_text("{corrupt-to-be-pruned\n", encoding="utf-8")

    with pytest.raises(PublisherError, match=r"2026-09-09_AI_enhanced_English\.jsonl:1"):
        rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert prune_corrupt.exists()
    assert impossible_file.exists()

    # Remove corrupt file -> rebuild succeeds, prunes nothing extra, preserves impossible_file & Chinese entry!
    prune_corrupt.unlink()
    rep = rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert rep.rows_written == 1
    assert rep.chinese_preserved == [zh_name]
    assert impossible_file.exists()
    manifest_lines = manifest.read_text(encoding="utf-8").splitlines()
    assert zh_name in manifest_lines
    assert "2026-09-01_AI_enhanced_English.jsonl" in manifest_lines


def test_strict_json_nan_absent_ai_trailing_newline_and_bad_manifest_utf8(
    isolated_env: dict[str, Path],
) -> None:
    from storage.schema import parse_managed_english_filename

    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    # 1. Trailing newline in basename must NOT match managed filename predicate or be pruned
    assert parse_managed_english_filename("2026-09-09_AI_enhanced_English.jsonl\n") is None
    with pytest.raises(PublisherError):
        ensure_managed_english_filename("2026-09-09_AI_enhanced_English.jsonl\n")
    nl_file = data_dir / "2026-09-09_AI_enhanced_English.jsonl\n"
    nl_file.write_text('{"id":"2609.00010","categories":["cs.LG"]}\n', encoding="utf-8")

    # 2. NaN inside nested AI must fail BOTH import (dry-run & real) AND existing-file validation
    nan_file = data_dir / "2026-09-01_AI_enhanced_English.jsonl"
    nan_file.write_text(
        '{"id":"2609.00001","title":"T","summary":"S","categories":["cs.LG"],"AI":{"extra":NaN}}\n',
        encoding="utf-8",
    )
    with pytest.raises(LegacyImportError, match="2609.00001"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    with pytest.raises(LegacyImportError, match="2609.00001"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)
    with pytest.raises(PublisherError, match="2609.00001"):
        validate_existing_managed_jsonl(data_dir)

    # 3. Historical row with absent AI is accepted by BOTH import and preflight, and rebuilds cleanly
    nan_file.write_text(
        '{"id":"2609.00001","title":"No AI Row","summary":"Abstract","categories":["cs.LG"]}\n',
        encoding="utf-8",
    )
    assert validate_existing_managed_jsonl(data_dir) == 1
    rep_imp = import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)
    assert rep_imp.results_inserted == 1

    # 4. Invalid UTF-8 in assets/file-list.txt aborts BEFORE modifying any public JSONL
    manifest = assets_dir / "file-list.txt"
    manifest.write_bytes(b"\xff\xfeinvalid-utf8\n")
    original_01 = nan_file.read_text(encoding="utf-8")
    with pytest.raises(PublisherError, match="Invalid UTF-8"):
        rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert nan_file.read_text(encoding="utf-8") == original_01
    assert nl_file.exists()

    # Valid manifest -> rebuild succeeds, emits valid AI object, and leaves trailing-newline file alone
    manifest.write_text("", encoding="utf-8")
    rep_pub = rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert rep_pub.rows_written == 1
    assert nl_file.exists()
    rebuilt_obj = json.loads(nan_file.read_text(encoding="utf-8").strip())
    assert rebuilt_obj["AI"]["tldr"] == ""


def test_dry_run_unmigrated_baseline_wal_snapshot_checkpoint_retry_and_bounded_warnings(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3
    import subprocess
    import sys
    from storage.db import DatabaseNotInitializedError, copy_sqlite_snapshot_verified

    data_dir = isolated_env["data_dir"]
    store_dir = isolated_env["store_dir"]
    db_path = isolated_env["db_path"]

    # 1. Untouched tagged baseline DB: BOTH dry-run and real import must require explicit migration
    baseline_src = subprocess.check_output(
        ["git", "show", "refactor-baseline-022dc34:deploy/api/store.py"],
        text=True,
    )
    bmod = tmp_path / "bstore_dry.py"
    bmod.write_text(baseline_src, encoding="utf-8")
    base_dir = tmp_path / "base_var"
    base_dir.mkdir(parents=True)
    subprocess.check_call(
        [
            sys.executable,
            "-c",
            (
                "import importlib.util, os; "
                f"os.environ['ARXIV_STORE_DIR'] = {str(base_dir)!r}; "
                f"spec = importlib.util.spec_from_file_location('bstore', {str(bmod)!r}); "
                "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); "
                "m.mark_put('alice', '2609.00001', {'title':'Mark'})"
            ),
        ]
    )
    (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
        json.dumps(_make_legacy_row(1)) + "\n", encoding="utf-8"
    )
    with pytest.raises(DatabaseNotInitializedError):
        import_legacy_jsonl(
            data_dir=data_dir, db_path=base_dir / "store.sqlite3", store_dir=base_dir, dry_run=True
        )
    with pytest.raises(DatabaseNotInitializedError):
        import_legacy_jsonl(
            data_dir=data_dir, db_path=base_dir / "store.sqlite3", store_dir=base_dir, dry_run=False
        )

    # 2. Aliased snapshot destination must fail before removing/copying any file
    initialize_database(db_path=db_path, store_dir=store_dir)
    before_alias_bytes = db_path.read_bytes()
    with pytest.raises(ValueError, match="aliases source database"):
        copy_sqlite_snapshot_verified(db_path, db_path.parent)
    assert db_path.exists() and db_path.read_bytes() == before_alias_bytes

    # 3. Cold snapshot, orphan-WAL, and last-close checkpoint vanishing WAL retry
    cold_dir = tmp_path / "snap_cold"
    cold_snap = copy_sqlite_snapshot_verified(db_path, cold_dir)
    assert cold_snap.exists()

    # Keep an idle reader connection attached so SQLite does not auto-checkpoint & unlink -wal on writer close
    wal_holder = conn(db_path=db_path, store_dir=store_dir)
    wal_holder.execute("SELECT 1 FROM schema_meta").fetchall()
    try:
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            # Commit v0 paper into WAL without checkpointing so main DB file alone lacks it
            with write_tx(c):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES ('2609.00001', '2026-09-01', 1000, 1000, 1000, 1000, 0,
                              '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2609.00001',
                              'https://arxiv.org/pdf/2609.00001', 1000, 1000)"""
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json,
                        content_hash, content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES ('2609.00001', 0, 'Different WAL Title', 'S', '[]',
                              'otherhash', 'legacy_inferred', 1000, 1000, 1000)"""
                )
        finally:
            c.close()

        # Delete -shm to simulate orphan/missing -shm while -wal holds the committed frame
        shm_path = Path(f"{db_path}-shm")
        if shm_path.exists():
            shm_path.unlink()
        wal_path = Path(f"{db_path}-wal")
        assert wal_path.exists() and wal_path.stat().st_size > 0

        # Close last writer RIGHT AFTER attempt 1 copies src_main so src_wal/src_shm vanish mid-copy!
        import shutil
        import storage.db as db_mod

        real_copy2 = shutil.copy2
        main_copy_calls = 0

        def _last_close_mid_copy(src, dst):
            nonlocal main_copy_calls
            res = real_copy2(src, dst)
            if str(src) == str(db_path):
                main_copy_calls += 1
                if main_copy_calls == 1:
                    wal_holder.close()
            return res

        monkeypatch.setattr(db_mod.shutil, "copy2", _last_close_mid_copy)
        snap_dir = tmp_path / "snap_last_close_retry"
        snap_db = copy_sqlite_snapshot_verified(db_path, snap_dir)
        assert main_copy_calls == 2
        monkeypatch.undo()

        check_snap = conn(db_path=snap_db, store_dir=snap_dir)
        try:
            assert (
                check_snap.execute(
                    "SELECT title FROM paper_versions WHERE arxiv_id='2609.00001' AND version=0"
                ).fetchone()[0]
                == "Different WAL Title"
            )
        finally:
            check_snap.close()

        # Repeated instability must fail after max_attempts and clean up partial files
        bump_n = 0

        def _always_mutate(src, dst):
            nonlocal bump_n
            res = real_copy2(src, dst)
            if str(src) == str(db_path):
                bump_n += 1
                os.utime(src, (1_700_000_000 + bump_n, 1_700_000_000 + bump_n))
            return res

        monkeypatch.setattr(db_mod.shutil, "copy2", _always_mutate)
        unstable_dir = tmp_path / "snap_unstable"
        with pytest.raises(RuntimeError, match="after 3 attempts"):
            copy_sqlite_snapshot_verified(db_path, unstable_dir, max_attempts=3)
        assert list(unstable_dir.iterdir()) == []
        monkeypatch.undo()

        # Re-seed un-checkpointed WAL frame via fixture writer and verify dry-run opens ONLY temp DB
        wal_holder = conn(db_path=db_path, store_dir=store_dir)
        wal_holder.execute("SELECT 1 FROM schema_meta").fetchall()
        c2 = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c2):
                c2.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES ('2609.00002', '2026-09-01', 1000, 1000, 1000, 1000, 0,
                              '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2609.00002',
                              'https://arxiv.org/pdf/2609.00002', 1000, 1000)"""
                )
                c2.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json,
                        content_hash, content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES ('2609.00002', 0, 'WAL Only Title', 'S', '[]',
                              'walonlyhash', 'legacy_inferred', 1000, 1000, 1000)"""
                )
        finally:
            c2.close()

        (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
            json.dumps(_make_legacy_row(1))
            + "\n"
            + json.dumps(_make_legacy_row(2))
            + "\n"
            + json.dumps(_make_legacy_row(3))
            + "\n"
            + json.dumps(_make_legacy_row(3))
            + "\n",
            encoding="utf-8",
        )

        before_entries = sorted(p.name for p in store_dir.iterdir())
        before_db_bytes = db_path.read_bytes()
        before_wal_bytes = wal_path.read_bytes() if wal_path.exists() else b""
        assert len(before_wal_bytes) > 0

        import storage.legacy_import as imp_mod

        opened_dbs: list[str] = []
        real_db_conn = imp_mod.db_conn

        def _spy_db_conn(*, db_path=None, store_dir=None, **kwargs):
            opened_dbs.append(str(db_path))
            return real_db_conn(db_path=db_path, store_dir=store_dir, **kwargs)

        monkeypatch.setattr(imp_mod, "db_conn", _spy_db_conn)
        dry = import_legacy_jsonl(
            data_dir=data_dir, db_path=db_path, store_dir=store_dir, dry_run=True
        )
        monkeypatch.undo()
        assert opened_dbs and all(p != str(db_path) and "legacy-import-" in p for p in opened_dbs)
        assert sorted(p.name for p in store_dir.iterdir()) == before_entries
        assert db_path.read_bytes() == before_db_bytes
        assert (wal_path.read_bytes() if wal_path.exists() else b"") == before_wal_bytes
    finally:
        wal_holder.close()

    real = import_legacy_jsonl(
        data_dir=data_dir, db_path=db_path, store_dir=store_dir, dry_run=False
    )
    assert dry.hash_conflicts == real.hash_conflicts == 2
    assert dry.duplicates_skipped == real.duplicates_skipped == 1
    assert dry.papers_inserted == real.papers_inserted == 1
    assert dry.results_inserted == real.results_inserted == 1

    # 4. High-warning input (2,000 date mismatches) keeps report.warnings bounded
    many_lines = []
    for i in range(1, 2001):
        r = _make_legacy_row(i + 5000)
        r["date"] = "2026-08-01"  # conflicts with 2026-09-02 filename
        many_lines.append(json.dumps(r))
    (data_dir / "2026-09-02_AI_enhanced_English.jsonl").write_text(
        "\n".join(many_lines) + "\n", encoding="utf-8"
    )
    rep_warn = import_legacy_jsonl(
        data_dir=data_dir, db_path=db_path, store_dir=store_dir, dry_run=True
    )
    assert len(real.warnings) == 2
    assert rep_warn.date_conflicts == 2000
    assert len(rep_warn.warnings) == 50
    assert rep_warn.warnings_suppressed == (2000 + len(real.warnings) - 50)


def test_publisher_destination_dirs_u0085_whitespace_utf8_line_and_64bit_score_precision(
    isolated_env: dict[str, Path],
) -> None:
    import sqlite3

    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    # 1. Signed 64-bit boundaries, numeric & string overflow, integral float 8.0, and signed -0.0
    row_i64 = _make_legacy_row(1)
    row_i64["relevance_score"] = 9007199254740993
    row_f = _make_legacy_row(2)
    row_f["date"] = "2026-09-02"
    row_f["relevance_score"] = 8.75
    row_null = _make_legacy_row(3)
    row_null["date"] = "2026-09-02"
    row_null["relevance_score"] = None
    row_int_float = _make_legacy_row(4)
    row_int_float["date"] = "2026-09-02"
    row_int_float["relevance_score"] = 8.0
    row_neg_zero = _make_legacy_row(5)
    row_neg_zero["date"] = "2026-09-02"
    row_neg_zero["relevance_score"] = -0.0
    row_max_str = _make_legacy_row(6)
    row_max_str["date"] = "2026-09-02"
    row_max_str["relevance_score"] = "9223372036854775807"
    row_min_int = _make_legacy_row(7)
    row_min_int["date"] = "2026-09-02"
    row_min_int["relevance_score"] = -(1 << 63)

    f_01 = data_dir / "2026-09-01_AI_enhanced_English.jsonl"
    f_02 = data_dir / "2026-09-02_AI_enhanced_English.jsonl"
    f_01.write_text(json.dumps(row_i64) + "\n", encoding="utf-8")
    f_02.write_text(
        "\n".join(
            json.dumps(r)
            for r in (row_f, row_null, row_int_float, row_neg_zero, row_max_str, row_min_int)
        )
        + "\n",
        encoding="utf-8",
    )

    # Reject oversized integer (1 << 63) and oversized numeric string ("9223372036854775809", "-9223372036854775809")
    f_bad_int = data_dir / "2026-09-03_AI_enhanced_English.jsonl"
    for bad_idx, bad_score in enumerate(
        (1 << 63, "9223372036854775809", "-9223372036854775809"), start=10
    ):
        row_bad = _make_legacy_row(bad_idx)
        row_bad["relevance_score"] = bad_score
        f_bad_int.write_text(json.dumps(row_bad) + "\n", encoding="utf-8")
        with pytest.raises(
            LegacyImportError, match=rf"2026-09-03_AI_enhanced_English\.jsonl:1.*2609\.000{bad_idx}"
        ):
            import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
        with pytest.raises(
            LegacyImportError, match=rf"2026-09-03_AI_enhanced_English\.jsonl:1.*2609\.000{bad_idx}"
        ):
            import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)
    f_bad_int.unlink()

    import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=False)
    c = conn(db_path=db_path)
    try:
        stored = {
            r["arxiv_id"]: (r["t"], r["v"])
            for r in c.execute(
                "SELECT arxiv_id, typeof(relevance) AS t, relevance AS v FROM analysis_results ORDER BY arxiv_id"
            ).fetchall()
        }
        assert stored["2609.00001"] == ("integer", 9007199254740993)
        assert stored["2609.00002"] == ("real", 8.75)
        assert stored["2609.00003"] == ("null", None)
        assert stored["2609.00006"] == ("integer", 9223372036854775807)
        assert stored["2609.00007"] == ("integer", -(1 << 63))
    finally:
        c.close()

    rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    import math

    rebuilt_1 = json.loads(f_01.read_text(encoding="utf-8").splitlines()[0])
    rebuilt_02_map = {
        obj["id"]: obj for obj in (json.loads(line) for line in f_02.read_text(encoding="utf-8").splitlines())
    }
    assert rebuilt_1["relevance_score"] == 9007199254740993 and type(rebuilt_1["relevance_score"]) is int
    assert rebuilt_02_map["2609.00002"]["relevance_score"] == 8.75 and type(rebuilt_02_map["2609.00002"]["relevance_score"]) is float
    assert rebuilt_02_map["2609.00003"]["relevance_score"] is None
    assert rebuilt_02_map["2609.00004"]["relevance_score"] == 8.0 and type(rebuilt_02_map["2609.00004"]["relevance_score"]) is float
    assert (
        rebuilt_02_map["2609.00005"]["relevance_score"] == 0.0
        and type(rebuilt_02_map["2609.00005"]["relevance_score"]) is float
        and math.copysign(1.0, rebuilt_02_map["2609.00005"]["relevance_score"]) == -1.0
    )
    assert rebuilt_02_map["2609.00006"]["relevance_score"] == 9223372036854775807 and type(rebuilt_02_map["2609.00006"]["relevance_score"]) is int
    assert rebuilt_02_map["2609.00007"]["relevance_score"] == -(1 << 63) and type(rebuilt_02_map["2609.00007"]["relevance_score"]) is int

    # File-leading UTF-8 BOM imports & validates cleanly (matching SPA parsers), while later-line BOM fails!
    f_01.write_bytes(b"\xef\xbb\xbf" + f_01.read_bytes())
    dry_bom = import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    assert dry_bom.duplicates_skipped == 7
    rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)

    # Seed dirty state & rebuild marker before testing fail-closed preservation
    c = conn(db_path=db_path)
    try:
        with write_tx(c):
            c.execute("INSERT OR REPLACE INTO publisher_dirty_dates VALUES ('2026-09-01', 99)")
            c.execute("INSERT OR REPLACE INTO publisher_dirty_dates VALUES ('2026-09-02', 99)")
            c.execute("INSERT OR REPLACE INTO schema_meta VALUES ('publisher_rebuild_pending', '1')")
    finally:
        c.close()

    manifest = assets_dir / "file-list.txt"
    orig_01 = f_01.read_bytes()
    orig_02 = f_02.read_bytes()
    orig_manifest = manifest.read_bytes()

    def _assert_state_intact() -> None:
        assert f_01.read_bytes() == orig_01
        if f_02.is_file():
            assert f_02.read_bytes() == orig_02
        if manifest.is_file():
            assert manifest.read_bytes() == orig_manifest
        chk = conn(db_path=db_path)
        try:
            assert chk.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 2
            assert chk.execute("SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'").fetchone()[0] == "1"
        finally:
            chk.close()

    # 2. Directory at assets/file-list.txt aborts BEFORE modifying 2026-09-01 or 2026-09-02
    manifest.unlink()
    manifest.mkdir()
    with pytest.raises(PublisherError, match="non-regular public destination"):
        rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    _assert_state_intact()
    manifest.rmdir()
    manifest.write_bytes(orig_manifest)

    # 3. Directory at second report basename aborts BEFORE replacing 2026-09-01 or manifest
    f_02.unlink()
    f_02.mkdir()
    with pytest.raises(PublisherError, match="non-regular public destination"):
        rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    _assert_state_intact()
    f_02.rmdir()
    f_02.write_bytes(orig_02)

    # 4. Non-JSON U+0085 prefix AND mid-file UTF-8 BOM on line 2 both fail importer and Publisher preflight
    for bad_prefix in ("\u0085".encode("utf-8"), b"\xef\xbb\xbf"):
        f_02.write_bytes(
            (json.dumps(row_f) + "\n").encode("utf-8")
            + bad_prefix
            + (json.dumps(row_null) + "\n").encode("utf-8")
        )
        saved_02_bad_ws = f_02.read_bytes()
        with pytest.raises(LegacyImportError, match=r"2026-09-02_AI_enhanced_English\.jsonl:2.*2609\.00003"):
            import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
        with pytest.raises(PublisherError, match=r"2026-09-02_AI_enhanced_English\.jsonl:2.*2609\.00003"):
            rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
        assert f_01.read_bytes() == orig_01 and f_02.read_bytes() == saved_02_bad_ws and manifest.read_bytes() == orig_manifest

    # 5. Invalid UTF-8 bytes on line 2 report file, line number, and extractable ID
    f_02.write_bytes(
        (json.dumps(row_f) + "\n").encode("utf-8")
        + b'{"id":"2609.00003","title":"\xffbad","categories":["cs.LG"]}\n'
    )
    saved_02_bad = f_02.read_bytes()
    with pytest.raises(LegacyImportError, match=r"2026-09-02_AI_enhanced_English\.jsonl:2.*2609\.00003"):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path, dry_run=True)
    with pytest.raises(PublisherError, match=r"2026-09-02_AI_enhanced_English\.jsonl:2.*2609\.00003"):
        rebuild_all_from_db(db_path=db_path, data_dir=data_dir, assets_dir=assets_dir)
    assert f_01.read_bytes() == orig_01 and f_02.read_bytes() == saved_02_bad and manifest.read_bytes() == orig_manifest


def test_symlinked_db_wal_snapshot_alias_rejection_and_dry_run_parity(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    from storage.db import copy_sqlite_snapshot_verified

    actual_dir = tmp_path / "real_store"
    actual_db = actual_dir / "actual.sqlite3"
    initialize_database(db_path=actual_db, store_dir=actual_dir)

    link_dir = actual_dir / "link-source"
    link_dir.mkdir(mode=0o700)
    link_db = link_dir / "alias.sqlite3"
    link_db.symlink_to(actual_db)

    holder = conn(db_path=actual_db, store_dir=actual_dir)
    holder.execute("SELECT 1 FROM schema_meta").fetchall()
    try:
        c = conn(db_path=link_db, store_dir=link_dir)
        try:
            with write_tx(c):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES ('2609.00007', '2026-09-01', 1000, 1000, 1000, 1000, 0,
                              '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2609.00007',
                              'https://arxiv.org/pdf/2609.00007', 1000, 1000)"""
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json,
                        content_hash, content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES ('2609.00007', 0, 'Symlink WAL Title', 'S', '[]',
                              'symwalhash', 'legacy_inferred', 1000, 1000, 1000)"""
                )
        finally:
            c.close()

        # Passing either link_dir or actual_dir as destination must reject without deleting symlink or DB files
        for bad_dst in (link_dir, actual_dir):
            with pytest.raises(ValueError, match="aliases source database"):
                copy_sqlite_snapshot_verified(link_db, bad_dst)
        assert link_db.is_symlink() and link_db.resolve() == actual_db.resolve()
        assert actual_db.exists() and Path(f"{actual_db}-wal").exists()

        # Copying via symlink to a third dir captures committed WAL frames beside actual.sqlite3
        snap_dir = tmp_path / "snap_sym"
        snap_db = copy_sqlite_snapshot_verified(link_db, snap_dir)
        sc = conn(db_path=snap_db, store_dir=snap_dir)
        try:
            assert (
                sc.execute(
                    "SELECT title FROM paper_versions WHERE arxiv_id='2609.00007' AND version=0"
                ).fetchone()[0]
                == "Symlink WAL Title"
            )
        finally:
            sc.close()

        # Conflicting legacy row sees identical hash_conflicts across dry-run and real import via symlink
        data_dir = isolated_env["data_dir"]
        (data_dir / "2026-09-01_AI_enhanced_English.jsonl").write_text(
            json.dumps(_make_legacy_row(7)) + "\n", encoding="utf-8"
        )
        dry = import_legacy_jsonl(
            data_dir=data_dir, db_path=link_db, store_dir=link_dir, dry_run=True
        )
        real = import_legacy_jsonl(
            data_dir=data_dir, db_path=link_db, store_dir=link_dir, dry_run=False
        )
        assert dry.hash_conflicts == real.hash_conflicts == 1
        assert dry.results_inserted == real.results_inserted == 0
    finally:
        holder.close()
