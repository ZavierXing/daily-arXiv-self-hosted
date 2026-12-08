"""Tests for legacy_import_v1 (v0 snapshots), v0->v1 isolation, and minimal Publisher round-trip."""

from __future__ import annotations

import json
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
