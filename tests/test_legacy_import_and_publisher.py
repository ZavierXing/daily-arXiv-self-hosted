"""Tests for legacy_import_v1 (v0 snapshots), v0->v1 isolation, and minimal Publisher round-trip."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from publisher.publisher import (
    PublisherError,
    ensure_managed_english_filename,
    rebuild_all_from_db,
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

    # Check row 1 (missing primary_category & optional fields -> deterministic defaults)
    r1 = emitted["2609.00001"]
    assert r1["primary_category"] == "cs.DC"
    assert r1["categories"][0] == "cs.DC"
    assert r1["relevance_score"] is None
    assert r1["relevance_reason"] == ""
    assert r1["topic"] == ""
    assert r1["deep"] is False
    assert r1["trend_tags"] == []

    # Check row 2 (full fields -> exact round-trip + primary_category promoted to categories[0])
    orig2 = rows_by_id["2609.00002"]
    r2 = emitted["2609.00002"]
    assert r2["primary_category"] == "cs.LG"
    assert r2["categories"][0] == "cs.LG"
    assert set(r2["categories"]) == {"cs.LG", "cs.DC"}
    assert r2["AI"] == orig2["AI"]
    assert r2["relevance_score"] == orig2["relevance_score"]
    assert r2["relevance_reason"] == orig2["relevance_reason"]
    assert r2["topic"] == orig2["topic"]
    assert r2["deep"] == orig2["deep"]
    assert r2["trend_tags"] == orig2["trend_tags"]

    # app.js parseJsonl contract assertions
    for obj in (r1, r2):
        assert isinstance(obj["categories"], list) and len(obj["categories"]) >= 1
        assert obj["categories"][0] == obj["primary_category"]
        assert isinstance(obj["AI"]["tldr"], str) and obj["AI"]["tldr"]
        assert isinstance(obj["AI"]["motivation"], str)
        assert isinstance(obj["AI"]["method"], str)
        assert isinstance(obj["AI"]["result"], str)
        assert isinstance(obj["AI"]["conclusion"], str)
        # statistic.js parse contract assertions
        assert isinstance(obj["trend_tags"], list)
        assert isinstance(obj["deep"], bool)
        assert obj["relevance_score"] is None or isinstance(obj["relevance_score"], int)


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
    # Unmanaged filename guard
    with pytest.raises(PublisherError):
        ensure_managed_english_filename("2026-09-01_AI_enhanced_Chinese.jsonl")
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

    # Malformed legacy JSONL aborts fail-closed
    data_dir = isolated_env["data_dir"]
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)
    (data_dir / "2026-09-05_AI_enhanced_English.jsonl").write_text("{not-json\n", encoding="utf-8")
    with pytest.raises(LegacyImportError):
        import_legacy_jsonl(data_dir=data_dir, db_path=db_path)

    # Same-version content_hash conflict in legacy import warns and preserves original
    (data_dir / "2026-09-05_AI_enhanced_English.jsonl").write_text(
        json.dumps(_make_legacy_row(77)) + "\n", encoding="utf-8"
    )
    (data_dir / "2026-09-06_AI_enhanced_English.jsonl").write_text(
        json.dumps({**_make_legacy_row(77), "title": "Mutated Title"}) + "\n", encoding="utf-8"
    )
    rep = import_legacy_jsonl(data_dir=data_dir, db_path=db_path)
    assert rep.hash_conflicts == 1
    c = conn(db_path=db_path)
    try:
        title = c.execute(
            "SELECT title FROM paper_versions WHERE arxiv_id='2609.00077' AND version=0"
        ).fetchone()["title"]
        assert title == "Paper Title 77"
    finally:
        c.close()
