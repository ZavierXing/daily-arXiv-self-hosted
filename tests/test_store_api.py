"""Tests for deploy/api/store.py fixes, base-ID normalization, and mark/review persistence."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from deploy.api import store


def test_store_vn_normalization_and_orphan_mark_deletion(
    isolated_env: dict[str, Path],
) -> None:
    store.initialize_database()

    t1 = store.mark_put(
        "alice",
        "2401.00001v2",
        {
            "title": "Paper One",
            "url": "https://arxiv.org/abs/2401.00001",
            "date": "2026-09-01",
            "categories": ["cs.LG", "cs.AI"],
            "relevance_score": 8,
            "topic": "ML Systems",
        },
    )
    # Updating via v3 preserves earliest marked_at and stays on base ID
    t2 = store.mark_put(
        "alice",
        "2401.00001v3",
        {"title": "Paper One v3", "categories": ["cs.LG"], "relevance_score": 9, "topic": "ML"},
    )
    assert t2 == t1
    assert store.mark_count("alice") == 1

    store.review_put(
        "alice",
        "2401.00001v2",
        "deep",
        "en",
        {
            "venue": "NeurIPS",
            "model": "gpt-6-luna",
            "title": "Paper One",
            "elapsed": 45.2,
            "sections": {
                "summary": "Solid",
                "rating": 8,
                "recommend": "接收",
                "confidence": 4,
            },
        },
    )

    got = store.review_get("alice", "2401.00001v9", "deep", "en")
    assert got is not None
    assert got["id"] == "2401.00001"
    assert got["sections"]["recommend"] == "accept"

    all_rev = store.review_all("alice", "2401.00001v1", lang="en")
    assert list(all_rev.keys()) == ["deep"]

    marks = store.mark_list("alice")
    assert len(marks) == 1
    assert marks[0]["id"] == "2401.00001"
    assert marks[0]["review"]["recommend"] == "accept"

    # Orphan mark (no papers row) deletion succeeds cleanly
    assert store.mark_delete("alice", "2401.00001v5") is True
    assert store.mark_count("alice") == 0
    assert store.mark_delete("alice", "2401.00001") is False


def test_import_reviews_json_explicit_and_default_lang(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    store.initialize_database()

    rev_file = tmp_path / "reviews.json"
    rev_file.write_text(
        json.dumps(
            {
                "2401.00010v1|quick": {
                    "venue": "ICLR",
                    "model": "sonnet",
                    "title": "T10",
                    "elapsed": 5.0,
                    "sections": {"summary": "Good", "rating": 7, "recommend": "小修", "confidence": 3},
                },
                "2401.00011v2|deep": {
                    "lang": "en",
                    "venue": "OSDI",
                    "model": "opus",
                    "title": "T11",
                    "elapsed": 15.0,
                    "sections": {"summary": "Great", "rating": 9, "recommend": "accept", "confidence": 5},
                },
            }
        ),
        encoding="utf-8",
    )

    imported = store.import_reviews_json(str(rev_file), "bob", lang="zh-CN")
    assert imported == 2

    r10 = store.review_get("bob", "2401.00010", "quick", "zh-CN")
    assert r10 is not None
    assert r10["sections"]["recommend"] == "minor"

    r11 = store.review_get("bob", "2401.00011", "deep", "en")
    assert r11 is not None
    assert r11["id"] == "2401.00011"


def test_marks_no_foreign_keys_survives_paper_delete(isolated_env: dict[str, Path]) -> None:
    store.initialize_database()
    c = store.conn()
    try:
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            """INSERT INTO papers (
                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                first_seen_at, latest_version_first_seen_at, latest_version,
                categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
            ) VALUES ('2401.00020', '2026-09-01', 1000, 1000, 1000, 1000, 1,
                      '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2401.00020',
                      'https://arxiv.org/pdf/2401.00020', 1000, 1000)"""
        )
        c.execute("COMMIT")
    finally:
        c.close()

    store.mark_put("alice", "2401.00020", {"title": "Keep Me"})

    c = store.conn()
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute("DELETE FROM papers WHERE arxiv_id='2401.00020'")
        c.execute("COMMIT")
    finally:
        c.close()

    assert store.mark_count("alice") == 1
    assert store.mark_delete("alice", "2401.00020") is True
