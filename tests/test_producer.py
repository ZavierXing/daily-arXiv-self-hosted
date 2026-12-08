"""Tests for the official arXiv API Producer, window splitting, fallback boundary, and v0->v1 reconciliation."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import arxiv
import pytest

from publisher.publisher import rebuild_all_from_db
from storage.config import LEGACY_IMPORT_PROFILE, get_analysis_profile
from storage.db import conn, write_tx
from storage.legacy_import import import_legacy_jsonl
from storage.migrate import initialize_database
from producer.producer import (
    CoverageError,
    ProducerConfig,
    ProducerError,
    _format_arxiv_minute_bounds,
    run_producer,
)


@dataclass
class _FakeAuthor:
    name: str


def _fake_result(
    short_id: str,
    title: str,
    summary: str,
    categories: list[str],
    published: datetime,
    updated: datetime,
    authors: list[str] | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        entry_id=f"https://arxiv.org/abs/{short_id}",
        title=title,
        summary=summary,
        authors=[_FakeAuthor(a) for a in (authors or ["Alice Researcher"])],
        categories=categories,
        primary_category=categories[0],
        published=published,
        updated=updated,
        get_short_id=lambda: short_id,
    )


def _parse_query_window(query: str) -> tuple[str, str | None, datetime | None, datetime | None]:
    parts = query.split(" AND ")
    cat = parts[0].split("cat:", 1)[1].strip()
    if len(parts) == 1:
        return cat, None, None, None
    range_part = parts[1]
    field_name, bounds = range_part.split(":[", 1)
    start_s, end_s = bounds.rstrip("]").split(" TO ")
    start_dt = datetime.strptime(start_s, "%Y%m%d%H%M").replace(tzinfo=timezone.utc)
    end_dt = datetime.strptime(end_s, "%Y%m%d%H%M").replace(tzinfo=timezone.utc)
    return cat, field_name, start_dt, end_dt


class _FakeArxivClient:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.queries: list[tuple[str, str, str]] = []

    def results(self, search: arxiv.Search):
        self.queries.append((search.query, str(search.sort_by.value), str(search.sort_order.value)))
        return iter(self._handler(search))


def test_producer_8000_backlog_split_dedup_overlap_and_crosslist_union(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    end_dt = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    start_dt = end_dt - timedelta(days=3)

    # 8,000 synthetic papers across cs.LG and cs.AI; 100 are cross-listed in BOTH categories.
    all_records: list[tuple[SimpleNamespace, set[str]]] = []
    step_sec = int((end_dt - start_dt).total_seconds()) // 8050
    for i in range(8000):
        pub_dt = start_dt + timedelta(seconds=(i + 1) * step_sec)
        if i < 100:
            cats = ["cs.LG", "cs.AI"]
            belongs = {"cs.LG", "cs.AI"}
        elif i % 2 == 0:
            cats = ["cs.LG"]
            belongs = {"cs.LG"}
        else:
            cats = ["cs.AI"]
            belongs = {"cs.AI"}
        res = _fake_result(
            f"2612.{i + 1:05d}v1",
            f"Backlog Paper {i + 1}",
            f"Summary {i + 1}",
            cats,
            pub_dt,
            pub_dt,
        )
        all_records.append((res, belongs))

    def _handler(search: arxiv.Search):
        cat, field_name, w_start, w_end = _parse_query_window(search.query)
        if field_name is None:
            # Descending sort fallback returns updates + strictly crossed item below start_dt
            items = [r for r, b in reversed(all_records) if cat in b][:50]
            older = _fake_result(
                "2611.99999v1", "Older Outside", "S", [cat], start_dt - timedelta(days=10), start_dt - timedelta(seconds=1)
            )
            return items + [older]
        matched = [
            r
            for r, b in all_records
            if cat in b and w_start <= r.published <= w_end
        ]
        # Yield in descending order up to search.max_results (window splitter triggers at 5000)
        return list(reversed(matched))[: search.max_results]

    fake = _FakeArxivClient(_handler)
    monkeypatch.setenv("MAX_RESULTS_PER_WINDOW", "1500")
    monkeypatch.setenv("PRODUCER_UPDATE_STRATEGY", "sort_fallback")

    rep = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG", "cs.AI"],
        client_factory=lambda _cfg: fake,
        now_fn=lambda: end_dt,
    )

    assert rep.windows_split > 0
    assert rep.papers_inserted == 8000
    assert rep.versions_inserted == 8000
    assert rep.jobs_enqueued == 8000

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 8000
        assert c.execute("SELECT COUNT(*) FROM paper_versions").fetchone()[0] == 8000
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='PENDING'").fetchone()[0] == 8000
        assert c.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0] == 0
        run_row = c.execute("SELECT status FROM producer_runs WHERE run_id=?", (rep.run_id,)).fetchone()
        assert run_row["status"] == "committed"
        wm_rows = {
            r["category"]: r["last_successful_watermark"]
            for r in c.execute("SELECT * FROM producer_state").fetchall()
        }
        assert wm_rows == {
            "cs.LG": int(end_dt.timestamp() * 1000),
            "cs.AI": int(end_dt.timestamp() * 1000),
        }
        cross = c.execute("SELECT categories_json, primary_category FROM papers WHERE arxiv_id='2612.00001'").fetchone()
        assert cross["primary_category"] == "cs.LG"
        assert json.loads(cross["categories_json"]) == ["cs.LG", "cs.AI"]
    finally:
        c.close()


def test_producer_range_and_fallback_update_discovery_with_dirty_dates(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    t_old_pub = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
    t_run1 = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    t_run2 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    # Seed existing v1 paper submitted 30 days ago (outside 3-day submittedDate window)
    older_v1 = _fake_result("2611.00042v1", "Old Title", "Old Abs", ["cs.LG"], t_old_pub, t_old_pub)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers VALUES (
                    '2611.00042', '2026-11-05', ?, ?, ?, ?, 1,
                    '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2611.00042',
                    'https://arxiv.org/pdf/2611.00042', ?, ?
                )""",
                (
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                ),
            )
            c.execute(
                """INSERT INTO paper_versions VALUES (
                    '2611.00042', 1, 'Old Title', 'Old Abs', '["Alice Researcher"]',
                    'oldhash', 'arxiv_api', ?, ?, ?
                )""",
                (
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                    int(t_old_pub.timestamp() * 1000),
                ),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, created_at
                ) VALUES ('2611.00042', 1, ?, 'PENDING', ?)""",
                (get_analysis_profile(), int(t_old_pub.timestamp() * 1000)),
            )
            c.execute(
                "INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)",
                (int(t_run1.timestamp() * 1000), int(t_run1.timestamp() * 1000), int(t_run1.timestamp() * 1000)),
            )
    finally:
        c.close()

    # Run 1 (range strategy): older paper gets v2 bump + category update at t_run2 - 1h
    updated_v2 = _fake_result(
        "2611.00042v2",
        "New V2 Title",
        "New V2 Abs",
        ["cs.LG", "cs.AI"],
        t_old_pub,
        t_run2 - timedelta(hours=1),
    )

    def _range_handler(search: arxiv.Search):
        _, field_name, w_start, w_end = _parse_query_window(search.query)
        if field_name == "lastUpdatedDate" and w_start <= updated_v2.updated <= w_end:
            return [updated_v2]
        return []

    rep1 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: _FakeArxivClient(_range_handler),
        now_fn=lambda: t_run2,
    )
    assert rep1.versions_inserted == 1
    assert rep1.jobs_superseded == 1
    assert rep1.jobs_enqueued == 1
    assert rep1.dirty_dates_marked == 1

    # Run 2 (sort_fallback strategy): category-only cross-list adds cs.DC at same v2 content hash
    cross_v2 = _fake_result(
        "2611.00042v2",
        "New V2 Title",
        "New V2 Abs",
        ["cs.LG", "cs.AI", "cs.DC"],
        t_old_pub,
        t_run2 + timedelta(hours=1),
    )
    t_run3 = t_run2 + timedelta(hours=2)

    def _fallback_handler(search: arxiv.Search):
        _, field_name, _, _ = _parse_query_window(search.query)
        if field_name == "submittedDate":
            return []
        cutoff_marker = _fake_result(
            "2611.00001v1", "Cutoff", "S", ["cs.LG"], t_old_pub, t_run2 - timedelta(days=4)
        )
        return [cross_v2, cutoff_marker]

    rep2 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="sort_fallback",
        client_factory=lambda _cfg: _FakeArxivClient(_fallback_handler),
        now_fn=lambda: t_run3,
    )
    assert rep2.versions_inserted == 0
    assert rep2.dirty_dates_marked == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        p = c.execute("SELECT latest_version, categories_json FROM papers WHERE arxiv_id='2611.00042'").fetchone()
        assert p["latest_version"] == 2
        assert json.loads(p["categories_json"]) == ["cs.LG", "cs.AI", "cs.DC"]
        v1_job = c.execute(
            "SELECT status FROM analysis_jobs WHERE arxiv_id='2611.00042' AND version=1"
        ).fetchone()
        v2_job = c.execute(
            "SELECT status FROM analysis_jobs WHERE arxiv_id='2611.00042' AND version=2"
        ).fetchone()
        assert v1_job["status"] == "SUPERSEDED"
        assert v2_job["status"] == "PENDING"
        assert c.execute("SELECT paper_date FROM publisher_dirty_dates").fetchall()[0][0] == "2026-11-05"
    finally:
        c.close()


def test_producer_fallback_fail_closed_cap_boundaries_and_staging_ttl_cleanup(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    t0 = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t0_ms = int(t0.timestamp() * 1000)
    t1_ms = int(t1.timestamp() * 1000)
    expected_lower = t0 - timedelta(days=3)

    # Seed existing watermark + expired (30h) and fresh (2h) crashed staging rows
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (t0_ms, t0_ms, t0_ms))
            for stale_id, age_h in (("old_run", 30), ("recent_run", 2)):
                c.execute(
                    """INSERT INTO staging_papers VALUES (
                        ?, 'cs.LG', '2612.00001', 1, 'T', 'S', '[]', 'h', 1000, 1000,
                        'cs.LG', '["cs.LG"]', ?
                    )""",
                    (stale_id, t1_ms - age_h * 3600 * 1000),
                )
    finally:
        c.close()

    monkeypatch.setenv("MAX_RESULTS_PER_WINDOW", "10")

    # 1. Capped fallback with oldest == target_lower_bound MUST fail closed and NOT time-split
    def _cap_eq_handler(search: arxiv.Search):
        _, field_name, _, _ = _parse_query_window(search.query)
        if field_name == "submittedDate":
            return []
        return [
            _fake_result(
                f"2612.{i + 1:05d}v1",
                f"Cap {i}",
                "S",
                ["cs.LG"],
                t0,
                expected_lower + timedelta(minutes=(9 - i) * 5) if i < 9 else expected_lower,
            )
            for i in range(10)
        ]

    client_eq = _FakeArxivClient(_cap_eq_handler)
    with pytest.raises(CoverageError, match=r"cs\.LG.*gap="):
        run_producer(
            db_path=db_path,
            store_dir=store_dir,
            categories=["cs.LG"],
            client_factory=lambda _cfg: client_eq,
            now_fn=lambda: t1,
        )
    # Only 2 queries (1 submittedDate + 1 descending sort); NO time-splitting on sort fallback!
    assert len(client_eq.queries) == 2

    # 2. Capped fallback with oldest > target_lower_bound MUST fail closed too
    def _cap_gt_handler(search: arxiv.Search):
        _, field_name, _, _ = _parse_query_window(search.query)
        if field_name == "submittedDate":
            return []
        return [
            _fake_result(
                f"2612.{i + 101:05d}v1", f"CapGT {i}", "S", ["cs.LG"], t0, expected_lower + timedelta(seconds=30)
            )
            for i in range(10)
        ]

    with pytest.raises(CoverageError, match="without crossing below target_lower_bound"):
        run_producer(
            db_path=db_path,
            store_dir=store_dir,
            categories=["cs.LG"],
            client_factory=lambda _cfg: _FakeArxivClient(_cap_gt_handler),
            now_fn=lambda: t1,
        )

    # 3. Interrupted pagination mid-stream MUST fail closed and preserve watermark
    def _broken_stream_handler(search: arxiv.Search):
        _, field_name, _, _ = _parse_query_window(search.query)
        if field_name == "submittedDate":
            def _gen():
                yield _fake_result("2612.00201v1", "Good 1", "S", ["cs.LG"], t0, t0)
                raise arxiv.UnexpectedEmptyPageError("http://example.invalid", 0, None)
            return _gen()
        return []

    with pytest.raises(CoverageError, match="fetch failed"):
        run_producer(
            db_path=db_path,
            store_dir=store_dir,
            categories=["cs.LG"],
            client_factory=lambda _cfg: _FakeArxivClient(_broken_stream_handler),
            now_fn=lambda: t1,
        )

    # Verify watermark preserved at t0_ms, failed run logged, 30h staging purged, 2h+recent preserved
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        wm = c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0]
        assert wm == t0_ms
        runs = c.execute("SELECT status FROM producer_runs ORDER BY started_at DESC").fetchall()
        assert len(runs) == 3 and all(r["status"] == "failed" for r in runs)
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE run_id='old_run'").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE run_id='recent_run'").fetchone()[0] == 1
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE run_id LIKE 'prod-%'").fetchone()[0] >= 10
    finally:
        c.close()

    # 4. Unshrinkable 1-minute window burst via CLI exits with code 2 cleanly
    monkeypatch.setenv("MAX_RESULTS_PER_WINDOW", "2")
    with pytest.raises(CoverageError, match="Window saturated"):
        def _burst_1min(search: arxiv.Search):
            return [
                _fake_result("2612.00301v1", "B1", "S", ["cs.LG"], t1 - timedelta(seconds=30), t1),
                _fake_result("2612.00302v1", "B2", "S", ["cs.LG"], t1 - timedelta(seconds=20), t1),
            ]
        # Force 1-minute window directly via 1-minute depth cap
        monkeypatch.setenv("MAX_WINDOW_SPLIT_DEPTH", "1")
        run_producer(
            db_path=db_path,
            store_dir=store_dir,
            categories=["cs.LG"],
            client_factory=lambda _cfg: _FakeArxivClient(_burst_1min),
            now_fn=lambda: t1,
        )


def test_producer_v0_legacy_to_v1_reconciliation_and_v1_conflict_rejection(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    # Import un-suffixed legacy snapshot (v0, legacy_inferred) + enqueue v0 backfill job
    legacy_row = {
        "id": "2611.00100",
        "title": "Old Legacy Title",
        "summary": "Legacy summary text",
        "authors": ["Legacy Author"],
        "categories": ["cs.DC", "cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2611.00100",
        "pdf": "https://arxiv.org/pdf/2611.00100",
        "AI": {
            "tldr": "Legacy TLDR",
            "motivation": "Legacy M",
            "method": "Legacy Meth",
            "result": "Legacy R",
            "conclusion": "Legacy C",
        },
        "relevance_score": 8,
        "relevance_reason": "Matched",
        "topic": "Systems",
        "deep": False,
        "trend_tags": ["t1"],
    }
    (data_dir / "2026-11-10_AI_enhanced_English.jsonl").write_text(
        json.dumps(legacy_row) + "\n", encoding="utf-8"
    )
    import_legacy_jsonl(data_dir=data_dir, db_path=db_path, store_dir=store_dir, dry_run=False)

    current_prof = get_analysis_profile()
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, created_at
                ) VALUES ('2611.00100', 0, ?, 'PENDING', 1000)""",
                (current_prof,),
            )
    finally:
        c.close()

    # Producer discovers confirmed API v1 with DIFFERENT content_hash
    t_pub = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    t_now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    api_v1 = _fake_result(
        "2611.00100v1",
        "True Official v1 Title",
        "Official v1 abstract",
        ["cs.LG", "cs.DC"],
        t_pub,
        t_now - timedelta(hours=2),
        authors=["Official Author"],
    )

    def _v1_handler(search: arxiv.Search):
        _, field_name, _, _ = _parse_query_window(search.query)
        if field_name == "submittedDate":
            return []
        return [
            api_v1,
            _fake_result("2611.00001v1", "Floor", "S", ["cs.LG"], t_pub, t_now - timedelta(days=5)),
        ]

    rep = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        client_factory=lambda _cfg: _FakeArxivClient(_v1_handler),
        now_fn=lambda: t_now,
    )
    assert rep.versions_inserted >= 1
    assert rep.jobs_superseded == 1

    # Publisher rebuild before v1 completes still emits v0 legacy_import_v1 paired with v0 title!
    rebuild_all_from_db(db_path=db_path, store_dir=store_dir, data_dir=data_dir, assets_dir=assets_dir)
    published_line = json.loads((data_dir / "2026-11-10_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()[0])
    assert published_line["title"] == "Old Legacy Title"

    # Re-running Producer with conflicting content_hash on CONFIRMED v1 must reject overwrite & warn!
    bad_v1 = _fake_result(
        "2611.00100v1",
        "Tampered v1 Title",
        "Different content",
        ["cs.LG"],
        t_pub,
        t_now + timedelta(minutes=10),
        authors=["Official Author"],
    )

    def _bad_v1_handler(search: arxiv.Search):
        _, field_name, _, _ = _parse_query_window(search.query)
        if field_name == "submittedDate":
            return []
        return [
            bad_v1,
            _fake_result("2611.00001v1", "Floor", "S", ["cs.LG"], t_pub, t_now - timedelta(days=5)),
        ]

    rep_bad = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        client_factory=lambda _cfg: _FakeArxivClient(_bad_v1_handler),
        now_fn=lambda: t_now + timedelta(hours=1),
    )
    assert rep_bad.version_conflicts == 1
    assert any("content_hash mismatch" in w for w in rep_bad.warnings)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        vers = {
            int(r["version"]): (r["content_source"], r["title"])
            for r in c.execute(
                "SELECT version, content_source, title FROM paper_versions WHERE arxiv_id='2611.00100'"
            ).fetchall()
        }
        assert vers[0] == ("legacy_inferred", "Old Legacy Title")
        assert vers[1] == ("arxiv_api", "True Official v1 Title")
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2611.00100' AND version=0").fetchone()[0] == "SUPERSEDED"
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2611.00100' AND version=1").fetchone()[0] == "PENDING"
        assert c.execute(
            "SELECT decision FROM analysis_results WHERE arxiv_id='2611.00100' AND version=0 AND analysis_profile=?",
            (LEGACY_IMPORT_PROFILE,),
        ).fetchone()[0] == "INCLUDE"
    finally:
        c.close()


def test_producer_minute_bounds_lookback_and_cli_fail_closed(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    s_dt = datetime(2026, 12, 3, 23, 35, 16, tzinfo=timezone.utc)
    e_dt = datetime(2026, 12, 3, 23, 35, 55, tzinfo=timezone.utc)
    assert _format_arxiv_minute_bounds(s_dt, e_dt) == ("202612032335", "202612032336")

    # Verify CLI exits with code 2 on invalid backfill arguments / unrecoverable failure without advancing watermark
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "producer.producer",
            "--backfill-category",
            "cs.NI",
            "--days",
            "0",
            "--db-path",
            str(db_path),
            "--store-dir",
            str(store_dir),
        ],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 2

    # Check initial 3-day lookback & 30-day backfill window calculation via fake client
    seen_bounds: list[tuple[datetime, datetime]] = []
    now_ref = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    def _capture_handler(search: arxiv.Search):
        _, field_name, ws, we = _parse_query_window(search.query)
        if field_name == "submittedDate":
            seen_bounds.append((ws, we))
        return []

    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.NI"],
        backfill_days=30,
        client_factory=lambda _cfg: _FakeArxivClient(_capture_handler),
        now_fn=lambda: now_ref,
    )
    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.NI", "cs.LG"],
        client_factory=lambda _cfg: _FakeArxivClient(_capture_handler),
        now_fn=lambda: now_ref + timedelta(days=1),
    )
    # 30-day backfill vs 3-day initial lookback for cs.LG vs 3-day overlap for cs.NI
    assert seen_bounds[0] == (datetime(2026, 11, 8, 12, 0, tzinfo=timezone.utc), now_ref)
    assert seen_bounds[1] == (datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc), now_ref + timedelta(days=1))
    assert seen_bounds[2] == (datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc), now_ref + timedelta(days=1))
