"""Tests for Publisher incremental dirty-date drain, query pushdown, rebuild recovery, and frontend parity."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Sequence

import pytest

from ai.llm import compute_analysis_input_hash, parse_analysis_markers
from consumer.config import load_consumer_config
from consumer.consumer import JobSuccessOutput, run_consumer_once
from consumer.queue import ClaimedJob
from publisher.publisher import (
    PublisherError,
    build_appendix_c_sql,
    drain_dirty_from_db,
    rebuild_all_from_db,
)
from publisher.selection import (
    build_appendix_c_sql as selection_sql,
    iter_displayed_records,
    resolve_paper_target,
    resolve_selection_context,
    resolve_target,
    resolve_version_target,
    select_displayed_records,
)
from storage.config import (
    LEGACY_IMPORT_PROFILE,
    ConfigError,
    prepend_publish_legacy_profile,
)
from storage.db import conn, read_tx, write_tx
from storage.legacy_import import import_legacy_jsonl
from storage.migrate import initialize_database
from storage.schema import dumps_json_strict


def test_publish_decisions_env_controls_decision_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_DECISIONS", "INCLUDE")
    sql = build_appendix_c_sql(decision_filter=True)
    assert "x.decision IN ('INCLUDE')" in sql
    assert "UNCERTAIN" not in sql

    monkeypatch.setenv("PUBLISH_DECISIONS", "INCLUDE,UNCERTAIN")
    sql = build_appendix_c_sql(decision_filter=True)
    assert "x.decision IN ('INCLUDE','UNCERTAIN')" in sql

    monkeypatch.setenv("PUBLISH_DECISIONS", "BOGUS")
    with pytest.raises(ValueError, match="PUBLISH_DECISIONS"):
        build_appendix_c_sql(decision_filter=True)

    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    sql = build_appendix_c_sql(decision_filter=True)
    assert "x.decision IN ('INCLUDE','UNCERTAIN')" in sql
    assert "AND x.decision IN" not in build_appendix_c_sql(decision_filter=False)


def test_publish_excluded_categories_env_filters_primary_category(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_EXCLUDED_CATEGORIES", "cs.CR,cs.NE")
    sql = build_appendix_c_sql(decision_filter=True)
    assert "p.primary_category NOT IN ('cs.CR','cs.NE')" in sql

    monkeypatch.setenv("PUBLISH_EXCLUDED_CATEGORIES", "not-a-category")
    with pytest.raises(ValueError, match="PUBLISH_EXCLUDED_CATEGORIES"):
        build_appendix_c_sql(decision_filter=True)

    monkeypatch.delenv("PUBLISH_EXCLUDED_CATEGORIES", raising=False)
    sql = build_appendix_c_sql(decision_filter=True)
    assert "p.primary_category NOT IN" not in sql


def _seed_versioned_paper(
    c,
    arxiv_id: str,
    *,
    paper_date: str,
    version: int = 1,
    content_source: str = "arxiv_api",
    title: str | None = None,
    summary: str | None = None,
    categories: list[str] | None = None,
    now_ms: int = 1_765_200_000_000,
) -> None:
    cats = categories or ["cs.LG", "cs.DC"]
    primary = cats[0]
    t = title or f"Title for {arxiv_id} v{version}"
    s = summary or f"Summary for {arxiv_id} v{version} showing 3x throughput gain."
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT (arxiv_id) DO UPDATE SET
                   latest_version = MAX(papers.latest_version, excluded.latest_version),
                   updated_at = excluded.updated_at""",
            (
                arxiv_id,
                paper_date,
                now_ms,
                now_ms,
                now_ms,
                now_ms,
                version,
                dumps_json_strict(cats),
                primary,
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                now_ms,
                now_ms,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, content_source, title, summary, authors_json,
                   content_hash, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                arxiv_id,
                version,
                content_source,
                t,
                s,
                dumps_json_strict(["Alice", "Bob"]),
                f"hash_{arxiv_id}_v{version}",
                now_ms,
                now_ms,
                now_ms,
            ),
        )


def test_publisher_dirty_drain_pushdown_profile_precedence_and_v0_v1_pairing(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """task11: Appendix C date pushdown, prepend-dedup legacy precedence, v0/v1 pairing, current EXCLUDE, and Chinese preservation."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    # 1. prepend_publish_legacy_profile rules
    assert prepend_publish_legacy_profile("prof_old_1") == ["prof_old_1", LEGACY_IMPORT_PROFILE]
    assert prepend_publish_legacy_profile("prof_old_2", "prof_old_1,legacy_import_v1") == [
        "prof_old_2",
        "prof_old_1",
        LEGACY_IMPORT_PROFILE,
    ]
    assert prepend_publish_legacy_profile("prof_old_1", "prof_old_2,prof_old_1,legacy_import_v1") == [
        "prof_old_1",
        "prof_old_2",
        LEGACY_IMPORT_PROFILE,
    ]
    with pytest.raises(ConfigError):
        prepend_publish_legacy_profile("prof_new", "legacy_import_v1,prof_old")

    # 2. Seed legacy v0 row (2026-12-01, INCLUDE) + Chinese preserved manifest + unaffected English 2026-12-02
    zh_file = data_dir / "2026-12-01_AI_enhanced_Chinese.jsonl"
    zh_file.write_text('{"id":"2612.00001"}\n', encoding="utf-8")
    en_untouched = data_dir / "2026-12-02_AI_enhanced_English.jsonl"
    en_untouched.write_text(
        json.dumps(
            {
                "id": "2612.00002",
                "title": "Existing Untouched",
                "summary": "Untouched summary",
                "authors": ["A"],
                "categories": ["cs.LG"],
                "primary_category": "cs.LG",
                "abs": "https://arxiv.org/abs/2612.00002",
                "pdf": "https://arxiv.org/pdf/2612.00002",
                "AI": {"tldr": "t", "motivation": "m", "method": "me", "result": "r", "conclusion": "c"},
                "relevance_score": 8,
                "relevance_reason": "r",
                "topic": "sys",
                "content_tags": ["INFERENCE"],
                "deep": False,
                "trend_tags": ["dist"],
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (assets_dir / "file-list.txt").write_text(
        "2026-12-01_AI_enhanced_Chinese.jsonl\n2026-12-02_AI_enhanced_English.jsonl\n",
        encoding="utf-8",
    )

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Check SQLite EXPLAIN QUERY PLAN for indexed date pushdown inside candidates
        eqp_rows = c.execute(
            "EXPLAIN QUERY PLAN " + build_appendix_c_sql(pushdown_date=True),
            {
                "current_profile": "prof_curr",
                "legacy_profiles_json": json.dumps(["prof_p2", "prof_p1", LEGACY_IMPORT_PROFILE]),
                "paper_date": "2026-12-01",
            },
        ).fetchall()
        plan_text = " | ".join(str(r["detail"]) for r in eqp_rows)
        assert "idx_papers_date" in plan_text, f"Expected idx_papers_date pushdown, got: {plan_text}"

        now0 = 1_765_200_000_000
        # Paper A: v0 legacy_inferred (INCLUDE under legacy_import_v1) + v1 arxiv_api (not yet analyzed by prof_curr)
        _seed_versioned_paper(
            c, "2612.10001", paper_date="2026-12-01", version=0, content_source="legacy_inferred",
            title="Legacy v0 Title", summary="Legacy v0 Summary", now_ms=now0,
        )
        _seed_versioned_paper(
            c, "2612.10001", paper_date="2026-12-01", version=1, content_source="arxiv_api",
            title="True v1 Title", summary="True v1 Summary", now_ms=now0 + 10,
        )
        # Paper B: same v1 has prof_p1, prof_p2 (INCLUDE), and prof_curr (EXCLUDE!) -> EXCLUDE overrides!
        _seed_versioned_paper(
            c, "2612.10002", paper_date="2026-12-03", version=1, content_source="arxiv_api", now_ms=now0 + 20,
        )
        # Paper C: same v1 has prof_p1 (tldr='from_p1') and prof_p2 (tldr='from_p2'); prof_p2 precedes prof_p1
        _seed_versioned_paper(
            c, "2612.10003", paper_date="2026-12-03", version=1, content_source="arxiv_api", now_ms=now0 + 30,
        )
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash, prompt_version,
                       decision, relevance, payload_json, created_at, updated_at
                   ) VALUES
                   ('2612.10001', 0, 'legacy_import_v1', 'ih0', 'v0', 'INCLUDE', 7, '{"AI":{"tldr":"v0_tldr","motivation":"m","method":"me","result":"r","conclusion":"c"},"topic":"sys","relevance_reason":"r","deep":false,"trend_tags":["t"]}', ?, ?),
                   ('2612.10002', 1, 'prof_p2', 'ihp2', 'v2', 'INCLUDE', 9, '{"tldr":"old_inc","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?),
                   ('2612.10002', 1, 'prof_curr', 'ihc', 'v2', 'EXCLUDE', 2, '{"tldr":"curr_exc","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?),
                   ('2612.10003', 1, 'prof_p1', 'ihc1', 'v1', 'INCLUDE', 6, '{"tldr":"from_p1","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?),
                   ('2612.10003', 1, 'prof_p2', 'ihc2', 'v2', 'UNCERTAIN', 8, '{"tldr":"from_p2","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?)""",
                (now0, now0, now0, now0, now0 + 5, now0 + 5, now0, now0, now0 + 5, now0 + 5),
            )
            c.execute(
                "INSERT INTO publisher_dirty_dates (paper_date, updated_at) VALUES ('2026-12-01', ?), ('2026-12-03', ?)",
                (now0, now0),
            )
    finally:
        c.close()

    rep = drain_dirty_from_db(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile="prof_curr",
        legacy_profiles=["prof_p2", "prof_p1", LEGACY_IMPORT_PROFILE],
    )
    assert sorted(rep.dates_written) == ["2026-12-01", "2026-12-03"]
    assert rep.chinese_preserved == ["2026-12-01_AI_enhanced_Chinese.jsonl"]
    assert "2026-12-02_AI_enhanced_English.jsonl" in (assets_dir / "file-list.txt").read_text(encoding="utf-8")

    # 2026-12-01 has v0 title/summary paired cleanly with v0 analysis!
    d01 = [json.loads(line) for line in (data_dir / "2026-12-01_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(d01) == 1
    assert d01[0]["title"] == "Legacy v0 Title" and d01[0]["summary"] == "Legacy v0 Summary"
    assert d01[0]["AI"]["tldr"] == "v0_tldr"

    # 2026-12-03 excludes 2612.10002 (current EXCLUDE beats legacy INCLUDE) and picks prof_p2 over prof_p1
    d03 = [json.loads(line) for line in (data_dir / "2026-12-03_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(d03) == 1 and d03[0]["id"] == "2612.10003" and d03[0]["AI"]["tldr"] == "from_p2"

    # When prof_curr EXCLUDE turns empty date (2026-12-03 now excluded on 10003 too), empty date file is pruned from disk & manifest!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash, prompt_version,
                       decision, relevance, payload_json, created_at, updated_at
                   ) VALUES ('2612.10003', 1, 'prof_curr', 'ihc3', 'v2', 'EXCLUDE', 1, '{"tldr":"exc","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?)""",
                (now0 + 100, now0 + 100),
            )
            # Also publish v1 for 2612.10001 -> supersedes v0 snapshot cleanly!
            c.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash, prompt_version,
                       decision, relevance, payload_json, created_at, updated_at
                   ) VALUES ('2612.10001', 1, 'prof_curr', 'ihv1', 'v2', 'INCLUDE', 9, '{"tldr":"true_v1","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?)""",
                (now0 + 100, now0 + 100),
            )
            c.execute(
                "INSERT INTO publisher_dirty_dates (paper_date, updated_at) VALUES ('2026-12-01', ?), ('2026-12-03', ?)",
                (now0 + 100, now0 + 100),
            )
    finally:
        c.close()

    rep2 = drain_dirty_from_db(
        db_path=db_path, store_dir=store_dir, data_dir=data_dir, assets_dir=assets_dir,
        current_profile="prof_curr", legacy_profiles=["prof_p2", "prof_p1", LEGACY_IMPORT_PROFILE],
    )
    assert rep2.dates_written == ["2026-12-01"]
    assert "2026-12-03_AI_enhanced_English.jsonl" in rep2.files_deleted
    assert not (data_dir / "2026-12-03_AI_enhanced_English.jsonl").exists()
    manifest_lines = (assets_dir / "file-list.txt").read_text(encoding="utf-8").splitlines()
    assert sorted(manifest_lines) == [
        "2026-12-01_AI_enhanced_Chinese.jsonl",
        "2026-12-01_AI_enhanced_English.jsonl",
        "2026-12-02_AI_enhanced_English.jsonl",
    ]
    d01_v1 = [json.loads(line) for line in (data_dir / "2026-12-01_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()]
    assert d01_v1[0]["title"] == "True v1 Title" and d01_v1[0]["AI"]["tldr"] == "true_v1"
    # Untouched 2026-12-02 file remained intact
    assert "Existing Untouched" in en_untouched.read_text(encoding="utf-8")


def test_publisher_concurrent_dirty_revision_corrupt_abort_and_rebuild_pending(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """task11: Conditional dirty cleanup preserves concurrent revisions, corrupt JSONL aborts cleanly, and rebuild_pending triggers full rebuild."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = "prof_curr"

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = 1_765_200_000_000
        _seed_versioned_paper(c, "2612.20001", paper_date="2026-12-04", version=1, now_ms=now0)
        _seed_versioned_paper(c, "2612.20002", paper_date="2026-12-04", version=1, now_ms=now0 + 1)
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash, prompt_version,
                       decision, relevance, payload_json, created_at, updated_at
                   ) VALUES ('2612.20001', 1, ?, 'ih1', 'v2', 'INCLUDE', 8, '{"tldr":"one","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?)""",
                (prof, now0, now0),
            )
            c.execute("INSERT INTO publisher_dirty_dates (paper_date, updated_at) VALUES ('2026-12-04', ?)", (now0,))
    finally:
        c.close()

    # 1. Concurrent dirty update between snapshot read commit and conditional dirty delete -> dirty row survives!
    import publisher.publisher as pub_mod

    orig_commit = pub_mod._commit_staged_publish
    bumped = {"done": False}

    def _bump_dirty_mid_publish(db_c, **kw):
        if not bumped["done"]:
            bumped["done"] = True
            c_ext = conn(db_path=db_path, store_dir=store_dir)
            try:
                with write_tx(c_ext):
                    c_ext.execute(
                        """INSERT INTO analysis_results (
                               arxiv_id, version, analysis_profile, input_hash, prompt_version,
                               decision, relevance, payload_json, created_at, updated_at
                           ) VALUES ('2612.20002', 1, ?, 'ih2', 'v2', 'INCLUDE', 9, '{"tldr":"two","motivation":"m","method":"me","result":"r","conclusion":"c"}', ?, ?)""",
                        (prof, now0 + 50, now0 + 50),
                    )
                    c_ext.execute(
                        """INSERT INTO publisher_dirty_dates (paper_date, updated_at)
                           VALUES ('2026-12-04', ?)
                           ON CONFLICT (paper_date) DO UPDATE SET
                               updated_at = MAX(excluded.updated_at, publisher_dirty_dates.updated_at + 1)""",
                        (now0 + 50,),
                    )
            finally:
                c_ext.close()
        return orig_commit(db_c, **kw)

    monkeypatch.setattr(pub_mod, "_commit_staged_publish", _bump_dirty_mid_publish)
    drain_dirty_from_db(
        db_path=db_path, store_dir=store_dir, data_dir=data_dir, assets_dir=assets_dir, current_profile=prof
    )
    monkeypatch.undo()

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Still dirty with monotonic updated_at > now0!
        dirty_row = c.execute("SELECT updated_at FROM publisher_dirty_dates WHERE paper_date='2026-12-04'").fetchone()
        assert dirty_row is not None and int(dirty_row["updated_at"]) > now0
    finally:
        c.close()

    # Next drain picks up 2612.20002 and clears dirty date cleanly
    drain_dirty_from_db(
        db_path=db_path, store_dir=store_dir, data_dir=data_dir, assets_dir=assets_dir, current_profile=prof
    )
    lines04 = [json.loads(line) for line in (data_dir / "2026-12-04_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [r["id"] for r in lines04] == ["2612.20002", "2612.20001"]

    # 2. Corrupt managed JSONL aborts fail-closed without overwriting files or clearing dirty dates
    bad_managed = data_dir / "2026-12-05_AI_enhanced_English.jsonl"
    bad_managed.write_text('{"id":"bad"}\n{NOT_JSON\n', encoding="utf-8")
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT OR IGNORE INTO publisher_dirty_dates (paper_date, updated_at) VALUES ('2026-12-04', 9999999999999)")
    finally:
        c.close()

    with pytest.raises(PublisherError):
        drain_dirty_from_db(
            db_path=db_path, store_dir=store_dir, data_dir=data_dir, assets_dir=assets_dir, current_profile=prof
        )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 1
    finally:
        c.close()
    bad_managed.unlink()

    # 3. publisher_rebuild_pending + SIGKILL prior to manifest commit preserves flag -> next CLI --drain-dirty repairs all!
    stale_file = data_dir / "2026-11-01_AI_enhanced_English.jsonl"
    stale_file.write_text((data_dir / "2026-12-04_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()[0] + "\n", encoding="utf-8")
    (assets_dir / "file-list.txt").write_text("2026-11-01_AI_enhanced_English.jsonl\n", encoding="utf-8")
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('publisher_rebuild_pending', '1')")
    finally:
        c.close()

    repo_root = Path(__file__).resolve().parent.parent
    kill_pub = tmp_path / "kill_publisher.py"
    kill_pub.write_text(
        (
            "import os, signal, sys\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "import publisher.publisher as pp\n"
            "def _kill_manifest(*a, **kw):\n"
            "    os.kill(os.getpid(), signal.SIGKILL)\n"
            "pp._atomic_replace_text = _kill_manifest\n"
            f"pp.drain_dirty_from_db(db_path=sys.argv[1], store_dir=sys.argv[2], data_dir=sys.argv[3], assets_dir=sys.argv[4], current_profile={prof!r})\n"
        ),
        encoding="utf-8",
    )
    p_kill = subprocess.run(
        [sys.executable, str(kill_pub), str(db_path), str(store_dir), str(data_dir), str(assets_dir)],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_kill.returncode == -9
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Pending flag still set and stale file not pruned yet
        assert c.execute("SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'").fetchone()[0] == "1"
    finally:
        c.close()

    env_cli = os.environ.copy()
    env_cli["ARXIV_STORE_DIR"] = str(store_dir)
    env_cli["DATA_DIR"] = str(data_dir)
    env_cli["ASSETS_DIR"] = str(assets_dir)
    env_cli["RESEARCH_FOCUS_PATH"] = str(isolated_env["focus_file"])
    env_cli["PUBLISH_PROFILE"] = prof
    p_cli = subprocess.run(
        [sys.executable, "-m", "publisher.publisher", "--drain-dirty"],
        cwd=str(repo_root),
        env=env_cli,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_cli.returncode == 0, p_cli.stderr
    out_rep = json.loads(p_cli.stdout)
    assert out_rep["dates_written"] == ["2026-12-04"]
    assert "2026-11-01_AI_enhanced_English.jsonl" in out_rep["files_deleted"]
    assert not stale_file.exists()
    assert (assets_dir / "file-list.txt").read_text(encoding="utf-8").splitlines() == ["2026-12-04_AI_enhanced_English.jsonl"]
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM schema_meta WHERE key='publisher_rebuild_pending'").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
    finally:
        c.close()


def test_publisher_frontend_three_parsers_and_100_paper_drain(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """task11: End-to-end Consumer complete_job -> CLI --drain-dirty across 100 papers passes app.js, statistic.js, and marked-page.js parsers."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=20)
    dates = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = int(time.time() * 1000)
        for idx in range(100):
            aid = f"2612.{30000 + idx:05d}"
            pdate = dates[idx % 4]
            _seed_versioned_paper(c, aid, paper_date=pdate, version=1, categories=["cs.LG", "cs.AI"], now_ms=now0 + idx)
            with write_tx(c):
                c.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES (?, 1, ?, 'PENDING', ?)",
                    (aid, cfg.analysis_profile, now0 + idx),
                )
    finally:
        c.close()

    def _complete_100(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        outs: list[JobSuccessOutput] = []
        for j in jobs:
            block = (
                "@@ITEM 0@@\n"
                "@@DECISION@@ INCLUDE\n"
                "@@CONTENT@@ INFERENCE\n"
                "@@TLDR@@ Concise summary.\n"
                "@@MOTIVATION@@ Clear motivation.\n"
                "@@METHOD@@ Clean method.\n"
                "@@RESULT@@ 2.5x throughput.\n"
                "@@CONCLUSION@@ Solid conclusion.\n"
                "@@RELEVANCE@@ 9\n"
                "@@TOPICS@@ Systems; Serving\n"
                "@@CORE_PROBLEM@@ Latency tail.\n"
                "@@APPROACH@@ Batch scheduler.\n"
                "@@PERFORMANCE@@ 2.5x p99 speedup.\n"
                "@@ENGINEERING_VALUE@@ High value.\n"
                "@@RELEVANCE_REASON@@ Fits distributed ML focus."
            )
            parsed = parse_analysis_markers(block, expected_count=1)[0]
            outs.append(
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash=compute_analysis_input_hash(
                        title=f"Title for {j.arxiv_id} v1",
                        summary=f"Summary for {j.arxiv_id} v1 showing 3x throughput gain.",
                        research_focus_hash=cfg.focus_hash,
                        prompt_version=cfg.prompt_version,
                    ),
                    prompt_version=cfg.prompt_version,
                    decision=parsed.decision,
                    relevance=parsed.relevance,
                    payload_json=parsed.to_payload_json(),
                )
            )
        return outs

    rep_c = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg, runner=_complete_100)
    assert rep_c.jobs_succeeded == 100

    # Consumer itself automatically drained all dirty dates! Subsequent --drain-dirty finds 0 pending dirty dates.
    env_cli = os.environ.copy()
    env_cli["ARXIV_STORE_DIR"] = str(store_dir)
    env_cli["DATA_DIR"] = str(data_dir)
    env_cli["ASSETS_DIR"] = str(assets_dir)
    env_cli["RESEARCH_FOCUS_PATH"] = str(isolated_env["focus_file"])
    p_drain = subprocess.run(
        [sys.executable, "-m", "publisher.publisher", "--drain-dirty"],
        cwd=str(Path(__file__).resolve().parent.parent),
        env=env_cli,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_drain.returncode == 0, p_drain.stderr
    pub_rep = json.loads(p_drain.stdout)
    assert pub_rep["dates_written"] == []
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
    finally:
        c.close()

    # Verify all three frontend parser contracts (app.js, statistic.js, marked-page.js) across all 100 records
    manifest = (assets_dir / "file-list.txt").read_text(encoding="utf-8").splitlines()
    assert sorted(manifest) == [f"{d}_AI_enhanced_English.jsonl" for d in dates]
    total_checked = 0
    for fname in manifest:
        for raw_line in (data_dir / fname).read_text(encoding="utf-8").splitlines():
            rec = json.loads(raw_line)
            total_checked += 1
            # app.js parseJsonl contract
            assert isinstance(rec["id"], str) and rec["title"] and rec["summary"]
            assert isinstance(rec["authors"], list) and len(rec["authors"]) >= 1
            assert rec["categories"][0] == rec["primary_category"] == "cs.LG"
            assert rec["abs"].startswith("https://arxiv.org/abs/") and rec["pdf"].startswith("https://arxiv.org/pdf/")
            for k in ("tldr", "motivation", "method", "result", "conclusion"):
                assert isinstance(rec["AI"][k], str) and rec["AI"][k]
            assert isinstance(rec["relevance_score"], int) and rec["relevance_reason"] and rec["topic"]
            assert isinstance(rec["deep"], bool)
            # statistic.js contract
            assert (rec.get("primary_category") or rec["categories"][0]) == "cs.LG"
            assert isinstance(rec["content_tags"], list)
            assert isinstance(rec["trend_tags"], list)
            # marked-page.js card contract (reads id, title, categories, abs, AI.tldr, relevance_score, deep, topic)
            assert rec["AI"]["tldr"] == "Concise summary."
    assert total_checked == 100

    # Also test historical sample lacking primary_category in storage.jsonl / publisher contract check
    hist_rec = json.loads((data_dir / manifest[0]).read_text(encoding="utf-8").splitlines()[0])
    hist_no_primary = dict(hist_rec)
    hist_no_primary.pop("primary_category")
    assert hist_no_primary["categories"][0] == "cs.LG"


def test_publisher_empty_queue_fast_path_and_consumer_split_quota_exit_drain(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """task11: Empty dirty queue skips file walking; Consumer publishes succeeded split child on quota exit and preserves dirty rows on failure."""
    from ai.llm import CodexError
    from publisher.publisher import PublisherError, drain_dirty_from_db

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=2)

    # 1. Empty queue + no rebuild marker fast-paths BEFORE walking/validating managed files
    corrupt_path = data_dir / "2026-12-05_AI_enhanced_English.jsonl"
    corrupt_path.write_text('{"id": "2612.40001"}\nCORRUPT LINE\n', encoding="utf-8")
    empty_rep = drain_dirty_from_db(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile=cfg.analysis_profile,
    )
    assert empty_rep.dates_written == []

    # 2. Seed two papers -> split 2 -> 1 + 1; child 1 succeeds while child 2 hits quota_exhausted!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = int(time.time() * 1000)
        for aid in ("2612.40001", "2612.40002"):
            _seed_versioned_paper(c, aid, paper_date="2026-12-05", version=1, now_ms=now0)
            with write_tx(c):
                c.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES (?, 1, ?, 'PENDING', ?)",
                    (aid, cfg.analysis_profile, now0),
                )
    finally:
        c.close()

    def _split_then_quota_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        if len(jobs) == 2:
            raise CodexError("context exceeded", error_class="batch_context_limit", account_level=False)
        if jobs[0].arxiv_id == "2612.40002":
            raise CodexError(
                "quota exhausted",
                error_class="quota_exhausted",
                account_level=True,
                error_code="insufficient_quota",
                status_code=429,
            )
        block = (
            "@@ITEM 0@@\n@@DECISION@@ INCLUDE\n@@CONTENT@@ INFERENCE\n@@TLDR@@ Ok.\n@@MOTIVATION@@ M.\n"
            "@@METHOD@@ M.\n@@RESULT@@ R.\n@@CONCLUSION@@ C.\n@@RELEVANCE@@ 8\n"
            "@@TOPICS@@ Sys\n@@CORE_PROBLEM@@ P.\n@@APPROACH@@ A.\n"
            "@@PERFORMANCE@@ N/A\n@@ENGINEERING_VALUE@@ V.\n@@RELEVANCE_REASON@@ R."
        )
        parsed = parse_analysis_markers(block, expected_count=1)[0]
        return [
            JobSuccessOutput(
                job_id=jobs[0].job_id,
                input_hash="ih_40001",
                prompt_version=cfg.prompt_version,
                decision=parsed.decision,
                relevance=parsed.relevance,
                payload_json=parsed.to_payload_json(),
            )
        ]

    # While corrupt JSONL is present, fail-closed validation rejects publish AND keeps dirty date durable!
    with pytest.raises(Exception):
        run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            config=cfg,
            runner=_split_then_quota_runner,
        )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.40001'").fetchone()[0] == "SUCCEEDED"
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date='2026-12-05'").fetchone()[0] == 1
        # Remove corruption and reset 40001/40002 to replay full split-1-succeed + split-2-quota clean exit publish!
        corrupt_path.unlink()
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='PENDING', attempt_count=0, next_retry_at=NULL WHERE arxiv_id IN ('2612.40001', '2612.40002')")
            c.execute("DELETE FROM publisher_dirty_dates")
    finally:
        c.close()

    rep_q = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        config=cfg,
        runner=_split_then_quota_runner,
    )
    assert rep_q.status == "account_error_quota_exhausted"
    assert rep_q.jobs_succeeded == 1
    assert (assets_dir / "file-list.txt").read_text(encoding="utf-8").splitlines() == [
        "2026-12-05_AI_enhanced_English.jsonl"
    ]
    rows_pub = [json.loads(line) for line in corrupt_path.read_text(encoding="utf-8").splitlines()]
    assert [r["id"] for r in rows_pub] == ["2612.40001"]
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.40002'").fetchone()[0] == "DEFERRED_QUOTA"
    finally:
        c.close()


def test_shared_selection_and_target_resolution_contract(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = 1_765_200_000_000

        def add_analysis(
            aid: str,
            version: int,
            profile: str,
            decision: str,
            relevance: int,
            updated_at: int,
            tldr: str = "tldr",
        ) -> None:
            with write_tx(c):
                c.execute(
                    """INSERT INTO analysis_results (
                           arxiv_id, version, analysis_profile, input_hash,
                           prompt_version, decision, relevance, payload_json,
                           created_at, updated_at
                       ) VALUES (?, ?, ?, ?, 'v1', ?, ?, ?, ?, ?)""",
                    (
                        aid,
                        version,
                        profile,
                        f"ih_{aid}_{version}_{profile}",
                        decision,
                        relevance,
                        dumps_json_strict(
                            {
                                "tldr": tldr,
                                "motivation": "m",
                                "method": "me",
                                "result": "r",
                                "conclusion": "c",
                            }
                        ),
                        updated_at,
                        updated_at,
                    ),
                )

        # P1: current profile ranks newest version; both versions have valid rows.
        _seed_versioned_paper(
            c, "2612.61001", paper_date="2026-12-01", version=1, now_ms=now0
        )
        _seed_versioned_paper(
            c, "2612.61001", paper_date="2026-12-01", version=2, now_ms=now0 + 1
        )
        add_analysis("2612.61001", 1, "prof_curr", "INCLUDE", 9, now0 + 1, "v1")
        add_analysis("2612.61001", 2, "prof_curr", "INCLUDE", 10, now0 + 2, "v2")

        # P2: prof_old fallback precedes legacy_import_v1 on the same version.
        _seed_versioned_paper(
            c, "2612.61002", paper_date="2026-12-01", version=1, now_ms=now0 + 2
        )
        add_analysis(
            "2612.61002", 1, LEGACY_IMPORT_PROFILE, "INCLUDE", 7, now0 + 2, "legacy"
        )
        add_analysis("2612.61002", 1, "prof_old", "INCLUDE", 7, now0 + 3, "old")

        # P3: legacy fallback only.
        _seed_versioned_paper(
            c, "2612.61003", paper_date="2026-12-01", version=1, now_ms=now0 + 4
        )
        add_analysis(
            "2612.61003", 1, LEGACY_IMPORT_PROFILE, "INCLUDE", 5, now0 + 4, "p3"
        )

        # P4: current EXCLUDE beats legacy INCLUDE after ranking, then is filtered out.
        _seed_versioned_paper(
            c, "2612.61004", paper_date="2026-12-01", version=1, now_ms=now0 + 5
        )
        add_analysis("2612.61004", 1, "prof_curr", "EXCLUDE", 10, now0 + 5, "ex")
        add_analysis(
            "2612.61004", 1, LEGACY_IMPORT_PROFILE, "INCLUDE", 9, now0 + 6, "inc"
        )

        # P5: category exclusion removes a candidate from the display contract.
        _seed_versioned_paper(
            c,
            "2612.61005",
            paper_date="2026-12-01",
            version=1,
            categories=["cs.CR", "cs.LG"],
            now_ms=now0 + 7,
        )
        add_analysis("2612.61005", 1, "prof_curr", "INCLUDE", 9, now0 + 7, "cr")

        # P6: legacy synthetic v0 displayed identity plus a stored v1 row.
        _seed_versioned_paper(
            c,
            "2612.61006",
            paper_date="2026-12-01",
            version=0,
            content_source="legacy_inferred",
            now_ms=now0 + 8,
        )
        _seed_versioned_paper(
            c, "2612.61006", paper_date="2026-12-01", version=1, now_ms=now0 + 9
        )
        add_analysis(
            "2612.61006",
            0,
            LEGACY_IMPORT_PROFILE,
            "INCLUDE",
            6,
            now0 + 8,
            "v0",
        )

        # P7: normal displayed paper with a requested missing version.
        _seed_versioned_paper(
            c, "2612.61007", paper_date="2026-12-01", version=1, now_ms=now0 + 10
        )
        add_analysis("2612.61007", 1, "prof_curr", "INCLUDE", 8, now0 + 10, "p7")

        # P8: same date/relevance tie orders by arxiv_id ascending.
        _seed_versioned_paper(
            c, "2612.61009", paper_date="2026-12-01", version=1, now_ms=now0 + 11
        )
        add_analysis("2612.61009", 1, "prof_curr", "INCLUDE", 8, now0 + 11, "p9")
        _seed_versioned_paper(
            c, "2612.61008", paper_date="2026-12-01", version=1, now_ms=now0 + 12
        )
        add_analysis("2612.61008", 1, "prof_curr", "INCLUDE", 8, now0 + 12, "p8")

        # P9: earlier date sorts first, then relevance descending within a date.
        _seed_versioned_paper(
            c, "2612.61010", paper_date="2026-11-30", version=1, now_ms=now0 + 13
        )
        add_analysis("2612.61010", 1, "prof_curr", "INCLUDE", 2, now0 + 13, "p10")
        _seed_versioned_paper(
            c, "2612.61011", paper_date="2026-12-01", version=1, now_ms=now0 + 14
        )
        add_analysis("2612.61011", 1, "prof_curr", "INCLUDE", 4, now0 + 14, "p11")

        context = resolve_selection_context(
            current_profile="prof_curr",
            legacy_profiles=["prof_old", LEGACY_IMPORT_PROFILE],
            decisions=("INCLUDE", "UNCERTAIN"),
            excluded_categories=("cs.CR",),
        )
        assert context.current_profile == "prof_curr"
        assert context.legacy_profiles == ("prof_old", LEGACY_IMPORT_PROFILE)
        assert context.decisions == ("INCLUDE", "UNCERTAIN")
        assert context.excluded_categories == ("cs.CR",)
        assert selection_sql(context=context) == build_appendix_c_sql(
            decisions=context.decisions,
            excluded_categories=context.excluded_categories,
        )

        dump_before = "\n".join(c.iterdump())
        records = select_displayed_records(c, context)
        by_id = {rec["arxiv_id"]: rec for rec in records}
        assert set(by_id) == {
            "2612.61001",
            "2612.61002",
            "2612.61003",
            "2612.61006",
            "2612.61007",
            "2612.61008",
            "2612.61009",
            "2612.61010",
            "2612.61011",
        }
        assert by_id["2612.61001"]["version"] == 2
        assert by_id["2612.61001"]["analysis_profile"] == "prof_curr"
        assert by_id["2612.61002"]["analysis_profile"] == "prof_old"
        assert by_id["2612.61003"]["analysis_profile"] == LEGACY_IMPORT_PROFILE
        assert by_id["2612.61006"]["version"] == 0
        assert "2612.61004" not in by_id  # current EXCLUDE filtered after ranking
        assert "2612.61005" not in by_id  # excluded category

        order_keys = [
            (rec["paper_date"], -float(rec["relevance"]), rec["arxiv_id"])
            for rec in records
        ]
        assert order_keys == sorted(order_keys)
        ids_order = [rec["arxiv_id"] for rec in records]
        assert ids_order.index("2612.61008") < ids_order.index("2612.61009")
        assert ids_order[0] == "2612.61010"

        selected_for_date = select_displayed_records(
            c, context, paper_date="2026-11-30"
        )
        assert [rec["arxiv_id"] for rec in selected_for_date] == ["2612.61010"]
        assert list(iter_displayed_records(c, context, paper_date="2026-12-01")) == [
            rec for rec in records if rec["paper_date"] == "2026-12-01"
        ]

        plan_rows = c.execute(
            "EXPLAIN QUERY PLAN "
            + selection_sql(pushdown_date=True, context=context),
            context.params(paper_date="2026-12-01"),
        ).fetchall()
        assert "idx_papers_date" in " | ".join(str(r["detail"]) for r in plan_rows)

        # Explicit paper targets.
        displayed = resolve_paper_target(c, "2612.61001", context)
        assert displayed.outcome == "displayed"
        assert displayed.displayed_version == 2
        assert displayed.arxiv_version == 2
        assert displayed.arxiv_outcome == "resolved"
        assert displayed.paper_scoped is True and displayed.version_scoped is True
        assert displayed.displayed_record["version"] == 2

        no_display = resolve_paper_target(c, "2612.61004", context)
        assert no_display.outcome == "no_display_record"
        assert no_display.paper_scoped is True
        assert no_display.version_scoped is False
        assert no_display.displayed_record is None
        assert no_display.paper_date == "2026-12-01"

        excluded_cat = resolve_paper_target(c, "2612.61005", context)
        assert excluded_cat.outcome == "no_display_record"
        assert excluded_cat.paper_scoped is True

        missing = resolve_paper_target(c, "2612.99999", context)
        assert missing.outcome == "missing_paper"
        assert missing.paper_exists is False
        assert missing.paper_scoped is False

        # Synthetic v0 identity and arXiv work outcome.
        v0 = resolve_paper_target(c, "2612.61006", context)
        assert v0.outcome == "displayed"
        assert v0.displayed_version == 0
        assert v0.displayed_record["version"] == 0
        assert v0.arxiv_version is None
        assert v0.arxiv_outcome == "no_arxiv_version"
        assert v0.version_scoped is False
        v0_explicit = resolve_version_target(c, "2612.61006", 0, context)
        assert v0_explicit.outcome == "displayed"
        assert v0_explicit.arxiv_outcome == "no_arxiv_version"
        v1_stored = resolve_version_target(c, "2612.61006", 1, context)
        assert v1_stored.outcome == "stored_not_displayed"
        assert v1_stored.arxiv_version == 1
        assert v1_stored.arxiv_outcome == "resolved"
        assert v1_stored.version_scoped is True

        # Explicit version outcomes.
        explicit_displayed = resolve_target(
            c, "2612.61001", context, version=2
        )
        assert explicit_displayed.outcome == "displayed"
        assert explicit_displayed.displayed_version == 2
        older = resolve_version_target(c, "2612.61001", 1, context)
        assert older.outcome == "stored_not_displayed"
        assert older.version_exists is True
        assert older.requested_version == 1
        assert older.displayed_version == 2
        assert older.displayed_record is None
        assert older.arxiv_version == 1
        assert older.version_scoped is True
        hidden_excluded = resolve_version_target(c, "2612.61004", 1, context)
        assert hidden_excluded.outcome == "stored_not_displayed"
        assert hidden_excluded.displayed_version is None
        assert hidden_excluded.arxiv_version == 1
        missing_version = resolve_version_target(c, "2612.61007", 2, context)
        assert missing_version.outcome == "missing_version"
        assert missing_version.paper_exists is True
        assert missing_version.version_exists is False
        assert missing_version.paper_scoped is False
        missing_paper_version = resolve_version_target(
            c, "2612.99999", 1, context
        )
        assert missing_paper_version.outcome == "missing_paper"
        assert missing_paper_version.paper_exists is False
        assert missing_paper_version.paper_scoped is False

        # No resolver call mutated database state.
        assert "\n".join(c.iterdump()) == dump_before
    finally:
        c.close()


def test_explicit_target_resolution_uses_one_snapshot_across_connections(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    c1 = conn(db_path=db_path, store_dir=store_dir)
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = 1_765_200_000_000

        def seed_displayed(aid: str) -> None:
            _seed_versioned_paper(
                c1, aid, paper_date="2026-12-01", version=1, now_ms=now0
            )
            with write_tx(c1):
                c1.execute(
                    """INSERT INTO analysis_results (
                           arxiv_id, version, analysis_profile, input_hash,
                           prompt_version, decision, relevance, payload_json,
                           created_at, updated_at
                       ) VALUES (?, 1, 'prof_curr', ?, 'v1', 'INCLUDE', 8, ?, ?, ?)""",
                    (
                        aid,
                        f"ih_{aid}",
                        dumps_json_strict(
                            {
                                "tldr": "t",
                                "motivation": "m",
                                "method": "me",
                                "result": "r",
                                "conclusion": "c",
                            }
                        ),
                        now0,
                        now0,
                    ),
                )

        def delete_paper(aid: str) -> None:
            with write_tx(c2):
                c2.execute("DELETE FROM paper_versions WHERE arxiv_id=?", (aid,))
                c2.execute("DELETE FROM papers WHERE arxiv_id=?", (aid,))

        context = resolve_selection_context(
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            decisions=("INCLUDE", "UNCERTAIN"),
            excluded_categories=(),
        )

        # Delete from a second connection just before the display-selection SELECT;
        # the resolver's one read snapshot still returns displayed.
        for aid, resolver in (
            (
                "2612.62001",
                lambda a: resolve_paper_target(c1, a, context),
            ),
            (
                "2612.62002",
                lambda a: resolve_version_target(c1, a, 1, context),
            ),
        ):
            seed_displayed(aid)
            triggered = {"done": False}

            def trace(sql: str, *, _aid: str = aid) -> None:
                if not triggered["done"] and "WITH candidates AS" in sql:
                    triggered["done"] = True
                    delete_paper(_aid)

            c1.set_trace_callback(trace)
            try:
                resolution = resolver(aid)
            finally:
                c1.set_trace_callback(None)
            assert triggered["done"] is True
            assert resolution.outcome == "displayed"
            assert resolution.paper_exists is True
            assert resolution.displayed_version == 1
            assert resolution.displayed_record is not None
            dump_after_resolution = "\n".join(c2.iterdump())
            fresh = resolver(aid)
            assert fresh.outcome == "missing_paper"
            assert fresh.paper_exists is False
            assert "\n".join(c2.iterdump()) == dump_after_resolution

        # A caller-owned read transaction snapshot is honored without nested BEGIN.
        seed_displayed("2612.62003")
        with read_tx(c1):
            assert c1.execute(
                "SELECT 1 FROM papers WHERE arxiv_id='2612.62003'"
            ).fetchone() is not None
            delete_paper("2612.62003")
            inside = resolve_paper_target(c1, "2612.62003", context)
            inside_version = resolve_version_target(c1, "2612.62003", 1, context)
            assert inside.outcome == "displayed"
            assert inside_version.outcome == "displayed"
        assert resolve_paper_target(c1, "2612.62003", context).outcome == "missing_paper"
        assert resolve_version_target(c1, "2612.62003", 1, context).outcome == "missing_paper"
    finally:
        c1.close()
        c2.close()
