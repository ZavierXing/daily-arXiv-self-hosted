"""Tests for Consumer queue state machine, recovery ordering, fencing, and lease heartbeat."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from consumer.config import ConsumerConfigError, load_consumer_config
from consumer.consumer import (
    ConsumerAccountSession,
    ConsumerRuntimeError,
    JobSuccessOutput,
    claim_jobs_in_session,
    run_consumer_once,
)
from consumer.heartbeat import (
    LeaseHeartbeat,
    renew_job_leases,
    spawn_session_process,
    terminate_process_group,
)
from consumer.queue import (
    ClaimedJob,
    CompleteResult,
    claim_jobs,
    complete_job,
    fail_job,
    prepare_consumer_startup,
    record_consumer_attempts,
    recover_pending_account_outcomes,
)
from storage.db import conn, write_tx
from storage.migrate import initialize_database


def _seed_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    latest_version: int = 1,
    paper_date: str = "2026-12-08",
    now_ms: int = 1_000_000,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                first_seen_at, latest_version_first_seen_at, latest_version,
                categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, '["cs.LG"]', 'cs.LG', ?, ?, ?, ?)""",
            (
                arxiv_id,
                paper_date,
                now_ms,
                now_ms,
                now_ms,
                now_ms,
                latest_version,
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                now_ms,
                now_ms,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                arxiv_id, version, title, summary, authors_json, content_hash,
                content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
            ) VALUES (?, ?, ?, 'Abstract', '["Author"]', ?, 'arxiv_api', ?, ?, ?)""",
            (
                arxiv_id,
                latest_version,
                f"Title {arxiv_id} v{latest_version}",
                f"hash_{arxiv_id}_{latest_version}",
                now_ms,
                now_ms,
                now_ms,
            ),
        )


def test_consumer_config_validation_guards(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_default = load_consumer_config()
    assert cfg_default.job_lease_seconds == 2400
    assert cfg_default.lease_heartbeat_seconds == 300
    assert cfg_default.heartbeat_safety_margin_seconds == 600
    assert cfg_default.max_papers_per_trigger is None

    # Valid short fault-injection parameters pass all inequalities
    cfg_short = load_consumer_config(
        job_lease_seconds=40,
        lease_heartbeat_seconds=5,
        heartbeat_safety_margin_seconds=10,
    )
    assert cfg_short.job_lease_seconds == 40

    with pytest.raises(ConsumerConfigError, match="HEARTBEAT_SAFETY_MARGIN_SECONDS"):
        load_consumer_config(
            job_lease_seconds=2400,
            lease_heartbeat_seconds=300,
            heartbeat_safety_margin_seconds=60,
        )

    with pytest.raises(ConsumerConfigError, match="LEASE_HEARTBEAT_SECONDS \\* 3"):
        load_consumer_config(
            job_lease_seconds=600,
            lease_heartbeat_seconds=300,
            heartbeat_safety_margin_seconds=600,
        )

    with pytest.raises(ConsumerConfigError, match="LEASE_HEARTBEAT_SECONDS \\* 3"):
        load_consumer_config(
            job_lease_seconds=2400,
            lease_heartbeat_seconds=900,
            heartbeat_safety_margin_seconds=1800,
        )

    with pytest.raises(ConsumerConfigError, match="JOB_LEASE_SECONDS - HEARTBEAT_SAFETY_MARGIN_SECONDS"):
        load_consumer_config(
            job_lease_seconds=40,
            lease_heartbeat_seconds=10,
            heartbeat_safety_margin_seconds=30,
        )

    for bad_val in ("0", "-1", "abc"):
        monkeypatch.setenv("MAX_PAPERS_PER_TRIGGER", bad_val)
        with pytest.raises(ConsumerConfigError, match="MAX_PAPERS_PER_TRIGGER"):
            load_consumer_config()

    monkeypatch.setenv("MAX_PAPERS_PER_TRIGGER", "")
    assert load_consumer_config().max_papers_per_trigger is None

    monkeypatch.setenv("ANALYSIS_PROFILE", "wrong_manual_override")
    with pytest.raises(ConsumerConfigError, match="ANALYSIS_PROFILE"):
        load_consumer_config()


def test_startup_recovery_order_null_leases_and_profile_version_isolation(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    focus = tmp_path / "focus.txt"
    focus.write_text("Systems ML", encoding="utf-8")
    cfg = load_consumer_config(focus_path=focus)
    cur_prof = cfg.analysis_profile
    old_prof = "legacy_old_profile"
    now_ms = 5_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(1, 10):
            latest_v = 2 if i in (1, 4, 8) else 1
            _seed_paper(c, f"2612.0000{i}", latest_version=latest_v, now_ms=1000)

        with write_tx(c):
            # 1: PROCESSING + NULL lease on obsolete v1 (paper latest_version=2) -> SUPERSEDED
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00001', 1, ?, 'PROCESSING', 1, 'w_old', NULL, 2, 100)""",
                (cur_prof,),
            )
            # 2: PROCESSING + NULL lease on stale profile -> SUPERSEDED
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00002', 1, ?, 'PROCESSING', 1, 'w_old', NULL, 3, 100)""",
                (old_prof,),
            )
            # 3: PROCESSING + NULL lease on current profile & latest version (active attempt) -> RETRY_WAIT (attempt=1<3)
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00003', 1, ?, 'PROCESSING', 1, 'w_old', NULL, 4, 100)""",
                (cur_prof,),
            )
            j3_id = c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.00003'").fetchone()[0]
            c.execute(
                """INSERT INTO llm_attempts (
                    batch_id, source, job_id, arxiv_id, version, analysis_profile,
                    run_id, worker_id, lease_token, started_at
                ) VALUES ('b_act3', 'consumer', ?, '2612.00003', 1, ?, 'r_act3', 'w_old', 4, 900)""",
                (j3_id, cur_prof),
            )
            # 4: PROCESSING + expired lease with active attempt & attempt_count >= max_attempts -> FAILED
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, max_attempts, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00005', 1, ?, 'PROCESSING', 3, 3, 'w_old', ?, 5, 100)""",
                (cur_prof, now_ms - 10),
            )
            j5_id = c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.00005'").fetchone()[0]
            c.execute(
                """INSERT INTO llm_attempts (
                    batch_id, source, job_id, arxiv_id, version, analysis_profile,
                    run_id, worker_id, lease_token, started_at
                ) VALUES ('b_act5', 'consumer', ?, '2612.00005', 1, ?, 'r_act5', 'w_old', 5, 900)""",
                (j5_id, cur_prof),
            )
            # 5: Stale profile with VALID active lease (must NOT be preempted!)
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00006', 1, ?, 'PROCESSING', 1, 'w_live', ?, 1, 100)""",
                (old_prof, now_ms + 60_000),
            )
            # 6: DEFERRED_QUOTA ready for release
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, next_retry_at, created_at
                ) VALUES ('2612.00007', 1, ?, 'DEFERRED_QUOTA', ?, 100)""",
                (cur_prof, now_ms - 1),
            )
            # 7: Pending obsolete v1 (latest=2) -> must supersede & never be claimed; v2 -> claimed!
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, created_at
                ) VALUES ('2612.00004', 1, ?, 'PENDING', 50)""",
                (cur_prof,),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, created_at
                ) VALUES ('2612.00004', 2, ?, 'PENDING', 200)""",
                (cur_prof,),
            )
            # 8: Unconsumed persisted quota_exhausted journal entry MUST recover BEFORE lease recovery (not FAILED!)
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, max_attempts, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00008', 2, ?, 'PROCESSING', 3, 3, 'w_q', ?, 9, 100)""",
                (cur_prof, now_ms - 1000),
            )
            q_jid = c.execute(
                "SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.00008'"
            ).fetchone()[0]
            c.execute(
                """INSERT INTO llm_attempts (
                    batch_id, source, job_id, arxiv_id, version, analysis_profile,
                    run_id, worker_id, lease_token, started_at, outcome, error_class, retry_at, outcome_at
                ) VALUES ('bq1', 'consumer', ?, '2612.00008', 2, ?, 'r_q', 'w_q', 9, 900, 'quota_exhausted', 'quota_exhausted', ?, 950)""",
                (q_jid, cur_prof, now_ms - 5),
            )

        state = prepare_consumer_startup(
            c, current_profile=cur_prof, now_ms=now_ms, run_id="run_startup_1"
        )
        assert state.recovered_outcomes == 1
        assert state.superseded_versions >= 1
        assert state.recovered_leases == 4
        assert state.released_deferred >= 2

        statuses = {
            (r["arxiv_id"], r["version"], r["analysis_profile"]): (r["status"], r["attempt_count"], r["lease_token"])
            for r in c.execute("SELECT arxiv_id, version, analysis_profile, status, attempt_count, lease_token FROM analysis_jobs").fetchall()
        }
        assert statuses[("2612.00001", 1, cur_prof)][0] == "SUPERSEDED"
        assert statuses[("2612.00002", 1, old_prof)][0] == "SUPERSEDED"
        assert statuses[("2612.00003", 1, cur_prof)] == ("RETRY_WAIT", 1, 5)
        assert statuses[("2612.00005", 1, cur_prof)][0] == "FAILED"
        assert statuses[("2612.00006", 1, old_prof)][0] == "PROCESSING"
        assert statuses[("2612.00004", 1, cur_prof)][0] == "SUPERSEDED"
        # Quota-recovered job rolled back attempt 3->2, released from DEFERRED_QUOTA->PENDING, NEVER FAILED!
        assert statuses[("2612.00008", 2, cur_prof)][:2] == ("PENDING", 2)

        # Producer adds a NEW job AFTER init_consumer_run -> run_max_job_id ceiling defers it!
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.00009', 1, ?, 'PENDING', 50)",
                (cur_prof,),
            )

        claimed = claim_jobs(
            c,
            current_profile=cur_prof,
            worker_id="w_cur",
            run_id=state.run_id,
            run_max_job_id=state.run_max_job_id,
            lease_seconds=40,
            now_ms=now_ms + 100,
            limit=10,
        )
        claimed_ids = [(j.arxiv_id, j.version) for j in claimed]
        assert ("2612.00009", 1) not in claimed_ids
        assert ("2612.00004", 1) not in claimed_ids
        assert set(claimed_ids) == {
            ("2612.00003", 1),
            ("2612.00004", 2),
            ("2612.00007", 1),
            ("2612.00008", 2),
        }

        # Re-claiming inside the same run_id refuses jobs with last_attempt_run_id == run_id
        for j in claimed:
            fail_job(
                c,
                j,
                error_class="timeout",
                last_error="retry immediately",
                next_retry_at=now_ms + 50,
                now_ms=now_ms + 200,
            )
        second_claim = claim_jobs(
            c,
            current_profile=cur_prof,
            worker_id="w_cur",
            run_id=state.run_id,
            run_max_job_id=state.run_max_job_id,
            lease_seconds=40,
            now_ms=now_ms + 300,
            limit=10,
        )
        assert second_claim == []
    finally:
        c.close()


def test_complete_and_fail_job_fencing_and_obsolete_version_superseding(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    prof = load_consumer_config().analysis_profile
    now_ms = 2_000_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper(c, "2612.10001", latest_version=1, paper_date="2026-12-06", now_ms=now_ms)
        _seed_paper(c, "2612.10002", latest_version=1, paper_date="2026-12-07", now_ms=now_ms)
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.10001', 1, ?, 'PENDING', 10)",
                (prof,),
            )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.10002', 1, ?, 'PENDING', 20)",
                (prof,),
            )

        jobs = claim_jobs(
            c,
            current_profile=prof,
            worker_id="w1",
            run_id="r1",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=now_ms,
            limit=5,
        )
        assert len(jobs) == 2
        j1, j2 = jobs[0], jobs[1]

        # Record one pre-call attempt per job so single-attempt completion leaves other attempt untouched
        with write_tx(c):
            cur1 = c.execute(
                "INSERT INTO llm_attempts (batch_id, source, job_id, arxiv_id, version, analysis_profile, worker_id, lease_token, started_at) "
                "VALUES ('b1', 'consumer', ?, '2612.10001', 1, ?, 'w1', ?, ?)",
                (j1.job_id, prof, j1.lease_token, now_ms),
            )
            att1 = int(cur1.lastrowid)
            cur2 = c.execute(
                "INSERT INTO llm_attempts (batch_id, source, job_id, arxiv_id, version, analysis_profile, worker_id, lease_token, started_at) "
                "VALUES ('b1', 'consumer', ?, '2612.10002', 1, ?, 'w1', ?, ?)",
                (j2.job_id, prof, j2.lease_token, now_ms),
            )
            att2 = int(cur2.lastrowid)

        # 1. Stale lease_token, wrong worker_id, expired lease_until rejected with zero writes
        assert complete_job(
            c,
            ClaimedJob(**{**j1.__dict__, "lease_token": j1.lease_token - 1}),
            input_hash="ih", prompt_version="p1", decision="INCLUDE", relevance=8, payload_json="{}", now_ms=now_ms + 10, attempt_id=att1,
        ) == CompleteResult(committed=False, superseded=False)
        assert complete_job(
            c,
            ClaimedJob(**{**j1.__dict__, "worker_id": "other"}),
            input_hash="ih", prompt_version="p1", decision="INCLUDE", relevance=8, payload_json="{}", now_ms=now_ms + 10, attempt_id=att1,
        ) == CompleteResult(committed=False, superseded=False)
        assert complete_job(
            c,
            j1,
            input_hash="ih", prompt_version="p1", decision="INCLUDE", relevance=8, payload_json="{}", now_ms=j1.lease_until + 1, attempt_id=att1,
        ) == CompleteResult(committed=False, superseded=False)
        assert fail_job(
            c,
            ClaimedJob(**{**j1.__dict__, "lease_token": j1.lease_token - 1}),
            error_class="timeout", last_error="x", next_retry_at=now_ms + 50, now_ms=now_ms + 10,
        ) is None

        # 2. Forbidden error classes raise AssertionError in fail_job()
        for bad_err in ("quota_exhausted", "rate_limited", "auth", "batch_context_limit", "batch_output_limit"):
            with pytest.raises(AssertionError):
                fail_job(c, j1, error_class=bad_err, last_error="x", next_retry_at=None, now_ms=now_ms + 10)

        # 3. Valid complete_job() on j1 commits result + dirty_date + ONLY att1 outcome='success'
        res1 = complete_job(
            c, j1, input_hash="ih1", prompt_version="p1", decision="INCLUDE", relevance=9,
            payload_json='{"tldr":"ok"}', now_ms=now_ms + 20, attempt_id=att1,
        )
        assert res1 == CompleteResult(committed=True, superseded=False)
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (att1,)).fetchone()[0] == "success"
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (att2,)).fetchone()[0] is None
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date='2026-12-06'").fetchone()[0] == 1

        # 4. Producer bumps 2612.10002 to v2 while v1 is still PROCESSING -> complete_job() must SUPERSEDE without writing results!
        with write_tx(c):
            c.execute("UPDATE papers SET latest_version=2 WHERE arxiv_id='2612.10002'")
        res2 = complete_job(
            c, j2, input_hash="ih2", prompt_version="p1", decision="INCLUDE", relevance=7,
            payload_json='{"tldr":"stale"}', now_ms=now_ms + 30, attempt_id=att2,
        )
        assert res2 == CompleteResult(committed=False, superseded=True)
        j2_row = c.execute("SELECT status, lease_token FROM analysis_jobs WHERE job_id=?", (j2.job_id,)).fetchone()
        assert (j2_row["status"], j2_row["lease_token"]) == ("SUPERSEDED", j2.lease_token + 1)
        assert c.execute("SELECT COUNT(*) FROM analysis_results WHERE arxiv_id='2612.10002'").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date='2026-12-07'").fetchone()[0] == 0

        # 5. fail_job() on an obsolete PROCESSING job also lands cleanly as SUPERSEDED
        _seed_paper(c, "2612.10003", latest_version=1, paper_date="2026-12-08", now_ms=now_ms)
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.10003', 1, ?, 'PENDING', 30)",
                (prof,),
            )
        j3 = claim_jobs(
            c, current_profile=prof, worker_id="w1", run_id="r2", run_max_job_id=100, lease_seconds=30, now_ms=now_ms, limit=5
        )[0]
        with write_tx(c):
            c.execute("UPDATE papers SET latest_version=2 WHERE arxiv_id='2612.10003'")
        assert fail_job(c, j3, error_class="unknown", last_error="late", next_retry_at=now_ms + 1000, now_ms=now_ms + 50) == "SUPERSEDED"
    finally:
        c.close()


def test_b13_post_lock_expiry_and_version_above_latest_leave_state_untouched(
    isolated_env: dict[str, Path],
) -> None:
    """B13: complete_job/fail_job sample wall clock inside write_tx and reject version > latest_version."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = load_consumer_config().analysis_profile

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = int(time.time() * 1000)
        for idx in (1, 2, 3, 4, 5):
            _seed_paper(c, f"2612.3000{idx}", latest_version=1, paper_date="2026-12-08", now_ms=now0)
            with write_tx(c):
                c.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                    "VALUES (?, 1, ?, 'PENDING', ?)",
                    (f"2612.3000{idx}", prof, now0 + idx),
                )

        # Claim with a 100s lease first, then set two jobs to ~250ms remaining and two to 5s remaining
        jobs = claim_jobs(
            c, current_profile=prof, worker_id="w_b13", run_id="r_b13",
            run_max_job_id=100, lease_seconds=100, now_ms=now0, limit=5,
        )
        attempts = record_consumer_attempts(c, jobs=jobs, batch_id="b_b13", now_ms=now0)

        # 1. Contention past expiry: j_exp_ok and j_exp_fail start with ~250ms left;
        # blocker holds BEGIN IMMEDIATE for 600ms so lock is acquired ~350ms AFTER expiry!
        j_exp_ok, j_exp_fail, j_ctrl_ok, j_ctrl_fail, j_above = jobs
        cur_real = int(time.time() * 1000)
        short_exp = cur_real + 250
        long_exp = cur_real + 10_000
        with write_tx(c):
            for j in (j_exp_ok, j_exp_fail):
                j.lease_until = short_exp
                c.execute("UPDATE analysis_jobs SET lease_until=? WHERE job_id=?", (short_exp, j.job_id))
            for j in (j_ctrl_ok, j_ctrl_fail, j_above):
                j.lease_until = long_exp
                c.execute("UPDATE analysis_jobs SET lease_until=? WHERE job_id=?", (long_exp, j.job_id))
            # Corrupt j_above's paper latest_version down to 0 so job.version (1) > latest_version (0)
            c.execute("UPDATE papers SET latest_version=0 WHERE arxiv_id=?", (j_above.arxiv_id,))

        blocker_ready = threading.Event()

        def _hold_past_expiry() -> None:
            bc = conn(db_path=db_path, store_dir=store_dir)
            try:
                bc.execute("BEGIN IMMEDIATE")
                blocker_ready.set()
                time.sleep(0.65)
                bc.execute("COMMIT")
            finally:
                bc.close()

        t_hold = threading.Thread(target=_hold_past_expiry)
        t_hold.start()
        assert blocker_ready.wait(timeout=3.0)

        # Called BEFORE expiry (~250ms left), acquires lock AFTER expiry!
        res_exp = complete_job(
            c,
            j_exp_ok,
            attempt_id=attempts[j_exp_ok.job_id],
            input_hash="ih_exp",
            prompt_version="p1",
            decision="INCLUDE",
            relevance=7,
            payload_json='{"tldr":"late"}',
        )
        t_hold.join(timeout=3.0)
        assert res_exp == CompleteResult(committed=False, superseded=False)
        assert c.execute("SELECT status FROM analysis_jobs WHERE job_id=?", (j_exp_ok.job_id,)).fetchone()[0] == "PROCESSING"
        assert c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (attempts[j_exp_ok.job_id],)).fetchone()[:] == (None, None)
        assert c.execute("SELECT COUNT(*) FROM analysis_results WHERE arxiv_id=?", (j_exp_ok.arxiv_id,)).fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0

        # Same contention for fail_job()
        cur_real2 = int(time.time() * 1000)
        short_exp2 = cur_real2 + 250
        with write_tx(c):
            j_exp_fail.lease_until = short_exp2
            c.execute("UPDATE analysis_jobs SET lease_until=? WHERE job_id=?", (short_exp2, j_exp_fail.job_id))
        blocker_ready2 = threading.Event()

        def _hold_past_expiry2() -> None:
            bc = conn(db_path=db_path, store_dir=store_dir)
            try:
                bc.execute("BEGIN IMMEDIATE")
                blocker_ready2.set()
                time.sleep(0.65)
                bc.execute("COMMIT")
            finally:
                bc.close()

        t_hold2 = threading.Thread(target=_hold_past_expiry2)
        t_hold2.start()
        assert blocker_ready2.wait(timeout=3.0)
        st_exp_fail = fail_job(
            c, j_exp_fail, error_class="unknown", last_error="after_exp", retry_delay_ms=1000
        )
        t_hold2.join(timeout=3.0)
        assert st_exp_fail is None
        assert c.execute("SELECT status FROM analysis_jobs WHERE job_id=?", (j_exp_fail.job_id,)).fetchone()[0] == "PROCESSING"

        # 2. Valid-lease controls succeed with locked timestamps
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET lease_until=? WHERE job_id IN (?, ?)", (int(time.time() * 1000) + 20_000, j_ctrl_ok.job_id, j_ctrl_fail.job_id))
        j_ctrl_ok.lease_until = int(time.time() * 1000) + 20_000
        j_ctrl_fail.lease_until = int(time.time() * 1000) + 20_000

        before_ctrl = int(time.time() * 1000)
        res_ctrl = complete_job(
            c,
            j_ctrl_ok,
            attempt_id=attempts[j_ctrl_ok.job_id],
            input_hash="ih_ctrl",
            prompt_version="p1",
            decision="INCLUDE",
            relevance=8,
            payload_json='{"tldr":"ok"}',
        )
        assert res_ctrl == CompleteResult(committed=True, superseded=False)
        comp_at = c.execute("SELECT completed_at FROM analysis_jobs WHERE job_id=?", (j_ctrl_ok.job_id,)).fetchone()[0]
        assert comp_at >= before_ctrl

        st_ctrl_fail = fail_job(
            c, j_ctrl_fail, error_class="unknown", last_error="ctrl_err", retry_delay_ms=5000
        )
        assert st_ctrl_fail == "RETRY_WAIT"
        # Wrong-worker / already-non-PROCESSING fail_job returns None without mutating
        assert fail_job(
            c, ClaimedJob(**{**j_above.__dict__, "worker_id": "wrong_w"}),
            error_class="unknown", last_error="wrong_w",
        ) is None

        # 3. Job with version > papers.latest_version (v1 > v0) MUST be rejected by BOTH complete_job and fail_job
        assert complete_job(
            c,
            j_above,
            attempt_id=attempts[j_above.job_id],
            input_hash="ih_above",
            prompt_version="p1",
            decision="INCLUDE",
            relevance=5,
            payload_json='{"tldr":"above"}',
        ) == CompleteResult(committed=False, superseded=False)
        assert fail_job(
            c, j_above, error_class="unknown", last_error="above_ver"
        ) is None
        assert c.execute("SELECT status FROM analysis_jobs WHERE job_id=?", (j_above.job_id,)).fetchone()[0] == "PROCESSING"
        assert c.execute("SELECT COUNT(*) FROM analysis_results WHERE arxiv_id=?", (j_above.arxiv_id,)).fetchone()[0] == 0
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (attempts[j_above.job_id],)).fetchone()[0] is None
    finally:
        c.close()


def test_b15_complete_job_requires_matching_open_consumer_attempt(
    isolated_env: dict[str, Path],
) -> None:
    """B15: complete_job rolls back job, result, and dirty date on missing/wrong/closed attempt_id."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = load_consumer_config().analysis_profile
    now_ms = 3_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper(c, "2612.40001", latest_version=1, paper_date="2026-12-08", now_ms=now_ms)
        _seed_paper(c, "2612.40002", latest_version=1, paper_date="2026-12-08", now_ms=now_ms)
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, lease_token, created_at) "
                "VALUES ('2612.40001', 1, ?, 'PENDING', 1, ?)",
                (prof, now_ms),
            )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, lease_token, created_at) "
                "VALUES ('2612.40002', 1, ?, 'PENDING', 1, ?)",
                (prof, now_ms),
            )

        jobs = claim_jobs(
            c, current_profile=prof, worker_id="w_b15", run_id="r_b15",
            run_max_job_id=100, lease_seconds=60, now_ms=now_ms, limit=5,
        )
        j1, j2 = jobs
        assert j1.lease_token == 2

        with write_tx(c):
            # Previous token attempt for j1 (token=1, open)
            prev_att = int(c.execute(
                "INSERT INTO llm_attempts (batch_id, source, job_id, arxiv_id, version, analysis_profile, worker_id, lease_token, started_at) "
                "VALUES ('b_prev', 'consumer', ?, '2612.40001', 1, ?, 'w_prev', 1, ?) RETURNING attempt_id",
                (j1.job_id, prof, now_ms - 500),
            ).fetchone()[0])
            # Closed split row B0 for j1 (same worker & token=2, but outcome='batch_context_limit' & consumed_at set)
            split_att = int(c.execute(
                "INSERT INTO llm_attempts (batch_id, source, job_id, arxiv_id, version, analysis_profile, worker_id, lease_token, started_at, outcome, outcome_at, consumed_at) "
                "VALUES ('b_split0', 'consumer', ?, '2612.40001', 1, ?, 'w_b15', ?, ?, 'batch_context_limit', ?, ?) RETURNING attempt_id",
                (j1.job_id, prof, j1.lease_token, now_ms, now_ms + 5, now_ms + 5),
            ).fetchone()[0])
            # Valid open child sub-batch attempt B1 for j1
            child_att = int(c.execute(
                "INSERT INTO llm_attempts (batch_id, source, job_id, arxiv_id, version, analysis_profile, worker_id, lease_token, started_at) "
                "VALUES ('b_child1', 'consumer', ?, '2612.40001', 1, ?, 'w_b15', ?, ?) RETURNING attempt_id",
                (j1.job_id, prof, j1.lease_token, now_ms + 10),
            ).fetchone()[0])
            # Another paper's open attempt (j2)
            other_att = int(c.execute(
                "INSERT INTO llm_attempts (batch_id, source, job_id, arxiv_id, version, analysis_profile, worker_id, lease_token, started_at) "
                "VALUES ('b_other', 'consumer', ?, '2612.40002', 1, ?, 'w_b15', ?, ?) RETURNING attempt_id",
                (j2.job_id, prof, j2.lease_token, now_ms + 10),
            ).fetchone()[0])

        # 1. Omitted attempt_id -> TypeError; None -> ValueError
        with pytest.raises(TypeError):
            complete_job(c, j1, input_hash="ih", prompt_version="p1", decision="INCLUDE", relevance=8, payload_json="{}", now_ms=now_ms + 20)  # type: ignore[call-arg]
        with pytest.raises(ValueError):
            complete_job(c, j1, attempt_id=None, input_hash="ih", prompt_version="p1", decision="INCLUDE", relevance=8, payload_json="{}", now_ms=now_ms + 20)  # type: ignore[arg-type]

        # 2. Missing row, previous token, completed split row, and another paper's attempt ALL roll back cleanly
        for bad_att in (999999, prev_att, split_att, other_att):
            res_bad = complete_job(
                c, j1, attempt_id=bad_att, input_hash="ih_bad", prompt_version="p1",
                decision="INCLUDE", relevance=8, payload_json='{"tldr":"bad"}', now_ms=now_ms + 25,
            )
            assert res_bad == CompleteResult(committed=False, superseded=False)
            assert c.execute("SELECT status FROM analysis_jobs WHERE job_id=?", (j1.job_id,)).fetchone()[0] == "PROCESSING"
            assert c.execute("SELECT COUNT(*) FROM analysis_results WHERE arxiv_id='2612.40001'").fetchone()[0] == 0
            assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0

        assert c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (prev_att,)).fetchone()[:] == (None, None)
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (split_att,)).fetchone()[0] == "batch_context_limit"
        assert c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (other_att,)).fetchone()[:] == (None, None)

        # 3. Valid child sub-batch attempt commits atomically & leaves B0 split row untouched
        res_ok = complete_job(
            c, j1, attempt_id=child_att, input_hash="ih_ok", prompt_version="p1",
            decision="INCLUDE", relevance=9, payload_json='{"tldr":"child ok"}', now_ms=now_ms + 30,
        )
        assert res_ok == CompleteResult(committed=True, superseded=False)
        assert c.execute("SELECT status FROM analysis_jobs WHERE job_id=?", (j1.job_id,)).fetchone()[0] == "SUCCEEDED"
        assert c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (child_att,)).fetchone()[:] == ("success", now_ms + 30)
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (split_att,)).fetchone()[0] == "batch_context_limit"
        assert c.execute("SELECT COUNT(*) FROM analysis_results WHERE arxiv_id='2612.40001'").fetchone()[0] == 1
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date='2026-12-08'").fetchone()[0] == 1
    finally:
        c.close()


def test_heartbeat_mixed_tokens_sqlite_busy_survival_and_safety_loss(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = load_consumer_config().analysis_profile

    base_ms = int(time.time() * 1000)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for idx, tok in enumerate((0, 1, 2), start=1):
            _seed_paper(c, f"2612.2000{idx}", latest_version=1, now_ms=base_ms)
            with write_tx(c):
                c.execute(
                    """INSERT INTO analysis_jobs (
                        arxiv_id, version, analysis_profile, status, attempt_count, lease_token, created_at
                    ) VALUES (?, 1, ?, 'PENDING', ?, ?, ?)""",
                    (f"2612.2000{idx}", prof, tok, tok, base_ms),
                )

        # Claim 3 jobs getting mixed lease_tokens: 1, 2, 3
        claimed = claim_jobs(
            c,
            current_profile=prof,
            worker_id="w_hb",
            run_id="r_hb_1",
            run_max_job_id=100,
            lease_seconds=10,
            now_ms=base_ms,
            limit=5,
        )
        assert [j.lease_token for j in claimed] == [1, 2, 3]
        old_leases = {j.job_id: j.lease_until for j in claimed}
    finally:
        c.close()

    # 1. Mixed tokens survive a 1.8s SQLITE_BUSY write-lock hold inside 8s safety window
    proc1 = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    blocker = conn(db_path=db_path, store_dir=store_dir)
    try:
        with LeaseHeartbeat(
            db_path=db_path,
            store_dir=store_dir,
            jobs=claimed,
            worker_id="w_hb",
            lease_seconds=10,
            heartbeat_seconds=0.4,
            safety_margin_seconds=2,
            busy_retry_seconds=0.25,
        ) as hb:
            hb.register_process(proc1)
            blocker.execute("BEGIN IMMEDIATE")
            time.sleep(1.8)
            blocker.execute("COMMIT")
            # Wait for renewal after lock release
            deadline = time.monotonic() + 4.0
            while hb.renew_count < 1 and time.monotonic() < deadline:
                time.sleep(0.1)
            assert not hb.heartbeat_lost
            assert hb.renew_count >= 1
            assert proc1.poll() is None
    finally:
        blocker.close()
        terminate_process_group(proc1)

    c_chk = conn(db_path=db_path, store_dir=store_dir)
    try:
        for j in claimed:
            lu = c_chk.execute("SELECT lease_until FROM analysis_jobs WHERE job_id=?", (j.job_id,)).fetchone()[0]
            assert lu > old_leases[j.job_id]
            j.lease_until = lu
    finally:
        c_chk.close()

    # 2. Write-lock held across safety deadline -> post-lock lock_now_ms check ROLLBACKs & kills process group!
    cur_clock_ms = [base_ms + 5000]
    for j in claimed:
        j.lease_until = cur_clock_ms[0] + 3000  # deadline = cur + 3000 - 2000 = cur + 1000
    c_upd = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c_upd):
            c_upd.execute("UPDATE analysis_jobs SET lease_until=?", (claimed[0].lease_until,))
        snapshot_before_loss = {
            r["job_id"]: r["lease_until"]
            for r in c_upd.execute("SELECT job_id, lease_until FROM analysis_jobs").fetchall()
        }
    finally:
        c_upd.close()

    proc2 = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    lock_acquired = threading.Event()
    holder_err: list[Exception] = []

    def _hold_until_edge():
        hb_blocker = conn(db_path=db_path, store_dir=store_dir)
        try:
            hb_blocker.execute("BEGIN IMMEDIATE")
            lock_acquired.set()
            time.sleep(0.35)
            cur_clock_ms[0] = claimed[0].lease_until - 1990  # >= deadline (lease_until - 2000)!
            hb_blocker.execute("COMMIT")
        except Exception as exc:
            holder_err.append(exc)
        finally:
            hb_blocker.close()

    t_hold = threading.Thread(target=_hold_until_edge)
    t_hold.start()
    try:
        assert lock_acquired.wait(timeout=3.0)
        lost_reasons: list[str] = []
        hb_conn = conn(db_path=db_path, store_dir=store_dir, timeout=5.0)
        try:
            ok = renew_job_leases(
                hb_conn,
                jobs=claimed,
                worker_id="w_hb",
                lease_seconds=10,
                safety_margin_seconds=2,
                busy_retry_seconds=0.2,
                now_ms_fn=lambda: cur_clock_ms[0],
                on_lost=lambda r: (lost_reasons.append(r), terminate_process_group(proc2)),
            )
            assert not ok
            assert lost_reasons
            assert "rolling back" in lost_reasons[0] or "safety" in lost_reasons[0]
            assert proc2.poll() is not None
        finally:
            hb_conn.close()
            t_hold.join(timeout=3.0)
        assert not holder_err

        # DB lease_until untouched after rollback
        c_chk2 = conn(db_path=db_path, store_dir=store_dir)
        try:
            after_loss = {
                r["job_id"]: r["lease_until"]
                for r in c_chk2.execute("SELECT job_id, lease_until FROM analysis_jobs").fetchall()
            }
            assert after_loss == snapshot_before_loss
        finally:
            c_chk2.close()
    finally:
        terminate_process_group(proc2)

    # 3. Partial RETURNING mismatch (one job superseded mid-flight) -> immediate heartbeat_lost & kill!
    proc3 = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    now_real = int(time.time() * 1000)
    c_mod = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c_mod):
            for j in claimed:
                j.lease_until = now_real + 20_000
                c_mod.execute(
                    "UPDATE analysis_jobs SET status='PROCESSING', worker_id='w_hb', lease_until=?, lease_token=? WHERE job_id=?",
                    (j.lease_until, j.lease_token, j.job_id),
                )
            # Preempt job 1 -> only 2 of 3 claimed jobs match on next heartbeat!
            c_mod.execute(
                "UPDATE analysis_jobs SET status='SUPERSEDED', lease_token=lease_token+1 WHERE job_id=?",
                (claimed[0].job_id,),
            )
        hb_partial = LeaseHeartbeat(
            db_path=db_path,
            store_dir=store_dir,
            jobs=claimed,
            worker_id="w_hb",
            lease_seconds=20,
            heartbeat_seconds=0.2,
            safety_margin_seconds=5,
            busy_retry_seconds=0.1,
        )
        hb_partial.register_process(proc3)
        ok_partial = hb_partial.renew_once()
        assert not ok_partial
        assert hb_partial.heartbeat_lost
        assert "2 of 3" in (hb_partial.lost_reason or "")
        assert proc3.poll() is not None
        # Other two jobs rolled back cleanly (lease_until unchanged)
        for j in claimed[1:]:
            assert c_mod.execute("SELECT lease_until FROM analysis_jobs WHERE job_id=?", (j.job_id,)).fetchone()[0] == now_real + 20_000
    finally:
        c_mod.close()
        terminate_process_group(proc3)


def test_startup_sequence_exact_order_and_wallclock_busy_timeout(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify exact startup step sequence and real wall-clock busy-window expiry."""
    import consumer.queue as cq

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = load_consumer_config().analysis_profile

    called: list[str] = []
    with monkeypatch.context() as mp:
        for name in (
            "recover_pending_account_outcomes",
            "supersede_stale_profiles",
            "supersede_obsolete_versions",
            "recover_expired_leases",
            "recover_deferred_quota",
            "init_consumer_run",
        ):
            orig = getattr(cq, name)

            def _make_spy(n, fn):
                def _wrapped(*a, **kw):
                    called.append(n)
                    return fn(*a, **kw)
                return _wrapped

            mp.setattr(cq, name, _make_spy(name, orig))

        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            prepare_consumer_startup(c, current_profile=prof, now_ms=100_000, run_id="r_ord")
        finally:
            c.close()

    assert called == [
        "recover_pending_account_outcomes",
        "supersede_stale_profiles",
        "supersede_obsolete_versions",
        "recover_expired_leases",
        "recover_deferred_quota",
        "init_consumer_run",
    ]

    # Real wall-clock busy-lock held past safety window (lease=4s, hb=1s, margin=2s -> 2s safety window)
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        now_ms = int(time.time() * 1000)
        _seed_paper(c2, "2612.20099", latest_version=1, now_ms=now_ms)
        with write_tx(c2):
            c2.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.20099', 1, ?, 'PENDING', ?)",
                (prof, now_ms),
            )
        job = claim_jobs(
            c2, current_profile=prof, worker_id="w_wc", run_id="r_wc",
            run_max_job_id=100, lease_seconds=4, now_ms=now_ms, limit=1,
        )[0]
    finally:
        c2.close()

    blocker_ready = threading.Event()

    def _long_hold():
        bc = conn(db_path=db_path, store_dir=store_dir)
        try:
            bc.execute("BEGIN IMMEDIATE")
            blocker_ready.set()
            time.sleep(2.4)
            bc.execute("COMMIT")
        finally:
            bc.close()

    t_long = threading.Thread(target=_long_hold)
    t_long.start()
    proc_wc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    try:
        assert blocker_ready.wait(timeout=3.0)
        with LeaseHeartbeat(
            db_path=db_path,
            store_dir=store_dir,
            jobs=[job],
            worker_id="w_wc",
            lease_seconds=4,
            heartbeat_seconds=0.3,
            safety_margin_seconds=2,
            busy_retry_seconds=0.2,
        ) as hb:
            hb.register_process(proc_wc)
            deadline = time.monotonic() + 4.0
            while not hb.heartbeat_lost and time.monotonic() < deadline:
                time.sleep(0.05)
            assert hb.heartbeat_lost
            assert proc_wc.poll() is not None
    finally:
        t_long.join(timeout=4.0)
        terminate_process_group(proc_wc)


def test_b14_connection_open_retry_deadline_and_descendant_pgid_cleanup(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """B14: transient/persistent open failures retry to safety deadline and killpg signals descendants even after leader exits."""
    import consumer.heartbeat as chb

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = load_consumer_config().analysis_profile

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = int(time.time() * 1000)
        _seed_paper(c, "2612.50001", latest_version=1, now_ms=now0)
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.50001', 1, ?, 'PENDING', ?)",
                (prof, now0),
            )
        job = claim_jobs(
            c, current_profile=prof, worker_id="w_b14", run_id="r_b14",
            run_max_job_id=100, lease_seconds=6, now_ms=now0, limit=1,
        )[0]
    finally:
        c.close()

    # 1. Transient OperationalError on db_conn recovers inside safety deadline (both renew_once and _loop)
    real_db_conn = chb.db_conn
    calls = {"n": 0}

    def _transient_conn(*a, **kw):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise sqlite3.OperationalError("database is locked")
        return real_db_conn(*a, **kw)

    with monkeypatch.context() as mp:
        mp.setattr(chb, "db_conn", _transient_conn)
        hb_ok = LeaseHeartbeat(
            db_path=db_path,
            store_dir=store_dir,
            jobs=[job],
            worker_id="w_b14",
            lease_seconds=6,
            heartbeat_seconds=0.2,
            safety_margin_seconds=2,
            busy_retry_seconds=0.1,
        )
        assert hb_ok.renew_once() is True
        assert not hb_ok.heartbeat_lost
        assert calls["n"] == 3

        calls_loop = {"n": 0}

        def _transient_loop_conn(*a, **kw):
            calls_loop["n"] += 1
            if calls_loop["n"] <= 2:
                raise sqlite3.OperationalError("database is locked")
            return real_db_conn(*a, **kw)

        mp.setattr(chb, "db_conn", _transient_loop_conn)
        proc_alive = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"], start_new_session=True)
        try:
            with LeaseHeartbeat(
                db_path=db_path,
                store_dir=store_dir,
                jobs=[job],
                worker_id="w_b14",
                lease_seconds=6,
                heartbeat_seconds=0.2,
                safety_margin_seconds=2,
                busy_retry_seconds=0.1,
            ) as hb_loop_ok:
                hb_loop_ok.register_process(proc_alive)
                deadline = time.monotonic() + 2.0
                while hb_loop_ok.renew_count < 1 and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert hb_loop_ok.renew_count >= 1
                assert not hb_loop_ok.heartbeat_lost
                assert proc_alive.poll() is None
                hb_loop_ok.unregister_process(proc_alive)
                assert not hb_loop_ok._procs
        finally:
            terminate_process_group(proc_alive)

        # 2. Persistent OperationalError on db_conn exhausts short safety window, sets heartbeat_lost, and kills descendant after leader exit
        c_short = conn(db_path=db_path, store_dir=store_dir)
        try:
            now1 = int(time.time() * 1000)
            job.lease_until = now1 + 2500  # 2.5s lease - 2.0s margin = 500ms safety window
            with write_tx(c_short):
                c_short.execute("UPDATE analysis_jobs SET lease_until=? WHERE job_id=?", (job.lease_until, job.job_id))
        finally:
            c_short.close()

        def _always_locked(*a, **kw):
            raise sqlite3.OperationalError("database is locked")

        mp.setattr(chb, "db_conn", _always_locked)

        # Leader spawns sleeping descendant via spawn_session_process and IMMEDIATELY EXITS (proc.poll() is not None!)
        proc_leader, leader_pgid = spawn_session_process(
            [
                sys.executable,
                "-c",
                "import subprocess, sys; subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])",
            ],
        )
        assert leader_pgid == proc_leader.pid
        assert leader_pgid != os.getpgrp()
        # Wait until leader has exited while descendant remains alive in leader_pgid
        assert proc_leader.wait(timeout=3.0) == 0
        os.killpg(leader_pgid, 0)  # descendant is indeed alive!

        try:
            hb_fail = LeaseHeartbeat(
                db_path=db_path,
                store_dir=store_dir,
                jobs=[job],
                worker_id="w_b14",
                lease_seconds=3,
                heartbeat_seconds=0.2,
                safety_margin_seconds=2,
                busy_retry_seconds=0.1,
            )
            assert hb_fail.register_process(proc_leader, pgid=leader_pgid) == leader_pgid
            hb_fail.start()
            deadline = time.monotonic() + 3.0
            while not hb_fail.heartbeat_lost and time.monotonic() < deadline:
                time.sleep(0.05)
            hb_fail.stop(timeout=2.0)
            assert hb_fail.heartbeat_lost
            assert "connection" in (hb_fail.lost_reason or "").lower() or "safety" in (hb_fail.lost_reason or "").lower()
            # Descendant in leader_pgid MUST now be dead even though leader exited beforehand!
            for _ in range(20):
                try:
                    os.killpg(leader_pgid, 0)
                    time.sleep(0.05)
                except ProcessLookupError:
                    break
            with pytest.raises(ProcessLookupError):
                os.killpg(leader_pgid, 0)
        finally:
            terminate_process_group(proc_leader, pgid=leader_pgid)


def test_b16_same_group_child_guard_and_spawn_session_process(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """B16: spawn_session_process enforces isolated session; same-group children never killpg caller."""
    with pytest.raises(ValueError, match="preexec_fn"):
        spawn_session_process([sys.executable, "-c", "pass"], preexec_fn=lambda: None)
    with pytest.raises(ValueError, match="process_group"):
        spawn_session_process([sys.executable, "-c", "pass"], process_group=0)
    with pytest.raises(ValueError, match="start_new_session"):
        spawn_session_process([sys.executable, "-c", "pass"], start_new_session=False)

    # Run same-group child probe inside an isolated subprocess so any regression cannot SIGKILL pytest
    repo_root = Path(__file__).resolve().parent.parent
    probe_script = tmp_path / "b16_same_group_probe.py"
    probe_script.write_text(
        (
            "import json, os, subprocess, sys\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "from consumer.heartbeat import LeaseHeartbeat, terminate_process_group\n"
            "from consumer.queue import ClaimedJob\n"
            "os.setpgrp()\n"
            "job = ClaimedJob(1, '2612.00001', 1, 'p', 1, 3, 1, 9999999999999, 'w', 'r', 1)\n"
            "hb = LeaseHeartbeat(db_path=None, store_dir=None, jobs=[job], worker_id='w', lease_seconds=30, heartbeat_seconds=5, safety_margin_seconds=10)\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "assert os.getpgid(child.pid) == os.getpgrp()\n"
            "reg = hb.register_process(child)\n"
            "assert reg is None\n"
            "hb._trigger_loss('b16_test_loss')\n"
            "assert hb.heartbeat_lost is True\n"
            "assert child.poll() is not None\n"
            "child2 = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "terminate_process_group(child2)\n"
            "assert child2.poll() is not None\n"
            "# Explicit pgid=0 or negative pgid must never invoke os.killpg(0, ...)\n"
            "killpg_calls = []\n"
            "real_killpg = os.killpg\n"
            "os.killpg = lambda g, sig: killpg_calls.append((g, sig)) or real_killpg(g, sig)\n"
            "child3 = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)\n"
            "hb0 = LeaseHeartbeat(db_path=None, store_dir=None, jobs=[job], worker_id='w', lease_seconds=30, heartbeat_seconds=5, safety_margin_seconds=10)\n"
            "assert hb0.register_process(child3, pgid=0) is None\n"
            "assert hb0.register_process(child3, pgid=-5) is None\n"
            "hb0._trigger_loss('b16_zero_pgid')\n"
            "assert child3.poll() is not None\n"
            "child4 = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)\n"
            "terminate_process_group(child4, pgid=0)\n"
            "assert child4.poll() is not None\n"
            "# Reaped/exited child with pgid=None must fail closed on ProcessLookupError without killpg(pid)\n"
            "reaped = subprocess.Popen([sys.executable, '-c', 'pass'], start_new_session=True)\n"
            "reaped.wait(timeout=5)\n"
            "hb_reaped = LeaseHeartbeat(db_path=None, store_dir=None, jobs=[job], worker_id='w', lease_seconds=30, heartbeat_seconds=5, safety_margin_seconds=10)\n"
            "assert hb_reaped.register_process(reaped) is None\n"
            "hb_reaped._trigger_loss('b16_reaped')\n"
            "terminate_process_group(reaped)\n"
            "assert killpg_calls == [], f'unexpected os.killpg calls: {killpg_calls}'\n"
            "print(json.dumps({'survived': True, 'reason': hb.lost_reason, 'child_rc': child.returncode, 'child2_rc': child2.returncode, 'child3_rc': child3.returncode, 'child4_rc': child4.returncode, 'reaped_rc': reaped.returncode}))\n"
        ),
        encoding="utf-8",
    )
    res = subprocess.run(
        [sys.executable, str(probe_script)],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res.returncode == 0, f"B16 probe died or failed (rc={res.returncode}): {res.stderr}"
    payload = json.loads(res.stdout)
    assert payload["survived"] is True
    assert payload["reason"] == "b16_test_loss"
    assert payload["child_rc"] is not None and payload["child2_rc"] is not None
    assert payload["child3_rc"] is not None and payload["child4_rc"] is not None
    assert payload["reaped_rc"] == 0


def test_consumer_cli_exclusion_cooldown_session_gate_and_loss_discard(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """task7: python -m consumer.consumer --once lock exclusion, cooldown 0-claim, session guard, and loss discard."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = load_consumer_config().analysis_profile
    repo_root = Path(__file__).resolve().parent.parent

    codex_home = tmp_path / "codex_home"
    codex_home.mkdir()
    (codex_home / "auth.json").write_text('{"tokens": {"access_token": "dummy"}}', encoding="utf-8")
    (codex_home / "config.toml").write_text(
        'model = "gpt-6-luna"\n'
        'model_reasoning_effort = "max"\n'
        'model_provider = "openai_no_retry"\n\n'
        '[model_providers.openai_no_retry]\n'
        'name = "OpenAI Zero Retry"\n'
        'wire_api = "responses"\n'
        'requires_openai_auth = true\n'
        'request_max_retries = 0\n'
        'stream_max_retries = 0\n',
        encoding="utf-8",
    )
    fake_cli = tmp_path / "fake_codex"
    fake_cli.write_text("#!" + sys.executable + "\nimport sys; sys.exit(0)\n", encoding="utf-8")
    os.chmod(fake_cli, 0o755)

    env = os.environ.copy()
    env["ARXIV_STORE_DIR"] = str(store_dir)
    env["DATA_DIR"] = str(isolated_env["data_dir"])
    env["ASSETS_DIR"] = str(isolated_env["assets_dir"])
    env["RESEARCH_FOCUS_PATH"] = str(isolated_env["focus_file"])
    env["LLM_PROVIDER"] = "codex"
    env["CODEX_CLI_PATH"] = str(fake_cli)
    env["CODEX_HOME"] = str(codex_home)
    env["CODEX_MODEL"] = "gpt-6-luna"
    env["CODEX_REASONING_EFFORT"] = "max"
    env["LLM_CALL_TIMEOUT"] = "1800"

    # 0. B17: Bad model, deadline (>1800 / <=0), bare executable, or invalid CODEX_HOME rejects before claim even on empty queue
    for bad_key, bad_val in (
        ("CODEX_MODEL", "gpt-5-mini"),
        ("LLM_CALL_TIMEOUT", "1801"),
        ("LLM_CALL_TIMEOUT", "0"),
        ("CODEX_CLI_PATH", "codex"),
        ("CODEX_HOME", "relative_codex_home"),
        ("CODEX_MODEL_PROVIDER", "openai"),
    ):
        bad_env = dict(env)
        bad_env[bad_key] = bad_val
        p_bad_cfg = subprocess.run(
            [sys.executable, "-m", "consumer.consumer", "--once", "--db-path", str(db_path), "--store-dir", str(store_dir)],
            cwd=str(repo_root),
            env=bad_env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert p_bad_cfg.returncode == 2, f"{bad_key}={bad_val!r} should exit 2, got {p_bad_cfg.returncode}: {p_bad_cfg.stdout}"

    # 1. Idle CLI run exits 0 with valid JSON report
    p_idle = subprocess.run(
        [sys.executable, "-m", "consumer.consumer", "--once", "--db-path", str(db_path), "--store-dir", str(store_dir)],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_idle.returncode == 0, p_idle.stderr
    assert "RuntimeWarning" not in p_idle.stderr
    assert json.loads(p_idle.stdout)["status"] == "idle"

    # 2. Two-process Consumer exclusion: Process 1 runs consumer.lock via run_consumer_once while Process 2 invokes CLI --once
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = int(time.time() * 1000)
        _seed_paper(c, "2612.60001", latest_version=1, now_ms=now0)
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.60001', 1, ?, 'PENDING', ?)",
                (prof, now0),
            )
    finally:
        c.close()

    p1_in_runner = threading.Event()
    p1_release = threading.Event()
    p1_reports = []

    def _p1_slow_runner(jobs, hb):
        p1_in_runner.set()
        assert p1_release.wait(timeout=10.0)
        return []

    t_p1 = threading.Thread(
        target=lambda: p1_reports.append(
            run_consumer_once(db_path=db_path, store_dir=store_dir, runner=_p1_slow_runner)
        )
    )
    t_p1.start()
    try:
        assert p1_in_runner.wait(timeout=5.0)
        p_busy = subprocess.run(
            [sys.executable, "-m", "consumer.consumer", "--once", "--db-path", str(db_path), "--store-dir", str(store_dir)],
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert p_busy.returncode == 0, p_busy.stderr
        rep_busy = json.loads(p_busy.stdout)
        assert rep_busy["status"] == "skipped_busy"
        assert rep_busy["claimed"] == 0
    finally:
        p1_release.set()
        t_p1.join(timeout=10.0)
    assert p1_reports and p1_reports[0].claimed == 1

    # Reset job back to PENDING for cooldown & loss checks
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='PENDING', attempt_count=0, worker_id=NULL, lease_until=NULL, last_attempt_run_id=NULL, next_retry_at=NULL WHERE arxiv_id='2612.60001'")
            c.execute("DELETE FROM llm_attempts")
    finally:
        c.close()

    # 3. Cooldown rejection (both quota_resume_at and rate_limit_until) via CLI produces zero claims and zero attempts
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
            c.execute("UPDATE consumer_state SET quota_resume_at=? WHERE id=1", (int(time.time() * 1000) + 600_000,))
    finally:
        c.close()

    p_cd = subprocess.run(
        [sys.executable, "-m", "consumer.consumer", "--once", "--db-path", str(db_path), "--store-dir", str(store_dir)],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_cd.returncode == 0, p_cd.stderr
    rep_cd = json.loads(p_cd.stdout)
    assert rep_cd["status"] == "paused_quota"
    assert rep_cd["claimed"] == 0

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=? WHERE id=1", (int(time.time() * 1000) + 600_000,))
    finally:
        c.close()

    p_rl = subprocess.run(
        [sys.executable, "-m", "consumer.consumer", "--once", "--db-path", str(db_path), "--store-dir", str(store_dir)],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_rl.returncode == 0, p_rl.stderr
    rep_rl = json.loads(p_rl.stdout)
    assert rep_rl["status"] == "paused_rate_limit"
    assert rep_rl["claimed"] == 0

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.60001'").fetchone()[:] == ("PENDING", 0)
        assert c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
        # Structural check: claim_jobs_in_session refuses an inactive session
        inactive_sess = ConsumerAccountSession(c, store_dir=store_dir)
        with pytest.raises(ConsumerRuntimeError, match="ConsumerAccountSession"):
            claim_jobs_in_session(
                c, session=inactive_sess, current_profile=prof, worker_id="wx",
                run_id="rx", run_max_job_id=100, lease_seconds=30, now_ms=now0, limit=1,
            )
        # Clear cooldown for the heartbeat-loss discard check
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL WHERE id=1")
    finally:
        c.close()

    # 4. End-to-end run_consumer_once() discards output with zero writes on heartbeat_lost
    cfg_short = load_consumer_config(
        focus_path=isolated_env["focus_file"],
        job_lease_seconds=4,
        lease_heartbeat_seconds=1,
        heartbeat_safety_margin_seconds=2,
        heartbeat_busy_retry_seconds=0.2,
    )
    blocker_done = threading.Event()

    def _runner_that_loses_lease(jobs, hb: LeaseHeartbeat):
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"], start_new_session=True)
        hb.register_process(proc)
        bc = conn(db_path=db_path, store_dir=store_dir)
        try:
            bc.execute("BEGIN IMMEDIATE")
            time.sleep(2.4)  # past 2s safety window -> heartbeat kills proc and sets heartbeat_lost
            bc.execute("COMMIT")
        finally:
            bc.close()
            blocker_done.set()
            proc.wait(timeout=3.0)
            hb.unregister_process(proc)
        # Even if caller attempts to return a valid success output, runner MUST discard it!
        return [
            JobSuccessOutput(
                job_id=jobs[0].job_id,
                input_hash="ih_discard",
                prompt_version="p1",
                decision="INCLUDE",
                relevance=9,
                payload_json='{"tldr":"must_be_discarded"}',
            )
        ]

    rep_lost = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_short,
        runner=_runner_that_loses_lease,
    )
    assert blocker_done.is_set()
    assert rep_lost.status == "heartbeat_lost"
    assert rep_lost.batches_lost == 1
    assert rep_lost.jobs_succeeded == 0

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.60001'").fetchone()[0] == "PROCESSING"
        assert c.execute("SELECT COUNT(*) FROM analysis_results").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
        assert c.execute("SELECT outcome, consumed_at FROM llm_attempts").fetchone()[:] == (None, None)
    finally:
        c.close()


def test_prescribed_real_clock_heartbeat_timings_and_caller_discard(
    isolated_env: dict[str, Path],
) -> None:
    """Prescribed real-clock acceptance: 40/5/10 survives 12s+20s holds over 60s; 30/5/10 kills at 20s on 25s hold."""
    # Case A: 40/5/10 with mixed lease_tokens (1, 2, 3), 60s subprocess surviving 12s + 20s SQLITE_BUSY holds
    db_a = isolated_env["store_dir"] / "prescribed_a.sqlite3"
    dir_a = isolated_env["store_dir"] / "prescribed_a"
    dir_a.mkdir(parents=True, exist_ok=True)
    db_a = dir_a / "store.sqlite3"
    initialize_database(db_path=db_a, store_dir=dir_a)

    cfg_a = load_consumer_config(
        focus_path=isolated_env["focus_file"],
        job_lease_seconds=40,
        lease_heartbeat_seconds=5,
        heartbeat_safety_margin_seconds=10,
        heartbeat_busy_retry_seconds=2.0,
    )
    c_a = conn(db_path=db_a, store_dir=dir_a)
    try:
        now0 = int(time.time() * 1000)
        for idx, tok in enumerate((0, 1, 2), start=1):
            _seed_paper(c_a, f"2612.7000{idx}", latest_version=1, now_ms=now0)
            with write_tx(c_a):
                c_a.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, attempt_count, lease_token, created_at) "
                    "VALUES (?, 1, ?, 'PENDING', ?, ?, ?)",
                    (f"2612.7000{idx}", cfg_a.analysis_profile, tok, tok, now0 + idx),
                )
    finally:
        c_a.close()

    renew_counts: list[int] = []

    def _runner_60s_survival(jobs, hb: LeaseHeartbeat):
        assert [j.lease_token for j in jobs] == [1, 2, 3]
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60.2)"], start_new_session=True)
        hb.register_process(proc)
        try:
            # First 12s SQLITE_BUSY hold starting at +1s
            time.sleep(1.0)
            bc1 = conn(db_path=db_a, store_dir=dir_a)
            try:
                bc1.execute("BEGIN IMMEDIATE")
                time.sleep(12.0)
                bc1.execute("COMMIT")
            finally:
                bc1.close()

            # Allow renewal recovery, then 20s SQLITE_BUSY hold starting around +20s
            time.sleep(7.0)
            bc2 = conn(db_path=db_a, store_dir=dir_a)
            try:
                bc2.execute("BEGIN IMMEDIATE")
                time.sleep(20.0)
                bc2.execute("COMMIT")
            finally:
                bc2.close()

            rc = proc.wait(timeout=35.0)
            assert rc == 0
            assert not hb.heartbeat_lost
            renew_counts.append(hb.renew_count)
        finally:
            hb.unregister_process(proc)
            terminate_process_group(proc)

        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.job_id}",
                prompt_version="p1",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"survived 60s"}',
            )
            for j in jobs
        ]

    rep_a = run_consumer_once(
        db_path=db_a,
        store_dir=dir_a,
        config=cfg_a,
        runner=_runner_60s_survival,
    )
    assert rep_a.status == "completed"
    assert rep_a.jobs_succeeded == 3
    assert renew_counts and renew_counts[0] >= 6

    # Case B: 30/5/10 with a 25s SQLITE_BUSY hold -> kills subprocess at ~20.0s with no lease changes & caller discards
    dir_b = isolated_env["store_dir"] / "prescribed_b"
    dir_b.mkdir(parents=True, exist_ok=True)
    db_b = dir_b / "store.sqlite3"
    initialize_database(db_path=db_b, store_dir=dir_b)

    cfg_b = load_consumer_config(
        focus_path=isolated_env["focus_file"],
        job_lease_seconds=30,
        lease_heartbeat_seconds=5,
        heartbeat_safety_margin_seconds=10,
        heartbeat_busy_retry_seconds=2.0,
    )
    c_b = conn(db_path=db_b, store_dir=dir_b)
    try:
        now_b = int(time.time() * 1000)
        _seed_paper(c_b, "2612.80001", latest_version=1, now_ms=now_b)
        with write_tx(c_b):
            c_b.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.80001', 1, ?, 'PENDING', ?)",
                (cfg_b.analysis_profile, now_b),
            )
    finally:
        c_b.close()

    lease_snapshot_before: list[int] = []
    kill_elapsed: list[float] = []

    def _runner_25s_hold_loss(jobs, hb: LeaseHeartbeat):
        c_snap = conn(db_path=db_b, store_dir=dir_b)
        try:
            lease_snapshot_before.append(
                int(c_snap.execute("SELECT lease_until FROM analysis_jobs WHERE job_id=?", (jobs[0].job_id,)).fetchone()[0])
            )
        finally:
            c_snap.close()

        t_start = time.monotonic()
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        hb.register_process(proc)

        blocker_ready = threading.Event()

        def _hold_25s() -> None:
            bc = conn(db_path=db_b, store_dir=dir_b)
            try:
                bc.execute("BEGIN IMMEDIATE")
                blocker_ready.set()
                time.sleep(25.0)
                bc.execute("COMMIT")
            finally:
                bc.close()

        t_blocker = threading.Thread(target=_hold_25s)
        t_blocker.start()
        try:
            assert blocker_ready.wait(timeout=3.0)
            proc.wait(timeout=30.0)
            kill_elapsed.append(time.monotonic() - t_start)
        finally:
            t_blocker.join(timeout=30.0)
            hb.unregister_process(proc)
            terminate_process_group(proc)

        # Caller attempts to return valid output, which MUST be discarded due to heartbeat_lost!
        return [
            JobSuccessOutput(
                job_id=jobs[0].job_id,
                input_hash="ih_discard_b",
                prompt_version="p1",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"discarded"}',
            )
        ]

    rep_b = run_consumer_once(
        db_path=db_b,
        store_dir=dir_b,
        config=cfg_b,
        runner=_runner_25s_hold_loss,
    )
    assert rep_b.status == "heartbeat_lost"
    assert rep_b.jobs_succeeded == 0
    assert kill_elapsed and 18.0 <= kill_elapsed[0] <= 22.5
    c_b2 = conn(db_path=db_b, store_dir=dir_b)
    try:
        row_b = c_b2.execute("SELECT status, lease_until FROM analysis_jobs WHERE arxiv_id='2612.80001'").fetchone()
        assert row_b["status"] == "PROCESSING"
        assert int(row_b["lease_until"]) == lease_snapshot_before[0]
        assert c_b2.execute("SELECT COUNT(*) FROM analysis_results").fetchone()[0] == 0
        assert c_b2.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
        assert c_b2.execute("SELECT outcome, consumed_at FROM llm_attempts").fetchone()[:] == (None, None)
    finally:
        c_b2.close()


def test_b26_journal_contention_launch_gate_zero_spawns_and_zero_charges(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B26: Journal write contention or pre-spawn deadline loss blocks launch with 0 charges; post-journal crash still charges."""
    import consumer.consumer as cc
    import consumer.heartbeat as chb

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(
        focus_path=isolated_env["focus_file"],
        job_lease_seconds=4,
        lease_heartbeat_seconds=1,
        heartbeat_safety_margin_seconds=2,
        heartbeat_busy_retry_seconds=0.2,
    )

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now0 = int(time.time() * 1000)
        _seed_paper(c, "2612.88001", latest_version=1, now_ms=now0)
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.88001', 1, ?, 'PENDING', ?)",
                (cfg.analysis_profile, now0),
            )
    finally:
        c.close()

    # Case 1: Hold SQLite BEGIN IMMEDIATE for 4.15s AFTER synchronous renew_once() and BEFORE record_consumer_attempts()
    orig_renew_once = chb.LeaseHeartbeat.renew_once
    lock_held = {"done": False}
    runner_calls: list[int] = []

    def _renew_then_415s_hold(self: LeaseHeartbeat) -> bool:
        ok = orig_renew_once(self)
        if ok and not lock_held["done"]:
            lock_held["done"] = True
            ready = threading.Event()

            def _writer() -> None:
                bc = conn(db_path=db_path, store_dir=store_dir)
                try:
                    bc.execute("BEGIN IMMEDIATE")
                    ready.set()
                    time.sleep(4.15)
                    bc.execute("COMMIT")
                finally:
                    bc.close()

            threading.Thread(target=_writer, daemon=True).start()
            assert ready.wait(timeout=3.0)
        return ok

    with monkeypatch.context() as mp:
        mp.setattr(chb.LeaseHeartbeat, "renew_once", _renew_then_415s_hold)
        rep1 = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=cfg,
            runner=lambda jobs, _hb: runner_calls.append(len(jobs)) or [],
        )

    assert rep1.status == "heartbeat_lost"
    assert runner_calls == []
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j = c.execute(
            "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.88001'"
        ).fetchone()
        assert (j["status"], j["attempt_count"]) == ("PENDING", 0)
        assert c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
    finally:
        c.close()

    # Case 2: Journal committed, then default Codex driver sees expired safety gate right before spawn -> 0 CLI spawns, 0 charges
    codex_home = tmp_path / "b26_codex_home"
    codex_home.mkdir()
    (codex_home / "auth.json").write_text('{"tokens": {"access_token": "dummy"}}', encoding="utf-8")
    (codex_home / "config.toml").write_text(
        'model = "gpt-6-luna"\nmodel_reasoning_effort = "max"\nmodel_provider = "openai_no_retry"\n\n'
        '[model_providers.openai_no_retry]\nname = "OpenAI Zero Retry"\n'
        'wire_api = "responses"\nrequires_openai_auth = true\n'
        'request_max_retries = 0\nstream_max_retries = 0\n',
        encoding="utf-8",
    )
    spawn_marker = tmp_path / "b26_spawned.txt"
    fake_cli = tmp_path / "b26_fake_codex"
    fake_cli.write_text(
        f"#!{sys.executable}\nfrom pathlib import Path\nPath({str(spawn_marker)!r}).write_text('SPAWNED')\n",
        encoding="utf-8",
    )
    os.chmod(fake_cli, 0o755)
    with monkeypatch.context() as mp:
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")
        mp.setenv("LLM_CALL_TIMEOUT", "10")

        orig_record = cc.record_consumer_attempts
        orig_check = chb.LeaseHeartbeat.check_safety_deadline
        journal_done = {"v": False}

        def _record_then_stall(*args, **kwargs):
            res = orig_record(*args, **kwargs)
            journal_done["v"] = True
            return res

        def _stall_check(self: LeaseHeartbeat, *, trigger_loss: bool = True) -> bool:
            if journal_done["v"]:
                if trigger_loss:
                    self.mark_lost("Stalled past safety deadline right before spawn")
                return False
            return orig_check(self, trigger_loss=trigger_loss)

        mp.setattr(cc, "record_consumer_attempts", _record_then_stall)
        mp.setattr(chb.LeaseHeartbeat, "check_safety_deadline", _stall_check)

        rep2 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)

    assert rep2.status == "heartbeat_lost"
    assert not spawn_marker.exists()
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2 = c.execute(
            "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.88001'"
        ).fetchone()
        assert (j2["status"], j2["attempt_count"]) == ("PENDING", 0)
        att_rows = c.execute(
            "SELECT outcome, consumed_at FROM llm_attempts ORDER BY attempt_id"
        ).fetchall()
        assert len(att_rows) == 1
        assert att_rows[0]["outcome"] == "aborted_before_launch"
        assert att_rows[0]["consumed_at"] is not None

        # Case 3: Contrast with unexplained post-journal crash (open outcome IS NULL row remains) -> charges 1 attempt on expiry recovery
        with write_tx(c):
            now_c = int(time.time() * 1000)
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=1, worker_id='w_dead', lease_token=9, lease_until=? "
                "WHERE arxiv_id='2612.88001'",
                (now_c - 100,),
            )
            jid = c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.88001'").fetchone()[0]
            c.execute(
                """INSERT INTO llm_attempts (
                    batch_id, source, job_id, arxiv_id, version, analysis_profile,
                    run_id, worker_id, lease_token, started_at
                ) VALUES ('b_dead', 'consumer', ?, '2612.88001', 1, ?, 'r_dead', 'w_dead', 9, ?)""",
                (jid, cfg.analysis_profile, now_c - 5000),
            )
        st_rec = prepare_consumer_startup(c, current_profile=cfg.analysis_profile, now_ms=now_c + 10)
        assert st_rec.recovered_leases == 1
        j3 = c.execute(
            "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.88001'"
        ).fetchone()
        assert (j3["status"], j3["attempt_count"]) == ("RETRY_WAIT", 1)

        # Case 4: Real journal commits, then a 19s SQLite write lock during driver setup stalls past 2s safety window
        # and past 15s busy_timeout -> real run_codex_exec pre-spawn gate fires; contended abort retries and succeeds!
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute(
                "UPDATE analysis_jobs SET status='PENDING', attempt_count=0, worker_id=NULL, lease_until=NULL, next_retry_at=NULL "
                "WHERE arxiv_id='2612.88001'"
            )
    finally:
        c.close()

    import ai.llm as allm

    orig_env_fn = allm._build_explicit_codex_env
    hold_started = threading.Event()
    writer_done = threading.Event()
    writer_triggered = {"v": False}

    def _contend_during_driver_setup(cfg_arg):
        env_out = orig_env_fn(cfg_arg)
        if not writer_triggered["v"]:
            writer_triggered["v"] = True

            def _hold_19s() -> None:
                bc = conn(db_path=db_path, store_dir=store_dir)
                try:
                    bc.execute("BEGIN IMMEDIATE")
                    hold_started.set()
                    time.sleep(19.0)
                    bc.execute("COMMIT")
                finally:
                    bc.close()
                    writer_done.set()

            threading.Thread(target=_hold_19s, daemon=True).start()
            assert hold_started.wait(timeout=3.0)
            time.sleep(2.3)  # Exceeds 2s safety window on 4s/1s/2s lease before spawn gate!
        return env_out

    spawn_marker.unlink(missing_ok=True)
    with monkeypatch.context() as mp:
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")
        mp.setenv("LLM_CALL_TIMEOUT", "10")
        mp.setattr(allm, "_build_explicit_codex_env", _contend_during_driver_setup)

        rep4 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)
    assert writer_done.wait(timeout=25.0)
    assert rep4.status == "heartbeat_lost"
    assert not spawn_marker.exists()

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j4 = c.execute(
            "SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id='2612.88001'"
        ).fetchone()
        assert (j4["status"], j4["attempt_count"], j4["error_class"]) == ("PENDING", 0, "heartbeat_lost")
        att4 = c.execute("SELECT outcome, consumed_at FROM llm_attempts").fetchall()
        assert len(att4) == 1
        assert att4[0]["outcome"] == "aborted_before_launch"
        assert att4[0]["consumed_at"] is not None

        # Case 5: Real 65s SQLite write-lock hold outlasts the 60s abort retry budget AT max_attempts.
        # run_codex_exec gate blocks launch -> durable proof persists -> 60s abort retry raises database is locked
        # -> restart recovery replays proof before ordinary expiry, avoiding FAILED and completing cleanly next run.
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute(
                "UPDATE analysis_jobs SET status='RETRY_WAIT', attempt_count=2, max_attempts=3, "
                "worker_id=NULL, lease_until=NULL, next_retry_at=NULL WHERE arxiv_id='2612.88001'"
            )
    finally:
        c.close()

    hold65_started = threading.Event()
    hold65_done = threading.Event()
    triggered65 = {"v": False}

    def _contend_65s(cfg_arg):
        env_out = orig_env_fn(cfg_arg)
        if not triggered65["v"]:
            triggered65["v"] = True

            def _hold_65s() -> None:
                bc = conn(db_path=db_path, store_dir=store_dir)
                try:
                    bc.execute("BEGIN IMMEDIATE")
                    hold65_started.set()
                    time.sleep(65.0)
                    bc.execute("COMMIT")
                finally:
                    bc.close()
                    hold65_done.set()

            threading.Thread(target=_hold_65s, daemon=True).start()
            assert hold65_started.wait(timeout=3.0)
            time.sleep(2.3)  # Exceeds 2s safety window on 4s/1s/2s lease before spawn gate!
        return env_out

    spawn_marker.unlink(missing_ok=True)
    with monkeypatch.context() as mp:
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")
        mp.setenv("LLM_CALL_TIMEOUT", "10")
        mp.setattr(allm, "_build_explicit_codex_env", _contend_65s)

        with pytest.raises(sqlite3.OperationalError, match="locked"):
            run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)
    assert not spawn_marker.exists()
    # Durable pre-launch abort proof must still be present while writer was holding the lock!
    proof_files = list((store_dir / "pre_launch_aborts").glob("*.json"))
    assert len(proof_files) == 1
    assert hold65_done.wait(timeout=15.0)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Before restart recovery, job is still PROCESSING at attempt_count=3 (== max_attempts) with open attempt
        j5_pre = c.execute(
            "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.88001'"
        ).fetchone()
        assert (j5_pre["status"], j5_pre["attempt_count"]) == ("PROCESSING", 3)
        st5 = prepare_consumer_startup(
            c,
            current_profile=cfg.analysis_profile,
            now_ms=int(time.time() * 1000) + 10_000,
            store_dir=store_dir,
        )
        assert st5.recovered_leases >= 1
        j5_post = c.execute(
            "SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id='2612.88001'"
        ).fetchone()
        assert (j5_post["status"], j5_post["attempt_count"], j5_post["error_class"]) == (
            "PENDING",
            2,
            "heartbeat_lost",
        )
        att5 = c.execute("SELECT outcome, consumed_at FROM llm_attempts").fetchall()
        assert len(att5) == 1
        assert att5[0]["outcome"] == "aborted_before_launch"
        assert att5[0]["consumed_at"] is not None
        assert list((store_dir / "pre_launch_aborts").glob("*.json")) == []
    finally:
        c.close()

    # Subsequent run still has 1 remaining attempt (< max_attempts=3) and succeeds!
    rep5_ok = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=lambda js, _hb: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash="ih5",
                prompt_version=cfg.prompt_version,
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok","motivation":"ok","method":"ok","result":"ok","conclusion":"ok"}',
            )
            for j in js
        ],
    )
    assert rep5_ok.jobs_succeeded == 1


def test_b27_apply_once_and_review_expired_only_exclusion(
    isolated_env: dict[str, Path],
) -> None:
    """B27: Apply account state at most once across expired_only recovery + live finalizer and exclude live api_review."""
    from consumer.queue import finalize_account_error, persist_attempt_outcome
    from storage.locks import file_lock

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now_ms = int(time.time() * 1000)
        for i in range(1, 5):
            aid = f"2612.8900{i}"
            _seed_paper(c, aid, latest_version=1, now_ms=now_ms)
            with write_tx(c):
                c.execute(
                    """INSERT INTO analysis_jobs (
                        arxiv_id, version, analysis_profile, status, attempt_count,
                        worker_id, lease_token, lease_until, created_at
                    ) VALUES (?, 1, ?, 'PROCESSING', 1, ?, ?, ?, ?)""",
                    (
                        aid,
                        cfg.analysis_profile,
                        f"w_{i}",
                        1,
                        (now_ms - 50 if i != 4 else now_ms + 60_000),
                        now_ms + i,
                    ),
                )

        def _claim_obj(idx: int, lease_u: int) -> ClaimedJob:
            jid = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8900{idx}",)).fetchone()[0])
            return ClaimedJob(
                job_id=jid, arxiv_id=f"2612.8900{idx}", version=1,
                analysis_profile=cfg.analysis_profile, attempt_count=1, max_attempts=3,
                lease_token=1, lease_until=lease_u, worker_id=f"w_{idx}", run_id="r_b27", created_at=now_ms + idx,
            )

        j1 = _claim_obj(1, now_ms - 50)
        j2 = _claim_obj(2, now_ms - 50)
        amap1 = record_consumer_attempts(c, jobs=[j1, j2], batch_id="b27_1", now_ms=now_ms - 100)
        persist_attempt_outcome(
            c, [amap1[j1.job_id], amap1[j2.job_id]], error_class="service_unavailable",
            retry_at=now_ms + 60_000, now_ms=now_ms, connectivity_proved=True,
        )
        # Seed baseline seq=3 as in probe
        with write_tx(c):
            c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
            c.execute("UPDATE consumer_state SET external_schedule_seq=3 WHERE id=1")

        # 1. expired_only=True consumes b27_1 (seq 3->4), then late finalize_account_error does NOT apply state twice!
        assert recover_pending_account_outcomes(c, now_ms=now_ms, expired_only=True) == 2
        assert c.execute("SELECT external_schedule_seq FROM consumer_state WHERE id=1").fetchone()[0] == 4

        finalize_account_error(
            c,
            error_class="service_unavailable",
            last_error="late finalizer",
            jobs=[j1, j2],
            attempt_ids=[amap1[j1.job_id], amap1[j2.job_id]],
            retry_at=now_ms + 60_000,
            now_ms=now_ms + 10,
        )
        assert c.execute("SELECT external_schedule_seq FROM consumer_state WHERE id=1").fetchone()[0] == 4

        # 2. Subset eligibility: j3 expired, j4 live. expired_only=True consumes j3 (seq 4->5, streak 0->1);
        #    subsequent full recovery consumes j4 WITHOUT incrementing seq or streak again!
        j3 = _claim_obj(3, now_ms - 50)
        j4 = _claim_obj(4, now_ms + 60_000)
        amap2 = record_consumer_attempts(c, jobs=[j3], batch_id="b27_2", now_ms=now_ms - 100)
        sib_ids: list[int] = []
        persist_attempt_outcome(
            c, [amap2[j3.job_id]], error_class="network_pre_send",
            retry_at=now_ms + 60_000, now_ms=now_ms, uncalled_siblings=[j4], sibling_ids_out=sib_ids,
            connectivity_proved=False,
        )
        assert recover_pending_account_outcomes(c, now_ms=now_ms, expired_only=True) == 1
        assert c.execute("SELECT external_schedule_seq FROM consumer_state WHERE id=1").fetchone()[0] == 5
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "1"

        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=now_ms + 5, expired_only=False) == 1
        assert c.execute("SELECT external_schedule_seq FROM consumer_state WHERE id=1").fetchone()[0] == 5
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "1"
        assert c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.89004'").fetchone()[:] == ("RETRY_WAIT", 0)

        # 3. expired_only=True ignores active api_review while consuming stale/replaced api_review
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u1', '2612.89001', 'normal', 'zh-CN', 'req_live', ?, ?)""",
                (now_ms, now_ms + 120_000),
            )
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, finished_at, outcome, error_class, retry_at, outcome_at
                   ) VALUES
                   ('rev_live', 'api_review', NULL, '2612.89001', 1, 'review', 'req_live', 'req_live', NULL, ?, ?, 'quota_exhausted', 'quota_exhausted', ?, ?),
                   ('rev_stale', 'api_review', NULL, '2612.89001', 1, 'review', 'req_stale', 'req_stale', NULL, ?, ?, 'rate_limited', 'rate_limited', ?, ?)""",
                (now_ms, now_ms, now_ms + 18_600_000, now_ms, now_ms - 5000, now_ms - 5000, now_ms + 900_000, now_ms - 5000),
            )
        assert recover_pending_account_outcomes(c, now_ms=now_ms, expired_only=True) == 1
        assert c.execute("SELECT consumed_at IS NULL FROM llm_attempts WHERE batch_id='rev_live'").fetchone()[0] == 1
        assert c.execute("SELECT consumed_at IS NOT NULL FROM llm_attempts WHERE batch_id='rev_stale'").fetchone()[0] == 1

        # 4. B27 call-order preservation across older Review replay vs newer 86,400s rate_limited deadline:
        #    (a) Newer committed via helper: older stale Review recovery consumes row WITHOUT lowering rate_limit_until/next_run_at/bumping seq
        t_base = now_ms + 500_000
        with write_tx(c):
            c.execute("UPDATE llm_attempts SET consumed_at=? WHERE consumed_at IS NULL", (t_base,))
            c.execute("UPDATE consumer_state SET quota_exhausted_at=NULL, quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=NULL, external_schedule_seq=1, updated_at=? WHERE id=1", (t_base,))
            c.execute("DELETE FROM schema_meta WHERE key IN ('consumer_account_watermarks', 'consumer_account_call_seq', 'consumer_suspected_quota_probe')")
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at
                   ) VALUES
                   ('rev_old_900', 'api_review', NULL, '2612.89001', 1, 'review', 'req_old_900', 'req_old_900', NULL, ?),
                   ('rev_new_24h', 'api_review', NULL, '2612.89001', 1, 'review', 'req_new_24h', 'req_new_24h', NULL, ?)""",
                (t_base, t_base + 100),
            )
        old_aid = int(c.execute("SELECT attempt_id FROM llm_attempts WHERE batch_id='rev_old_900'").fetchone()[0])
        new_aid = int(c.execute("SELECT attempt_id FROM llm_attempts WHERE batch_id='rev_new_24h'").fetchone()[0])
        persist_attempt_outcome(c, [old_aid], error_class="rate_limited", retry_at=t_base + 900_000, now_ms=t_base)
        persist_attempt_outcome(c, [new_aid], error_class="rate_limited", retry_at=t_base + 86_400_000, now_ms=t_base + 1000)
        finalize_account_error(
            c,
            error_class="rate_limited",
            last_error="newer 24h rate limit",
            jobs=(),
            attempt_ids=[new_aid],
            retry_at=t_base + 86_400_000,
            now_ms=t_base + 1000,
            schedule_source="api_review",
        )
        # Note: external_schedule_seq is now 2, rate_limit_until == next_run_at == t_base + 86_400_000
        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=t_base + 2000, expired_only=False) == 1
        st_b27 = c.execute(
            "SELECT rate_limit_until, next_run_at, external_schedule_seq FROM consumer_state WHERE id=1"
        ).fetchone()
        assert (st_b27["rate_limit_until"], st_b27["next_run_at"], st_b27["external_schedule_seq"]) == (
            t_base + 86_400_000,
            t_base + 86_400_000,
            2,
        )
        assert c.execute("SELECT consumed_at IS NOT NULL FROM llm_attempts WHERE attempt_id=?", (old_aid,)).fetchone()[0] == 1

        # (b) Recovery-first vs live-first when older recovers first and newer recovers second: newer MUST win!
        t_pair = t_base + 100_000
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=NULL, updated_at=? WHERE id=1", (t_pair,))
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at
                   ) VALUES
                   ('rev_first', 'api_review', NULL, '2612.89001', 1, 'review', 'req_1', 'req_1', NULL, ?),
                   ('rev_second', 'api_review', NULL, '2612.89001', 1, 'review', 'req_2', 'req_2', NULL, ?)""",
                (t_pair, t_pair + 10),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u2', '2612.89002', 'normal', 'en', 'req_2', ?, ?)""",
                (t_pair, t_pair + 120_000),
            )
        a_1 = int(c.execute("SELECT attempt_id FROM llm_attempts WHERE batch_id='rev_first'").fetchone()[0])
        a_2 = int(c.execute("SELECT attempt_id FROM llm_attempts WHERE batch_id='rev_second'").fetchone()[0])
        persist_attempt_outcome(c, [a_1], error_class="rate_limited", retry_at=t_pair + 900_000, now_ms=t_pair + 10)
        persist_attempt_outcome(c, [a_2], error_class="rate_limited", retry_at=t_pair + 86_400_000, now_ms=t_pair + 20)
        # expired_only=True recovers rev_first (req_1 has no live inflight) while keeping rev_second (req_2 live)
        assert recover_pending_account_outcomes(c, now_ms=t_pair + 30, expired_only=True) == 1
        assert c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()[0] == t_pair + 900_000
        # Later when rev_second recovers, newer call_seq/outcome wins -> 86_400_000!
        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=t_pair + 40, expired_only=False) == 1
        assert c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()[0] == t_pair + 86_400_000
    finally:
        c.close()


def test_b26_commit_phase_abort_proof_replay_at_max_attempts(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B26: COMMIT failure during abort preserves proof, refunds claim at max_attempts on fresh replay, and unlinks post-commit."""
    from contextlib import contextmanager
    import consumer.queue as cq
    from consumer.queue import abort_unlaunched_attempts_and_release_jobs

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = int(time.time() * 1000)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper(c, "2612.88101", latest_version=1, now_ms=now_ms)
        _seed_paper(c, "2612.88102", latest_version=1, now_ms=now_ms)
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, created_at
                   ) VALUES
                   ('2612.88101', 1, ?, 'PROCESSING', 3, 3, 'w_b26', 1, ?, ?),
                   ('2612.88102', 1, ?, 'PROCESSING', 3, 3, 'w_crash', 1, ?, ?)""",
                (
                    cfg.analysis_profile, now_ms - 50, now_ms,
                    cfg.analysis_profile, now_ms - 50, now_ms + 1,
                ),
            )
            j1_id = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.88101'").fetchone()[0])
            j2_id = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.88102'").fetchone()[0])

        cj1 = ClaimedJob(
            job_id=j1_id, arxiv_id="2612.88101", version=1,
            analysis_profile=cfg.analysis_profile, attempt_count=3, max_attempts=3,
            lease_token=1, lease_until=now_ms - 50, worker_id="w_b26", run_id="r_b26", created_at=now_ms,
        )
        amap1 = record_consumer_attempts(c, jobs=[cj1], batch_id="b26_commit_fail", now_ms=now_ms - 500)
        # Seed unexplained crash attempt for 2612.88102 (no abort proof written)
        cj2 = ClaimedJob(
            job_id=j2_id, arxiv_id="2612.88102", version=1,
            analysis_profile=cfg.analysis_profile, attempt_count=3, max_attempts=3,
            lease_token=1, lease_until=now_ms - 50, worker_id="w_crash", run_id="r_crash", created_at=now_ms + 1,
        )
        record_consumer_attempts(c, jobs=[cj2], batch_id="b26_crash_noproof", now_ms=now_ms - 500)

        orig_write_tx = cq.write_tx
        armed = {"fail_once": True}

        @contextmanager
        def _failing_commit_tx(conn_arg: sqlite3.Connection, **kw):
            with orig_write_tx(conn_arg, **kw):
                yield
                if armed["fail_once"]:
                    armed["fail_once"] = False
                    raise sqlite3.OperationalError("injected COMMIT failure")

        with monkeypatch.context() as mp:
            mp.setattr(cq, "write_tx", _failing_commit_tx)
            with pytest.raises(sqlite3.OperationalError, match="injected COMMIT failure"):
                abort_unlaunched_attempts_and_release_jobs(
                    c,
                    attempt_ids=[amap1[j1_id]],
                    jobs=[cj1],
                    error_class="heartbeat_lost",
                    reason="commit phase failure",
                    now_ms=now_ms,
                    store_dir=store_dir,
                    batch_id="b26_commit_fail",
                    attempt_map=amap1,
                )

        # Rolled-back DB retains PROCESSING at max_attempts=3 AND proof file stays intact on disk
        proofs = list((store_dir / "pre_launch_aborts").glob("*.json"))
        assert len(proofs) == 1
        j1_mid = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE job_id=?", (j1_id,)).fetchone()
        assert (j1_mid["status"], j1_mid["attempt_count"]) == ("PROCESSING", 3)
        att1_mid = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE batch_id='b26_commit_fail'").fetchone()
        assert (att1_mid["outcome"], att1_mid["consumed_at"]) == (None, None)
    finally:
        c.close()

    # Fresh connection replays durable proof ONCE -> refunds 3 -> 2 PENDING instead of dead-lettering,
    # unlinks proof post-commit, while unexplained crash without proof at max_attempts=3 dead-letters to FAILED.
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        st = prepare_consumer_startup(
            c2,
            current_profile=cfg.analysis_profile,
            now_ms=now_ms + 5000,
            store_dir=store_dir,
        )
        assert st.recovered_leases >= 2
        j1_post = c2.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE job_id=?", (j1_id,)).fetchone()
        j2_post = c2.execute("SELECT status, attempt_count FROM analysis_jobs WHERE job_id=?", (j2_id,)).fetchone()
        assert (j1_post["status"], j1_post["attempt_count"], j1_post["error_class"]) == ("PENDING", 2, "heartbeat_lost")
        assert (j2_post["status"], j2_post["attempt_count"]) == ("FAILED", 3)
        att1_post = c2.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE batch_id='b26_commit_fail'").fetchone()
        assert att1_post["outcome"] == "aborted_before_launch"
        assert att1_post["consumed_at"] is not None
        assert list((store_dir / "pre_launch_aborts").glob("*.json")) == []
    finally:
        c2.close()


def test_b27_suspected_quota_call_order_and_review_seq(
    isolated_env: dict[str, Path],
) -> None:
    """B27: Never rewrite suspected_quota -> rate_limited on replay; allocate Review call_seq pre-call and order state."""
    from consumer.queue import (
        persist_attempt_outcome,
        record_and_finalize_account_error,
        record_review_attempt,
    )
    from storage.locks import file_lock

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = int(time.time() * 1000)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for idx in (1, 2, 3):
            _seed_paper(c, f"2612.8910{idx}", latest_version=1, now_ms=now_ms)
            with write_tx(c):
                c.execute(
                    """INSERT INTO analysis_jobs (
                           arxiv_id, version, analysis_profile, status, attempt_count,
                           worker_id, lease_token, lease_until, created_at
                       ) VALUES (?, 1, ?, 'PROCESSING', 1, ?, 1, ?, ?)""",
                    (
                        f"2612.8910{idx}",
                        cfg.analysis_profile,
                        f"w_sq_{idx}",
                        now_ms + (60_000 if idx == 3 else -50),
                        now_ms + idx,
                    ),
                )

        def _cj(idx: int, lease_u: int) -> ClaimedJob:
            jid = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8910{idx}",)).fetchone()[0])
            return ClaimedJob(
                job_id=jid, arxiv_id=f"2612.8910{idx}", version=1,
                analysis_profile=cfg.analysis_profile, attempt_count=1, max_attempts=3,
                lease_token=1, lease_until=lease_u, worker_id=f"w_sq_{idx}", run_id=f"r_{idx}", created_at=now_ms + idx,
            )

        # Order A: allocate seq1 (older Consumer suspected_quota with uncalled live sibling j3) then seq2 (newer Review call)
        j1 = _cj(1, now_ms - 50)
        j3 = _cj(3, now_ms + 60_000)
        amap_old = record_consumer_attempts(c, jobs=[j1], batch_id="b_sq_old", now_ms=now_ms - 100)
        rev_new_aid = record_review_attempt(
            c, batch_id="rev_sq_new", arxiv_id="2612.89101", version=1, request_id="req_sq_new", now_ms=now_ms - 50
        )
        old_seq, new_seq = (
            int(c.execute("SELECT value FROM schema_meta WHERE key='batch_call_seq:b_sq_old'").fetchone()[0]),
            int(c.execute("SELECT value FROM schema_meta WHERE key='batch_call_seq:rev_sq_new'").fetchone()[0]),
        )
        assert new_seq > old_seq

        # Persist suspected_quota on older batch (with partial sibling j3 live) BEFORE finalization
        sib_ids: list[int] = []
        persist_attempt_outcome(
            c, [amap_old[j1.job_id]], error_class="suspected_quota", retry_at=now_ms + 60_000, now_ms=now_ms,
            uncalled_siblings=[j3], sibling_ids_out=sib_ids, connectivity_proved=False,
        )
        # Newer Review call completes first and imposes 24h rate_limited!
        record_and_finalize_account_error(
            c,
            error_class="rate_limited",
            last_error="newer 24h",
            attempt_ids=[rev_new_aid],
            batch_id="rev_sq_new",
            retry_after_raw=str(now_ms + 86_400_000 if False else 86400),
            connectivity_proved=True,
            now_ms=now_ms + 100,
            schedule_source="api_review",
        )
        # Older batch j1 recovers via expired_only=True (partially expired batch), then j3 under codex-account.lock
        assert recover_pending_account_outcomes(c, now_ms=now_ms + 200, expired_only=True) == 1
        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=now_ms + 300, expired_only=False) == 1

        # Persisted suspected_quota row must remain suspected_quota + +60s (never rewritten to rate_limited)
        for aid in [amap_old[j1.job_id]] + sib_ids:
            arow = c.execute(
                "SELECT outcome, error_class, retry_at FROM llm_attempts WHERE attempt_id=?", (aid,)
            ).fetchone()
            assert (arow["outcome"], arow["error_class"], arow["retry_at"]) == (
                "suspected_quota", "suspected_quota", now_ms + 60_000
            )
        # Newer rate_limit_until (+86,400s) stayed intact!
        st_a = c.execute("SELECT rate_limit_until, quota_resume_at, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert st_a["rate_limit_until"] == now_ms + 100 + 86_400_000
        assert st_a["next_run_at"] == now_ms + 100 + 86_400_000

        # Order B: older Review suspected_quota recovers first, newer Review rate_limited recovers second
        t1 = now_ms + 500_000
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=NULL, updated_at=? WHERE id=1", (t1,))
            c.execute("DELETE FROM schema_meta WHERE key = 'consumer_suspected_quota_probe'")
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u_b', '2612.89102', 'normal', 'en', 'req_b_new', ?, ?)""",
                (t1, t1 + 120_000),
            )
        r_old = record_review_attempt(c, batch_id="b_rev_sq_old", arxiv_id="2612.89102", version=1, request_id="req_b_old", now_ms=t1)
        r_new = record_review_attempt(c, batch_id="b_rev_sq_new", arxiv_id="2612.89102", version=1, request_id="req_b_new", now_ms=t1 + 10)
        persist_attempt_outcome(c, [r_old], error_class="suspected_quota", retry_at=t1 + 60_000, now_ms=t1 + 20)
        persist_attempt_outcome(c, [r_new], error_class="rate_limited", retry_at=t1 + 1_800_000, now_ms=t1 + 30)

        assert recover_pending_account_outcomes(c, now_ms=t1 + 40, expired_only=True) == 1
        assert c.execute("SELECT quota_resume_at FROM consumer_state WHERE id=1").fetchone()[0] == t1 + 60_000
        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=t1 + 50, expired_only=False) == 1
        st_b = c.execute("SELECT quota_resume_at, rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert st_b["rate_limit_until"] == t1 + 1_800_000
        r_old_row = c.execute("SELECT outcome, error_class, retry_at FROM llm_attempts WHERE attempt_id=?", (r_old,)).fetchone()
        assert (r_old_row["outcome"], r_old_row["error_class"], r_old_row["retry_at"]) == ("suspected_quota", "suspected_quota", t1 + 60_000)
    finally:
        c.close()
