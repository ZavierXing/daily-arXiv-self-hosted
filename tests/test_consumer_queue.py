"""Tests for Consumer queue state machine, recovery ordering, fencing, and lease heartbeat."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from consumer.config import ConsumerConfigError, load_consumer_config
from consumer.heartbeat import LeaseHeartbeat, renew_job_leases, terminate_process_group
from consumer.queue import (
    ClaimedJob,
    CompleteResult,
    claim_jobs,
    complete_job,
    fail_job,
    prepare_consumer_startup,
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
            # 3: PROCESSING + NULL lease on current profile & latest version -> RETRY_WAIT (attempt=1<3)
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00003', 1, ?, 'PROCESSING', 1, 'w_old', NULL, 4, 100)""",
                (cur_prof,),
            )
            # 4: PROCESSING + expired lease with attempt_count >= max_attempts on current latest -> FAILED
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, attempt_count, max_attempts, worker_id, lease_until, lease_token, created_at
                ) VALUES ('2612.00005', 1, ?, 'PROCESSING', 3, 3, 'w_old', ?, 5, 100)""",
                (cur_prof, now_ms - 10),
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

        monkeypatch.setattr(cq, name, _make_spy(name, orig))

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        prepare_consumer_startup(c, current_profile=prof, now_ms=100_000, run_id="r_ord")
    finally:
        c.close()
    monkeypatch.undo()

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
