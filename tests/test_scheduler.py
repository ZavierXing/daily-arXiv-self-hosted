"""Tests for unified Consumer scheduler, external_schedule_seq, and max_runtime_seconds."""

from __future__ import annotations

import logging
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Sequence

import pytest

from ai.llm import CodexError
from consumer.config import ConsumerConfigError, load_consumer_config
from consumer.consumer import ClaimedJob, JobSuccessOutput, run_consumer_once
from consumer.queue import record_and_finalize_account_error, record_review_attempt
from consumer.scheduler import main as scheduler_main
from consumer.scheduler import reconcile_consumer_schedule
from storage.db import conn, write_tx
from storage.locks import file_lock, is_lock_held
from storage.migrate import initialize_database


def _seed_pending_papers(db_path: Path, store_dir: Path, profile: str, arxiv_ids: Sequence[str], now_ms: int) -> None:
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for idx, aid in enumerate(arxiv_ids):
                ts = now_ms + idx
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', ?, ?, ?, ?)""",
                    (aid, ts, ts, ts, ts, f"https://arxiv.org/abs/{aid}", f"https://arxiv.org/pdf/{aid}", ts, ts),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, ?, ?, '["A"]', ?, 'arxiv_api', ?, ?, ?)""",
                    (aid, f"Title {aid}", f"Abstract {aid}", f"hash_{aid}_1", ts, ts, ts),
                )
                c.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                    "VALUES (?, 1, ?, 'PENDING', ?)",
                    (aid, profile, ts),
                )
    finally:
        c.close()


def test_ac6_external_schedule_seq_interleave_across_lock_reacquire(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Consumer captures baseline_ext_seq once at start, performs Consumer self-write after external Review unlock and before Batch 2 lock acquire, and preserves API 60s schedule."""
    import consumer.consumer as cmod

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    profile = cfg.analysis_profile
    t0 = 1_765_600_000_000
    _seed_pending_papers(db_path, store_dir, profile, ["2612.60001", "2612.60002"], t0)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO consumer_state (id, external_schedule_seq, updated_at) VALUES (1, 5, ?) "
                "ON CONFLICT(id) DO UPDATE SET external_schedule_seq = 5, updated_at = ?",
                (t0, t0),
            )
    finally:
        c.close()

    cfg_batch1 = type(cfg)(
        **{**cfg.__dict__, "llm_batch_size": 1}
    )

    batches_seen: list[str] = []
    batch1_released = threading.Event()
    external_writer_done = threading.Event()
    consumer_self_write_done = {"v": False}
    external_errors: list[Exception] = []

    def _external_review_writer() -> None:
        assert batch1_released.wait(timeout=5.0)
        assert not is_lock_held("codex-account")
        try:
            with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
                c_api = conn(db_path=db_path, store_dir=store_dir)
                try:
                    rev_aid = record_review_attempt(
                        c_api,
                        batch_id="rev_api_su",
                        arxiv_id="2612.60001",
                        version=1,
                        request_id="req_api_su",
                        now_ms=t0 + 500,
                    )
                    record_and_finalize_account_error(
                        c_api,
                        error_class="service_unavailable",
                        last_error="api 503",
                        attempt_ids=[rev_aid],
                        batch_id="rev_api_su",
                        now_ms=t0 + 1000,
                        schedule_source="api_review",
                    )
                finally:
                    c_api.close()
        except Exception as exc:
            external_errors.append(exc)
        finally:
            external_writer_done.set()

    writer_thread = threading.Thread(target=_external_review_writer, daemon=True)
    writer_thread.start()

    orig_codex_session = cmod.codex_session
    session_calls = {"n": 0}

    def _gated_codex_session(c_arg: Any, *args: Any, **kwargs: Any) -> Any:
        session_calls["n"] += 1
        if session_calls["n"] == 2:
            # Batch 1 exited codex_session() and released codex-account.lock.
            # Let external Review writer take the lock and commit, then perform Consumer self-write before Batch 2 enters.
            batch1_released.set()
            assert external_writer_done.wait(timeout=5.0)
            with write_tx(c_arg):
                c_arg.execute(
                    "UPDATE consumer_state SET updated_at = ? WHERE id = 1",
                    (t0 + 1500,),
                )
            consumer_self_write_done["v"] = True
        return orig_codex_session(c_arg, *args, **kwargs)

    monkeypatch.setattr(cmod, "codex_session", _gated_codex_session)

    def _interleaved_runner(jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
        aid = jobs[0].arxiv_id
        batches_seen.append(aid)
        if len(batches_seen) == 2:
            assert external_writer_done.is_set()
            assert consumer_self_write_done["v"]
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version=cfg.prompt_version,
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
            for j in jobs
        ]

    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_batch1,
        runner=_interleaved_runner,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: t0 + 2000,
    )
    writer_thread.join(timeout=5.0)
    assert not external_errors
    assert external_writer_done.is_set()
    assert consumer_self_write_done["v"]
    assert rep.status == "completed"
    assert batches_seen == ["2612.60001", "2612.60002"]

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st = c.execute(
            "SELECT next_run_at, external_schedule_seq FROM consumer_state WHERE id = 1"
        ).fetchone()
        assert st["external_schedule_seq"] == 6
        assert st["next_run_at"] == t0 + 1000 + 60_000
    finally:
        c.close()

    # Reconcile programs systemd-run timer within +-2s matching preserved 60s schedule
    cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        cmds.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "show"] and "ActiveState" in cmd and "NextElapseUSecMonotonic" not in cmd:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
        if cmd[:3] == ["systemctl", "--user", "show"] and "NextElapseUSecMonotonic" in cmd:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    res = reconcile_consumer_schedule(
        db_path=db_path,
        store_dir=store_dir,
        now_ms_fn=lambda: t0 + 2000,
        mono_ns_fn=lambda: 1_000_000_000_000,
        run_cmd=_fake_run,
    )
    assert res.ok and res.action == "scheduled_timer"
    assert res.delta_ms == 59_000
    assert any(c_args[0] == "systemd-run" and "--on-active=59000ms" in c_args for c_args in cmds)


def test_ac6_empty_queue_with_and_without_cooldown(
    isolated_env: dict[str, Path],
) -> None:
    """Empty queue without cooldown advances to now + QUOTA_COOLDOWN; active cooldown preserves MAX."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = 1_765_610_000_000

    # 1. Empty queue, no cooldown -> advances to now + 18_600_000 (5h10m default QUOTA_COOLDOWN)
    rep_idle = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=lambda _js, _hb: [],
        now_ms_fn=lambda: now_ms,
    )
    assert rep_idle.status == "idle"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st1 = c.execute("SELECT next_run_at FROM consumer_state WHERE id = 1").fetchone()[0]
        assert st1 == now_ms + 18_600_000

        # 2. Empty queue WITH active cooldown > 5h10m -> preserves active cooldown
        long_cd = now_ms + 25_000_000
        with write_tx(c):
            c.execute(
                "UPDATE consumer_state SET quota_resume_at = ?, next_run_at = ? WHERE id = 1",
                (long_cd, long_cd),
            )
    finally:
        c.close()

    rep_cd = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=lambda _js, _hb: [],
        now_ms_fn=lambda: now_ms + 1000,
    )
    assert rep_cd.status == "paused_quota"
    assert rep_cd.cooldown_resume_at == long_cd
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st2 = c.execute("SELECT next_run_at FROM consumer_state WHERE id = 1").fetchone()[0]
        assert st2 == long_cd
    finally:
        c.close()


def test_ac6_reconcile_states_tolerance_noblock_and_failure(
    isolated_env: dict[str, Path],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify activating/reloading skip, +-2s NextElapseUSecMonotonic tolerance, --no-block delta=0, and systemd-run failure handling."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    now_ms = 1_765_620_000_000
    mono_ns = 500_000_000_000  # 500_000_000 us

    # 1. next_run_at IS NULL -> noop_none
    res0 = reconcile_consumer_schedule(db_path=db_path, store_dir=store_dir, run_cmd=lambda *a, **k: pytest.fail("no cmd"))
    assert res0.ok and res0.action == "noop_none"

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO consumer_state (id, next_run_at, updated_at) VALUES (1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET next_run_at = ?, updated_at = ?",
                (now_ms + 120_000, now_ms, now_ms + 120_000, now_ms),
            )
    finally:
        c.close()

    # 2. ActiveState in (active, activating, reloading) skips systemd-run
    for state in ("active", "activating", "reloading"):
        cmds: list[list[str]] = []

        def _state_cmd(cmd: list[str], s=state, **_kw: Any) -> subprocess.CompletedProcess[str]:
            cmds.append(list(cmd))
            return subprocess.CompletedProcess(cmd, 0, f"{s}\n", "")

        res_act = reconcile_consumer_schedule(
            db_path=db_path, store_dir=store_dir, now_ms_fn=lambda: now_ms, run_cmd=_state_cmd
        )
        assert res_act.ok and res_act.action == "noop_consumer_active"
        assert len(cmds) == 1

    # 3. Within +-2s NextElapseUSecMonotonic tolerance skips systemd-run; >2s replaces timer
    target_us = (mono_ns // 1000) + 120_000 * 1000
    within_cmds: list[list[str]] = []

    def _within_tol(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        within_cmds.append(list(cmd))
        if "NextElapseUSecMonotonic" in cmd:
            return subprocess.CompletedProcess(cmd, 0, f"active\n{target_us + 1_500_000}\n", "")
        return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")

    res_tol = reconcile_consumer_schedule(
        db_path=db_path, store_dir=store_dir, now_ms_fn=lambda: now_ms, mono_ns_fn=lambda: mono_ns, run_cmd=_within_tol
    )
    assert res_tol.ok and res_tol.action == "noop_within_tolerance"
    assert not any(c_args[0] == "systemd-run" for c_args in within_cmds)

    # Real systemd outputs NextElapseUSecMonotonic as a timespan BEFORE ActiveState
    real_fmt_cmds: list[list[str]] = []
    # target_us = 620_000_000 us (620s = 10min 20s); 10min 21.000000s is 621_000_000 us (within +-2s)
    def _real_systemd_timespan(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        real_fmt_cmds.append(list(cmd))
        if "NextElapseUSecMonotonic" in cmd:
            return subprocess.CompletedProcess(cmd, 0, "10min 21.000000s\nactive\n", "")
        return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")

    res_real_fmt = reconcile_consumer_schedule(
        db_path=db_path, store_dir=store_dir, now_ms_fn=lambda: now_ms, mono_ns_fn=lambda: mono_ns, run_cmd=_real_systemd_timespan
    )
    assert res_real_fmt.ok and res_real_fmt.action == "noop_within_tolerance"

    rep_cmds: list[list[str]] = []

    def _outside_tol(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        rep_cmds.append(list(cmd))
        if "NextElapseUSecMonotonic" in cmd:
            return subprocess.CompletedProcess(cmd, 0, f"active\n{target_us + 5_000_000}\n", "")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    res_rep = reconcile_consumer_schedule(
        db_path=db_path, store_dir=store_dir, now_ms_fn=lambda: now_ms, mono_ns_fn=lambda: mono_ns, run_cmd=_outside_tol
    )
    assert res_rep.ok and res_rep.action == "scheduled_timer"
    assert ["systemctl", "--user", "stop", "arxiv-consumer-resume.timer"] in rep_cmds
    assert ["systemctl", "--user", "reset-failed", "arxiv-consumer-resume.service"] in rep_cmds
    sd_run = next(c_args for c_args in rep_cmds if c_args[0] == "systemd-run")
    assert "--timer-property=AccuracySec=1s" in sd_run
    assert "--no-block" in sd_run

    # 4. Failure on systemd-run logs warning and leaves consumer_state.next_run_at untouched
    def _fail_sd_run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        if cmd[0] == "systemd-run":
            return subprocess.CompletedProcess(cmd, 1, "", "systemd-run failed")
        if "NextElapseUSecMonotonic" in cmd:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n\n", "")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    with caplog.at_level(logging.WARNING):
        res_err = reconcile_consumer_schedule(
            db_path=db_path, store_dir=store_dir, now_ms_fn=lambda: now_ms, mono_ns_fn=lambda: mono_ns, run_cmd=_fail_sd_run
        )
    assert not res_err.ok and res_err.action == "error"
    assert any("resume_schedule_failed" in rec.message for rec in caplog.records)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id = 1").fetchone()[0] == now_ms + 120_000
        # 5. delta == 0 executes systemctl start --no-block arxiv-consumer.service
        with write_tx(c):
            c.execute("UPDATE consumer_state SET next_run_at = ? WHERE id = 1", (now_ms - 100,))
    finally:
        c.close()

    due_cmds: list[list[str]] = []

    def _due_cmd(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        due_cmds.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    res_due = reconcile_consumer_schedule(
        db_path=db_path, store_dir=store_dir, now_ms_fn=lambda: now_ms, run_cmd=_due_cmd
    )
    assert res_due.ok and res_due.action == "started_now" and res_due.delta_ms == 0
    assert ["systemctl", "--user", "start", "--no-block", "arxiv-consumer.service"] in due_cmds

    # CLI entrypoint smoke check (reconcile returns 0 on noop_none)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET next_run_at = NULL WHERE id = 1")
    finally:
        c.close()
    assert scheduler_main(["reconcile", "--db-path", str(db_path), "--store-dir", str(store_dir)]) == 0


def test_ac6_ten_concurrent_reconcile_runs(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """10 concurrent reconciles serialize cleanly; an in-lock +600s DB commit converges subsequent waiting holders to --on-active=600000ms."""
    from contextlib import contextmanager
    import consumer.scheduler as sched_mod

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    now_ms = 1_765_630_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO consumer_state (id, next_run_at, updated_at) VALUES (1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET next_run_at = ?, updated_at = ?",
                (now_ms + 300_000, now_ms, now_ms + 300_000, now_ms),
            )
    finally:
        c.close()

    barrier = threading.Barrier(10)
    mu = threading.Lock()
    wait_cond = threading.Condition()
    wait_state = {"waiting_for_lock": 0, "first_entered": False, "db_updated": False}
    active = {"n": 0, "max": 0, "programmed": 0, "last_on_active": None}
    orig_sched_file_lock = sched_mod.file_lock

    @contextmanager
    def _tracking_file_lock(name: str, **kw: Any):
        with wait_cond:
            wait_state["waiting_for_lock"] += 1
            wait_cond.notify_all()
        with orig_sched_file_lock(name, **kw) as fl:
            with wait_cond:
                wait_state["waiting_for_lock"] -= 1
                wait_state["first_entered"] = True
                wait_cond.notify_all()
            yield fl

    monkeypatch.setattr(sched_mod, "file_lock", _tracking_file_lock)

    def _serialized_cmd(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        with mu:
            active["n"] += 1
            active["max"] = max(active["max"], active["n"])
        try:
            if "NextElapseUSecMonotonic" in cmd:
                if active["last_on_active"] is not None:
                    delta_us = int(active["last_on_active"].removeprefix("--on-active=").removesuffix("ms")) * 1000
                    return subprocess.CompletedProcess(cmd, 0, f"active\n{800_000_000_000 + delta_us}\n", "")
                return subprocess.CompletedProcess(cmd, 0, "inactive\n\n", "")
            if cmd[:3] == ["systemctl", "--user", "show"]:
                return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
            if cmd[0] == "systemd-run":
                with mu:
                    active["programmed"] += 1
                    active["last_on_active"] = next(a for a in cmd if a.startswith("--on-active="))
                # While first holder still holds consumer-scheduler.lock and the 9 siblings wait on it,
                # commit a changed next_run_at (+600s) so subsequent holders re-read DB and reprogram.
                if not wait_state["db_updated"]:
                    with wait_cond:
                        assert wait_cond.wait_for(
                            lambda: wait_state["waiting_for_lock"] >= 9, timeout=5.0
                        )
                    c_upd = conn(db_path=db_path, store_dir=store_dir)
                    try:
                        with write_tx(c_upd):
                            c_upd.execute(
                                "UPDATE consumer_state SET next_run_at = ?, updated_at = ? WHERE id = 1",
                                (now_ms + 600_000, now_ms + 100),
                            )
                    finally:
                        c_upd.close()
                    wait_state["db_updated"] = True
            return subprocess.CompletedProcess(cmd, 0, "", "")
        finally:
            with mu:
                active["n"] -= 1

    def _worker(_idx: int):
        barrier.wait(timeout=10.0)
        return reconcile_consumer_schedule(
            db_path=db_path,
            store_dir=store_dir,
            now_ms_fn=lambda: now_ms,
            mono_ns_fn=lambda: 800_000_000_000_000,
            run_cmd=_serialized_cmd,
        )

    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(_worker, range(10)))

    assert all(r.ok for r in results)
    assert wait_state["db_updated"] is True
    assert active["max"] == 1
    assert active["programmed"] == 2
    assert active["last_on_active"] == "--on-active=600000ms"


def test_ac6_max_runtime_seconds_outer_and_split_boundaries(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Validate CONSUMER_MAX_RUNTIME_SECONDS config and outer + split-subbatch stopping without charging siblings."""
    monkeypatch.setenv("CONSUMER_MAX_RUNTIME_SECONDS", "0")
    assert load_consumer_config(focus_path=isolated_env["focus_file"]).max_runtime_seconds is None
    for bad in ("-1", "-5", "abc"):
        monkeypatch.setenv("CONSUMER_MAX_RUNTIME_SECONDS", bad)
        with pytest.raises(ConsumerConfigError):
            load_consumer_config(focus_path=isolated_env["focus_file"])
    monkeypatch.setenv("CONSUMER_MAX_RUNTIME_SECONDS", "15")
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    assert cfg.max_runtime_seconds == 15
    monkeypatch.delenv("CONSUMER_MAX_RUNTIME_SECONDS", raising=False)

    # Case A: Outer batch boundary stops after Batch 1 when runtime budget expires
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    profile = cfg.analysis_profile
    initialize_database(db_path=db_path, store_dir=store_dir)
    now_ms = 1_765_640_000_000
    _seed_pending_papers(db_path, store_dir, profile, ["2612.60101", "2612.60102"], now_ms)

    cfg_outer = type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1, "max_runtime_seconds": 10})
    mono_val = {"t": 100.0}

    def _outer_runner(jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
        mono_val["t"] += 12.0  # exceeds 10s budget during Batch 1
        return [
            JobSuccessOutput(
                job_id=jobs[0].job_id,
                input_hash="ih_o",
                prompt_version=cfg.prompt_version,
                decision="INCLUDE",
                relevance=7,
                payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
        ]

    rep_outer = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_outer,
        runner=_outer_runner,
        now_ms_fn=lambda: now_ms,
        now_mono_fn=lambda: mono_val["t"],
    )
    assert rep_outer.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_outer = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.60102'").fetchone()
        assert (j2_outer["status"], j2_outer["attempt_count"]) == ("PENDING", 0)
        # Capped exit must NOT spin-loop at delta=0; schedules 5h10m baseline instead
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == now_ms + 18_600_000
    finally:
        c.close()

    # Case B: Split sub-batch boundary releases uncalled right half uncharged when budget expires after left half
    _seed_pending_papers(db_path, store_dir, profile, ["2612.60201", "2612.60202"], now_ms + 10)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='SUCCEEDED' WHERE arxiv_id='2612.60102'")
    finally:
        c.close()

    cfg_split = type(cfg)(**{**cfg.__dict__, "llm_batch_size": 2, "max_runtime_seconds": 10})
    split_mono = {"t": 200.0}
    seen_split: list[list[str]] = []

    def _split_runner(jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
        seen_split.append([j.arxiv_id for j in jobs])
        if len(jobs) == 2:
            raise CodexError("batch too big", error_class="batch_context_limit", account_level=False, connectivity_proved=True)
        split_mono["t"] += 12.0  # expires during first split child
        return [
            JobSuccessOutput(
                job_id=jobs[0].job_id,
                input_hash="ih_s",
                prompt_version=cfg.prompt_version,
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
        ]

    rep_split = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_split,
        runner=_split_runner,
        now_ms_fn=lambda: now_ms + 20,
        now_mono_fn=lambda: split_mono["t"],
    )
    assert seen_split == [["2612.60201", "2612.60202"], ["2612.60201"]]
    assert rep_split.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        right_row = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.60202'").fetchone()
        assert (right_row["status"], right_row["attempt_count"]) == ("PENDING", 0)
    finally:
        c.close()


def test_due_trigger_probes_cooldown_preservation_and_short_retry(
    isolated_env: dict[str, Path],
) -> None:
    """Due next_run_at never pulls +60s probe/backoff to delta=0; short cooldowns & RETRY_WAIT survive exit."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    profile = cfg.analysis_profile
    t_prev = 1_765_650_000_000
    t_due = t_prev + 18_600_000  # 5h10m later: previous trigger is now DUE

    _seed_pending_papers(db_path, store_dir, profile, ["2612.60301", "2612.60302"], t_due)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO consumer_state (id, last_run_finished_at, next_run_at, updated_at) VALUES (1, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET last_run_finished_at = ?, next_run_at = ?, updated_at = ?",
                (t_prev, t_due, t_prev, t_prev, t_due, t_prev),
            )
    finally:
        c.close()

    # 1. Triggered at t_due + 500ms while next_run_at == t_due (already due) -> suspected_quota schedules +60s, NOT t_due!
    def _suspected_runner(_jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
        raise CodexError("Temporary limit reached", error_class="suspected_quota", account_level=True, connectivity_proved=True)

    rep_sq = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=_suspected_runner,
        now_ms_fn=lambda: t_due + 500,
    )
    assert rep_sq.status == "account_error_suspected_quota"
    assert rep_sq.cooldown_resume_at == t_due + 60_500

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st_sq = c.execute("SELECT next_run_at, quota_resume_at FROM consumer_state WHERE id=1").fetchone()
        assert (st_sq["next_run_at"], st_sq["quota_resume_at"]) == (t_due + 60_500, t_due + 60_500)
    finally:
        c.close()

    # 2. Early re-trigger at t_due + 10_000ms during suspected_quota probe preserves +60s probe (does NOT expand to 5h10m!)
    rep_sq_early = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=lambda _j, _h: [],
        now_ms_fn=lambda: t_due + 10_000,
    )
    assert rep_sq_early.status == "paused_quota"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == t_due + 60_500
        # 3. Active rate_limited (15min) triggered early must preserve rate_limit_until instead of 5h10m!
        r_until = t_due + 900_000
        with write_tx(c):
            c.execute("DELETE FROM schema_meta WHERE key = 'consumer_suspected_quota_probe'")
            c.execute(
                "UPDATE consumer_state SET quota_exhausted_at=NULL, quota_resume_at=NULL, rate_limit_until=?, next_run_at=? WHERE id=1",
                (r_until, r_until),
            )
    finally:
        c.close()

    rep_rl_early = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=lambda _j, _h: [],
        now_ms_fn=lambda: t_due + 20_000,
    )
    assert rep_rl_early.status == "paused_rate_limit"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == t_due + 900_000
        # 4. Due next_run_at with network_pre_send schedules +60s backoff, NOT immediate restart;
        #    and normal exit with earliest RETRY_WAIT schedules earliest_due < 5h10m;
        #    and MAX_PAPERS_PER_TRIGGER=1 with remaining PENDING advances to 5h10m without delta=0 spin.
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=?, updated_at=? WHERE id=1", (t_due, t_prev))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL, attempt_count=0")
    finally:
        c.close()

    def _presend_runner(_jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
        raise CodexError("connect error", error_class="network_pre_send", account_level=True, pre_send=True, connectivity_proved=False)

    rep_ps = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg,
        runner=_presend_runner,
        now_ms_fn=lambda: t_due + 30_000,
    )
    assert rep_ps.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == t_due + 30_000 + 60_000
        # Short RETRY_WAIT (next_retry_at = t_due + 150_000) beats 5h10m baseline on normal exit
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='RETRY_WAIT', next_retry_at=? WHERE arxiv_id='2612.60301'", (t_due + 150_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.60302'")
    finally:
        c.close()

    cfg_cap1 = type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1, "max_papers_per_trigger": 1})
    rep_cap1 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_cap1,
        runner=lambda js, _h: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash="ih_c",
                prompt_version=cfg.prompt_version,
                decision="INCLUDE",
                relevance=7,
                payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
            for j in js
        ],
        now_ms_fn=lambda: t_due + 100_000,
    )
    assert rep_cap1.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # 2612.60301 is in RETRY_WAIT at t_due + 150_000 (< 5h10m), so next_run_at == t_due + 150_000
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == t_due + 150_000
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL")
    finally:
        c.close()

    # With only PENDING remaining and MAX_PAPERS_PER_TRIGGER=1, next_run_at advances to 5h10m (no spin)
    rep_cap2 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_cap1,
        runner=lambda js, _h: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash="ih_c2",
                prompt_version=cfg.prompt_version,
                decision="INCLUDE",
                relevance=7,
                payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
            for j in js
        ],
        now_ms_fn=lambda: t_due + 200_000,
    )
    assert rep_cap2.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == t_due + 200_000 + 18_600_000
    finally:
        c.close()


def test_b31_codex_busy_preserves_60s_delay_over_overdue_and_short_retries(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B31: codex_busy enforces +60s account-lock backoff even with overdue or <60s RETRY_WAIT (initial and split), while honoring active cooldowns."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    profile = cfg.analysis_profile
    now_ms = 1_765_660_000_000
    _seed_pending_papers(db_path, store_dir, profile, ["2612.61001", "2612.61002", "2612.61003"], now_ms)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            # Overdue RETRY_WAIT (next_retry_at < now_ms)
            c.execute(
                "UPDATE analysis_jobs SET status='RETRY_WAIT', next_retry_at=? WHERE arxiv_id='2612.61001'",
                (now_ms - 5_000,),
            )
    finally:
        c.close()

    spawns: list[list[str]] = []

    def _run_with_held_account_lock(retry_ts: int) -> None:
        held = threading.Event()
        rel = threading.Event()

        def _holder() -> None:
            with file_lock("codex-account", store_dir=store_dir):
                held.set()
                rel.wait(timeout=10.0)

        t = threading.Thread(target=_holder, daemon=True)
        t.start()
        assert held.wait(timeout=5.0)
        try:
            rep = run_consumer_once(
                db_path=db_path,
                store_dir=store_dir,
                config=cfg,
                runner=lambda js, _h: spawns.append([j.arxiv_id for j in js]) or [],
                account_lock_timeout=0.05,
                now_ms_fn=lambda: retry_ts,
            )
            assert rep.status == "codex_busy"
        finally:
            rel.set()
            t.join(timeout=5.0)

    # 1. Overdue retry at initial claim -> +60s, 0 launches, 0 attempt charges
    _run_with_held_account_lock(now_ms)
    assert spawns == []
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == now_ms + 60_000
        assert c.execute("SELECT SUM(attempt_count) FROM analysis_jobs").fetchone()[0] == 0
        # 2. Retry due within <60s (now_ms + 10s) at initial claim -> still +60s!
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.61001'", (now_ms + 10_000,))
    finally:
        c.close()

    _run_with_held_account_lock(now_ms)
    assert spawns == []
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == now_ms + 60_000
        # 3. Post-split codex_busy while overdue RETRY_WAIT exists: B1 succeeds, then lock busy before B2
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='RETRY_WAIT', next_retry_at=? WHERE arxiv_id='2612.61001'", (now_ms - 5_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id IN ('2612.61002', '2612.61003')")
    finally:
        c.close()

    split_calls: list[list[str]] = []
    b2_lock_acquired = threading.Event()
    b2_lock_rel = threading.Event()
    import consumer.consumer as cmod
    orig_drain = cmod.drain_dirty_from_db

    def _contend_during_b1_drain(*a: Any, **kw: Any) -> Any:
        res = orig_drain(*a, **kw)
        if len(split_calls) == 2 and not b2_lock_acquired.is_set():
            def _b2_contender() -> None:
                with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
                    b2_lock_acquired.set()
                    b2_lock_rel.wait(timeout=10.0)
            threading.Thread(target=_b2_contender, daemon=True).start()
            assert b2_lock_acquired.wait(timeout=5.0)
        return res

    with monkeypatch.context() as mp:
        mp.setattr(cmod, "drain_dirty_from_db", _contend_during_b1_drain)

        def _split_then_busy(jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
            split_calls.append([j.arxiv_id for j in jobs])
            if len(jobs) == 3:
                raise CodexError("split 3->1+2", error_class="batch_context_limit", account_level=False)
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash="ih_b1",
                    prompt_version=cfg.prompt_version,
                    decision="INCLUDE",
                    relevance=8,
                    payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
                )
                for j in jobs
            ]

        try:
            rep_sp = run_consumer_once(
                db_path=db_path,
                store_dir=store_dir,
                config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3}),
                runner=_split_then_busy,
                account_lock_timeout=0.05,
                now_ms_fn=lambda: now_ms + 100,
            )
        finally:
            b2_lock_rel.set()

    assert rep_sp.status == "codex_busy"
    assert len(split_calls) == 2  # split (3) + B1 (1), B2 never launched
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == now_ms + 100 + 60_000
        # Uncalled B2 siblings released uncharged
        for aid in ("2612.61002", "2612.61003"):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (aid,)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("PENDING", 0)
    finally:
        c.close()


def test_b32_scheduler_clock_recomputation_and_command_timeouts(
    isolated_env: dict[str, Path],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """B32: Slow lookups/teardowns recompute remaining delta_ms (or immediate start at 0), and hung commands time out and release lock."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t0 = 1_765_670_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO consumer_state (id, next_run_at, updated_at) VALUES (1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET next_run_at = ?, updated_at = ?",
                (t0 + 60_000, t0, t0 + 60_000, t0),
            )
    finally:
        c.close()

    # 1. Inject 3s on timer lookup + 3s on stop/reset -> systemd-run must receive --on-active=54000ms (not 60000ms)!
    sim_clock = {"ms": t0, "ns": 100_000_000_000}
    recorded_cmds: list[tuple[list[str], float | None]] = []

    def _slow_lookup_and_teardown(cmd: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
        recorded_cmds.append((list(cmd), kw.get("timeout")))
        if "NextElapseUSecMonotonic" in cmd:
            sim_clock["ms"] += 3000
            sim_clock["ns"] += 3_000_000_000
            return subprocess.CompletedProcess(cmd, 0, "inactive\n\n", "")
        if cmd[:3] == ["systemctl", "--user", "stop"]:
            sim_clock["ms"] += 3000
            sim_clock["ns"] += 3_000_000_000
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    res_slow = reconcile_consumer_schedule(
        db_path=db_path,
        store_dir=store_dir,
        command_budget_seconds=10.0,
        now_ms_fn=lambda: sim_clock["ms"],
        mono_ns_fn=lambda: sim_clock["ns"],
        run_cmd=_slow_lookup_and_teardown,
    )
    assert res_slow.ok and res_slow.action == "scheduled_timer"
    assert res_slow.delta_ms == 54_000
    assert all(t is not None and t > 0 for _, t in recorded_cmds)
    sd_cmd = next(c_args for c_args, _ in recorded_cmds if c_args[0] == "systemd-run")
    assert "--on-active=54000ms" in sd_cmd

    # 2. If lookup/teardown crosses deadline (>= 60s), falls back to immediate --no-block start instead of systemd-run
    sim_clock2 = {"ms": t0, "ns": 200_000_000_000}
    due_cmds: list[list[str]] = []

    def _overdue_teardown(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        due_cmds.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "stop"]:
            sim_clock2["ms"] += 61_000
            sim_clock2["ns"] += 61_000_000_000
        if "NextElapseUSecMonotonic" in cmd:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n\n", "")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, "inactive\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    res_due = reconcile_consumer_schedule(
        db_path=db_path,
        store_dir=store_dir,
        command_budget_seconds=100.0,
        now_ms_fn=lambda: sim_clock2["ms"],
        mono_ns_fn=lambda: sim_clock2["ns"],
        run_cmd=_overdue_teardown,
    )
    assert res_due.ok and res_due.action == "started_now" and res_due.delta_ms == 0
    assert ["systemctl", "--user", "start", "--no-block", "arxiv-consumer.service"] in due_cmds
    assert not any(c_args[0] == "systemd-run" for c_args in due_cmds)

    # 3. Hung subprocess hits timeout inside shared budget, releases consumer-scheduler.lock, logs warning, and leaves next_run_at untouched
    def _hung_cmd(cmd: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(cmd, kw.get("timeout", 0.2))

    with caplog.at_level(logging.WARNING):
        res_hung = reconcile_consumer_schedule(
            db_path=db_path,
            store_dir=store_dir,
            command_budget_seconds=0.2,
            now_ms_fn=lambda: t0,
            run_cmd=_hung_cmd,
        )
    assert not res_hung.ok and res_hung.action == "error"
    assert any("resume_schedule_failed" in rec.message for rec in caplog.records)
    assert not is_lock_held("consumer-scheduler")
    with file_lock("consumer-scheduler", store_dir=store_dir, blocking=False):
        pass
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()[0] == t0 + 60_000
    finally:
        c.close()


def test_b33_runtime_cap_rechecked_inside_account_lock_for_initial_and_split(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B33: Runtime budget expiry during codex-account.lock wait blocks initial claim/launch and split-child launch with zero charges, while pre-cap calls finish."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    profile = cfg.analysis_profile
    now_ms = 1_765_680_000_000
    _seed_pending_papers(db_path, store_dir, profile, ["2612.62001", "2612.62002", "2612.62003"], now_ms)

    # Case A: Outer lock wait crosses 1s cap -> recheck inside codex_session prevents claim and launch
    mono_a = {"t": 10.0, "calls": 0}
    spawns_a: list[list[str]] = []

    def _mono_a() -> float:
        mono_a["calls"] += 1
        # 1st call: run_start_mono=10.0; 2nd call: outer _runtime_budget_exceeded() -> 10.0 (<1s);
        # 3rd call (inside codex_session after lock acquisition): 12.0 (>1s cap!)
        if mono_a["calls"] >= 3:
            mono_a["t"] = 12.0
        return mono_a["t"]

    rep_a = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1, "max_runtime_seconds": 1}),
        runner=lambda js, _h: spawns_a.append([j.arxiv_id for j in js]) or [],
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
        now_mono_fn=_mono_a,
    )
    assert spawns_a == []
    assert rep_a.claimed == 0 and rep_a.batches_run == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
        assert c.execute("SELECT SUM(attempt_count) FROM analysis_jobs").fetchone()[0] == 0
    finally:
        c.close()

    # Case B: Initial call starts before cap (0.4s < 1s) and finishes even as clock hits 1.2s;
    #         Split child waiting on codex-account.lock expires to 2.5s and releases siblings uncharged.
    mono_b = {"t": 100.0}
    spawns_b: list[list[str]] = []
    import consumer.consumer as cmod
    orig_drain = cmod.drain_dirty_from_db

    def _advance_during_drain(*a: Any, **kw: Any) -> Any:
        res = orig_drain(*a, **kw)
        # Simulates time passing across codex-account.lock wait after B1 released it and before B2 enters
        if len(spawns_b) == 2:
            mono_b["t"] = 102.5
        return res

    with monkeypatch.context() as mp:
        mp.setattr(cmod, "drain_dirty_from_db", _advance_during_drain)

        def _runner_b(jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
            spawns_b.append([j.arxiv_id for j in jobs])
            if len(jobs) == 3:
                mono_b["t"] = 100.4  # still < 1s cap
                raise CodexError("split 3->1+2", error_class="batch_context_limit", account_level=False)
            # B1 started at 100.4 (< 1s cap), advances clock to 101.2 during execution, and still finishes cleanly!
            mono_b["t"] = 101.2
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash="ih_b",
                    prompt_version=cfg.prompt_version,
                    decision="INCLUDE",
                    relevance=8,
                    payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
                )
                for j in jobs
            ]

        # Wait: ensure B2 enters codex_session() before the outer while-loop check hits (only advance during B2's codex_session!)
        # Reset mono_b so outer split loop check sees 100.8 (< 1s) and inside codex_session() sees 102.5 (>= 1s)!
        mono_b2 = {"t": 100.0, "drain_seen": False, "post_drain_checks": 0}
        spawns_b.clear()

        def _advance_after_drain(*a: Any, **kw: Any) -> Any:
            res = orig_drain(*a, **kw)
            if len(spawns_b) == 2:
                mono_b2["drain_seen"] = True
                mono_b2["t"] = 100.8  # still < 1s at outer split check
            return res

        mp.setattr(cmod, "drain_dirty_from_db", _advance_after_drain)

        def _mono_b() -> float:
            if mono_b2["drain_seen"]:
                mono_b2["post_drain_checks"] += 1
                if mono_b2["post_drain_checks"] >= 2:
                    mono_b2["t"] = 102.5  # expires while B2 enters codex_session()
            return mono_b2["t"]

        def _runner_b2(jobs: Sequence[ClaimedJob], _hb: Any) -> list[JobSuccessOutput]:
            spawns_b.append([j.arxiv_id for j in jobs])
            if len(jobs) == 3:
                mono_b2["t"] = 100.4
                raise CodexError("split 3->1+2", error_class="batch_context_limit", account_level=False)
            mono_b2["t"] = 101.2
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash="ih_b",
                    prompt_version=cfg.prompt_version,
                    decision="INCLUDE",
                    relevance=8,
                    payload_json='{"tldr":"t","motivation":"m","method":"m","result":"r","conclusion":"c"}',
                )
                for j in jobs
            ]

        rep_b = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3, "max_runtime_seconds": 1}),
            runner=_runner_b2,
            account_lock_timeout=5.0,
            now_ms_fn=lambda: now_ms,
            now_mono_fn=_mono_b,
        )
    assert len(spawns_b) == 2  # split (3) + B1 (1), B2 never launched after cap expired
    assert rep_b.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for aid in ("2612.62002", "2612.62003"):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (aid,)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("PENDING", 0)
    finally:
        c.close()


def test_b33_default_runner_deadline_enforced_at_spawn_boundary(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B33: Default runner checks runtime cap after prompt prep and session validation right before spawn."""
    import ai.llm as lmod
    import consumer.consumer as cmod
    from tests.test_llm_and_backfill import _make_item_block, _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b33_def_home")
    spawn_log = tmp_path / "b33_def_spawns.txt"
    mode_file = tmp_path / "b33_def_mode.txt"
    mode_file.write_text("split_first", encoding="utf-8")

    fake_cli = _write_fake_codex(
        tmp_path / "b33_def_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
prompt = sys.stdin.read()
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "split_first":
    Path({str(mode_file)!r}).write_text("ok_next", encoding="utf-8")
    print(json.dumps({{"type": "error", "message": "codex ran out of room in the model's context window"}}))
    sys.exit(1)
Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    with monkeypatch.context() as mp:
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")

        cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
        now_ms = 1_765_690_000_000
        _seed_pending_papers(
            db_path, store_dir, cfg.analysis_profile, ["2612.63001", "2612.63002", "2612.63003"], now_ms
        )

        # Case 1: Initial call clock is <1s at lock entry, advances to 102.0 inside build_analysis_prompt -> 0 spawns, 0 charges
        mono_def = {"t": 100.0}
        orig_build_prompt = cmod.build_analysis_prompt

        def _slow_build_prompt(*a: Any, **kw: Any) -> str:
            res = orig_build_prompt(*a, **kw)
            mono_def["t"] = 102.0
            return res

        mp.setattr(cmod, "build_analysis_prompt", _slow_build_prompt)
        rep1 = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1, "max_runtime_seconds": 1}),
            runner=None,
            account_lock_timeout=5.0,
            now_ms_fn=lambda: now_ms,
            now_mono_fn=lambda: mono_def["t"],
        )
        assert not spawn_log.exists()
        assert rep1.batches_run == 0
        assert rep1.jobs_succeeded == 0
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            assert c.execute("SELECT SUM(attempt_count) FROM analysis_jobs").fetchone()[0] == 0
            rows_att = c.execute("SELECT outcome, error_class FROM llm_attempts").fetchall()
            assert [(r["outcome"], r["error_class"]) for r in rows_att] == [
                ("aborted_before_launch", "runtime_budget_exceeded")
            ]
        finally:
            c.close()

        # Case 2: Reset for split-child test: batch(3) launches & splits cleanly; B1 launches at 0.3s and finishes even at 1.4s;
        # B2 enters prompt prep at 0.4s and crosses 1.0s inside build_analysis_prompt -> B2 aborted before spawn, B2 & sibling uncharged.
        mono_split = {"t": 200.0, "prompts": 0}
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")

        def _split_prompt(*a: Any, **kw: Any) -> str:
            mono_split["prompts"] += 1
            res = orig_build_prompt(*a, **kw)
            if mono_split["prompts"] == 3:  # B2 prompt prep exceeds 1s cap right before spawn
                mono_split["t"] = 202.0
            return res

        orig_spawn = lmod.spawn_session_process
        spawns_seen = {"n": 0}

        def _spy_spawn(*a: Any, **kw: Any):
            spawns_seen["n"] += 1
            if spawns_seen["n"] == 2:
                # B1 began before cap (200.0); finishes normally even if clock crosses cap mid-call
                mono_split["t"] = 201.4
            return orig_spawn(*a, **kw)

        mp.setattr(cmod, "build_analysis_prompt", _split_prompt)
        mp.setattr(lmod, "spawn_session_process", _spy_spawn)

        # Keep mono at 200.4 when B2 exits B1 cleanup (just reset before B2 starts)
        orig_exec_subcall = cmod._execute_subcall_in_session

        def _wrap_subcall(*a: Any, **kw: Any):
            if kw.get("depth", 0) == 1 and mono_split["prompts"] == 2:
                mono_split["t"] = 200.4  # still < 1s entering B2
            return orig_exec_subcall(*a, **kw)

        mp.setattr(cmod, "_execute_subcall_in_session", _wrap_subcall)

        rep2 = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3, "max_runtime_seconds": 1}),
            runner=None,
            account_lock_timeout=5.0,
            now_ms_fn=lambda: now_ms + 5000,
            now_mono_fn=lambda: mono_split["t"],
        )
        assert spawns_seen["n"] == 2
        assert rep2.batches_run == 2
        assert rep2.jobs_succeeded == 1
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            for aid in ("2612.63002", "2612.63003"):
                r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (aid,)).fetchone()
                assert (r["status"], r["attempt_count"]) == ("PENDING", 0)
        finally:
            c.close()


def test_b33_busy_launch_marker_at_max_attempts_refunds_batch_and_split_siblings(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B33: Real SQLite writer holding across launch-marker BEGIN IMMEDIATE at max_attempts refunds without charging attempts."""
    import sqlite3
    import ai.llm as lmod
    from consumer.queue import ClaimedJob, finalize_consumer_run_exit
    from tests.test_llm_and_backfill import _make_item_block, _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b33_lm_home")
    spawn_log = tmp_path / "b33_lm_spawns.txt"
    mode_file = tmp_path / "b33_lm_mode.txt"
    mode_file.write_text("split_first", encoding="utf-8")
    fake_cli = _write_fake_codex(
        tmp_path / "b33_lm_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
out_path = sys.argv[sys.argv.index("-o") + 1]
if mode == "split_first":
    Path({str(mode_file)!r}).write_text("ok_next", encoding="utf-8")
    print(json.dumps({{"type": "error", "message": "codex ran out of room in the model's context window"}}))
    sys.exit(1)
Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    with monkeypatch.context() as mp:
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")

        cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
        now_ms = 1_765_695_000_000
        _seed_pending_papers(
            db_path, store_dir, cfg.analysis_profile, ["2612.64001", "2612.64002", "2612.64003"], now_ms
        )

        # Set first job at its max_attempts - 1 so a non-refunded failure would mark FAILED at stored limit!
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c):
                c.execute(
                    "UPDATE analysis_jobs SET attempt_count = 2, max_attempts = 3 WHERE arxiv_id IN ('2612.64001', '2612.64002', '2612.64003')"
                )
        finally:
            c.close()

        # Case 1: Hold SQLite writer across mark_session_batch_launched_in_tx under max_runtime_seconds=1
        orig_ai_wtx = lmod.write_tx
        start_hold1 = threading.Event()
        held_ack1 = threading.Event()

        def _writer_thread_1():
            wc = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
            try:
                assert start_hold1.wait(timeout=5.0)
                wc.execute("BEGIN IMMEDIATE")
                held_ack1.set()
                time.sleep(1.15)
                wc.execute("ROLLBACK")
            finally:
                wc.close()

        def _hold_on_launch_wtx(conn_arg, **kw):
            if "mono_fn" in kw:
                start_hold1.set()
                assert held_ack1.wait(timeout=5.0)
            return orig_ai_wtx(conn_arg, **kw)

        rel_t = threading.Thread(target=_writer_thread_1, daemon=True)
        rel_t.start()
        mp.setattr(lmod, "write_tx", _hold_on_launch_wtx)

        rep1 = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1, "max_runtime_seconds": 1}),
            runner=None,
            account_lock_timeout=5.0,
            now_ms_fn=lambda: now_ms,
        )
        rel_t.join(timeout=5.0)
        mp.setenv("LLM_PROVIDER", "codex")
        mp.setenv("CODEX_CLI_PATH", str(fake_cli))
        mp.setenv("CODEX_HOME", str(codex_home))
        mp.setenv("CODEX_MODEL", "gpt-6-luna")
        mp.setenv("CODEX_REASONING_EFFORT", "max")

        assert not spawn_log.exists()
        assert rep1.batches_run == 0
        assert rep1.jobs_failed == 0
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            r0 = c.execute(
                "SELECT status, attempt_count, max_attempts FROM analysis_jobs WHERE arxiv_id='2612.64001'"
            ).fetchone()
            assert (r0["status"], r0["attempt_count"], r0["max_attempts"]) == ("PENDING", 2, 3)
            att0 = c.execute("SELECT outcome, error_class FROM llm_attempts WHERE arxiv_id='2612.64001'").fetchone()
            assert att0["outcome"] == "aborted_before_launch"
        finally:
            c.close()

        # Case 2: Initial batch (3) splits cleanly, B1 starts within 1s cap and succeeds, B2 hits SQLite writer hold across launch marker!
        start_hold2 = threading.Event()
        held_ack2 = threading.Event()
        wtx_count = {"n": 0}

        def _writer_thread_2():
            wc2 = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
            try:
                assert start_hold2.wait(timeout=10.0)
                wc2.execute("BEGIN IMMEDIATE")
                held_ack2.set()
                time.sleep(1.15)
                wc2.execute("ROLLBACK")
            finally:
                wc2.close()

        def _hold_on_b2_launch_wtx(conn_arg, **kw):
            if "mono_fn" in kw:
                wtx_count["n"] += 1
                if wtx_count["n"] == 3:  # B2 launch marker write!
                    start_hold2.set()
                    assert held_ack2.wait(timeout=5.0)
            return orig_ai_wtx(conn_arg, **kw)

        rel2_t = threading.Thread(target=_writer_thread_2, daemon=True)
        rel2_t.start()
        mp.setattr(lmod, "write_tx", _hold_on_b2_launch_wtx)
        rep2 = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3, "max_runtime_seconds": 1}),
            runner=None,
            account_lock_timeout=5.0,
            now_ms_fn=lambda: now_ms + 5000,
        )
        rel2_t.join(timeout=5.0)
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2
        assert rep2.batches_run == 2
        assert rep2.jobs_succeeded == 1
        assert rep2.jobs_failed == 0
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            for aid in ("2612.64002", "2612.64003"):
                rj = c.execute(
                    "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (aid,)
                ).fetchone()
                assert (rj["status"], rj["attempt_count"]) == ("PENDING", 2)
        finally:
            c.close()


def test_b33_committed_read_open_and_query_busy_at_max_attempts_refunds_without_launch(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B33: SQLite errors/contention at independent read-only open or query execution refund initial and split-child batches at max_attempts with 0 launches."""
    import sqlite3
    import ai.llm as lmod
    from tests.test_llm_and_backfill import _make_item_block, _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b33_ro_home")
    spawn_log = tmp_path / "b33_ro_spawns.txt"
    mode_file = tmp_path / "b33_ro_mode.txt"
    mode_file.write_text("split_first", encoding="utf-8")
    fake_cli = _write_fake_codex(
        tmp_path / "b33_ro_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
out_path = sys.argv[sys.argv.index("-o") + 1]
if mode == "split_first":
    Path({str(mode_file)!r}).write_text("ok_next", encoding="utf-8")
    print(json.dumps({{"type": "error", "message": "codex ran out of room in the model's context window"}}))
    sys.exit(1)
Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = 1_765_696_000_000
    _seed_pending_papers(
        db_path, store_dir, cfg.analysis_profile, ["2612.64101", "2612.64102", "2612.64103"], now_ms
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET attempt_count = 2, max_attempts = 3 WHERE arxiv_id IN ('2612.64101', '2612.64102', '2612.64103')"
            )
    finally:
        c.close()

    # Case 1: Inject sqlite3.OperationalError("database is locked") at independent RO connect inside default runner
    orig_l_sqlite_connect = lmod.sqlite3.connect

    def _fail_ro_open(*a, **kw):
        if kw.get("uri") and a and "?mode=ro" in str(a[0]):
            raise sqlite3.OperationalError("database is locked")
        return orig_l_sqlite_connect(*a, **kw)

    monkeypatch.setattr(lmod.sqlite3, "connect", _fail_ro_open)
    rep1 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
    )
    monkeypatch.setattr(lmod.sqlite3, "connect", orig_l_sqlite_connect)
    assert not spawn_log.exists()
    assert rep1.batches_run == 0
    assert rep1.jobs_failed == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        r0 = c.execute(
            "SELECT status, attempt_count, max_attempts FROM analysis_jobs WHERE arxiv_id='2612.64101'"
        ).fetchone()
        assert (r0["status"], r0["attempt_count"], r0["max_attempts"]) == ("PENDING", 2, 3)
    finally:
        c.close()

    # Case 2: Split batch (3) -> B1 succeeds, B2 fails on RO query inside ro_conn -> B2+B3 refunded at attempt 2/3, B1 stays SUCCEEDED!
    def _fail_ro_query_on_b2(*a, **kw):
        if kw.get("uri") and a and "?mode=ro" in str(a[0]):
            if spawn_log.exists() and len(spawn_log.read_text(encoding="utf-8").splitlines()) >= 2:
                class _BadRoConn:
                    def __init__(self, real):
                        self._real = real
                    @property
                    def row_factory(self):
                        return self._real.row_factory
                    @row_factory.setter
                    def row_factory(self, val):
                        self._real.row_factory = val
                    def execute(self, sql, params=()):
                        if "FROM analysis_jobs" in sql:
                            raise sqlite3.OperationalError("database is locked during owner query")
                        return self._real.execute(sql, params)
                    def close(self):
                        return self._real.close()
                real_c = orig_l_sqlite_connect(*a, **kw)
                return _BadRoConn(real_c)
        return orig_l_sqlite_connect(*a, **kw)

    monkeypatch.setattr(lmod.sqlite3, "connect", _fail_ro_query_on_b2)
    rep2 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms + 5000,
    )
    monkeypatch.setattr(lmod.sqlite3, "connect", orig_l_sqlite_connect)
    assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2
    assert rep2.batches_run == 2
    assert rep2.jobs_succeeded == 1
    assert rep2.jobs_failed == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for aid in ("2612.64102", "2612.64103"):
            rj = c.execute(
                "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (aid,)
            ).fetchone()
            assert (rj["status"], rj["attempt_count"]) == ("PENDING", 2)
    finally:
        c.close()


def test_b40_consumer_first_journal_authorizer_rejects_commit_refunds_max_attempts_and_siblings(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B40: SQLite authorizer rejecting COMMIT on Consumer persist_attempt_outcome saves durable intake for active max_attempts batch and uncalled siblings."""
    import sqlite3
    from consumer.queue import prepare_consumer_startup
    from storage.locks import file_lock, list_confined_files
    from tests.test_llm_and_backfill import _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b40_cons_home")
    spawn_log = tmp_path / "b40_cons_spawns.txt"
    mode_file = tmp_path / "b40_cons_mode.txt"
    mode_file.write_text("split_then_429", encoding="utf-8")
    fake_cli = _write_fake_codex(
        tmp_path / "b40_cons_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "split_then_429":
    Path({str(mode_file)!r}).write_text("split_done", encoding="utf-8")
    print(json.dumps({{"type": "error", "message": "codex ran out of room in the model's context window"}}))
    sys.exit(1)
Path({str(mode_file)!r}).write_text("rate429", encoding="utf-8")
print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900", "message": "Rate limit reached"}}}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = 1_765_700_000_000
    _seed_pending_papers(
        db_path, store_dir, cfg.analysis_profile, ["2612.64201", "2612.64202", "2612.64203"], now_ms
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET attempt_count = 2, max_attempts = 3 WHERE arxiv_id IN ('2612.64201', '2612.64202', '2612.64203')"
            )
    finally:
        c.close()

    # Install SQLite authorizer on the Consumer connection to deny UPDATE llm_attempts after Codex returns 429 (first outcome write)
    import consumer.consumer as cmod
    import consumer.scheduler as smod
    orig_db_conn = cmod.db_conn
    orig_sched_fn = smod.reconcile_consumer_schedule
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", lambda **_kw: None)

    def _conn_with_outcome_authorizer(*a, **kw):
        raw_c = orig_db_conn(*a, **kw)
        def _auth(action, arg1, arg2, db_name, trigger_name):
            # Deny updating llm_attempts outcome (persist_attempt_outcome + exit recovery on same conn) when rate429 is active!
            if action == sqlite3.SQLITE_UPDATE and arg1 == "llm_attempts" and arg2 == "outcome":
                if mode_file.read_text(encoding="utf-8").strip() == "rate429":
                    return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        raw_c.set_authorizer(_auth)
        return raw_c

    monkeypatch.setattr(cmod, "db_conn", _conn_with_outcome_authorizer)
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
    )
    monkeypatch.setattr(cmod, "db_conn", orig_db_conn)
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", orig_sched_fn)

    assert rep.status == "account_error_rate_limited"
    assert rep.jobs_failed == 0
    assert rep.cooldown_resume_at == now_ms + 900_000
    # Durable intake exists in account_intake_pending/
    intake_files = list_confined_files(store_dir, "account_intake_pending", suffix=".json")
    assert len(intake_files) == 1

    # Simulate process restart BEFORE cooldown expires: prepare_consumer_startup recovers intake before lease recovery!
    c_rec = conn(db_path=db_path, store_dir=store_dir)
    try:
        st = prepare_consumer_startup(
            c_rec,
            current_profile=cfg.analysis_profile,
            now_ms=now_ms + 40_000,  # +40s, rate limit (+900s) active
            store_dir=store_dir,
        )
        assert st.recovered_outcomes >= 1
        assert list_confined_files(store_dir, "account_intake_pending", suffix=".json") == []
        state = c_rec.execute("SELECT rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert int(state["rate_limit_until"]) == now_ms + 900_000
        assert int(state["next_run_at"]) == now_ms + 900_000
        # Active B1 max_attempts job AND uncalled siblings B2/B3 all refunded cleanly (never FAILED at 3 of 3)!
        for aid in ("2612.64201", "2612.64202", "2612.64203"):
            rj = c_rec.execute(
                "SELECT status, attempt_count, max_attempts, next_retry_at FROM analysis_jobs WHERE arxiv_id=?",
                (aid,),
            ).fetchone()
            assert (rj["status"], rj["attempt_count"], rj["max_attempts"], int(rj["next_retry_at"])) == (
                "RETRY_WAIT",
                2,
                3,
                now_ms + 900_000,
            )
    finally:
        c_rec.close()



def test_b33_discovery_authorizer_rejection_at_max_attempts_refunds_batch_and_siblings(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B33: SQLite authorizer rejecting PRAGMA database_list inside default session aborts safely with 0 spawns and refunds active batch + split siblings."""
    import sqlite3
    import consumer.consumer as cmod
    import consumer.scheduler as smod
    from tests.test_llm_and_backfill import _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b33_disc_home")
    spawn_log = tmp_path / "b33_disc_spawns.txt"
    mode_file = tmp_path / "b33_disc_mode.txt"
    mode_file.write_text("split", encoding="utf-8")
    fake_cli = _write_fake_codex(
        tmp_path / "b33_disc_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
Path({str(mode_file)!r}).write_text("after_split", encoding="utf-8")
print(json.dumps({{"type": "error", "message": "codex ran out of room in the model's context window"}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", lambda **_kw: None)

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = 1_765_810_000_000
    _seed_pending_papers(
        db_path, store_dir, cfg.analysis_profile, ["2612.64301", "2612.64302", "2612.64303"], now_ms
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET attempt_count = 2, max_attempts = 3 WHERE arxiv_id IN ('2612.64301', '2612.64302', '2612.64303')"
            )
    finally:
        c.close()

    orig_db_conn = cmod.db_conn
    denied = {"n": 0}

    def _conn_deny_db_list(*a, **kw):
        raw_c = orig_db_conn(*a, **kw)

        def _auth(action, arg1, arg2, db_name, trigger_name):
            if action == sqlite3.SQLITE_PRAGMA and str(arg1).lower() == "database_list":
                if mode_file.read_text(encoding="utf-8").strip() == "after_split":
                    denied["n"] += 1
                    return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        raw_c.set_authorizer(_auth)
        return raw_c

    monkeypatch.setattr(cmod, "db_conn", _conn_deny_db_list)
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 3}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
    )
    monkeypatch.setattr(cmod, "db_conn", orig_db_conn)

    assert denied["n"] >= 1
    assert rep.batches_run == 1
    assert rep.jobs_failed == 0
    assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1  # Only initial parent before split

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for aid in ("2612.64301", "2612.64302", "2612.64303"):
            rj = c.execute(
                "SELECT status, attempt_count, max_attempts FROM analysis_jobs WHERE arxiv_id=?",
                (aid,),
            ).fetchone()
            assert (rj["status"], rj["attempt_count"], rj["max_attempts"]) == ("PENDING", 2, 3)
    finally:
        c.close()


def test_b40_roster_rejects_extra_jobs_expired_only_precedes_lease_recovery_and_deleted_attempt_intake(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B40: Committed roster rejects injected extra jobs/siblings; expired_only consumes before lease recovery at 3/3; genuine intake survives deleted attempts and failed unlink."""
    from consumer import queue as qmod
    from consumer.queue import (
        ClaimedJob,
        persist_pending_account_intake,
        record_consumer_attempts,
        recover_expired_leases,
        recover_pending_account_outcomes,
    )
    from storage.locks import file_lock, list_confined_files

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    now_ms = 1_765_820_000_000
    _seed_pending_papers(
        db_path, store_dir, "default", ["2612.64401", "2612.64402", "2612.64403", "2612.64404"], now_ms
    )

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3,
                                            worker_id='w_batch', lease_token=1, lease_until=?, run_id='r1'
                   WHERE arxiv_id='2612.64401'""",
                (now_ms + 60_000,),
            )
            c.execute(
                """UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3,
                                            worker_id='w_other', lease_token=2, lease_until=?, run_id='r2'
                   WHERE arxiv_id='2612.64402'""",
                (now_ms + 60_000,),
            )
            c.execute(
                """UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3,
                                            worker_id='w_sib', lease_token=3, lease_until=?, run_id='r3'
                   WHERE arxiv_id='2612.64403'""",
                (now_ms + 60_000,),
            )
            j1 = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.64401'").fetchone()[0])
            j2 = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.64402'").fetchone()[0])
            j3 = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.64403'").fetchone()[0])
            j4 = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.64404'").fetchone()[0])

        cj1 = ClaimedJob(job_id=j1, arxiv_id="2612.64401", version=1, analysis_profile="default", attempt_count=3, max_attempts=3, lease_token=1, lease_until=now_ms + 60_000, worker_id="w_batch", run_id="r1", created_at=now_ms)
        cj2 = ClaimedJob(job_id=j2, arxiv_id="2612.64402", version=1, analysis_profile="default", attempt_count=3, max_attempts=3, lease_token=2, lease_until=now_ms + 60_000, worker_id="w_other", run_id="r2", created_at=now_ms)
        cj3 = ClaimedJob(job_id=j3, arxiv_id="2612.64403", version=1, analysis_profile="default", attempt_count=3, max_attempts=3, lease_token=3, lease_until=now_ms + 60_000, worker_id="w_sib", run_id="r3", created_at=now_ms)
        cj4 = ClaimedJob(job_id=j4, arxiv_id="2612.64404", version=1, analysis_profile="default", attempt_count=3, max_attempts=3, lease_token=4, lease_until=now_ms + 60_000, worker_id="w_exp", run_id="r4", created_at=now_ms)

        # Record authentic batch roster containing ONLY j1!
        att1 = record_consumer_attempts(c, jobs=[cj1], batch_id="b_auth_1", now_ms=now_ms)[j1]
        seq1 = qmod.read_batch_call_seq_readonly(c, batch_id="b_auth_1")

        # 1. Inject extra foreign job j2 in jobs AND foreign sibling j3 in uncalled_siblings -> rejected completely!
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            persist_pending_account_intake(
                store_dir,
                kind="account_error",
                source="consumer",
                batch_id="b_auth_1",
                call_seq=seq1,
                outcome_at=now_ms,
                attempt_ids=[att1],
                error_class="rate_limited",
                last_error="tampered extra job",
                retry_at=now_ms + 900_000,
                connectivity_proved=True,
                jobs=[cj1, cj2],
                uncalled_siblings=[cj3],
                register_inflight=False,
            )
        # While tampered intake cannot apply, notice recover_expired_leases ALSO protects unresolved j1 until expired_only consumes/rejects!
        # Let's check full recovery rejects tampered file & leaves j2/j3 untouched in PROCESSING at 3/3!
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            applied_bad = recover_pending_account_outcomes(c, now_ms=now_ms + 1_000, expired_only=False, store_dir=store_dir)
        assert applied_bad == 0
        for aid in ("2612.64402", "2612.64403"):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (aid,)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("PROCESSING", 3)
        assert c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone() is None or c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()["rate_limit_until"] is None

        # 2. Retention expired_only sequence at 3/3 on an expired lease:
        # Authentic intake for expired j4 -> expired_only=True applies cooldown & refunds j4 BEFORE lease recovery!
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3,
                                            worker_id='w_exp', lease_token=4, lease_until=?, run_id='r4'
                   WHERE job_id=?""",
                (now_ms + 60_000, j4),
            )
        att4 = record_consumer_attempts(c, jobs=[cj4], batch_id="b_ret_exp", now_ms=now_ms)[j4]
        seq4 = qmod.read_batch_call_seq_readonly(c, batch_id="b_ret_exp")
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            persist_pending_account_intake(
                store_dir,
                kind="account_error",
                source="consumer",
                batch_id="b_ret_exp",
                call_seq=seq4,
                outcome_at=now_ms,
                attempt_ids=[att4],
                error_class="rate_limited",
                last_error="429 expired lease",
                retry_at=now_ms + 900_000,
                connectivity_proved=True,
                jobs=[cj4],
                register_inflight=False,
            )
        # First check: recover_expired_leases BEFORE account replay skips unresolved j4 (does NOT fail it as FAILED/timeout!)
        leaked = recover_expired_leases(c, current_profile="default", now_ms=now_ms + 120_000, store_dir=store_dir)
        assert leaked == 3  # j1, j2, j3 failed (tampered b_auth_1 already rejected), while valid unresolved j4 stays protected!
        r4_protected = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE job_id=?", (j4,)).fetchone()
        assert (r4_protected["status"], r4_protected["attempt_count"]) == ("PROCESSING", 3)

        # Now run Retention's exact ordering: expired_only=True THEN recover_expired_leases -> j4 refunded to RETRY_WAIT 2/3 & 900s cooldown set!
        app_exp = recover_pending_account_outcomes(c, now_ms=now_ms + 120_000, expired_only=True, store_dir=store_dir)
        assert app_exp == 1
        recover_expired_leases(c, current_profile="default", now_ms=now_ms + 120_000, store_dir=store_dir)
        r4_refunded = c.execute(
            "SELECT status, attempt_count, max_attempts, next_retry_at FROM analysis_jobs WHERE job_id=?",
            (j4,),
        ).fetchone()
        assert (r4_refunded["status"], r4_refunded["attempt_count"], r4_refunded["max_attempts"], int(r4_refunded["next_retry_at"])) == (
            "RETRY_WAIT",
            2,
            3,
            now_ms + 900_000,
        )
        assert int(c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()["rate_limit_until"]) == now_ms + 900_000

        # 3. Genuine intake still applies cooldown EVEN AFTER its paper attempts are deleted, and repeat replay after unlink failure is idempotent!
        _seed_pending_papers(db_path, store_dir, "default", ["2612.64405"], now_ms)
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, next_run_at=NULL WHERE id=1")
            c.execute(
                """UPDATE analysis_jobs SET status='PROCESSING', attempt_count=1, max_attempts=3,
                                            worker_id='w5', lease_token=5, lease_until=?, run_id='r5'
                   WHERE arxiv_id='2612.64405'""",
                (now_ms + 60_000,),
            )
            j5 = int(c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.64405'").fetchone()[0])
        cj5 = ClaimedJob(job_id=j5, arxiv_id="2612.64405", version=1, analysis_profile="default", attempt_count=1, max_attempts=3, lease_token=5, lease_until=now_ms + 60_000, worker_id="w5", run_id="r5", created_at=now_ms)
        att5 = record_consumer_attempts(c, jobs=[cj5], batch_id="b_del_att", now_ms=now_ms + 500_000)[j5]
        seq5 = qmod.read_batch_call_seq_readonly(c, batch_id="b_del_att")
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            fn5 = persist_pending_account_intake(
                store_dir,
                kind="account_error",
                source="consumer",
                batch_id="b_del_att",
                call_seq=seq5,
                outcome_at=now_ms + 500_000,
                attempt_ids=[att5],
                error_class="rate_limited",
                last_error="429 after attempt deleted",
                retry_at=now_ms + 1_400_000,
                connectivity_proved=True,
                jobs=[cj5],
                register_inflight=False,
            )
        # Simulate Retention deleting old paper + its llm_attempts row before replay
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts WHERE attempt_id=?", (att5,))
            c.execute("DELETE FROM analysis_jobs WHERE job_id=?", (j5,))

        orig_unlink = qmod.unlink_confined_file
        monkeypatch.setattr(qmod, "unlink_confined_file", lambda *_a, **_kw: (_ for _ in ()).throw(PermissionError("deny")))
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            applied_del = recover_pending_account_outcomes(c, now_ms=now_ms + 600_000, expired_only=False, store_dir=store_dir)
            assert applied_del == 1
            assert int(c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()["rate_limit_until"]) == now_ms + 1_400_000
            # Replay again with unlink still failing / then restored -> idempotent, applied once, cleanly unlinked once restored
            applied_dup = recover_pending_account_outcomes(c, now_ms=now_ms + 600_100, expired_only=False, store_dir=store_dir)
            assert applied_dup == 0
            monkeypatch.setattr(qmod, "unlink_confined_file", orig_unlink)
            recover_pending_account_outcomes(c, now_ms=now_ms + 600_200, expired_only=False, store_dir=store_dir)
        assert fn5 not in set(list_confined_files(store_dir, qmod._ACCOUNT_INTAKE_DIR, suffix=".json"))
    finally:
        c.close()


def test_b42_consumer_exit_uses_recovered_and_fallback_retry_over_old_next_run_at(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B42: With old +5h next_run_at seeded, Consumer exit + reconcile recover intake or honor fallback_next_run_at instead of stale +5h."""
    import sqlite3
    import threading
    import consumer.consumer as cmod
    import consumer.scheduler as smod
    from consumer.queue import finalize_consumer_run_exit, init_consumer_run
    from storage.locks import file_lock
    from tests.test_llm_and_backfill import _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b42_cons_home")
    fake_cli = _write_fake_codex(
        tmp_path / "b42_cons_codex",
        """
import json, sys
print(json.dumps({"type": "turn.failed", "error": {"status": 429, "retry_after": "900", "message": "Rate limit"}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = int(time.time() * 1000)
    old_5h_ms = now_ms + 18_600_000
    _seed_pending_papers(db_path, store_dir, cfg.analysis_profile, ["2612.64501"], now_ms)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
            c.execute("UPDATE consumer_state SET next_run_at=?, updated_at=? WHERE id=1", (old_5h_ms, now_ms))
    finally:
        c.close()

    timers: list[int] = []

    def _sim_cmd(args: list[str], **_kw) -> subprocess.CompletedProcess:
        for a in args:
            if a.startswith("--on-active="):
                timers.append(int(a[len("--on-active="):-2]) // 1000)
        if len(args) >= 2 and args[1] == "show":
            return subprocess.CompletedProcess(args, 0, "ActiveState=inactive\nLoadState=not-found\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    orig_sched = smod.reconcile_consumer_schedule
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", lambda **kw: orig_sched(**{**kw, "run_cmd": _sim_cmd}))

    orig_db_conn = cmod.db_conn

    def _deny_outcome_update(*a, **kw):
        raw_c = orig_db_conn(*a, **kw)
        raw_c.set_authorizer(
            lambda action, arg1, arg2, *_r: (
                sqlite3.SQLITE_DENY
                if (action == sqlite3.SQLITE_UPDATE and arg1 == "llm_attempts" and arg2 == "outcome")
                else sqlite3.SQLITE_OK
            )
        )
        return raw_c

    monkeypatch.setattr(cmod, "db_conn", _deny_outcome_update)
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
    )
    monkeypatch.setattr(cmod, "db_conn", orig_db_conn)
    assert rep.status == "account_error_rate_limited"
    assert timers and 870 <= timers[-1] <= 930

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st = c.execute("SELECT rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert int(st["rate_limit_until"]) == now_ms + 900_000
        assert int(st["next_run_at"]) == now_ms + 900_000

        # Direct exit fallback test when codex-account.lock recovery could not run: fallback_next_run_at STILL beats stale +5h!
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, next_run_at=?, updated_at=? WHERE id=1", (old_5h_ms, now_ms))
        ext_seq: list[int] = []
        init_consumer_run(c, run_id="b42_direct_exit", now_ms=now_ms, baseline_ext_seq_out=ext_seq)
        merged_next = finalize_consumer_run_exit(
            c,
            current_profile=cfg.analysis_profile,
            baseline_ext_seq=ext_seq[0],
            finish_ms=now_ms + 1_000,
            queue_status="account_error_rate_limited",
            fallback_next_run_at=now_ms + 900_000,
        )
        assert merged_next == now_ms + 900_000

        # Non-cooldown account_error_service_unavailable fallback beats stale +5h and missing next_run_at
        with write_tx(c):
            c.execute("UPDATE consumer_state SET next_run_at=?, updated_at=? WHERE id=1", (old_5h_ms, now_ms))
        ext_seq_svc: list[int] = []
        init_consumer_run(c, run_id="b42_svc_exit", now_ms=now_ms, baseline_ext_seq_out=ext_seq_svc)
        svc_next = finalize_consumer_run_exit(
            c,
            current_profile=cfg.analysis_profile,
            baseline_ext_seq=ext_seq_svc[0],
            finish_ms=now_ms + 1_000,
            queue_status="account_error_service_unavailable",
            fallback_next_run_at=now_ms + 60_000,
        )
        assert svc_next == now_ms + 60_000

        with write_tx(c):
            c.execute("UPDATE consumer_state SET next_run_at=NULL, updated_at=? WHERE id=1", (now_ms,))
        ext_seq_none: list[int] = []
        init_consumer_run(c, run_id="b42_none_exit", now_ms=now_ms, baseline_ext_seq_out=ext_seq_none)
        none_next = finalize_consumer_run_exit(
            c,
            current_profile=cfg.analysis_profile,
            baseline_ext_seq=ext_seq_none[0],
            finish_ms=now_ms + 1_000,
            queue_status="account_error_service_unavailable",
            fallback_next_run_at=now_ms + 60_000,
        )
        assert none_next == now_ms + 60_000
    finally:
        c.close()


def test_b40_surrogate_intake_isolated_across_http_scheduler_and_expired_only(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B40: Lone UTF-16 surrogate in intake batch_id is skipped per-file without crashing HTTP, scheduler reconcile, or expired_only=True recovery."""
    import json
    import threading
    import consumer.queue as qmod
    import consumer.scheduler as smod
    from consumer.queue import (
        ClaimedJob,
        persist_pending_account_intake,
        record_consumer_attempts,
        recover_pending_account_outcomes,
    )
    from deploy.api import server as api_server
    from deploy.api import store as api_store
    from storage.locks import file_lock, write_confined_file
    from tests.test_store_api import _http_req, _write_fake_review_cli

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    monkeypatch.setattr(api_store, "DB_PATH", str(db_path))

    now_ms = int(time.time() * 1000)
    _seed_pending_papers(db_path, store_dir, "default", ["2612.64701", "2612.64702", "2612.64703"], now_ms)

    # 1. Malformed surrogate intake file sorting ahead of all valid files
    bad_raw = (
        '{"kind":"account_error","source":"consumer","batch_id":"bad\\ud800batch",'
        '"error_class":"rate_limited","attempt_ids":[999],"retry_at":9999999999999,"outcome_at":1000}'
    ).encode("utf-8")
    write_confined_file(
        store_dir,
        qmod._ACCOUNT_INTAKE_DIR,
        "0000000000000000-00000001-bad_surrogate-0001.json",
        bad_raw,
    )

    def _seed_valid_429(arxiv_id: str, batch_id: str, req_now: int, *, expired_lease: bool) -> None:
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            lease_until = (req_now - 10_000) if expired_lease else (req_now + 60_000)
            with write_tx(c):
                c.execute("UPDATE consumer_state SET rate_limit_until=NULL, next_run_at=NULL WHERE id=1")
                c.execute(
                    """UPDATE analysis_jobs
                       SET status='PROCESSING', attempt_count=1, max_attempts=3,
                           worker_id='w_surr', lease_token=1, lease_until=?, run_id=?
                       WHERE arxiv_id=?""",
                    (lease_until, batch_id, arxiv_id),
                )
                jr = c.execute("SELECT * FROM analysis_jobs WHERE arxiv_id=?", (arxiv_id,)).fetchone()
            cj = ClaimedJob(
                job_id=int(jr["job_id"]),
                arxiv_id=arxiv_id,
                version=1,
                analysis_profile="default",
                attempt_count=1,
                max_attempts=3,
                lease_token=1,
                lease_until=lease_until,
                worker_id="w_surr",
                run_id=batch_id,
                created_at=req_now,
            )
            aid = record_consumer_attempts(c, jobs=[cj], batch_id=batch_id, now_ms=req_now)[cj.job_id]
            cseq = qmod.read_batch_call_seq_readonly(c, batch_id=batch_id)
            with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
                persist_pending_account_intake(
                    store_dir,
                    kind="account_error",
                    source="consumer",
                    batch_id=batch_id,
                    call_seq=cseq,
                    outcome_at=req_now,
                    attempt_ids=[aid],
                    error_class="rate_limited",
                    last_error="429 valid",
                    retry_at=req_now + 900_000,
                    connectivity_proved=True,
                    jobs=[cj],
                    register_inflight=False,
                )
        finally:
            c.close()

    # Path A: expired_only=True skips surrogate file and applies valid 429 cooldown
    _seed_valid_429("2612.64701", "b_valid_exp", now_ms, expired_lease=True)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        applied = recover_pending_account_outcomes(c, now_ms=now_ms + 1_000, expired_only=True, store_dir=store_dir)
        assert applied == 1
        st = c.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()
        assert int(st["rate_limit_until"]) == now_ms + 900_000
    finally:
        c.close()

    # Path B: scheduler reconcile skips surrogate file and applies valid 429 cooldown + timer
    _seed_valid_429("2612.64702", "b_valid_sched", now_ms + 5_000, expired_lease=False)
    timers: list[int] = []

    def _sim_cmd(args: list[str], **_kw) -> subprocess.CompletedProcess:
        for a in args:
            if a.startswith("--on-active="):
                timers.append(int(a[len("--on-active="):-2]) // 1000)
        if len(args) >= 2 and args[1] == "show":
            return subprocess.CompletedProcess(args, 0, "ActiveState=inactive\nLoadState=not-found\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    res = smod.reconcile_consumer_schedule(
        db_path=db_path,
        store_dir=store_dir,
        now_ms_fn=lambda: now_ms + 6_000,
        run_cmd=_sim_cmd,
    )
    assert res.ok and timers and 870 <= timers[-1] <= 930

    # Path C: loopback HTTP POST /api/review skips surrogate file without HTTP 500, applies valid 429, returns 429 with 0 spawns
    _seed_valid_429("2612.64703", "b_valid_http", now_ms + 10_000, expired_lease=False)
    spawn_log = tmp_path / "b40_surr_spawns.txt"
    fake_cli, codex_home = _write_fake_review_cli(
        tmp_path,
        "b40_surr_cli",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code, body = _http_req(port, "POST", "/api/review", {"id": "2612.64701", "mode": "quick", "lang": "en"})
        assert code == 429 and body["error"] == "rate_limited"
        assert not spawn_log.exists()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b40_tampered_split_sibling_metadata_rejected_without_corrupting_attempts(
    isolated_env: dict[str, Path],
) -> None:
    """B40: Split sibling intake keeping valid (job_id, worker_id, lease_token) while altering arxiv_id/version/analysis_profile is rejected without corrupting llm_attempts."""
    import json
    import consumer.queue as qmod
    from consumer.queue import (
        ClaimedJob,
        persist_pending_account_intake,
        record_consumer_attempts,
        recover_pending_account_outcomes,
    )
    from storage.locks import file_lock, list_confined_files, unlink_confined_file, write_confined_file

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    now_ms = int(time.time() * 1000)
    _seed_pending_papers(db_path, store_dir, "default", ["2612.64801", "2612.64802"], now_ms)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs
                   SET status='PROCESSING', attempt_count=1, max_attempts=3,
                       worker_id='w_sib', lease_token=1, lease_until=?, run_id='run_sib'
                   WHERE arxiv_id IN ('2612.64801', '2612.64802')""",
                (now_ms + 60_000,),
            )
            rows = c.execute(
                "SELECT * FROM analysis_jobs WHERE run_id='run_sib' ORDER BY arxiv_id"
            ).fetchall()
        jobs = [
            ClaimedJob(
                job_id=int(r["job_id"]),
                arxiv_id=str(r["arxiv_id"]),
                version=int(r["version"]),
                analysis_profile=str(r["analysis_profile"]),
                attempt_count=int(r["attempt_count"]),
                max_attempts=int(r["max_attempts"]),
                lease_token=int(r["lease_token"]),
                lease_until=int(r["lease_until"]),
                worker_id=str(r["worker_id"]),
                run_id=str(r["run_id"]),
                created_at=int(r["created_at"]),
            )
            for r in rows
        ]
        j1, j2 = jobs[0], jobs[1]
        att1 = record_consumer_attempts(c, jobs=[j1], fenced_jobs=jobs, batch_id="b_sib_b40", now_ms=now_ms)[j1.job_id]
        seq = qmod.read_batch_call_seq_readonly(c, batch_id="b_sib_b40")

        # Tamper arxiv_id, version, and analysis_profile while keeping valid (job_id, worker_id, lease_token, run_id)
        for idx, patch in enumerate([
            {"arxiv_id": "2612.99999"},
            {"version": 99},
            {"analysis_profile": "tampered_profile"},
        ]):
            tampered_sib = {
                "job_id": j2.job_id,
                "arxiv_id": j2.arxiv_id,
                "version": j2.version,
                "analysis_profile": j2.analysis_profile,
                "worker_id": j2.worker_id,
                "lease_token": j2.lease_token,
                "run_id": j2.run_id,
                **patch,
            }
            payload = {
                "kind": "account_error",
                "source": "consumer",
                "batch_id": "b_sib_b40",
                "call_seq": seq,
                "outcome_at": now_ms + idx,
                "attempt_ids": [att1],
                "error_class": "rate_limited",
                "last_error": "429",
                "retry_at": now_ms + 900_000,
                "connectivity_proved": True,
                "request_id": None,
                "jobs": [qmod._serialize_job_ref(j1)],
                "uncalled_siblings": [tampered_sib],
            }
            fname = f"{now_ms + idx:016d}-{seq:08d}-tamper-{idx}.json"
            write_confined_file(
                store_dir,
                qmod._ACCOUNT_INTAKE_DIR,
                fname,
                json.dumps(payload).encode("utf-8"),
            )
            with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
                assert recover_pending_account_outcomes(c, now_ms=now_ms + 1_000, expired_only=False, store_dir=store_dir) == 0
            assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE source='consumer_sibling_release'").fetchone()[0] == 0
            assert c.execute("SELECT status FROM analysis_jobs WHERE job_id=?", (j2.job_id,)).fetchone()["status"] == "PROCESSING"
            unlink_confined_file(store_dir, qmod._ACCOUNT_INTAKE_DIR, fname)

        # Genuine sibling intake replays cleanly and records authoritative sibling identity
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            persist_pending_account_intake(
                store_dir,
                kind="account_error",
                source="consumer",
                batch_id="b_sib_b40",
                call_seq=seq,
                outcome_at=now_ms + 100,
                attempt_ids=[att1],
                error_class="rate_limited",
                last_error="429",
                retry_at=now_ms + 900_000,
                connectivity_proved=True,
                jobs=[j1],
                uncalled_siblings=[j2],
                register_inflight=False,
            )
            assert recover_pending_account_outcomes(c, now_ms=now_ms + 2_000, expired_only=False, store_dir=store_dir) == 1
        sib_row = c.execute(
            "SELECT arxiv_id, version, analysis_profile, run_id FROM llm_attempts WHERE source='consumer_sibling_release'"
        ).fetchone()
        assert sib_row is not None
        assert (sib_row["arxiv_id"], int(sib_row["version"]), sib_row["analysis_profile"], sib_row["run_id"]) == (
            j2.arxiv_id, j2.version, j2.analysis_profile, j2.run_id
        )
    finally:
        c.close()


def test_b40_version_zero_sibling_intake_replays_and_applies_cooldown(
    isolated_env: dict[str, Path],
) -> None:
    """B40: version-zero profile-backfill siblings are valid and still apply the account cooldown."""
    import consumer.queue as qmod
    from consumer.queue import (
        ClaimedJob,
        persist_pending_account_intake,
        record_consumer_attempts,
        recover_pending_account_outcomes,
    )
    from storage.locks import file_lock

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    now_ms = int(time.time() * 1000)
    _seed_pending_papers(db_path, store_dir, "default", ["2612.64901", "2612.64902"], now_ms)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs
                   SET status='PROCESSING', attempt_count=1, max_attempts=3,
                       worker_id='w_v0', lease_token=1, lease_until=?, run_id='run_v0',
                       version=0
                   WHERE arxiv_id IN ('2612.64901', '2612.64902')""",
                (now_ms + 60_000,),
            )
            rows = c.execute(
                "SELECT * FROM analysis_jobs WHERE run_id='run_v0' ORDER BY arxiv_id"
            ).fetchall()
        jobs = [
            ClaimedJob(
                job_id=int(r["job_id"]),
                arxiv_id=str(r["arxiv_id"]),
                version=int(r["version"]),
                analysis_profile=str(r["analysis_profile"]),
                attempt_count=int(r["attempt_count"]),
                max_attempts=int(r["max_attempts"]),
                lease_token=int(r["lease_token"]),
                lease_until=int(r["lease_until"]),
                worker_id=str(r["worker_id"]),
                run_id=str(r["run_id"]),
                created_at=int(r["created_at"]),
            )
            for r in rows
        ]
        j1, j2 = jobs
        assert j2.version == 0
        att1 = record_consumer_attempts(
            c, jobs=[j1], fenced_jobs=jobs, batch_id="b_v0_sib", now_ms=now_ms
        )[j1.job_id]
        seq = qmod.read_batch_call_seq_readonly(c, batch_id="b_v0_sib")
        with file_lock("codex-account", store_dir=store_dir, timeout=5.0):
            persist_pending_account_intake(
                store_dir,
                kind="account_error",
                source="consumer",
                batch_id="b_v0_sib",
                call_seq=seq,
                outcome_at=now_ms + 100,
                attempt_ids=[att1],
                error_class="rate_limited",
                last_error="429",
                retry_at=now_ms + 900_000,
                connectivity_proved=True,
                jobs=[j1],
                uncalled_siblings=[j2],
                register_inflight=False,
            )
            assert (
                recover_pending_account_outcomes(
                    c, now_ms=now_ms + 1_000, expired_only=False, store_dir=store_dir
                )
                == 1
            )
        sib_row = c.execute(
            "SELECT arxiv_id, version, analysis_profile FROM llm_attempts "
            "WHERE source='consumer_sibling_release'"
        ).fetchone()
        assert sib_row is not None
        assert (
            str(sib_row["arxiv_id"]),
            int(sib_row["version"]),
            str(sib_row["analysis_profile"]),
        ) == (j2.arxiv_id, 0, j2.analysis_profile)
        state = c.execute(
            "SELECT rate_limit_until FROM consumer_state WHERE id = 1"
        ).fetchone()
        assert state is not None
        assert int(state["rate_limit_until"]) == now_ms + 900_000
    finally:
        c.close()


def test_b42_deferred_recovery_earlier_external_vs_newer_external_schedule_merge(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B42: Deferred Consumer 429 (+900s) overrides an earlier mid-run Review service_unavailable (+60s) under held codex-account.lock, while preserving genuinely newer external updates."""
    import sqlite3
    import threading
    import consumer.consumer as cmod
    import consumer.scheduler as smod
    from consumer.queue import (
        finalize_consumer_run_exit,
        init_consumer_run,
        record_and_finalize_account_error,
        record_review_attempt,
    )
    from storage.locks import file_lock
    from tests.test_llm_and_backfill import _setup_codex_home, _write_fake_codex

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b42_merge_home")
    fake_cli = _write_fake_codex(
        tmp_path / "b42_merge_codex",
        """
import json, sys
print(json.dumps({"type": "turn.failed", "error": {"status": 429, "retry_after": "900", "message": "Rate limit"}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    t0 = 1_765_570_000_000
    t1_ext = t0 + 1_000
    t2_cons = t0 + 5_000
    clock = {"now": t0}

    _seed_pending_papers(db_path, store_dir, cfg.analysis_profile, ["2612.64901"], t0)
    c_seed = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c_seed):
            c_seed.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.64902', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (t0, t0, t0, t0, t0, t0),
            )
            c_seed.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.64902', 1, 'Ext', 'Ext', '["A"]', 'hext', 'arxiv_api', ?, ?, ?)""",
                (t0, t0, t0),
            )
    finally:
        c_seed.close()

    timers: list[int] = []

    def _sim_cmd(args: list[str], **_kw) -> subprocess.CompletedProcess:
        for a in args:
            if a.startswith("--on-active="):
                timers.append(int(a[len("--on-active="):-2]) // 1000)
        if len(args) >= 2 and args[1] == "show":
            return subprocess.CompletedProcess(args, 0, "ActiveState=inactive\nLoadState=not-found\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    orig_sched = smod.reconcile_consumer_schedule
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", lambda **kw: orig_sched(**{**kw, "run_cmd": _sim_cmd}))

    # Seed earlier mid-run Review service_unavailable (+60s) at t1_ext BEFORE Consumer's 429 at t2_cons,
    # then hold codex-account.lock across Consumer exit & first reconcile!
    ext_seeded = {"done": False}
    lock_holder_started = threading.Event()
    lock_holder_release = threading.Event()
    orig_db_conn = cmod.db_conn

    def _deny_attempt_outcome(*a, **kw):
        raw_c = orig_db_conn(*a, **kw)
        raw_c.set_authorizer(
            lambda action, arg1, arg2, *_r: (
                sqlite3.SQLITE_DENY
                if (action == sqlite3.SQLITE_UPDATE and arg1 == "llm_attempts" and arg2 == "outcome")
                else sqlite3.SQLITE_OK
            )
        )
        return raw_c

    monkeypatch.setattr(cmod, "db_conn", _deny_attempt_outcome)

    orig_claim_jobs = cmod.claim_jobs

    def _seed_earlier_ext_before_session(*a, **kw):
        res_claim = orig_claim_jobs(*a, **kw)
        if not ext_seeded["done"]:
            ext_seeded["done"] = True
            # External Review hit service_unavailable (+60s) at t1_ext < t2_cons after Consumer captured baseline_ext_seq
            c_ext = orig_db_conn(db_path=db_path, store_dir=store_dir)
            try:
                att_rev = record_review_attempt(
                    c_ext,
                    batch_id="b_mid_rev_svc",
                    arxiv_id="2612.64902",
                    version=1,
                    request_id="req_mid_svc",
                    now_ms=t1_ext,
                )
                record_and_finalize_account_error(
                    c_ext,
                    error_class="service_unavailable",
                    last_error="mid-run 503",
                    attempt_ids=[att_rev],
                    jobs=(),
                    batch_id="b_mid_rev_svc",
                    now_ms=t1_ext,
                    schedule_source="api_review",
                    request_id="req_mid_svc",
                    store_dir=store_dir,
                )
            finally:
                c_ext.close()
            clock["now"] = t2_cons
        return res_claim

    monkeypatch.setattr(cmod, "claim_jobs", _seed_earlier_ext_before_session)
    orig_cmod_file_lock = cmod.file_lock

    def _hold_lock_on_exit_recovery(name, *a, **kw):
        if "codex-account" in str(name) and not lock_holder_started.is_set():
            def _hold_acc():
                with orig_cmod_file_lock("codex-account", store_dir=store_dir, timeout=5.0):
                    lock_holder_started.set()
                    lock_holder_release.wait(timeout=10.0)

            threading.Thread(target=_hold_acc, daemon=True).start()
            assert lock_holder_started.wait(timeout=5.0)
        return orig_cmod_file_lock(name, *a, **kw)

    monkeypatch.setattr(cmod, "file_lock", _hold_lock_on_exit_recovery)
    try:
        rep = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1}),
            runner=None,
            account_lock_timeout=5.0,
            now_ms_fn=lambda: clock["now"],
        )
        assert rep.status == "account_error_rate_limited"
        # Deferred exit + reconcile MUST schedule +900s (not +60s from earlier Review 503)!
        assert timers and 870 <= timers[-1] <= 930
        c_chk = conn(db_path=db_path, store_dir=store_dir)
        try:
            st_def = c_chk.execute("SELECT next_run_at, rate_limit_until FROM consumer_state WHERE id=1").fetchone()
            assert int(st_def["next_run_at"]) == t2_cons + 900_000
            assert st_def["rate_limit_until"] is None  # recovery was genuinely deferred!
        finally:
            c_chk.close()
    finally:
        lock_holder_release.set()

    # After lock release, reconcile replays idempotently and sets rate_limit_until + timer ~900s
    time.sleep(0.05)
    timers.clear()
    res2 = orig_sched(
        db_path=db_path,
        store_dir=store_dir,
        now_ms_fn=lambda: t2_cons + 1_000,
        run_cmd=_sim_cmd,
    )
    assert res2.ok and timers and 870 <= timers[-1] <= 930
    c_chk2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        st_rep = c_chk2.execute("SELECT next_run_at, rate_limit_until FROM consumer_state WHERE id=1").fetchone()
        assert int(st_rep["rate_limit_until"]) == t2_cons + 900_000
        assert int(st_rep["next_run_at"]) == t2_cons + 900_000

        # Negative test: a genuinely newer external update (updated_at >= fallback_outcome_at) IS preserved!
        with write_tx(c_chk2):
            c_chk2.execute(
                "UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL, next_run_at=?, updated_at=? WHERE id=1",
                (t0, t0),
            )
        ext_seq_neg: list[int] = []
        init_consumer_run(c_chk2, run_id="b42_neg", now_ms=t0, baseline_ext_seq_out=ext_seq_neg)
        t3_newer = t2_cons + 500
        newer_ext_next = t3_newer + 120_000
        with write_tx(c_chk2):
            c_chk2.execute(
                "UPDATE consumer_state SET external_schedule_seq = external_schedule_seq + 1, next_run_at = ?, updated_at = ? WHERE id = 1",
                (newer_ext_next, t3_newer),
            )
        merged_neg = finalize_consumer_run_exit(
            c_chk2,
            current_profile=cfg.analysis_profile,
            baseline_ext_seq=ext_seq_neg[0],
            finish_ms=t2_cons + 1_000,
            queue_status="account_error_rate_limited",
            fallback_next_run_at=t2_cons + 900_000,
            fallback_outcome_at=t2_cons,
        )
        assert merged_neg == newer_ext_next
    finally:
        c_chk2.close()
