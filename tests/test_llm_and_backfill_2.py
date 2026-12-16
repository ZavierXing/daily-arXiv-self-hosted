"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._llm_and_backfill_shared import *  # noqa: F401,F403


def test_b22_transport_phase_and_exponential_retry_delays(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B22: Distinguish pre-send rollback vs post-send/timeout/json attempt charges with exponential delays."""
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    # 1. Real codex 0.174.0 broken SSE -> network_post_send, attempt_count=1, exponential >=60s retry delay
    real_codex = Path("/home/ubuntu/.bun/bin/codex")
    if real_codex.is_file() and os.access(real_codex, os.X_OK):
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
            monkeypatch.delenv(k, raising=False)
        monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")

        class _BrokenSSE(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = b'event: response.created\ndata: {"type":"response.created","response":{"id":"r1"}}\n\n'
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body) + 500))
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()

            def log_message(self, *args: object) -> None:
                pass

        srv = HTTPServer(("127.0.0.1", 0), _BrokenSSE)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            real_home = _setup_codex_home(
                tmp_path / "real_sse_home",
                requires_openai_auth=False,
                env_key="CODEX_FIXTURE_TOKEN",
                base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                write_auth_json=False,
            )
            monkeypatch.setenv("LLM_PROVIDER", "codex")
            monkeypatch.setenv("CODEX_CLI_PATH", str(real_codex))
            monkeypatch.setenv("CODEX_HOME", str(real_home))
            monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
            monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
            monkeypatch.setenv("LLM_CALL_TIMEOUT", "15")
            monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "dummy")

            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                _seed_paper_row(c, "2612.93001", profile=prof, created_at=100)
            finally:
                c.close()

            t0 = int(time.time() * 1000)
            rep_sse = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
            assert rep_sse.jobs_retried == 1
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                j = c.execute(
                    "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93001'"
                ).fetchone()
                assert (j["status"], j["attempt_count"], j["error_class"]) == ("RETRY_WAIT", 1, "network_post_send")
                assert j["next_retry_at"] >= t0 + 60_000 - 1_000
            finally:
                c.close()
        finally:
            srv.shutdown()
            srv.server_close()

    # Refused loopback port on pinned 0.174.0 times out with ambiguous transport (0 POSTs, timeout, pre_send=False)
    import socket

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    dead_port = sock.getsockname()[1]
    try:
        dead_home = _setup_codex_home(
            tmp_path / "home_dead_port",
            requires_openai_auth=False,
            env_key="CODEX_FIXTURE_TOKEN",
            base_url=f"http://127.0.0.1:{dead_port}/v1",
            write_auth_json=False,
        )
        monkeypatch.setenv("CODEX_HOME", str(dead_home))
        monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "fixture-dummy")
        with pytest.raises(CodexError) as exc_dead:
            run_codex_exec("Reply OK", timeout=2)
        assert exc_dead.value.error_class == "timeout"
        assert exc_dead.value.account_level is False
        assert exc_dead.value.pre_send is False
    finally:
        sock.close()

    # 2. Durable independent consecutive pre_send streak (60s -> 120s -> 240s -> 480s -> 900s default ceiling),
    #    idempotent SIGKILL recovery on journal retry_at, streak reset on connectivity call, plus timeout/json delays.
    codex_home = _setup_codex_home(tmp_path / "fake_b22_home")
    mode_file = tmp_path / "b22_mode.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "codex_b22",
        f"""
import json, sys, time
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "pre_send":
    print(json.dumps({{"type": "error", "message": "dns error: failed to lookup address before sending"}}))
    sys.exit(1)
elif mode == "timeout":
    time.sleep(10)
elif mode == "bad_json":
    Path(out_path).write_text("UNSTRUCTURED_BROKEN_OUTPUT", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
elif mode == "ok":
    Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1")

    cfg_default = load_consumer_config(focus_path=isolated_env["focus_file"])
    assert cfg_default.retry_max_seconds == 900

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper_row(c, "2612.93002", profile=prof, created_at=200)
        _seed_paper_row(c, "2612.93003", profile=prof, created_at=300)
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93001'",
                (10_000_000_000_000,),
            )
            c.execute(
                "UPDATE analysis_jobs SET status='DEFERRED_QUOTA', next_retry_at=? WHERE arxiv_id='2612.93003'",
                (10_000_000_000_000,),
            )
    finally:
        c.close()

    # Fresh job hits 5 consecutive pre_send failures: 60s -> 120s -> 240s -> 480s -> 900s (15-min ceiling), attempt_count stays 0!
    mode_file.write_text("pre_send", encoding="utf-8")
    clock_ms = int(time.time() * 1000)
    for expected_delay_s in (60, 120, 240, 480, 900):
        cur_now = clock_ms
        rep_pre = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            now_ms_fn=lambda n=cur_now: n,
        )
        assert rep_pre.status == "account_error_network_pre_send"
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            j2 = c.execute(
                "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'"
            ).fetchone()
            assert (j2["status"], j2["attempt_count"], j2["error_class"]) == ("RETRY_WAIT", 0, "network_pre_send")
            assert j2["next_retry_at"] == cur_now + expected_delay_s * 1000
            st_row = c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()
            assert st_row["next_run_at"] <= cur_now + expected_delay_s * 1000
        finally:
            c.close()
        clock_ms = cur_now + expected_delay_s * 1000 + 1

    # Persisted pre_send retry_at survives SIGKILL before finalize_account_error and recovers idempotently at streak tier (900s)
    from consumer.queue import ClaimedJob, persist_attempt_outcome, record_consumer_attempts, recover_pending_account_outcomes
    from storage.locks import file_lock
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_row = c.execute("SELECT job_id, version, analysis_profile FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=1, worker_id='wk_s', lease_token=11, lease_until=? WHERE job_id=?",
                (clock_ms + 60_000, j2_row["job_id"]),
            )
        cj = ClaimedJob(
            job_id=j2_row["job_id"], arxiv_id="2612.93002", version=j2_row["version"],
            analysis_profile=j2_row["analysis_profile"], attempt_count=1, max_attempts=3,
            lease_token=11, lease_until=clock_ms + 60_000, worker_id="wk_s", run_id="rs", created_at=200,
        )
        amap = record_consumer_attempts(c, jobs=[cj], batch_id="b_presend_crash", now_ms=clock_ms)
        from consumer.queue import compute_account_error_retry_at
        expected_crash_retry = compute_account_error_retry_at(
            "network_pre_send", now_ms=clock_ms, conn=c, exclude_batch_id="b_presend_crash"
        )
        assert expected_crash_retry == clock_ms + 900_000
        persist_attempt_outcome(
            c, [amap[cj.job_id]], error_class="network_pre_send", retry_at=expected_crash_retry, now_ms=clock_ms
        )
        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=clock_ms + 50, expired_only=False) == 1
            assert recover_pending_account_outcomes(c, now_ms=clock_ms + 60, expired_only=False) == 0  # idempotent!
        j2_rec = c.execute("SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE job_id=?", (cj.job_id,)).fetchone()
        assert (j2_rec["status"], j2_rec["attempt_count"], j2_rec["next_retry_at"]) == ("RETRY_WAIT", 0, expected_crash_retry)

        # Hold 2612.93002 and wake 2612.93003 for timeout -> bad_json -> ok connectivity reset -> 60s pre_send
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93002'", (10_000_000_000_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93003'")
    finally:
        c.close()

    # timeout consumes 1 attempt (60s), bad_json consumes 2nd attempt (120s)
    mode_file.write_text("timeout", encoding="utf-8")
    t_to = int(time.time() * 1000)
    rep_to = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_to.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j3 = c.execute(
            "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93003'"
        ).fetchone()
        assert (j3["status"], j3["attempt_count"], j3["error_class"]) == ("RETRY_WAIT", 1, "timeout")
        assert j3["next_retry_at"] >= t_to + 60_000 - 2_000
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93003'", (int(time.time() * 1000) - 10,))
    finally:
        c.close()

    mode_file.write_text("bad_json", encoding="utf-8")
    t_js = int(time.time() * 1000)
    rep_js = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_js.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j3b = c.execute(
            "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93003'"
        ).fetchone()
        assert (j3b["status"], j3b["attempt_count"], j3b["error_class"]) == ("RETRY_WAIT", 2, "json")
        assert j3b["next_retry_at"] >= t_js + 120_000 - 1_000
        # Connectivity was proved by bad_json! Next pre_send on fresh 2612.93002 must reset to 60s!
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93003'", (10_000_000_000_000,))
            c.execute("UPDATE analysis_jobs SET next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()

    mode_file.write_text("pre_send", encoding="utf-8")
    reset_now = int(time.time() * 1000)
    rep_reset = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: reset_now
    )
    assert rep_reset.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_res = c.execute(
            "SELECT attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'"
        ).fetchone()
        assert j2_res["attempt_count"] == 0
        assert j2_res["next_retry_at"] == reset_now + 60_000
    finally:
        c.close()

    # HTTP 503 proves server connectivity and resets the streak -> 60s -> 60s (503) -> 60s (next pre_send),
    # whereas local pre-spawn OSError (connectivity_proved=False) does NOT reset the streak (60s -> spawn_503 -> 120s)!
    t_503 = reset_now + 60_001
    rep_http503 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_503,
        runner=lambda _j, _hb: (_ for _ in ()).throw(
            CodexError("unexpected status 503 Service Unavailable", error_class="service_unavailable", account_level=True, status_code=503)
        ),
    )
    assert rep_http503.status == "account_error_service_unavailable"
    t_after503 = t_503 + 60_001
    rep_after503 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_after503,
    )
    assert rep_after503.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_http = c.execute("SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        assert j2_http["next_retry_at"] == t_after503 + 60_000
    finally:
        c.close()

    # Now streak == 1; local pre_send spawn failure leaves streak at 1 -> next pre_send schedules 120s!
    t_spawn = t_after503 + 60_001
    rep_spawn = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_spawn,
        runner=lambda _j, _hb: (_ for _ in ()).throw(
            CodexError("Failed to spawn Codex CLI", error_class="service_unavailable", account_level=True, pre_send=True)
        ),
    )
    assert rep_spawn.status == "account_error_service_unavailable"
    t_after_spawn = t_spawn + 60_001
    rep_after_spawn = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_after_spawn,
    )
    assert rep_after_spawn.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_sp = c.execute("SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        assert j2_sp["next_retry_at"] == t_after_spawn + 120_000
    finally:
        c.close()

    # Ambiguous "limit reached" without explicit quota semantics enters suspected_quota (60s probe),
    # then explicit quota confirms 5h10m OR ordinary 429 falls back to 900s rate_limited!
    probe_cli = _write_fake_codex(
        tmp_path / "codex_probe",
        f"""
import json, sys
from pathlib import Path
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "suspected":
    print(json.dumps({{"type": "error", "message": "Temporary limit reached, please try again soon"}}))
    sys.exit(1)
elif mode == "confirm_quota":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "insufficient_quota", "status": 429, "message": "quota exhausted"}}}}))
    sys.exit(1)
elif mode == "fallback_429":
    print(json.dumps({{"type": "error", "message": "exceeded retry limit, last status: 429 Too Many Requests"}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("CODEX_CLI_PATH", str(probe_cli))
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=? WHERE id=1", (t_after_spawn + 10_000_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()

    mode_file.write_text("suspected", encoding="utf-8")
    t_sus = t_after_spawn + 200_000
    rep_sus = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_sus)
    assert rep_sus.status == "account_error_suspected_quota"
    assert rep_sus.cooldown_resume_at == t_sus + 60_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st_sus = c.execute("SELECT quota_resume_at, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert (st_sus["quota_resume_at"], st_sus["next_run_at"]) == (t_sus + 60_000, t_sus + 60_000)
        j_sus = c.execute("SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        assert (j_sus["status"], j_sus["attempt_count"], j_sus["next_retry_at"]) == ("DEFERRED_QUOTA", 0, t_sus + 60_000)
    finally:
        c.close()

    # Probe 1: 61s later confirms ordinary 429 -> rate_limited (900s)
    mode_file.write_text("fallback_429", encoding="utf-8")
    t_p1 = t_sus + 61_000
    rep_fb = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_p1)
    assert rep_fb.status == "account_error_rate_limited"
    assert rep_fb.cooldown_resume_at == t_p1 + 900_000

    # Reset and Probe 2: suspected_quota -> 61s later confirms explicit quota_exhausted -> 5h10m
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=? WHERE id=1", (t_p1 + 10_000_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()
    mode_file.write_text("suspected", encoding="utf-8")
    rep_sus2 = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_p1 + 1000)
    assert rep_sus2.status == "account_error_suspected_quota"
    mode_file.write_text("confirm_quota", encoding="utf-8")
    t_p2 = t_p1 + 62_000
    rep_q = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_p2)
    assert rep_q.status == "account_error_quota_exhausted"
    assert rep_q.cooldown_resume_at == t_p2 + 18_600_000

    # B22: 1) Superseded response (v1 -> v2 while v1 runner is active inside codex-account.lock) MUST STILL reset streak!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_exhausted_at=NULL, quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=? WHERE id=1", (t_p2 + 10_000,))
            c.execute("INSERT INTO schema_meta (key, value) VALUES ('consumer_pre_send_streak', '1') ON CONFLICT (key) DO UPDATE SET value='1'")
            c.execute("UPDATE analysis_jobs SET status='PENDING', attempt_count=0, next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()

    def _runner_supersede_v1(jobs_in: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        c_sup = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c_sup):
                c_sup.execute("UPDATE papers SET latest_version=2 WHERE arxiv_id='2612.93002'")
                c_sup.execute(
                    """INSERT INTO paper_versions (
                           arxiv_id, version, title, summary, authors_json, content_hash,
                           content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                       ) VALUES ('2612.93002', 2, 'Title v2', 'Summary v2', '["Bob"]', 'ch_sup_v2', 'arxiv_api', ?, ?, ?)""",
                    (t_p2 + 20_000, t_p2 + 20_000, t_p2 + 20_000),
                )
                c_sup.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.93002', 2, ?, 'PENDING', ?)",
                    (jobs_in[0].analysis_profile, t_p2 + 20_000),
                )
        finally:
            c_sup.close()
        return [
            JobSuccessOutput(
                job_id=jobs_in[0].job_id,
                input_hash="ih_v1",
                prompt_version=load_consumer_config(focus_path=isolated_env["focus_file"]).prompt_version,
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"v1","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
        ]

    t_sup = t_p2 + 30_000
    rep_sup = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=1),
        runner=_runner_supersede_v1,
        now_ms_fn=lambda: t_sup,
    )
    assert rep_sup.jobs_superseded == 1 and rep_sup.jobs_succeeded == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "0"
    finally:
        c.close()

    # Next pre_send on v2 must calculate 60s (NOT 120s)!
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    mode_file.write_text("pre_send", encoding="utf-8")
    t_v2_pre = t_sup + 5000
    rep_v2_pre = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_v2_pre
    )
    assert rep_v2_pre.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j_v2 = c.execute(
            "SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002' AND version=2"
        ).fetchone()
        assert j_v2["next_retry_at"] == t_v2_pre + 60_000
    finally:
        c.close()

    # B22: 2) Older post-lock complete_job() MUST NOT overwrite a later codex-account.lock holder's pre_send failure!
    import consumer.consumer as cc_mod
    from ai.llm import codex_session
    from consumer.queue import finalize_account_error, persist_attempt_outcome

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL WHERE id=1")
            c.execute("UPDATE analysis_jobs SET status='PENDING', attempt_count=0, next_retry_at=NULL WHERE arxiv_id='2612.93002' AND version=2")
    finally:
        c.close()

    orig_fin_sub = cc_mod._finalize_subcall_outputs
    interleaved_once = {"done": False}
    t_inter = t_v2_pre + 100_000

    def _interleave_review_pre_send_before_complete(c_conn, **kwargs):
        if not interleaved_once["done"]:
            interleaved_once["done"] = True
            # Another caller acquires codex-account.lock AFTER batch 1 released it and hits network_pre_send!
            c_other = conn(db_path=db_path, store_dir=store_dir)
            try:
                with codex_session(c_other, store_dir=store_dir, now_ms_fn=lambda: t_inter + 500):
                    with write_tx(c_other):
                        cur_r = c_other.execute(
                            """INSERT INTO llm_attempts (
                                   batch_id, source, job_id, arxiv_id, version, analysis_profile,
                                   run_id, worker_id, lease_token, started_at
                               ) VALUES ('rev_inter', 'api_review', NULL, '2612.93002', 2, 'review', 'req_int', 'req_int', NULL, ?)
                               RETURNING attempt_id""",
                            (t_inter + 500,),
                        ).fetchone()
                        rev_aid = int(cur_r["attempt_id"])
                    persist_attempt_outcome(
                        c_other, [rev_aid], error_class="network_pre_send", retry_at=t_inter + 60_500, now_ms=t_inter + 500, connectivity_proved=False
                    )
                    finalize_account_error(
                        c_other, error_class="network_pre_send", last_error="pre_send", jobs=(), attempt_ids=[rev_aid], retry_at=t_inter + 60_500, now_ms=t_inter + 500, schedule_source="api_review", connectivity_proved=False
                    )
            finally:
                c_other.close()
        return orig_fin_sub(c_conn, **kwargs)

    monkeypatch.setattr(cc_mod, "_finalize_subcall_outputs", _interleave_review_pre_send_before_complete)
    rep_int = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_inter,
        runner=lambda js, _hb: [
            JobSuccessOutput(
                job_id=js[0].job_id,
                input_hash="ih_v2",
                prompt_version=load_consumer_config(focus_path=isolated_env["focus_file"]).prompt_version,
                decision="INCLUDE",
                relevance=9,
                payload_json='{"tldr":"v2","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
        ],
    )
    monkeypatch.undo()
    assert rep_int.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Older Consumer's complete_job MUST NOT wipe Review's newer streak=1 back to 0!
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "1"
    finally:
        c.close()


def test_b23_mixed_legacy_import_empty_abstract_isolated_without_attempt(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B23: Legacy row lacking summary fails explicitly with 0 llm_attempts while valid neighbor completes."""
    from storage.legacy_import import import_legacy_jsonl

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    legacy_file = isolated_env["data_dir"] / "2026-12-07_AI_enhanced_English.jsonl"
    legacy_rows = [
        {
            "id": "2612.94001",
            "title": "Paper Missing Abstract",
            "summary": "",
            "authors": ["Alice"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "AI": {"tldr": "t", "motivation": "m", "method": "me", "result": "r", "conclusion": "c"},
            "relevance_score": 7,
        },
        {
            "id": "2612.94002",
            "title": "Paper With Abstract",
            "summary": "A concrete abstract with measured 2x speedup.",
            "authors": ["Bob"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "AI": {"tldr": "t", "motivation": "m", "method": "me", "result": "r", "conclusion": "c"},
            "relevance_score": 8,
        },
    ]
    legacy_file.write_text("\n".join(json.dumps(r) for r in legacy_rows) + "\n", encoding="utf-8")
    imp = import_legacy_jsonl(data_dir=isolated_env["data_dir"], db_path=db_path, store_dir=store_dir)
    assert imp.papers_inserted == 2

    # Switch focus -> backfill queues both under current profile
    isolated_env["focus_file"].write_text("Updated Focus For Backfill\n", encoding="utf-8")
    bf = enqueue_profile_backfill(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"]
    )
    assert bf.inserted == 2

    codex_home = _setup_codex_home(tmp_path / "codex_home")
    prompts_file = tmp_path / "b23_prompts.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "codex_b23",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
prompt = sys.stdin.read()
Path({str(prompts_file)!r}).write_text(prompt, encoding="utf-8")
assert "Paper Missing Abstract" not in prompt
assert "Paper With Abstract" in prompt
assert "ITEM 0" in prompt and "ITEM 1" not in prompt
Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    rep = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep.status == "completed"
    assert rep.jobs_failed == 1
    assert rep.jobs_succeeded == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j_bad = c.execute(
            "SELECT status, error_class FROM analysis_jobs WHERE arxiv_id='2612.94001'"
        ).fetchone()
        assert (j_bad["status"], j_bad["error_class"]) == ("FAILED", "invalid_input")
        assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE arxiv_id='2612.94001'").fetchone()[0] == 0

        j_ok = c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.94002'").fetchone()
        assert j_ok["status"] == "SUCCEEDED"
        att_ok = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE arxiv_id='2612.94002'").fetchone()
        assert att_ok["outcome"] == "success" and att_ok["consumed_at"] is not None
    finally:
        c.close()

    # All-invalid batch makes 0 CLI launches and leaves 0 llm_attempts
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        prof = get_analysis_profile(isolated_env["focus_file"])
        _seed_paper_row(c, "2612.94003", title="No Abs", summary="", profile=prof, created_at=2000)
    finally:
        c.close()
    prompts_file.unlink()
    rep_all_bad = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_all_bad.jobs_failed == 1
    assert not prompts_file.exists()
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE arxiv_id='2612.94003'").fetchone()[0] == 0
    finally:
        c.close()


def test_task10_max_papers_batch_split_cooldown_and_crash_recovery(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """task10: MAX_PAPERS_PER_TRIGGER (7->5+2), 5->2+3 split to depth 3, inter-batch cooldown, and missing outcome IS NULL recovery."""
    from consumer.queue import ClaimedJob, recover_expired_leases

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    # 1. MAX_PAPERS_PER_TRIGGER=7 (5+2) + recursive split 5 -> 2+3 -> (2 succeeds, 3 splits 1+2)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(9):
            _seed_paper_row(c, f"2612.9500{i}", profile=prof, created_at=1000 + i)
    finally:
        c.close()

    call_batches: list[list[str]] = []

    def _split_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        aids = [j.arxiv_id for j in jobs]
        call_batches.append(aids)
        if len(jobs) == 5 and aids[0] == "2612.95000":
            raise CodexError("too many tokens", error_class="batch_context_limit", account_level=False)
        if len(jobs) == 3:
            raise CodexError("output limit", error_class="batch_output_limit", account_level=False)
        if len(jobs) == 1 and aids[0] == "2612.95002":
            raise CodexError("single item output limit", error_class="batch_output_limit", account_level=False)
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ]

    cfg_7 = load_consumer_config(
        focus_path=isolated_env["focus_file"],
        llm_batch_size=5,
        max_papers_per_trigger=7,
    )
    rep_7 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_7, runner=_split_runner)
    assert rep_7.claimed == 7
    assert rep_7.jobs_succeeded == 6
    assert rep_7.jobs_failed == 1  # 2612.95002 became paper_output_limit FAILED
    # Calls: 5 -> split (2, 3) -> 3 split (1, 2) -> next claim (2) = 7 unique papers!
    assert call_batches == [
        ["2612.95000", "2612.95001", "2612.95002", "2612.95003", "2612.95004"],
        ["2612.95000", "2612.95001"],
        ["2612.95002", "2612.95003", "2612.95004"],
        ["2612.95002"],
        ["2612.95003", "2612.95004"],
        ["2612.95005", "2612.95006"],
    ]

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # 2612.95002 failed with paper_output_limit; 95007 & 95008 remained PENDING due to cap=7
        assert c.execute("SELECT status, error_class FROM analysis_jobs WHERE arxiv_id='2612.95002'").fetchone()[:] == ("FAILED", "paper_output_limit")
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.95007'").fetchone()[0] == "PENDING"
        # B0 split attempts closed as terminal batch_context_limit; winning B1 attempt closed as success
        outcomes_0 = [
            r[0] for r in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id='2612.95000' ORDER BY attempt_id").fetchall()
        ]
        assert outcomes_0 == ["batch_context_limit", "success"]
        # Unique batch_ids per actual call
        batch_ids_2 = [
            r[0] for r in c.execute("SELECT batch_id FROM llm_attempts WHERE arxiv_id='2612.95003' ORDER BY attempt_id").fetchall()
        ]
        assert len(batch_ids_2) == 3 and len(set(batch_ids_2)) == 3
    finally:
        c.close()

    # 2. Depth-3 cap conversion (8 -> 4 -> 2 -> 1 at depth 3 -> paper_context_limit FAILED)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(8):
            _seed_paper_row(c, f"2612.9600{i}", profile=prof, created_at=2000 + i)
    finally:
        c.close()

    cfg_10 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=8, max_papers_per_trigger=10)
    rep_depth = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_10,
        runner=lambda _j, _hb: (_ for _ in ()).throw(
            CodexError("still too big", error_class="batch_context_limit", account_level=False)
        ),
    )
    assert rep_depth.jobs_failed == 8

    # 3. B1 succeeds, interleaved API writes rate_limit_until before B2 enters ConsumerAccountSession -> B1 SUCCEEDED, B2 released with 0 attempts!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.9700{i}", profile=prof, created_at=3000 + i)
    finally:
        c.close()

    interleave_calls: list[list[str]] = []

    def _b1_ok_then_api_cooldown(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        aids = [j.arxiv_id for j in jobs]
        interleave_calls.append(aids)
        if len(jobs) == 5:
            raise CodexError("split me", error_class="batch_context_limit", account_level=False)
        assert len(jobs) == 2
        # Simulate API Review acquiring codex-account.lock after B1 finishes and writing rate_limit_until
        c_api = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c_api):
                c_api.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
                c_api.execute(
                    "UPDATE consumer_state SET rate_limit_until=?, next_run_at=? WHERE id=1",
                    (int(time.time() * 1000) + 600_000, int(time.time() * 1000) + 600_000),
                )
        finally:
            c_api.close()
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=9,
                payload_json='{"tldr":"b1_ok"}',
            )
            for j in jobs
        ]

    cfg_5 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5, max_papers_per_trigger=30)
    rep_inter = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_b1_ok_then_api_cooldown)
    assert rep_inter.status == "paused_rate_limit"
    assert rep_inter.jobs_succeeded == 2
    assert interleave_calls == [
        ["2612.97000", "2612.97001", "2612.97002", "2612.97003", "2612.97004"],
        ["2612.97000", "2612.97001"],
    ]  # B2 NEVER entered runner!

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9700{i}",)).fetchone()[0] == "SUCCEEDED"
        for i in (2, 3, 4):
            r = c.execute(
                "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9700{i}",)
            ).fetchone()
            assert (r["status"], r["attempt_count"]) == ("RETRY_WAIT", 0)
    finally:
        c.close()

    # 4. B1 succeeds, B2 hits quota -> B1 stays SUCCEEDED, B2 rolls back without consuming attempt;
    #    plus missing outcome IS NULL recovery releases unstarted siblings with 0 attempts consumed!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now_ms = int(time.time() * 1000)
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=?, quota_resume_at=NULL WHERE id=1", (now_ms + 600_000,))
            # Unstarted sibling 2612.97002 (at attempt_count=3, max_attempts=3, NO outcome IS NULL row!)
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3, worker_id='w_sigkill', lease_token=7, lease_until=? "
                "WHERE arxiv_id='2612.97002'",
                (now_ms - 10,),
            )
            # Active crashed job 2612.97003 (at attempt_count=3, max_attempts=3, WITH outcome IS NULL row!)
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3, worker_id='w_sigkill', lease_token=8, lease_until=? "
                "WHERE arxiv_id='2612.97003'",
                (now_ms - 10,),
            )
            j3_id = c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.97003'").fetchone()[0]
            c.execute(
                """INSERT INTO llm_attempts (
                    batch_id, source, job_id, arxiv_id, version, analysis_profile,
                    run_id, worker_id, lease_token, started_at
                ) VALUES ('b_crash', 'consumer', ?, '2612.97003', 1, ?, 'r_sig', 'w_sigkill', 8, 900)""",
                (j3_id, prof),
            )
        recover_expired_leases(c, current_profile=prof, now_ms=now_ms)
        r_unstarted = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.97002'").fetchone()
        assert (r_unstarted["status"], r_unstarted["attempt_count"]) == ("RETRY_WAIT", 2)  # NOT FAILED!
        r_crashed = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.97003'").fetchone()
        assert (r_crashed["status"], r_crashed["attempt_count"]) == ("FAILED", 3)

        # 5. B1 succeeds and B2 hits quota_exhausted -> B1 stays SUCCEEDED with B1 attempt_id, B2 rolls back DEFERRED_QUOTA (0 attempts)
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL, next_run_at=NULL WHERE id=1")
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.9800{i}", profile=prof, created_at=4000 + i)
    finally:
        c.close()

    def _b1_ok_b2_quota(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        if len(jobs) == 5:
            raise CodexError("split 5->2+3", error_class="batch_context_limit", account_level=False)
        if len(jobs) == 2:
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash=f"ih_{j.arxiv_id}",
                    prompt_version="structured-en-v2",
                    decision="INCLUDE",
                    relevance=9,
                    payload_json='{"tldr":"b1_ok"}',
                )
                for j in jobs
            ]
        raise CodexError("quota exhausted", error_class="quota_exhausted", account_level=True)

    rep_qsplit = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_b1_ok_b2_quota)
    assert rep_qsplit.status == "account_error_quota_exhausted"
    assert rep_qsplit.jobs_succeeded == 2
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9800{i}",)).fetchone()[0] == "SUCCEEDED"
        for i in (2, 3, 4):
            r = c.execute(
                "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9800{i}",)
            ).fetchone()
            assert (r["status"], r["attempt_count"]) == ("DEFERRED_QUOTA", 0)

        # 6. MAX_PAPERS_PER_TRIGGER=10 and 30 caps
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL, next_run_at=NULL WHERE id=1")
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(35):
            _seed_paper_row(c, f"2612.{99000 + i:05d}", profile=prof, created_at=5000 + i)
    finally:
        c.close()

    def _ok_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ]

    cfg_cap10 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5, max_papers_per_trigger=10)
    assert run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_cap10, runner=_ok_runner).claimed == 10
    # Remaining 25 < 30, so cap 30 claims all 25; test explicit 30 on 32 papers
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(32):
            _seed_paper_row(c, f"2612.{99100 + i:05d}", profile=prof, created_at=6000 + i)
    finally:
        c.close()
    cfg_cap30 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5, max_papers_per_trigger=30)
    assert run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_cap30, runner=_ok_runner).claimed == 30

    # 7. Real SIGKILL before B2's inter-batch cooldown release commits -> next startup recovers B2 with 0 attempts consumed!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.9950{i}", profile=prof, created_at=7000 + i)
    finally:
        c.close()

    repo_root = Path(__file__).resolve().parent.parent
    sigkill_script = tmp_path / "b2_sigkill_probe.py"
    sigkill_script.write_text(
        (
            "import os, signal, sys, time\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "import consumer.queue as cq\n"
            "import consumer.consumer as cc\n"
            "from ai.llm import CodexError\n"
            "from consumer.config import load_consumer_config\n"
            "from consumer.consumer import JobSuccessOutput, run_consumer_once\n"
            "from storage.db import conn, write_tx\n"
            "def _kill_on_release(*a, **kw):\n"
            "    os.kill(os.getpid(), signal.SIGKILL)\n"
            "cc.release_unstarted_sibling_jobs = _kill_on_release\n"
            "cq.release_unstarted_sibling_jobs = _kill_on_release\n"
            "def _runner(jobs, _hb):\n"
            "    if len(jobs) == 5:\n"
            "        raise CodexError('split', error_class='batch_context_limit', account_level=False)\n"
            "    c_api = conn(db_path=sys.argv[1], store_dir=sys.argv[2])\n"
            "    with write_tx(c_api):\n"
            "        c_api.execute('INSERT OR IGNORE INTO consumer_state (id) VALUES (1)')\n"
            "        c_api.execute('UPDATE consumer_state SET rate_limit_until=? WHERE id=1', (int(time.time()*1000) + 600_000,))\n"
            "    c_api.close()\n"
            "    return [JobSuccessOutput(job_id=j.job_id, input_hash=f'ih_{j.arxiv_id}', prompt_version='structured-en-v2', decision='INCLUDE', relevance=8, payload_json='{\"tldr\":\"ok\"}') for j in jobs]\n"
            "cfg = load_consumer_config(focus_path=sys.argv[3], llm_batch_size=5, job_lease_seconds=4, lease_heartbeat_seconds=1, heartbeat_safety_margin_seconds=2)\n"
            "run_consumer_once(db_path=sys.argv[1], store_dir=sys.argv[2], config=cfg, runner=_runner)\n"
        ),
        encoding="utf-8",
    )
    p_kill = subprocess.run(
        [sys.executable, str(sigkill_script), str(db_path), str(store_dir), str(isolated_env["focus_file"])],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_kill.returncode == -9  # SIGKILLed right before release commit!

    # Wait briefly past the 4s lease, then run next Consumer startup recovery
    time.sleep(4.2)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # B1 already committed SUCCEEDED; B2 stayed PROCESSING with 0 open outcome IS NULL rows
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='SUCCEEDED'").fetchone()[0] == 2
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='PROCESSING'").fetchone()[0] == 3
    finally:
        c.close()

    rep_rec = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_ok_runner)
    assert rep_rec.status == "paused_rate_limit"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (2, 3, 4):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9950{i}",)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("RETRY_WAIT", 0)
    finally:
        c.close()


def test_b24_real_codex_limit_split_5_to_2_3_and_singleton(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B24: Real codex 0.174.0 HTTP 400 context/max_tokens triggers 5->2+3 splitting, singleton FAILED audit, and unrelated 400 unknown."""
    real_codex = Path("/home/ubuntu/.bun/bin/codex")
    if not real_codex.is_file() or not os.access(real_codex, os.X_OK):
        pytest.skip("Real codex CLI not installed at /home/ubuntu/.bun/bin/codex")

    import re
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")

    state: dict[str, Any] = {"mode": "context_length_exceeded", "post_sizes": []}

    def _extract_prompt_item_indices(raw_body: bytes) -> list[int]:
        payload = json.loads(raw_body.decode("utf-8"))
        texts: list[str] = []
        for entry in payload.get("input", []):
            if isinstance(entry, dict) and entry.get("role") == "user":
                for part in entry.get("content", []):
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        texts.append(part["text"])
        joined = "\n".join(texts)
        found = [int(m) for m in re.findall(r"(?m)^ITEM (\d+)\nTitle:", joined)]
        return found

    def _send_sse_markers(handler: BaseHTTPRequestHandler, count: int) -> None:
        text = "\n\n".join(_make_item_block(i) for i in range(count))
        item_obj = {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        }
        events = [
            ("response.created", {"type": "response.created", "response": {"id": "resp_1", "status": "in_progress"}}),
            ("response.output_item.added", {"type": "response.output_item.added", "output_index": 0, "item": item_obj}),
            ("response.output_text.delta", {"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": text}),
            ("response.output_item.done", {"type": "response.output_item.done", "output_index": 0, "item": item_obj}),
            (
                "response.completed",
                {
                    "type": "response.completed",
                    "response": {
                        "id": "resp_1",
                        "status": "completed",
                        "output": [item_obj],
                        "usage": {"input_tokens": 10, "output_tokens": 20, "total_tokens": 30},
                    },
                },
            ),
        ]
        sse_bytes = "".join(
            f"event: {ev_name}\ndata: {json.dumps(ev_payload)}\n\n" for ev_name, ev_payload in events
        ).encode("utf-8")
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Content-Length", str(len(sse_bytes)))
        handler.end_headers()
        handler.wfile.write(sse_bytes)
        handler.wfile.flush()

    def _send_sse_incomplete_max_output_tokens(handler: BaseHTTPRequestHandler) -> None:
        item_obj = {
            "id": "msg_inc",
            "type": "message",
            "role": "assistant",
            "status": "incomplete",
            "content": [{"type": "output_text", "text": "@@ITEM 0@@\n", "annotations": []}],
        }
        events = [
            ("response.created", {"type": "response.created", "response": {"id": "resp_inc", "status": "in_progress"}}),
            ("response.output_item.added", {"type": "response.output_item.added", "output_index": 0, "item": item_obj}),
            (
                "response.incomplete",
                {
                    "type": "response.incomplete",
                    "response": {
                        "id": "resp_inc",
                        "status": "incomplete",
                        "incomplete_details": {"reason": "max_output_tokens"},
                        "output": [item_obj],
                    },
                },
            ),
        ]
        sse_bytes = "".join(
            f"event: {ev_name}\ndata: {json.dumps(ev_payload)}\n\n" for ev_name, ev_payload in events
        ).encode("utf-8")
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Content-Length", str(len(sse_bytes)))
        handler.end_headers()
        handler.wfile.write(sse_bytes)
        handler.wfile.flush()

    class _LimitHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            raw_len = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(raw_len)
            indices = _extract_prompt_item_indices(raw_body)
            n = len(indices)
            state["post_sizes"].append(n)
            m = state["mode"]
            fail_singleton = bool(state.get("fail_singleton", False))
            if n >= 5 or fail_singleton:
                if m == "sse_max_output_tokens":
                    _send_sse_incomplete_max_output_tokens(self)
                    return
                if m == "context_length_exceeded":
                    body = json.dumps(
                        {"error": {"message": "context limit exceeded", "type": "invalid_request_error", "code": "context_length_exceeded"}}
                    ).encode()
                elif m == "max_tokens_exceeded":
                    body = json.dumps(
                        {"error": {"message": "max tokens exceeded", "type": "invalid_request_error", "code": "max_tokens_exceeded"}}
                    ).encode()
                else:
                    body = json.dumps(
                        {"error": {"message": "bad request", "type": "invalid_request_error", "code": "invalid_request_error"}}
                    ).encode()
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            _send_sse_markers(self, n)

        def log_message(self, *args: object) -> None:
            pass

    srv = HTTPServer(("127.0.0.1", 0), _LimitHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        real_home = _setup_codex_home(
            tmp_path / "b24_real_home",
            requires_openai_auth=False,
            env_key="CODEX_FIXTURE_TOKEN",
            base_url=f"http://127.0.0.1:{srv.server_port}/v1",
            write_auth_json=False,
        )
        monkeypatch.setenv("LLM_PROVIDER", "codex")
        monkeypatch.setenv("CODEX_CLI_PATH", str(real_codex))
        monkeypatch.setenv("CODEX_HOME", str(real_home))
        monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
        monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
        monkeypatch.setenv("LLM_CALL_TIMEOUT", "30")
        monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "dummy")

        db_path = isolated_env["db_path"]
        store_dir = isolated_env["store_dir"]
        initialize_database(db_path=db_path, store_dir=store_dir)
        prof = get_analysis_profile(isolated_env["focus_file"])
        cfg = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5)

        for idx, (limit_mode, exp_parent_cls) in enumerate(
            (
                ("context_length_exceeded", "batch_context_limit"),
                ("max_tokens_exceeded", "batch_output_limit"),
                ("sse_max_output_tokens", "batch_output_limit"),
            )
        ):
            state["mode"] = limit_mode
            state["fail_singleton"] = False
            state["post_sizes"] = []

            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                with write_tx(c):
                    c.execute("DELETE FROM publisher_dirty_dates")
                    c.execute("DELETE FROM llm_attempts")
                    c.execute("DELETE FROM analysis_results")
                    c.execute("DELETE FROM analysis_jobs")
                    c.execute("DELETE FROM paper_versions")
                    c.execute("DELETE FROM papers")
                for i in range(5):
                    _seed_paper_row(c, f"2612.{81000 + idx * 10 + i:05d}", profile=prof, created_at=100 + i)
            finally:
                c.close()

            rep = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)
            assert rep.status == "completed"
            assert rep.jobs_succeeded == 5
            assert state["post_sizes"] == [5, 2, 3]

            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='SUCCEEDED'").fetchone()[0] == 5
                assert c.execute("SELECT COUNT(*) FROM analysis_results").fetchone()[0] == 5
                bids = [r[0] for r in c.execute("SELECT DISTINCT batch_id FROM llm_attempts ORDER BY batch_id").fetchall()]
                assert len(bids) == 3
                parent_rows = c.execute(
                    "SELECT outcome, consumed_at FROM llm_attempts WHERE error_class = ?",
                    (exp_parent_cls,),
                ).fetchall()
                assert len(parent_rows) == 5 and all(r["outcome"] == exp_parent_cls and r["consumed_at"] is not None for r in parent_rows)
                child_rows = c.execute(
                    "SELECT outcome, consumed_at FROM llm_attempts WHERE outcome = 'success'"
                ).fetchall()
                assert len(child_rows) == 5 and all(r["consumed_at"] is not None for r in child_rows)
            finally:
                c.close()

        # Singleton limits (context + output) vs unrelated 400 invalid_request_error -> unknown RETRY_WAIT
        state["fail_singleton"] = True
        for sing_mode, exp_status, exp_cls, aid in (
            ("context_length_exceeded", "FAILED", "paper_context_limit", "2612.81101"),
            ("max_tokens_exceeded", "FAILED", "paper_output_limit", "2612.81102"),
            ("sse_max_output_tokens", "FAILED", "paper_output_limit", "2612.81104"),
            ("invalid_request_error", "RETRY_WAIT", "unknown", "2612.81103"),
        ):
            state["mode"] = sing_mode
            state["post_sizes"] = []
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                with write_tx(c):
                    c.execute("DELETE FROM llm_attempts")
                    c.execute("DELETE FROM analysis_jobs")
                    c.execute("DELETE FROM paper_versions")
                    c.execute("DELETE FROM papers")
                _seed_paper_row(c, aid, profile=prof, created_at=900)
            finally:
                c.close()

            rep_s = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)
            assert state["post_sizes"] == [1]
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                j = c.execute(
                    "SELECT status, error_class, attempt_count FROM analysis_jobs WHERE arxiv_id=?",
                    (aid,),
                ).fetchone()
                assert (j["status"], j["error_class"], j["attempt_count"]) == (exp_status, exp_cls, 1)
                att = c.execute(
                    "SELECT outcome, error_class, finished_at, outcome_at, consumed_at FROM llm_attempts WHERE arxiv_id=?",
                    (aid,),
                ).fetchone()
                assert att["outcome"] == exp_cls and att["error_class"] == exp_cls
                assert att["finished_at"] is not None and att["outcome_at"] is not None and att["consumed_at"] is not None
            finally:
                c.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_b25_child_runner_exception_depth_ceiling_and_cap_validation(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B25 & Mainline Gap #1: Child runner exception leaves siblings uncharged; multi-paper depth leaf releases without FAILED; cap validation."""
    from consumer.config import ConsumerConfigError
    from consumer.consumer import ConsumerRuntimeError
    from consumer.queue import ClaimedJob

    # 1. MAX_PAPERS_PER_TRIGGER unset/empty = unlimited; 0/neg/nonint fail startup
    for unset_val in (None, ""):
        if unset_val is None:
            monkeypatch.delenv("MAX_PAPERS_PER_TRIGGER", raising=False)
        else:
            monkeypatch.setenv("MAX_PAPERS_PER_TRIGGER", unset_val)
        assert load_consumer_config(focus_path=isolated_env["focus_file"]).max_papers_per_trigger is None
    for bad_val in ("0", "-1", "-5", "abc", "1.5"):
        monkeypatch.setenv("MAX_PAPERS_PER_TRIGGER", bad_val)
        with pytest.raises(ConsumerConfigError):
            load_consumer_config(focus_path=isolated_env["focus_file"])
    monkeypatch.delenv("MAX_PAPERS_PER_TRIGGER", raising=False)

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    # 2. B25: 5 -> 2+3 where 2-paper child raises RuntimeError at MAX_JOB_ATTEMPTS=3 (pre-loaded attempt_count=2)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(5):
            _seed_paper_row(c, f"2612.8200{i}", profile=prof, created_at=100 + i)
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET attempt_count=2, max_attempts=3")
    finally:
        c.close()

    calls: list[list[str]] = []

    def _child_raises(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        calls.append([j.arxiv_id for j in jobs])
        if len(jobs) == 5:
            raise CodexError("split 5", error_class="batch_context_limit", account_level=False)
        if len(jobs) == 2:
            raise RuntimeError("unexpected boom in 2-paper child")
        raise AssertionError("Uncalled 3-paper sibling MUST NOT run")

    cfg_5 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5)
    with pytest.raises(ConsumerRuntimeError, match="unexpected boom"):
        run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_child_raises)
    assert [len(b) for b in calls] == [5, 2]

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            r = c.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8200{i}",)).fetchone()
            assert (r["status"], r["attempt_count"], r["error_class"]) == ("FAILED", 3, "unknown")
            atts = [x[0] for x in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id=? ORDER BY attempt_id", (f"2612.8200{i}",)).fetchall()]
            assert atts == ["batch_context_limit", "unknown"]
        for i in (2, 3, 4):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8200{i}",)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("PENDING", 2)
            atts = [x[0] for x in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id=? ORDER BY attempt_id", (f"2612.8200{i}",)).fetchall()]
            assert atts == ["batch_context_limit"]  # 0 new attempt rows!
    finally:
        c.close()

    # Siblings remain eligible on next trigger and succeed cleanly!
    rep_sib = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_5,
        runner=lambda jobs, _hb: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ],
    )
    assert rep_sib.claimed == 3 and rep_sib.jobs_succeeded == 3

    # 3. Depth-3 multi-paper leaf (LLM_BATCH_SIZE=16: 16 -> 8+8 -> 4+4 -> 2+2 leaves) + mixed nested outcomes
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(16):
            _seed_paper_row(c, f"2612.{83000 + i:05d}", profile=prof, created_at=200 + i)
    finally:
        c.close()

    cfg_16 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=16)
    leaf_sizes: list[int] = []

    def _depth_leaf_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        leaf_sizes.append(len(jobs))
        aids = [j.arxiv_id for j in jobs]
        if len(jobs) == 2 and aids == ["2612.83000", "2612.83001"]:
            # First 2-paper depth-3 leaf succeeds cleanly while remaining 2-paper leaves stay blocked
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash=f"ih_{j.arxiv_id}",
                    prompt_version="structured-en-v2",
                    decision="INCLUDE",
                    relevance=8,
                    payload_json='{"tldr":"ok"}',
                )
                for j in jobs
            ]
        raise CodexError("too large at depth", error_class="batch_context_limit", account_level=False)

    rep_16 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_16, runner=_depth_leaf_runner)
    assert rep_16.status == "completed"
    assert rep_16.jobs_succeeded == 2
    assert rep_16.jobs_failed == 0
    assert leaf_sizes.count(2) == 8

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(2, 16):
            r = c.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id=?", (f"2612.{83000 + i:05d}",)).fetchone()
            assert (r["status"], r["attempt_count"], r["error_class"]) == ("PENDING", 0, "split_depth_limit")
            atts = [x[0] for x in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id=?", (f"2612.{83000 + i:05d}",)).fetchall()]
            assert len(atts) == 4 and all(x == "batch_context_limit" for x in atts)
    finally:
        c.close()

    # 4. Unlimited MAX_PAPERS_PER_TRIGGER processes >30 papers in a single trigger
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(34):
            _seed_paper_row(c, f"2612.{84000 + i:05d}", profile=prof, created_at=300 + i)
    finally:
        c.close()

    rep_unlim = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=10),
        runner=lambda jobs, _hb: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ],
    )
    assert rep_unlim.claimed == 34 and rep_unlim.jobs_succeeded == 34


def test_task10_split_sibling_sigkill_before_and_after_expiry_with_lock_contention(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """Gap #2: Durable fenced sibling release on SIGKILL after child-1 503/quota recovers before AND after expiry, plus release-tx fault & account lock."""
    from consumer.queue import ClaimedJob

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])
    repo_root = Path(__file__).resolve().parent.parent

    def _ok_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ]

    # Part A & B: 5 -> 2+3, child 1 hits 503 (immediate recovery BEFORE lease expiry) and quota_exhausted (recovery AFTER expiry)
    for err_cls, exp_status, wait_expiry in (
        ("service_unavailable", "RETRY_WAIT", False),
        ("quota_exhausted", "DEFERRED_QUOTA", True),
    ):
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c):
                c.execute("DELETE FROM consumer_state")
                c.execute("DELETE FROM llm_attempts")
                c.execute("DELETE FROM analysis_results")
                c.execute("DELETE FROM analysis_jobs")
                c.execute("DELETE FROM paper_versions")
                c.execute("DELETE FROM papers")
            for i in range(5):
                _seed_paper_row(c, f"2612.{85000 + i:05d}", profile=prof, created_at=100 + i)
        finally:
            c.close()

        kill_script = tmp_path / f"kill_{err_cls}.py"
        kill_script.write_text(
            (
                "import os, signal, sys\n"
                f"sys.path.insert(0, {str(repo_root)!r})\n"
                "import consumer.queue as cq\n"
                "from ai.llm import CodexError\n"
                "from consumer.config import load_consumer_config\n"
                "from consumer.consumer import run_consumer_once\n"
                "def _kill_finalize(*a, **kw):\n"
                "    os.kill(os.getpid(), signal.SIGKILL)\n"
                "cq.finalize_account_error = _kill_finalize\n"
                "def _runner(jobs, _hb):\n"
                "    if len(jobs) == 5:\n"
                "        raise CodexError('split 5', error_class='batch_context_limit', account_level=False)\n"
                f"    raise CodexError('acct {err_cls}', error_class={err_cls!r}, account_level=True)\n"
                "cfg = load_consumer_config(focus_path=sys.argv[3], llm_batch_size=5, job_lease_seconds=4, lease_heartbeat_seconds=1, heartbeat_safety_margin_seconds=2)\n"
                "run_consumer_once(db_path=sys.argv[1], store_dir=sys.argv[2], config=cfg, runner=_runner)\n"
            ),
            encoding="utf-8",
        )
        p = subprocess.run(
            [sys.executable, str(kill_script), str(db_path), str(store_dir), str(isolated_env["focus_file"])],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert p.returncode == -9

        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            # persist_attempt_outcome wrote child 1 (2 rows) AND consumer_sibling_release (3 rows) in 1 tx!
            assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE source='consumer' AND outcome=?", (err_cls,)).fetchone()[0] == 2
            sib_rows = c.execute("SELECT outcome, retry_at, consumed_at FROM llm_attempts WHERE source='consumer_sibling_release'").fetchall()
            assert len(sib_rows) == 3 and all(r["outcome"] == err_cls and r["retry_at"] is not None and r["consumed_at"] is None for r in sib_rows)
            persisted_retry_at = int(sib_rows[0]["retry_at"])
        finally:
            c.close()

        if wait_expiry:
            time.sleep(4.2)

        rep_next = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5),
            runner=_ok_runner,
        )
        # Immediately BEFORE expiry (service_unavailable -> future RETRY_WAIT = idle, 0 jobs claimed) and AFTER expiry (quota -> paused_quota):
        assert rep_next.claimed == 0
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            for i in range(5):
                r = c.execute(
                    "SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id=?",
                    (f"2612.{85000 + i:05d}",),
                ).fetchone()
                assert (r["status"], r["attempt_count"], r["next_retry_at"]) == (exp_status, 0, persisted_retry_at)
            assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE consumed_at IS NULL AND outcome IS NOT NULL").fetchone()[0] == 0
        finally:
            c.close()

    # Part C: Fault injection INSIDE release_unstarted_sibling_jobs write transaction before COMMIT + second codex-account.lock holder between child calls!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM consumer_state")
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.8600{i}", profile=prof, created_at=500 + i)
    finally:
        c.close()

    contend_script = tmp_path / "contend_account_lock.py"
    contend_script.write_text(
        (
            "import sys, time\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "from storage.db import conn, write_tx\n"
            "from storage.locks import file_lock\n"
            "with file_lock('codex-account', store_dir=sys.argv[2], blocking=False):\n"
            "    ca = conn(db_path=sys.argv[1], store_dir=sys.argv[2])\n"
            "    with write_tx(ca):\n"
            "        ca.execute('INSERT OR IGNORE INTO consumer_state (id) VALUES (1)')\n"
            "        ca.execute('UPDATE consumer_state SET rate_limit_until=? WHERE id=1', (int(time.time()*1000)+600_000,))\n"
            "    ca.close()\n"
        ),
        encoding="utf-8",
    )

    lock_fault_script = tmp_path / "kill_inside_release_tx.py"
    lock_fault_script.write_text(
        (
            "import os, signal, sqlite3, subprocess, sys, time\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "import consumer.consumer as cc\n"
            "import consumer.queue as cq\n"
            "from ai.llm import CodexError\n"
            "from consumer.config import load_consumer_config\n"
            "from consumer.consumer import ConsumerAccountSession, JobSuccessOutput, run_consumer_once\n"
            "orig_release = cq.release_unstarted_sibling_jobs\n"
            "class _KillBeforeCommitConn:\n"
            "    def __init__(self, inner):\n"
            "        self._inner = inner\n"
            "    def __getattr__(self, name):\n"
            "        return getattr(self._inner, name)\n"
            "    def execute(self, sql, params=()):\n"
            "        if str(sql).strip().upper() == 'COMMIT':\n"
            "            os.kill(os.getpid(), signal.SIGKILL)\n"
            "        return self._inner.execute(sql, params)\n"
            "def _wrapped_release(c, jobs, **kw):\n"
            "    return orig_release(_KillBeforeCommitConn(c), jobs, **kw)\n"
            "cq.release_unstarted_sibling_jobs = _wrapped_release\n"
            "cc.release_unstarted_sibling_jobs = _wrapped_release\n"
            "enter_n = [0]\n"
            "orig_enter = ConsumerAccountSession.__enter__\n"
            "def _wait_contender_enter(self):\n"
            "    enter_n[0] += 1\n"
            "    if enter_n[0] == 3:\n"
            f"        subprocess.run([sys.executable, {str(contend_script)!r}, sys.argv[1], sys.argv[2]], check=True, timeout=10)\n"
            "    return orig_enter(self)\n"
            "ConsumerAccountSession.__enter__ = _wait_contender_enter\n"
            "def _runner(jobs, _hb):\n"
            "    if len(jobs) == 5:\n"
            "        raise CodexError('split 5', error_class='batch_context_limit', account_level=False)\n"
            "    return [JobSuccessOutput(job_id=j.job_id, input_hash=f'ih_{j.arxiv_id}', prompt_version='structured-en-v2', decision='INCLUDE', relevance=8, payload_json='{\"tldr\":\"ok\"}') for j in jobs]\n"
            "cfg = load_consumer_config(focus_path=sys.argv[3], llm_batch_size=5, job_lease_seconds=4, lease_heartbeat_seconds=1, heartbeat_safety_margin_seconds=2)\n"
            "run_consumer_once(db_path=sys.argv[1], store_dir=sys.argv[2], config=cfg, runner=_runner)\n"
        ),
        encoding="utf-8",
    )
    p_rel = subprocess.run(
        [sys.executable, str(lock_fault_script), str(db_path), str(store_dir), str(isolated_env["focus_file"])],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_rel.returncode == -9
    time.sleep(4.2)
    rep_after = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5),
        runner=_ok_runner,
    )
    assert rep_after.status == "paused_rate_limit" and rep_after.claimed == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8600{i}",)).fetchone()[0] == "SUCCEEDED"
        for i in (2, 3, 4):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8600{i}",)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("RETRY_WAIT", 0)
    finally:
        c.close()
