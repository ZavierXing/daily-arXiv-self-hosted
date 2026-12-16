"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._llm_and_backfill_shared import *  # noqa: F401,F403


def test_max_job_attempts_and_deprecated_alias_across_producer_backfill_and_consumer(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Gap #1: MAX_JOB_ATTEMPTS & deprecated MAX_JOB_RETRIES wire into Producer, Backfill, and Consumer while preserving stored limits."""
    import threading
    from datetime import datetime, timezone
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from urllib.parse import parse_qs, urlparse
    import arxiv
    from producer.producer import run_producer
    from consumer.consumer import JobFailureOutput
    from consumer.queue import ClaimedJob

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    orig_focus = isolated_env["focus_file"].read_text(encoding="utf-8")
    prof = get_analysis_profile(isolated_env["focus_file"])

    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")

    # 1. Deprecated MAX_JOB_RETRIES=2 emits DeprecationWarning and sets max_attempts=2 on Producer enqueue
    monkeypatch.delenv("MAX_JOB_ATTEMPTS", raising=False)
    monkeypatch.setenv("MAX_JOB_RETRIES", "2")
    monkeypatch.setenv("CATEGORIES", "cs.LG")
    monkeypatch.setenv("ARXIV_UPDATE_STRATEGY", "sort_fallback")

    now_dt = datetime.now(timezone.utc)
    iso_now = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    single_atom = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<feed xmlns="http://www.w3.org/2005/Atom"\n'
        '      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"\n'
        '      xmlns:arxiv="http://arxiv.org/schemas/atom">\n'
        "  <title>arXiv Query</title>\n"
        "  <opensearch:totalResults>1</opensearch:totalResults>\n"
        "  <opensearch:startIndex>0</opensearch:startIndex>\n"
        "  <opensearch:itemsPerPage>200</opensearch:itemsPerPage>\n"
        "  <entry>\n"
        "    <id>http://arxiv.org/abs/2612.87001v1</id>\n"
        f"    <updated>{iso_now}</updated>\n"
        f"    <published>{iso_now}</published>\n"
        "    <title>Title 2612.87001</title>\n"
        "    <summary>Summary 2612.87001</summary>\n"
        "    <author><name>Alice</name></author>\n"
        '    <arxiv:primary_category xmlns:arxiv="http://arxiv.org/schemas/atom" term="cs.LG" scheme="http://arxiv.org/schemas/atom"/>\n'
        '    <category term="cs.LG" scheme="http://arxiv.org/schemas/atom"/>\n'
        '    <link href="http://arxiv.org/abs/2612.87001v1" rel="alternate" type="text/html"/>\n'
        "  </entry>\n"
        "</feed>\n"
    ).encode("utf-8")
    empty_atom = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<feed xmlns="http://www.w3.org/2005/Atom"\n'
        '      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"\n'
        '      xmlns:arxiv="http://arxiv.org/schemas/atom">\n'
        "  <title>arXiv Query</title>\n"
        "  <opensearch:totalResults>0</opensearch:totalResults>\n"
        "  <opensearch:startIndex>0</opensearch:startIndex>\n"
        "  <opensearch:itemsPerPage>200</opensearch:itemsPerPage>\n"
        "</feed>\n"
    ).encode("utf-8")

    class _AtomHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            qs = parse_qs(urlparse(self.path).query)
            q = qs.get("search_query", [""])[0]
            body = single_atom if "submittedDate" in q else empty_atom
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            pass

    srv = HTTPServer(("127.0.0.1", 0), _AtomHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        class _LocalArxivClient(arxiv.Client):
            query_url_format = (
                f"http://127.0.0.1:{srv.server_port}/api/query?{{}}"
            )

            def _format_url(self, search: arxiv.Search, start: int, page_size: int) -> str:
                base = super()._format_url(search, start, page_size)
                return f"http://127.0.0.1:{srv.server_port}/api/query?" + urlparse(base).query

        with pytest.warns(DeprecationWarning, match="MAX_JOB_RETRIES"):
            rep_p = run_producer(
                db_path=db_path,
                store_dir=store_dir,
                focus_path=isolated_env["focus_file"],
                client_factory=lambda _cfg: _LocalArxivClient(page_size=200, delay_seconds=0.0, num_retries=1),
            )
        assert rep_p.jobs_enqueued == 1
    finally:
        srv.shutdown()
        srv.server_close()

    # 2. Switch focus & set MAX_JOB_ATTEMPTS=4 (overrides MAX_JOB_RETRIES=2) -> backfill sets 4 on new job,
    #    while Producer's previously stored job keeps max_attempts=2!
    isolated_env["focus_file"].write_text("Second focus for backfill\n", encoding="utf-8")
    monkeypatch.setenv("MAX_JOB_ATTEMPTS", "4")
    bf = enqueue_profile_backfill(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"]
    )
    assert bf.inserted == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        rows = c.execute(
            "SELECT analysis_profile, max_attempts FROM analysis_jobs WHERE arxiv_id='2612.87001' ORDER BY job_id"
        ).fetchall()
        assert [(r["analysis_profile"], r["max_attempts"]) for r in rows] == [(prof, 2), (get_analysis_profile(isolated_env["focus_file"]), 4)]
        with write_tx(c):
            # Mark newer-profile job SUCCEEDED so only older-profile doesn't run; actually revert focus back to original prof to test stored max_attempts=2!
            c.execute("DELETE FROM analysis_jobs WHERE max_attempts=4")
    finally:
        c.close()

    # Revert focus back to original -> Consumer fails 2612.87001 (max_attempts=2) at attempt 2 EVEN IF MAX_JOB_ATTEMPTS=4 in env!
    isolated_env["focus_file"].write_text(orig_focus, encoding="utf-8")

    def _fail_twice(_jobs: Sequence[ClaimedJob], _hb) -> list[JobFailureOutput]:
        return [
            JobFailureOutput(
                job_id=j.job_id,
                error_class="timeout",
                last_error="timed out",
                next_retry_at=int(time.time() * 1000) - 10,
            )
            for j in _jobs
        ]

    cfg_env4 = load_consumer_config(focus_path=isolated_env["focus_file"])
    assert cfg_env4.max_job_attempts == 4
    r1 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_env4, runner=_fail_twice)
    assert r1.jobs_retried == 1
    r2 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_env4, runner=_fail_twice)
    assert r2.jobs_failed == 1
    assert r2.jobs_retried == 0
    r3 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_env4, runner=_fail_twice)
    assert r3.claimed == 0 and r3.status == "idle"


def test_b28_status_precedence_fresh_baseline_and_repeated_ambiguity(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B28: Structured 429/401/503 beat text fallback; fresh baseline schedules +60s probe; repeated ambiguity falls back to rate_limited."""
    import email.utils
    from ai.llm import _classify_json_events
    from consumer.consumer import ConsumerReport, run_consumer_once
    from consumer.config import load_consumer_config
    from storage.config import get_analysis_profile
    from storage.db import conn, write_tx
    from storage.migrate import initialize_database

    # 1. Classification precedence: structured status/code beats ambiguous "Rate limit reached" wording
    ev_429 = json.dumps(
        {
            "type": "turn.failed",
            "error": {
                "status": 429,
                "retry_after": "86400",
                "message": "Rate limit reached for requests",
            },
        }
    )
    e429 = _classify_json_events(ev_429, returncode=1)
    assert (e429.error_class, e429.status_code, e429.retry_after_raw) == ("rate_limited", 429, "86400")

    ev_429_zero = json.dumps(
        {
            "type": "turn.failed",
            "error": {"status": 429, "retry_after": "0", "message": "Rate limit reached"},
        }
    )
    e429z = _classify_json_events(ev_429_zero, returncode=1)
    assert (e429z.error_class, e429z.retry_after_raw) == ("rate_limited", "0")

    fut_http_date = email.utils.formatdate(time.time() + 86_400, usegmt=True)
    ev_429_dt = json.dumps(
        {
            "type": "turn.failed",
            "error": {"status": 429, "retry_after": fut_http_date, "message": "Rate limit reached"},
        }
    )
    assert _classify_json_events(ev_429_dt, returncode=1).error_class == "rate_limited"

    ev_401 = json.dumps(
        {"type": "error", "status": 401, "message": "Rate limit reached auth mismatch"}
    )
    assert _classify_json_events(ev_401, returncode=1).error_class == "auth"

    ev_503 = json.dumps(
        {"type": "error", "status": 503, "message": "Rate limit reached backend unavailable"}
    )
    assert _classify_json_events(ev_503, returncode=1).error_class == "service_unavailable"

    # Untyped ambiguous "limit reached" without status/code enters suspected_quota
    ev_amb = json.dumps({"type": "error", "message": "Temporary limit reached, try again shortly"})
    assert _classify_json_events(ev_amb, returncode=1).error_class == "suspected_quota"

    # 2. Fresh baseline (next_run_at=NULL) + repeated ambiguity after restart
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])
    codex_home = _setup_codex_home(tmp_path / "b28_codex_home")
    mode_file = tmp_path / "b28_mode.txt"
    mode_file.write_text("ambiguous", encoding="utf-8")
    fake_cli = _write_fake_codex(
        tmp_path / "b28_codex",
        f"""
import json, sys
from pathlib import Path
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if m == "ambiguous":
    print(json.dumps({{"type": "error", "message": "Temporary limit reached, please wait"}}))
    sys.exit(1)
elif m == "ambiguous_with_ra_0":
    print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "0", "message": "Rate limit reached"}}}}))
    sys.exit(1)
elif m == "quota":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "insufficient_quota", "status": 429, "message": "Quota exhausted"}}}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Ensure fresh consumer_state has next_run_at=NULL
        st0 = c.execute("SELECT next_run_at, last_run_finished_at FROM consumer_state WHERE id=1").fetchone()
        assert st0 is not None and st0["next_run_at"] is None and st0["last_run_finished_at"] is None
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2612.98001', '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json, content_hash,
                    content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2612.98001', 1, 'T28', 'A28', '["Bob"]', 'ch28', 'arxiv_api', 1000, 1000, 1000)"""
            )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.98001', 1, ?, 'PENDING', 1000)",
                (prof,),
            )
    finally:
        c.close()

    t0 = 1_765_200_000_000
    rep1 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t0
    )
    assert rep1.status == "account_error_suspected_quota"
    assert rep1.cooldown_resume_at == t0 + 60_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st1 = c.execute("SELECT quota_resume_at, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert (st1["quota_resume_at"], st1["next_run_at"]) == (t0 + 60_000, t0 + 60_000)
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_suspected_quota_probe'").fetchone() is not None
    finally:
        c.close()

    # Simulated restart 61s later returns ANOTHER ambiguous wording -> must route to ordinary rate_limited (900s fallback) and clear probe state!
    t1 = t0 + 61_000
    rep2 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t1
    )
    assert rep2.status == "account_error_rate_limited"
    assert rep2.cooldown_resume_at == t1 + 900_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st2 = c.execute("SELECT quota_resume_at, rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert st2["quota_resume_at"] is None
        assert (st2["rate_limit_until"], st2["next_run_at"]) == (t1 + 900_000, t1 + 900_000)
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_suspected_quota_probe'").fetchone() is None
        j2 = c.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id='2612.98001'").fetchone()
        assert (j2["status"], j2["attempt_count"], j2["error_class"]) == ("RETRY_WAIT", 0, "rate_limited")
    finally:
        c.close()


def test_task13_shared_codex_session_response_artifacts_and_retry_after_warnings(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """task13: Verify shared codex_session(), Retry-After parse/ceiling warnings, llm_responses confinement, and in-tx recovery."""
    import email.utils
    import logging
    from ai.llm import (
        MarkerParseError,
        QuotaPausedError,
        codex_session,
        load_codex_config,
        persist_raw_llm_response,
        resolve_confined_response_path,
    )
    from consumer.queue import (
        compute_account_error_retry_at,
        parse_retry_after_ms,
        record_review_attempt,
        recover_pending_account_outcomes_in_tx,
    )
    from storage.db import conn, write_tx
    from storage.migrate import initialize_database

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    # 1. Path confinement rejects traversal, absolute paths, and escaping symlinks
    with pytest.raises(ValueError):
        resolve_confined_response_path(store_dir, "/tmp/escape.txt")
    with pytest.raises(ValueError):
        resolve_confined_response_path(store_dir, "../escape.txt")
    resp_dir = store_dir / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    (resp_dir / "sym_escape.txt").symlink_to(outside)
    with pytest.raises(ValueError):
        resolve_confined_response_path(store_dir, "sym_escape.txt")

    rel = persist_raw_llm_response(store_dir, key_prefix="raw/test", raw_text="payload")
    assert not Path(rel).is_absolute()
    assert resolve_confined_response_path(store_dir, rel).read_text(encoding="utf-8") == "payload"

    # 2. Retry-After parse warning & over-ceiling untruncated warning + literal 0 + 24h HTTP-date
    now_ms = 1_765_300_000_000
    with caplog.at_level(logging.WARNING):
        assert parse_retry_after_ms("not-a-date", now_ms=now_ms) is None
        assert parse_retry_after_ms("0", now_ms=now_ms) == now_ms
        r_86400 = compute_account_error_retry_at("rate_limited", retry_after_raw="86400", now_ms=now_ms)
        assert r_86400 == now_ms + 86_400_000
        http_24h = email.utils.formatdate((now_ms + 86_400_000) / 1000.0, usegmt=True)
        r_dt = compute_account_error_retry_at("rate_limited", retry_after_raw=http_24h, now_ms=now_ms)
        assert abs(r_dt - (now_ms + 86_400_000)) <= 1000
    assert any("Invalid Retry-After" in rec.message for rec in caplog.records)
    assert any("RATE_LIMIT_MAX_BACKOFF_SECONDS" in rec.message for rec in caplog.records)

    # 3. codex_session() releases lock cleanly on QuotaPausedError and saves raw response artifacts via session.run
    codex_home = _setup_codex_home(tmp_path / "t13_codex_home")
    fake_cli = _write_fake_codex(
        tmp_path / "t13_codex",
        """
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("UNPARSED RAW OUTPUT FOR AUDIT", encoding="utf-8")
print(json.dumps({"type": "turn.completed"}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, finished_at, outcome, error_class, retry_at, outcome_at
                   ) VALUES ('b_in_tx', 'api_review', NULL, '2612.99001', 1, 'rev', 'rq1', 'rq1', NULL, ?, ?, 'quota_exhausted', 'quota_exhausted', ?, ?)""",
                (now_ms, now_ms, now_ms + 60_000, now_ms),
            )
        # In-transaction recovery for Retention avoids nested BEGIN IMMEDIATE (requires codex-account.lock for expired_only=False)
        from storage.locks import file_lock
        with file_lock("codex-account", store_dir=store_dir):
            with write_tx(c):
                assert recover_pending_account_outcomes_in_tx(c, now_ms=now_ms + 100, expired_only=False) == 1

        # Next codex_session() sees active quota_resume_at -> raises QuotaPausedError and releases codex-account.lock cleanly
        with pytest.raises(QuotaPausedError):
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 200):
                pytest.fail("Unreachable")

        # Subsequent codex_session() after cooldown expires runs and attaches confined response_path
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99001', 'normal', 'en', 'r_sess', ?, ?)""",
                (now_ms + 70_000, now_ms + 300_000),
            )
        cfg = load_codex_config()
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 70_000) as sess:
            sess_aid = record_review_attempt(
                c,
                batch_id="b_sess",
                arxiv_id="2612.99001",
                version=1,
                request_id="r_sess",
                now_ms=now_ms + 70_000,
                session_token=sess.session_token,
            )
            raw = sess.run(
                "Say hi",
                config=cfg,
                save_response_prefix="review_b_sess",
                attempt_ids=[sess_aid],
                expected_batch_id="b_sess",
                expected_source="api_review",
                expected_request_id="r_sess",
            )
            assert raw == "UNPARSED RAW OUTPUT FOR AUDIT"
            assert sess.last_response_path is not None
        row_rp = c.execute("SELECT response_path FROM llm_attempts WHERE attempt_id=?", (sess_aid,)).fetchone()[0]
        assert row_rp == sess.last_response_path
        assert resolve_confined_response_path(store_dir, row_rp).read_text(encoding="utf-8") == "UNPARSED RAW OUTPUT FOR AUDIT"
    finally:
        c.close()


def test_b22_artifact_failure_still_resets_connectivity_streak(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B22: Optional artifact write/DB-attach failures never block connectivity proof or streak reset."""
    from consumer.consumer import run_consumer_once

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    mode_file = tmp_path / "b22_mode.txt"
    codex_home = _setup_codex_home(tmp_path / "b22_codex_home")
    fake_cli = _write_fake_codex(
        tmp_path / "b22_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "ok":
    text = (
        "@@ITEM 0@@\\n"
        "@@TLDR@@ ok\\n"
        "@@MOTIVATION@@ ok\\n"
        "@@METHOD@@ ok\\n"
        "@@RESULT@@ ok\\n"
        "@@CONCLUSION@@ ok\\n"
        "@@RELEVANCE@@ 8\\n"
        "@@CONTENT@@ INFERENCE\\n"
        "@@TOPICS@@ cs.AI\\n"
        "@@CORE_PROBLEM@@ ok\\n"
        "@@APPROACH@@ ok\\n"
        "@@PERFORMANCE@@ N/A\\n"
        "@@ENGINEERING_VALUE@@ ok\\n"
        "@@RELEVANCE_REASON@@ ok\\n"
        "@@DECISION@@ INCLUDE\\n"
    )
    Path(out_path).write_text(text, encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
elif mode == "bad_marker":
    Path(out_path).write_text("UNPARSEABLE MARKERS", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
else:
    print(json.dumps({{"type": "error", "message": "connection refused"}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    now_ms = 1_765_400_000_000
    from consumer.config import load_consumer_config
    prof_b22 = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for aid in ("2612.93101", "2612.93102"):
            with write_tx(c):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', ?, ?, ?, ?)""",
                    (aid, now_ms, now_ms, now_ms, now_ms, f"https://arxiv.org/abs/{aid}", f"https://arxiv.org/pdf/{aid}", now_ms, now_ms),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, 'T', 'S', '["A"]', ?, 'arxiv_api', ?, ?, ?)""",
                    (aid, f"hash_{aid}_1", now_ms, now_ms, now_ms),
                )
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, created_at
                   ) VALUES
                   ('2612.93101', 1, ?, 'PENDING', ?),
                   ('2612.93102', 1, ?, 'RETRY_WAIT', ?)""",
                (prof_b22, now_ms, prof_b22, now_ms + 1),
            )
            c.execute(
                "UPDATE analysis_jobs SET next_retry_at = ? WHERE arxiv_id = '2612.93102'",
                (now_ms + 9_999_999,),
            )
            c.execute(
                """INSERT OR REPLACE INTO schema_meta (key, value)
                   VALUES ('consumer_pre_send_streak', '3')"""
            )
    finally:
        c.close()

    # Replace llm_responses with a regular file AND make attach_attempt_response_path raise
    resp_blocker = store_dir / "llm_responses"
    resp_blocker.write_text("not a dir", encoding="utf-8")
    import consumer.queue as cq
    monkeypatch.setattr(cq, "attach_attempt_response_path", lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("db attach err")))

    # Case 1: valid response succeeds and resets streak despite artifact failure
    mode_file.write_text("ok", encoding="utf-8")
    rep1 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: now_ms
    )
    assert rep1.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "0"
        with write_tx(c):
            c.execute(
                """INSERT OR REPLACE INTO schema_meta (key, value)
                   VALUES ('consumer_pre_send_streak', '3')"""
            )
            c.execute(
                "UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93102'"
            )
    finally:
        c.close()

    # Case 2: MarkerParseError still proves connectivity and resets streak -> next network_pre_send is 60s, not 900s
    mode_file.write_text("bad_marker", encoding="utf-8")
    rep2 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: now_ms + 2000
    )
    assert rep2.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "0"
        j2_row = c.execute(
            "SELECT error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93102'"
        ).fetchone()
        assert j2_row["error_class"] == "json"
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93102'"
            )
    finally:
        c.close()

    mode_file.write_text("pre_send", encoding="utf-8")
    rep3 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: now_ms + 50_000
    )
    assert rep3.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_pre = c.execute("SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93102'").fetchone()[0]
        assert j2_pre == now_ms + 50_000 + 60_000
    finally:
        c.close()


def test_b28_transport_errors_beat_untyped_limit_fallback() -> None:
    """B28: Pre-send and post-send transport failures classify ahead of untyped _LIMIT_REACHED_RE fallback."""
    from ai.llm import _classify_json_events

    pre = _classify_json_events(
        json.dumps({"type": "error", "message": "Temporary limit reached during handshake; connection refused"}),
        returncode=1,
    )
    assert pre.error_class == "network_pre_send"
    assert pre.account_level is True
    assert pre.connectivity_proved is False

    post = _classify_json_events(
        json.dumps({"type": "turn.started"})
        + "\n"
        + json.dumps({"type": "error", "message": "Temporary limit reached; stream disconnected"}),
        returncode=1,
    )
    assert post.error_class == "network_post_send"
    assert post.account_level is False
    assert post.connectivity_proved is True


def test_b29_symlinked_private_subdir_roots_refused(
    isolated_env: dict[str, Path],
    tmp_path: Path,
) -> None:
    """B29: Refuse symlinked llm_responses/ and pre_launch_aborts/ roots BEFORE any chmod/write/unlink."""
    from ai.llm import persist_raw_llm_response
    from consumer.queue import ClaimedJob, record_pre_launch_abort_proof, replay_pre_launch_aborts
    from storage.locks import list_confined_files, unlink_confined_file

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    outside_resp = tmp_path / "outside_resp"
    outside_aborts = tmp_path / "outside_aborts"
    outside_resp.mkdir()
    outside_aborts.mkdir()
    outside_resp.chmod(0o755)
    outside_aborts.chmod(0o755)
    (outside_resp / "keep.txt").write_text("keep", encoding="utf-8")
    (outside_aborts / "keep.json").write_text("{}", encoding="utf-8")

    (store_dir / "llm_responses").symlink_to(outside_resp)
    (store_dir / "pre_launch_aborts").symlink_to(outside_aborts)

    with pytest.raises(ValueError, match="symlink"):
        persist_raw_llm_response(store_dir, key_prefix="sym", raw_text="secret")
    assert (outside_resp.stat().st_mode & 0o777) == 0o755
    assert [p.name for p in outside_resp.iterdir()] == ["keep.txt"]

    cj = ClaimedJob(
        job_id=99, arxiv_id="2612.99999", version=1, analysis_profile="p",
        attempt_count=1, max_attempts=3, lease_token=1, lease_until=999_999,
        worker_id="w", run_id="r", created_at=100,
    )
    with pytest.raises(ValueError, match="symlink"):
        record_pre_launch_abort_proof(
            store_dir, batch_id="b_sym", attempt_ids=[1], jobs=[cj], attempt_map={99: 1}, now_ms=1000
        )
    with pytest.raises(ValueError, match="symlink"):
        list_confined_files(store_dir, "pre_launch_aborts", suffix=".json")
    with pytest.raises(ValueError, match="symlink"):
        unlink_confined_file(store_dir, "pre_launch_aborts", "keep.json")
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with pytest.raises(ValueError, match="symlink"):
            replay_pre_launch_aborts(c, now_ms=2000, store_dir=store_dir)
    finally:
        c.close()

    assert (outside_aborts.stat().st_mode & 0o777) == 0o755
    assert [p.name for p in outside_aborts.iterdir()] == ["keep.json"]


def test_task13_session_single_run_attempt_ids_and_lock_guards(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Task 13: Session requires committed open attempt_ids, 1 run() per acquisition, lock-ordered recovery, and Review terminal safety."""
    from ai.llm import codex_session, load_codex_config
    import ai.llm as lmod
    from consumer.queue import (
        prepare_consumer_startup,
        record_review_attempt,
        recover_pending_account_outcomes,
        recover_pending_account_outcomes_in_tx,
    )
    from storage.locks import LockOrderError, file_lock, is_lock_held

    assert not hasattr(lmod, "generate")

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "t13_g_home")
    spawn_log = tmp_path / "t13_g_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "t13_g_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("OK_RUN", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()

    from consumer.config import load_consumer_config
    prof_t13 = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_500_000_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # 1. expired_only=False without codex-account.lock raises LockOrderError
        with pytest.raises(LockOrderError):
            recover_pending_account_outcomes(c, now_ms=now_ms, expired_only=False)
        with write_tx(c):
            with pytest.raises(LockOrderError):
                recover_pending_account_outcomes_in_tx(c, now_ms=now_ms, expired_only=False)

        # 2. prepare_consumer_startup degrades to expired_only=True if codex-account.lock is held externally,
        #    recovering stale Review attempts while sparing active review_inflight attempts
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99002', 'normal', 'en', 'req_active_lock', ?, ?)""",
                (now_ms, now_ms + 120_000),
            )
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, outcome, error_class, retry_at, outcome_at
                   ) VALUES
                   ('b_act', 'api_review', NULL, '2612.99002', 1, 'rev', 'req_active_lock', 'req_active_lock', NULL, ?, 'rate_limited', 'rate_limited', ?, ?),
                   ('b_exp', 'api_review', NULL, '2612.99002', 1, 'rev', 'req_old_lock', 'req_old_lock', NULL, ?, 'rate_limited', 'rate_limited', ?, ?)""",
                (now_ms, now_ms + 900_000, now_ms, now_ms - 5000, now_ms + 60_000, now_ms - 5000),
            )

        import threading

        holder_ready = threading.Event()
        holder_release = threading.Event()

        def _hold_account_lock() -> None:
            with file_lock("codex-account", store_dir=store_dir):
                holder_ready.set()
                holder_release.wait(timeout=10.0)

        holder_t = threading.Thread(target=_hold_account_lock, daemon=True)
        holder_t.start()
        assert holder_ready.wait(timeout=5.0)
        try:
            st = prepare_consumer_startup(c, current_profile=prof_t13, now_ms=now_ms + 50, store_dir=store_dir)
            assert st.recovered_outcomes == 1
        finally:
            holder_release.set()
            holder_t.join(timeout=5.0)
        assert c.execute("SELECT consumed_at IS NOT NULL FROM llm_attempts WHERE batch_id='b_exp'").fetchone()[0] == 1
        assert c.execute("SELECT consumed_at IS NULL FROM llm_attempts WHERE batch_id='b_act'").fetchone()[0] == 1

        # 3. Single run() per acquisition, cross-process launch ownership, live lease/inflight checks, and '#' DB URI support
        with write_tx(c):
            c.execute("UPDATE llm_attempts SET consumed_at=? WHERE batch_id='b_act'", (now_ms + 60,))
            c.execute("DELETE FROM review_inflight WHERE request_id='req_active_lock'")
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=NULL WHERE id=1")
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99002', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'https://arxiv.org/abs/2612.99002', 'https://arxiv.org/pdf/2612.99002', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99002', 1, 'Title 99002', 'Summary 99002', '["A"]', 'h_99002', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES
                   ('u', '2612.99002', 'normal', 'en', 'r_s1', ?, ?),
                   ('u', '2612.99002', 'deep', 'en', 'r_exp', ?, ?),
                   ('u', '2612.99002', 'quick', 'en', 'r_xproc', ?, ?)""",
                (now_ms, now_ms + 300_000, now_ms - 10_000, now_ms + 500, now_ms, now_ms + 300_000),
            )

        assert not hasattr(lmod, "_launched_attempt_keys")
        a_outside = record_review_attempt(c, batch_id="b_out", arxiv_id="2612.99002", version=1, request_id="r_s1", now_ms=now_ms + 100)
        a_mix1 = record_review_attempt(c, batch_id="b_mix1", arxiv_id="2612.99002", version=1, request_id="r_mix1", now_ms=now_ms + 101)
        a_mix2 = record_review_attempt(c, batch_id="b_mix2", arxiv_id="2612.99002", version=1, request_id="r_mix2", now_ms=now_ms + 102)
        a_done = record_review_attempt(c, batch_id="b_done", arxiv_id="2612.99002", version=1, request_id="r_done", now_ms=now_ms + 103)
        with write_tx(c):
            c.execute("UPDATE llm_attempts SET outcome='done', consumed_at=? WHERE attempt_id=?", (now_ms + 104, a_done))

        # Uncommitted insert visible only on c must be rejected before spawn and leave zero rows on rollback/other conn
        c_sep = conn(db_path=db_path, store_dir=store_dir)
        try:
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 900) as sess_uncomm:
                c.execute("BEGIN IMMEDIATE")
                try:
                    uncomm_row = c.execute(
                        """INSERT INTO llm_attempts (
                               batch_id, source, job_id, arxiv_id, version, analysis_profile,
                               run_id, worker_id, lease_token, started_at
                           ) VALUES ('b_uncomm', 'api_review', NULL, '2612.99002', 1, 'rev', 'r_s1', 'r_s1', NULL, ?)
                           RETURNING attempt_id""",
                        (now_ms + 106,),
                    ).fetchone()
                    uncomm_aid = int(uncomm_row["attempt_id"])
                    assert c_sep.execute("SELECT COUNT(*) FROM llm_attempts WHERE batch_id='b_uncomm'").fetchone()[0] == 0
                    with pytest.raises(RuntimeError, match="uncommitted"):
                        sess_uncomm.run(
                            "p",
                            config=cfg,
                            attempt_ids=[uncomm_aid],
                            expected_batch_id="b_uncomm",
                            expected_source="api_review",
                            expected_request_id="r_s1",
                        )
                finally:
                    c.execute("ROLLBACK")
            assert c_sep.execute("SELECT COUNT(*) FROM llm_attempts WHERE batch_id='b_uncomm'").fetchone()[0] == 0
        finally:
            c_sep.close()
        assert not spawn_log.exists()

        # Partial batch, closed, mixed, unbound prior batch, missing owner/source, expired reservation, and valid Review launch
        from consumer.queue import ClaimedJob, record_consumer_attempts

        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1000) as sess:
            a1 = record_review_attempt(
                c,
                batch_id="b_s1",
                arxiv_id="2612.99002",
                version=1,
                request_id="r_s1",
                now_ms=now_ms + 1000,
                session_token=sess.session_token,
            )
            # Partial batch: insert another row into b_s1 temporarily? Test partial batch cleanly below on dedicated batch.
            with pytest.raises(ValueError, match="expected_source"):
                sess.run("p", config=cfg, attempt_ids=[a1])
            with pytest.raises(ValueError, match="expected_request_id"):
                sess.run("p", config=cfg, attempt_ids=[a1], expected_source="api_review")
            with pytest.raises(ValueError, match="non-empty"):
                sess.run("p", config=cfg, attempt_ids=[], expected_source="api_review", expected_request_id="r_s1")
            with pytest.raises(RuntimeError, match="open llm_attempts"):
                sess.run("p", config=cfg, attempt_ids=[a_done], expected_source="api_review", expected_request_id="r_done")
            with pytest.raises(RuntimeError, match="exactly one committed batch"):
                sess.run("p", config=cfg, attempt_ids=[a_mix1, a_mix2], expected_source="api_review", expected_request_id="r_mix1")
            with pytest.raises(RuntimeError, match="not freshly bound"):
                sess.run("p", config=cfg, attempt_ids=[a_outside], expected_batch_id="b_out", expected_source="api_review", expected_request_id="r_s1")
            with pytest.raises(RuntimeError, match="batch mismatch"):
                sess.run("p", config=cfg, attempt_ids=[a1], expected_batch_id="b_other", expected_source="api_review", expected_request_id="r_s1")
            assert not spawn_log.exists()
            assert (
                sess.run(
                    "p",
                    config=cfg,
                    attempt_ids=[a1],
                    expected_batch_id="b_s1",
                    expected_source="api_review",
                    expected_request_id="r_s1",
                )
                == "OK_RUN"
            )
            with pytest.raises(RuntimeError, match="at most one"):
                sess.run("p2", config=cfg, attempt_ids=[a1], expected_source="api_review", expected_request_id="r_s1")
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
        assert not is_lock_held("codex-account")

        # Expired Review reservation fails live ownership validation
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1200) as sess_exp:
            a_exp = record_review_attempt(
                c,
                batch_id="b_exp_own",
                arxiv_id="2612.99002",
                version=1,
                request_id="r_exp",
                now_ms=now_ms + 1200,
                session_token=sess_exp.session_token,
            )
            with pytest.raises(RuntimeError, match="expired"):
                sess_exp.run(
                    "p",
                    config=cfg,
                    attempt_ids=[a_exp],
                    expected_batch_id="b_exp_own",
                    expected_source="api_review",
                    expected_request_id="r_exp",
                )

        # Partial batch & expired vs valid Consumer lease checks
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES
                   ('2612.99002', 1, ?, 'PROCESSING', 1, 3, 'w_cons', 7, ?, 'run_cons', ?),
                   ('2612.99002', 1, 'other_prof', 'PROCESSING', 1, 3, 'w_cons', 7, ?, 'run_cons', ?)""",
                (prof_t13, now_ms + 120_000, now_ms, now_ms + 100, now_ms),
            )
            cons_rows = c.execute(
                "SELECT job_id, arxiv_id, version, analysis_profile, attempt_count, max_attempts, lease_token, lease_until, worker_id, run_id, created_at FROM analysis_jobs WHERE run_id='run_cons' ORDER BY job_id"
            ).fetchall()
        cj_valid = ClaimedJob(**dict(cons_rows[0]))
        cj_expired = ClaimedJob(**dict(cons_rows[1]))

        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1300) as sess_part:
            amap_part = record_consumer_attempts(
                c,
                jobs=[cj_valid, cj_expired],
                batch_id="b_cons_part",
                now_ms=now_ms + 1300,
                session_token=sess_part.session_token,
            )
            with pytest.raises(RuntimeError, match="requires all 2 attempt"):
                sess_part.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_part[cj_valid.job_id]],
                    expected_batch_id="b_cons_part",
                    expected_source="consumer",
                    expected_jobs=[cj_valid],
                )
            with pytest.raises(RuntimeError, match="live lease"):
                sess_part.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_part[cj_valid.job_id], amap_part[cj_expired.job_id]],
                    expected_batch_id="b_cons_part",
                    expected_source="consumer",
                    expected_jobs=[cj_valid, cj_expired],
                )

        # Valid Consumer launch succeeds cleanly
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1400) as sess_cons:
            amap_ok = record_consumer_attempts(
                c,
                jobs=[cj_valid],
                batch_id="b_cons_ok",
                now_ms=now_ms + 1400,
                session_token=sess_cons.session_token,
            )
            assert (
                sess_cons.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_ok[cj_valid.job_id]],
                    expected_batch_id="b_cons_ok",
                    expected_source="consumer",
                    expected_jobs=[cj_valid],
                )
                == "OK_RUN"
            )
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2

        # Cross-process restart: Process 1 commits open Review attempt & exits before outcome/artifact;
        # Separate Process 2 refuses reusing that old committed attempt and requires a fresh batch.
        p1_script = f"""
import sys
from ai.llm import codex_session
from consumer.queue import record_review_attempt
from storage.db import conn
c = conn(db_path={str(db_path)!r}, store_dir={str(store_dir)!r})
with codex_session(c, store_dir={str(store_dir)!r}, now_ms_fn=lambda: {now_ms + 1500}) as s:
    aid = record_review_attempt(
        c, batch_id="b_xproc", arxiv_id="2612.99002", version=1,
        request_id="r_xproc", now_ms={now_ms + 1500}, session_token=s.session_token,
    )
    print(aid)
c.close()
"""
        r_p1 = subprocess.run(
            [sys.executable, "-c", p1_script],
            cwd=str(Path(__file__).resolve().parent.parent),
            capture_output=True,
            text=True,
            check=True,
        )
        xproc_aid = int(r_p1.stdout.strip().splitlines()[-1])

        p2_script = f"""
import sys
from ai.llm import codex_session, load_codex_config
from consumer.queue import record_review_attempt
from storage.db import conn
cfg = load_codex_config()
c = conn(db_path={str(db_path)!r}, store_dir={str(store_dir)!r})
with codex_session(c, store_dir={str(store_dir)!r}, now_ms_fn=lambda: {now_ms + 1600}) as s:
    try:
        s.run(
            "p", config=cfg, attempt_ids=[{xproc_aid}],
            expected_batch_id="b_xproc", expected_source="api_review", expected_request_id="r_xproc",
        )
        raise AssertionError("Cross-process reuse should have failed")
    except RuntimeError as exc:
        assert "not freshly bound" in str(exc), str(exc)
    fresh_aid = record_review_attempt(
        c, batch_id="b_xproc_fresh", arxiv_id="2612.99002", version=1,
        request_id="r_xproc", now_ms={now_ms + 1600}, session_token=s.session_token,
    )
    out = s.run(
        "p", config=cfg, attempt_ids=[fresh_aid],
        expected_batch_id="b_xproc_fresh", expected_source="api_review", expected_request_id="r_xproc",
    )
    assert out == "OK_RUN"
c.close()
"""
        subprocess.run(
            [sys.executable, "-c", p2_script],
            cwd=str(Path(__file__).resolve().parent.parent),
            capture_output=True,
            text=True,
            check=True,
        )
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 3

        # Supported DB path containing reserved '#' character works with Path.as_uri()?mode=ro
        hash_store = tmp_path / "store#with#hash"
        hash_db = hash_store / "db#main.sqlite3"
        initialize_database(db_path=hash_db, store_dir=hash_store)
        ch = conn(db_path=hash_db, store_dir=hash_store)
        try:
            with write_tx(ch):
                ch.execute(
                    """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                       VALUES ('u', '2612.99003', 'normal', 'en', 'r_hash', ?, ?)""",
                    (now_ms + 1700, now_ms + 300_000),
                )
            with codex_session(ch, store_dir=hash_store, now_ms_fn=lambda: now_ms + 1700) as sess_h:
                h_aid = record_review_attempt(
                    ch,
                    batch_id="b_hash",
                    arxiv_id="2612.99003",
                    version=1,
                    request_id="r_hash",
                    now_ms=now_ms + 1700,
                    session_token=sess_h.session_token,
                )
                assert (
                    sess_h.run(
                        "p",
                        config=cfg,
                        attempt_ids=[h_aid],
                        expected_batch_id="b_hash",
                        expected_source="api_review",
                        expected_request_id="r_hash",
                    )
                    == "OK_RUN"
                )
        finally:
            ch.close()
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 4

        # Verify idx_llm_attempts_batch index exists on schema
        idx_names = {
            r[1] for r in c.execute("PRAGMA index_list(llm_attempts)").fetchall()
        }
        assert "idx_llm_attempts_batch" in idx_names

        # Terminal Review row outcome is preserved even if attachment/finalizer runs later
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (a_done,)).fetchone()[0] == "done"

        # Exception inside with body still releases codex-account.lock
        with pytest.raises(RuntimeError, match="body boom"):
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 2000):
                raise RuntimeError("body boom")
        assert not is_lock_held("codex-account")
    finally:
        c.close()


def test_b30_owner_invalidated_between_ro_check_and_launch_marker_commit(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Revalidating owner inside launch-marker write tx rejects expiry committed from a 2nd connection between RO validation and BEGIN IMMEDIATE."""
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError, codex_session, load_codex_config
    from consumer.config import load_consumer_config
    from consumer.queue import ClaimedJob, record_consumer_attempts, record_review_attempt

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_gap_home")
    spawn_log = tmp_path / "b30_gap_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_gap_codex",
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
    cfg = load_codex_config()
    prof = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_550_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99101', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99101', 1, 'T1', 'S1', '["A"]', 'h1', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99101', 'normal', 'en', 'req_gap', ?, ?)""",
                (now_ms, now_ms + 30_000),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES ('2612.99101', 1, ?, 'PROCESSING', 1, 3, 'w_gap', 3, ?, 'run_gap', ?)""",
                (prof, now_ms + 30_000, now_ms),
            )
            j_row = c.execute("SELECT * FROM analysis_jobs WHERE run_id='run_gap'").fetchone()
        cj = ClaimedJob(**{k: j_row[k] for k in (
            "job_id", "arxiv_id", "version", "analysis_profile", "attempt_count",
            "max_attempts", "lease_token", "lease_until", "worker_id", "run_id", "created_at",
        )})

        # Interleave 1 (Review): 2nd connection expires review_inflight after RO validation & before launch write tx
        orig_ai_wtx = lmod.write_tx

        def _expire_review_before_launch_wtx(conn_arg, **kw):
            if "mono_fn" in kw:
                with write_tx(c2):
                    c2.execute(
                        "UPDATE review_inflight SET expires_at = ? WHERE request_id = 'req_gap'",
                        (now_ms - 1,),
                    )
            return orig_ai_wtx(conn_arg, **kw)

        monkeypatch.setattr(lmod, "write_tx", _expire_review_before_launch_wtx)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as sess_rev:
            rev_aid = record_review_attempt(
                c,
                batch_id="b_gap_rev",
                arxiv_id="2612.99101",
                version=1,
                request_id="req_gap",
                now_ms=now_ms,
                session_token=sess_rev.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="expired"):
                sess_rev.run(
                    "p",
                    config=cfg,
                    attempt_ids=[rev_aid],
                    expected_batch_id="b_gap_rev",
                    expected_source="api_review",
                    expected_request_id="req_gap",
                )
        monkeypatch.setattr(lmod, "write_tx", orig_ai_wtx)
        assert not spawn_log.exists()

        # Interleave 2 (Consumer): wall clock advances past lease_until while waiting on SQLite write lock for launch marker
        clock = {"now": now_ms}

        def _expire_lease_before_launch_wtx(conn_arg, **kw):
            if "mono_fn" in kw:
                # Advance wall time past lease_until before mark_session_batch_launched_in_tx samples lock_now_ms
                clock["now"] = now_ms + 35_000
            return orig_ai_wtx(conn_arg, **kw)

        monkeypatch.setattr(lmod, "write_tx", _expire_lease_before_launch_wtx)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: clock["now"]) as sess_cons:
            clock["now"] = now_ms  # Valid at claim & RO validation
            amap = record_consumer_attempts(
                c,
                jobs=[cj],
                batch_id="b_gap_cons",
                now_ms=now_ms,
                session_token=sess_cons.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="expired"):
                sess_cons.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap[cj.job_id]],
                    expected_batch_id="b_gap_cons",
                    expected_source="consumer",
                    expected_jobs=[cj],
                )
        assert not spawn_log.exists()
    finally:
        c2.close()
        c.close()


def test_b30_post_prep_owner_expiry_before_launch_marker_commit(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Owner expiry during _build_explicit_codex_env (driver prep) is rejected by post-prep launch marker for Review and Consumer."""
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError, codex_session, load_codex_config
    from consumer.config import load_consumer_config
    from consumer.queue import ClaimedJob, record_consumer_attempts, record_review_attempt

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_prep_home")
    spawn_log = tmp_path / "b30_prep_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_prep_codex",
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
    cfg = load_codex_config()
    prof = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_555_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99102', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99102', 1, 'T1', 'S1', '["A"]', 'h1', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99102', 'normal', 'en', 'req_prep', ?, ?)""",
                (now_ms, now_ms + 30_000),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES ('2612.99102', 1, ?, 'PROCESSING', 1, 3, 'w_prep', 5, ?, 'run_prep', ?)""",
                (prof, now_ms + 30_000, now_ms),
            )
            j_row = c.execute("SELECT * FROM analysis_jobs WHERE run_id='run_prep'").fetchone()
        cj = ClaimedJob(**{k: j_row[k] for k in (
            "job_id", "arxiv_id", "version", "analysis_profile", "attempt_count",
            "max_attempts", "lease_token", "lease_until", "worker_id", "run_id", "created_at",
        )})

        orig_build_env = lmod._build_explicit_codex_env

        # 1. Review reservation expires inside _build_explicit_codex_env from 2nd connection
        def _expire_review_in_prep(cfg_arg):
            with write_tx(c2):
                c2.execute(
                    "UPDATE review_inflight SET expires_at = ? WHERE request_id = 'req_prep'",
                    (now_ms - 10,),
                )
            return orig_build_env(cfg_arg)

        monkeypatch.setattr(lmod, "_build_explicit_codex_env", _expire_review_in_prep)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as sess_r:
            aid_r = record_review_attempt(
                c, batch_id="b_prep_rev", arxiv_id="2612.99102", version=1,
                request_id="req_prep", now_ms=now_ms, session_token=sess_r.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="expired"):
                sess_r.run(
                    "p", config=cfg, attempt_ids=[aid_r],
                    expected_batch_id="b_prep_rev", expected_source="api_review", expected_request_id="req_prep",
                )
        assert not spawn_log.exists()

        # 2. Consumer lease expires inside _build_explicit_codex_env from 2nd connection
        def _expire_consumer_in_prep(cfg_arg):
            with write_tx(c2):
                c2.execute(
                    "UPDATE analysis_jobs SET lease_until = ? WHERE job_id = ?",
                    (now_ms - 10, cj.job_id),
                )
            return orig_build_env(cfg_arg)

        monkeypatch.setattr(lmod, "_build_explicit_codex_env", _expire_consumer_in_prep)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as sess_c:
            amap_c = record_consumer_attempts(
                c, jobs=[cj], batch_id="b_prep_cons", now_ms=now_ms, session_token=sess_c.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="live lease"):
                sess_c.run(
                    "p", config=cfg, attempt_ids=[amap_c[cj.job_id]],
                    expected_batch_id="b_prep_cons", expected_source="consumer", expected_jobs=[cj],
                )
        assert not spawn_log.exists()
    finally:
        c2.close()
        c.close()


def test_b41_leader_exit_with_live_pipe_descendant_kills_group(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B41: Timed-out CLI or post-spawn failure kills verified process group even when leader already exited."""
    from ai.llm import CodexError, codex_session, load_codex_config, run_codex_exec
    from consumer.queue import record_review_attempt

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b41_home")
    pid_file = tmp_path / "b41_desc.pid"
    leader_cli = _write_fake_codex(
        tmp_path / "b41_codex",
        f"""
import subprocess, sys
from pathlib import Path
# Spawn descendant inheriting stdout/stderr and exit leader immediately with status 0
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path({str(pid_file)!r}).write_text(str(child.pid), encoding="utf-8")
sys.exit(0)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(leader_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()

    reap_dl_fn = lambda m: m + 1.0
    with pytest.raises(CodexError) as exc_info:
        run_codex_exec(
            "p",
            config=cfg,
            timeout=1,
            reap_deadline_fn=reap_dl_fn,
        )
    assert exc_info.value.error_class == "timeout"
    desc_pid = int(pid_file.read_text(encoding="utf-8").strip())
    # Give kernel a brief moment to reap SIGKILLed process group; descendant must be dead!
    dead = False
    for _ in range(30):
        try:
            os.kill(desc_pid, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            dead = True
            break
    assert dead is True

    # Verify abnormal post-spawn failure (on_spawn raising) also terminates the process group!
    pid_file2 = tmp_path / "b41_desc2.pid"
    slow_cli = _write_fake_codex(
        tmp_path / "b41_codex2",
        f"""
import os, sys, time
from pathlib import Path
Path({str(pid_file2)!r}).write_text(str(os.getpid()), encoding="utf-8")
time.sleep(60)
""",
    )
    monkeypatch.setenv("CODEX_CLI_PATH", str(slow_cli))

    def _fail_on_spawn():
        for _ in range(40):
            if pid_file2.exists():
                break
            time.sleep(0.05)
        raise RuntimeError("post-spawn abort")

    with pytest.raises(RuntimeError, match="post-spawn abort"):
        run_codex_exec("p", config=load_codex_config(), timeout=2, on_spawn=_fail_on_spawn)
    p2 = int(pid_file2.read_text(encoding="utf-8").strip())
    dead2 = False
    for _ in range(30):
        try:
            os.kill(p2, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            dead2 = True
            break
    assert dead2 is True

    # Ensure a subsequent session call starts cleanly with zero surviving process interference
    now_ms = 1_765_560_000_000
    ok_cli = _write_fake_codex(
        tmp_path / "b41_ok",
        """
import json, sys
from pathlib import Path
out_path = sys.argv[sys.argv.index("-o") + 1]
Path(out_path).write_text("NEXT_OK", encoding="utf-8")
print(json.dumps({"type": "turn.completed"}))
""",
    )
    monkeypatch.setenv("CODEX_CLI_PATH", str(ok_cli))
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99103', 'quick', 'en', 'req_b41_ok', ?, ?)""",
                (now_ms, now_ms + 300_000),
            )
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as s_ok:
            aid_ok = record_review_attempt(
                c, batch_id="b41_ok", arxiv_id="2612.99103", version=1,
                request_id="req_b41_ok", now_ms=now_ms, session_token=s_ok.session_token,
            )
            assert (
                s_ok.run(
                    "p", config=load_codex_config(), attempt_ids=[aid_ok],
                    expected_batch_id="b41_ok", expected_source="api_review", expected_request_id="req_b41_ok",
                )
                == "NEXT_OK"
            )
    finally:
        c.close()


def test_b30_consumer_expiry_during_and_after_launch_marker_commit_refunds(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Consumer lease expiry during launch-marker COMMIT and post-COMMIT before Popen aborts with 0 spawns and refunds jobs."""
    from contextlib import contextmanager
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError
    from consumer import consumer as cmod, queue as qmod, scheduler as smod

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_cons_post_home")
    spawn_log = tmp_path / "b30_cons_post_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_cons_post_codex",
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
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", lambda **_kw: None)

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = 1_765_800_000_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for aid in ("2612.89001", "2612.89002"):
                c.execute(
                    """INSERT INTO papers (
                           arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                           first_seen_at, latest_version_first_seen_at, latest_version,
                           categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                       ) VALUES (?, '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                    (aid, now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                           arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                           arxiv_published_at, arxiv_updated_at, first_seen_at
                       ) VALUES (?, 1, 'T', 'A', '["Au"]', 'h', 'arxiv_api', ?, ?, ?)""",
                    (aid, now_ms, now_ms, now_ms),
                )
                c.execute(
                    """INSERT INTO analysis_jobs (
                           arxiv_id, version, analysis_profile, status, attempt_count, max_attempts, created_at
                       ) VALUES (?, 1, ?, 'PENDING', 2, 3, ?)""",
                    (aid, cfg.analysis_profile, now_ms),
                )
    finally:
        c.close()

    # Case 1: Lease expires from 2nd SQLite connection AFTER launch-marker COMMIT (before Popen)!
    _hooks: list = []
    orig_mark = qmod.mark_session_batch_launched_in_tx
    orig_wtx = lmod.write_tx

    def _mark_then_expire_lease(c_arg, *a, **kw):
        res = orig_mark(c_arg, *a, **kw)

        def _after_commit() -> None:
            wc = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
            try:
                wc.execute("BEGIN IMMEDIATE")
                wc.execute(
                    "UPDATE analysis_jobs SET lease_until = 1 WHERE arxiv_id = '2612.89001'"
                )
                wc.execute("COMMIT")
            finally:
                wc.close()

        _hooks.append(_after_commit)
        return res

    def _wtx_hook(c_arg, **kw):
        @contextmanager
        def _cm():
            with orig_wtx(c_arg, **kw) as wc:
                yield wc
            while _hooks:
                fn = _hooks.pop(0)
                fn()

        return _cm()

    monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", _mark_then_expire_lease)
    monkeypatch.setattr(lmod, "write_tx", _wtx_hook)
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
    )
    monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", orig_mark)
    monkeypatch.setattr(lmod, "write_tx", orig_wtx)
    assert rep.batches_run == 0
    assert rep.jobs_failed == 0
    assert not spawn_log.exists()

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        r1 = c.execute(
            "SELECT status, attempt_count, max_attempts FROM analysis_jobs WHERE arxiv_id='2612.89001'"
        ).fetchone()
        assert (r1["status"], r1["attempt_count"], r1["max_attempts"]) in (("PENDING", 2, 3), ("RETRY_WAIT", 2, 3))
    finally:
        c.close()

    # Case 2: Wall clock expires during marker COMMIT lock wait (on :memory: session too, B33 clamping check)
    mem_c = sqlite3.connect(":memory:", isolation_level=None)
    from storage.db import configure_connection
    from storage.schema import TARGET_SCHEMA_VERSION, TARGET_TABLES
    configure_connection(mem_c)
    for spec in TARGET_TABLES:
        mem_c.execute(spec.create_sql)
        for idx_sql in spec.indexes_sql:
            mem_c.execute(idx_sql)
    mem_c.execute(
        "INSERT INTO schema_meta (key, value) VALUES ('target_schema_version', ?)",
        (TARGET_SCHEMA_VERSION,),
    )
    mem_c.execute(
        """INSERT INTO papers (
               arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
               first_seen_at, latest_version_first_seen_at, latest_version,
               categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
           ) VALUES ('2612.89099', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
        (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
    )
    mem_c.execute(
        """INSERT INTO paper_versions (
               arxiv_id, version, title, summary, authors_json, content_hash, content_source,
               arxiv_published_at, arxiv_updated_at, first_seen_at
           ) VALUES ('2612.89099', 1, 'T', 'A', '["Au"]', 'h', 'arxiv_api', ?, ?, ?)""",
        (now_ms, now_ms, now_ms),
    )
    mem_c.execute(
        """INSERT INTO analysis_jobs (
               arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
               worker_id, lease_token, lease_until, run_id, created_at
           ) VALUES ('2612.89099', 1, 'default', 'PROCESSING', 1, 3, 'w', 1, ?, 'r_mem', ?)""",
        (now_ms + 60_000, now_ms),
    )
    jid_mem = int(mem_c.execute("SELECT last_insert_rowid()").fetchone()[0])
    from consumer.queue import ClaimedJob, record_consumer_attempts
    cj_mem = ClaimedJob(
        job_id=jid_mem,
        arxiv_id="2612.89099",
        version=1,
        analysis_profile="default",
        attempt_count=1,
        max_attempts=3,
        lease_token=1,
        lease_until=now_ms + 60_000,
        worker_id="w",
        run_id="r_mem",
        created_at=now_ms,
    )
    base_mono = time.monotonic()
    mono_clock = {"t": base_mono}
    busy_history: list[int] = []
    orig_apply_busy = lmod.apply_busy_timeout

    def _spy_apply_busy(conn_a, dl, *, cap_ms=None, mono_fn=time.monotonic):
        ret = orig_apply_busy(conn_a, dl, cap_ms=cap_ms, mono_fn=lambda: mono_clock["t"])
        if ret is not None and dl is not None:
            busy_history.append(int(ret))
            if len(busy_history) == 1:
                mono_clock["t"] = base_mono + 0.08  # Shrink remaining budget after first clamped query!
        return ret

    monkeypatch.setattr(lmod, "apply_busy_timeout", _spy_apply_busy)
    with lmod.codex_session(mem_c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as smem:
        amem = record_consumer_attempts(mem_c, jobs=[cj_mem], batch_id="b_mem_clamp", now_ms=now_ms, session_token=smem.session_token)
        orig_mark_mem = qmod.mark_session_batch_launched_in_tx

        def _expire_mono_mem(*a, **kw):
            time.sleep(0.15)
            return orig_mark_mem(*a, **kw)

        monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", _expire_mono_mem)
        with pytest.raises(PreSpawnAbortError):
            smem.run(
                "p",
                config=load_codex_config(),
                attempt_ids=[amem[jid_mem]],
                expected_batch_id="b_mem_clamp",
                expected_source="consumer",
                expected_jobs=[cj_mem],
                pre_spawn_deadline_mono=base_mono + 0.12,
            )
    mem_c.close()
    assert len(busy_history) >= 2 and busy_history[0] >= 100 and busy_history[-1] <= 45
    assert not spawn_log.exists()
