"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._llm_and_backfill_shared import *  # noqa: F401,F403


def test_b30_post_commit_ro_query_and_post_close_wall_clock_expiry(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Wall-clock expiry during 2nd RO ownership query or right after ro_conn.close() aborts before spawn and refunds Consumer attempts."""
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError, codex_session, load_codex_config
    from consumer.config import load_consumer_config
    from consumer.queue import (
        ClaimedJob,
        abort_unlaunched_attempts_and_release_jobs,
        record_consumer_attempts,
        record_review_attempt,
    )

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_ro_post_home")
    spawn_log = tmp_path / "b30_ro_post_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_ro_post_codex",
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
    now_ms = 1_765_560_000_000
    orig_connect = lmod.sqlite3.connect

    class _RoHookConn:
        def __init__(self, inner, *, on_owner_query=None, on_close=None):
            self._inner = inner
            self._on_owner_query = on_owner_query
            self._on_close = on_close

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def __setattr__(self, name, value):
            if name in ("_inner", "_on_owner_query", "_on_close"):
                object.__setattr__(self, name, value)
            else:
                setattr(self._inner, name, value)

        def execute(self, sql, params=()):
            res = self._inner.execute(sql, params)
            if self._on_owner_query is not None and (
                "FROM analysis_jobs" in sql or "FROM review_inflight" in sql
            ):
                self._on_owner_query()
            return res

        def close(self):
            try:
                return self._inner.close()
            finally:
                if self._on_close is not None:
                    self._on_close()

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99201', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99201', 1, 'T1', 'S1', '["A"]', 'h1', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99201', 'normal', 'en', 'req_ro_post', ?, ?)""",
                (now_ms, now_ms + 30_000),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES ('2612.99201', 1, ?, 'PROCESSING', 1, 3, 'w_ro_post', 9, ?, 'run_ro_post', ?)""",
                (prof, now_ms + 30_000, now_ms),
            )
            j_row = c.execute("SELECT * FROM analysis_jobs WHERE run_id='run_ro_post'").fetchone()

        def _load_cj() -> ClaimedJob:
            jr = c.execute("SELECT * FROM analysis_jobs WHERE job_id=?", (int(j_row["job_id"]),)).fetchone()
            return ClaimedJob(
                **{
                    k: jr[k]
                    for k in (
                        "job_id",
                        "arxiv_id",
                        "version",
                        "analysis_profile",
                        "attempt_count",
                        "max_attempts",
                        "lease_token",
                        "lease_until",
                        "worker_id",
                        "run_id",
                        "created_at",
                    )
                }
            )

        for phase in ("during_second_ro_query", "after_ro_close"):
            clock = {"now": now_ms}
            ro_calls = {"n": 0}

            def _hooked_connect(target, *a, **kw):
                raw_conn = orig_connect(target, *a, **kw)
                if isinstance(target, str) and "mode=ro" in target:
                    ro_calls["n"] += 1
                    if ro_calls["n"] == 2:
                        if phase == "during_second_ro_query":
                            return _RoHookConn(
                                raw_conn,
                                on_owner_query=lambda: clock.__setitem__("now", now_ms + 31_000),
                            )
                        return _RoHookConn(
                            raw_conn,
                            on_close=lambda: clock.__setitem__("now", now_ms + 31_000),
                        )
                return raw_conn

            monkeypatch.setattr(lmod.sqlite3, "connect", _hooked_connect)

            # 1. Review reservation expiry
            ro_calls["n"] = 0
            clock["now"] = now_ms
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: clock["now"]) as sess_r:
                aid_r = record_review_attempt(
                    c,
                    batch_id=f"b_ro_rev_{phase}",
                    arxiv_id="2612.99201",
                    version=1,
                    request_id="req_ro_post",
                    now_ms=now_ms,
                    session_token=sess_r.session_token,
                )
                with pytest.raises(PreSpawnAbortError) as exc_r:
                    sess_r.run(
                        "p",
                        config=cfg,
                        attempt_ids=[aid_r],
                        expected_batch_id=f"b_ro_rev_{phase}",
                        expected_source="api_review",
                        expected_request_id="req_ro_post",
                    )
                assert exc_r.value.error_class == "pre_launch_fence"

            # 2. Consumer lease expiry + clean attempt refund
            with write_tx(c):
                c.execute(
                    """UPDATE analysis_jobs
                       SET status='PROCESSING', attempt_count=1, worker_id='w_ro_post',
                           lease_token=9, lease_until=?, run_id='run_ro_post'
                       WHERE job_id=?""",
                    (now_ms + 30_000, int(j_row["job_id"])),
                )
            cj = _load_cj()
            ro_calls["n"] = 0
            clock["now"] = now_ms
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: clock["now"]) as sess_c:
                amap_c = record_consumer_attempts(
                    c,
                    jobs=[cj],
                    batch_id=f"b_ro_cons_{phase}",
                    now_ms=now_ms,
                    session_token=sess_c.session_token,
                )
                with pytest.raises(PreSpawnAbortError) as exc_c:
                    sess_c.run(
                        "p",
                        config=cfg,
                        attempt_ids=[amap_c[cj.job_id]],
                        expected_batch_id=f"b_ro_cons_{phase}",
                        expected_source="consumer",
                        expected_jobs=[cj],
                    )
                assert exc_c.value.error_class == "pre_launch_fence"
                abort_unlaunched_attempts_and_release_jobs(
                    c,
                    attempt_ids=[amap_c[cj.job_id]],
                    jobs=[cj],
                    error_class=exc_c.value.error_class,
                    reason=str(exc_c.value),
                    now_ms=now_ms + 31_000,
                    store_dir=store_dir,
                    batch_id=f"b_ro_cons_{phase}",
                    attempt_map=amap_c,
                )
            jr_after = c.execute(
                "SELECT status, attempt_count, worker_id FROM analysis_jobs WHERE job_id=?",
                (cj.job_id,),
            ).fetchone()
            assert jr_after["status"] == "PENDING"
            assert int(jr_after["attempt_count"]) == 0
            assert jr_after["worker_id"] is None

        # Also verify owner_expired_fn directly inside _check_spawn_gates("pre_spawn")
        # right after _verify_owner_post_commit returns before spawn_session_process.
        monkeypatch.setattr(lmod.sqlite3, "connect", orig_connect)
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs
                   SET status='PROCESSING', attempt_count=1, worker_id='w_ro_post',
                       lease_token=10, lease_until=?, run_id='run_ro_post'
                   WHERE job_id=?""",
                (now_ms + 30_000, int(j_row["job_id"])),
            )
        cj_gate = _load_cj()
        gate_clock = {"now": now_ms}
        orig_run_exec = lmod.run_codex_exec

        def _advancing_run_exec(*a, **kw):
            orig_verify = kw["pre_spawn_verify_fn"]

            def _wrapped_verify():
                orig_verify()
                gate_clock["now"] = now_ms + 35_000

            kw["pre_spawn_verify_fn"] = _wrapped_verify
            return orig_run_exec(*a, **kw)

        monkeypatch.setattr(lmod, "run_codex_exec", _advancing_run_exec)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: gate_clock["now"]) as sess_g:
            amap_g = record_consumer_attempts(
                c,
                jobs=[cj_gate],
                batch_id="b_ro_gate",
                now_ms=now_ms,
                session_token=sess_g.session_token,
            )
            with pytest.raises(PreSpawnAbortError) as exc_g:
                sess_g.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_g[cj_gate.job_id]],
                    expected_batch_id="b_ro_gate",
                    expected_source="consumer",
                    expected_jobs=[cj_gate],
                )
            assert exc_g.value.error_class == "pre_launch_fence"
            abort_unlaunched_attempts_and_release_jobs(
                c,
                attempt_ids=[amap_g[cj_gate.job_id]],
                jobs=[cj_gate],
                error_class=exc_g.value.error_class,
                reason=str(exc_g.value),
                now_ms=now_ms + 35_000,
                store_dir=store_dir,
                batch_id="b_ro_gate",
                attempt_map=amap_g,
            )
        jr_gate = c.execute(
            "SELECT status, attempt_count FROM analysis_jobs WHERE job_id=?",
            (cj_gate.job_id,),
        ).fetchone()
        assert jr_gate["status"] == "PENDING" and int(jr_gate["attempt_count"]) == 0
        assert not spawn_log.exists()
    finally:
        c.close()


def test_b36_consumer_handoff_wait_bounded_by_lock_timeout(
    isolated_env: dict[str, Path],
) -> None:
    """B36: a consumer-style session with only lock_timeout must not wait forever on a held handoff flock."""
    from ai.llm import codex_session
    from storage.locks import (
        LockAcquisitionError,
        acquire_handoff_lock_fd,
        release_handoff_lock_fd,
    )

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    c = conn(db_path=db_path, store_dir=store_dir)
    handoff_fd = acquire_handoff_lock_fd("account-handoff", store_dir=store_dir)
    try:
        started = time.monotonic()
        with pytest.raises(LockAcquisitionError):
            with codex_session(c, store_dir=store_dir, lock_timeout=0.2):
                pass
        assert time.monotonic() - started < 5.0
    finally:
        release_handoff_lock_fd(handoff_fd)
        c.close()


def test_b36_thread_start_failure_releases_handoff_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: a failed worker start must not leave account-handoff.lock held."""
    from storage import locks

    store_dir = tmp_path / "store"
    store_dir.mkdir(mode=0o700)
    handoff_fd = locks.acquire_handoff_lock_fd("account-handoff", store_dir=store_dir)

    def _fail_start(self: object) -> None:
        raise RuntimeError("thread start failed")

    monkeypatch.setattr(locks.threading.Thread, "start", _fail_start)
    with pytest.raises(RuntimeError, match="thread start failed"):
        locks.write_confined_file(
            store_dir,
            "llm_responses",
            "response.txt",
            b"payload",
            deadline_mono=time.monotonic() + 5.0,
            handoff_lock_fd=handoff_fd,
        )
    probe_fd = locks.acquire_handoff_lock_fd(
        "account-handoff",
        store_dir=store_dir,
        deadline_mono=time.monotonic() + 1.0,
    )
    locks.release_handoff_lock_fd(probe_fd)


def test_run_codex_exec_cleanup_failure_does_not_mask_result_or_typed_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: post-exit temp cleanup must never replace a successful result or a typed account error."""
    codex_home = _setup_codex_home(tmp_path / "cleanup_home")
    mode_file = tmp_path / "cleanup_mode.txt"
    out_log = tmp_path / "cleanup_out_path.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "cleanup_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "ok":
    out_path = args[args.index("-o") + 1]
    Path({str(out_log)!r}).write_text(out_path, encoding="utf-8")
    Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
print(json.dumps({{"type": "error", "message": "exceeded retry limit, last status: 429 Too Many Requests"}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    import threading

    real_start = threading.Thread.start

    def _fail_cleanup_start(self: threading.Thread) -> None:
        if self.name == "codex-out-unlink" or self.name.startswith(
            "bounded-io-unlink"
        ):
            raise RuntimeError("thread start failed")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", _fail_cleanup_start)

    mode_file.write_text("ok", encoding="utf-8")
    text = run_codex_exec(
        "p", post_call_deadline_fn=lambda: time.monotonic() + 5.0
    )
    assert text == "VALID_TEXT"
    out_path = Path(out_log.read_text(encoding="utf-8"))
    assert out_path.exists()
    out_path.unlink()

    text = run_codex_exec("p")
    assert text == "VALID_TEXT"
    out_path = Path(out_log.read_text(encoding="utf-8"))
    assert not out_path.exists()

    mode_file.write_text("429", encoding="utf-8")
    with pytest.raises(CodexError) as exc_info:
        run_codex_exec(
            "p", post_call_deadline_fn=lambda: time.monotonic() + 0.01
        )
    assert exc_info.value.error_class == "rate_limited"


def test_codex_cleanup_start_failure_respects_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_home = _setup_codex_home(tmp_path / "cleanup_deadline_home")
    out_log = tmp_path / "cleanup_deadline_out_path.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "cleanup_deadline_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path({str(out_log)!r}).write_text(out_path, encoding="utf-8")
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    import threading

    real_start = threading.Thread.start

    def _fail_cleanup_start(self: threading.Thread) -> None:
        if self.name == "codex-out-unlink" or self.name.startswith(
            "bounded-io-unlink"
        ):
            raise RuntimeError("thread start failed")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", _fail_cleanup_start)

    real_unlink = os.unlink

    def _slow_unlink(path: object, *args: object, **kwargs: object) -> None:
        if "codex-out-" in str(path):
            time.sleep(1.5)
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _slow_unlink)

    started = time.monotonic()
    text = run_codex_exec(
        "p", post_call_deadline_fn=lambda: time.monotonic() + 0.4
    )
    elapsed = time.monotonic() - started
    out_path = Path(out_log.read_text(encoding="utf-8"))
    try:
        assert text == "VALID_TEXT"
        assert elapsed < 1.0
        assert out_path.exists()
    finally:
        if out_path.exists():
            real_unlink(out_path)


def test_codex_output_preparation_bounded_by_pre_spawn_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    import ai.llm as llm_mod
    from ai.llm import PreSpawnAbortError

    codex_home = _setup_codex_home(tmp_path / "prep_deadline_home")
    marker = tmp_path / "prep_spawned.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "prep_deadline_codex",
        f"""
import json, sys
from pathlib import Path
Path({str(marker)!r}).write_text("spawned", encoding="utf-8")
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    store_dir = tmp_path / "prep_store"
    store_dir.mkdir(mode=0o700)

    real_open = llm_mod.open_confined_private_subdir

    @contextmanager
    def _slow_open(*args: object, **kwargs: object):
        time.sleep(0.5)
        with real_open(*args, **kwargs) as value:
            yield value

    monkeypatch.setattr(llm_mod, "open_confined_private_subdir", _slow_open)
    started = time.monotonic()
    with pytest.raises(PreSpawnAbortError) as exc_info:
        run_codex_exec(
            "p",
            store_dir=store_dir,
            pre_spawn_deadline_mono=time.monotonic() + 0.05,
        )
    elapsed = time.monotonic() - started
    assert elapsed < 0.45
    assert exc_info.value.error_class in ("codex_busy", "runtime_budget_exceeded")
    assert not marker.exists()


def test_codex_pre_spawn_abort_cleanup_uses_pre_spawn_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ai.llm import PreSpawnAbortError

    codex_home = _setup_codex_home(tmp_path / "abort_cleanup_home")
    marker = tmp_path / "abort_spawned.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "abort_cleanup_codex",
        f"""
import json, sys
from pathlib import Path
Path({str(marker)!r}).write_text("spawned", encoding="utf-8")
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    store_dir = tmp_path / "abort_store"
    store_dir.mkdir(mode=0o700)

    real_unlink = os.unlink

    def _slow_unlink(path: object, *args: object, **kwargs: object) -> None:
        if "codex-out-" in str(path):
            time.sleep(1.5)
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _slow_unlink)

    def _abort() -> None:
        raise PreSpawnAbortError("pre-spawn expired", error_class="codex_busy")

    started = time.monotonic()
    with pytest.raises(PreSpawnAbortError):
        run_codex_exec(
            "p",
            store_dir=store_dir,
            pre_spawn_deadline_mono=time.monotonic() + 0.2,
            post_call_deadline_fn=lambda: time.monotonic() + 10.0,
            pre_spawn_commit_fn=_abort,
        )
    elapsed = time.monotonic() - started
    assert elapsed < 0.8
    assert not marker.exists()


def test_codex_output_tempdir_uses_explicit_store_over_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ai.llm import _codex_output_tempdir

    explicit = tmp_path / "explicit_store"
    explicit.mkdir(mode=0o700)
    env_store = tmp_path / "env_store"
    env_store.mkdir(mode=0o700)
    monkeypatch.setenv("ARXIV_STORE_DIR", str(env_store))
    expected = (explicit / "llm_responses").resolve()
    assert _codex_output_tempdir(explicit) == expected
    monkeypatch.delenv("ARXIV_STORE_DIR", raising=False)
    assert _codex_output_tempdir(explicit) == expected


def test_abandoned_codex_output_is_in_store_and_collected_by_retention(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as ret_mod

    store_dir = isolated_env["store_dir"]
    env_store = tmp_path / "env_store"
    env_store.mkdir(mode=0o700)
    monkeypatch.setenv("ARXIV_STORE_DIR", str(env_store))
    initialize_database(
        db_path=isolated_env["db_path"], store_dir=store_dir
    )
    codex_home = _setup_codex_home(tmp_path / "abandoned_home")
    out_log = tmp_path / "abandoned_out_path.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "abandoned_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path({str(out_log)!r}).write_text(out_path, encoding="utf-8")
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    import threading

    real_start = threading.Thread.start

    def _fail_cleanup_start(self: threading.Thread) -> None:
        if self.name == "codex-out-unlink" or self.name.startswith(
            "bounded-io-unlink"
        ):
            raise RuntimeError("thread start failed")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", _fail_cleanup_start)

    text = run_codex_exec(
        "p",
        store_dir=store_dir,
        post_call_deadline_fn=lambda: time.monotonic() + 0.4,
    )
    out_path = Path(out_log.read_text(encoding="utf-8"))
    try:
        assert text == "VALID_TEXT"
        assert out_path.parent.resolve() == (
            store_dir / "llm_responses"
        ).resolve()
        assert out_path.parent.resolve() != (
            env_store / "llm_responses"
        ).resolve()
        assert out_path.exists()
        old = time.time() - 61 * 86400
        os.utime(out_path, (old, old))
        c = conn(db_path=isolated_env["db_path"], store_dir=store_dir)
        try:
            removed = ret_mod._purge_orphan_responses(
                c,
                store_dir.resolve(),
                now_ms=int(time.time() * 1000),
                retention_days=60,
            )
        finally:
            c.close()
        assert removed == 1
        assert not out_path.exists()
    finally:
        if out_path.exists():
            out_path.unlink()


def test_consumer_default_runner_bounds_output_read_with_runtime_deadline(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    profile = get_analysis_profile(isolated_env["focus_file"])

    codex_home = _setup_codex_home(tmp_path / "consumer_deadline_home")
    markers = _make_item_block(1)
    fake_cli = _write_fake_codex(
        tmp_path / "consumer_deadline_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text({markers!r}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper_row(c, "2612.94001", profile=profile)
    finally:
        c.close()

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    cfg = type(cfg)(**{**cfg.__dict__, "max_runtime_seconds": 10})

    real_read_text = Path.read_text

    def _slow_read_text(self: Path, *args: object, **kwargs: object) -> str:
        if self.name.startswith("codex-out-"):
            time.sleep(6)
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", _slow_read_text)
    started = time.monotonic()
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        config=cfg,
    )
    elapsed = time.monotonic() - started
    assert elapsed < 6.0
    assert rep.jobs_succeeded == 0
    assert rep.jobs_failed + rep.jobs_retried >= 1


def test_persist_raw_llm_response_bounded_by_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ai.llm import persist_raw_llm_response
    import storage.locks as locks

    real_fsync = locks.os.fsync

    def _slow_fsync(fd: int) -> None:
        time.sleep(5)
        real_fsync(fd)

    monkeypatch.setattr(locks.os, "fsync", _slow_fsync)
    started = time.monotonic()
    with pytest.raises(locks.BoundedIOTimeoutError):
        persist_raw_llm_response(
            tmp_path,
            key_prefix="archive",
            raw_text="payload",
            deadline_mono=time.monotonic() + 0.2,
        )
    assert time.monotonic() - started < 2.0


def test_consumer_post_call_budget_starts_at_spawn() -> None:
    from types import SimpleNamespace

    from consumer.consumer import _make_default_codex_runner
    from consumer.queue import ClaimedJob

    clock = {"now": 0.0}
    observed: dict[str, float] = {}

    class FakeSession:
        is_active = True

        def run(self, prompt: str, **kwargs: object) -> str:
            clock["now"] = 1.6
            on_spawn = kwargs["on_spawn"]
            deadline_fn = kwargs["post_call_deadline_fn"]
            assert callable(on_spawn)
            assert callable(deadline_fn)
            on_spawn()
            observed["deadline"] = deadline_fn()
            return _make_item_block(0)

    job = ClaimedJob(
        job_id=1,
        arxiv_id="2612.12345",
        version=1,
        analysis_profile="profile",
        attempt_count=1,
        max_attempts=3,
        lease_token=1,
        lease_until=10_000_000,
        worker_id="worker",
        run_id="run",
        created_at=1,
    )
    conn = sqlite3.connect(":memory:")
    try:
        runner = _make_default_codex_runner(
            conn,
            codex_cfg=SimpleNamespace(timeout_seconds=1),
            focus_text="Focus",
            focus_hash="focus-hash",
            prompt_version="prompt-v",
            prepared_by_job_id={job.job_id: ("Title", "Summary", "input-hash")},
            runtime_mono_fn=lambda: clock["now"],
        )
        runner.bind_attempt_context(
            session=FakeSession(),
            batch_id="batch",
            attempt_ids=[1],
            mono_fn=lambda: clock["now"],
        )
        outputs = runner([job], None)
    finally:
        conn.close()

    assert len(outputs) == 1
    assert observed["deadline"] == pytest.approx(3.6)
    assert observed["deadline"] - 2.32 > 0.9
