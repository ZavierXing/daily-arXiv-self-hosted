"""Tests for retention package, fault injections, GC safety, and isolated rollback drill."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from consumer.queue import (
    ClaimedJob,
    attach_attempt_response_path,
    persist_pending_account_intake,
    read_batch_call_seq_readonly,
    record_consumer_attempts,
    record_review_attempt,
)
from deploy.api import server as api_server, store
from publisher import publisher as pub_mod
from retention import retention as ret_mod
from storage import db as storage_db
from storage.config import get_analysis_profile
from storage.db import conn as db_conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database

BASELINE_COMMIT = "022dc344c8b4acc8e3e383ef82611451a14ef817"
REPO_ROOT = Path(__file__).resolve().parent.parent


def _snapshot_tree(root: Path) -> dict[str, tuple[int, int, str]]:
    snap: dict[str, tuple[int, int, str]] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            st = p.stat()
            digest = hashlib.sha256(p.read_bytes()).hexdigest()
            snap[str(p.relative_to(root))] = (st.st_size, st.st_mtime_ns, digest)
    return snap


def _http_req(
    port: int,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    user: str = "alice",
    timeout: float = 15.0,
) -> tuple[int, dict[str, Any]]:
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        headers = {"X-Auth-User": user}
        payload = None
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        c.request(method, path, body=payload, headers=headers)
        resp = c.getresponse()
        return resp.status, json.loads(resp.read().decode("utf-8"))
    finally:
        c.close()


def _free_port_for_http() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


def _wait_http_port(port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            code, _ = _http_req(port, "GET", "/api/health")
            if code == 200:
                return
        except (OSError, ValueError):
            pass
        time.sleep(0.05)
    raise TimeoutError(f"API did not become ready on port {port}")


def _fake_run_cmd(commands: list[list[str]] | None = None) -> Any:
    def runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if commands is not None:
            commands.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    return runner


def _run_live(**kwargs: Any) -> tuple[int, dict[str, Any]]:
    kwargs.setdefault("run_cmd", _fake_run_cmd())
    return ret_mod.run_retention(dry_run=False, **kwargs)


def _write_fake_review_cli(tmp_path: Path, name: str) -> tuple[Path, Path]:
    codex_home = tmp_path / f"{name}_home"
    codex_home.mkdir(parents=True, exist_ok=True)
    (codex_home / "auth.json").write_text('{"tokens":{"access_token":"tok"}}', encoding="utf-8")
    (codex_home / "config.toml").write_text(
        'model = "gpt-6-luna"\n'
        'model_reasoning_effort = "max"\n'
        'model_provider = "openai_no_retry"\n\n'
        '[model_providers.openai_no_retry]\n'
        'name = "OpenAI Zero Retry"\n'
        'wire_api = "responses"\n'
        'request_max_retries = 0\n'
        'stream_max_retries = 0\n'
        'requires_openai_auth = true\n',
        encoding="utf-8",
    )
    cli_path = tmp_path / f"{name}_cli"
    cli_log = tmp_path / f"{name}_calls.log"
    cli_path.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "out_path = args[args.index('-o') + 1]\n"
        "_prompt = sys.stdin.read()\n"
        f"with open({str(cli_log)!r}, 'a', encoding='utf-8') as _fh:\n"
        "    _fh.write(_prompt + '\\n---CALL---\\n')\n"
        "Path(out_path).write_text('''@@VENUE_INDEX@@\n"
        "3\n"
        "@@SUMMARY@@\n"
        "Strong contribution.\n"
        "@@STRENGTHS@@\n"
        "- Solid experiments\n"
        "@@WEAKNESSES@@\n"
        "- Minor clarity gaps\n"
        "@@DETAILED@@\n"
        "- Detailed notes\n"
        "@@QUESTIONS@@\n"
        "- Any ablation?\n"
        "@@RATING@@\n"
        "8\n"
        "@@RECOMMEND@@\n"
        "accept\n"
        "@@CONFIDENCE@@\n"
        "4''', encoding='utf-8')\n"
        "print(json.dumps({'type': 'turn.completed'}))\n",
        encoding="utf-8",
    )
    cli_path.chmod(0o755)
    return cli_path, codex_home


def _seed_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    paper_date: str,
    seen_ms: int,
    latest_seen_ms: int | None = None,
    profile: str,
    title: str | None = None,
    job_status: str = "SUCCEEDED",
    lease_until: int | None = None,
    with_result: bool = True,
    response_rel_path: str | None = None,
    batch_id: str | None = None,
    worker_id: str = "w1",
    lease_token: int = 1,
    attempt_outcome: str = "succeeded",
    attempt_finished: bool = True,
) -> int | None:
    eff_latest_seen = seen_ms if latest_seen_ms is None else latest_seen_ms
    eff_title = title or f"Title for {arxiv_id}"
    payload = {
        "tldr": f"TLDR for {arxiv_id}",
        "topic": "ML Systems",
        "relevance_reason": "Matches research focus.",
    }
    job_id: int | None = None
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                arxiv_id,
                paper_date,
                seen_ms,
                eff_latest_seen,
                seen_ms,
                eff_latest_seen,
                1,
                json.dumps(["cs.LG"]),
                "cs.LG",
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                seen_ms,
                eff_latest_seen,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (
                arxiv_id,
                1,
                eff_title,
                f"Abstract for {arxiv_id}",
                json.dumps(["Author A"]),
                f"hash_{arxiv_id}",
                "arxiv_api",
                seen_ms,
                eff_latest_seen,
                seen_ms,
            ),
        )
        cur = c.execute(
            """INSERT INTO analysis_jobs (
                   arxiv_id, version, analysis_profile, status, attempt_count,
                   max_attempts, run_id, worker_id, lease_until, lease_token, created_at, completed_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                arxiv_id,
                1,
                profile,
                job_status,
                1,
                3,
                "run_seed",
                worker_id if job_status == "PROCESSING" else None,
                lease_until,
                lease_token,
                seen_ms,
                seen_ms if job_status == "SUCCEEDED" else None,
            ),
        )
        job_id = int(cur.lastrowid)
        if with_result:
            c.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash, prompt_version,
                       decision, relevance, payload_json, created_at, updated_at
                   ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    arxiv_id,
                    1,
                    profile,
                    f"in_{arxiv_id}",
                    "v1",
                    "INCLUDE",
                    9,
                    json.dumps(payload),
                    seen_ms,
                    seen_ms,
                ),
            )
        if response_rel_path is not None:
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, finished_at, outcome,
                       outcome_at, consumed_at, response_path
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    batch_id or f"batch_{arxiv_id}",
                    "consumer",
                    job_id,
                    arxiv_id,
                    1,
                    profile,
                    "run_seed",
                    worker_id,
                    lease_token,
                    seen_ms,
                    seen_ms if attempt_finished else None,
                    attempt_outcome if attempt_finished else None,
                    seen_ms if attempt_finished else None,
                    seen_ms if attempt_finished else None,
                    response_rel_path,
                ),
            )
    return job_id


def _seed_mark(c: sqlite3.Connection, user: str, arxiv_id: str, marked_ms: int, date: str) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO marks (user, id, title, url, date, categories, relevance_score, topic, marked_at)
               VALUES (?,?,?,?,?,?,?,?,?)""",
            (
                user,
                arxiv_id,
                f"Marked {arxiv_id}",
                f"https://arxiv.org/abs/{arxiv_id}",
                date,
                json.dumps(["cs.LG"]),
                9,
                "ML Systems",
                marked_ms,
            ),
        )


def _seed_review(c: sqlite3.Connection, user: str, arxiv_id: str, created_ms: int) -> None:
    sections = {
        "venue": "NeurIPS",
        "summary": "Review summary",
        "rating": 8,
        "recommend": "accept",
        "confidence": 4,
    }
    with write_tx(c):
        c.execute(
            """INSERT INTO reviews (
                   user, id, mode, lang, venue, model, title, sections,
                   rating, recommend, confidence, elapsed, created_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                user,
                arxiv_id,
                "deep",
                "en",
                "NeurIPS",
                "gpt-6-luna",
                f"Title for {arxiv_id}",
                json.dumps(sections),
                8,
                "accept",
                4,
                12.5,
                created_ms,
            ),
        )


def _setup_store(isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    monkeypatch.setattr(api_server, "DATA_DIR", str(isolated_env["data_dir"]))
    initialize_database(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    return get_analysis_profile()


def _dates() -> tuple[str, int, str, int]:
    now = datetime.now(timezone.utc)
    old_dt = now - timedelta(days=90)
    fresh_dt = now - timedelta(days=5)
    return (
        old_dt.date().isoformat(),
        int(old_dt.timestamp() * 1000),
        fresh_dt.date().isoformat(),
        int(fresh_dt.timestamp() * 1000),
    )


# ---------------------------------------------------------------------------
# 1. Zero-write CLEANUP_DRY_RUN=true on three DB shapes
# ---------------------------------------------------------------------------


def test_staging_arxiv_fetched_index_present_and_used(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_store(isolated_env, monkeypatch)
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        indexes = {
            str(row["name"])
            for row in c.execute("PRAGMA index_list(staging_papers)").fetchall()
        }
        assert "idx_staging_arxiv_fetched" in indexes
        plan = c.execute(
            "EXPLAIN QUERY PLAN " + ret_mod._CANDIDATES_CTE_SQL,
            {
                "cutoff_date": "2000-01-01",
                "staging_cutoff_ms": 0,
                "now_ms": int(time.time() * 1000),
            },
        ).fetchall()
        plan_text = " ".join(str(tuple(row)) for row in plan)
        assert "idx_staging_arxiv_fetched" in plan_text, plan_text
    finally:
        c.close()


def test_dry_run_cold_wal_zero_writes(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00001", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_paper(c, "2601.00002", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        c.close()

    # Cold DB after clean close (ensure no stray -wal/-shm)
    wal_file = isolated_env["store_dir"] / "store.sqlite3-wal"
    shm_file = isolated_env["store_dir"] / "store.sqlite3-shm"
    assert not wal_file.exists() or wal_file.stat().st_size == 0
    assert not shm_file.exists()

    monkeypatch.delenv("CLEANUP_DRY_RUN", raising=False)
    before = _snapshot_tree(isolated_env["store_dir"])
    rc, report = ret_mod.run_retention(dry_run=None)
    after = _snapshot_tree(isolated_env["store_dir"])

    assert rc == 0
    assert report["dry_run"] is True
    assert report["candidate_ids"] == ["2601.00001"]
    assert before == after
    assert not shm_file.exists()


def test_dry_run_nonempty_wal_without_shm_zero_writes(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_dir = tmp_path / "src_wal"
    src_dir.mkdir()
    src_db = src_dir / "store.sqlite3"
    initialize_database(db_path=src_db, store_dir=src_dir)
    profile = get_analysis_profile()
    old_date, old_ms, fresh_date, fresh_ms = _dates()

    # Seed base paper and checkpoint so main DB has fresh paper only.
    c1 = db_conn(db_path=src_db, store_dir=src_dir)
    c1.execute("PRAGMA wal_autocheckpoint=0")
    _seed_paper(c1, "2601.00010", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
    c1.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    # Hold a second reader while committing expired paper so -wal remains uncheckpointed.
    c_reader = sqlite3.connect(str(src_db))
    c_reader.execute("BEGIN")
    c_reader.execute("SELECT COUNT(*) FROM papers").fetchone()
    _seed_paper(c1, "2601.00011", paper_date=old_date, seen_ms=old_ms, profile=profile)

    src_wal = src_dir / "store.sqlite3-wal"
    assert src_wal.exists() and src_wal.stat().st_size > 0
    shutil.copy2(src_db, isolated_env["db_path"])
    shutil.copy2(src_wal, isolated_env["store_dir"] / "store.sqlite3-wal")
    c_reader.rollback()
    c_reader.close()
    c1.close()

    shm_file = isolated_env["store_dir"] / "store.sqlite3-shm"
    assert not shm_file.exists()
    monkeypatch.setenv("CLEANUP_DRY_RUN", "true")

    before = _snapshot_tree(isolated_env["store_dir"])
    assert ret_mod.main([]) == 0
    rc, report = ret_mod.run_retention(dry_run=None)
    after = _snapshot_tree(isolated_env["store_dir"])

    assert rc == 0
    assert report["candidate_ids"] == ["2601.00011"]
    assert before == after
    assert not shm_file.exists()


def test_dry_run_concurrent_wal_writer_consistent_and_never_opens_live_db(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00020", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    real_connect = sqlite3.connect
    opened_targets: list[str] = []
    reader_tid = threading.get_ident()

    def tracking_connect(target: Any, *args: Any, **kwargs: Any) -> sqlite3.Connection:
        if threading.get_ident() == reader_tid:
            opened_targets.append(str(target))
        return real_connect(target, *args, **kwargs)

    monkeypatch.setattr(ret_mod.sqlite3, "connect", tracking_connect)

    stop_writer = threading.Event()
    writer_started = threading.Event()
    writer_errors: list[BaseException] = []

    def writer_loop() -> None:
        wc = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
        wc.execute("PRAGMA wal_autocheckpoint=0")
        idx = 0
        try:
            writer_started.set()
            while not stop_writer.is_set() and idx < 40:
                idx += 1
                pid = f"2602.{10000 + idx}"
                _seed_paper(wc, pid, paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
                time.sleep(0.005)
        except BaseException as exc:
            writer_errors.append(exc)
        finally:
            wc.close()

    th = threading.Thread(target=writer_loop, daemon=True)
    th.start()
    writer_started.wait(timeout=5)
    try:
        rc, report = ret_mod.run_retention(dry_run=True)
    finally:
        stop_writer.set()
        th.join(timeout=5)

    assert not writer_errors
    assert rc == 0
    assert report["candidate_ids"] == ["2601.00020"]
    live_str = str(isolated_env["db_path"].resolve())
    assert opened_targets, "Expected temp-copy sqlite3.connect call"
    for t in opened_targets:
        assert live_str not in t


def test_dry_run_matches_live_after_null_lease_recovery(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00901",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
            job_status="PROCESSING",
            lease_until=None,
        )
    finally:
        c.close()

    rc, dry = ret_mod.run_retention(dry_run=True, run_cmd=_fake_run_cmd())
    assert rc == 0
    assert dry["candidate_ids"] == ["2601.00901"]

    rc_live, live = _run_live()
    assert rc_live == 0
    assert live["deleted_papers"] == 1


def test_dry_run_replays_pending_account_outcome_before_candidates(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    now_ms = int(time.time() * 1000)
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00911",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
            job_status="PROCESSING",
            lease_until=None,
        )
        row = c.execute(
            "SELECT * FROM analysis_jobs WHERE arxiv_id='2601.00911'"
        ).fetchone()
        assert row is not None
        job = ClaimedJob(
            job_id=int(row["job_id"]),
            arxiv_id=str(row["arxiv_id"]),
            version=int(row["version"]),
            analysis_profile=str(row["analysis_profile"]),
            attempt_count=int(row["attempt_count"]),
            max_attempts=int(row["max_attempts"]),
            lease_token=int(row["lease_token"]),
            lease_until=int(row["lease_until"] or 0),
            worker_id=str(row["worker_id"]),
            run_id=str(row["run_id"]),
            created_at=int(row["created_at"]),
        )
        attempt_id = record_consumer_attempts(
            c, jobs=[job], batch_id="b_dry_account", now_ms=now_ms
        )[job.job_id]
        with write_tx(c):
            c.execute(
                """UPDATE llm_attempts
                   SET outcome='rate_limited', error_class='rate_limited',
                       retry_at=?, outcome_at=?
                   WHERE attempt_id=?""",
                (now_ms + 900_000, now_ms, attempt_id),
            )
    finally:
        c.close()

    rc, dry = ret_mod.run_retention(dry_run=True, run_cmd=_fake_run_cmd())
    assert rc == 0
    assert dry["candidate_ids"] == ["2601.00911"]

    rc_live, live = _run_live()
    assert rc_live == 0
    assert live["deleted_papers"] == 1


def test_dry_run_snapshot_includes_wal_only_eligible_row_and_stays_outside_store(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00030", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    commit_signal = tmp_path / "commit.signal"
    parked_signal = tmp_path / "parked.signal"
    release_signal = tmp_path / "release.signal"
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            """
import sqlite3, sys, time
from pathlib import Path
db, commit, parked, release, old_date, old_ms = sys.argv[1:7]
c = sqlite3.connect(db, isolation_level=None)
c.execute("PRAGMA wal_autocheckpoint=0")
while not Path(commit).exists():
    time.sleep(0.005)
c.execute(
    """ + '"""' + """
    INSERT INTO papers (
        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
        first_seen_at, latest_version_first_seen_at, latest_version,
        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
    ) VALUES ('2601.00031', ?, ?, ?, ?, ?, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', ?, ?)
    """ + '"""' + """,
    (old_date, old_ms, old_ms, old_ms, old_ms, old_ms, old_ms),
)
c.commit()
Path(parked).write_text("1")
while not Path(release).exists():
    time.sleep(0.005)
c.close()
""",
            str(isolated_env["db_path"]),
            str(commit_signal),
            str(parked_signal),
            str(release_signal),
            old_date,
            str(old_ms),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    real_copy2 = storage_db.shutil.copy2
    first_main_copy = [True]
    parked_store_snapshot: dict[str, tuple[int, int, str]] = {}

    def coordinated_copy2(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
        result = real_copy2(src, dst, *args, **kwargs)
        src_s = str(src)
        if (
            first_main_copy[0]
            and src_s.endswith("store.sqlite3")
            and not src_s.endswith(("-wal", "-shm"))
        ):
            first_main_copy[0] = False
            commit_signal.write_text("1")
            deadline = time.monotonic() + 10
            while not parked_signal.exists():
                if time.monotonic() > deadline:
                    raise TimeoutError("WAL writer did not park")
                time.sleep(0.005)
            parked_store_snapshot.update(_snapshot_tree(isolated_env["store_dir"]))
        return result

    monkeypatch.setattr(storage_db.shutil, "copy2", coordinated_copy2)

    connect_targets: list[str] = []
    real_connect = sqlite3.connect

    def tracking_connect(target: Any, *args: Any, **kwargs: Any) -> sqlite3.Connection:
        connect_targets.append(str(target))
        return real_connect(target, *args, **kwargs)

    monkeypatch.setattr(ret_mod.sqlite3, "connect", tracking_connect)

    recorded_temp_dirs: list[str | None] = []
    real_tempdir = tempfile.TemporaryDirectory

    def tracking_tempdir(*args: Any, **kwargs: Any) -> Any:
        recorded_temp_dirs.append(kwargs.get("dir"))
        return real_tempdir(*args, **kwargs)

    monkeypatch.setattr(ret_mod.tempfile, "TemporaryDirectory", tracking_tempdir)
    monkeypatch.setenv("TMPDIR", str(isolated_env["store_dir"]))

    try:
        rc, report = ret_mod.run_retention(dry_run=True, run_cmd=_fake_run_cmd())
        after = _snapshot_tree(isolated_env["store_dir"])
    finally:
        release_signal.write_text("1")
        child.wait(timeout=10)
        if child.returncode != 0:
            err = child.stderr.read() if child.stderr else ""
            raise AssertionError(f"WAL writer failed: {err}")

    assert rc == 0, report
    assert report["candidate_ids"] == ["2601.00030", "2601.00031"]
    assert parked_store_snapshot
    assert after == parked_store_snapshot
    assert connect_targets, "Expected a dry-run snapshot connection"
    live_db = str(isolated_env["db_path"].resolve())
    for target in connect_targets:
        assert live_db not in target
    assert recorded_temp_dirs, "Expected a retention temp directory"
    store_resolved = isolated_env["store_dir"].resolve()
    for raw_dir in recorded_temp_dirs:
        assert raw_dir is not None
        assert not Path(raw_dir).resolve().is_relative_to(store_resolved)


def test_dry_run_survives_last_writer_checkpointing_wal_during_copy(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00040", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    ready = tmp_path / "writer_ready"
    close_signal = tmp_path / "writer_close"
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            """
import json, sqlite3, sys, time
from pathlib import Path
db, ready, close_signal, old_date, old_ms = sys.argv[1:6]
c = sqlite3.connect(db, isolation_level=None)
c.execute("PRAGMA wal_autocheckpoint=0")
c.execute(
    "INSERT INTO papers ("
    "arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,"
    "first_seen_at, latest_version_first_seen_at, latest_version,"
    "categories_json, primary_category, abs_url, pdf_url, created_at, updated_at"
    ") VALUES ('2601.00041', ?, ?, ?, ?, ?, 1, ?, 'cs.LG', 'a', 'p', ?, ?)",
    (old_date, old_ms, old_ms, old_ms, old_ms, json.dumps(["cs.LG"]), old_ms, old_ms),
)
c.commit()
Path(ready).write_text("1")
while not Path(close_signal).exists():
    time.sleep(0.005)
c.close()
""",
            str(isolated_env["db_path"]),
            str(ready),
            str(close_signal),
            old_date,
            str(old_ms),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 10
    while not ready.exists():
        if child.poll() is not None:
            err = child.stderr.read() if child.stderr else ""
            raise AssertionError(f"WAL writer exited early: {err}")
        if time.monotonic() > deadline:
            child.kill()
            raise TimeoutError("WAL writer did not become ready")
        time.sleep(0.005)
    assert (isolated_env["store_dir"] / "store.sqlite3-wal").exists()

    real_copy2 = storage_db.shutil.copy2
    signaled = [False]

    def coordinated_copy2(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
        result = real_copy2(src, dst, *args, **kwargs)
        src_s = str(src)
        if (
            not signaled[0]
            and src_s.endswith("store.sqlite3")
            and not src_s.endswith(("-wal", "-shm"))
        ):
            signaled[0] = True
            close_signal.write_text("1")
            child.wait(timeout=10)
        return result

    monkeypatch.setattr(storage_db.shutil, "copy2", coordinated_copy2)
    try:
        rc, report = ret_mod.run_retention(dry_run=True, run_cmd=_fake_run_cmd())
    finally:
        close_signal.write_text("1")
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=10)
        if child.returncode is not None and child.returncode != 0:
            err = child.stderr.read() if child.stderr else ""
            raise AssertionError(f"WAL writer failed: {err}")

    assert rc == 0, report
    assert report["candidate_ids"] == ["2601.00040", "2601.00041"]
    assert not (isolated_env["store_dir"] / "store.sqlite3-wal").exists()
    assert not (isolated_env["store_dir"] / "store.sqlite3-shm").exists()
    assert signaled[0]


# ---------------------------------------------------------------------------
# 2. Mark/review preservation + orphan marks HTTP + PUT 409/410 + PRAGMA FKs
# ---------------------------------------------------------------------------


def test_expired_starred_paper_and_mark_preserved(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []
        _seed_paper(c, "2601.00101", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_mark(c, "alice", "2601.00101", old_ms, old_date)
    finally:
        c.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 0

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00101'").fetchone() is not None
        mark = c2.execute("SELECT title FROM marks WHERE user='alice' AND id='2601.00101'").fetchone()
        assert mark is not None and mark["title"] == "Marked 2601.00101"
    finally:
        c2.close()


def test_expired_unstarred_paper_and_review_deleted_with_deleted_put_guard(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00102", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_review(c, "alice", "2601.00102", old_ms)
    finally:
        c.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 1

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00102'").fetchone() is None
        assert c2.execute("SELECT 1 FROM reviews WHERE id='2601.00102'").fetchone() is None
    finally:
        c2.close()

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code_put, put_err = _http_req(
            port, "PUT", "/api/marks/2601.00102", {"title": "Deleted Paper"}
        )
        assert code_put in (409, 410)
        assert put_err.get("error") == "paper_not_found"

        c3 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
        try:
            assert (
                c3.execute(
                    "SELECT 1 FROM marks WHERE user='alice' AND id='2601.00102'"
                ).fetchone()
                is None
            )
        finally:
            c3.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=5)


def test_orphan_mark_survives_and_is_http_readable_and_deletable(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_mark(c, "alice", "2601.00103", old_ms, old_date)
    finally:
        c.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 0

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code, marks_body = _http_req(port, "GET", "/api/marks")
        assert code == 200
        assert [m["id"] for m in marks_body["marks"]] == ["2601.00103"]

        code_del, del_body = _http_req(port, "DELETE", "/api/marks/2601.00103")
        assert code_del == 200
        assert del_body["marked"] is False

        code2, marks_body2 = _http_req(port, "GET", "/api/marks")
        assert code2 == 200
        assert marks_body2["marks"] == []
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=5)


# ---------------------------------------------------------------------------
# 3. Protection rules + Mixed-date JSONL rebuild parity
# ---------------------------------------------------------------------------


def test_protection_rules_and_mixed_date_jsonl_rebuild(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, fresh_ms = _dates()
    now_ms = int(time.time() * 1000)

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        # Expired unstarred A (should be deleted)
        _seed_paper(c, "2601.00201", paper_date=old_date, seen_ms=old_ms, profile=profile)
        # Same paper_date as A, but latest_version_first_seen_at is fresh (retained in DB + JSONL)
        _seed_paper(
            c,
            "2601.00202",
            paper_date=old_date,
            seen_ms=old_ms,
            latest_seen_ms=fresh_ms,
            profile=profile,
        )
        # Unexpired review_inflight protects paper in DB + JSONL
        _seed_paper(c, "2601.00203", paper_date=old_date, seen_ms=old_ms, profile=profile)
        # Active stale-profile PROCESSING lease protects paper in DB
        _seed_paper(
            c,
            "2601.00204",
            paper_date=old_date,
            seen_ms=old_ms,
            profile="stale_old_profile",
            job_status="PROCESSING",
            lease_until=now_ms + 300_000,
            with_result=False,
        )
        # Active staging_papers within STAGING_TTL_HOURS protects paper in DB + JSONL
        _seed_paper(c, "2601.00205", paper_date=old_date, seen_ms=old_ms, profile=profile)
        # Active current-profile PROCESSING lease with an existing result stays in DB + JSONL
        _seed_paper(
            c,
            "2601.00206",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
            job_status="PROCESSING",
            lease_until=now_ms + 300_000,
        )
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (
                       user, arxiv_id, mode, lang, request_id, started_at, expires_at
                   ) VALUES (?,?,?,?,?,?,?)""",
                ("alice", "2601.00203", "deep", "en", "req-prot-1", now_ms, now_ms + 300_000),
            )
            c.execute(
                """INSERT INTO staging_papers (
                       run_id, category, arxiv_id, version, title, summary, authors_json,
                       content_hash, arxiv_published_at, arxiv_updated_at, primary_category,
                       categories_json, source_fetched_at, primary_fetched_at
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "run_stage",
                    "cs.LG",
                    "2601.00205",
                    1,
                    "Staged Paper",
                    "Abstract",
                    '["A"]',
                    "h205",
                    old_ms,
                    old_ms,
                    "cs.LG",
                    '["cs.LG"]',
                    now_ms,
                    now_ms,
                ),
            )
        pub_mod.rebuild_all_from_db(
            c,
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            current_profile=profile,
        )
    finally:
        c.close()

    jsonl_path = isolated_env["data_dir"] / f"{old_date}_AI_enhanced_English.jsonl"
    pre_ids = {json.loads(line)["id"] for line in jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()}
    assert pre_ids == {
        "2601.00201",
        "2601.00202",
        "2601.00203",
        "2601.00205",
        "2601.00206",
    }

    rc, report = _run_live(staging_ttl_hours=24)
    assert rc == 0
    assert report["deleted_papers"] == 1

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        remaining = {r["arxiv_id"] for r in c2.execute("SELECT arxiv_id FROM papers").fetchall()}
        assert remaining == {
            "2601.00202",
            "2601.00203",
            "2601.00204",
            "2601.00205",
            "2601.00206",
        }
    finally:
        c2.close()

    post_ids = {json.loads(line)["id"] for line in jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()}
    assert post_ids == {
        "2601.00202",
        "2601.00203",
        "2601.00205",
        "2601.00206",
    }


# ---------------------------------------------------------------------------
# 4. Concurrent HTTP PUT /api/marks and POST /api/review + Retention crashes
# ---------------------------------------------------------------------------


def test_retention_rebuild_uses_configured_publish_profile(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    analysis_profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()
    publish_profile = "publish_only_profile"
    monkeypatch.setenv("PUBLISH_PROFILE", publish_profile)

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00901", paper_date=old_date, seen_ms=old_ms, profile=analysis_profile)
        _seed_paper(c, "2601.00902", paper_date=fresh_date, seen_ms=fresh_ms, profile=publish_profile)
        pub_mod.rebuild_all_from_db(
            c,
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    finally:
        c.close()

    fresh_jsonl = isolated_env["data_dir"] / f"{fresh_date}_AI_enhanced_English.jsonl"
    assert fresh_jsonl.exists()
    assert "2601.00902" in fresh_jsonl.read_text(encoding="utf-8")

    rc, report = _run_live()
    assert rc == 0
    assert report["deleted_papers"] == 1
    assert fresh_jsonl.exists()
    assert "2601.00902" in fresh_jsonl.read_text(encoding="utf-8")
    manifest = (isolated_env["assets_dir"] / "file-list.txt").read_text(encoding="utf-8")
    assert f"{fresh_date}_AI_enhanced_English.jsonl" in manifest


def test_concurrent_http_marks_and_review_during_retention(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()

    cli_path, codex_home = _write_fake_review_cli(tmp_path, "ret_conc")
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00301", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_paper(c, "2601.00302", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
        _seed_paper(c, "2601.00303", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
    finally:
        c.close()

    entered_tx = threading.Event()
    allow_tx = threading.Event()
    orig_recover = ret_mod.recover_pending_account_outcomes_in_tx

    def gated_recover(*args: Any, **kwargs: Any) -> Any:
        entered_tx.set()
        assert allow_tx.wait(timeout=10)
        return orig_recover(*args, **kwargs)

    monkeypatch.setattr(ret_mod, "recover_pending_account_outcomes_in_tx", gated_recover)

    put_at_boundary = threading.Event()
    review_at_boundary = threading.Event()
    orig_mark_put = store.mark_put_checked

    def mark_put_tracking(*args: Any, **kwargs: Any) -> Any:
        put_at_boundary.set()
        return orig_mark_put(*args, **kwargs)

    orig_reserve = store.reserve_review_inflight

    def reserve_tracking(*args: Any, **kwargs: Any) -> Any:
        review_at_boundary.set()
        return orig_reserve(*args, **kwargs)

    monkeypatch.setattr(store, "mark_put_checked", mark_put_tracking)
    monkeypatch.setattr(store, "reserve_review_inflight", reserve_tracking)
    cli_log = tmp_path / "ret_conc_calls.log"

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    srv_th = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_th.start()

    ret_result: list[tuple[int, dict[str, Any]]] = []
    ret_th = threading.Thread(
        target=lambda: ret_result.append(_run_live()),
        daemon=True,
    )
    try:
        ret_th.start()
        assert entered_tx.wait(timeout=10)

        # Retention is inside its BEGIN IMMEDIATE deletion transaction with
        # publish.lock held. The expired paper is still visible to readers.
        c_visible = db_conn(
            db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
        )
        try:
            assert (
                c_visible.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00301'").fetchone()
                is not None
            )
        finally:
            c_visible.close()

        put_expired: list[tuple[int, dict[str, Any]]] = []
        rev_fresh: list[tuple[int, dict[str, Any]]] = []
        rev_expired: list[tuple[int, dict[str, Any]]] = []

        t_put = threading.Thread(
            target=lambda: put_expired.append(
                _http_req(port, "PUT", "/api/marks/2601.00301", {"title": "Expired Mark"})
            ),
            daemon=True,
        )
        t_rev_fresh = threading.Thread(
            target=lambda: rev_fresh.append(
                _http_req(
                    port,
                    "POST",
                    "/api/review",
                    {"id": "2601.00303", "mode": "deep", "lang": "en"},
                    timeout=30.0,
                )
            ),
            daemon=True,
        )
        t_rev_expired = threading.Thread(
            target=lambda: rev_expired.append(
                _http_req(
                    port,
                    "POST",
                    "/api/review",
                    {"id": "2601.00301", "mode": "deep", "lang": "en"},
                    timeout=30.0,
                )
            ),
            daemon=True,
        )
        t_put.start()
        t_rev_fresh.start()
        t_rev_expired.start()
        assert put_at_boundary.wait(timeout=10)
        assert review_at_boundary.wait(timeout=10)
        allow_tx.set()
        ret_th.join(timeout=10)
        t_put.join(timeout=15)
        t_rev_fresh.join(timeout=30)
        t_rev_expired.join(timeout=30)

        assert ret_result and ret_result[0][0] == 0
        assert put_expired and put_expired[0][0] == 409
        assert put_expired[0][1].get("error") in ("paper_not_found", "store_busy")
        assert rev_fresh and rev_fresh[0][0] == 200
        assert rev_fresh[0][1]["id"] == "2601.00303"
        assert rev_expired and rev_expired[0][0] == 404
        assert rev_expired[0][1].get("error") == "paper_not_found"
        assert cli_log.exists()
        assert cli_log.read_text(encoding="utf-8").count("---CALL---") == 1

        # A retry after Retention finishes confirms the expired paper stays unmarked.
        code2, put_err2 = _http_req(
            port, "PUT", "/api/marks/2601.00301", {"title": "Expired Mark"}
        )
        assert code2 == 409
        assert put_err2.get("error") == "paper_not_found"

        c_chk = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
        try:
            assert (
                c_chk.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00301'").fetchone()
                is None
            )
            assert (
                c_chk.execute(
                    "SELECT 1 FROM marks WHERE user='alice' AND id='2601.00301'"
                ).fetchone()
                is None
            )
            assert (
                c_chk.execute("SELECT 1 FROM reviews WHERE id='2601.00301'").fetchone()
                is None
            )
            assert (
                c_chk.execute(
                    "SELECT 1 FROM reviews WHERE user='alice' AND id='2601.00303'"
                ).fetchone()
                is not None
            )
            assert (
                c_chk.execute(
                    "SELECT 1 FROM review_inflight WHERE arxiv_id IN ('2601.00301','2601.00303')"
                ).fetchone()
                is None
            )
        finally:
            c_chk.close()
    finally:
        allow_tx.set()
        srv.shutdown()
        srv.server_close()
        srv_th.join(timeout=5)


def test_http_race_uses_separate_processes_and_real_lock_boundaries(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()

    cli_path, codex_home = _write_fake_review_cli(tmp_path, "proc_race")
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00311", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_paper(c, "2601.00313", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
    finally:
        c.close()

    entered_tx = tmp_path / "entered_tx"
    release_tx = tmp_path / "release_tx"
    boundary_dir = tmp_path / "boundaries"
    boundary_dir.mkdir()
    cli_log = tmp_path / "proc_race_calls.log"

    env_base = os.environ.copy()
    env_base.update(
        {
            "PYTHONPATH": str(REPO_ROOT),
            "ARXIV_STORE_DIR": str(isolated_env["store_dir"]),
            "DATA_DIR": str(isolated_env["data_dir"]),
            "ASSETS_DIR": str(isolated_env["assets_dir"]),
            "RESEARCH_FOCUS_PATH": str(isolated_env["focus_file"]),
            "LLM_PROVIDER": "codex",
            "CODEX_CLI_PATH": str(cli_path),
            "CODEX_HOME": str(codex_home),
            "CODEX_MODEL": "gpt-6-luna",
            "CODEX_REASONING_EFFORT": "max",
            "CLEANUP_DRY_RUN": "false",
        }
    )
    retention_script = f"""
import os, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, {str(REPO_ROOT)!r})
from retention import retention as r
_real = r.recover_pending_account_outcomes_in_tx
def _gated(*args, **kwargs):
    Path({str(entered_tx)!r}).write_text('1')
    while not Path({str(release_tx)!r}).exists():
        time.sleep(0.01)
    return _real(*args, **kwargs)
r.recover_pending_account_outcomes_in_tx = _gated
def fake(cmd, **kwargs):
    return subprocess.CompletedProcess(cmd, 0, '', '')
r.run_retention(dry_run=False, run_cmd=fake)
"""
    retention = subprocess.Popen(
        [sys.executable, "-c", retention_script],
        cwd=str(REPO_ROOT),
        env=env_base,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 20
        while not entered_tx.exists():
            if retention.poll() is not None:
                raise AssertionError(retention.stderr.read() if retention.stderr else "retention exited")
            if time.monotonic() > deadline:
                raise TimeoutError("retention did not enter deletion transaction")
            time.sleep(0.02)

        port = _free_port_for_http()
        api_script = f"""
import os, sys
from pathlib import Path
sys.path.insert(0, {str(REPO_ROOT)!r})
from deploy.api import server as s
from deploy.api import store
from storage.locks import LockAcquisitionError, file_lock
_put = store.mark_put_checked
_reserve = store.reserve_review_inflight
boundary = Path({str(boundary_dir)!r})
def _require_contended_publish_lock():
    try:
        with file_lock('publish', store_dir=os.environ['ARXIV_STORE_DIR'], blocking=False):
            pass
    except LockAcquisitionError:
        return
    raise RuntimeError('retention did not hold publish.lock')
def _put_track(*args, **kwargs):
    _require_contended_publish_lock()
    (boundary / 'put_2601.00311').write_text('1')
    return _put(*args, **kwargs)
def _reserve_track(*args, **kwargs):
    _require_contended_publish_lock()
    paper_id = args[1] if len(args) > 1 else kwargs.get('paper_id')
    (boundary / f'review_{{paper_id}}').write_text('1')
    return _reserve(*args, **kwargs)
store.mark_put_checked = _put_track
store.reserve_review_inflight = _reserve_track
store.initialize_database = lambda: None
s.main([])
"""
        api_env = env_base.copy()
        api_env.update({"REVIEW_BIND": "127.0.0.1", "REVIEW_PORT": str(port)})
        api = subprocess.Popen(
            [sys.executable, "-c", api_script],
            cwd=str(REPO_ROOT),
            env=api_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            _wait_http_port(port)
            holders: dict[str, list[tuple[int, dict[str, Any]]]] = {
                "put": [],
                "rev_expired": [],
                "rev_fresh": [],
            }
            threads = [
                threading.Thread(
                    target=lambda: holders["put"].append(
                        _http_req(port, "PUT", "/api/marks/2601.00311", {"title": "Expired"})
                    ),
                    daemon=True,
                ),
                threading.Thread(
                    target=lambda: holders["rev_expired"].append(
                        _http_req(
                            port,
                            "POST",
                            "/api/review",
                            {"id": "2601.00311", "mode": "deep", "lang": "en"},
                            timeout=30.0,
                        )
                    ),
                    daemon=True,
                ),
                threading.Thread(
                    target=lambda: holders["rev_fresh"].append(
                        _http_req(
                            port,
                            "POST",
                            "/api/review",
                            {"id": "2601.00313", "mode": "deep", "lang": "en"},
                            timeout=30.0,
                        )
                    ),
                    daemon=True,
                ),
            ]
            for t in threads:
                t.start()
            deadline = time.monotonic() + 10
            while not (
                (boundary_dir / "put_2601.00311").exists()
                and (boundary_dir / "review_2601.00311").exists()
            ):
                if time.monotonic() > deadline:
                    raise TimeoutError("HTTP requests did not reach the lock boundary")
                time.sleep(0.01)
            release_tx.write_text("1")
            for t in threads:
                t.join(timeout=30)
            retention.wait(timeout=20)
            if retention.returncode != 0:
                raise AssertionError(retention.stderr.read() if retention.stderr else "retention failed")

            assert holders["put"] and holders["put"][0][0] == 409
            assert holders["rev_expired"] and holders["rev_expired"][0][0] == 404
            assert holders["rev_fresh"] and holders["rev_fresh"][0][0] == 200
            assert holders["rev_fresh"][0][1]["id"] == "2601.00313"
            assert cli_log.exists()
            assert cli_log.read_text(encoding="utf-8").count("---CALL---") == 1

            c_chk = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
            try:
                assert c_chk.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00311'").fetchone() is None
                assert c_chk.execute("SELECT 1 FROM marks WHERE id='2601.00311'").fetchone() is None
                assert c_chk.execute("SELECT 1 FROM reviews WHERE id='2601.00311'").fetchone() is None
                assert c_chk.execute("SELECT 1 FROM review_inflight WHERE arxiv_id='2601.00311'").fetchone() is None
                assert c_chk.execute("SELECT 1 FROM reviews WHERE id='2601.00313'").fetchone() is not None
            finally:
                c_chk.close()
        finally:
            release_tx.write_text("1")
            api.terminate()
            api.wait(timeout=10)
    finally:
        release_tx.write_text("1")
        if retention.poll() is None:
            retention.terminate()
            retention.wait(timeout=10)


def test_post_commit_crash_before_rebuild_and_mid_jsonl_rewrite_recovery(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()
    fresh2_date = (datetime.now(timezone.utc) - timedelta(days=4)).date().isoformat()
    fresh2_ms = int(
        (datetime.now(timezone.utc) - timedelta(days=4)).timestamp() * 1000
    )
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    unshared_resp = resp_dir / "unshared.txt"
    unshared_resp.write_text("unshared response", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00401",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
            response_rel_path="unshared.txt",
        )
        _seed_paper(c, "2601.00402", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
        _seed_paper(c, "2601.00403", paper_date=fresh2_date, seen_ms=fresh2_ms, profile=profile)
        pub_mod.rebuild_all_from_db(
            c,
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            current_profile=profile,
        )
    finally:
        c.close()

    old_jsonl = isolated_env["data_dir"] / f"{old_date}_AI_enhanced_English.jsonl"
    fresh_jsonl = isolated_env["data_dir"] / f"{fresh_date}_AI_enhanced_English.jsonl"
    fresh2_jsonl = isolated_env["data_dir"] / f"{fresh2_date}_AI_enhanced_English.jsonl"
    assert old_jsonl.exists() and fresh_jsonl.exists() and fresh2_jsonl.exists()

    child_env = os.environ.copy()
    child_env.update(
        {
            "PYTHONPATH": str(REPO_ROOT),
            "ARXIV_STORE_DIR": str(isolated_env["store_dir"]),
            "DATA_DIR": str(isolated_env["data_dir"]),
            "ASSETS_DIR": str(isolated_env["assets_dir"]),
            "RESEARCH_FOCUS_PATH": str(isolated_env["focus_file"]),
            "PUBLISH_PROFILE": profile,
            "CLEANUP_DRY_RUN": "false",
        }
    )
    common_child = f"""
import os, subprocess, sys
sys.path.insert(0, {str(REPO_ROOT)!r})
from retention import retention as r
def fake(cmd, **kwargs):
    return subprocess.CompletedProcess(cmd, 0, '', '')
"""
    # Fault injection (4): abrupt process exit right after the DB COMMIT, before rebuild/GC.
    crash_after_commit = common_child + """
r.rebuild_all_from_db = lambda *a, **k: os._exit(97)
r.run_retention(dry_run=False, run_cmd=fake)
"""
    p1 = subprocess.run(
        [sys.executable, "-c", crash_after_commit],
        env=child_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert p1.returncode == 97, p1.stderr

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00401'").fetchone() is None
        pend = c2.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
        assert pend is not None and pend["value"] == "1"
        assert c2.execute("SELECT 1 FROM response_gc_queue").fetchone() is not None
        crashed_run = c2.execute(
            "SELECT status, finished_at FROM retention_runs ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
        assert crashed_run is not None
        assert crashed_run["status"] == "pending_rebuild"
        assert crashed_run["finished_at"] is None
    finally:
        c2.close()
    assert old_jsonl.exists()
    assert unshared_resp.exists()

    # Fault injection (5): abrupt exit after the first of two JSONL replacements.
    crash_mid_rewrite = common_child + f"""
from publisher import publisher as p
_real = p.os.replace
_count = [0]
def _replace(src, dst):
    _real(src, dst)
    if str(dst).endswith('.jsonl'):
        _count[0] += 1
        if _count[0] == 1:
            os._exit(98)
p.os.replace = _replace
r.run_retention(dry_run=False, run_cmd=fake)
"""
    before_inodes = {
        "fresh": fresh_jsonl.stat().st_ino,
        "fresh2": fresh2_jsonl.stat().st_ino,
    }
    p2 = subprocess.run(
        [sys.executable, "-c", crash_mid_rewrite],
        env=child_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert p2.returncode == 98, p2.stderr
    assert old_jsonl.exists()
    changed = sum(
        1
        for path, old_inode in (
            (fresh_jsonl, before_inodes["fresh"]),
            (fresh2_jsonl, before_inodes["fresh2"]),
        )
        if path.exists() and path.stat().st_ino != old_inode
    )
    assert changed == 1

    # Next canonical run recovers the pending rebuild, drains GC, and is idempotent.
    rc, report = _run_live()
    assert rc == 0
    assert report["deleted_papers"] == 0
    assert not old_jsonl.exists()
    assert not unshared_resp.exists()
    manifest = (isolated_env["assets_dir"] / "file-list.txt").read_text(encoding="utf-8").splitlines()
    assert manifest == sorted(
        [f"{fresh_date}_AI_enhanced_English.jsonl", f"{fresh2_date}_AI_enhanced_English.jsonl"]
    )
    assert "2601.00402" in fresh_jsonl.read_text(encoding="utf-8")
    assert "2601.00403" in fresh2_jsonl.read_text(encoding="utf-8")

    c3 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        pend2 = c3.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
        assert pend2 is None
        assert c3.execute("SELECT 1 FROM response_gc_queue").fetchone() is None
    finally:
        c3.close()

    snapshot = _snapshot_tree(isolated_env["data_dir"])
    rc2, report2 = _run_live()
    assert rc2 == 0 and report2["deleted_papers"] == 0
    assert _snapshot_tree(isolated_env["data_dir"]) == snapshot


def test_rebuild_exception_records_failed_run_and_recovers(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00411", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_paper(c, "2601.00412", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
    finally:
        c.close()

    def _raise_rebuild(*args: Any, **kwargs: Any) -> Any:
        raise pub_mod.PublisherError("simulated rebuild failure")

    with monkeypatch.context() as m:
        m.setattr(ret_mod, "rebuild_all_from_db", _raise_rebuild)
        rc, report = _run_live()

    assert rc != 0
    assert report["status"] == "failed"
    assert report["deleted_papers"] == 1
    assert report["rebuilt_files"] == 0
    assert "simulated rebuild failure" in report["error"]

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00411'").fetchone() is None
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00412'").fetchone() is not None
        failed = c2.execute(
            """SELECT status, finished_at, deleted_papers, rebuilt_files, error
               FROM retention_runs ORDER BY started_at DESC LIMIT 1"""
        ).fetchone()
        assert failed is not None
        assert failed["status"] == "failed"
        assert failed["finished_at"] is not None
        assert failed["deleted_papers"] == 1
        assert failed["rebuilt_files"] == 0
        assert "simulated rebuild failure" in failed["error"]
        pending = c2.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
        assert pending is not None and pending["value"] == "1"
    finally:
        c2.close()

    rc2, report2 = _run_live()
    assert rc2 == 0
    assert report2["status"] == "ok"
    assert report2["deleted_papers"] == 0
    jsonl = isolated_env["data_dir"] / f"{fresh_date}_AI_enhanced_English.jsonl"
    assert jsonl.is_file()
    assert "2601.00412" in jsonl.read_text(encoding="utf-8")

    c3 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        pending2 = c3.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
        assert pending2 is None
        recovered = c3.execute(
            """SELECT status, finished_at, rebuilt_files
               FROM retention_runs ORDER BY started_at DESC LIMIT 1"""
        ).fetchone()
        assert recovered is not None
        assert recovered["status"] == "ok"
        assert recovered["finished_at"] is not None
        assert recovered["rebuilt_files"] >= 1
    finally:
        c3.close()


# ---------------------------------------------------------------------------
# 5. Shared-batch GC safety, confined path rejection, orphan cleanup, corrupt JSONL, lock-busy
# ---------------------------------------------------------------------------


def test_shared_batch_gc_safety_and_path_confinement_and_orphan_cleanup(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)

    shared_resp = resp_dir / "shared_batch.txt"
    shared_resp.write_text("shared batch response", encoding="utf-8")

    outside_target = tmp_path / "outside_secret.txt"
    outside_target.write_text("must not unlink", encoding="utf-8")
    symlink_in_resp = resp_dir / "escape_link.txt"
    symlink_in_resp.symlink_to(outside_target)

    old_orphan = resp_dir / "orphan_old.txt"
    old_orphan.write_text("old orphan", encoding="utf-8")
    old_epoch_sec = time.time() - (70 * 86400)
    os.utime(old_orphan, (old_epoch_sec, old_epoch_sec))

    # A whitespace-prefixed orphan must not alias and unlink the referenced file.
    referenced_resp = resp_dir / "active.txt"
    referenced_resp.write_text("still referenced", encoding="utf-8")
    os.utime(referenced_resp, (old_epoch_sec, old_epoch_sec))
    whitespace_orphan = resp_dir / " active.txt"
    whitespace_orphan.write_text("orphan with leading space", encoding="utf-8")
    os.utime(whitespace_orphan, (old_epoch_sec, old_epoch_sec))
    old_temp = resp_dir / ".partial-123-deadbeef.tmp"
    old_temp.write_text("partial response", encoding="utf-8")
    os.utime(old_temp, (old_epoch_sec, old_epoch_sec))

    fresh_orphan = resp_dir / "orphan_fresh.txt"
    fresh_orphan.write_text("fresh orphan", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        # Both A (expired) and B (fresh) share shared_batch.txt
        _seed_paper(
            c,
            "2601.00501",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
            batch_id="shared-1",
            response_rel_path="shared_batch.txt",
        )
        _seed_paper(
            c,
            "2601.00502",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            batch_id="shared-1",
            response_rel_path="shared_batch.txt",
        )
        _seed_paper(
            c,
            "2601.00503",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            batch_id="active-batch",
            response_rel_path="active.txt",
        )
        with write_tx(c):
            now_ms = int(time.time() * 1000)
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("../outside_secret.txt", now_ms),
            )
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("escape_link.txt", now_ms),
            )
    finally:
        c.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["deleted_papers"] == 1
    assert shared_resp.exists()
    assert referenced_resp.exists()
    assert outside_target.exists()
    assert not old_orphan.exists()
    assert not whitespace_orphan.exists()
    assert not old_temp.exists()
    assert fresh_orphan.exists()

    # Traversal and symlink queue rows were rejected and dropped cleanly
    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT COUNT(*) n FROM response_gc_queue").fetchone()["n"] == 0
        # Now age paper B into expiration -> shared_batch.txt gets unlinked cleanly
        with write_tx(c2):
            c2.execute(
                "UPDATE papers SET paper_date=?, latest_version_first_seen_at=? WHERE arxiv_id='2601.00502'",
                (old_date, old_ms),
            )
    finally:
        c2.close()

    rc2, report2 = _run_live()
    assert rc2 == 0
    assert report2["deleted_papers"] == 1
    assert not shared_resp.exists()
    assert referenced_resp.exists()


def test_gc_revalidates_live_references_and_clears_stale_queue_rows(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    live_resp = resp_dir / "live-reference.txt"
    live_resp.write_text("still referenced", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00510",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            response_rel_path="live-reference.txt",
        )
        with write_tx(c):
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("live-reference.txt", fresh_ms),
            )
    finally:
        c.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["deleted_papers"] == 0
    assert report["gc_removed"] == 0
    assert live_resp.exists()

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM response_gc_queue").fetchone() is None
        assert c2.execute("SELECT 1 FROM llm_attempts WHERE response_path='live-reference.txt'").fetchone() is not None
    finally:
        c2.close()


def test_orphan_scan_skips_fresh_files_without_write_transactions(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    write_calls: list[int] = []
    real_write_tx = ret_mod.write_tx
    try:
        for idx in range(40):
            name = f"fresh-{idx}.txt"
            (resp_dir / name).write_text("fresh response", encoding="utf-8")
            _seed_paper(
                c,
                f"2601.01{idx:03d}",
                paper_date=fresh_date,
                seen_ms=fresh_ms,
                profile=profile,
                response_rel_path=name,
            )

        def _counting_write_tx(*args: Any, **kwargs: Any) -> Any:
            write_calls.append(1)
            return real_write_tx(*args, **kwargs)

        monkeypatch.setattr(ret_mod, "write_tx", _counting_write_tx)
        removed = ret_mod._purge_orphan_responses(
            c,
            isolated_env["store_dir"],
            now_ms=int(time.time() * 1000),
            retention_days=60,
        )
        assert removed == 0
        assert write_calls == []
    finally:
        c.close()


def test_gc_keeps_equivalent_alias_reference(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    nested = resp_dir / "nested"
    nested.mkdir(parents=True, exist_ok=True)
    alias_file = nested / "alias.txt"
    alias_file.write_text("aliased", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00515",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            response_rel_path="nested//alias.txt",
        )
        with write_tx(c):
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("nested/alias.txt", fresh_ms),
            )
    finally:
        c.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["gc_removed"] == 0
    assert alias_file.exists()
    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM response_gc_queue").fetchone() is None
    finally:
        c2.close()


def test_attach_rejects_missing_artifact_without_updating_attempt(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    (resp_dir / "present.txt").write_text("present", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00516",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            response_rel_path="present.txt",
        )
        att_id = int(
            c.execute(
                "SELECT attempt_id FROM llm_attempts WHERE arxiv_id='2601.00516'"
            ).fetchone()["attempt_id"]
        )
    finally:
        c.close()

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        with pytest.raises(FileNotFoundError):
            attach_attempt_response_path(
                c2,
                [att_id],
                response_path="missing.txt",
                store_dir=isolated_env["store_dir"],
            )
        row = c2.execute(
            "SELECT response_path FROM llm_attempts WHERE attempt_id=?", (att_id,)
        ).fetchone()
        assert row["response_path"] == "present.txt"
    finally:
        c2.close()


def test_attachment_committed_before_gc_keeps_artifact(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    nested = resp_dir / "nested"
    nested.mkdir(parents=True, exist_ok=True)
    contended = nested / "attached-first.txt"
    contended.write_text("attached first", encoding="utf-8")
    old_epoch_sec = time.time() - (70 * 86400)
    os.utime(contended, (old_epoch_sec, old_epoch_sec))
    (resp_dir / "other.txt").write_text("other", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00518",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            response_rel_path="other.txt",
        )
        att_id = int(
            c.execute(
                "SELECT attempt_id FROM llm_attempts WHERE arxiv_id='2601.00518'"
            ).fetchone()["attempt_id"]
        )
        with write_tx(c):
            c.execute(
                "UPDATE llm_attempts SET response_path=NULL WHERE attempt_id=?", (att_id,)
            )
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("nested//attached-first.txt", fresh_ms),
            )
    finally:
        c.close()

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert (
            attach_attempt_response_path(
                c2,
                [att_id],
                response_path="nested//attached-first.txt",
                store_dir=isolated_env["store_dir"],
            )
            == 1
        )
    finally:
        c2.close()

    rc, report = _run_live()
    assert rc == 0
    assert report["gc_removed"] == 0
    assert report["orphans_removed"] == 0
    assert contended.exists()
    c3 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        row = c3.execute(
            "SELECT response_path FROM llm_attempts WHERE attempt_id=?", (att_id,)
        ).fetchone()
        assert row["response_path"] == "nested/attached-first.txt"
        assert c3.execute("SELECT 1 FROM response_gc_queue").fetchone() is None
    finally:
        c3.close()


def test_gc_wins_or_attachment_wins_without_leaving_a_live_reference(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    contended = resp_dir / "contended.txt"
    contended.write_text("contended", encoding="utf-8")
    (resp_dir / "other.txt").write_text("other", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00521",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            response_rel_path="other.txt",
        )
        att_id = int(
            c.execute(
                "SELECT attempt_id FROM llm_attempts WHERE arxiv_id='2601.00521'"
            ).fetchone()["attempt_id"]
        )
        with write_tx(c):
            c.execute(
                "UPDATE llm_attempts SET response_path=NULL WHERE attempt_id=?", (att_id,)
            )
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("contended.txt", fresh_ms),
            )
    finally:
        c.close()

    at_unlink = threading.Event()
    release_unlink = threading.Event()
    real_unlink = ret_mod.unlink_confined_file

    def gated_unlink(*args: Any, **kwargs: Any) -> bool:
        at_unlink.set()
        assert release_unlink.wait(timeout=10)
        return real_unlink(*args, **kwargs)

    monkeypatch.setattr(ret_mod, "unlink_confined_file", gated_unlink)

    result_file = tmp_path / "attach_result.json"
    child_script = f"""
import json, sys
from pathlib import Path
sys.path.insert(0, {str(REPO_ROOT)!r})
from consumer.queue import attach_attempt_response_path
from storage.db import conn as db_conn
store_dir = Path(sys.argv[1])
c = db_conn(store_dir=store_dir)
try:
    attach_attempt_response_path(
        c, [int(sys.argv[2])], response_path='contended.txt', store_dir=store_dir
    )
    out = {{'status': 'attached'}}
except Exception as exc:
    out = {{'status': 'error', 'error': type(exc).__name__}}
finally:
    c.close()
Path(sys.argv[3]).write_text(json.dumps(out))
"""
    ret_result: list[tuple[int, dict[str, Any]]] = []
    ret_th = threading.Thread(
        target=lambda: ret_result.append(_run_live()),
        daemon=True,
    )
    ret_th.start()
    try:
        assert at_unlink.wait(timeout=10)
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                child_script,
                str(isolated_env["store_dir"]),
                str(att_id),
                str(result_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.2)
        release_unlink.set()
        ret_th.join(timeout=15)
        out, err = child.communicate(timeout=15)
        assert child.returncode == 0, err
    finally:
        release_unlink.set()
        ret_th.join(timeout=15)

    assert ret_result and ret_result[0][0] == 0
    assert not contended.exists()
    result = json.loads(result_file.read_text(encoding="utf-8"))
    assert result["status"] == "error"
    assert result["error"] == "FileNotFoundError"
    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        row = c2.execute(
            "SELECT response_path FROM llm_attempts WHERE attempt_id=?", (att_id,)
        ).fetchone()
        assert row["response_path"] is None
        assert c2.execute("SELECT 1 FROM response_gc_queue").fetchone() is None
    finally:
        c2.close()


@pytest.mark.parametrize("payload_kind", ["malformed", "invalid_fields", "non_regular"])
def test_corrupt_managed_jsonl_aborts_before_any_deletion(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    payload_kind: str,
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00601", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    bad_jsonl = isolated_env["data_dir"] / f"{old_date}_AI_enhanced_English.jsonl"
    if payload_kind == "malformed":
        bad_jsonl.write_text('{"id": "2601.00601"}\n{not valid json\n', encoding="utf-8")
    elif payload_kind == "invalid_fields":
        bad_jsonl.write_text(json.dumps({"id": "not-an-arxiv-id", "title": "x"}) + "\n", encoding="utf-8")
    else:
        bad_jsonl.mkdir()

    rc, report = _run_live()
    assert rc == 3
    assert report["status"] == "failed"

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00601'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM paper_versions WHERE arxiv_id='2601.00601'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM analysis_results WHERE arxiv_id='2601.00601'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM analysis_jobs WHERE arxiv_id='2601.00601'").fetchone() is not None
        assert (
            c2.execute(
                "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
            ).fetchone()
            is None
        )
        row = c2.execute("SELECT status FROM retention_runs ORDER BY started_at DESC LIMIT 1").fetchone()
        assert row is not None and row["status"] == "failed"
    finally:
        c2.close()


def test_live_retention_refuses_marks_fk_drift_before_gc_or_deletion(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    orphan = resp_dir / "orphan.txt"
    orphan.write_text("orphan", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00702", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_review(c, "alice", "2601.00702", old_ms)
        with write_tx(c):
            c.execute(
                "INSERT INTO response_gc_queue (response_path, enqueued_at) VALUES (?,?)",
                ("orphan.txt", old_ms),
            )
    finally:
        c.close()

    raw = sqlite3.connect(str(isolated_env["db_path"]), isolation_level=None)
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        raw.execute("BEGIN")
        raw.execute("ALTER TABLE marks RENAME TO marks_old")
        raw.execute(
            """CREATE TABLE marks (
                   user TEXT NOT NULL,
                   id TEXT NOT NULL REFERENCES papers(arxiv_id) ON DELETE CASCADE,
                   title TEXT,
                   url TEXT,
                   date TEXT,
                   categories TEXT,
                   relevance_score INTEGER,
                   topic TEXT,
                   marked_at INTEGER NOT NULL,
                   PRIMARY KEY (user, id)
               )"""
        )
        raw.execute("INSERT INTO marks SELECT * FROM marks_old")
        raw.execute("DROP TABLE marks_old")
        raw.execute("COMMIT")
    finally:
        raw.close()

    rc = ret_mod.main(["--live"], run_cmd=_fake_run_cmd())
    report = json.loads(capsys.readouterr().out)
    assert rc != 0
    assert report["status"] == "failed"

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("PRAGMA foreign_key_list(marks)").fetchall()
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00702'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM paper_versions WHERE arxiv_id='2601.00702'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM analysis_results WHERE arxiv_id='2601.00702'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM reviews WHERE id='2601.00702'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM response_gc_queue").fetchone() is not None
        assert (
            c2.execute(
                "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
            ).fetchone()
            is None
        )
        assert c2.execute("SELECT COUNT(*) n FROM retention_runs").fetchone()["n"] == 0
    finally:
        c2.close()
    assert orphan.exists()


def test_explicit_store_does_not_read_env_proof_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from consumer.queue import _resolve_abort_proof_stores

    live = tmp_path / "live_store"
    shadow = tmp_path / "shadow_store"
    live.mkdir()
    shadow.mkdir()
    monkeypatch.setenv("ARXIV_STORE_DIR", str(live))
    c = sqlite3.connect(shadow / "store.sqlite3")
    try:
        stores = _resolve_abort_proof_stores(c, store_dir=shadow)
    finally:
        c.close()
    assert stores == [shadow.resolve()]


def test_shadow_retention_skips_canonical_consumer_reconcile(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _setup_store(isolated_env, monkeypatch)
    shadow_store = tmp_path / "shadow" / "var"
    shadow_data = tmp_path / "shadow" / "data"
    shadow_assets = tmp_path / "shadow" / "assets"
    for path in (shadow_store, shadow_data, shadow_assets):
        path.mkdir(parents=True, mode=0o700)
    initialize_database(
        db_path=shadow_store / "store.sqlite3", store_dir=shadow_store
    )

    reconcile_calls: list[dict[str, Any]] = []

    def fake_reconcile(**kwargs: Any) -> None:
        reconcile_calls.append(kwargs)

    monkeypatch.setattr(ret_mod, "reconcile_consumer_schedule", fake_reconcile)

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    rc, report = ret_mod.run_retention(
        store_dir=shadow_store,
        data_dir=shadow_data,
        assets_dir=shadow_assets,
        dry_run=False,
        run_cmd=fake_run_cmd,
    )
    assert rc == 0, report
    assert report["status"] == "ok"
    assert reconcile_calls == []

    rc2, report2 = ret_mod.run_retention(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        run_cmd=fake_run_cmd,
    )
    assert rc2 == 0, report2
    assert len(reconcile_calls) == 1
    assert Path(reconcile_calls[0]["store_dir"]).resolve() == (
        isolated_env["store_dir"].resolve()
    )

    monkeypatch.setenv(ret_mod._RETENTION_SKIP_CONSUMER_ENV, "1")
    rc3, report3 = ret_mod.run_retention(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        run_cmd=fake_run_cmd,
    )
    assert rc3 == 0, report3
    assert len(reconcile_calls) == 1


def test_lock_busy_records_skipped_and_schedules_600s_resume_timer(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00701", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    calls: list[tuple[list[str], dict[str, Any]]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append((list(cmd), dict(kwargs)))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    # Hold producer.lock in a separate OS process so real cross-process flock triggers busy skip.
    locker_script = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from storage.locks import file_lock\n"
        "with file_lock('producer', store_dir=sys.argv[2], blocking=True):\n"
        "    print('LOCKED', flush=True)\n"
        "    sys.stdin.read()\n"
    )
    locker = subprocess.Popen(
        [sys.executable, "-c", locker_script, str(REPO_ROOT), str(isolated_env["store_dir"])],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert locker.stdout is not None and locker.stdout.readline().strip() == "LOCKED"
        rc, report = ret_mod.run_retention(dry_run=False, run_cmd=fake_run_cmd)
        rc_second, report_second = ret_mod.run_retention(
            dry_run=False, run_cmd=fake_run_cmd
        )
    finally:
        if locker.stdin is not None:
            locker.stdin.close()
        locker.wait(timeout=5)

    assert rc == 0
    assert report["status"] == "skipped"
    assert rc_second == 0
    assert report_second["status"] == "skipped"

    store_dir = isolated_env["store_dir"].resolve()
    data_dir = isolated_env["data_dir"].resolve()
    assets_dir = isolated_env["assets_dir"].resolve()
    retry_unit = ret_mod._retention_retry_unit_base(store_dir)
    expected_retry_command = [
        str(REPO_ROOT / "scripts" / "check-env.sh"),
        "--set",
        f"ARXIV_STORE_DIR={store_dir}",
        "--set",
        f"DATA_DIR={data_dir}",
        "--set",
        f"ASSETS_DIR={assets_dir}",
        "--set",
        "RETENTION_DAYS=365",
        "--set",
        "STAGING_TTL_HOURS=24",
        str(REPO_ROOT / "scripts" / "retention-wrapper.sh"),
        "--store-dir",
        str(store_dir),
        "--db-path",
        str(isolated_env["db_path"].resolve()),
        "--data-dir",
        str(data_dir),
        "--assets-dir",
        str(assets_dir),
        "--live",
    ]
    expected_sequence = [
        [
            "systemctl",
            "--user",
            "list-units",
            "--all",
            "--plain",
            "--no-legend",
            f"{retry_unit}*.timer",
        ],
        ["systemctl", "--user", "stop", f"{retry_unit}.timer"],
        ["systemctl", "--user", "reset-failed", f"{retry_unit}.timer"],
        [
            "systemctl",
            "--user",
            "show",
            f"{retry_unit}.service",
            "-p",
            "ActiveState",
            "--value",
        ],
        ["systemctl", "--user", "stop", f"{retry_unit}.service"],
        ["systemctl", "--user", "reset-failed", f"{retry_unit}.service"],
        [
            "systemd-run",
            "--user",
            "--on-active=600s",
            f"--unit={retry_unit}",
            "--timer-property=AccuracySec=1s",
            "--service-type=oneshot",
            "--property=TimeoutStartSec=6h",
            "--setenv=ARXIV_RETENTION_RESUME=1",
            "--collect",
            *expected_retry_command,
        ],
    ]
    assert len(calls) == len(expected_sequence) * 2
    for offset in (0, len(expected_sequence)):
        batch = calls[offset : offset + len(expected_sequence)]
        assert [cmd for cmd, _ in batch] == expected_sequence
        for _, kwargs in batch:
            assert kwargs.get("check") is False
            assert kwargs.get("timeout") is not None
            assert float(kwargs["timeout"]) > 0

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00701'").fetchone() is not None
        rows = c2.execute(
            "SELECT status FROM retention_runs ORDER BY started_at DESC LIMIT 2"
        ).fetchall()
        assert [row["status"] for row in rows] == ["skipped", "skipped"]
    finally:
        c2.close()


def test_resume_command_is_scoped_to_skipped_shadow_dry_run(
    tmp_path: Path,
) -> None:
    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    store_dir = (tmp_path / "shadow" / "var").resolve()
    data_dir = (tmp_path / "shadow" / "data").resolve()
    assets_dir = (tmp_path / "shadow" / "assets").resolve()
    db_path = (store_dir / "store.sqlite3").resolve()
    ret_mod._schedule_retention_resume(
        fake_run_cmd,
        store_dir=store_dir,
        db_path=db_path,
        data_dir=data_dir,
        assets_dir=assets_dir,
        dry_run=True,
        retention_days=7,
        staging_ttl_hours=12,
    )

    scheduled = next(cmd for cmd in calls if cmd[0] == "systemd-run")
    retry_unit = ret_mod._retention_retry_unit_base(store_dir)
    assert f"--unit={retry_unit}" in scheduled
    assert ["systemctl", "--user", "stop", f"{retry_unit}.timer"] in calls
    assert "--dry-run" in scheduled
    assert "--live" not in scheduled
    assert f"ARXIV_STORE_DIR={store_dir}" in scheduled
    assert "RETENTION_DAYS=7" in scheduled
    assert "STAGING_TTL_HOURS=12" in scheduled
    assert "--store-dir" in scheduled
    assert str(store_dir) in scheduled
    assert str(db_path) in scheduled
    assert str(data_dir) in scheduled
    assert str(assets_dir) in scheduled
    assert "arxiv-retention.service" not in scheduled
    assert "--setenv=ARXIV_RETENTION_RESUME=1" in scheduled
    assert f"{ret_mod._RETENTION_SKIP_CONSUMER_ENV}=1" in scheduled


def test_retry_scheduling_uses_per_store_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    acquired: list[tuple[str, object]] = []

    @contextmanager
    def fake_lock(name: str, **kwargs: Any):
        acquired.append((name, kwargs.get("store_dir")))
        yield 0

    monkeypatch.setattr(ret_mod, "file_lock", fake_lock)
    store_dir = (tmp_path / "locked" / "var").resolve()

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    ret_mod._schedule_retention_resume(
        fake_run_cmd,
        store_dir=store_dir,
        db_path=(store_dir / "store.sqlite3").resolve(),
        data_dir=(tmp_path / "locked" / "data").resolve(),
        assets_dir=(tmp_path / "locked" / "assets").resolve(),
        dry_run=False,
        retention_days=60,
        staging_ttl_hours=24,
    )
    assert acquired == [("retention-resume", store_dir)]


def test_nested_resume_does_not_stop_its_own_service(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ARXIV_RETENTION_RESUME", "1")
    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    store_dir = (tmp_path / "nested" / "var").resolve()
    ret_mod._schedule_retention_resume(
        fake_run_cmd,
        store_dir=store_dir,
        db_path=(store_dir / "store.sqlite3").resolve(),
        data_dir=(tmp_path / "nested" / "data").resolve(),
        assets_dir=(tmp_path / "nested" / "assets").resolve(),
        dry_run=False,
        retention_days=60,
        staging_ttl_hours=24,
    )

    unit_commands = [cmd for cmd in calls if cmd[:2] == ["systemctl", "--user"]]
    retry_unit = ret_mod._retention_retry_unit_base(store_dir)
    assert not any(
        cmd[2] == "stop" and cmd[3].endswith(".service")
        for cmd in unit_commands
    )
    assert not any(
        cmd[2] == "reset-failed" and cmd[3].endswith(".service")
        for cmd in unit_commands
    )
    assert any(
        cmd[2] == "stop" and cmd[3] == f"{retry_unit}.timer"
        for cmd in unit_commands
    )
    scheduled = next(cmd for cmd in calls if cmd[0] == "systemd-run")
    unit_arg = next(arg for arg in scheduled if arg.startswith("--unit="))
    assert unit_arg.startswith(f"--unit={retry_unit}-")
    assert "--setenv=ARXIV_RETENTION_RESUME=1" in scheduled
    assert "--live" in scheduled


def test_retry_unit_names_are_scoped_per_store(
    tmp_path: Path,
) -> None:
    def schedule(store_dir: Path) -> list[list[str]]:
        calls: list[list[str]] = []

        def fake_run_cmd(
            cmd: list[str], **kwargs: Any
        ) -> subprocess.CompletedProcess[str]:
            calls.append(list(cmd))
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        ret_mod._schedule_retention_resume(
            fake_run_cmd,
            store_dir=store_dir,
            db_path=(store_dir / "store.sqlite3").resolve(),
            data_dir=(store_dir.parent / "data").resolve(),
            assets_dir=(store_dir.parent / "assets").resolve(),
            dry_run=False,
            retention_days=60,
            staging_ttl_hours=24,
        )
        return calls

    live_store = (tmp_path / "live" / "var").resolve()
    shadow_store = (tmp_path / "shadow" / "var").resolve()
    live_calls = schedule(live_store)
    shadow_calls = schedule(shadow_store)
    live_unit = ret_mod._retention_retry_unit_base(live_store)
    shadow_unit = ret_mod._retention_retry_unit_base(shadow_store)
    assert live_unit != shadow_unit
    assert any(
        cmd[:3] == ["systemctl", "--user", "stop"]
        and cmd[3] == f"{live_unit}.timer"
        for cmd in live_calls
    )
    assert not any(
        live_unit in " ".join(cmd) for cmd in shadow_calls
    )
    live_scheduled = next(cmd for cmd in live_calls if cmd[0] == "systemd-run")
    shadow_scheduled = next(cmd for cmd in shadow_calls if cmd[0] == "systemd-run")
    assert f"--unit={live_unit}" in live_scheduled
    assert f"--unit={shadow_unit}" in shadow_scheduled


def test_repeated_active_skips_coalesce_store_timers(
    tmp_path: Path,
) -> None:
    all_calls: list[list[str]] = []
    scheduled: list[str] = []
    pending = {"timer": None}

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        all_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="active", stderr="")
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            output = (
                f"{pending['timer']} loaded active waiting\n"
                if pending["timer"] is not None
                else ""
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=output, stderr="")
        if cmd[0] == "systemd-run":
            unit = next(arg.split("=", 1)[1] for arg in cmd if arg.startswith("--unit="))
            scheduled.append(unit)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    store_dir = (tmp_path / "coalesce" / "var").resolve()
    for _ in range(2):
        ret_mod._schedule_retention_resume(
            fake_run_cmd,
            store_dir=store_dir,
            db_path=(store_dir / "store.sqlite3").resolve(),
            data_dir=(tmp_path / "coalesce" / "data").resolve(),
            assets_dir=(tmp_path / "coalesce" / "assets").resolve(),
            dry_run=False,
            retention_days=60,
            staging_ttl_hours=24,
        )
        if scheduled:
            pending["timer"] = f"{scheduled[-1]}.timer"

    assert len(scheduled) == 2
    first_unit, second_unit = scheduled
    assert first_unit != second_unit
    first_run = next(
        i for i, cmd in enumerate(all_calls) if cmd[0] == "systemd-run"
    )
    second_run = next(
        i
        for i, cmd in enumerate(all_calls)
        if i > first_run and cmd[0] == "systemd-run"
    )
    between = all_calls[first_run:second_run]
    assert ["systemctl", "--user", "stop", f"{first_unit}.timer"] in between
    assert ["systemctl", "--user", "reset-failed", f"{first_unit}.timer"] in between


def test_lock_busy_preserves_active_base_retry(
    tmp_path: Path,
) -> None:
    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="active", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    store_dir = (tmp_path / "active" / "var").resolve()
    retry_unit = ret_mod._retention_retry_unit_base(store_dir)
    ret_mod._schedule_retention_resume(
        fake_run_cmd,
        store_dir=store_dir,
        db_path=(store_dir / "store.sqlite3").resolve(),
        data_dir=(tmp_path / "active" / "data").resolve(),
        assets_dir=(tmp_path / "active" / "assets").resolve(),
        dry_run=False,
        retention_days=60,
        staging_ttl_hours=24,
    )

    unit_commands = [cmd for cmd in calls if cmd[:2] == ["systemctl", "--user"]]
    assert ["systemctl", "--user", "stop", f"{retry_unit}.timer"] in unit_commands
    show_index = next(
        i
        for i, cmd in enumerate(unit_commands)
        if cmd[:3] == ["systemctl", "--user", "show"]
    )
    assert unit_commands.index(
        ["systemctl", "--user", "stop", f"{retry_unit}.timer"]
    ) < show_index
    assert not any(
        cmd[2] == "stop" and cmd[3].endswith(".service") for cmd in unit_commands
    )
    assert not any(
        cmd[2] == "reset-failed" and cmd[3].endswith(".service")
        for cmd in unit_commands
    )
    scheduled = next(cmd for cmd in calls if cmd[0] == "systemd-run")
    unit_arg = next(arg for arg in scheduled if arg.startswith("--unit="))
    assert unit_arg.startswith(f"--unit={retry_unit}-")
    assert "--setenv=ARXIV_RETENTION_RESUME=1" in scheduled


def test_lock_busy_audit_failure_still_schedules_resume(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00711", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    def _locked_write_tx(*args: Any, **kwargs: Any) -> Any:
        raise sqlite3.OperationalError("database is locked")

    locker_script = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from storage.locks import file_lock\n"
        "with file_lock('producer', store_dir=sys.argv[2], blocking=True):\n"
        "    print('LOCKED', flush=True)\n"
        "    sys.stdin.read()\n"
    )
    locker = subprocess.Popen(
        [sys.executable, "-c", locker_script, str(REPO_ROOT), str(isolated_env["store_dir"])],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert locker.stdout is not None and locker.stdout.readline().strip() == "LOCKED"
        monkeypatch.setattr(ret_mod, "write_tx", _locked_write_tx)
        rc, report = ret_mod.run_retention(dry_run=False, run_cmd=fake_run_cmd)
    finally:
        if locker.stdin is not None:
            locker.stdin.close()
        locker.wait(timeout=5)

    assert rc == 0
    assert report["status"] == "skipped"
    assert "database is locked" in report["audit_error"]
    assert any(cmd[0] == "systemd-run" for cmd in calls)
    scheduled = next(cmd for cmd in calls if cmd[0] == "systemd-run")
    assert "--store-dir" in scheduled
    assert str(isolated_env["store_dir"].resolve()) in scheduled
    assert "--live" in scheduled
    assert "arxiv-retention.service" not in scheduled


def test_intake_recovery_respects_account_lock_and_expired_only(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()
    now_ms = int(time.time() * 1000)

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00801", paper_date=old_date, seen_ms=old_ms, profile=profile)
        _seed_paper(c, "2601.00802", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
        _seed_paper(c, "2601.00803", paper_date=fresh_date, seen_ms=fresh_ms, profile=profile)
        att1 = record_review_attempt(
            c,
            batch_id="batch-ret-intake",
            arxiv_id="2601.00802",
            version=1,
            request_id="req-expired-owner",
            now_ms=now_ms - 20_000,
        )
        att2 = record_review_attempt(
            c,
            batch_id="batch-ret-live",
            arxiv_id="2601.00803",
            version=1,
            request_id="req-live-owner",
            now_ms=now_ms - 20_000,
        )
        call_seq_1 = read_batch_call_seq_readonly(c, batch_id="batch-ret-intake")
        call_seq_2 = read_batch_call_seq_readonly(c, batch_id="batch-ret-live")
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (
                       user, arxiv_id, mode, lang, request_id, started_at, expires_at
                   ) VALUES ('alice', '2601.00802', 'deep', 'en', 'req-expired-owner', ?, ?)""",
                (now_ms - 20_000, now_ms - 1_000),  # already expired
            )
            c.execute(
                """INSERT INTO review_inflight (
                       user, arxiv_id, mode, lang, request_id, started_at, expires_at
                   ) VALUES ('alice', '2601.00803', 'deep', 'en', 'req-live-owner', ?, ?)""",
                (now_ms - 20_000, now_ms + 600_000),  # live
            )
            c.execute(
                """INSERT INTO consumer_state (
                       id, quota_scope, quota_exhausted_at, quota_resume_at,
                       external_schedule_seq, schedule_source, updated_at
                   ) VALUES (1, 'account', ?, ?, 0, 'consumer', ?)
                   ON CONFLICT(id) DO UPDATE SET
                       quota_scope=excluded.quota_scope,
                       quota_exhausted_at=excluded.quota_exhausted_at,
                       quota_resume_at=excluded.quota_resume_at,
                       updated_at=excluded.updated_at""",
                (now_ms - 60_000, now_ms + 600_000, now_ms - 60_000),
            )
    finally:
        c.close()

    with file_lock("codex-account", store_dir=isolated_env["store_dir"]):
        expired_file = persist_pending_account_intake(
            isolated_env["store_dir"],
            kind="account_error",
            batch_id="batch-ret-intake",
            call_seq=call_seq_1,
            outcome_at=now_ms - 10_000,
            source="api_review",
            attempt_ids=[att1],
            error_class="rate_limited",
            last_error="429",
            retry_at=now_ms + 900_000,
            request_id="req-expired-owner",
            register_inflight=False,
        )
        live_file = persist_pending_account_intake(
            isolated_env["store_dir"],
            kind="account_error",
            batch_id="batch-ret-live",
            call_seq=call_seq_2,
            outcome_at=now_ms - 5_000,
            source="api_review",
            attempt_ids=[att2],
            error_class="rate_limited",
            last_error="429",
            retry_at=now_ms + 900_000,
            request_id="req-live-owner",
            register_inflight=False,
        )

    # Hold codex-account.lock in a separate process so post-commit scheduler
    # recovery cannot replay unrestricted intake on Retention's behalf.
    locker_script = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from storage.locks import file_lock\n"
        "with file_lock('codex-account', store_dir=sys.argv[2], blocking=True):\n"
        "    print('LOCKED', flush=True)\n"
        "    sys.stdin.read()\n"
    )
    locker = subprocess.Popen(
        [sys.executable, "-c", locker_script, str(REPO_ROOT), str(isolated_env["store_dir"])],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert locker.stdout is not None and locker.stdout.readline().strip() == "LOCKED"
        rc, report = _run_live()
    finally:
        if locker.stdin is not None:
            locker.stdin.close()
        locker.wait(timeout=5)

    assert rc == 0
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 1

    intake_dir = isolated_env["store_dir"] / "account_intake_pending"
    assert not (intake_dir / expired_file).exists()
    assert (intake_dir / live_file).exists()

    c_chk = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        cs = c_chk.execute(
            "SELECT quota_scope, rate_limit_until, next_run_at FROM consumer_state WHERE id=1"
        ).fetchone()
        assert cs is not None and cs["quota_scope"] == "account"
        assert int(cs["rate_limit_until"]) >= now_ms + 800_000
        assert int(cs["next_run_at"]) >= now_ms + 800_000
        live_res = c_chk.execute(
            "SELECT request_id FROM review_inflight WHERE request_id='req-live-owner'"
        ).fetchone()
        assert live_res is not None
        expired_res = c_chk.execute(
            "SELECT 1 FROM review_inflight WHERE request_id='req-expired-owner'"
        ).fetchone()
        assert expired_res is None
    finally:
        c_chk.close()


# ---------------------------------------------------------------------------
# 6. Isolated /tmp git archive writer-paused delta-replaying rollback drill
# ---------------------------------------------------------------------------


def test_isolated_tmp_git_archive_writer_paused_delta_rollback_drill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from storage.legacy_import import import_legacy_jsonl

    head_before = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True
    ).strip()

    with tempfile.TemporaryDirectory(dir="/tmp", prefix="arxiv_rollback_drill_") as tmp_str:
        root = Path(tmp_str)
        baseline_repo = root / "baseline_repo"
        baseline_repo.mkdir()

        archive_bytes = subprocess.check_output(
            ["git", "archive", BASELINE_COMMIT],
            cwd=REPO_ROOT,
        )
        with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:") as tf:
            tf.extractall(baseline_repo, filter="data")

        base_store_dir = root / "base_var"
        base_data_dir = root / "base_data"
        base_assets_dir = root / "base_assets"
        base_store_dir.mkdir()
        base_data_dir.mkdir()
        base_assets_dir.mkdir()

        seed_base_script = """
import json, sys
from pathlib import Path
repo = Path(sys.argv[1])
sys.path.insert(0, str(repo))
from deploy.api import store

store.mark_put("alice", "2512.00001", {
    "title": "Keep & Update Mark",
    "url": "https://arxiv.org/abs/2512.00001",
    "date": "2025-12-01",
    "categories": ["cs.LG"],
    "relevance_score": 8,
    "topic": "ML",
})
store.mark_put("alice", "2512.00002", {
    "title": "Will Be Unmarked",
    "url": "https://arxiv.org/abs/2512.00002",
    "date": "2025-12-01",
    "categories": ["cs.AI"],
    "relevance_score": 7,
    "topic": "AI",
})
store.review_put("alice", "2512.00001", "quick", "en", {
    "venue": "ICML",
    "model": "codex",
    "title": "Keep & Update Mark",
    "elapsed": 5.0,
    "sections": {"summary": "Baseline review", "rating": 7, "recommend": "minor", "confidence": 4},
})
"""
        env_base = os.environ.copy()
        env_base["ARXIV_STORE_DIR"] = str(base_store_dir)
        subprocess.run(
            [sys.executable, "-c", seed_base_script, str(baseline_repo)],
            env=env_base,
            check=True,
        )

        base_jsonl = base_data_dir / "2025-12-01_AI_enhanced_English.jsonl"
        base_jsonl.write_text(
            "\n".join(
                [
                    json.dumps(
                        {
                            "id": "2512.00001",
                            "title": "Keep & Update Mark",
                            "abs": "https://arxiv.org/abs/2512.00001",
                            "pdf": "https://arxiv.org/pdf/2512.00001",
                            "date": "2025-12-01",
                            "categories": ["cs.LG"],
                            "AI": {"tldr": "Baseline tldr", "motivation": "", "method": "", "result": "", "conclusion": ""},
                            "relevance_score": 8,
                            "topic": "ML",
                        }
                    ),
                    json.dumps(
                        {
                            "id": "2512.00002",
                            "title": "Will Be Unmarked",
                            "abs": "https://arxiv.org/abs/2512.00002",
                            "pdf": "https://arxiv.org/pdf/2512.00002",
                            "date": "2025-12-01",
                            "categories": ["cs.AI"],
                            "AI": {"tldr": "Unmarked tldr", "motivation": "", "method": "", "result": "", "conclusion": ""},
                            "relevance_score": 7,
                            "topic": "AI",
                        }
                    ),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        (base_assets_dir / "file-list.txt").write_text(
            "2025-12-01_AI_enhanced_English.jsonl\n", encoding="utf-8"
        )

        backup_dir = root / "backup"
        shutil.copytree(base_store_dir, backup_dir / "var")
        shutil.copytree(base_data_dir, backup_dir / "data")
        shutil.copytree(base_assets_dir, backup_dir / "assets")

        live_var = root / "live_var"
        live_data = root / "live_data"
        live_assets = root / "live_assets"
        shutil.copytree(base_store_dir, live_var)
        shutil.copytree(base_data_dir, live_data)
        shutil.copytree(base_assets_dir, live_assets)

        live_db = live_var / "store.sqlite3"
        monkeypatch.setenv("ARXIV_STORE_DIR", str(live_var))
        monkeypatch.setenv("DATA_DIR", str(live_data))
        monkeypatch.setenv("ASSETS_DIR", str(live_assets))
        monkeypatch.setenv("PUBLISH_PROFILE", "legacy_import_v1")
        monkeypatch.setattr(store, "DB_PATH", str(live_db))
        monkeypatch.setattr(api_server, "DATA_DIR", str(live_data))
        monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

        cli_path, codex_home = _write_fake_review_cli(tmp_path, "rollback")
        monkeypatch.setenv("LLM_PROVIDER", "codex")
        monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
        monkeypatch.setenv("CODEX_HOME", str(codex_home))
        monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
        monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

        initialize_database(db_path=live_db, store_dir=live_var)
        import_legacy_jsonl(db_path=live_db, store_dir=live_var, data_dir=live_data)

        srv = api_server.create_http_server("127.0.0.1", 0)
        port = srv.server_address[1]
        srv_th = threading.Thread(target=srv.serve_forever, daemon=True)
        srv_th.start()
        try:
            code, _ = _http_req(
                port,
                "PUT",
                "/api/marks/2512.00001",
                {
                    "title": "Keep & Update Mark (Post-Cutover)",
                    "url": "https://arxiv.org/abs/2512.00001",
                    "date": "2025-12-01",
                    "categories": ["cs.LG", "cs.DC"],
                    "relevance_score": 10,
                    "topic": "Distributed ML",
                },
            )
            assert code == 200
            code, _ = _http_req(port, "DELETE", "/api/marks/2512.00002")
            assert code == 200
            code, review_body = _http_req(
                port,
                "POST",
                "/api/review",
                {"id": "2512.00002", "mode": "deep", "lang": "en"},
                timeout=30.0,
            )
            assert code == 200
            assert review_body["id"] == "2512.00002"
        finally:
            srv.shutdown()
            srv.server_close()
            srv_th.join(timeout=5)

        baseline_marks = {
            (r[0], r[1])
            for r in sqlite3.connect(base_store_dir / "store.sqlite3").execute(
                "SELECT user, id FROM marks"
            )
        }
        with file_lock("producer", store_dir=live_var), file_lock("publish", store_dir=live_var):
            c = sqlite3.connect(live_db)
            c.row_factory = sqlite3.Row
            c.execute("BEGIN")
            mark_rows = [dict(r) for r in c.execute("SELECT * FROM marks")]
            review_rows = [dict(r) for r in c.execute("SELECT * FROM reviews")]
            c.rollback()
            c.close()

        mark_upserts = []
        for row in mark_rows:
            md = dict(row)
            md["categories"] = json.loads(md["categories"]) if md.get("categories") else None
            mark_upserts.append(md)
        current_marks = {(m["user"], m["id"]) for m in mark_rows}
        mark_deletes = [list(k) for k in sorted(baseline_marks - current_marks)]
        review_upserts = []
        for row in review_rows:
            rv = dict(row)
            rv["sections"] = json.loads(rv["sections"]) if rv.get("sections") else {}
            review_upserts.append(rv)

        delta_path = root / "delta.json"
        delta_path.write_text(
            json.dumps(
                {
                    "mark_upserts": mark_upserts,
                    "mark_deletes": mark_deletes,
                    "review_upserts": review_upserts,
                }
            ),
            encoding="utf-8",
        )

        pub_mod.rebuild_all_from_db(
            db_path=live_db,
            store_dir=live_var,
            data_dir=live_data,
            assets_dir=live_assets,
            current_profile="legacy_import_v1",
        )
        live_jsonl = live_data / "2025-12-01_AI_enhanced_English.jsonl"
        assert live_jsonl.exists()
        assert live_jsonl.read_bytes() != (backup_dir / "data" / live_jsonl.name).read_bytes()

        rollback_var = root / "rollback_var"
        rollback_data = root / "rollback_data"
        rollback_assets = root / "rollback_assets"
        shutil.copytree(backup_dir / "var", rollback_var)
        shutil.copytree(backup_dir / "data", rollback_data)
        shutil.copytree(backup_dir / "assets", rollback_assets)

        replay_script = """
import json, sqlite3, sys
from pathlib import Path
repo = Path(sys.argv[1])
sys.path.insert(0, str(repo))
from deploy.api import store

delta = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
for m in delta["mark_upserts"]:
    store.mark_put(m["user"], m["id"], {
        "title": m["title"],
        "url": m["url"],
        "date": m["date"],
        "categories": m["categories"],
        "relevance_score": m["relevance_score"],
        "topic": m["topic"],
    })
for user, pid in delta["mark_deletes"]:
    store.mark_delete(user, pid)
for rv in delta["review_upserts"]:
    store.review_put(rv["user"], rv["id"], rv["mode"], rv["lang"], {
        "venue": rv["venue"],
        "model": rv["model"],
        "title": rv["title"],
        "elapsed": rv["elapsed"],
        "sections": rv["sections"],
    })
    c = sqlite3.connect(store.DB_PATH)
    c.execute(
        "UPDATE reviews SET created_at=? WHERE user=? AND id=? AND mode=? AND lang=?",
        (rv["created_at"], rv["user"], rv["id"], rv["mode"], rv["lang"]),
    )
    c.commit()
    c.close()
"""
        env_rb = os.environ.copy()
        env_rb["ARXIV_STORE_DIR"] = str(rollback_var)
        env_rb["DATA_DIR"] = str(rollback_data)
        env_rb["ASSETS_DIR"] = str(rollback_assets)
        subprocess.run(
            [sys.executable, "-c", replay_script, str(baseline_repo), str(delta_path)],
            env=env_rb,
            check=True,
        )

        c_rb = sqlite3.connect(rollback_var / "store.sqlite3")
        c_rb.row_factory = sqlite3.Row
        actual_marks = {(r["user"], r["id"]): dict(r) for r in c_rb.execute("SELECT * FROM marks")}
        actual_reviews = {
            (r["user"], r["id"], r["mode"], r["lang"]): dict(r)
            for r in c_rb.execute("SELECT * FROM reviews")
        }
        c_rb.close()
        assert set(actual_marks) == {(m["user"], m["id"]) for m in mark_upserts}
        for expected in mark_upserts:
            got = actual_marks[(expected["user"], expected["id"])]
            assert got["title"] == expected["title"]
            assert got["url"] == expected["url"]
            assert got["date"] == expected["date"]
            assert json.loads(got["categories"]) == expected["categories"]
            assert got["relevance_score"] == expected["relevance_score"]
            assert got["topic"] == expected["topic"]
            assert got["marked_at"] == expected["marked_at"]
        for user, pid in mark_deletes:
            assert (user, pid) not in actual_marks
        assert set(actual_reviews) == {
            (r["user"], r["id"], r["mode"], r["lang"]) for r in review_upserts
        }
        for expected in review_upserts:
            key = (expected["user"], expected["id"], expected["mode"], expected["lang"])
            got = actual_reviews[key]
            for field in (
                "venue",
                "model",
                "title",
                "rating",
                "recommend",
                "confidence",
                "elapsed",
                "created_at",
            ):
                assert got[field] == expected[field]
            assert json.loads(got["sections"]) == expected["sections"]

        assert (rollback_data / "2025-12-01_AI_enhanced_English.jsonl").read_bytes() == (
            backup_dir / "data" / "2025-12-01_AI_enhanced_English.jsonl"
        ).read_bytes()
        assert (rollback_assets / "file-list.txt").read_bytes() == (
            backup_dir / "assets" / "file-list.txt"
        ).read_bytes()

    head_after = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True
    ).strip()
    assert head_before == head_after


def test_copy_recovery_inputs_skips_hidden_and_vanished(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    intake = store / "account_intake_pending"
    intake.mkdir(mode=0o700)
    (intake / "ok.json").write_text("{}", encoding="utf-8")
    (intake / "vanish.json").write_text("{}", encoding="utf-8")
    (intake / ".partial.tmp").write_text("partial", encoding="utf-8")
    dest = tmp_path / "snapshot"
    dest.mkdir(mode=0o700)

    real_copy = ret_mod.shutil.copy2

    def _flaky_copy(src: Any, dst: Any, **kwargs: Any) -> Any:
        if Path(src).name == "vanish.json":
            raise FileNotFoundError(src)
        return real_copy(src, dst, **kwargs)

    monkeypatch.setattr(ret_mod.shutil, "copy2", _flaky_copy)
    ret_mod._copy_recovery_inputs(store, dest)

    copied = dest / "account_intake_pending"
    assert (copied / "ok.json").exists()
    assert not (copied / "vanish.json").exists()
    assert not (copied / ".partial.tmp").exists()


def test_queued_response_drain_scans_references_once(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_store(isolated_env, monkeypatch)
    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        with write_tx(c):
            for idx in range(20):
                c.execute(
                    "INSERT INTO response_gc_queue (response_path, enqueued_at) "
                    "VALUES (?, ?)",
                    (f"queued-{idx}.txt", idx),
                )
        queries: list[str] = []

        def _trace(sql: str) -> None:
            if "FROM llm_attempts" in sql:
                queries.append(sql)

        c.set_trace_callback(_trace)
        try:
            removed = ret_mod.drain_response_gc_queue(
                c, isolated_env["store_dir"]
            )
        finally:
            c.set_trace_callback(None)
        assert removed == 0
        assert len(queries) == 1
        assert (
            c.execute("SELECT COUNT(*) FROM response_gc_queue").fetchone()[0] == 0
        )
    finally:
        c.close()


def test_attach_response_path_stat_bounded_by_deadline(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    from storage.locks import BoundedIOTimeoutError
    import storage.locks as locks

    profile = _setup_store(isolated_env, monkeypatch)
    _, _, fresh_date, fresh_ms = _dates()
    resp_dir = isolated_env["store_dir"] / "llm_responses"
    resp_dir.mkdir(mode=0o700, exist_ok=True)
    (resp_dir / "artifact.txt").write_text("artifact", encoding="utf-8")

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(
            c,
            "2601.00921",
            paper_date=fresh_date,
            seen_ms=fresh_ms,
            profile=profile,
            response_rel_path="artifact.txt",
        )
        att_row = c.execute(
            "SELECT attempt_id FROM llm_attempts WHERE arxiv_id='2601.00921'"
        ).fetchone()
        assert att_row is not None
        attempt_id = int(att_row["attempt_id"])

        real_lstat = locks.os.lstat

        def _slow_lstat(*args: Any, **kwargs: Any) -> Any:
            time.sleep(2)
            return real_lstat(*args, **kwargs)

        monkeypatch.setattr(locks.os, "lstat", _slow_lstat)
        started = time.monotonic()
        with pytest.raises(BoundedIOTimeoutError):
            attach_attempt_response_path(
                c,
                [attempt_id],
                response_path="artifact.txt",
                store_dir=isolated_env["store_dir"],
                deadline_mono=time.monotonic() + 0.2,
            )
        assert time.monotonic() - started < 2.0
    finally:
        c.close()
