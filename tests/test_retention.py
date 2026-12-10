"""Tests for retention package, fault injections, GC safety, and isolated rollback drill."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
import shutil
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
    persist_pending_account_intake,
    read_batch_call_seq_readonly,
    record_review_attempt,
)
from deploy.api import server as api_server, store
from publisher import publisher as pub_mod
from retention import retention as ret_mod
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
    cli_path.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "out_path = args[args.index('-o') + 1]\n"
        "_ = sys.stdin.read()\n"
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

    rc, report = ret_mod.run_retention(dry_run=False)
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

    rc, report = ret_mod.run_retention(dry_run=False)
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

    rc, report = ret_mod.run_retention(dry_run=False)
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

    rc, report = ret_mod.run_retention(dry_run=False, staging_ttl_hours=24)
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

    entered_rebuild = threading.Event()
    allow_rebuild = threading.Event()
    orig_rebuild = ret_mod.rebuild_all_from_db

    def gated_rebuild(*args: Any, **kwargs: Any) -> Any:
        entered_rebuild.set()
        assert allow_rebuild.wait(timeout=10)
        return orig_rebuild(*args, **kwargs)

    monkeypatch.setattr(ret_mod, "rebuild_all_from_db", gated_rebuild)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    srv_th = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_th.start()

    ret_result: list[tuple[int, dict[str, Any]]] = []
    ret_th = threading.Thread(
        target=lambda: ret_result.append(ret_mod.run_retention(dry_run=False)),
        daemon=True,
    )
    try:
        ret_th.start()
        assert entered_rebuild.wait(timeout=10)

        # While Retention holds publish.lock inside rebuild, concurrent PUT /api/marks
        # and POST /api/review must not deadlock or resurrect the expired candidate.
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
        # Let Stage-1/Stage-2 hit the held publish.lock, then release Retention
        time.sleep(0.15)
        allow_rebuild.set()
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
        finally:
            c_chk.close()
    finally:
        allow_rebuild.set()
        srv.shutdown()
        srv.server_close()
        srv_th.join(timeout=5)


def test_post_commit_crash_before_rebuild_and_mid_jsonl_rewrite_recovery(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, fresh_date, fresh_ms = _dates()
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
    assert old_jsonl.exists()

    # Fault injection (4): post-COMMIT crash before JSONL rebuild and before GC drain
    def crash_rebuild(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("simulated post-commit rebuild crash")

    monkeypatch.setattr(ret_mod, "rebuild_all_from_db", crash_rebuild)
    with pytest.raises(RuntimeError, match="simulated post-commit rebuild crash"):
        ret_mod.run_retention(dry_run=False)

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00401'").fetchone() is None
        pend = c2.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
        assert pend is not None and pend["value"] == "1"
        assert c2.execute("SELECT 1 FROM response_gc_queue").fetchone() is not None
    finally:
        c2.close()
    assert old_jsonl.exists()
    assert unshared_resp.exists()

    # Fault injection (5): recover with real rebuild_all_from_db, but crash mid-JSONL rewrite
    monkeypatch.setattr(ret_mod, "rebuild_all_from_db", pub_mod.rebuild_all_from_db)
    real_replace = pub_mod.os.replace
    replace_calls = 0

    def crash_mid_rewrite(src: Any, dst: Any) -> None:
        nonlocal replace_calls
        replace_calls += 1
        real_replace(src, dst)
        if str(dst).endswith(".jsonl") and replace_calls == 1:
            raise OSError("simulated mid-jsonl crash")

    monkeypatch.setattr(pub_mod.os, "replace", crash_mid_rewrite)
    with pytest.raises(OSError, match="simulated mid-jsonl crash"):
        ret_mod.run_retention(dry_run=False)

    # Restore os.replace and run next Retention: recovers publisher_rebuild_pending and drains unshared GC
    monkeypatch.setattr(pub_mod.os, "replace", real_replace)
    rc, report = ret_mod.run_retention(dry_run=False)
    assert rc == 0
    assert report["deleted_papers"] == 0
    assert not old_jsonl.exists()
    assert not unshared_resp.exists()

    c3 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        pend2 = c3.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
        assert pend2 is None
        assert c3.execute("SELECT 1 FROM response_gc_queue").fetchone() is None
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

    rc, report = ret_mod.run_retention(dry_run=False)
    assert rc == 0
    assert report["deleted_papers"] == 1
    assert shared_resp.exists()
    assert outside_target.exists()
    assert not old_orphan.exists()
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

    rc2, report2 = ret_mod.run_retention(dry_run=False)
    assert rc2 == 0
    assert report2["deleted_papers"] == 1
    assert not shared_resp.exists()


def test_corrupt_managed_jsonl_aborts_before_any_deletion(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()

    c = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        _seed_paper(c, "2601.00601", paper_date=old_date, seen_ms=old_ms, profile=profile)
    finally:
        c.close()

    bad_jsonl = isolated_env["data_dir"] / f"{old_date}_AI_enhanced_English.jsonl"
    bad_jsonl.write_text('{"id": "2601.00601"}\n{not valid json\n', encoding="utf-8")

    rc, report = ret_mod.run_retention(dry_run=False)
    assert rc == 3
    assert report["status"] == "failed"

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00601'").fetchone() is not None
        row = c2.execute("SELECT status FROM retention_runs ORDER BY started_at DESC LIMIT 1").fetchone()
        assert row is not None and row["status"] == "failed"
    finally:
        c2.close()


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

    cmds: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    # Hold publish.lock in a separate OS process so real cross-process flock triggers busy skip.
    locker_script = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from storage.locks import file_lock\n"
        "with file_lock('publish', store_dir=sys.argv[2], blocking=True):\n"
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
    finally:
        if locker.stdin is not None:
            locker.stdin.close()
        locker.wait(timeout=5)

    assert rc == 0
    assert report["status"] == "skipped"
    assert len(cmds) == 1
    assert cmds[0] == [
        "systemd-run",
        "--user",
        "--on-active=600s",
        "--unit=arxiv-retention-resume",
        "--timer-property=AccuracySec=1s",
        "systemctl",
        "--user",
        "start",
        "arxiv-retention.service",
    ]

    c2 = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        assert c2.execute("SELECT 1 FROM papers WHERE arxiv_id='2601.00701'").fetchone() is not None
        row = c2.execute("SELECT status FROM retention_runs ORDER BY started_at DESC LIMIT 1").fetchone()
        assert row is not None and row["status"] == "skipped"
    finally:
        c2.close()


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
        att1 = record_review_attempt(
            c,
            batch_id="batch-ret-intake",
            arxiv_id="2601.00802",
            version=1,
            request_id="req-expired-owner",
            now_ms=now_ms - 20_000,
        )
        call_seq_1 = read_batch_call_seq_readonly(c, batch_id="batch-ret-intake")
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (
                       user, arxiv_id, mode, lang, request_id, started_at, expires_at
                   ) VALUES ('alice', '2601.00802', 'deep', 'en', 'req-expired-owner', ?, ?)""",
                (now_ms - 20_000, now_ms - 1_000),  # already expired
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

    # Pending intake for an expired review reservation is recovered cleanly under expired_only=True
    with file_lock("codex-account", store_dir=isolated_env["store_dir"]):
        persist_pending_account_intake(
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

    rc, report = ret_mod.run_retention(dry_run=False)
    assert rc == 0
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 1
    c_chk = db_conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        cs = c_chk.execute(
            "SELECT quota_scope, rate_limit_until, next_run_at FROM consumer_state WHERE id=1"
        ).fetchone()
        assert cs is not None and cs["quota_scope"] == "account"
        assert int(cs["rate_limit_until"]) >= now_ms + 800_000
        assert int(cs["next_run_at"]) >= now_ms + 800_000
    finally:
        c_chk.close()


# ---------------------------------------------------------------------------
# 6. Isolated /tmp git archive writer-paused delta-replaying rollback drill
# ---------------------------------------------------------------------------


def test_isolated_tmp_git_archive_writer_paused_delta_rollback_drill() -> None:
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

        # Seed baseline store.sqlite3 using baseline deploy/api/store.py (022dc34 schema)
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

        # Baseline static data/ & assets/file-list.txt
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

        # Take baseline backup snapshot before cutover
        backup_dir = root / "backup"
        shutil.copytree(base_store_dir, backup_dir / "var")
        shutil.copytree(base_data_dir, backup_dir / "data")
        shutil.copytree(base_assets_dir, backup_dir / "assets")

        # Cutover in live_dir copy
        live_var = root / "live_var"
        live_data = root / "live_data"
        live_assets = root / "live_assets"
        shutil.copytree(base_store_dir, live_var)
        shutil.copytree(base_data_dir, live_data)
        shutil.copytree(base_assets_dir, live_assets)

        cutover_and_delta_script = """
import json, sqlite3, sys
from pathlib import Path
repo = Path(sys.argv[1])
sys.path.insert(0, str(repo))
from deploy.api import store
from storage.legacy_import import import_legacy_jsonl
from storage.locks import file_lock
from storage.migrate import initialize_database
from storage.schema import normalize_arxiv_id

initialize_database()
# Import legacy JSONL records into refactored DB & run post-cutover mutations
import_legacy_jsonl()
# Seed post-cutover paper for delta review check
c = sqlite3.connect(store._resolve_db_path())
c.row_factory = sqlite3.Row
# Capture pre-delta baseline state to compute delta at pause
pre_marks = {(r["user"], r["id"]): dict(r) for r in c.execute("SELECT * FROM marks")}
pre_reviews = {(r["user"], r["id"], r["mode"], r["lang"]): dict(r) for r in c.execute("SELECT * FROM reviews")}

# Post-cutover delta:
# 1) Same-key mark update
store.mark_put("alice", "2512.00001", {
    "title": "Keep & Update Mark (Post-Cutover)",
    "url": "https://arxiv.org/abs/2512.00001",
    "date": "2025-12-01",
    "categories": ["cs.LG", "cs.DC"],
    "relevance_score": 10,
    "topic": "Distributed ML",
})
# 2) Mark DELETE (un-mark)
store.mark_delete("alice", "2512.00002")
# 3) New review
store.review_put("alice", "2512.00002", "deep", "en", {
    "venue": "NeurIPS",
    "model": "gpt-6-luna",
    "title": "Will Be Unmarked",
    "elapsed": 18.0,
    "sections": {"summary": "Post-cutover review", "rating": 9, "recommend": "accept", "confidence": 5},
})

# Writer-paused delta capture under business locks
with file_lock("producer", blocking=True), file_lock("publish", blocking=True):
    assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='PROCESSING'").fetchone()[0] == 0
    post_marks = {(r["user"], r["id"]): dict(r) for r in c.execute("SELECT * FROM marks")}
    post_reviews = {(r["user"], r["id"], r["mode"], r["lang"]): dict(r) for r in c.execute("SELECT * FROM reviews")}

upserts = []
for k, row in post_marks.items():
    if k not in pre_marks or row != pre_marks[k]:
        row_copy = dict(row)
        row_copy["categories"] = json.loads(row_copy["categories"]) if row_copy["categories"] else None
        upserts.append(row_copy)
deletes = [list(k) for k in pre_marks if k not in post_marks]
new_reviews = [dict(row) for k, row in post_reviews.items() if k not in pre_reviews or row != pre_reviews[k]]
Path(sys.argv[2]).write_text(json.dumps({
    "mark_upserts": upserts,
    "mark_deletes": deletes,
    "review_upserts": new_reviews,
}), encoding="utf-8")
c.close()
"""
        delta_path = root / "delta.json"
        env_live = os.environ.copy()
        env_live["ARXIV_STORE_DIR"] = str(live_var)
        env_live["DATA_DIR"] = str(live_data)
        env_live["ASSETS_DIR"] = str(live_assets)
        subprocess.run(
            [sys.executable, "-c", cutover_and_delta_script, str(REPO_ROOT), str(delta_path)],
            env=env_live,
            check=True,
        )

        # Restore baseline snapshot and replay delta against baseline deploy/api/store.py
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
        "sections": json.loads(rv["sections"]),
    })

marks = store.mark_list("alice")
rev_old = store.review_get("alice", "2512.00001", "quick", "en")
rev_new = store.review_get("alice", "2512.00002", "deep", "en")
# Verify baseline schema intact (only marks & reviews tables)
tables = {r[0] for r in store.conn().execute("SELECT name FROM sqlite_master WHERE type='table'")}
print(json.dumps({
    "marks": marks,
    "rev_old": rev_old,
    "rev_new": rev_new,
    "tables": sorted(tables),
}))
"""
        env_rb = os.environ.copy()
        env_rb["ARXIV_STORE_DIR"] = str(rollback_var)
        out = subprocess.check_output(
            [sys.executable, "-c", replay_script, str(baseline_repo), str(delta_path)],
            env=env_rb,
            text=True,
        )
        res = json.loads(out)

        assert res["tables"] == ["marks", "reviews"]
        assert len(res["marks"]) == 1
        assert res["marks"][0]["id"] == "2512.00001"
        assert res["marks"][0]["title"] == "Keep & Update Mark (Post-Cutover)"
        assert res["marks"][0]["relevance_score"] == 10
        assert res["marks"][0]["categories"] == ["cs.LG", "cs.DC"]
        assert res["rev_old"]["sections"]["summary"] == "Baseline review"
        assert res["rev_new"]["sections"]["summary"] == "Post-cutover review"
        assert res["rev_new"]["sections"]["recommend"] == "accept"

        # Verify restored static assets/file-list.txt and JSONL match baseline snapshot
        assert (rollback_assets / "file-list.txt").read_text(encoding="utf-8") == (
            backup_dir / "assets" / "file-list.txt"
        ).read_text(encoding="utf-8")
        assert (rollback_data / "2025-12-01_AI_enhanced_English.jsonl").read_text(
            encoding="utf-8"
        ) == (backup_dir / "data" / "2025-12-01_AI_enhanced_English.jsonl").read_text(
            encoding="utf-8"
        )

    head_after = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True
    ).strip()
    assert head_before == head_after
