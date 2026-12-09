"""Tests for deploy/api/store.py fixes, base-ID normalization, and mark/review persistence."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

import pytest

from deploy.api import store


def test_store_vn_normalization_and_orphan_mark_deletion(
    isolated_env: dict[str, Path],
) -> None:
    store.initialize_database()

    t1 = store.mark_put(
        "alice",
        "2401.00001v2",
        {
            "title": "Paper One",
            "url": "https://arxiv.org/abs/2401.00001",
            "date": "2026-09-01",
            "categories": ["cs.LG", "cs.AI"],
            "relevance_score": 8,
            "topic": "ML Systems",
        },
    )
    # Updating via v3 preserves earliest marked_at and stays on base ID
    t2 = store.mark_put(
        "alice",
        "2401.00001v3",
        {"title": "Paper One v3", "categories": ["cs.LG"], "relevance_score": 9, "topic": "ML"},
    )
    assert t2 == t1
    assert store.mark_count("alice") == 1

    store.review_put(
        "alice",
        "2401.00001v2",
        "deep",
        "en",
        {
            "venue": "NeurIPS",
            "model": "gpt-6-luna",
            "title": "Paper One",
            "elapsed": 45.2,
            "sections": {
                "summary": "Solid",
                "rating": 8,
                "recommend": "接收",
                "confidence": 4,
            },
        },
    )

    got = store.review_get("alice", "2401.00001v9", "deep", "en")
    assert got is not None
    assert got["id"] == "2401.00001"
    assert got["sections"]["recommend"] == "accept"

    all_rev = store.review_all("alice", "2401.00001v1", lang="en")
    assert list(all_rev.keys()) == ["deep"]

    marks = store.mark_list("alice")
    assert len(marks) == 1
    assert marks[0]["id"] == "2401.00001"
    assert marks[0]["review"]["recommend"] == "accept"

    # Orphan mark (no papers row) deletion succeeds cleanly
    assert store.mark_delete("alice", "2401.00001v5") is True
    assert store.mark_count("alice") == 0
    assert store.mark_delete("alice", "2401.00001") is False


def test_import_reviews_json_explicit_and_default_lang(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    store.initialize_database()

    rev_file = tmp_path / "reviews.json"
    rev_file.write_text(
        json.dumps(
            {
                "2401.00010v1|quick": {
                    "venue": "ICLR",
                    "model": "sonnet",
                    "title": "T10",
                    "elapsed": 5.0,
                    "sections": {"summary": "Good", "rating": 7, "recommend": "小修", "confidence": 3},
                },
                "2401.00011v2|deep": {
                    "lang": "en",
                    "venue": "OSDI",
                    "model": "opus",
                    "title": "T11",
                    "elapsed": 15.0,
                    "sections": {"summary": "Great", "rating": 9, "recommend": "accept", "confidence": 5},
                },
            }
        ),
        encoding="utf-8",
    )

    imported = store.import_reviews_json(str(rev_file), "bob", lang="zh-CN")
    assert imported == 2

    r10 = store.review_get("bob", "2401.00010", "quick", "zh-CN")
    assert r10 is not None
    assert r10["sections"]["recommend"] == "minor"

    r11 = store.review_get("bob", "2401.00011", "deep", "en")
    assert r11 is not None
    assert r11["id"] == "2401.00011"


def test_marks_no_foreign_keys_survives_paper_delete(isolated_env: dict[str, Path]) -> None:
    store.initialize_database()
    c = store.conn()
    try:
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            """INSERT INTO papers (
                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                first_seen_at, latest_version_first_seen_at, latest_version,
                categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
            ) VALUES ('2401.00020', '2026-09-01', 1000, 1000, 1000, 1000, 1,
                      '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2401.00020',
                      'https://arxiv.org/pdf/2401.00020', 1000, 1000)"""
        )
        c.execute("COMMIT")
    finally:
        c.close()

    store.mark_put("alice", "2401.00020", {"title": "Keep Me"})

    c = store.conn()
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute("DELETE FROM papers WHERE arxiv_id='2401.00020'")
        c.execute("COMMIT")
    finally:
        c.close()

    assert store.mark_count("alice") == 1
    assert store.mark_delete("alice", "2401.00020") is True


def test_server_cli_and_http_startup_on_fresh_and_tagged_baseline_dbs(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import http.client
    import os
    import subprocess
    import sys
    import threading

    def _http_json(
        port: int, method: str, path: str, body: dict | None = None, user: str | None = None
    ) -> tuple[int, dict]:
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            headers = {}
            if user is not None:
                headers["X-Auth-User"] = user
            payload = None
            if body is not None:
                payload = json.dumps(body).encode("utf-8")
                headers["Content-Type"] = "application/json"
            c.request(method, path, body=payload, headers=headers)
            resp = c.getresponse()
            data = json.loads(resp.read().decode("utf-8"))
            return resp.status, data
        finally:
            c.close()

    # 1. Fresh DB via server.py subprocess CLI (--users and --import-reviews)
    fresh_store = tmp_path / "fresh_api_var"
    env = dict(os.environ)
    env["ARXIV_STORE_DIR"] = str(fresh_store)
    server_py = str(Path(__file__).resolve().parent.parent / "deploy" / "api" / "server.py")

    res_users = subprocess.run(
        [sys.executable, server_py, "--users"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert res_users.returncode == 0

    rev_json = tmp_path / "cli_reviews.json"
    rev_json.write_text(
        json.dumps(
            {
                "2401.00077|quick": {
                    "venue": "ICLR",
                    "model": "sonnet",
                    "title": "CLI Review",
                    "elapsed": 2.0,
                    "sections": {"summary": "OK", "rating": 7, "recommend": "接收", "confidence": 4},
                }
            }
        ),
        encoding="utf-8",
    )
    subprocess.run(
        [sys.executable, server_py, "--import-reviews", str(rev_json), "--user", "alice"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )

    # 2. Tagged baseline 022dc34 DB via server.py CLI + HTTP /api/health and /api/marks
    baseline_store_src = subprocess.check_output(
        ["git", "show", "refactor-baseline-022dc34:deploy/api/store.py"],
        text=True,
    )
    bmod = tmp_path / "bstore_api.py"
    bmod.write_text(baseline_store_src, encoding="utf-8")

    base_store_dir = tmp_path / "baseline_api_var"
    base_store_dir.mkdir(parents=True, exist_ok=True)
    subprocess.check_call(
        [
            sys.executable,
            "-c",
            (
                "import importlib.util, os; "
                f"os.environ['ARXIV_STORE_DIR'] = {str(base_store_dir)!r}; "
                f"spec = importlib.util.spec_from_file_location('bstore', {str(bmod)!r}); "
                "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); "
                "m.mark_put('alice', '2401.00055v2', {'title':'Base Mark','categories':['cs.LG']})"
            ),
        ]
    )

    env_base = dict(os.environ)
    env_base["ARXIV_STORE_DIR"] = str(base_store_dir)
    out_base_users = subprocess.run(
        [sys.executable, server_py, "--users"],
        env=env_base,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "alice" in out_base_users.stdout

    # Now start HTTP server on fresh store directory (removing DB to verify fresh HTTP startup)
    http_store_dir = tmp_path / "http_fresh_var"
    monkeypatch.setenv("ARXIV_STORE_DIR", str(http_store_dir))
    monkeypatch.setattr(store, "DB_PATH", str(http_store_dir / "store.sqlite3"))

    from deploy.api import server as api_server

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # Ensure request-time store.conn() does not run initialize_database/migrations
        called_init = False

        def _forbid_init(*_a, **_kw):
            nonlocal called_init
            called_init = True
            raise AssertionError("request-time conn() must not initialize/migrate DB")

        monkeypatch.setattr(store, "initialize_database", _forbid_init)

        code, health = _http_json(port, "GET", "/api/health")
        assert code == 200 and health["ok"] is True

        # Putting a mark for a missing paper returns 409; seeding the paper allows vN->base PUT
        code_missing, _ = _http_json(
            port,
            "PUT",
            "/api/marks/2401.99999v1",
            {"title": "Missing Paper", "categories": ["cs.LG"]},
        )
        assert code_missing == 409

        c_seed = store.conn()
        try:
            c_seed.execute("BEGIN IMMEDIATE")
            c_seed.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2401.00088', '2026-09-01', 1000, 1000, 1000, 1000, 1,
                          '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2401.00088',
                          'https://arxiv.org/pdf/2401.00088', 1000, 1000)"""
            )
            c_seed.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json, content_hash,
                    content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2401.00088', 1, 'HTTP Mark Paper', 'Abstract', '["Alice"]', 'h88', 'arxiv_api', 1000, 1000, 1000)"""
            )
            c_seed.execute("COMMIT")
        finally:
            c_seed.close()

        code, put_res = _http_json(
            port,
            "PUT",
            "/api/marks/2401.00088v1",
            {"title": "HTTP Mark", "categories": ["cs.LG"]},
        )
        assert code == 200 and put_res["id"] == "2401.00088"

        code, marks_data = _http_json(port, "GET", "/api/marks")
        assert code == 200 and len(marks_data["marks"]) == 1
        assert called_init is False
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)

    # 3. HTTP server startup directly on a tagged-baseline DB (removing migration guard first)
    monkeypatch.undo()
    base_http_dir = tmp_path / "baseline_http_var"
    base_http_dir.mkdir(parents=True, exist_ok=True)
    subprocess.check_call(
        [
            sys.executable,
            "-c",
            (
                "import importlib.util, os; "
                f"os.environ['ARXIV_STORE_DIR'] = {str(base_http_dir)!r}; "
                f"spec = importlib.util.spec_from_file_location('bstore', {str(bmod)!r}); "
                "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); "
                "m.mark_put('alice', '2401.00056v3', {'title':'Base HTTP Mark','categories':['cs.LG']})"
            ),
        ]
    )
    monkeypatch.setenv("ARXIV_STORE_DIR", str(base_http_dir))
    monkeypatch.setattr(store, "DB_PATH", str(base_http_dir / "store.sqlite3"))

    srv2 = api_server.create_http_server("127.0.0.1", 0)
    port2 = srv2.server_address[1]
    th2 = threading.Thread(target=srv2.serve_forever, daemon=True)
    th2.start()
    try:
        code, health2 = _http_json(port2, "GET", "/api/health", user="alice")
        assert code == 200 and health2["ok"] is True and health2["marks"] == 1
        code, marks2 = _http_json(port2, "GET", "/api/marks", user="alice")
        assert code == 200
        assert [m["id"] for m in marks2["marks"]] == ["2401.00056"]
    finally:
        srv2.shutdown()
        srv2.server_close()
        th2.join(timeout=2)


def _seed_sqlite_paper_versions(
    arxiv_id: str,
    *,
    versions: list[tuple[int, str, str]],
    paper_date: str = "2026-12-08",
) -> None:
    c = store.conn()
    try:
        latest_v = max(v for v, _, _ in versions)
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            """INSERT INTO papers (
                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                first_seen_at, latest_version_first_seen_at, latest_version,
                categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
            ) VALUES (?, ?, 1000, 2000, 1000, 2000, ?, '["cs.LG", "cs.SE"]', 'cs.LG', ?, ?, 1000, 2000)""",
            (
                arxiv_id,
                paper_date,
                latest_v,
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
            ),
        )
        for ver, title, summary in versions:
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json, content_hash,
                    content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES (?, ?, ?, ?, '["Alice"]', ?, 'arxiv_api', 1000, 2000, 1000)""",
                (arxiv_id, ver, title, summary, f"h_{arxiv_id}_{ver}"),
            )
        c.execute("COMMIT")
    finally:
        c.close()


def _write_fake_review_cli(tmp_path: Path, name: str, script_body: str) -> tuple[Path, Path]:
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
    cli_path.write_text(f"#!/usr/bin/env python3\n{script_body.lstrip()}\n", encoding="utf-8")
    cli_path.chmod(0o755)
    return cli_path, codex_home


def _http_req(
    port: int, method: str, path: str, body: dict | None = None, user: str = "alice"
) -> tuple[int, dict]:
    import http.client

    c = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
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


def test_task15_sqlite_review_vn_normalization_marks_lock_and_bind_guard(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQLite latest_version lookup, HTTP vN normalization, single-call Review, and REVIEW_BIND validation."""
    import threading
    from deploy.api import server as api_server

    # 1. Wildcard REVIEW_BIND rejected on startup
    for bad_bind in ("0.0.0.0", "::", "[::]", ""):
        with pytest.raises(ValueError, match="REVIEW_BIND"):
            api_server.create_http_server(bad_bind, 0)

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    monkeypatch.setattr(api_server, "DATA_DIR", str(tmp_path / "no_jsonl_here"))
    store.initialize_database()

    _seed_sqlite_paper_versions(
        "2612.70001",
        versions=[
            (1, "Old V1 Title", "Old V1 Abstract"),
            (2, "Latest V2 Title", "Latest V2 Abstract"),
        ],
    )

    prompt_log = tmp_path / "rev_prompt.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_ok",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path({str(prompt_log)!r}).write_text(sys.stdin.read(), encoding="utf-8")
Path(out_path).write_text(\"\"\"@@VENUE_INDEX@@
3
@@SUMMARY@@
Strong distributed systems contribution.
@@STRENGTHS@@
- Clear architecture
@@WEAKNESSES@@
- Limited scale
@@DETAILED@@
- Detailed note
@@QUESTIONS@@
- Question 1
@@RATING@@
8
@@RECOMMEND@@
accept
@@CONFIDENCE@@
4\"\"\", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    sched_calls: list[dict] = []
    monkeypatch.setattr(
        api_server,
        "schedule_consumer_from_state",
        lambda **kw: sched_calls.append(kw),
    )

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # HTTP vN normalization on PUT / DELETE /api/marks
        code, put_res = _http_req(
            port, "PUT", "/api/marks/2612.70001v2", {"title": "Latest V2 Title", "categories": ["cs.LG"]}
        )
        assert code == 200 and put_res == {"ok": True, "id": "2612.70001", "marked": True}

        code_miss, _ = _http_req(
            port, "PUT", "/api/marks/2612.79999v1", {"title": "Absent"}
        )
        assert code_miss == 409

        # Orphan DELETE succeeds on non-existent paper
        code_del, del_res = _http_req(port, "DELETE", "/api/marks/2612.79999v3")
        assert code_del == 200 and del_res == {"ok": True, "id": "2612.79999", "marked": False}

        # POST /api/review works without any JSONL on disk and loads latest_version (v2)
        code_post, rev_res = _http_req(
            port,
            "POST",
            "/api/review",
            {"id": "2612.70001v1", "mode": "deep", "lang": "zh-CN"},
        )
        assert code_post == 200
        assert rev_res["id"] == "2612.70001"
        assert rev_res["title"] == "Latest V2 Title"
        assert rev_res["mode"] == "deep" and rev_res["lang"] == "zh-CN"
        assert rev_res["venue"] == api_server.VENUES[3]
        assert rev_res["sections"]["recommend"] == "accept"
        assert rev_res["cached"] is False
        assert "Latest V2 Abstract" in prompt_log.read_text(encoding="utf-8")
        assert len(sched_calls) == 0

        # GET /api/review normalizes vN and returns saved review
        code_get, get_res = _http_req(port, "GET", "/api/review?id=2612.70001v9&lang=zh-CN")
        assert code_get == 200
        assert get_res["id"] == "2612.70001"
        assert get_res["results"]["deep"]["venue"] == api_server.VENUES[3]

        # Repeat POST returns cached=True without spawning Codex again
        code_cached, cached_res = _http_req(
            port,
            "POST",
            "/api/review",
            {"id": "2612.70001v2", "mode": "deep", "lang": "zh-CN"},
        )
        assert code_cached == 200 and cached_res["cached"] is True

        # Missing paper returns 404
        code_404, _ = _http_req(
            port, "POST", "/api/review", {"id": "2612.79999", "mode": "quick", "lang": "en"}
        )
        assert code_404 == 404

        c = store.conn()
        try:
            att = c.execute(
                "SELECT source, outcome, consumed_at, arxiv_id, version FROM llm_attempts WHERE arxiv_id='2612.70001'"
            ).fetchone()
            assert att["source"] == "api_review"
            assert att["outcome"] == "success"
            assert att["consumed_at"] is not None
            assert att["version"] == 2
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_task15_review_409_inflight_429_journal_recovery_and_account_errors(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify 409 inflight conflict, 429 recovered journal with 0 driver calls, and live 429 rate-limit scheduling."""
    import threading
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.71001", versions=[(1, "P71", "Abstract 71")])

    gate_file = tmp_path / "gate_go.txt"
    entered_file = tmp_path / "entered.txt"
    spawn_log = tmp_path / "spawns.txt"
    mode_file = tmp_path / "cli_mode.txt"
    mode_file.write_text("slow_ok", encoding="utf-8")

    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_conc",
        f"""
import json, sys, time
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
if m == "slow_ok":
    Path({str(entered_file)!r}).write_text("1", encoding="utf-8")
    deadline = time.time() + 10.0
    while not Path({str(gate_file)!r}).exists() and time.time() < deadline:
        time.sleep(0.02)
    Path(out_path).write_text("@@VENUE_INDEX@@\\n0\\n@@SUMMARY@@\\nOK\\n@@RATING@@\\n7\\n@@RECOMMEND@@\\nminor\\n@@CONFIDENCE@@\\n3\\n", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
elif m == "429_ra":
    print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900", "message": "Rate limit reached"}}}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    sched_calls: list[dict] = []
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: sched_calls.append(kw))

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # Path 1: Concurrent duplicate POST hits 409 review_inflight without waiting on codex-account.lock
        t1_res: list[tuple[int, dict]] = []

        def _req1() -> None:
            t1_res.append(_http_req(port, "POST", "/api/review", {"id": "2612.71001", "mode": "normal", "lang": "en"}))

        t1 = threading.Thread(target=_req1, daemon=True)
        t1.start()
        deadline = time.time() + 5.0
        while not entered_file.exists() and time.time() < deadline:
            time.sleep(0.02)
        assert entered_file.exists()

        code_dup, res_dup = _http_req(port, "POST", "/api/review", {"id": "2612.71001v1", "mode": "normal", "lang": "en"})
        assert code_dup == 409 and res_dup["error"] == "review_inflight"

        gate_file.write_text("go", encoding="utf-8")
        t1.join(timeout=5.0)
        assert len(t1_res) == 1 and t1_res[0][0] == 200
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1

        # Path 2: Simulated crash after persist_attempt_outcome() COMMIT -> next POST recovers quota -> 429, 0 driver spawns
        now_ms = int(time.time() * 1000)
        c = store.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, finished_at,
                       outcome, error_class, retry_at, outcome_at
                   ) VALUES ('rev_crash_q', 'api_review', NULL, '2612.71001', 1, 'review_quick_en',
                             'req_crashed', 'req_crashed', NULL, ?, ?, 'quota_exhausted', 'quota_exhausted', ?, ?)""",
                (now_ms - 1000, now_ms - 1000, now_ms + 300_000, now_ms - 1000),
            )
            c.execute("COMMIT")
        finally:
            c.close()

        sched_before = len(sched_calls)
        code_q, res_q = _http_req(port, "POST", "/api/review", {"id": "2612.71001", "mode": "quick", "lang": "en"})
        assert code_q == 429 and res_q["error"] == "quota_paused"
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1  # ZERO new driver spawns!
        assert len(sched_calls) == sched_before + 1

        c = store.conn()
        try:
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0
            c.execute("BEGIN IMMEDIATE")
            c.execute("UPDATE consumer_state SET quota_exhausted_at=NULL, quota_resume_at=NULL, next_run_at=NULL WHERE id=1")
            c.execute("COMMIT")
        finally:
            c.close()

        # Path 3: Live 429 Retry-After 900 -> updates consumer_state, clears inflight, triggers scheduler
        mode_file.write_text("429_ra", encoding="utf-8")
        sched_before = len(sched_calls)
        code_rl, res_rl = _http_req(port, "POST", "/api/review", {"id": "2612.71001", "mode": "quick", "lang": "en"})
        assert code_rl == 429 and res_rl["error"] == "rate_limited"
        assert len(sched_calls) == sched_before + 1
        c = store.conn()
        try:
            st = c.execute("SELECT rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
            assert st["rate_limit_until"] is not None and st["next_run_at"] == st["rate_limit_until"]
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_task15_review_request_id_fencing_deleted_paper_and_stage_budgets(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify request_id fencing (unconsumed/consumed/deleted attempts), deleted-paper 410, parse error, and stage budget clamping."""
    import threading
    from consumer.queue import record_review_attempt
    from deploy.api import server as api_server
    from storage.locks import LockAcquisitionError, file_lock

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.72001", versions=[(1, "P72", "Abstract 72")])
    _seed_sqlite_paper_versions("2612.72002", versions=[(1, "P72_2", "Abstract 72_2")])

    # 1. Expired Request A finishing after Request B (3 sub-cases)
    c = store.conn()
    try:
        now_ms = int(time.time() * 1000)
        att_a1 = record_review_attempt(c, batch_id="b_a1", arxiv_id="2612.72001", version=1, request_id="req_A1", now_ms=now_ms - 5000)
        att_a2 = record_review_attempt(c, batch_id="b_a2", arxiv_id="2612.72001", version=1, request_id="req_A2", now_ms=now_ms - 4000)
        att_a3 = record_review_attempt(c, batch_id="b_a3", arxiv_id="2612.72001", version=1, request_id="req_A3", now_ms=now_ms - 3000)
        c.execute("BEGIN IMMEDIATE")
        # Request B owns review_inflight now; att_a2 already consumed by quota_exhausted; att_a3 deleted by Retention
        c.execute(
            """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
               VALUES ('alice', '2612.72001', 'normal', 'en', 'req_B', ?, ?)""",
            (now_ms, now_ms + 600_000),
        )
        c.execute(
            "UPDATE llm_attempts SET outcome='quota_exhausted', error_class='quota_exhausted', consumed_at=? WHERE attempt_id=?",
            (now_ms - 100, att_a2),
        )
        c.execute("DELETE FROM llm_attempts WHERE attempt_id=?", (att_a3,))
        c.execute("COMMIT")
    finally:
        c.close()

    res_payload = {
        "venue": "ICLR",
        "model": "gpt-6-luna:max",
        "title": "Stale",
        "elapsed": 1.0,
        "sections": {"summary": "S", "rating": 5, "recommend": "minor", "confidence": 3},
    }
    assert store.complete_review_attempt(
        user="alice", pid="2612.72001", mode="normal", lang="en", request_id="req_A1", attempt_id=att_a1, result=res_payload
    ) == "discarded_stale_request"
    assert store.complete_review_attempt(
        user="alice", pid="2612.72001", mode="normal", lang="en", request_id="req_A2", attempt_id=att_a2, result=res_payload
    ) == "discarded_stale_request"
    assert store.complete_review_attempt(
        user="alice", pid="2612.72001", mode="normal", lang="en", request_id="req_A3", attempt_id=att_a3, result=res_payload
    ) == "attempt_deleted"

    c = store.conn()
    try:
        # Request B inflight and reviews table untouched!
        assert c.execute("SELECT request_id FROM review_inflight WHERE user='alice'").fetchone()[0] == "req_B"
        assert c.execute("SELECT COUNT(*) FROM reviews").fetchone()[0] == 0
        r_a1 = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (att_a1,)).fetchone()
        assert r_a1["outcome"] == "discarded_stale_request" and r_a1["consumed_at"] is not None
        r_a2 = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (att_a2,)).fetchone()
        assert (r_a2["outcome"], r_a2["consumed_at"]) == ("quota_exhausted", now_ms - 100)
        c.execute("BEGIN IMMEDIATE")
        c.execute("DELETE FROM review_inflight")
        c.execute("COMMIT")
    finally:
        c.close()

    # 2. HTTP tests: paper deleted mid-call -> 410 + discarded_paper_deleted; parse failure -> 502 + review_parse_error
    mode_file = tmp_path / "f_mode.txt"
    mode_file.write_text("delete_mid", encoding="utf-8")

    def _delete_mid_cli_script() -> str:
        return f"""
import json, sqlite3, sys
from pathlib import Path
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
if m == "delete_mid":
    conn = sqlite3.connect({str(isolated_env['db_path'])!r}, timeout=5)
    conn.execute("DELETE FROM papers WHERE arxiv_id='2612.72001'")
    conn.commit()
    conn.close()
    Path(out_path).write_text("@@VENUE_INDEX@@\\n0\\n@@SUMMARY@@\\nDeleted\\n@@RATING@@\\n6\\n@@RECOMMEND@@\\nminor\\n@@CONFIDENCE@@\\n3\\n", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
elif m == "bad_parse":
    Path(out_path).write_text("UNSTRUCTURED GARBAGE WITHOUT SUMMARY MARKER", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
"""

    cli_path, codex_home = _write_fake_review_cli(tmp_path, "rev_edge", _delete_mid_cli_script())
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        c_del, r_del = _http_req(port, "POST", "/api/review", {"id": "2612.72001", "mode": "quick", "lang": "en"})
        assert c_del == 410 and r_del["error"] == "paper_deleted"

        mode_file.write_text("bad_parse", encoding="utf-8")
        c_parse, r_parse = _http_req(port, "POST", "/api/review", {"id": "2612.72002", "mode": "quick", "lang": "en"})
        assert c_parse == 502 and r_parse["error"] == "review_parse_error"

        c = store.conn()
        try:
            o1 = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE arxiv_id='2612.72001' ORDER BY attempt_id DESC LIMIT 1").fetchone()
            assert o1["outcome"] == "discarded_paper_deleted" and o1["consumed_at"] is not None
            o2 = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE arxiv_id='2612.72002' ORDER BY attempt_id DESC LIMIT 1").fetchone()
            assert o2["outcome"] == "review_parse_error" and o2["consumed_at"] is not None
        finally:
            c.close()

        # 3. Bounded stage budget under publish.lock & codex-account.lock contention (does NOT hang 15s!)
        monkeypatch.setattr(api_server, "STAGE1_LOCK_CAP_SECONDS", 0.05)
        monkeypatch.setattr(api_server, "STAGE2_LOCK_CAP_SECONDS", 0.05)
        monkeypatch.setenv("REVIEW_LOCK_WAIT_SECONDS", "1")
        with file_lock("publish", store_dir=isolated_env["store_dir"]):
            t_s = time.monotonic()
            c_busy1, r_busy1 = _http_req(port, "POST", "/api/review", {"id": "2612.72002", "mode": "quick", "lang": "en"})
            assert time.monotonic() - t_s < 1.0
            assert c_busy1 == 409 and r_busy1["error"] == "store_busy"

        with file_lock("codex-account", store_dir=isolated_env["store_dir"]):
            t_s = time.monotonic()
            c_busy2, r_busy2 = _http_req(port, "POST", "/api/review", {"id": "2612.72002", "mode": "quick", "lang": "en"})
            assert time.monotonic() - t_s < 1.0
            assert c_busy2 == 409 and r_busy2["error"] == "codex_busy"
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)
