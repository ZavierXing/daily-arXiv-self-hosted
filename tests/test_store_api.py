"""Tests for deploy/api/store.py fixes, base-ID normalization, and mark/review persistence."""

from __future__ import annotations

import json
import sqlite3
import subprocess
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
        from consumer.queue import persist_attempt_outcome, record_review_attempt

        now_ms = int(time.time() * 1000) + 100
        c = store.conn()
        try:
            crash_aid = record_review_attempt(
                c,
                batch_id="rev_crash_q",
                arxiv_id="2612.71001",
                version=1,
                request_id="req_crashed",
                analysis_profile="review_quick_en",
                now_ms=now_ms,
            )
            persist_attempt_outcome(
                c,
                [crash_aid],
                error_class="quota_exhausted",
                retry_at=now_ms + 300_000,
                now_ms=now_ms,
            )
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


def test_b34_finalizer_sqlite_busy_preserves_account_outcome_and_replays_429(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B34: If finalize_account_error fails after persist_attempt_outcome, HTTP 503 preserves unconsumed account outcome and next request replays 429 with 0 launches."""
    import threading
    from deploy.api import server as api_server
    from storage.locks import is_lock_held

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.74001", versions=[(1, "P74_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.74002", versions=[(1, "P74_2", "Abstract 2")])

    spawn_log = tmp_path / "b34_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b34",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900", "message": "Rate limit reached"}}}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    sched_calls: list[dict[str, bool]] = []

    def _spy_sched(**_kw):
        sched_calls.append(
            {
                "publish_held": is_lock_held("publish"),
                "account_held": is_lock_held("codex-account"),
            }
        )
        return None

    monkeypatch.setattr(api_server, "schedule_consumer_from_state", _spy_sched)

    orig_finalize = api_server.finalize_account_error

    def _fail_finalize(*_a, **_kw):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(api_server, "finalize_account_error", _fail_finalize)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code1, res1 = _http_req(port, "POST", "/api/review", {"id": "2612.74001", "mode": "quick", "lang": "en"})
        assert code1 == 429 and res1["error"] == "rate_limited" and int(res1["retry_at"]) > 0
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
        assert sched_calls == [{"publish_held": False, "account_held": False}]

        c = store.conn()
        try:
            att = c.execute(
                "SELECT attempt_id, outcome, error_class, retry_at, consumed_at, run_id FROM llm_attempts WHERE arxiv_id='2612.74001'"
            ).fetchone()
            assert att["outcome"] == "rate_limited"
            assert att["error_class"] == "rate_limited"
            assert att["retry_at"] is not None
            assert att["consumed_at"] is None
            saved_retry_at = int(att["retry_at"])
            assert int(res1["retry_at"]) == saved_retry_at
            st = c.execute("SELECT rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
            assert st["rate_limit_until"] is None and st["next_run_at"] is None
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0

            # Direct store-level fence also refuses to overwrite an unconsumed account outcome
            c.execute("BEGIN IMMEDIATE")
            c.execute(
                "INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at) VALUES ('default', '2612.74001', 'quick', 'en', ?, ?, ?)",
                (str(att["run_id"]), int(time.time() * 1000), int(time.time() * 1000) + 60_000),
            )
            c.execute("COMMIT")
            fence_res = store.complete_review_attempt(
                user="default",
                pid="2612.74001",
                mode="quick",
                lang="en",
                request_id=str(att["run_id"]),
                attempt_id=int(att["attempt_id"]),
                outcome="review_failed",
                error_class="store_busy",
            )
            assert fence_res == "account_outcome_preserved"
            att_after = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (int(att["attempt_id"]),)).fetchone()
            assert att_after["outcome"] == "rate_limited" and att_after["consumed_at"] is None
        finally:
            c.close()

        # Restore finalize_account_error; next eligible request recovers original deadline, returns 429, 0 spawns, schedules outside locks
        monkeypatch.setattr(api_server, "finalize_account_error", orig_finalize)
        code2, res2 = _http_req(port, "POST", "/api/review", {"id": "2612.74002", "mode": "quick", "lang": "en"})
        assert code2 == 429
        assert res2["error"] == "rate_limited"
        assert res2["retry_at"] == saved_retry_at
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
        assert sched_calls == [{"publish_held": False, "account_held": False}, {"publish_held": False, "account_held": False}]
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b35_review_deferred_cleanup_replay_and_expired_replacement(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B35: Blocked publish/SQLite completion or release persists confined recovery record replayed before next conflict check, and expired replacement closes old open attempt."""
    import threading
    from consumer.queue import record_review_attempt
    from deploy.api import server as api_server
    from storage.locks import file_lock, list_confined_files

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.75001", versions=[(1, "P75_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.75002", versions=[(1, "P75_2", "Abstract 2")])
    _seed_sqlite_paper_versions("2612.75003", versions=[(1, "P75_3", "Abstract 3")])

    mode_file = tmp_path / "b35_mode.txt"
    mode_file.write_text("ok", encoding="utf-8")
    spawn_log = tmp_path / "b35_spawns.txt"
    valid_review_out = (
        "@@VENUE_INDEX@@\n0\n@@SUMMARY@@\nGreat paper.\n@@STRENGTHS@@\n- A\n"
        "@@WEAKNESSES@@\n- B\n@@DETAILED@@\n- C\n@@QUESTIONS@@\n- D\n"
        "@@RATING@@\n8\n@@RECOMMEND@@\naccept\n@@CONFIDENCE@@\n4\n"
    )
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b35",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
out_path = sys.argv[sys.argv.index("-o") + 1]
if m == "ok":
    Path(out_path).write_text({valid_review_out!r}, encoding="utf-8")
elif m == "bad_parse":
    Path(out_path).write_text("NO MARKERS", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)
    monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.15)
    monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.05)

    # Intercept parse_review_response to acquire real publish.lock in another thread right before Stage 4!
    orig_parse = api_server.parse_review_response
    pub_holder_lock: dict[str, threading.Event] = {}

    def _acquire_pub_during_parse(*a, **kw):
        if "ready" in pub_holder_lock:
            pub_holder_lock["go"].set()
            assert pub_holder_lock["held"].wait(timeout=5.0)
        return orig_parse(*a, **kw)

    monkeypatch.setattr(api_server, "parse_review_response", _acquire_pub_during_parse)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # 1. Blocked publish.lock after CLI success -> 503 + deferred cleanup; retry sees 200 cached with 0 spawns!
        go_ev = threading.Event()
        held_ev = threading.Event()
        rel_ev = threading.Event()
        pub_holder_lock.update({"go": go_ev, "held": held_ev, "ready": go_ev})

        def _hold_pub():
            assert go_ev.wait(timeout=5.0)
            with file_lock("publish", store_dir=isolated_env["store_dir"]):
                held_ev.set()
                rel_ev.wait(timeout=5.0)

        t_pub = threading.Thread(target=_hold_pub, daemon=True)
        t_pub.start()
        code1, res1 = _http_req(port, "POST", "/api/review", {"id": "2612.75001", "mode": "quick", "lang": "en"})
        rel_ev.set()
        t_pub.join(timeout=5.0)
        pub_holder_lock.clear()

        assert code1 == 503 and res1["error"] == "store_busy"
        pending_files = list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json")
        assert len(pending_files) == 1

        code1_retry, res1_retry = _http_req(port, "POST", "/api/review", {"id": "2612.75001", "mode": "quick", "lang": "en"})
        assert code1_retry == 200 and res1_retry["cached"] is True
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
        assert list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json") == []
        c = store.conn()
        try:
            att1 = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE arxiv_id='2612.75001'").fetchone()
            assert att1["outcome"] == "success" and att1["consumed_at"] is not None
        finally:
            c.close()

        # 2. Blocked SQLite completion after parse failure AND after pre-call codex_busy -> immediate retry eligible!
        mode_file.write_text("bad_parse", encoding="utf-8")
        orig_complete = api_server.store.complete_review_attempt

        def _busy_complete(**_kw):
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(api_server.store, "complete_review_attempt", _busy_complete)
        code2, _ = _http_req(port, "POST", "/api/review", {"id": "2612.75002", "mode": "quick", "lang": "en"})
        assert code2 == 502  # parse error still reported; cleanup record persisted
        assert len(list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json")) == 1

        monkeypatch.setattr(api_server.store, "complete_review_attempt", orig_complete)
        mode_file.write_text("ok", encoding="utf-8")
        code2_retry, res2_retry = _http_req(port, "POST", "/api/review", {"id": "2612.75002", "mode": "quick", "lang": "en"})
        assert code2_retry == 200 and res2_retry["cached"] is False

        # Pre-call rejection (codex_busy) with blocked release_review_inflight -> immediate retry works after release
        orig_release = api_server.store.release_review_inflight
        monkeypatch.setattr(api_server.store, "release_review_inflight", lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")))
        with file_lock("codex-account", store_dir=isolated_env["store_dir"]):
            monkeypatch.setattr(api_server, "STAGE2_LOCK_CAP_SECONDS", 0.05)
            code3_busy, r3_busy = _http_req(port, "POST", "/api/review", {"id": "2612.75003", "mode": "quick", "lang": "en"})
            assert code3_busy == 409 and r3_busy["error"] == "codex_busy"
        monkeypatch.setattr(api_server.store, "release_review_inflight", orig_release)
        code3_ok, res3_ok = _http_req(port, "POST", "/api/review", {"id": "2612.75003", "mode": "quick", "lang": "en"})
        assert code3_ok == 200 and res3_ok["cached"] is False

        # 3. Late cleanup record leaves newer replacement reservation intact, and expired replacement closes old open attempt
        c = store.conn()
        try:
            old_ts = int(time.time() * 1000) - 60_000
            old_att = record_review_attempt(
                c, batch_id="b_old_exp", arxiv_id="2612.75001", version=1, request_id="req_old_exp", now_ms=old_ts
            )
            c.execute("BEGIN IMMEDIATE")
            c.execute(
                "INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at) VALUES ('alice', '2612.75001', 'deep', 'en', 'req_old_exp', ?, ?)",
                (old_ts, old_ts + 1000),
            )
            c.execute("COMMIT")
        finally:
            c.close()

        st_res, _, new_req_id = store.reserve_review_inflight("alice", "2612.75001", "deep", "en")
        assert st_res == "reserved" and new_req_id and new_req_id != "req_old_exp"

        c = store.conn()
        try:
            old_row = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (old_att,)).fetchone()
            assert old_row["outcome"] == "expired_review_inflight" and old_row["consumed_at"] is not None
        finally:
            c.close()

        # Persist late cleanup for a stale replaced request -> drain leaves new_req_id intact!
        stale_att = None
        c = store.conn()
        try:
            stale_att = record_review_attempt(
                c, batch_id="b_stale_cleanup", arxiv_id="2612.75001", version=1, request_id="req_older_than_new", now_ms=old_ts
            )
        finally:
            c.close()
        store.persist_pending_review_cleanup(
            kind="complete",
            request_id="req_older_than_new",
            user="alice",
            pid="2612.75001",
            mode="deep",
            lang="en",
            attempt_id=stale_att,
            outcome="review_failed",
            error_class="store_busy",
            store_dir=str(isolated_env["store_dir"]),
        )
        c = store.conn()
        try:
            with file_lock("publish", store_dir=isolated_env["store_dir"]):
                assert store.drain_pending_review_cleanups_locked(c, store_dir=str(isolated_env["store_dir"])) == 1
            kept = c.execute(
                "SELECT request_id FROM review_inflight WHERE user='alice' AND arxiv_id='2612.75001' AND mode='deep' AND lang='en'"
            ).fetchone()
            assert kept is not None and kept["request_id"] == new_req_id
            st_att = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (stale_att,)).fetchone()
            assert st_att["outcome"] == "discarded_stale_request" and st_att["consumed_at"] is not None
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b36_review_aggregate_stage_budgets_and_ttl_floor(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: Stage 1/2/4/5 aggregate monotonic budgets bound lock + cumulative SQLite + teardown waits, and TTL covers live window."""
    import threading
    from consumer.scheduler import reconcile_consumer_schedule
    from deploy.api import server as api_server
    from storage.locks import file_lock

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.76001", versions=[(1, "P76_1", "Abstract 1")])

    # Default TTL = 2130s; small override clamps up to cover live request window (>= 1845s at default caps)
    assert api_server.get_review_budgets()["inflight_ttl_seconds"] == 2130
    monkeypatch.setenv("REVIEW_INFLIGHT_TTL_SECONDS", "1832")
    assert api_server.get_review_budgets()["inflight_ttl_seconds"] >= 1845
    monkeypatch.delenv("REVIEW_INFLIGHT_TTL_SECONDS", raising=False)

    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b36",
        """
import json, sys, time
print(json.dumps({"type": "turn.failed", "error": {"status": 429, "retry_after": "900"}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    # Scheduler SQLite I/O deadline crossing: lock wait uses 0.12s of 0.15s deadline ->
    # scheduler clamps PRAGMA busy_timeout to remaining budget (< 50ms, NOT fixed 3000ms) and stops if DB I/O crosses deadline.
    observed_sched_busy: list[int] = []
    import consumer.scheduler as sched_mod

    orig_sched_db_conn = sched_mod.db_conn

    def _spy_sched_db_conn(*a, **kw):
        dl = kw.get("deadline_mono")
        if dl is not None:
            time.sleep(max(0.0, (dl - time.monotonic()) + 0.01))
        conn_obj = orig_sched_db_conn(*a, **kw)
        observed_sched_busy.append(int(conn_obj.execute("PRAGMA busy_timeout").fetchone()[0]))
        return conn_obj

    monkeypatch.setattr(sched_mod, "db_conn", _spy_sched_db_conn)
    t0_sched = time.monotonic()
    res_sched = reconcile_consumer_schedule(
        db_path=isolated_env["db_path"],
        store_dir=isolated_env["store_dir"],
        deadline_mono=t0_sched + 0.15,
    )
    elapsed_sched = time.monotonic() - t0_sched
    assert not res_sched.ok and res_sched.action == "error"
    assert elapsed_sched < 0.5
    monkeypatch.setattr(sched_mod, "db_conn", orig_sched_db_conn)

    # Also verify non-expired deadline clamps PRAGMA busy_timeout to remaining deadline (< 3000ms)
    observed_sched_busy.clear()
    with monkeypatch.context() as m2:
        def _capture_busy(*a, **kw):
            conn_obj = orig_sched_db_conn(*a, **kw)
            observed_sched_busy.append(int(conn_obj.execute("PRAGMA busy_timeout").fetchone()[0]))
            return conn_obj

        m2.setattr(sched_mod, "db_conn", _capture_busy)
        t0_s2 = time.monotonic()
        res_ok_s = reconcile_consumer_schedule(
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
            deadline_mono=t0_s2 + 0.25,
        )
        assert res_ok_s.ok
        assert observed_sched_busy and 1 <= observed_sched_busy[0] <= 250

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # Cumulative Stage 1 hold: publish.lock held 0.14s + SQLite writer held 0.30s under 0.24s Stage 1 budget
        monkeypatch.setattr(api_server, "STAGE1_BUDGET_SECONDS", 0.24)
        monkeypatch.setattr(api_server, "STAGE1_LOCK_CAP_SECONDS", 0.24)
        monkeypatch.setattr(api_server, "STAGE1_SQLITE_CAP_MS", 5000)

        sql_ready = threading.Event()
        sql_rel = threading.Event()

        def _hold_sql_writer():
            cw = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                cw.execute("BEGIN IMMEDIATE")
                sql_ready.set()
                sql_rel.wait(timeout=2.0)
                cw.execute("ROLLBACK")
            finally:
                cw.close()

        ts_sql = threading.Thread(target=_hold_sql_writer, daemon=True)
        ts_sql.start()
        assert sql_ready.wait(timeout=2.0)

        with file_lock("publish", store_dir=isolated_env["store_dir"]):
            t_req = time.monotonic()

            def _post_thread():
                return _http_req(port, "POST", "/api/review", {"id": "2612.76001", "mode": "quick", "lang": "en"})

            out_box: list[tuple[int, dict]] = []
            req_t = threading.Thread(target=lambda: out_box.append(_post_thread()), daemon=True)
            req_t.start()
            time.sleep(0.14)
        # publish.lock released at ~0.14s; SQLite writer stays locked; request must fail within ~0.24s (< 0.36s total)!
        req_t.join(timeout=2.0)
        elapsed_s1 = time.monotonic() - t_req
        sql_rel.set()
        ts_sql.join(timeout=2.0)
        assert out_box and out_box[0][0] == 409 and out_box[0][1]["error"] == "store_busy"
        assert elapsed_s1 < 0.36

        # Restore Stage 1 defaults and verify Stage 2 cumulative hold (codex-account.lock + SQLite writer <= 0.45s)
        monkeypatch.setattr(api_server, "STAGE1_BUDGET_SECONDS", 5.0)
        monkeypatch.setattr(api_server, "STAGE1_LOCK_CAP_SECONDS", 2.0)
        monkeypatch.setattr(api_server, "STAGE2_SQLITE_CAP_MS", 5000)
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.10)
        monkeypatch.setattr(api_server, "get_review_budgets", lambda: {"llm_timeout": 1, "lock_wait_seconds": 0.25, "inflight_ttl_seconds": 120})

        sql2_ready = threading.Event()
        sql2_rel = threading.Event()

        def _hold_sql2():
            cw = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                cw.execute("BEGIN IMMEDIATE")
                sql2_ready.set()
                sql2_rel.wait(timeout=2.0)
                cw.execute("ROLLBACK")
            finally:
                cw.close()

        ts_sql2: threading.Thread | None = None
        out_s2: list[tuple[int, dict]] = []
        with file_lock("codex-account", store_dir=isolated_env["store_dir"]):
            t_s2_req = threading.Thread(
                target=lambda: out_s2.append(_http_req(port, "POST", "/api/review", {"id": "2612.76001", "mode": "quick", "lang": "en"})),
                daemon=True,
            )
            t_s2_req.start()
            # Wait until Stage 1 finishes reserving review_inflight (request is now blocked on codex-account.lock)
            c_poll = store.conn()
            try:
                poll_dl = time.monotonic() + 2.0
                while time.monotonic() < poll_dl:
                    if c_poll.execute("SELECT COUNT(*) FROM review_inflight WHERE arxiv_id='2612.76001'").fetchone()[0] == 1:
                        break
                    time.sleep(0.005)
            finally:
                c_poll.close()
            t_req2 = time.monotonic()
            ts_sql2 = threading.Thread(target=_hold_sql2, daemon=True)
            ts_sql2.start()
            assert sql2_ready.wait(timeout=2.0)
            time.sleep(0.12)
        t_s2_req.join(timeout=2.0)
        elapsed_s2 = time.monotonic() - t_req2
        sql2_rel.set()
        if ts_sql2 is not None:
            ts_sql2.join(timeout=2.0)
        assert out_s2 and out_s2[0][0] == 503 and out_s2[0][1]["error"] == "store_busy"
        assert elapsed_s2 < 0.45

        # Timed-out child reaping: child ignores SIGTERM briefly, killed by process-group reaper -> 504 timeout bounded
        _seed_sqlite_paper_versions("2612.76002", versions=[(1, "P76_2", "Abstract 2")])
        cli_slow, ch_slow = _write_fake_review_cli(
            tmp_path,
            "rev_b36_timeout",
            """
import signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
time.sleep(30)
""",
        )
        monkeypatch.setenv("CODEX_CLI_PATH", str(cli_slow))
        monkeypatch.setenv("CODEX_HOME", str(ch_slow))
        monkeypatch.setattr(api_server, "get_review_budgets", lambda: {"llm_timeout": 1, "lock_wait_seconds": 2.0, "inflight_ttl_seconds": 120})
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 1.0)
        t_to = time.monotonic()
        c_to, r_to = _http_req(port, "POST", "/api/review", {"id": "2612.76002", "mode": "quick", "lang": "en"})
        el_to = time.monotonic() - t_to
        assert c_to == 504 and r_to["error"] == "timeout"
        assert 0.9 <= el_to < 3.0
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b37_review_connectivity_observation_resets_streak_and_cleans_seq_meta(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B37: Review resets shared pre_send streak and cleans batch_call_seq:* even if archival or parse/completion fails."""
    import threading
    from deploy.api import server as api_server
    from storage.locks import file_lock

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.77001", versions=[(1, "P77_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.77002", versions=[(1, "P77_2", "Abstract 2")])

    # Seed streak = 2 (as if 2 prior pre-send errors occurred)
    c = store.conn()
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            "INSERT INTO schema_meta (key, value) VALUES ('consumer_pre_send_streak', '2') "
            "ON CONFLICT(key) DO UPDATE SET value='2'"
        )
        c.execute("COMMIT")
    finally:
        c.close()

    # Corrupt llm_responses root into a regular file so archival fails cleanly (B22), AND return bad parse output
    (isolated_env["store_dir"] / "llm_responses").write_text("file-blocks-archive", encoding="utf-8")
    mode_file = tmp_path / "b37_mode.txt"
    mode_file.write_text("bad_parse", encoding="utf-8")
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b37",
        f"""
import json, sys
from pathlib import Path
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
out_path = sys.argv[sys.argv.index("-o") + 1]
if m == "bad_parse":
    Path(out_path).write_text("UNPARSED TEXT", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
elif m == "presend":
    print(json.dumps({{"type": "turn.failed", "error": {{"pre_send": True, "message": "connection refused"}}}}))
    sys.exit(1)
""",
    )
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
        t_call = time.time()
        code1, res1 = _http_req(port, "POST", "/api/review", {"id": "2612.77001", "mode": "quick", "lang": "en"})
        assert code1 == 502 and res1["error"] == "review_parse_error"

        c = store.conn()
        try:
            streak_val = c.execute(
                "SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'"
            ).fetchone()[0]
            assert streak_val == "0"
            leftover_seqs = c.execute(
                "SELECT key FROM schema_meta WHERE key LIKE 'batch_call_seq:%'"
            ).fetchall()
            assert leftover_seqs == []
        finally:
            c.close()

        # Next pre-send error must use first-tier +60s delay (NOT 240s from stale streak=2)!
        mode_file.write_text("presend", encoding="utf-8")
        code2, res2 = _http_req(port, "POST", "/api/review", {"id": "2612.77002", "mode": "quick", "lang": "en"})
        assert code2 == 503 and res2["error"] == "network_pre_send"
        delay_s = (int(res2["retry_at"]) / 1000.0) - t_call
        assert 45.0 <= delay_s <= 75.0
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b38_cached_orphan_review_returns_404_with_zero_attempts(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B38: Migrated orphan reviews (missing latest SQLite paper) return HTTP 404 with 0 new attempts/reservations."""
    import threading
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.78002", versions=[(1, "Live Paper", "Abstract Live")])

    sample_rev = {
        "venue": "NeurIPS",
        "model": "gpt-6-luna:max",
        "title": "Orphan or Live",
        "elapsed": 1.0,
        "sections": {"summary": "S", "rating": 7, "recommend": "minor", "confidence": 3},
    }
    store.review_put("alice", "2612.78001", "quick", "en", sample_rev)  # Orphan: NO papers row
    store.review_put("alice", "2612.78002", "quick", "en", sample_rev)  # Live paper cache

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        c_orp, r_orp = _http_req(port, "POST", "/api/review", {"id": "2612.78001v2", "mode": "quick", "lang": "en"})
        assert c_orp == 404 and r_orp["error"] == "paper_not_found"

        c_hit, r_hit = _http_req(port, "POST", "/api/review", {"id": "2612.78002v2", "mode": "quick", "lang": "en"})
        assert c_hit == 200 and r_hit["cached"] is True

        c = store.conn()
        try:
            assert c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0
            assert store.review_get("alice", "2612.78001", "quick", "en") is not None
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b39_numeric_bind_validation_and_startup_binding(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """B39: REVIEW_BIND requires explicit numeric non-unspecified IP and binds the validated address."""
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()

    for bad in ("", "0", "0x0", "localhost", "0.0.0.0", "::", "[::]", "0:0:0:0:0:0:0:0", "::ffff:0.0.0.0"):
        with pytest.raises(ValueError):
            api_server.validate_review_bind(bad)

    assert api_server.validate_review_bind("127.0.0.1") == "127.0.0.1"
    assert api_server.validate_review_bind("::1") == "::1"
    assert api_server.validate_review_bind("172.18.0.1") == "172.18.0.1"

    srv = api_server.create_http_server("127.0.0.1", 0)
    try:
        assert srv.server_address[0] == "127.0.0.1"
    finally:
        srv.server_close()


def test_b35_post_commit_unlink_attempt_mismatch_malformed_and_keyed_replay(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B35: Post-COMMIT unlink errors never strand reservations, mismatched attempts refuse mutation, malformed records skip safely, and unrelated cleanups stay out of hot-path replay."""
    import threading
    from consumer.queue import record_review_attempt
    from deploy.api import server as api_server
    from storage.locks import file_lock, is_lock_held, list_confined_files, write_confined_file

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.75101", versions=[(1, "Paper A", "Abstract A")])
    _seed_sqlite_paper_versions("2612.75102", versions=[(1, "Paper B", "Abstract B")])

    sample_rev = {
        "venue": "NeurIPS",
        "model": "gpt-6-luna:max",
        "title": "Paper A",
        "elapsed": 1.0,
        "sections": {"summary": "Good", "rating": 8, "recommend": "accept", "confidence": 4},
    }
    now_ms = int(time.time() * 1000)

    # 1. Cleanup carrying request_A + attempt_B refuses mutating B or B's reservation!
    c = store.conn()
    try:
        att_a = record_review_attempt(c, batch_id="b_a_mis", arxiv_id="2612.75101", version=1, request_id="req_A", now_ms=now_ms)
        att_b = record_review_attempt(c, batch_id="b_b_mis", arxiv_id="2612.75102", version=1, request_id="req_B", now_ms=now_ms)
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            "INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at) VALUES ('alice', '2612.75102', 'quick', 'en', 'req_B', ?, ?)",
            (now_ms, now_ms + 300_000),
        )
        c.execute("COMMIT")
    finally:
        c.close()

    res_mis = store.complete_review_attempt(
        user="alice",
        pid="2612.75101",
        mode="quick",
        lang="en",
        request_id="req_A",
        attempt_id=att_b,
        result=sample_rev,
        outcome="success",
    )
    assert res_mis == "attempt_mismatch"
    c = store.conn()
    try:
        rb = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (att_b,)).fetchone()
        assert rb["outcome"] is None and rb["consumed_at"] is None
        assert c.execute("SELECT request_id FROM review_inflight WHERE arxiv_id='2612.75102'").fetchone()[0] == "req_B"
        c.execute("BEGIN IMMEDIATE")
        c.execute("DELETE FROM review_inflight")
        c.execute("UPDATE llm_attempts SET outcome='done', consumed_at=?", (now_ms,))
        c.execute("COMMIT")
    finally:
        c.close()

    # 2. Malformed & non-matching cleanup records are left untouched/safely skipped by Paper B reservation
    write_confined_file(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, "001_bad.json", b"{not-json")
    write_confined_file(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, "002_shape.json", b'["list"]')
    att_a2 = None
    c = store.conn()
    try:
        att_a2 = record_review_attempt(c, batch_id="b_a_deferred", arxiv_id="2612.75101", version=1, request_id="req_a2", now_ms=now_ms)
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            "INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at) VALUES ('alice', '2612.75101', 'quick', 'en', 'req_a2', ?, ?)",
            (now_ms, now_ms + 300_000),
        )
        c.execute("COMMIT")
    finally:
        c.close()

    a_fname = store.persist_pending_review_cleanup(
        kind="complete",
        request_id="req_a2",
        user="alice",
        pid="2612.75101",
        mode="quick",
        lang="en",
        attempt_id=att_a2,
        result=sample_rev,
        outcome="success",
        store_dir=str(isolated_env["store_dir"]),
    )
    # Reserving Paper B succeeds cleanly and does NOT consume Paper A's unrelated cleanup file!
    st_b, _, req_b_new = store.reserve_review_inflight("alice", "2612.75102", "quick", "en")
    assert st_b == "reserved" and req_b_new is not None
    files_after_b = set(list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json"))
    assert a_fname in files_after_b
    store.release_review_inflight(req_b_new)

    # 3. Post-COMMIT PermissionError during Paper A unlink STILL returns committed 'cached' over HTTP without stranding anything!
    valid_cli_out = (
        "@@VENUE_INDEX@@\n0\n@@SUMMARY@@\nReview B.\n@@STRENGTHS@@\n- A\n"
        "@@WEAKNESSES@@\n- B\n@@DETAILED@@\n- C\n@@QUESTIONS@@\n- D\n"
        "@@RATING@@\n7\n@@RECOMMEND@@\nminor\n@@CONFIDENCE@@\n4\n"
    )
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b35_perm",
        f"""
import json, sys
from pathlib import Path
out_path = sys.argv[sys.argv.index("-o") + 1]
Path(out_path).write_text({valid_cli_out!r}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    orig_unlink = store.unlink_confined_file
    monkeypatch.setattr(store, "unlink_confined_file", lambda *_a, **_kw: (_ for _ in ()).throw(PermissionError("denied")))

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code_a, res_a = _http_req(port, "POST", "/api/review", {"id": "2612.75101", "mode": "quick", "lang": "en"})
        assert code_a == 200 and res_a["cached"] is True
        # Remove PermissionError; next retry on Paper A cleans up idempotently and returns 200 cached!
        monkeypatch.setattr(store, "unlink_confined_file", orig_unlink)
        code_a2, res_a2 = _http_req(port, "POST", "/api/review", {"id": "2612.75101", "mode": "quick", "lang": "en"})
        assert code_a2 == 200 and res_a2["cached"] is True
        files_after_a: set[str] = set()
        for _ in range(50):
            files_after_a = set(list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json"))
            if a_fname not in files_after_a:
                break
            time.sleep(0.01)
        assert a_fname not in files_after_a

        # Test replay COMMIT failure: write_tx fails on commit inside reserve -> Paper B stays unconsumed and retries cleanly!
        b_fname = store.persist_pending_review_cleanup(
            kind="release",
            request_id="req_b_fail_commit",
            user="alice",
            pid="2612.75102",
            mode="quick",
            lang="en",
            store_dir=str(isolated_env["store_dir"]),
        )
        orig_wtx = store.write_tx

        from contextlib import contextmanager

        @contextmanager
        def _fail_commit_once(conn_arg, **kw):
            with orig_wtx(conn_arg, **kw):
                yield conn_arg
                raise sqlite3.OperationalError("commit failed")

        monkeypatch.setattr(store, "write_tx", _fail_commit_once)
        with pytest.raises(sqlite3.OperationalError):
            store.reserve_review_inflight("alice", "2612.75102", "quick", "en")
        assert b_fname in list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json")
        monkeypatch.setattr(store, "write_tx", orig_wtx)

        # Full drain drains remaining valid cleanup without crashing on malformed ones
        c = store.conn()
        try:
            with file_lock("publish", store_dir=isolated_env["store_dir"]):
                drained = store.drain_pending_review_cleanups_locked(c, store_dir=str(isolated_env["store_dir"]))
            assert drained == 1
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b36_delayed_env_prep_single_reap_and_no_exit_db_stall(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: Delayed driver env prep aborts before spawn, timed-out child reaps once inside Stage 4, and 429 writer contention skips session-exit SQLite writes."""
    import threading
    import ai.llm as lmod
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.76201", versions=[(1, "P76_201", "Abstract")])
    _seed_sqlite_paper_versions("2612.76202", versions=[(1, "P76_202", "Abstract")])

    spawn_log = tmp_path / "b36_edge_spawns.txt"
    mode_file = tmp_path / "b36_edge_mode.txt"
    mode_file.write_text("hang", encoding="utf-8")
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b36_edge",
        f"""
import json, signal, sys, time
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if m == "hang":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    time.sleep(20)
else:
    print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900"}}}}))
    sys.exit(1)
""",
    )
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
        # 1. Delayed _build_explicit_codex_env (200ms) with 120ms Stage 2 cap -> 0 spawns, 409 codex_busy
        orig_build_env = lmod._build_explicit_codex_env

        def _slow_env(cfg_arg):
            time.sleep(0.20)
            return orig_build_env(cfg_arg)

        monkeypatch.setattr(lmod, "_build_explicit_codex_env", _slow_env)
        monkeypatch.setattr(api_server, "get_review_budgets", lambda: {"llm_timeout": 1, "lock_wait_seconds": 0.12, "inflight_ttl_seconds": 120})
        code_pre, res_pre = _http_req(port, "POST", "/api/review", {"id": "2612.76201", "mode": "quick", "lang": "en"})
        assert code_pre == 409 and res_pre["error"] == "codex_busy"
        assert not spawn_log.exists()
        monkeypatch.setattr(lmod, "_build_explicit_codex_env", orig_build_env)

        # 2. Timeout reap called ONCE under shared deadline (even with delayed wait)
        reap_calls = {"n": 0}
        orig_term = lmod.terminate_process_group

        def _spy_term(proc_arg, **kw):
            reap_calls["n"] += 1
            return orig_term(proc_arg, **kw)

        monkeypatch.setattr(lmod, "terminate_process_group", _spy_term)
        monkeypatch.setattr(api_server, "get_review_budgets", lambda: {"llm_timeout": 1, "lock_wait_seconds": 2.0, "inflight_ttl_seconds": 120})
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.5)
        c_to, r_to = _http_req(port, "POST", "/api/review", {"id": "2612.76201", "mode": "quick", "lang": "en"})
        assert c_to == 504 and r_to["error"] == "timeout"
        assert reap_calls["n"] == 1
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1

        # 3. 120ms post-call budget + real SQLite writer held at driver return finishes near ~120ms (<280ms) with NO exit DB write!
        mode_file.write_text("429", encoding="utf-8")
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.12)
        monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.12)
        start_w3 = threading.Event()
        ack_w3 = threading.Event()
        rel_w3 = threading.Event()

        def _hold_w3_thread():
            wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                assert start_w3.wait(timeout=5.0)
                wc.execute("BEGIN IMMEDIATE")
                ack_w3.set()
                rel_w3.wait(timeout=5.0)
                wc.execute("ROLLBACK")
            finally:
                wc.close()

        tw3 = threading.Thread(target=_hold_w3_thread, daemon=True)
        tw3.start()
        orig_resolve_disp = api_server.resolve_account_error_disposition
        post_call_t0 = {"t": 0.0}

        def _hold_after_driver(*a, **kw):
            post_call_t0["t"] = time.monotonic()
            start_w3.set()
            assert ack_w3.wait(timeout=5.0)
            return orig_resolve_disp(*a, **kw)

        monkeypatch.setattr(api_server, "resolve_account_error_disposition", _hold_after_driver)
        t_429 = time.monotonic()
        c_429, r_429 = _http_req(port, "POST", "/api/review", {"id": "2612.76201", "mode": "quick", "lang": "en"})
        end_429 = time.monotonic()
        el_429 = end_429 - t_429
        stage4_el = end_429 - post_call_t0["t"]
        rel_w3.set()
        tw3.join(timeout=5.0)
        monkeypatch.setattr(api_server, "resolve_account_error_disposition", orig_resolve_disp)
        assert c_429 == 429 and r_429["error"] == "rate_limited"
        assert stage4_el < 0.22
        assert el_429 < 0.45

        # Next request replays committed durable 429 with 0 new spawns!
        c_rep, r_rep = _http_req(port, "POST", "/api/review", {"id": "2612.76202", "mode": "quick", "lang": "en"})
        assert c_rep == 429 and r_rep["error"] == "rate_limited"
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b37_connectivity_replay_after_writer_contention_on_success_and_error(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B37: Real SQLite writer at driver return preserves valid Review 200 and non-account CodexError 502 while resetting streak and cleaning sequence metadata via durable intake."""
    import threading
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.77101", versions=[(1, "P77_101", "Abstract")])
    _seed_sqlite_paper_versions("2612.77102", versions=[(1, "P77_102", "Abstract")])
    _seed_sqlite_paper_versions("2612.77103", versions=[(1, "P77_103", "Abstract")])

    valid_cli_out = (
        "@@VENUE_INDEX@@\n0\n@@SUMMARY@@\nClean review.\n@@STRENGTHS@@\n- A\n"
        "@@WEAKNESSES@@\n- B\n@@DETAILED@@\n- C\n@@QUESTIONS@@\n- D\n"
        "@@RATING@@\n8\n@@RECOMMEND@@\naccept\n@@CONFIDENCE@@\n4\n"
    )
    mode_file = tmp_path / "b37_w_mode.txt"
    mode_file.write_text("ok", encoding="utf-8")
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b37_w",
        f"""
import json, sys
from pathlib import Path
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
out_path = sys.argv[sys.argv.index("-o") + 1]
if m == "ok":
    Path(out_path).write_text({valid_cli_out!r}, encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
elif m == "sse_err":
    print(json.dumps({{"type": "turn.failed", "error": {{"status": 500, "message": "stream disconnected before completion"}}}}))
    sys.exit(1)
elif m == "presend":
    print(json.dumps({{"type": "turn.failed", "error": {{"pre_send": True, "message": "connection refused"}}}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)
    monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.20)
    monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.15)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        def _set_streak(val: int) -> None:
            cs = store.conn()
            try:
                cs.execute("BEGIN IMMEDIATE")
                cs.execute(
                    "INSERT INTO schema_meta (key, value) VALUES ('consumer_pre_send_streak', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(val),),
                )
                cs.execute("COMMIT")
            finally:
                cs.close()

        # Case 1: Valid Review response + real SQLite writer held during Stage 4 connectivity write -> HTTP 200 (after replay!),
        # AND next pre-send gets +60s tier 1 delay with batch_call_seq:* removed!
        _set_streak(2)
        orig_rec_conn = api_server.record_account_connectivity_observation
        start_c1 = threading.Event()
        ack_c1 = threading.Event()

        def _hold_w_c1():
            wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                assert start_c1.wait(timeout=5.0)
                wc.execute("BEGIN IMMEDIATE")
                ack_c1.set()
                time.sleep(0.24)
                wc.execute("ROLLBACK")
            finally:
                wc.close()

        def _contended_conn(*a, **kw):
            start_c1.set()
            assert ack_c1.wait(timeout=5.0)
            return orig_rec_conn(*a, **kw)

        t_rel = threading.Thread(target=_hold_w_c1, daemon=True)
        t_rel.start()
        monkeypatch.setattr(api_server, "record_account_connectivity_observation", _contended_conn)
        monkeypatch.setattr(api_server, "STAGE2_SQLITE_CAP_MS", 80)
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 1.5)
        c1, r1 = _http_req(port, "POST", "/api/review", {"id": "2612.77101", "mode": "quick", "lang": "en"})
        t_rel.join(timeout=2.0)
        assert c1 == 200 and r1["cached"] is False
        monkeypatch.setattr(api_server, "record_account_connectivity_observation", orig_rec_conn)

        # Trigger next pre-send call -> session.__enter__ replays connectivity streak->0 & cleans sequence meta BEFORE pre-send!
        mode_file.write_text("presend", encoding="utf-8")
        t_call = time.time()
        c2, r2 = _http_req(port, "POST", "/api/review", {"id": "2612.77102", "mode": "quick", "lang": "en"})
        assert c2 == 503 and r2["error"] == "network_pre_send"
        delay_s = (int(r2["retry_at"]) / 1000.0) - t_call
        assert 45.0 <= delay_s <= 75.0
        c = store.conn()
        try:
            assert c.execute("SELECT key FROM schema_meta WHERE key LIKE 'batch_call_seq:%'").fetchall() == []
            # Case 2: Non-account connectivity-proving CodexError (sse_err) under connectivity writer contention -> preserves 502 and resets streak!
            c.execute("BEGIN IMMEDIATE")
            c.execute("UPDATE consumer_state SET next_run_at=NULL, rate_limit_until=NULL WHERE id=1")
            c.execute("UPDATE schema_meta SET value='2' WHERE key='consumer_pre_send_streak'")
            c.execute("COMMIT")
        finally:
            c.close()

        mode_file.write_text("sse_err", encoding="utf-8")
        start_c2 = threading.Event()
        ack_c2 = threading.Event()

        def _hold_w_c2():
            wc2 = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                assert start_c2.wait(timeout=5.0)
                wc2.execute("BEGIN IMMEDIATE")
                ack_c2.set()
                time.sleep(0.24)
                wc2.execute("ROLLBACK")
            finally:
                wc2.close()

        def _contended_conn_2(*a, **kw):
            start_c2.set()
            assert ack_c2.wait(timeout=5.0)
            return orig_rec_conn(*a, **kw)

        t_rel2 = threading.Thread(target=_hold_w_c2, daemon=True)
        t_rel2.start()
        monkeypatch.setattr(api_server, "record_account_connectivity_observation", _contended_conn_2)
        c3, r3 = _http_req(port, "POST", "/api/review", {"id": "2612.77103", "mode": "quick", "lang": "en"})
        t_rel2.join(timeout=2.0)
        monkeypatch.setattr(api_server, "record_account_connectivity_observation", orig_rec_conn)
        assert c3 == 502 and r3["error"] == "network_post_send"

        mode_file.write_text("presend", encoding="utf-8")
        t_call2 = time.time()
        c4, r4 = _http_req(port, "POST", "/api/review", {"id": "2612.77103", "mode": "quick", "lang": "en"})
        assert c4 == 503 and r4["error"] == "network_pre_send"
        assert 45.0 <= ((int(r4["retry_at"]) / 1000.0) - t_call2) <= 75.0
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b40_typed_429_survives_first_journal_begin_and_commit_busy(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B40: Typed 429 survives SQLite BEGIN and COMMIT failure on first persist_attempt_outcome(), preserving exact deadline and replaying 429 with 0 launches."""
    import threading
    from deploy.api import server as api_server
    from storage.locks import is_lock_held

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.80001", versions=[(1, "P80_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.80002", versions=[(1, "P80_2", "Abstract 2")])
    _seed_sqlite_paper_versions("2612.80003", versions=[(1, "P80_3", "Abstract 3")])

    spawn_log = tmp_path / "b40_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b40",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900", "message": "Rate limit reached"}}}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    sched_calls: list[dict[str, bool]] = []
    monkeypatch.setattr(
        api_server,
        "schedule_consumer_from_state",
        lambda **_kw: sched_calls.append({"pub": is_lock_held("publish"), "acc": is_lock_held("codex-account")}),
    )

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # Case A: First persist_attempt_outcome fails on BEGIN IMMEDIATE via real SQLite writer lock
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.15)
        monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.15)
        start_a = threading.Event()
        ack_a = threading.Event()
        rel_a = threading.Event()

        def _hold_w_a():
            wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                assert start_a.wait(timeout=5.0)
                wc.execute("BEGIN IMMEDIATE")
                ack_a.set()
                rel_a.wait(timeout=5.0)
                wc.execute("ROLLBACK")
            finally:
                wc.close()

        tw_a = threading.Thread(target=_hold_w_a, daemon=True)
        tw_a.start()
        orig_persist = api_server.persist_attempt_outcome

        def _hold_on_persist(*a, **kw):
            start_a.set()
            assert ack_a.wait(timeout=5.0)
            return orig_persist(*a, **kw)

        monkeypatch.setattr(api_server, "persist_attempt_outcome", _hold_on_persist)
        t_start_a = time.time()
        c_a, r_a = _http_req(port, "POST", "/api/review", {"id": "2612.80001", "mode": "quick", "lang": "en"})
        rel_a.set()
        tw_a.join(timeout=5.0)
        monkeypatch.setattr(api_server, "persist_attempt_outcome", orig_persist)
        assert c_a == 429 and r_a["error"] == "rate_limited"
        assert 870.0 <= ((int(r_a["retry_at"]) / 1000.0) - t_start_a) <= 930.0
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1

        # Next request replays exact 429 deadline with 0 launches and reconciles outside locks!
        sched_calls.clear()
        c_a2, r_a2 = _http_req(port, "POST", "/api/review", {"id": "2612.80002", "mode": "quick", "lang": "en"})
        assert c_a2 == 429 and r_a2["error"] == "rate_limited"
        assert int(r_a2["retry_at"]) == int(r_a["retry_at"])
        c_chk_a = store.conn()
        try:
            assert int(c_chk_a.execute("SELECT rate_limit_until FROM consumer_state WHERE id=1").fetchone()[0]) == int(r_a["retry_at"])
        finally:
            c_chk_a.close()
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
        assert sched_calls == [{"pub": False, "acc": False}]

        # Reset cooldown cleanly and test Case B: COMMIT rejection inside persist_attempt_outcome
        c = store.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL, next_run_at=NULL WHERE id=1")
            c.execute("COMMIT")
        finally:
            c.close()

        from contextlib import contextmanager
        import consumer.queue as qmod
        orig_q_wtx = qmod.write_tx

        def _fail_commit_in_persist(*a, **kw):
            @contextmanager
            def _cm(conn_arg, **wkw):
                with orig_q_wtx(conn_arg, **wkw):
                    yield conn_arg
                    raise sqlite3.OperationalError("commit failed")

            old_wtx = qmod.write_tx
            qmod.write_tx = _cm
            try:
                return orig_persist(*a, **kw)
            finally:
                qmod.write_tx = old_wtx

        monkeypatch.setattr(api_server, "persist_attempt_outcome", _fail_commit_in_persist)
        t_start_b = time.time()
        c_b, r_b = _http_req(port, "POST", "/api/review", {"id": "2612.80002", "mode": "quick", "lang": "en"})
        monkeypatch.setattr(api_server, "persist_attempt_outcome", orig_persist)
        assert c_b == 429 and r_b["error"] == "rate_limited"
        assert 870.0 <= ((int(r_b["retry_at"]) / 1000.0) - t_start_b) <= 930.0
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2

        sched_calls.clear()
        c_b2, r_b2 = _http_req(port, "POST", "/api/review", {"id": "2612.80003", "mode": "quick", "lang": "en"})
        assert c_b2 == 429 and r_b2["error"] == "rate_limited"
        assert int(r_b2["retry_at"]) == int(r_b["retry_at"])
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2
        assert sched_calls == [{"pub": False, "acc": False}]
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b30_http_review_expiry_during_driver_prep_aborts_before_spawn(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B30: Loopback HTTP Review reservation expired from 2nd SQLite connection during driver prep aborts with 0 spawns."""
    import threading
    import ai.llm as lmod
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.81001", versions=[(1, "P81_1", "Abstract 1")])

    spawn_log = tmp_path / "b30_http_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b30_http",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    orig_build_env = lmod._build_explicit_codex_env

    def _expire_on_prep(cfg_arg):
        wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=5.0, isolation_level=None)
        try:
            wc.execute("BEGIN IMMEDIATE")
            wc.execute("UPDATE review_inflight SET expires_at = 1 WHERE arxiv_id = '2612.81001'")
            wc.execute("COMMIT")
        finally:
            wc.close()
        return orig_build_env(cfg_arg)

    monkeypatch.setattr(lmod, "_build_explicit_codex_env", _expire_on_prep)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code, res = _http_req(port, "POST", "/api/review", {"id": "2612.81001", "mode": "quick", "lang": "en"})
        assert code == 409 and res["error"] == "codex_busy"
        assert not spawn_log.exists()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b35_malformed_result_active_mismatch_indexed_lookup_and_unlink_retry(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B35: Mismatched active A+attempt B leaves A live, invalid result fields skip before mutation, hot path opens only matching rk-* files, and unlink failure retries cleanly."""
    import threading
    from consumer.queue import record_review_attempt
    from deploy.api import server as api_server
    from storage.locks import file_lock, is_lock_held, list_confined_files, write_confined_file

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.82001", versions=[(1, "Paper 82A", "Abstract A")])
    _seed_sqlite_paper_versions("2612.82002", versions=[(1, "Paper 82B", "Abstract B")])

    now_ms = int(time.time() * 1000)
    c = store.conn()
    try:
        att_a = record_review_attempt(c, batch_id="b_82a", arxiv_id="2612.82001", version=1, request_id="req_82a", now_ms=now_ms)
        att_b = record_review_attempt(c, batch_id="b_82b", arxiv_id="2612.82002", version=1, request_id="req_82b", now_ms=now_ms)
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            "INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at) VALUES "
            "('alice', '2612.82001', 'quick', 'en', 'req_82a', ?, ?), "
            "('alice', '2612.82002', 'quick', 'en', 'req_82b', ?, ?)",
            (now_ms, now_ms + 300_000, now_ms, now_ms + 300_000),
        )
        c.execute("COMMIT")
    finally:
        c.close()

    valid_rev = {
        "venue": "ICML",
        "model": "gpt-6-luna:max",
        "title": "Paper 82A",
        "elapsed": 1.2,
        "sections": {"summary": "Strong", "rating": 8, "recommend": "accept", "confidence": 4},
        "created_at": now_ms,
    }

    # 1. Active reservation A paired with attempt B in deferred record for A must NOT delete A's reservation or mutate B!
    res_ab = store.complete_review_attempt(
        user="alice", pid="2612.82001", mode="quick", lang="en",
        request_id="req_82a", attempt_id=att_b, result=valid_rev, outcome="success",
    )
    assert res_ab == "attempt_mismatch"
    c = store.conn()
    try:
        assert c.execute("SELECT request_id FROM review_inflight WHERE arxiv_id='2612.82001'").fetchone()[0] == "req_82a"
        assert c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (att_b,)).fetchone()["outcome"] is None
    finally:
        c.close()

    # Clear req_82b inflight & attempt cleanly; place malformed same-key rk-* files alongside ONE valid same-key rk-* file,
    # PLUS an unrelated paper's rk-* file to verify hot-path indexed lookup doesn't even read unrelated files!
    tag_a = store._cleanup_key_tag("alice", "2612.82001", "quick", "en")
    bad_payloads = [
        ("bad_created_str.json", {**valid_rev, "created_at": "not-an-int"}, "success"),
        ("bad_created_big.json", {**valid_rev, "created_at": 10**25}, "success"),
        ("bad_outcome.json", valid_rev, "bogus_outcome"),
        ("bad_rec_list.json", {**valid_rev, "sections": {"summary": "s", "recommend": ["unhashable"]}}, "success"),
        ("bad_rating.json", {**valid_rev, "sections": {"rating": "bad"}}, "success"),
    ]
    for suffix, bad_res, bad_out in bad_payloads:
        bad_obj = {
            "kind": "complete",
            "request_id": "req_82a",
            "user": "alice",
            "pid": "2612.82001",
            "mode": "quick",
            "lang": "en",
            "attempt_id": att_a,
            "outcome": bad_out,
            "result": bad_res,
        }
        write_confined_file(
            isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, f"rk-{tag_a}-000_{suffix}",
            json.dumps(bad_obj).encode("utf-8"),
            subdir_rel=tag_a,
        )
    other_fname = store.persist_pending_review_cleanup(
        kind="release", request_id="req_82b", user="alice", pid="2612.82002", mode="quick", lang="en",
        store_dir=str(isolated_env["store_dir"]),
    )
    legacy_fname = "0000000000000001-legreq.json"
    write_confined_file(
        isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, legacy_fname,
        json.dumps({"kind": "release", "request_id": "req_legacy_unused"}).encode("utf-8"),
    )
    valid_fname = store.persist_pending_review_cleanup(
        kind="complete", request_id="req_82a", user="alice", pid="2612.82001", mode="quick", lang="en",
        attempt_id=att_a, result=valid_rev, outcome="success", store_dir=str(isolated_env["store_dir"]),
    )

    read_files: list[str] = []
    orig_read_bytes = store.read_confined_file_bytes

    def _spy_read(sdir, sub, fn, **kw):
        read_files.append(str(fn))
        return orig_read_bytes(sdir, sub, fn, **kw)

    monkeypatch.setattr(store, "read_confined_file_bytes", _spy_read)
    orig_unlink = store.unlink_confined_file
    monkeypatch.setattr(store, "unlink_confined_file", lambda *_a, **_kw: (_ for _ in ()).throw(PermissionError("unlink locked")))

    cli_path, codex_home = _write_fake_review_cli(tmp_path, "rev_b35_e", "exit 0")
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
        # Valid same-key cleanup replays and returns 200 cached despite malformed peers AND unlink PermissionError!
        code1, r1 = _http_req(port, "POST", "/api/review", {"id": "2612.82001", "mode": "quick", "lang": "en"})
        assert code1 == 200 and r1["cached"] is True
        # Unrelated paper's rk-* file and legacy untagged file were NOT opened on hot path!
        assert other_fname not in read_files
        assert legacy_fname not in read_files
        assert valid_fname in read_files

        # Same-key retry after clearing PermissionError cleans up valid_fname idempotently while leaving active reservations intact
        monkeypatch.setattr(store, "unlink_confined_file", orig_unlink)
        code2, r2 = _http_req(port, "POST", "/api/review", {"id": "2612.82001", "mode": "quick", "lang": "en"})
        assert code2 == 200 and r2["cached"] is True
        remaining: set[str] = set()
        for _ in range(50):
            remaining = set(list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json"))
            if valid_fname not in remaining:
                break
            time.sleep(0.01)
        assert valid_fname not in remaining
        assert other_fname in remaining
        assert legacy_fname in remaining

        # Global drain handles unrelated rk-* and legacy filenames while preserving req_82b's unrelated open attempt untouched
        c = store.conn()
        try:
            with file_lock("publish", store_dir=isolated_env["store_dir"]):
                drained = store.drain_pending_review_cleanups_locked(c, store_dir=str(isolated_env["store_dir"]))
            assert drained == 2
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b36_no_sync_archival_and_stage4_reserved_fallback_handoff(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: Synchronous Review omits optional archival, reserves Stage 4 headroom ahead of writer contention, and bounds replay."""
    import threading
    import ai.llm as lmod
    from deploy.api import server as api_server
    from storage.locks import list_confined_files

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.83001", versions=[(1, "P83_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.83002", versions=[(1, "P83_2", "Abstract 2")])

    valid_out = (
        "@@VENUE_INDEX@@\n0\n@@SUMMARY@@\nNo archival needed.\n@@STRENGTHS@@\n- A\n"
        "@@WEAKNESSES@@\n- B\n@@DETAILED@@\n- C\n@@QUESTIONS@@\n- D\n"
        "@@RATING@@\n8\n@@RECOMMEND@@\naccept\n@@CONFIDENCE@@\n4\n"
    )
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b36_r18",
        f"""
import json, sys
from pathlib import Path
out_path = sys.argv[sys.argv.index("-o") + 1]
Path(out_path).write_text({valid_out!r}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    # Even if persist_raw_llm_response were stalled 500ms, Review never calls it!
    arch_calls = {"n": 0}
    monkeypatch.setattr(lmod, "persist_raw_llm_response", lambda *_a, **_kw: (arch_calls.__setitem__("n", arch_calls["n"] + 1), time.sleep(0.5))[0])

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        c1, r1 = _http_req(port, "POST", "/api/review", {"id": "2612.83001", "mode": "quick", "lang": "en"})
        assert c1 == 200 and r1["cached"] is False
        assert arch_calls["n"] == 0
        resp_dir = isolated_env["store_dir"] / "llm_responses"
        assert not resp_dir.exists() or list(resp_dir.iterdir()) == []

        # Hold SQLite writer past Phase B fallback cutoff under scaled 200ms Stage 4 budget -> finishes BEFORE Stage 4 expires!
        monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.20)
        monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.20)
        start_w = threading.Event()
        ack_w = threading.Event()
        rel_w = threading.Event()

        def _hold_until_cutoff():
            wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
            try:
                assert start_w.wait(timeout=5.0)
                wc.execute("BEGIN IMMEDIATE")
                ack_w.set()
                rel_w.wait(timeout=5.0)
                wc.execute("ROLLBACK")
            finally:
                wc.close()

        tw = threading.Thread(target=_hold_until_cutoff, daemon=True)
        tw.start()
        orig_comp = store.complete_review_attempt

        s4_start: dict[str, float] = {}

        def _contend_comp(*a, **kw):
            s4_start["t"] = time.monotonic()
            start_w.set()
            assert ack_w.wait(timeout=5.0)
            return orig_comp(*a, **kw)

        monkeypatch.setattr(store, "complete_review_attempt", _contend_comp)
        c2, r2 = _http_req(port, "POST", "/api/review", {"id": "2612.83002", "mode": "quick", "lang": "en"})
        el_s4 = time.monotonic() - s4_start["t"]
        rel_w.set()
        tw.join(timeout=2.0)
        monkeypatch.setattr(store, "complete_review_attempt", orig_comp)
        assert c2 == 503 and r2["error"] == "store_busy"
        assert el_s4 < 0.25
        assert len(list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json")) == 1
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b40_same_key_ttl_expiry_unlink_retry_and_mismatched_intake(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B40: Expired Review reservation preserves durable 429 cooldown across same-key restart, unlink retry leaves no seq metadata, and malformed/mismatched intake rejects safely."""
    import threading
    import consumer.queue as qmod
    from ai.llm import codex_session
    from deploy.api import server as api_server
    from storage.locks import file_lock, is_lock_held, list_confined_files, write_confined_file

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.84001", versions=[(1, "P84_1", "Abstract 1")])

    spawn_log = tmp_path / "b40_exp_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b40_exp",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    sched_calls: list[dict[str, bool]] = []
    monkeypatch.setattr(
        api_server,
        "schedule_consumer_from_state",
        lambda **_kw: sched_calls.append({"pub": is_lock_held("publish"), "acc": is_lock_held("codex-account")}),
    )

    now_ms = int(time.time() * 1000)
    exact_retry_at = now_ms + 900_000
    c = store.conn()
    try:
        att1 = qmod.record_review_attempt(
            c, batch_id="rev-exp-1", arxiv_id="2612.84001", version=1, request_id="req_exp_1", now_ms=now_ms - 5_000,
        )
        call_seq_1 = qmod.read_batch_call_seq_readonly(c, batch_id="rev-exp-1")
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            "INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at) VALUES "
            "('alice', '2612.84001', 'quick', 'en', 'req_exp_1', ?, ?)",
            (now_ms - 5_000, now_ms - 100),  # ALREADY EXPIRED!
        )
        c.execute("DELETE FROM schema_meta WHERE key = 'batch_call_seq:rev-exp-1'")
        c.execute("COMMIT")
    finally:
        c.close()

    with file_lock("codex-account", store_dir=isolated_env["store_dir"]):
        intake_fn = qmod.persist_pending_account_intake(
            isolated_env["store_dir"],
            kind="account_error",
            source="api_review",
            batch_id="rev-exp-1",
            call_seq=call_seq_1,
            outcome_at=now_ms - 4_000,
            attempt_ids=[att1],
            error_class="rate_limited",
            last_error="HTTP 429",
            retry_at=exact_retry_at,
            connectivity_proved=True,
            request_id="req_exp_1",
        )
        # Also write malformed and mismatched intake files; neither may mutate DB or trigger cooldowns!
        write_confined_file(
            isolated_env["store_dir"], qmod._ACCOUNT_INTAKE_DIR, "000_bad_intake.json",
            json.dumps({"kind": "account_error", "source": "bogus", "batch_id": "x", "attempt_ids": [att1], "error_class": "rate_limited", "retry_at": exact_retry_at + 1000, "outcome_at": now_ms}).encode("utf-8"),
        )
        write_confined_file(
            isolated_env["store_dir"], qmod._ACCOUNT_INTAKE_DIR, "001_mismatch_req.json",
            json.dumps({"kind": "account_error", "source": "api_review", "request_id": "WRONG_REQ", "batch_id": "rev-exp-1", "attempt_ids": [att1], "error_class": "quota_exhausted", "retry_at": now_ms + 18_600_000, "outcome_at": now_ms}).encode("utf-8"),
        )

    # First unlink fails after COMMIT!
    orig_acct_unlink = qmod.unlink_confined_file
    monkeypatch.setattr(qmod, "unlink_confined_file", lambda *_a, **_kw: (_ for _ in ()).throw(PermissionError("deny intake unlink")))

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # Same-key HTTP request marks req_exp_1 expired_review_inflight in Stage 1, THEN Stage 2 recovers global 429 cooldown!
        c1, r1 = _http_req(port, "POST", "/api/review", {"id": "2612.84001", "mode": "quick", "lang": "en"})
        assert c1 == 429 and r1["error"] == "rate_limited"
        assert int(r1["retry_at"]) == exact_retry_at
        assert not spawn_log.exists()
        assert sched_calls == [{"pub": False, "acc": False}]

        c = store.conn()
        try:
            att_row = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (att1,)).fetchone()
            assert att_row["outcome"] == "expired_review_inflight" and att_row["consumed_at"] is not None
            assert c.execute("SELECT rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()["rate_limit_until"] == exact_retry_at
            # Retrying after failed unlink recreates ZERO batch_call_seq:* keys and deletes intake cleanly once PermissionError lifts!
            assert c.execute("SELECT key FROM schema_meta WHERE key LIKE 'batch_call_seq:%'").fetchall() == []
        finally:
            c.close()

        monkeypatch.setattr(qmod, "unlink_confined_file", orig_acct_unlink)
        c2, r2 = _http_req(port, "POST", "/api/review", {"id": "2612.84001", "mode": "quick", "lang": "en"})
        assert c2 == 429 and r2["error"] == "rate_limited"
        assert int(r2["retry_at"]) == exact_retry_at
        assert not spawn_log.exists()
        leftover = set(list_confined_files(isolated_env["store_dir"], qmod._ACCOUNT_INTAKE_DIR, suffix=".json"))
        assert intake_fn not in leftover
        c = store.conn()
        try:
            assert c.execute("SELECT key FROM schema_meta WHERE key LIKE 'batch_call_seq:%'").fetchall() == []
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)



def test_b30_http_review_expiry_after_launch_marker_commit_before_spawn(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B30: Reservation expiry committed from a 2nd SQLite connection AFTER launch-marker COMMIT aborts before Popen with 0 spawns."""
    import threading
    from contextlib import contextmanager
    import ai.llm as lmod
    from consumer import queue as qmod
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.85001", versions=[(1, "P85_1", "Abstract 1")])

    spawn_log = tmp_path / "b30_post_commit_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b30_post_commit",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)

    _post_commit_hooks: list = []
    orig_mark = qmod.mark_session_batch_launched_in_tx
    orig_wtx = lmod.write_tx

    def _mark_then_expire_from_other_conn(c_arg, *a, **kw):
        res = orig_mark(c_arg, *a, **kw)

        def _after_commit() -> None:
            wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=5.0, isolation_level=None)
            try:
                wc.execute("BEGIN IMMEDIATE")
                wc.execute("UPDATE review_inflight SET expires_at = 1 WHERE arxiv_id = '2612.85001'")
                wc.execute("COMMIT")
            finally:
                wc.close()

        _post_commit_hooks.append(_after_commit)
        return res

    def _wtx_with_post_commit(c_arg, **kw):
        @contextmanager
        def _cm():
            with orig_wtx(c_arg, **kw) as wc:
                yield wc
            while _post_commit_hooks:
                fn = _post_commit_hooks.pop(0)
                fn()

        return _cm()

    monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", _mark_then_expire_from_other_conn)
    monkeypatch.setattr(lmod, "write_tx", _wtx_with_post_commit)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code, res = _http_req(port, "POST", "/api/review", {"id": "2612.85001", "mode": "quick", "lang": "en"})
        assert code == 409 and res["error"] == "codex_busy"
        assert not spawn_log.exists()

        # Also exercise Review reservation expiry DURING marker wait and wall-clock advance DURING marker COMMIT!
        _seed_sqlite_paper_versions("2612.85002", versions=[(1, "P85_2", "Abstract 2")])
        _seed_sqlite_paper_versions("2612.85003", versions=[(1, "P85_3", "Abstract 3")])

        orig_run_exec = lmod.run_codex_exec
        in_marker = {"active": False}

        def _track_run_exec(*a, **kw):
            in_marker["active"] = True
            try:
                return orig_run_exec(*a, **kw)
            finally:
                in_marker["active"] = False

        def _wtx_expire_before_acquire(c_arg, **kw):
            @contextmanager
            def _cm():
                if in_marker["active"]:
                    wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=5.0, isolation_level=None)
                    try:
                        wc.execute("BEGIN IMMEDIATE")
                        wc.execute("UPDATE review_inflight SET expires_at = 1 WHERE arxiv_id = '2612.85002'")
                        wc.execute("COMMIT")
                    finally:
                        wc.close()
                with orig_wtx(c_arg, **kw) as inner:
                    yield inner

            return _cm()

        monkeypatch.setattr(lmod, "run_codex_exec", _track_run_exec)
        monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", orig_mark)
        monkeypatch.setattr(lmod, "write_tx", _wtx_expire_before_acquire)
        code2, res2 = _http_req(port, "POST", "/api/review", {"id": "2612.85002", "mode": "quick", "lang": "en"})
        assert code2 == 409 and res2["error"] == "codex_busy"
        assert not spawn_log.exists()

        # Wall clock advances past committed owner_deadline_ms between marker COMMIT and post-COMMIT verify
        orig_now_ms = api_server._now_ms
        clock_state = {"extra": 0}

        def _mark_and_advance_wall(c_arg, *a, **kw):
            res = orig_mark(c_arg, *a, **kw)
            clock_state["extra"] = 10_000_000
            return res

        monkeypatch.setattr(lmod, "run_codex_exec", orig_run_exec)
        monkeypatch.setattr(lmod, "write_tx", orig_wtx)
        monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", _mark_and_advance_wall)
        monkeypatch.setattr(api_server, "_now_ms", lambda: orig_now_ms() + clock_state["extra"])
        code3, res3 = _http_req(port, "POST", "/api/review", {"id": "2612.85003", "mode": "quick", "lang": "en"})
        monkeypatch.setattr(api_server, "_now_ms", orig_now_ms)
        monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", orig_mark)
        assert code3 == 409 and res3["error"] == "codex_busy"
        assert not spawn_log.exists()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b35_nested_surrogate_oversized_int_consumer_attempt_and_missing_id_fences(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B35: Nested lone surrogates, 10**400 ints, missing attempt_id success, and Consumer/wrong-req attempts leave live reservations untouched."""
    import threading
    from consumer.queue import ClaimedJob, record_consumer_attempts, record_review_attempt
    from deploy.api import server as api_server
    from storage.db import write_tx
    from storage.locks import file_lock, list_confined_files, write_confined_file

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.86001", versions=[(1, "P86_1", "Abs 1")])
    _seed_sqlite_paper_versions("2612.86002", versions=[(1, "P86_2", "Abs 2")])

    now_ms = int(time.time() * 1000)
    c = store.conn()
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (arxiv_id, analysis_profile, version, status, attempt_count, max_attempts, created_at)
                   VALUES ('2612.86002', 'default', 1, 'PENDING', 0, 3, ?)""",
                (now_ms,),
            )
            cons_job_id = int(c.execute("SELECT last_insert_rowid()").fetchone()[0])
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('alice', '2612.86001', 'quick', 'en', 'req_86a', ?, ?)""",
                (now_ms, now_ms + 300_000),
            )
        cj = ClaimedJob(
            job_id=cons_job_id,
            arxiv_id="2612.86002",
            version=1,
            analysis_profile="default",
            attempt_count=1,
            max_attempts=3,
            lease_token=1,
            lease_until=now_ms + 60_000,
            worker_id="w_86",
            run_id="r_86",
            created_at=now_ms,
        )
        att_cons = record_consumer_attempts(c, jobs=[cj], batch_id="cons_86", now_ms=now_ms)[cons_job_id]
        att_other_rev = record_review_attempt(c, batch_id="rev_86_other", arxiv_id="2612.86001", version=1, request_id="req_86_OTHER", now_ms=now_ms)
    finally:
        c.close()

    res_key = ("alice", "2612.86001", "quick", "en")
    tag_a = store._cleanup_key_tag(*res_key)
    valid_payload = {
        "one_line_summary": "s", "keywords": ["k"], "sections": {"deep": {"note": "bad\ud800surrogate"}},
        "tags": ["t"], "recommend": True, "recommend_reason": "r", "model": "m", "elapsed": 1.0,
    }
    bad_records = [
        {"kind": "complete", "request_id": "req_86a", "user": "alice", "pid": "2612.86001", "mode": "quick", "lang": "en", "attempt_id": att_other_rev, "outcome": "success", "result": valid_payload},
        {"kind": "complete", "request_id": "req_86a", "user": "alice", "pid": "2612.86001", "mode": "quick", "lang": "en", "attempt_id": att_other_rev, "outcome": "success", "result": {**valid_payload, "sections": {"ok": "x"}, "elapsed": 10**400}},
        {"kind": "complete", "request_id": "req_86a", "user": "alice", "pid": "2612.86001", "mode": "quick", "lang": "en", "attempt_id": None, "outcome": "success", "result": {**valid_payload, "sections": {"ok": "x"}}},
        {"kind": "complete", "request_id": "req_86a", "user": "alice", "pid": "2612.86001", "mode": "quick", "lang": "en", "attempt_id": att_cons, "outcome": "review_failed", "error_class": "parse_error"},
        {"kind": "complete", "request_id": "req_86a", "user": "alice", "pid": "2612.86001", "mode": "quick", "lang": "en", "attempt_id": att_other_rev, "outcome": "review_failed", "error_class": "parse_error"},
        {"kind": "release", "request_id": "req_86a", "user": "alice", "pid": "2612.86001", "mode": "quick", "lang": "bad\ud800lang"},
    ]
    for idx, bad in enumerate(bad_records):
        write_confined_file(
            isolated_env["store_dir"],
            store.REVIEW_CLEANUP_SUBDIR,
            f"rk-{tag_a}-bad{idx}.json",
            json.dumps(bad).encode("utf-8"),
            subdir_rel=tag_a,
        )

    legacy_file = "0000000000000002-legacy_rel.json"
    c = store.conn()
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('bob', '2612.86002', 'quick', 'en', 'req_leg_86', ?, ?)""",
                (now_ms, now_ms + 300_000),
            )
    finally:
        c.close()
    write_confined_file(
        isolated_env["store_dir"],
        store.REVIEW_CLEANUP_SUBDIR,
        legacy_file,
        json.dumps({"kind": "release", "request_id": "req_leg_86", "user": "bob", "pid": "2612.86002", "mode": "quick", "lang": "en"}).encode("utf-8"),
    )

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code, res = _http_req(port, "POST", "/api/review", {"id": "2612.86001", "mode": "quick", "lang": "en"}, user="alice")
        assert code == 409 and res["error"] == "review_inflight"
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)

    c = store.conn()
    try:
        assert c.execute("SELECT request_id FROM review_inflight WHERE arxiv_id='2612.86001'").fetchone()["request_id"] == "req_86a"
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (att_cons,)).fetchone()["outcome"] is None
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (att_other_rev,)).fetchone()["outcome"] is None
    finally:
        c.close()

    with file_lock("publish", store_dir=isolated_env["store_dir"], timeout=5.0):
        c_dr = store.conn()
        try:
            store.drain_pending_review_cleanups_locked(c_dr, store_dir=str(isolated_env["store_dir"]))
        finally:
            c_dr.close()
    c = store.conn()
    try:
        assert c.execute("SELECT COUNT(*) FROM review_inflight WHERE request_id='req_leg_86'").fetchone()[0] == 0
    finally:
        c.close()
    assert legacy_file not in set(list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json"))


def test_b36_stalled_required_handoff_fsync_read_unlink_and_scheduler_writer(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: Stalled required write/fsync bounds Stage 4 and fences next Codex session; stalled read/unlink is bounded; scheduler respects writer deadline."""
    import threading
    from consumer import scheduler as smod
    from deploy.api import server as api_server
    from storage import locks as lkmod
    from storage.locks import file_lock

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.87001", versions=[(1, "P87_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.87002", versions=[(1, "P87_2", "Abstract 2")])

    spawn_log = tmp_path / "b36_fs_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b36_fs",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900"}}}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)
    monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.12)
    monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.12)

    fsync_release = threading.Event()
    fsync_entered = threading.Event()
    orig_fsync = lkmod.os.fsync

    def _stalled_fsync(fd):
        fsync_entered.set()
        fsync_release.wait(timeout=1.5)
        return orig_fsync(fd)

    monkeypatch.setattr(lkmod.os, "fsync", _stalled_fsync)

    start_wc = threading.Event()
    ack_wc = threading.Event()
    rel_wc = threading.Event()

    def _hold_wc_thread() -> None:
        wc = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
        try:
            if not start_wc.wait(timeout=5.0):
                return
            wc.execute("BEGIN IMMEDIATE")
            ack_wc.set()
            rel_wc.wait(timeout=5.0)
            if wc.in_transaction:
                wc.execute("ROLLBACK")
        finally:
            wc.close()

    t_wc = threading.Thread(target=_hold_wc_thread, daemon=True)
    t_wc.start()
    orig_resolve_disp = api_server.resolve_account_error_disposition
    stage4_t0 = {"t": 0.0}

    def _begin_writer_after_driver(*a, **kw):
        stage4_t0["t"] = time.monotonic()
        start_wc.set()
        assert ack_wc.wait(timeout=5.0)
        return orig_resolve_disp(*a, **kw)

    monkeypatch.setattr(api_server, "resolve_account_error_disposition", _begin_writer_after_driver)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        c1, r1 = _http_req(port, "POST", "/api/review", {"id": "2612.87001", "mode": "quick", "lang": "en"})
        el_stage4 = time.monotonic() - stage4_t0["t"]
        rel_wc.set()
        t_wc.join(timeout=5.0)
        assert el_stage4 < 0.28
        assert c1 == 503 and r1["error"] == "store_busy"
        assert fsync_entered.is_set()
        monkeypatch.setattr(api_server, "resolve_account_error_disposition", orig_resolve_disp)

        # While required account handoff is STILL unresolved/in-flight, next session with tight lock wait is fenced!
        monkeypatch.setattr(api_server, "get_review_budgets", lambda: {"llm_timeout": 2, "lock_wait_seconds": 0.08, "inflight_ttl_seconds": 120})
        c2, r2 = _http_req(port, "POST", "/api/review", {"id": "2612.87002", "mode": "quick", "lang": "en"})
        assert c2 == 409 and r2["error"] == "codex_busy"
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1

        # Let background fsync finish; next request awaits & replays the 429 with 0 spawns!
        fsync_release.set()
        monkeypatch.setattr(lkmod.os, "fsync", orig_fsync)
        monkeypatch.setattr(api_server, "get_review_budgets", lambda: {"llm_timeout": 2, "lock_wait_seconds": 2.0, "inflight_ttl_seconds": 120})
        c3, r3 = _http_req(port, "POST", "/api/review", {"id": "2612.87002", "mode": "quick", "lang": "en"})
        assert c3 == 429 and r3["error"] == "rate_limited"
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
    finally:
        fsync_release.set()
        rel_wc.set()
        t_wc.join(timeout=2)
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)

    # Stalled drain read raises BoundedIOTimeoutError within deadline (stall inside run_io_bounded)
    store.persist_pending_review_cleanup(
        kind="release", request_id="req_stalled_read", user="u", pid="2612.87001", mode="quick", lang="en",
        store_dir=str(isolated_env["store_dir"]),
    )
    orig_os_read = lkmod.os.read
    monkeypatch.setattr(lkmod.os, "read", lambda *a, **kw: (time.sleep(0.25), orig_os_read(*a, **kw))[1])
    with file_lock("publish", store_dir=isolated_env["store_dir"], timeout=5.0):
        c_dr2 = store.conn()
        try:
            with pytest.raises(lkmod.BoundedIOTimeoutError):
                store.drain_pending_review_cleanups_locked(
                    c_dr2, store_dir=str(isolated_env["store_dir"]), deadline_mono=time.monotonic() + 0.05
                )
        finally:
            c_dr2.close()
    monkeypatch.setattr(lkmod.os, "read", orig_os_read)

    # Stalled drain unlink raises BoundedIOTimeoutError within deadline (stall inside run_io_bounded)
    orig_os_unlink = lkmod.os.unlink
    monkeypatch.setattr(lkmod.os, "unlink", lambda *a, **kw: (time.sleep(0.25), orig_os_unlink(*a, **kw))[1])
    with file_lock("publish", store_dir=isolated_env["store_dir"], timeout=5.0):
        c_dr3 = store.conn()
        try:
            with pytest.raises(lkmod.BoundedIOTimeoutError):
                store.drain_pending_review_cleanups_locked(
                    c_dr3, store_dir=str(isolated_env["store_dir"]), deadline_mono=time.monotonic() + 0.05
                )
        finally:
            c_dr3.close()
    monkeypatch.setattr(lkmod.os, "unlink", orig_os_unlink)
    with file_lock("publish", store_dir=isolated_env["store_dir"], timeout=5.0):
        c_dr4 = store.conn()
        try:
            store.drain_pending_review_cleanups_locked(c_dr4, store_dir=str(isolated_env["store_dir"]))
        finally:
            c_dr4.close()

    # Real SQLite writer contention bounds scheduler write/read when deadline_mono is tight
    wc2 = sqlite3.connect(str(isolated_env["db_path"]), timeout=10.0, isolation_level=None)
    try:
        wc2.execute("BEGIN IMMEDIATE")
        t_sched = time.monotonic()
        sres = smod.reconcile_consumer_schedule(
            db_path=str(isolated_env["db_path"]),
            store_dir=str(isolated_env["store_dir"]),
            deadline_mono=time.monotonic() + 0.08,
            run_cmd=lambda *_a, **_kw: subprocess.CompletedProcess([], 0, "", ""),
        )
        assert (time.monotonic() - t_sched) < 0.35
        assert sres is not None
    finally:
        if wc2.in_transaction:
            wc2.execute("ROLLBACK")
        wc2.close()


def test_b42_reconcile_recovers_both_durability_paths_and_programs_timer(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B42: With old +5h next_run_at, both first-journal-fail intake and post-COMMIT-finalize-fail paths recover on reconcile and program +900s timer."""
    import threading
    from consumer import scheduler as smod
    from deploy.api import server as api_server
    from storage.db import write_tx
    from storage.locks import file_lock

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.88001", versions=[(1, "P88_1", "Abstract 1")])
    _seed_sqlite_paper_versions("2612.88002", versions=[(1, "P88_2", "Abstract 2")])

    spawn_log2 = tmp_path / "b42_spawns.txt"
    cli_path, codex_home = _write_fake_review_cli(
        tmp_path,
        "rev_b42",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log2)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900"}}}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(cli_path))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    timers: list[int] = []

    def _sim_run_cmd(args: list[str], **_kw) -> subprocess.CompletedProcess:
        for a in args:
            if a.startswith("--on-active="):
                timers.append(int(a[len("--on-active="):-2]) // 1000)
        if len(args) >= 2 and args[1] == "show":
            return subprocess.CompletedProcess(args, 0, "ActiveState=inactive\nLoadState=not-found\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    orig_sched = smod.reconcile_consumer_schedule
    monkeypatch.setattr(
        api_server,
        "schedule_consumer_from_state",
        lambda **kw: orig_sched(**{**kw, "run_cmd": _sim_run_cmd}),
    )

    now_ms = int(time.time() * 1000)
    old_5h_ms = now_ms + 18_600_000
    c = store.conn()
    try:
        with write_tx(c):
            c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
            c.execute("UPDATE consumer_state SET next_run_at=?, updated_at=? WHERE id=1", (old_5h_ms, now_ms))
    finally:
        c.close()

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        # Path A: first journal write fails -> intake file -> immediate reconcile recovers and programs ~900s!
        orig_persist = api_server.persist_attempt_outcome
        monkeypatch.setattr(
            api_server,
            "persist_attempt_outcome",
            lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
        )
        timers.clear()
        c_a, r_a = _http_req(port, "POST", "/api/review", {"id": "2612.88001", "mode": "quick", "lang": "en"})
        monkeypatch.setattr(api_server, "persist_attempt_outcome", orig_persist)
        assert c_a == 429 and r_a["error"] == "rate_limited"
        assert timers and 870 <= timers[-1] <= 930

        # Reset cooldown and re-seed stale +5h for Path B
        c = store.conn()
        try:
            with write_tx(c):
                c.execute("UPDATE consumer_state SET rate_limit_until=NULL, next_run_at=? WHERE id=1", (old_5h_ms,))
        finally:
            c.close()

        # Path B: journal COMMIT succeeds, finalize_account_error fails -> HTTP STILL returns 429 & immediate reconcile recovers!
        orig_fin = api_server.finalize_account_error
        monkeypatch.setattr(
            api_server,
            "finalize_account_error",
            lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("finalize busy")),
        )
        timers.clear()
        c_b, r_b = _http_req(port, "POST", "/api/review", {"id": "2612.88002", "mode": "quick", "lang": "en"})
        monkeypatch.setattr(api_server, "finalize_account_error", orig_fin)
        assert c_b == 429 and r_b["error"] == "rate_limited"
        assert timers and 870 <= timers[-1] <= 930

        # Watchdog deferral check: if codex-account.lock is held when reconcile runs, next watchdog reconcile recovers!
        c = store.conn()
        try:
            with write_tx(c):
                c.execute("UPDATE consumer_state SET rate_limit_until=NULL, next_run_at=? WHERE id=1", (old_5h_ms,))
        finally:
            c.close()
        monkeypatch.setattr(
            api_server,
            "finalize_account_error",
            lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("finalize busy")),
        )
        timers.clear()
        orig_reconcile_in_srv = api_server.schedule_consumer_from_state
        monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)
        _seed_sqlite_paper_versions("2612.88003", versions=[(1, "P88_3", "Abstract 3")])
        c_c, r_c = _http_req(port, "POST", "/api/review", {"id": "2612.88003", "mode": "quick", "lang": "en"})
        assert c_c == 429 and r_c["error"] == "rate_limited"
        monkeypatch.setattr(api_server, "finalize_account_error", orig_fin)
        monkeypatch.setattr(api_server, "schedule_consumer_from_state", orig_reconcile_in_srv)

        held = threading.Event()
        rel = threading.Event()

        def _hold_acc():
            with file_lock("codex-account.lock", store_dir=isolated_env["store_dir"], timeout=5.0):
                held.set()
                rel.wait(timeout=5.0)

        t_h = threading.Thread(target=_hold_acc, daemon=True)
        t_h.start()
        assert held.wait(timeout=5.0)
        orig_sched(
            db_path=str(isolated_env["db_path"]),
            store_dir=str(isolated_env["store_dir"]),
            lock_timeout=0.05,
            run_cmd=_sim_run_cmd,
        )
        rel.set()
        t_h.join(timeout=5.0)

        timers.clear()
        orig_sched(
            db_path=str(isolated_env["db_path"]),
            store_dir=str(isolated_env["store_dir"]),
            run_cmd=_sim_run_cmd,
        )
        assert timers and 870 <= timers[-1] <= 930

        # Missing next_run_at (NULL) on Path A also recovers exact +900s timer cleanly!
        _seed_sqlite_paper_versions("2612.88004", versions=[(1, "P88_4", "Abstract 4")])
        c = store.conn()
        try:
            with write_tx(c):
                c.execute("UPDATE consumer_state SET rate_limit_until=NULL, next_run_at=NULL WHERE id=1")
        finally:
            c.close()
        monkeypatch.setattr(
            api_server,
            "persist_attempt_outcome",
            lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
        )
        timers.clear()
        c_d, r_d = _http_req(port, "POST", "/api/review", {"id": "2612.88004", "mode": "quick", "lang": "en"})
        monkeypatch.setattr(api_server, "persist_attempt_outcome", orig_persist)
        assert c_d == 429 and r_d["error"] == "rate_limited"
        assert timers and 870 <= timers[-1] <= 930
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)


def test_b35_live_reservation_blocks_nonexistent_attempt_cleanup_and_duplicate_http_409(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B35: Deferred cleanup with nonexistent positive attempt_id for live request returns attempt_mismatch and keeps reservation/HTTP 409 intact."""
    import threading
    from http.server import ThreadingHTTPServer
    from consumer.queue import record_review_attempt
    from deploy.api import server as api_server
    from storage.locks import list_confined_files

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.89101", versions=[(1, "Paper Live B35", "Abstract Live B35")])
    _seed_sqlite_paper_versions("2612.89102", versions=[(1, "Paper Old B35", "Abstract Old B35")])

    spawn_log = tmp_path / "b35_spawns.txt"
    fake_cli, codex_home = _write_fake_review_cli(
        tmp_path,
        "b35_fake_codex",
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

    now_ms = int(time.time() * 1000)
    c = store.conn()
    try:
        att_real = record_review_attempt(
            c, batch_id="b_b35_live", arxiv_id="2612.89101", version=1, request_id="req_b35_live", now_ms=now_ms
        )
        att_deleted_old = record_review_attempt(
            c, batch_id="b_b35_old", arxiv_id="2612.89102", version=1, request_id="req_b35_old", now_ms=now_ms - 10_000
        )
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
               VALUES ('default', '2612.89101', 'quick', 'en', 'req_b35_live', ?, ?)""",
            (now_ms, now_ms + 300_000),
        )
        c.execute("DELETE FROM llm_attempts WHERE attempt_id=?", (att_deleted_old,))
        c.execute("COMMIT")
    finally:
        c.close()

    sample_rev = {
        "venue": "NeurIPS",
        "model": "gpt-6-luna:max",
        "title": "Paper Live B35",
        "elapsed": 1.0,
        "sections": {"summary": "Good", "rating": 8, "recommend": "accept", "confidence": 4},
    }
    bogus_att_id = att_real + 99999

    # Direct completion with nonexistent positive attempt_id for live request -> attempt_mismatch
    res_direct = store.complete_review_attempt(
        user="default",
        pid="2612.89101",
        mode="quick",
        lang="en",
        request_id="req_b35_live",
        attempt_id=bogus_att_id,
        result=sample_rev,
        outcome="success",
    )
    assert res_direct == "attempt_mismatch"

    # Persist deferred cleanup with nonexistent positive attempt_id on same key & request_id
    fname = store.persist_pending_review_cleanup(
        kind="complete",
        user="default",
        pid="2612.89101",
        mode="quick",
        lang="en",
        request_id="req_b35_live",
        attempt_id=bogus_att_id,
        result=sample_rev,
        outcome="success",
        store_dir=str(isolated_env["store_dir"]),
    )
    assert fname in list_confined_files(isolated_env["store_dir"], store.REVIEW_CLEANUP_SUBDIR, suffix=".json")

    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), api_server.Handler)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        code, body = _http_req(
            port,
            "POST",
            "/api/review",
            {"id": "2612.89101", "mode": "quick", "lang": "en"},
            user="default",
        )
        assert code == 409, f"Expected 409 on duplicate active review, got {code}: {body}"
        assert not spawn_log.exists()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)

    c = store.conn()
    try:
        inf_row = c.execute(
            "SELECT request_id FROM review_inflight WHERE user='default' AND arxiv_id='2612.89101' AND mode='quick' AND lang='en'"
        ).fetchone()
        assert inf_row is not None and inf_row["request_id"] == "req_b35_live"
        att_row = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE attempt_id=?", (att_real,)).fetchone()
        assert att_row is not None and att_row["outcome"] is None and att_row["consumed_at"] is None
    finally:
        c.close()

    # Genuine post-Retention deleted attempt (no live reservation / no real attempt for req_b35_old) still returns attempt_deleted
    assert (
        store.complete_review_attempt(
            user="default",
            pid="2612.89102",
            mode="quick",
            lang="en",
            request_id="req_b35_old",
            attempt_id=att_deleted_old,
            result=sample_rev,
            outcome="success",
        )
        == "attempt_deleted"
    )


def test_b36_cross_process_account_handoff_fence(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: Cross-process account-handoff.lock blocks fresh OS process POST /api/review & codex_session until Process 1's stalled fsync/replace completes."""
    import os
    import subprocess
    import sys

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.89301", versions=[(1, "Paper B36 P1", "Abstract B36 P1")])
    _seed_sqlite_paper_versions("2612.89302", versions=[(1, "Paper B36 P2", "Abstract B36 P2")])

    spawn_log = tmp_path / "b36_spawns.txt"
    fake_cli, codex_home = _write_fake_review_cli(
        tmp_path,
        "b36_fake_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "900"}}}}))
sys.exit(1)
""",
    )

    fsync_entered = tmp_path / "fsync_entered.flag"
    fsync_release = tmp_path / "fsync_release.flag"
    p1_result_file = tmp_path / "p1_result.json"
    p1_done_file = tmp_path / "p1_done.flag"

    p1_script = tmp_path / "p1_worker.py"
    p1_script.write_text(
        f"""
import http.client, json, sqlite3, threading, time
from pathlib import Path
import consumer.queue as qmod
import deploy.api.server as api_server
import deploy.api.store as store
import storage.locks as lkmod

store.DB_PATH = {str(isolated_env["db_path"])!r}
api_server.STAGE4_BUDGET_SECONDS = 0.12
api_server.STAGE4_LOCK_CAP_SECONDS = 0.12
api_server.schedule_consumer_from_state = lambda **kw: None
api_server.persist_attempt_outcome = lambda *_a, **_kw: (_ for _ in ()).throw(
    sqlite3.OperationalError("database is locked")
)

orig_fsync = lkmod.os.fsync
entered_flag = Path({str(fsync_entered)!r})
release_flag = Path({str(fsync_release)!r})
stalled_once = {{"done": False}}

def _stalled_fsync(fd):
    if not stalled_once["done"]:
        stalled_once["done"] = True
        entered_flag.write_text("1", encoding="utf-8")
        deadline = time.monotonic() + 10.0
        while not release_flag.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
    return orig_fsync(fd)

lkmod.os.fsync = _stalled_fsync
srv = api_server.create_http_server("127.0.0.1", 0)
port = srv.server_address[1]
th = threading.Thread(target=srv.serve_forever, daemon=True)
th.start()
try:
    conn_http = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    body = json.dumps({{"id": "2612.89301", "mode": "quick", "lang": "en"}}).encode("utf-8")
    conn_http.request("POST", "/api/review", body=body, headers={{"Content-Type": "application/json", "X-Auth-User": "alice"}})
    resp = conn_http.getresponse()
    raw = resp.read().decode("utf-8")
    Path({str(p1_result_file)!r}).write_text(json.dumps({{"status": resp.status, "body": json.loads(raw)}}), encoding="utf-8")
    conn_http.close()
    # Keep process alive until fsync_release is signaled so background handoff worker finishes fsync + os.replace + fsync(dir)
    deadline = time.monotonic() + 10.0
    while not release_flag.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    time.sleep(0.15)
    Path({str(p1_done_file)!r}).write_text("done", encoding="utf-8")
finally:
    srv.shutdown()
    srv.server_close()
    th.join(timeout=2)
""",
        encoding="utf-8",
    )

    repo_root = str(Path(__file__).resolve().parent.parent)
    child_env = os.environ.copy()
    child_env["PYTHONPATH"] = repo_root
    child_env["ARXIV_STORE_DIR"] = str(isolated_env["store_dir"])
    child_env["ARXIV_DB_PATH"] = str(isolated_env["db_path"])
    child_env["LLM_PROVIDER"] = "codex"
    child_env["CODEX_CLI_PATH"] = str(fake_cli)
    child_env["CODEX_HOME"] = str(codex_home)
    child_env["CODEX_MODEL"] = "gpt-6-luna"
    child_env["CODEX_REASONING_EFFORT"] = "max"

    p1 = subprocess.Popen([sys.executable, str(p1_script)], env=child_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        dl = time.monotonic() + 10.0
        while (not fsync_entered.exists() or not p1_result_file.exists()) and time.monotonic() < dl:
            assert p1.poll() is None, f"Process 1 exited early: {p1.communicate()}"
            time.sleep(0.02)
        assert fsync_entered.exists() and p1_result_file.exists(), (
            f"fsync_entered={fsync_entered.exists()} p1_result={p1_result_file.exists()} "
            f"body={p1_result_file.read_text() if p1_result_file.exists() else None}"
        )
        p1_res = json.loads(p1_result_file.read_text(encoding="utf-8"))
        assert p1_res["status"] == 503 and p1_res["body"]["error"] == "store_busy"
        intake_dir = isolated_env["store_dir"] / "pending_account_intake"
        assert not intake_dir.exists() or [p for p in intake_dir.iterdir() if p.suffix == ".json"] == []

        # Process 2 (fresh OS process): HTTP POST /api/review with short lock budget -> blocked/fenced with 409 codex_busy & 0 extra spawns!
        p2_blocked = subprocess.run(
            [
                sys.executable,
                "-c",
                f"""
import http.client, json, threading, time
import deploy.api.server as api_server
import deploy.api.store as store
from ai.llm import codex_session
from storage.locks import LockAcquisitionError

store.DB_PATH = {str(isolated_env["db_path"])!r}
api_server.schedule_consumer_from_state = lambda **kw: None
api_server.get_review_budgets = lambda: {{"llm_timeout": 2, "lock_wait_seconds": 0.12, "inflight_ttl_seconds": 10}}

c = store.conn()
try:
    try:
        with codex_session(c, store_dir={str(isolated_env["store_dir"])!r}, lock_timeout=0.5, deadline_mono=time.monotonic() + 0.12):
            raise AssertionError("codex_session should be fenced by cross-process account-handoff.lock")
    except LockAcquisitionError as exc:
        assert "handoff" in str(exc).lower() or "budget" in str(exc).lower()
finally:
    c.close()

srv = api_server.create_http_server("127.0.0.1", 0)
port = srv.server_address[1]
th = threading.Thread(target=srv.serve_forever, daemon=True)
th.start()
try:
    conn_http = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    body = json.dumps({{"id": "2612.89302", "mode": "quick", "lang": "en"}}).encode("utf-8")
    conn_http.request("POST", "/api/review", body=body, headers={{"Content-Type": "application/json", "X-Auth-User": "alice"}})
    resp = conn_http.getresponse()
    payload = json.loads(resp.read().decode("utf-8"))
    assert resp.status == 409 and payload["error"] == "codex_busy", (resp.status, payload)
    conn_http.close()
finally:
    srv.shutdown()
    srv.server_close()
    th.join(timeout=2)
""",
            ],
            env=child_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert p2_blocked.returncode == 0, f"Process 2 blocked check failed:\nSTDOUT:{p2_blocked.stdout}\nSTDERR:{p2_blocked.stderr}"
        assert spawn_log.read_text(encoding="utf-8").splitlines() == ["spawn"]

        # Process 2 (fresh OS process): wait on codex_session() while fsync settles -> replays 429 intake & raises RateLimitedError with 0 extra spawns!
        p2_wait_entered = tmp_path / "p2_wait_entered.flag"
        p2_wait = subprocess.Popen(
            [
                sys.executable,
                "-c",
                f"""
import time
from pathlib import Path
import deploy.api.store as store
from ai.llm import RateLimitedError, codex_session

store.DB_PATH = {str(isolated_env["db_path"])!r}
c = store.conn()
try:
    Path({str(p2_wait_entered)!r}).write_text("1", encoding="utf-8")
    try:
        with codex_session(c, store_dir={str(isolated_env["store_dir"])!r}, lock_timeout=2.0, deadline_mono=time.monotonic() + 3.0):
            raise AssertionError("Expected RateLimitedError after handoff settled")
    except RateLimitedError as exc:
        assert exc.resume_at > 0
finally:
    c.close()
""",
            ],
            env=child_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            dl2 = time.monotonic() + 5.0
            while not p2_wait_entered.exists() and time.monotonic() < dl2:
                time.sleep(0.02)
            assert p2_wait_entered.exists()
            time.sleep(0.10)
            assert p2_wait.poll() is None, "Process 2 must stay blocked until handoff settles!"
            fsync_release.write_text("go", encoding="utf-8")
            out2, err2 = p2_wait.communicate(timeout=10)
            assert p2_wait.returncode == 0, f"Process 2 settle check failed:\nSTDOUT:{out2}\nSTDERR:{err2}"
        finally:
            if p2_wait.poll() is None:
                p2_wait.kill()
                p2_wait.wait(timeout=2)

        out1, err1 = p1.communicate(timeout=10)
        assert p1.returncode == 0, f"Process 1 failed:\nSTDOUT:{out1}\nSTDERR:{err1}"
        assert spawn_log.read_text(encoding="utf-8").splitlines() == ["spawn"]
    finally:
        fsync_release.write_text("go", encoding="utf-8")
        if p1.poll() is None:
            p1.kill()
            p1.wait(timeout=2)


def test_b36_loopback_http_delayed_output_read_bounded_by_deadline(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: Loopback HTTP /api/review with fast-exiting CLI + delayed output file read stays within scaled absolute deadline and returns 504."""
    import threading
    import ai.llm as lmod
    from deploy.api import server as api_server

    monkeypatch.setattr(store, "DB_PATH", str(isolated_env["db_path"]))
    store.initialize_database()
    _seed_sqlite_paper_versions("2612.89311", versions=[(1, "Paper B36 Read", "Abstract B36 Read")])

    fake_cli, codex_home = _write_fake_review_cli(
        tmp_path,
        "b36_fast_cli",
        """
import sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("@@VENUE_INDEX@@\\n0\\n", encoding="utf-8")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    monkeypatch.setattr(api_server, "schedule_consumer_from_state", lambda **kw: None)
    monkeypatch.setattr(api_server, "STAGE1_BUDGET_SECONDS", 0.1)
    monkeypatch.setattr(api_server, "STAGE4_BUDGET_SECONDS", 0.25)
    monkeypatch.setattr(api_server, "STAGE4_LOCK_CAP_SECONDS", 0.15)
    monkeypatch.setattr(api_server, "STAGE5_BUDGET_SECONDS", 0.1)
    monkeypatch.setattr(
        api_server,
        "get_review_budgets",
        lambda: {"llm_timeout": 1, "lock_wait_seconds": 0.2, "inflight_ttl_seconds": 10},
    )

    orig_read_text = lmod.Path.read_text

    def _slow_out_read(self_path, *a, **kw):
        if self_path.name.startswith("codex-out-"):
            time.sleep(2.0)
        return orig_read_text(self_path, *a, **kw)

    monkeypatch.setattr(lmod.Path, "read_text", _slow_out_read)

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        t0 = time.monotonic()
        code, body = _http_req(
            port,
            "POST",
            "/api/review",
            {"id": "2612.89311", "mode": "quick", "lang": "en"},
        )
        elapsed = time.monotonic() - t0
        assert code == 504 and body["error"] == "timeout", (code, body)
        # Scaled total HTTP budget is 0.1 + 0.2 + 1.0 + 0.25 + 0.1 = 1.65s; must finish well under it (not 2.0s)!
        assert elapsed < 1.50, f"Output read blew past scaled HTTP deadline: elapsed={elapsed:.3f}s"

        c = store.conn()
        try:
            assert c.execute("SELECT COUNT(*) FROM review_inflight").fetchone()[0] == 0
            att = c.execute("SELECT outcome, error_class FROM llm_attempts WHERE arxiv_id='2612.89311'").fetchone()
            assert att is not None and att["outcome"] == "review_failed" and att["error_class"] == "timeout"
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(timeout=2)
