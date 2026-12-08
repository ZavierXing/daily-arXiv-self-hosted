"""Tests for deploy/api/store.py fixes, base-ID normalization, and mark/review persistence."""

from __future__ import annotations

import json
import sqlite3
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

        code, _ = _http_json(
            port,
            "PUT",
            "/api/marks/2401.00088v1",
            {"title": "HTTP Mark", "categories": ["cs.LG"]},
        )
        assert code == 200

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
