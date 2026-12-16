"""Round 11 blocking regressions: framing, protocol headers, and raw Atom identity."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

import arxiv
import pytest
import requests

from acquisition.arxiv import ArxivAttemptConfig
from acquisition.github import GitHubConfig, fetch_github_repository
from acquisition.semantic_scholar import SemanticScholarConfig, fetch_semantic_scholar_citation
from producer.producer import fetch_exact_arxiv_version
from quality.eligibility import FreshnessPolicy
from quality.models import (
    GITHUB_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import get_provider_state
from storage.db import conn
from storage.migrate import initialize_database
from tests._acquisition_shared import (
    NOW,
    _declare_repo,
    _new_store,
    _socket_pair_https_server,
)
from tests.test_producer import _atom_entry_xml, _atom_feed_xml


def test_folded_continuation_with_nul_control_byte_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = b'{"externalIds":{"ArXiv":"2612.79901"},"citationCount":7}'

    def folded_nul(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nX-Folded: first\r\n \x00second\r\n"
            + f"Content-Length: {len(payload)}\r\n\r\n".encode("ascii")
            + payload
        )

    c, _ = _new_store(tmp_path, "folded_nul", "2612.79901")
    thread = _socket_pair_https_server(monkeypatch, folded_nul)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.79901",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.source_outcome is not None
    assert result.source_outcome.accepted is False
    assert result.outcome in ("network_error", "malformed", "timeout")
    assert c.execute("SELECT COUNT(*) FROM quality_citation_observations").fetchone()[0] == 0
    c.close()


def test_padded_403_protocol_headers_persist_provider_wait_for_both_json_adapters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock_box = [NOW + 125]
    monkeypatch.setattr(time, "time", lambda: clock_box[0] / 1000.0)
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )
    benign = b"".join(
        f"X-Benign-{idx}: value-{idx}\r\n".encode("ascii") for idx in range(70)
    )

    def padded_403(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 403 Forbidden\r\n"
            + benign
            + b"X-RateLimit-Remaining: 0\r\n"
            b"Retry-After: 17\r\n"
            b"Content-Length: 0\r\n\r\n"
        )

    c, env = _new_store(tmp_path, "padded403_ss", "2612.79902")
    thread = _socket_pair_https_server(monkeypatch, padded_403)
    ss_result = fetch_semantic_scholar_citation(
        c,
        "2612.79902",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=policy,
    )
    thread.join(timeout=1)
    assert ss_result.outcome == "rate_limited"
    assert ss_result.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 17_000
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations"
        ).fetchone()[0] == 0
    finally:
        other.close()
        c.close()

    c, env = _new_store(tmp_path, "padded403_gh", "2612.79903")
    decl, _ = _declare_repo(c, "2612.79903", "Padded/Repo", now_ms=NOW)
    thread = _socket_pair_https_server(monkeypatch, padded_403)
    gh_result = fetch_github_repository(
        c,
        "Padded/Repo",
        declaration_id=decl,
        now_ms=NOW,
        config=GitHubConfig(timeout_ms=1000, total_timeout_ms=2000),
        policy=policy,
    )
    thread.join(timeout=1)
    assert gh_result.outcome == "rate_limited"
    assert gh_result.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, GITHUB_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 17_000
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations"
        ).fetchone()[0] == 0
    finally:
        other.close()
        c.close()


def test_padded_arxiv_429_503_retry_after_uses_header_and_blocks_other_process(
    tmp_path: Path,
) -> None:
    fixed_now = int(time.time() * 1000) + 5000
    repo_root = Path(__file__).resolve().parents[1]

    for status, primary, fallback, target_id in (
        (429, 2000, 20, "2612.79911"),
        (503, 4000, 20, "2612.79912"),
    ):
        hits: list[str] = []

        class PaddedHandler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                hits.append(self.path)
                self.send_response(status)
                for idx in range(70):
                    self.send_header(f"X-Padded-{idx}", f"v-{idx}")
                self.send_header("Retry-After", str(primary // 1000))
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), PaddedHandler)
        port = server.server_port
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            store_dir = tmp_path / f"arxiv_{status}" / "var"
            store_dir.mkdir(parents=True, exist_ok=True)
            db_path = store_dir / "store.sqlite3"
            initialize_database(db_path=db_path, store_dir=store_dir)
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                class LocalClient(arxiv.Client):
                    def _format_url(self, search, start, page_size):
                        base = super()._format_url(search, start, page_size)
                        return f"http://127.0.0.1:{port}/api/query?" + urlparse(base).query

                client = LocalClient(page_size=1, delay_seconds=0.0, num_retries=0)
                config = ArxivAttemptConfig(
                    spacing_ms=0,
                    timeout_ms=1000,
                    cooldown_429_ms=fallback,
                    cooldown_503_ms=fallback,
                    poll_interval_ms=5,
                )
                result = fetch_exact_arxiv_version(
                    c,
                    target_id,
                    1,
                    store_dir=store_dir,
                    client=client,
                    config=config,
                    wait_timeout_ms=1000,
                    clock_ms=lambda: fixed_now,
                    state_clock_ms=lambda: fixed_now,
                    loopback_origin=f"http://127.0.0.1:{port}",
                )
                assert result["status"] != "matched"
                state = json.loads(
                    c.execute(
                        "SELECT value FROM schema_meta WHERE key='arxiv_attempt_state_v1'"
                    ).fetchone()[0]
                )
                assert state["cooldown_until_ms"] == fixed_now + primary
                assert len(hits) == 1
            finally:
                c.close()

            script = f"""
import json, sys, arxiv
from urllib.parse import urlparse
from acquisition.arxiv import ArxivAttemptConfig
from producer.producer import fetch_exact_arxiv_version
from storage.db import conn

class LocalClient(arxiv.Client):
    def _format_url(self, search, start, page_size):
        base = super()._format_url(search, start, page_size)
        return "http://127.0.0.1:{port}/api/query?" + urlparse(base).query

c = conn(db_path={str(db_path)!r}, store_dir={str(store_dir)!r})
try:
    config = ArxivAttemptConfig(
        spacing_ms=0, timeout_ms=100, cooldown_429_ms={fallback},
        cooldown_503_ms={fallback}, poll_interval_ms=5,
    )
    result = fetch_exact_arxiv_version(
        c, {target_id!r}, 1, store_dir={str(store_dir)!r},
        client=LocalClient(page_size=1, delay_seconds=0.0, num_retries=0),
        config=config, wait_timeout_ms=120, loopback_origin="http://127.0.0.1:{port}",
    )
    print(json.dumps({{"status": result["status"]}}))
finally:
    c.close()
"""
            completed = subprocess.run(
                [sys.executable, "-c", script],
                cwd=str(repo_root),
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert completed.returncode == 0, completed.stderr
            assert json.loads(completed.stdout.strip().splitlines()[-1])["status"] == "timeout"
            assert len(hits) == 1
        finally:
            server.shutdown()
            server.server_close()


class _SmallAdapter(requests.adapters.BaseAdapter):
    def __init__(self, responder: Callable[[str], tuple[int, bytes]]):
        super().__init__()
        self.responder = responder

    def send(self, request, **kwargs):
        status, payload = self.responder(request.url)
        response = requests.Response()
        response.status_code = status
        response._content = payload
        response.headers["Content-Type"] = "application/atom+xml; charset=utf-8"
        response.url = request.url
        return response

    def close(self):
        pass


def _atom_client(responder: Callable[[str], tuple[int, bytes]]) -> arxiv.Client:
    client = arxiv.Client(page_size=10, delay_seconds=0.0, num_retries=0)
    adapter = _SmallAdapter(responder)
    client._session.mount("https://", adapter)
    client._session.mount("http://", adapter)
    return client


def test_raw_atom_exact_identity_counts_missing_summary_duplicate_before_conversion(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "raw_atom" / "var"
    store_dir.mkdir(parents=True, exist_ok=True)
    initialize_database(db_path=store_dir / "store.sqlite3", store_dir=store_dir)
    c = conn(db_path=store_dir / "store.sqlite3", store_dir=store_dir)
    try:
        t = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        base = "2612.79920"
        id_text = f"{base}v1"
        valid = _atom_entry_xml(id_text, "Valid Entry", "Abstract", ["cs.LG"], t, t)
        missing = _atom_entry_xml(
            id_text, "Missing Summary", "MISSING_SUMMARY", ["cs.LG"], t, t
        ).replace("<summary>MISSING_SUMMARY</summary>", "")
        assert "<summary>" not in missing
        config = ArxivAttemptConfig(spacing_ms=0, timeout_ms=500, poll_interval_ms=5)

        for order, entries in enumerate(([valid, missing], [missing, valid])):
            client = _atom_client(
                lambda _url, _entries=entries: (
                    200,
                    _atom_feed_xml(
                        total_results=2,
                        start_index=0,
                        items_per_page=2,
                        entries_xml=_entries,
                    ),
                )
            )
            result = fetch_exact_arxiv_version(
                c,
                base,
                1,
                store_dir=store_dir,
                client=client,
                config=config,
                wait_timeout_ms=1000,
            )
            assert result["status"] == "duplicate_entry", order
            assert result["error_class"] == "duplicate_exact_entry"
            assert result["entry"] is None

        only_missing = _atom_client(
            lambda _url: (
                200,
                _atom_feed_xml(
                    total_results=1,
                    start_index=0,
                    items_per_page=1,
                    entries_xml=[missing],
                ),
            )
        )
        invalid = fetch_exact_arxiv_version(
            c,
            base,
            1,
            store_dir=store_dir,
            client=only_missing,
            config=config,
            wait_timeout_ms=1000,
        )
        assert invalid["status"] == "invalid_metadata"
        assert invalid["error_class"] == "invalid_metadata"
        assert invalid["entry"] is None

        exact = _atom_client(
            lambda _url: (
                200,
                _atom_feed_xml(
                    total_results=1,
                    start_index=0,
                    items_per_page=1,
                    entries_xml=[valid],
                ),
            )
        )
        matched = fetch_exact_arxiv_version(
            c,
            base,
            1,
            store_dir=store_dir,
            client=exact,
            config=config,
            wait_timeout_ms=1000,
        )
        assert matched["status"] == "matched"
        assert matched["entry"] is not None
    finally:
        c.close()
