"""Offline tests for provider acquisition adapters, budgets, and redaction."""

from __future__ import annotations

import http.client
import json
import mmap
import socket
import struct
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from acquisition.budget import ProviderBudget
from acquisition.github import (
    GitHubAdapter,
    GitHubConfig,
    default_github_https_transport,
    fetch_github_repository,
)
from acquisition.semantic_scholar import (
    HttpRequest,
    HttpResponse,
    SemanticScholarAdapter,
    SemanticScholarConfig,
    default_https_transport,
    fetch_semantic_scholar_citation,
)
from quality.eligibility import FreshnessPolicy
from quality.models import (
    GITHUB_SOURCE,
    MAX_PROVIDER_RESPONSE_BYTES,
    PROVIDER_RATE_LIMITED,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.outcomes import ProviderResponse, semantic_scholar_lookup_path
from quality.storage import (
    allocate_fetch_token,
    get_citation_attempt,
    get_provider_state,
    get_repository_attempt,
    list_citation_observations,
    list_repository_observations,
    provider_wait_until,
    record_arxiv_metadata_observation,
    record_provider_failure,
)
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import dumps_json_strict

NOW = 1_765_000_000_000
SECRET = "semantic-secret-key-9f2c"
GITHUB_SECRET = "github-token-secret-7c41"


def _seed_paper(c: sqlite3.Connection, arxiv_id: str) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?, '2026-12-10', ?, ?, ?, ?, 1, ?, 'cs.LG', ?, ?, ?, ?)""",
            (
                arxiv_id,
                NOW,
                NOW,
                NOW,
                NOW,
                dumps_json_strict(["cs.LG"]),
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                NOW,
                NOW,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?, 1, 'Title', 'Summary', '["Author"]', ?, 'arxiv_api', ?, ?, ?)""",
            (arxiv_id, f"hash_{arxiv_id}", NOW, NOW, NOW),
        )


def _new_store(tmp_path: Path, name: str, arxiv_id: str | None) -> tuple[sqlite3.Connection, dict[str, Path]]:
    store_dir = tmp_path / name / "var"
    data_dir = tmp_path / name / "data"
    assets_dir = tmp_path / name / "assets"
    store_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    assets_dir.mkdir(parents=True, exist_ok=True)
    db_path = store_dir / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store_dir)
    c = conn(db_path=db_path, store_dir=store_dir)
    if arxiv_id is not None:
        _seed_paper(c, arxiv_id)
    return c, {
        "db_path": db_path,
        "store_dir": store_dir,
        "data_dir": data_dir,
        "assets_dir": assets_dir,
    }


def _ss_ok(arxiv_id: str, count: Any) -> HttpResponse:
    return HttpResponse(
        status=200,
        headers={"content-type": "application/json"},
        body=json.dumps(
            {"externalIds": {"ArXiv": arxiv_id}, "citationCount": count}
        ).encode("utf-8"),
    )












def _socket_pair_https_server(monkeypatch: pytest.MonkeyPatch, responder):
    client_sock, server_sock = socket.socketpair()

    def serve() -> None:
        try:
            request_bytes = b""
            while b"\r\n\r\n" not in request_bytes:
                chunk = server_sock.recv(4096)
                if not chunk:
                    return
                request_bytes += chunk
            responder(server_sock)
        except OSError:
            pass
        finally:
            try:
                server_sock.close()
            except OSError:
                pass

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()

    class PairHTTPSConnection(http.client.HTTPConnection):
        def __init__(self, host, port, timeout=None):
            super().__init__(host, port, timeout=timeout)
            self.sock = None

        def connect(self):
            self.sock = client_sock

    monkeypatch.setattr(http.client, "HTTPSConnection", PairHTTPSConnection)
    return thread










def _declare_repo(
    c: sqlite3.Connection,
    arxiv_id: str,
    full_name: str,
    *,
    now_ms: int = NOW,
) -> tuple[int, int]:
    token = allocate_fetch_token(c, now_ms)
    result = record_arxiv_metadata_observation(
        c,
        arxiv_id=arxiv_id,
        version=1,
        now_ms=now_ms,
        comments=f"Code: https://github.com/{full_name}",
        returned_id=f"{arxiv_id}v1",
        fetch_token=token,
    )
    assert result.accepted is True
    key = full_name.lower()
    decl = c.execute(
        """SELECT declaration_id FROM quality_repository_declarations
           WHERE arxiv_id=? AND repo_key=? ORDER BY declaration_id DESC LIMIT 1""",
        (arxiv_id, key),
    ).fetchone()
    assoc = c.execute(
        """SELECT association_id FROM quality_repository_associations
           WHERE arxiv_id=? AND repo_key=? ORDER BY association_id DESC LIMIT 1""",
        (arxiv_id, key),
    ).fetchone()
    assert decl is not None and assoc is not None
    return int(decl["declaration_id"]), int(assoc["association_id"])


def _gh_response(full_name: str, **overrides: Any) -> HttpResponse:
    payload: dict[str, Any] = {
        "full_name": full_name,
        "private": False,
        "visibility": "public",
        "archived": False,
        "stargazers_count": 7,
        "forks_count": 2,
        "pushed_at": "2026-12-01T12:00:00Z",
    }
    payload.update(overrides)
    return HttpResponse(
        status=200,
        headers={"content-type": "application/json"},
        body=json.dumps(payload).encode("utf-8"),
    )

__all__ = [
    name for name in list(globals()) if not name.startswith("__")
]
