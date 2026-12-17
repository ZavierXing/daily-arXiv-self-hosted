"""Offline tests for shared arXiv attempt pacing, producer fencing, and exact backfill."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

import arxiv
import pytest
import requests

from acquisition.arxiv import (
    ARXIV_ATTEMPT_STATE_KEY,
    ARXIV_COOLDOWN_HINT_FILENAME,
    ARXIV_PRODUCER_INTENT_LOCK,
    ARXIV_RUN_PERMIT_LOCK,
    ArxivAttemptConfig,
    ArxivAttemptRejected,
    install_arxiv_attempt_session,
)
from producer.producer import (
    ProducerReport,
    _apply_staged_ingest,
    fetch_exact_arxiv_version,
    fetch_exact_arxiv_versions,
    run_producer,
)
from quality.storage import allocate_fetch_token, record_arxiv_metadata_observation
from storage.config import get_analysis_profile, get_lock_path
from storage.db import conn, write_tx
from storage.locks import acquire_handoff_lock_fd, release_handoff_lock_fd
from storage.migrate import initialize_database
from storage.schema import compute_content_hash
from tests.test_producer import (
    _atom_entry_xml,
    _atom_feed_xml,
    _make_atom_client,
    _parse_query_params,
)

ARXIV_HOST = "https://export.arxiv.org"


class _LocalAdapter(requests.adapters.BaseAdapter):
    def __init__(self, responder: Callable[[str], Any]) -> None:
        super().__init__()
        self.responder = responder
        self.urls: list[str] = []

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        self.urls.append(request.url)
        result = self.responder(request.url)
        if isinstance(result, BaseException):
            raise result
        if len(result) == 2:
            status, payload = result
            headers: dict[str, str] = {}
        else:
            status, payload, headers = result
        resp = requests.Response()
        resp.status_code = status
        resp._content = payload
        resp.headers.update(headers)
        resp.headers.setdefault("Content-Type", "application/atom+xml; charset=utf-8")
        resp.url = request.url
        return resp

    def close(self) -> None:
        pass


def _client_with_adapter(
    responder: Callable[[str], Any],
    *,
    num_retries: int = 0,
    page_size: int = 200,
) -> tuple[arxiv.Client, _LocalAdapter]:
    adapter = _LocalAdapter(responder)
    client = arxiv.Client(page_size=page_size, delay_seconds=0.0, num_retries=num_retries)
    client._session.mount("https://", adapter)
    client._session.mount("http://", adapter)
    return client, adapter


def _store(tmp_path: Path, name: str) -> tuple[sqlite3.Connection, Path, Path]:
    base = tmp_path / name
    store_dir = base / "var"
    store_dir.mkdir(parents=True, exist_ok=True)
    db_path = store_dir / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store_dir)
    return conn(db_path=db_path, store_dir=store_dir), store_dir, db_path


def _seed_version(
    c: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int = 1,
    title: str,
    summary: str,
    authors: list[str],
    published_ms: int,
    updated_ms: int,
    paper_date: str = "2026-12-06",
) -> str:
    content_hash = compute_content_hash(title, summary, authors)
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                arxiv_id,
                paper_date,
                published_ms,
                updated_ms,
                published_ms,
                published_ms,
                version,
                json.dumps(["cs.LG"]),
                "cs.LG",
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                published_ms,
                published_ms,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?,?,?,?,?,?,'arxiv_api',?,?,?)""",
            (
                arxiv_id,
                version,
                title,
                summary,
                json.dumps(authors),
                content_hash,
                published_ms,
                updated_ms,
                published_ms,
            ),
        )
    return content_hash


def _producer_url(client: arxiv.Client, *, max_results: int = 200) -> str:
    search = arxiv.Search(
        query="cat:cs.LG",
        max_results=max_results,
        sort_by=arxiv.SortCriterion.SubmittedDate,
        sort_order=arxiv.SortOrder.Descending,
    )
    return client._format_url(search, 0, max_results)


def _feed(**kwargs: Any) -> tuple[int, bytes]:
    return (
        200,
        _atom_feed_xml(
            total_results=kwargs.get("total_results", 0),
            start_index=kwargs.get("start_index", 0),
            items_per_page=kwargs.get("items_per_page", 200),
            entries_xml=kwargs.get("entries_xml", []),
        ),
    )


def test_task4a_two_page_fence_receipts_and_request_count(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_start = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    t_page1 = datetime(2026, 12, 8, 12, 1, 1, tzinfo=timezone.utc)
    t_page2 = datetime(2026, 12, 8, 12, 1, 2, tzinfo=timezone.utc)
    t_external = datetime(2026, 12, 8, 12, 1, 3, tzinfo=timezone.utc)
    t_flush = datetime(2026, 12, 8, 12, 1, 4, tzinfo=timezone.utc)
    t_end = datetime(2026, 12, 8, 12, 1, 5, tzinfo=timezone.utc)
    pub_ms = int(t_pub.timestamp() * 1000)

    seed_c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_version(
            seed_c,
            arxiv_id="2612.79501",
            title="Page One",
            summary="Abstract One",
            authors=["Alice Researcher"],
            published_ms=pub_ms,
            updated_ms=pub_ms,
        )
        prior_token = allocate_fetch_token(seed_c, pub_ms + 1)
        prior = record_arxiv_metadata_observation(
            seed_c,
            arxiv_id="2612.79501",
            version=1,
            now_ms=pub_ms + 1,
            comments="Code: https://github.com/Org/Old",
            returned_id="2612.79501v1",
            fetch_token=prior_token,
        )
        assert prior.accepted is True
    finally:
        seed_c.close()

    external_done = {"done": False}

    def responder(url: str) -> tuple[int, bytes, dict[str, str]] | tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            if start == 0:
                entry = _atom_entry_xml(
                    "2612.79501v1",
                    "Page One",
                    "Abstract One",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="Code: https://github.com/Org/Old",
                )
            else:
                entry = _atom_entry_xml(
                    "2612.79502v1",
                    "Page Two",
                    "Abstract Two",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="Code: https://github.com/Org/Two",
                )
            return _feed(
                total_results=2, start_index=start, items_per_page=ipp, entries_xml=[entry]
            )
        # After both pages are staged/flushed, a separate connection commits newer
        # metadata removing the page-1 link before the final ingest transaction.
        if not external_done["done"]:
            external_done["done"] = True
            other = conn(db_path=db_path, store_dir=store_dir)
            try:
                ext_ms = int(t_external.timestamp() * 1000)
                token = allocate_fetch_token(other, ext_ms)
                committed = record_arxiv_metadata_observation(
                    other,
                    arxiv_id="2612.79501",
                    version=1,
                    now_ms=ext_ms,
                    comments="No repository link now",
                    returned_id="2612.79501v1",
                    fetch_token=token,
                )
                assert committed.accepted is True
            finally:
                other.close()
        return _feed(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    client, adapter = _make_atom_client(responder, page_size=1)
    import producer.producer as producer_module
    installed_controllers = []
    original_install = producer_module.install_arxiv_attempt_session

    def capture_install(*args: Any, **kwargs: Any):
        controller = original_install(*args, **kwargs)
        installed_controllers.append(controller)
        return controller

    monkeypatch.setattr(
        producer_module, "install_arxiv_attempt_session", capture_install
    )
    times = iter([t_start, t_page1, t_page2, t_flush, t_end])

    def _now() -> datetime:
        try:
            return next(times)
        except StopIteration:
            return t_end

    report = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client,
        now_fn=_now,
    )
    assert external_done["done"] is True
    assert report.papers_inserted >= 1
    assert len(adapter.urls) == 3
    assert len(installed_controllers) == 1
    controller = installed_controllers[0]
    assert not hasattr(client, "_arxiv_attempt_session")
    assert "get" not in client._session.__dict__
    assert len(controller.attempts) == 3
    assert controller.attempts[0].received_at_ms == int(t_page1.timestamp() * 1000)
    assert controller.attempts[1].received_at_ms == int(t_page2.timestamp() * 1000)
    assert controller.attempts[0].fetch_token < controller.attempts[1].fetch_token

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id IN ('2612.79501','2612.79502')"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM paper_versions WHERE arxiv_id IN ('2612.79501','2612.79502')"
        ).fetchone()[0] == 2
        page1_obs = c.execute(
            """SELECT comments, observed_at, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.79501' ORDER BY fetch_token ASC"""
        ).fetchall()
        assert [r["comments"] for r in page1_obs] == [
            "Code: https://github.com/Org/Old",
            "No repository link now",
        ]
        assert int(page1_obs[-1]["observed_at"]) == int(t_external.timestamp() * 1000)
        # Page 1's stale token did not reopen the association or add an observation.
        assert all(
            int(r["observed_at"]) != int(t_flush.timestamp() * 1000)
            for r in page1_obs
        )
        assoc = c.execute(
            """SELECT ended_at FROM quality_repository_associations
               WHERE arxiv_id='2612.79501' AND repo_key='org/old'"""
        ).fetchone()
        assert assoc is not None and assoc["ended_at"] is not None
        page2_obs = c.execute(
            """SELECT comments, observed_at, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.79502' AND version=1"""
        ).fetchone()
        assert page2_obs is not None
        assert page2_obs["comments"] == "Code: https://github.com/Org/Two"
        assert int(page2_obs["observed_at"]) == int(t_page2.timestamp() * 1000)
        assert int(page2_obs["observed_at"]) != int(t_flush.timestamp() * 1000)
        assert int(page2_obs["fetch_token"]) == controller.attempts[1].fetch_token
    finally:
        c.close()


def test_task4a_atom_identity_validation_and_missing_sidecar_guard(
    isolated_env: dict[str, Path],
) -> None:
    from quality.storage import list_repository_associations
    from tests.test_producer import _parse_query_params as _pq

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    modern = _atom_entry_xml(
        "2612.79511v1",
        "Modern URL",
        "Abstract Modern",
        ["cs.LG"],
        t_pub,
        t_pub,
        comment="Code: https://github.com/Org/Modern",
    ).replace(
        "http://arxiv.org/abs/2612.79511v1",
        "https://arxiv.org/abs/2612.79511v1",
    )
    legacy = _atom_entry_xml(
        "quant-ph/0201082v1",
        "Legacy URL",
        "Abstract Legacy",
        ["cs.LG"],
        t_pub,
        t_pub,
        comment="Code: https://github.com/Org/Legacy",
    ).replace(
        "http://arxiv.org/abs/quant-ph/0201082v1",
        "https://arxiv.org/abs/quant-ph/0201082v1",
    )
    foreign = _atom_entry_xml(
        "2612.79513v1",
        "Foreign Authority",
        "Abstract Foreign",
        ["cs.LG"],
        t_pub,
        t_pub,
        comment="Code: https://github.com/Org/Foreign",
    ).replace(
        "<id>http://arxiv.org/abs/2612.79513v1</id>",
        "<id>https://example.invalid/arxiv.org/abs/2612.79513v1</id>",
    )

    def responder(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _pq(url)
        if field_name == "submittedDate":
            return _feed(
                total_results=3,
                start_index=start,
                items_per_page=ipp,
                entries_xml=[modern, legacy, foreign],
            )
        return _feed(total_results=0, start_index=start, items_per_page=ipp)

    client, _adapter = _make_atom_client(responder)
    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client,
        now_fn=lambda: t_run,
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        ids = {
            r["arxiv_id"]
            for r in c.execute(
                "SELECT arxiv_id FROM papers WHERE arxiv_id IN ('2612.79511','quant-ph/0201082','2612.79513')"
            ).fetchall()
        }
        assert ids == {"2612.79511", "quant-ph/0201082", "2612.79513"}
        for aid, repo in (
            ("2612.79511", "org/modern"),
            ("quant-ph/0201082", "org/legacy"),
        ):
            obs = c.execute(
                """SELECT comments, identity_provenance
                   FROM quality_arxiv_metadata_observations
                   WHERE arxiv_id=? AND version=1""",
                (aid,),
            ).fetchall()
            assert len(obs) == 1
            assert obs[0]["identity_provenance"] == "verified_exact"
            assert c.execute(
                """SELECT COUNT(*) FROM quality_repository_declarations
                   WHERE arxiv_id=? AND repo_key=?""",
                (aid, repo),
            ).fetchone()[0] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.79513'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.79513'"
        ).fetchone()[0] == 0
    finally:
        c.close()

    # A staged exact-content row without a matching TEMP sidecar skips evidence writes.
    db2 = isolated_env["root"] / "missing_sidecar" / "store.sqlite3"
    store2 = db2.parent
    initialize_database(db_path=db2, store_dir=store2)
    c2 = conn(db_path=db2, store_dir=store2)
    try:
        pub_ms = int(t_pub.timestamp() * 1000)
        content_hash = _seed_version(
            c2,
            arxiv_id="2612.79520",
            title="Existing",
            summary="Abs",
            authors=["Alice Researcher"],
            published_ms=pub_ms,
            updated_ms=pub_ms,
        )
        token = allocate_fetch_token(c2, pub_ms + 1)
        existing = record_arxiv_metadata_observation(
            c2,
            arxiv_id="2612.79520",
            version=1,
            now_ms=pub_ms + 1,
            comments="Code: https://github.com/Org/Existing",
            returned_id="2612.79520v1",
            fetch_token=token,
        )
        assert existing.accepted is True
        before_obs = c2.execute(
            "SELECT comments, fetch_token FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.79520'"
        ).fetchall()
        assert len(before_obs) == 1
        run_id = "r_no_sidecar"
        with write_tx(c2):
            c2.execute(
                """INSERT INTO staging_papers (
                       run_id, category, arxiv_id, version, title, summary,
                       authors_json, content_hash, arxiv_published_at,
                       arxiv_updated_at, primary_category, categories_json,
                       source_fetched_at, primary_fetched_at
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    run_id,
                    "cs.LG",
                    "2612.79520",
                    1,
                    "Existing",
                    "Abs",
                    '["Alice Researcher"]',
                    content_hash,
                    pub_ms,
                    pub_ms,
                    "cs.LG",
                    '["cs.LG"]',
                    pub_ms + 5,
                    pub_ms + 5,
                ),
            )
        report = ProducerReport(run_id=run_id)
        _apply_staged_ingest(
            c2,
            run_id,
            {},
            get_analysis_profile(),
            pub_ms + 10,
            report,
        )
        after_obs = c2.execute(
            "SELECT comments, fetch_token FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.79520'"
        ).fetchall()
        assert len(after_obs) == 1
        assert after_obs[0]["comments"] == before_obs[0]["comments"]
        associations = list_repository_associations(c2, "2612.79520", 1)
        assert len(associations) == 1
        assert associations[0].ended_at is None
    finally:
        c2.close()


def test_task4b_pinned_retry_manual_redirect_and_query_rejection(tmp_path: Path) -> None:
    c, store_dir, _ = _store(tmp_path, "retry_redirect")
    try:
        config = ArxivAttemptConfig(
            spacing_ms=0,
            timeout_ms=1000,
            cooldown_503_ms=0,
            poll_interval_ms=5,
        )
        # Pinned client retry path: 500 then 200, each actual send has its own token.
        state = {"count": 0}

        def retry_responder(url: str) -> tuple[int, bytes]:
            state["count"] += 1
            if state["count"] == 1:
                return 500, b"server error"
            return _feed(total_results=0, start_index=0, items_per_page=200)

        client, adapter = _client_with_adapter(retry_responder, num_retries=1)
        controller = install_arxiv_attempt_session(
            client, c, store_dir=store_dir, mode="producer", config=config
        )
        url = _producer_url(client)
        feed = client._parse_feed(url, first_page=True)
        assert len(feed.entries) == 0
        assert len(adapter.urls) == 2
        assert len(controller.attempts) == 2
        assert controller.attempts[0].fetch_token < controller.attempts[1].fetch_token
        assert controller.attempts[0].status_code == 500
        assert controller.attempts[1].status_code == 200
        assert controller.last_attempt is not None
        assert controller.last_attempt.fetch_token == controller.attempts[1].fetch_token

        # Approved manual same-host redirect is followed and validated per hop.
        client2, adapter2 = _client_with_adapter(lambda _u: (200, b""), num_retries=0)
        base_url = _producer_url(client2, max_results=200)
        alt_url = _producer_url(client2, max_results=201)
        redirect_state = {"count": 0}

        def redirect_responder(_url: str):
            redirect_state["count"] += 1
            if redirect_state["count"] == 1:
                return 302, b"", {"Location": alt_url}
            return _feed(total_results=0, start_index=0, items_per_page=200)

        adapter2.responder = redirect_responder
        controller2 = install_arxiv_attempt_session(
            client2, c, store_dir=store_dir, mode="producer", config=config
        )
        feed2 = client2._parse_feed(base_url, first_page=True)
        assert len(feed2.entries) == 0
        assert adapter2.urls == [base_url, alt_url]
        assert len(controller2.attempts) == 2
        assert controller2.last_attempt is not None
        assert controller2.last_attempt.url == alt_url

        # Rejected redirect destination is never followed.
        client3, adapter3 = _client_with_adapter(
            lambda _u: (302, b"", {"Location": "https://evil.example/api/query?search_query=cat%3Acs.LG&start=0&max_results=200"}),
            num_retries=0,
        )
        install_arxiv_attempt_session(
            client3, c, store_dir=store_dir, mode="producer", config=config
        )
        with pytest.raises(ArxivAttemptRejected):
            client3._parse_feed(_producer_url(client3), first_page=True)
        assert len(adapter3.urls) == 1

        # Invalid query/host is rejected before any send or token allocation.
        client4, adapter4 = _client_with_adapter(lambda _u: _feed(), num_retries=0)
        controller4 = install_arxiv_attempt_session(
            client4, c, store_dir=store_dir, mode="producer", config=config
        )
        revision_row = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()
        revision_before = int(revision_row[0]) if revision_row is not None else 0
        with pytest.raises(ArxivAttemptRejected):
            controller4.get(
                "https://example.com/api/query?search_query=cat%3Acs.LG&start=0&max_results=200",
                headers={"user-agent": "arxiv.py/2.1.3"},
            )
        with pytest.raises(ArxivAttemptRejected):
            controller4.get(
                "https://export.arxiv.org/api/query?search_query=all%3Afoo&start=0&max_results=200",
                headers={"user-agent": "arxiv.py/2.1.3"},
            )
        assert adapter4.urls == []
        assert c.execute("SELECT revision FROM quality_state WHERE id=1").fetchone()[0] == revision_before
    finally:
        c.close()


def test_task4b_exact_backfill_identity_and_exact_returned_entry(tmp_path: Path) -> None:
    c, store_dir, _ = _store(tmp_path, "exact_backfill")
    try:
        config = ArxivAttemptConfig(spacing_ms=0, timeout_ms=1000, poll_interval_ms=5)
        t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        matched_entry = _atom_entry_xml(
            "2612.79521v1",
            "Exact Paper",
            "Exact Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
            comment="Code: https://github.com/Org/Exact",
        ).replace(
            "http://arxiv.org/abs/2612.79521v1",
            "https://arxiv.org/abs/2612.79521v1",
        )

        seen_urls: list[str] = []

        def matched_responder(url: str) -> tuple[int, bytes]:
            seen_urls.append(url)
            return _feed(
                total_results=1, start_index=0, items_per_page=1, entries_xml=[matched_entry]
            )

        client, adapter = _client_with_adapter(matched_responder)
        result = fetch_exact_arxiv_version(
            c,
            "2612.79521",
            1,
            store_dir=store_dir,
            client=client,
            config=config,
            wait_timeout_ms=1000,
            clock_ms=lambda: 1_765_000_000_000 + 77,
        )
        assert result["status"] == "matched"
        assert result["entry"]["arxiv_id"] == "2612.79521"
        assert result["entry"]["version"] == 1
        assert result["entry"]["comments"] == "Code: https://github.com/Org/Exact"
        assert result["fetch_token"] is not None
        assert result["received_at_ms"] == 1_765_000_000_000 + 77
        assert len(adapter.urls) == 1
        query = parse_qs(urlparse(adapter.urls[0]).query)
        assert query["id_list"] == ["2612.79521v1"]
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM paper_versions").fetchone()[0] == 0

        # A mismatched returned version is not accepted as the requested version.
        wrong_version = _atom_entry_xml(
            "2612.79521v2",
            "Wrong Version",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
        )
        client2, _ = _client_with_adapter(
            lambda _u: _feed(
                total_results=1, start_index=0, items_per_page=1, entries_xml=[wrong_version]
            )
        )
        mismatch = fetch_exact_arxiv_version(
            c,
            "2612.79521",
            1,
            store_dir=store_dir,
            client=client2,
            config=config,
            wait_timeout_ms=1000,
        )
        assert mismatch["status"] == "mismatched_entry"
        assert mismatch["entry"] is None

        # Foreign-authority Atom identity is rejected by the ingestion parser.
        foreign = _atom_entry_xml(
            "2612.79522v1",
            "Foreign",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
        ).replace(
            "<id>http://arxiv.org/abs/2612.79522v1</id>",
            "<id>https://example.invalid/arxiv.org/abs/2612.79522v1</id>",
        )
        client3, _ = _client_with_adapter(
            lambda _u: _feed(
                total_results=1, start_index=0, items_per_page=1, entries_xml=[foreign]
            )
        )
        invalid = fetch_exact_arxiv_version(
            c,
            "2612.79522",
            1,
            store_dir=store_dir,
            client=client3,
            config=config,
            wait_timeout_ms=1000,
        )
        assert invalid["status"] == "invalid_identity"
        assert invalid["entry"] is None

        with pytest.raises(ValueError):
            fetch_exact_arxiv_versions(
                c,
                ["2612.79521"],
                store_dir=store_dir,
                client=client,
                config=config,
            )
    finally:
        c.close()


def test_task4b_cooldown_priority_stalled_backfill_and_owner_exit(tmp_path: Path) -> None:
    c, store_dir, db_path = _store(tmp_path, "pacing")
    try:
        config = ArxivAttemptConfig(
            spacing_ms=0,
            timeout_ms=500,
            backfill_wait_ms=800,
            cooldown_429_ms=60_000,
            poll_interval_ms=5,
        )
        # 429 response persists a durable cooldown shared by other processes.
        client429, _ = _client_with_adapter(
            lambda _u: (429, b"", {"Retry-After": "1"})
        )
        controller = install_arxiv_attempt_session(
            client429, c, store_dir=store_dir, mode="producer", config=config
        )
        response = controller.get(
            _producer_url(client429), headers={"user-agent": "arxiv.py/2.1.3"}
        )
        assert response.status_code == 429
        state = json.loads(
            c.execute(
                "SELECT value FROM schema_meta WHERE key=?", (ARXIV_ATTEMPT_STATE_KEY,)
            ).fetchone()[0]
        )
        assert state["cooldown_until_ms"] > int(time.time() * 1000)

        # Backfill waits for cooldown only until its permit deadline, then exits unsent.
        client_bf, adapter_bf = _client_with_adapter(lambda _u: _feed())
        started = time.monotonic()
        cooled = fetch_exact_arxiv_version(
            c,
            "2612.79530",
            1,
            store_dir=store_dir,
            client=client_bf,
            config=config,
            wait_timeout_ms=120,
        )
        elapsed = time.monotonic() - started
        assert cooled["status"] == "timeout"
        assert adapter_bf.urls == []
        assert elapsed < 0.5

        # Clear cooldown then verify live producer intent prevents a new backfill send.
        with write_tx(c):
            c.execute(
                """INSERT INTO schema_meta(key, value) VALUES (?, ?)
                   ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                (
                    ARXIV_ATTEMPT_STATE_KEY,
                    json.dumps(
                        {
                            "next_permitted_at_ms": 0,
                            "cooldown_until_ms": 0,
                            "active_mode": None,
                            "active_token": None,
                            "active_until_ms": 0,
                        }
                    ),
                ),
            )
        intent_fd = acquire_handoff_lock_fd(
            get_lock_path(ARXIV_PRODUCER_INTENT_LOCK, store_dir=store_dir),
            store_dir=store_dir,
            deadline_mono=None,
        )
        try:
            client_prio, adapter_prio = _client_with_adapter(lambda _u: _feed())
            started = time.monotonic()
            blocked = fetch_exact_arxiv_version(
                c,
                "2612.79531",
                1,
                store_dir=store_dir,
                client=client_prio,
                config=config,
                wait_timeout_ms=120,
            )
            elapsed = time.monotonic() - started
            assert blocked["status"] == "timeout"
            assert adapter_prio.urls == []
            assert elapsed < 0.5
        finally:
            release_handoff_lock_fd(intent_fd)

        # Stalled backfill send is cancelled at its permit deadline.
        client_slow, adapter_slow = _client_with_adapter(lambda _u: (time.sleep(0.4), _feed())[1])
        started = time.monotonic()
        stalled = fetch_exact_arxiv_version(
            c,
            "2612.79532",
            1,
            store_dir=store_dir,
            client=client_slow,
            config=config,
            wait_timeout_ms=120,
        )
        elapsed = time.monotonic() - started
        assert stalled["status"] == "timeout"
        assert elapsed < 0.4
        assert len(adapter_slow.urls) == 1

        # Owner process exit releases intent/permit so another process can fetch.
        ready_file = tmp_path / "owner_ready"
        script = f"""
import json, sys, time
from pathlib import Path
sys.path.insert(0, {str(Path.cwd())!r})
import arxiv, requests
from storage.db import conn
from acquisition.arxiv import ArxivAttemptConfig, install_arxiv_attempt_session
class SlowAdapter(requests.adapters.BaseAdapter):
    def send(self, request, **kwargs):
        Path({str(ready_file)!r}).write_text("ready")
        time.sleep(30)
        raise RuntimeError("owner killed")
    def close(self):
        pass
c = conn(db_path={str(db_path)!r}, store_dir={str(store_dir)!r})
client = arxiv.Client(page_size=200, delay_seconds=0.0, num_retries=0)
client._session.mount("https://", SlowAdapter())
config = ArxivAttemptConfig(spacing_ms=0, timeout_ms=500, poll_interval_ms=5)
install_arxiv_attempt_session(client, c, store_dir={str(store_dir)!r}, mode="producer", config=config)
url = "https://export.arxiv.org/api/query?search_query=cat%3Acs.LG&id_list=&sortBy=relevance&sortOrder=descending&start=0&max_results=200"
try:
    client._session.get(url, headers={{"user-agent": "arxiv.py/2.1.3"}})
except BaseException:
    pass
"""
        proc = subprocess.Popen([sys.executable, "-c", script])
        try:
            deadline = time.monotonic() + 10
            while not ready_file.exists():
                if time.monotonic() > deadline or proc.poll() is not None:
                    raise AssertionError("owner process did not reach send")
                time.sleep(0.01)
            client_owner, adapter_owner = _client_with_adapter(lambda _u: _feed())
            while_busy = fetch_exact_arxiv_version(
                c,
                "2612.79533",
                1,
                store_dir=store_dir,
                client=client_owner,
                config=config,
                wait_timeout_ms=100,
            )
            assert while_busy["status"] == "timeout"
            assert adapter_owner.urls == []
        finally:
            proc.kill()
            proc.wait(timeout=10)
        time.sleep(0.05)
        client_after, adapter_after = _client_with_adapter(lambda _u: _feed())
        after_exit = fetch_exact_arxiv_version(
            c,
            "2612.79533",
            1,
            store_dir=store_dir,
            client=client_after,
            config=config,
            wait_timeout_ms=1000,
        )
        assert after_exit["status"] in ("matched", "missing_exact_entry")
        assert len(adapter_after.urls) == 1
    finally:
        c.close()


def test_task4a_rejected_metadata_refresh_preserves_link_then_valid_removal_closes(
    isolated_env: dict[str, Path],
) -> None:
    from quality.models import MAX_ARXIV_COMMENTS_LENGTH
    from tests.test_producer import _parse_query_params as _pq

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)

    def _run(comments: str, t_run: datetime):
        def responder(url: str):
            _, field_name, _, _, start, ipp = _pq(url)
            if field_name == "submittedDate":
                entry = _atom_entry_xml(
                    "2612.79540v1",
                    "Refresh Paper",
                    "Refresh Abstract",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment=comments,
                )
                return _feed(
                    total_results=1,
                    start_index=start,
                    items_per_page=ipp,
                    entries_xml=[entry],
                )
            return _feed(total_results=0, start_index=start, items_per_page=ipp)

        client, _ = _make_atom_client(responder)
        run_producer(
            db_path=db_path,
            store_dir=store_dir,
            categories=["cs.LG"],
            update_strategy="range",
            client_factory=lambda _cfg: client,
            now_fn=lambda: t_run,
        )

    _run("Code: https://github.com/Org/Preserved", t1)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        before = c.execute(
            """SELECT comments, fetch_token FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.79540' ORDER BY fetch_token ASC"""
        ).fetchall()
        assert len(before) == 1
        assoc_before = c.execute(
            """SELECT association_id, ended_at FROM quality_repository_associations
               WHERE arxiv_id='2612.79540' AND repo_key='org/preserved'"""
        ).fetchone()
        assert assoc_before is not None and assoc_before["ended_at"] is None
    finally:
        c.close()

    # Bounded comment field is rejected rather than treated as an absent link.
    _run(
        "Code: https://github.com/Org/Preserved " + "x" * MAX_ARXIV_COMMENTS_LENGTH,
        t2,
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        after_reject = c.execute(
            """SELECT comments, fetch_token FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.79540' ORDER BY fetch_token ASC"""
        ).fetchall()
        assert len(after_reject) == 1
        assert after_reject[0]["comments"] == "Code: https://github.com/Org/Preserved"
        assoc = c.execute(
            """SELECT ended_at FROM quality_repository_associations
               WHERE arxiv_id='2612.79540' AND repo_key='org/preserved'"""
        ).fetchone()
        assert assoc is not None and assoc["ended_at"] is None
    finally:
        c.close()

    # Complete valid refresh that removes the link still ends the association.
    _run("No repository link in final version.", t3)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        final = c.execute(
            """SELECT comments FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.79540' ORDER BY fetch_token ASC"""
        ).fetchall()
        assert [r["comments"] for r in final] == [
            "Code: https://github.com/Org/Preserved",
            "No repository link in final version.",
        ]
        assoc = c.execute(
            """SELECT ended_at FROM quality_repository_associations
               WHERE arxiv_id='2612.79540' AND repo_key='org/preserved'"""
        ).fetchone()
        assert assoc is not None and assoc["ended_at"] is not None
    finally:
        c.close()


def test_task4b_backfill_rejects_truncated_bozo_feed_and_missing_receipt(
    tmp_path: Path,
) -> None:
    c, store_dir, _ = _store(tmp_path, "bozo_backfill")
    try:
        config = ArxivAttemptConfig(spacing_ms=0, timeout_ms=1000, poll_interval_ms=5)
        t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        entry = _atom_entry_xml(
            "2612.79550v1",
            "Complete Entry",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
        )
        complete = _atom_feed_xml(
            total_results=1, start_index=0, items_per_page=1, entries_xml=[entry]
        )
        truncated = complete[: complete.rfind(b"</feed>")]
        client_trunc, _ = _client_with_adapter(lambda _u: (200, truncated))
        result = fetch_exact_arxiv_version(
            c,
            "2612.79550",
            1,
            store_dir=store_dir,
            client=client_trunc,
            config=config,
            wait_timeout_ms=1000,
        )
        assert result["status"] == "protocol_error"
        assert result["error_class"] == "malformed_feed"
        assert result["entry"] is None

        client_ok, _ = _client_with_adapter(lambda _u: (200, complete))
        ok = fetch_exact_arxiv_version(
            c,
            "2612.79550",
            1,
            store_dir=store_dir,
            client=client_ok,
            config=config,
            wait_timeout_ms=1000,
        )
        assert ok["status"] == "matched"
        assert ok["entry"]["arxiv_id"] == "2612.79550"

        # A feed returned without a controller receipt is rejected.
        client_missing, _ = _client_with_adapter(lambda _u: (200, complete))
        original_parse = client_missing._parse_feed

        def no_session_parse(url, first_page=True, _try_index=0):
            return __import__("feedparser").parse(complete)

        client_missing._parse_feed = no_session_parse
        missing = fetch_exact_arxiv_version(
            c,
            "2612.79550",
            1,
            store_dir=store_dir,
            client=client_missing,
            config=config,
            wait_timeout_ms=1000,
        )
        assert missing["status"] == "protocol_error"
        assert missing["error_class"] == "missing_receipt"

        # Over-limit optional metadata is rejected before accepting the exact entry.
        from quality.models import MAX_ARXIV_COMMENTS_LENGTH

        bad_entry = _atom_entry_xml(
            "2612.79550v1",
            "Complete Entry",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
            comment="x" * (MAX_ARXIV_COMMENTS_LENGTH + 1),
        )
        client_bad, _ = _client_with_adapter(
            lambda _u: _feed(
                total_results=1,
                start_index=0,
                items_per_page=1,
                entries_xml=[bad_entry],
            )
        )
        invalid_meta = fetch_exact_arxiv_version(
            c,
            "2612.79550",
            1,
            store_dir=store_dir,
            client=client_bad,
            config=config,
            wait_timeout_ms=1000,
        )
        assert invalid_meta["status"] == "invalid_metadata"
        assert invalid_meta["error_class"] == "invalid_metadata"
        assert invalid_meta["entry"] is None

        # Empty feeds and duplicate exact entries have stable outcomes.
        client_empty, _ = _client_with_adapter(lambda _u: _feed())
        empty = fetch_exact_arxiv_version(
            c,
            "2612.79550",
            1,
            store_dir=store_dir,
            client=client_empty,
            config=config,
            wait_timeout_ms=1000,
        )
        assert empty["status"] == "missing_exact_entry"
        duplicate_xml = _atom_entry_xml(
            "2612.79551v1",
            "Duplicate Entry",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
        )
        client_dup, _ = _client_with_adapter(
            lambda _u: _feed(
                total_results=2,
                start_index=0,
                items_per_page=2,
                entries_xml=[duplicate_xml, duplicate_xml],
            )
        )
        duplicate = fetch_exact_arxiv_version(
            c,
            "2612.79551",
            1,
            store_dir=store_dir,
            client=client_dup,
            config=config,
            wait_timeout_ms=1000,
        )
        assert duplicate["status"] == "duplicate_entry"

        # Duplicate exact identities are counted before metadata screening.
        valid_mixed = _atom_entry_xml(
            "2612.79552v1",
            "Duplicate Mixed",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
        )
        invalid_mixed = _atom_entry_xml(
            "2612.79552v1",
            "Duplicate Mixed",
            "Abstract",
            ["cs.LG"],
            t_pub,
            t_pub,
            comment="x" * (MAX_ARXIV_COMMENTS_LENGTH + 1),
        )
        for entries_xml in (
            [valid_mixed, invalid_mixed],
            [invalid_mixed, valid_mixed],
        ):
            client_mixed, _ = _client_with_adapter(
                lambda _u, _entries=entries_xml: _feed(
                    total_results=2,
                    start_index=0,
                    items_per_page=2,
                    entries_xml=_entries,
                )
            )
            mixed = fetch_exact_arxiv_version(
                c,
                "2612.79552",
                1,
                store_dir=store_dir,
                client=client_mixed,
                config=config,
                wait_timeout_ms=1000,
            )
            assert mixed["status"] == "duplicate_entry"
            assert mixed["error_class"] == "duplicate_exact_entry"
            assert mixed["entry"] is None
    finally:
        c.close()


def test_task4b_admission_deadlines_send_supervision_and_reused_client(tmp_path: Path) -> None:
    c, store_dir, db_path = _store(tmp_path, "deadlines")
    try:
        config = ArxivAttemptConfig(spacing_ms=0, timeout_ms=500, poll_interval_ms=5)

        # Independent writer holds SQLite write lock for 380ms; 90ms permit wait exits near deadline.
        import threading

        release = threading.Event()
        locked = threading.Event()

        def hold_write():
            other = conn(db_path=db_path, store_dir=store_dir)
            try:
                with write_tx(other):
                    locked.set()
                    release.wait(1.0)
            finally:
                other.close()

        writer = threading.Thread(target=hold_write, daemon=True)
        writer.start()
        assert locked.wait(timeout=1.0)
        revision_row = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()
        revision_before = int(revision_row[0]) if revision_row is not None else 0
        client_contended, adapter_contended = _client_with_adapter(lambda _u: _feed())
        started = time.monotonic()
        contended = fetch_exact_arxiv_version(
            c,
            "2612.79560",
            1,
            store_dir=store_dir,
            client=client_contended,
            config=config,
            wait_timeout_ms=90,
        )
        elapsed = time.monotonic() - started
        release.set()
        writer.join(timeout=1.0)
        assert contended["status"] == "timeout"
        assert adapter_contended.urls == []
        assert elapsed < 0.25
        revision_after_row = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()
        revision_after = (
            int(revision_after_row[0]) if revision_after_row is not None else 0
        )
        assert revision_after == revision_before
        state_row = c.execute(
            "SELECT value FROM schema_meta WHERE key=?", (ARXIV_ATTEMPT_STATE_KEY,)
        ).fetchone()
        if state_row is not None:
            state = json.loads(state_row[0])
            assert state["active_token"] is None
            assert state["next_permitted_at_ms"] == 0

        # 55ms per-attempt timeout under 500ms backfill wait stops the 130ms simulated send.
        def slow_send(_url: str) -> tuple[int, bytes]:
            time.sleep(0.13)
            return _feed()

        client_sim, adapter_sim = _client_with_adapter(slow_send)
        fast_config = ArxivAttemptConfig(
            spacing_ms=0, timeout_ms=55, backfill_wait_ms=500, poll_interval_ms=5
        )
        started = time.monotonic()
        simulated = fetch_exact_arxiv_version(
            c,
            "2612.79561",
            1,
            store_dir=store_dir,
            client=client_sim,
            config=fast_config,
            wait_timeout_ms=500,
        )
        elapsed = time.monotonic() - started
        assert simulated["status"] == "timeout"
        assert elapsed < 0.35
        assert len(adapter_sim.urls) == 1
        state = json.loads(
            c.execute(
                "SELECT value FROM schema_meta WHERE key=?", (ARXIV_ATTEMPT_STATE_KEY,)
            ).fetchone()[0]
        )
        assert state["active_token"] is None

        # Reusing one client across two exact lookups succeeds with one send/token each.
        lookups: list[str] = []

        def responsive(url: str) -> tuple[int, bytes]:
            lookups.append(url)
            t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
            query_id = parse_qs(urlparse(url).query)["id_list"][0]
            base, ver = query_id.split("v")
            entry = _atom_entry_xml(
                f"{base}v{ver}", "Reuse", "Abstract", ["cs.LG"], t_pub, t_pub
            )
            return _feed(
                total_results=1,
                start_index=0,
                items_per_page=1,
                entries_xml=[entry],
            )

        reuse_client, reuse_adapter = _client_with_adapter(responsive)
        one = fetch_exact_arxiv_version(
            c,
            "2612.79562",
            1,
            store_dir=store_dir,
            client=reuse_client,
            config=ArxivAttemptConfig(spacing_ms=0, timeout_ms=1000, poll_interval_ms=5),
            wait_timeout_ms=1000,
        )
        two = fetch_exact_arxiv_version(
            c,
            "2612.79562",
            1,
            store_dir=store_dir,
            client=reuse_client,
            config=ArxivAttemptConfig(spacing_ms=0, timeout_ms=1000, poll_interval_ms=5),
            wait_timeout_ms=1000,
        )
        assert one["status"] == "matched"
        assert two["status"] == "matched"
        assert len(reuse_adapter.urls) == 2
        assert one["fetch_token"] != two["fetch_token"]
        assert "get" not in reuse_client._session.__dict__
        assert not hasattr(reuse_client, "_arxiv_attempt_session")

        # Two producer runs and a producer-to-backfill transition on one client.
        t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
        run_urls: list[str] = []

        def producer_responder(url: str):
            run_urls.append(url)
            if "id_list=" in url and "id_list=&" not in url:
                return responsive(url)
            _, field_name, _, _, start, ipp = _parse_query_params(url)
            if field_name == "submittedDate":
                entry = _atom_entry_xml(
                    "2612.79563v1",
                    "Producer Reuse",
                    "Abstract",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                )
                return _feed(
                    total_results=1,
                    start_index=start,
                    items_per_page=ipp,
                    entries_xml=[entry],
                )
            return _feed(total_results=0, start_index=start, items_per_page=ipp)

        shared_client, shared_adapter = _make_atom_client(producer_responder)
        for _ in range(2):
            run_producer(
                db_path=db_path,
                store_dir=store_dir,
                categories=["cs.LG"],
                update_strategy="range",
                client_factory=lambda _cfg: shared_client,
                now_fn=lambda: t_run,
            )
            assert "get" not in shared_client._session.__dict__
            assert not hasattr(shared_client, "_arxiv_attempt_session")
        before_backfill = len(shared_adapter.urls)
        after_producer = fetch_exact_arxiv_version(
            c,
            "2612.79563",
            1,
            store_dir=store_dir,
            client=shared_client,
            config=ArxivAttemptConfig(spacing_ms=0, timeout_ms=1000, poll_interval_ms=5),
            wait_timeout_ms=1000,
        )
        assert after_producer["status"] == "matched"
        assert len(shared_adapter.urls) == before_backfill + 1
        assert "get" not in shared_client._session.__dict__
    finally:
        c.close()


def test_task4b_worker_thread_trickling_body_and_header_cooldowns(tmp_path: Path) -> None:
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading

    def _run_loopback_server(handler_cls):
        srv = HTTPServer(("127.0.0.1", 0), handler_cls)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        return srv

    # Real loopback steady body trickle on a worker thread must time out at per-attempt timeout.
    class TrickleHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = b'<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"></feed>'
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml")
            self.send_header("Content-Length", str(len(body) + 1000))
            self.end_headers()
            try:
                for idx in range(40):
                    self.wfile.write(b"x" * 5)
                    self.wfile.flush()
                    time.sleep(0.02)
            except OSError:
                pass

        def log_message(self, *args):
            pass

    trickle_srv = _run_loopback_server(TrickleHandler)
    try:
        port = trickle_srv.server_port

        class LocalClient(arxiv.Client):
            def _format_url(self, search, start, page_size):
                base = super()._format_url(search, start, page_size)
                return f"http://127.0.0.1:{port}/api/query?" + urlparse(base).query

        local_client = LocalClient(page_size=1, delay_seconds=0.0, num_retries=0)
        # A subclass URL alone is not an approved origin; binding must be explicit.
        probe_conn, probe_store, _ = _store(tmp_path, "unbound_loopback")
        try:
            unbound_probe = LocalClient(page_size=1, delay_seconds=0.0, num_retries=0)
            unbound = fetch_exact_arxiv_version(
                probe_conn,
                "2612.79569",
                1,
                store_dir=probe_store,
                client=unbound_probe,
                config=ArxivAttemptConfig(spacing_ms=0, timeout_ms=100, poll_interval_ms=5),
                wait_timeout_ms=100,
            )
            assert unbound["status"] == "rejected"
        finally:
            probe_conn.close()
        init_conn, store_dir, db_path = _store(tmp_path, "worker_trickle")
        init_conn.close()
        config = ArxivAttemptConfig(
            spacing_ms=0, timeout_ms=100, backfill_wait_ms=150, poll_interval_ms=5
        )
        box: dict[str, Any] = {}

        def run():
            worker_conn = conn(db_path=db_path, store_dir=store_dir)
            try:
                started = time.monotonic()
                box["result"] = fetch_exact_arxiv_version(
                    worker_conn,
                    "2612.79570",
                    1,
                    store_dir=store_dir,
                    client=local_client,
                    config=config,
                    wait_timeout_ms=150,
                    loopback_origin=f"http://127.0.0.1:{port}",
                )
                box["elapsed"] = time.monotonic() - started
            finally:
                worker_conn.close()

        worker = threading.Thread(target=run)
        worker.start()
        worker.join(timeout=3)
        assert not worker.is_alive()
        assert box["result"]["status"] == "timeout"
        assert box["elapsed"] < 0.35
    finally:
        trickle_srv.shutdown()
        trickle_srv.server_close()

    # Stalled 429 header block persists its explicit Retry-After wait before body stalls.
    class Stall429Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(429)
            self.send_header("Retry-After", "1")
            self.send_header("Content-Length", "100")
            self.end_headers()
            try:
                self.wfile.flush()
                time.sleep(0.4)
            except OSError:
                pass

        def log_message(self, *args):
            pass

    stall_srv = _run_loopback_server(Stall429Handler)
    try:
        port = stall_srv.server_port

        class StallClient(arxiv.Client):
            def _format_url(self, search, start, page_size):
                base = super()._format_url(search, start, page_size)
                return f"http://127.0.0.1:{port}/api/query?" + urlparse(base).query

        stall_client = StallClient(page_size=1, delay_seconds=0.0, num_retries=0)
        c, store_dir, _ = _store(tmp_path, "stall_429")
        try:
            config = ArxivAttemptConfig(
                spacing_ms=0,
                timeout_ms=1000,
                cooldown_429_ms=60_000,
                poll_interval_ms=5,
            )
            started = time.monotonic()
            result = fetch_exact_arxiv_version(
                c,
                "2612.79571",
                1,
                store_dir=store_dir,
                client=stall_client,
                config=config,
                wait_timeout_ms=1000,
                loopback_origin=f"http://127.0.0.1:{port}",
            )
            elapsed = time.monotonic() - started
            assert elapsed < 0.5
            assert result["status"] == "rate_limited"
            assert result["retry_after_ms"] == 1000
            state = json.loads(
                c.execute(
                    "SELECT value FROM schema_meta WHERE key=?",
                    (ARXIV_ATTEMPT_STATE_KEY,),
                ).fetchone()[0]
            )
            assert state["cooldown_until_ms"] > int(time.time() * 1000)
            # A second backfill attempt respects the persisted wait and exits unsent.
            class _BoomAdapter(requests.adapters.BaseAdapter):
                def __init__(self):
                    super().__init__()
                    self.urls = []

                def send(self, request, **kwargs):
                    self.urls.append(request.url)
                    raise AssertionError("should not send during cooldown")

                def close(self):
                    pass

            client2, adapter2 = _client_with_adapter(lambda _u: _feed())
            blocked = fetch_exact_arxiv_version(
                c,
                "2612.79572",
                1,
                store_dir=store_dir,
                client=client2,
                config=config,
                wait_timeout_ms=80,
            )
            assert blocked["status"] == "timeout"
            assert adapter2.urls == []
        finally:
            c.close()
    finally:
        stall_srv.shutdown()
        stall_srv.server_close()

    # Malformed Retry-After falls back to configured cooldown and clears active token.
    c, store_dir, _ = _store(tmp_path, "malformed_retry")
    try:
        config = ArxivAttemptConfig(
            spacing_ms=0,
            timeout_ms=1000,
            cooldown_429_ms=7000,
            poll_interval_ms=5,
        )
        client_bad, _ = _client_with_adapter(
            lambda _u: (429, b"", {"Retry-After": "NaN"})
        )
        result = fetch_exact_arxiv_version(
            c,
            "2612.79573",
            1,
            store_dir=store_dir,
            client=client_bad,
            config=config,
            wait_timeout_ms=1000,
        )
        assert result["status"] == "rate_limited"
        assert result["retry_after_ms"] == 7000
        state = json.loads(
            c.execute(
                "SELECT value FROM schema_meta WHERE key=?", (ARXIV_ATTEMPT_STATE_KEY,)
            ).fetchone()[0]
        )
        assert state["active_token"] is None
        assert state["cooldown_until_ms"] > int(time.time() * 1000) + 1000
    finally:
        c.close()



def test_task4b_503_stalled_body_and_http_date_retry_after_use_receipt_clock(
    tmp_path: Path,
) -> None:
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from datetime import timedelta
    import threading

    fixed_now = 1_765_000_000_000

    class Stall503Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(503)
            retry_at = datetime.fromtimestamp(
                (fixed_now + 12_000) / 1000.0, tz=timezone.utc
            )
            self.send_header(
                "Retry-After",
                retry_at.strftime("%a, %d %b %Y %H:%M:%S GMT"),
            )
            self.send_header("Content-Length", "100")
            self.end_headers()
            try:
                self.wfile.flush()
                time.sleep(0.4)
            except OSError:
                pass

        def log_message(self, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), Stall503Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        port = srv.server_port

        class StallClient(arxiv.Client):
            def _format_url(self, search, start, page_size):
                base = super()._format_url(search, start, page_size)
                return f"http://127.0.0.1:{port}/api/query?" + urlparse(base).query

        c, store_dir, _ = _store(tmp_path, "stall_503")
        try:
            client = StallClient(page_size=1, delay_seconds=0.0, num_retries=0)
            config = ArxivAttemptConfig(
                spacing_ms=0,
                timeout_ms=1000,
                cooldown_503_ms=5000,
                poll_interval_ms=5,
            )
            started = time.monotonic()
            result = fetch_exact_arxiv_version(
                c,
                "2612.79580",
                1,
                store_dir=store_dir,
                client=client,
                config=config,
                wait_timeout_ms=1000,
                clock_ms=lambda: fixed_now,
                state_clock_ms=lambda: fixed_now,
                loopback_origin=f"http://127.0.0.1:{port}",
            )
            assert time.monotonic() - started < 0.5
            assert result["status"] == "rate_limited"
            assert result["retry_after_ms"] == 12_000
            state = json.loads(
                c.execute(
                    "SELECT value FROM schema_meta WHERE key=?",
                    (ARXIV_ATTEMPT_STATE_KEY,),
                ).fetchone()[0]
            )
            assert state["active_token"] is None
            assert state["cooldown_until_ms"] == fixed_now + 12_000
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_task4b_session_reinstall_restores_original_hook(tmp_path: Path) -> None:
    from acquisition.arxiv import arxiv_attempt_session

    client, adapter = _client_with_adapter(lambda _u: _feed())
    c, store_dir, _ = _store(tmp_path, "reinstall")
    try:
        config = ArxivAttemptConfig(spacing_ms=0, timeout_ms=500, poll_interval_ms=5)
        first = install_arxiv_attempt_session(
            client, c, store_dir=store_dir, mode="backfill", config=config
        )
        second = install_arxiv_attempt_session(
            client, c, store_dir=store_dir, mode="backfill", config=config
        )
        assert getattr(client, "_arxiv_attempt_session") is second
        assert client._session.get.__self__ is second
        first.restore()
        assert getattr(client, "_arxiv_attempt_session") is second
        second.restore()
        assert not hasattr(client, "_arxiv_attempt_session")
        assert "get" not in client._session.__dict__
        with arxiv_attempt_session(
            client,
            c,
            store_dir=store_dir,
            mode="backfill",
            config=config,
            loopback_origin=("http", "127.0.0.1", 12345),
        ) as controller:
            assert controller.extra_loopback_origin == ("http", "127.0.0.1", 12345)
            assert client._session.get.__self__ is controller
        assert "get" not in client._session.__dict__
        assert not hasattr(client, "_arxiv_attempt_session")
        with pytest.raises(ValueError):
            with arxiv_attempt_session(
                client,
                c,
                store_dir=store_dir,
                mode="backfill",
                config=config,
                loopback_origin=("http", "__loopback__", None),
            ):
                pass
        assert not hasattr(client, "_arxiv_attempt_session")
        assert "get" not in client._session.__dict__
        assert adapter.urls == []
    finally:
        c.close()


def test_task4b_header_cooldown_survives_post_dispatch_writer_contention(
    tmp_path: Path,
) -> None:
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading

    for status, action in ((429, "rate"), (503, "service")):
        dispatch_event = threading.Event()
        writer_locked = threading.Event()
        release_writer = threading.Event()

        class ContentionHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                dispatch_event.set()
                writer_locked.wait(timeout=2.0)
                self.send_response(status)
                self.send_header("Retry-After", "2")
                self.send_header("Content-Length", "100")
                self.end_headers()
                try:
                    self.wfile.flush()
                    time.sleep(0.5)
                except OSError:
                    pass

            def log_message(self, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), ContentionHandler)
        port = server.server_port
        threading.Thread(target=server.serve_forever, daemon=True).start()
        init_conn, store_dir, db_path = _store(tmp_path, f"contention_{status}")
        init_conn.close()

        def hold_post_dispatch_write():
            other = conn(db_path=db_path, store_dir=store_dir)
            try:
                assert dispatch_event.wait(timeout=2.0)
                with write_tx(other):
                    writer_locked.set()
                    release_writer.wait(3.0)
            finally:
                other.close()

        writer = threading.Thread(
            target=hold_post_dispatch_write, daemon=True
        )
        writer.start()
        try:
            class ContentionClient(arxiv.Client):
                def _format_url(self, search, start, page_size):
                    base = super()._format_url(search, start, page_size)
                    return (
                        f"http://127.0.0.1:{port}/api/query?"
                        + urlparse(base).query
                    )

            config = ArxivAttemptConfig(
                spacing_ms=0,
                timeout_ms=200,
                backfill_wait_ms=300,
                cooldown_429_ms=60_000,
                cooldown_503_ms=10_000,
                poll_interval_ms=5,
            )
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                client = ContentionClient(
                    page_size=1, delay_seconds=0.0, num_retries=0
                )
                started = time.monotonic()
                result = fetch_exact_arxiv_version(
                    c,
                    f"2612.7959{1 if status == 429 else 2}",
                    1,
                    store_dir=store_dir,
                    client=client,
                    config=config,
                    wait_timeout_ms=300,
                    loopback_origin=f"http://127.0.0.1:{port}",
                )
                elapsed = time.monotonic() - started
                assert dispatch_event.is_set()
                assert writer_locked.is_set()
                assert elapsed < 0.55, (status, elapsed)
                assert result["status"] != "matched"

                # Permit is released even while the independent writer still
                # holds SQLite and the first settlement transaction failed.
                permit_fd = acquire_handoff_lock_fd(
                    get_lock_path(ARXIV_RUN_PERMIT_LOCK, store_dir=store_dir),
                    store_dir=store_dir,
                    deadline_mono=time.monotonic() + 0.25,
                )
                release_handoff_lock_fd(permit_fd)
                assert (
                    store_dir / ARXIV_COOLDOWN_HINT_FILENAME
                ).is_file()

                release_writer.set()
                writer.join(timeout=2.0)
                assert not writer.is_alive()

                # A second process honors the received header cooldown after the
                # writer releases even though the first SQLite write rolled back.
                client2, adapter2 = _client_with_adapter(lambda _u: _feed())
                started2 = time.monotonic()
                blocked = fetch_exact_arxiv_version(
                    c,
                    f"2612.7959{1 if status == 429 else 2}",
                    1,
                    store_dir=store_dir,
                    client=client2,
                    config=config,
                    wait_timeout_ms=150,
                )
                elapsed2 = time.monotonic() - started2
                assert blocked["status"] == "timeout"
                assert adapter2.urls == []
                assert elapsed2 < 0.55
                state = json.loads(
                    c.execute(
                        "SELECT value FROM schema_meta WHERE key=?",
                        (ARXIV_ATTEMPT_STATE_KEY,),
                    ).fetchone()[0]
                )
                assert state["cooldown_until_ms"] > int(time.time() * 1000)
            finally:
                c.close()
        finally:
            release_writer.set()
            writer.join(timeout=2.0)
            server.shutdown()
            server.server_close()
