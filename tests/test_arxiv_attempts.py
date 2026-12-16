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
    ARXIV_PRODUCER_INTENT_LOCK,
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
    isolated_env: dict[str, Path],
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
    controller = getattr(client, "_arxiv_attempt_session")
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
        revision_before = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0]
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
