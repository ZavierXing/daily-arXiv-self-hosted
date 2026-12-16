"""Tests for official arXiv API Producer pagination, coverage, hashing, memory bounds, and v0->v1."""

from __future__ import annotations

import html
import json
import os
import sqlite3
import subprocess
import sys
import threading
import tracemalloc
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

import arxiv
import pytest
import requests

from producer.producer import (
    CoverageError,
    ProducerConfig,
    ProducerError,
    _format_arxiv_minute_bounds,
    run_producer,
)
from publisher.publisher import rebuild_all_from_db
from storage.config import LEGACY_IMPORT_PROFILE, get_analysis_profile
from storage.db import conn, write_tx
from storage.legacy_import import import_legacy_jsonl
from storage.migrate import initialize_database


def _iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _atom_entry_xml(
    short_id: str | None,
    title: str,
    summary: str,
    categories: list[str],
    published: datetime,
    updated: datetime,
    authors: list[str] | None = None,
    comment: str | None = None,
    journal_ref: str | None = None,
    doi: str | None = None,
) -> str:
    id_tag = f"<id>http://arxiv.org/abs/{html.escape(short_id)}</id>" if short_id is not None else ""
    auth_xml = "".join(
        f"<author><name>{html.escape(a)}</name></author>" for a in (authors or ["Alice Researcher"])
    )
    extra_xml = ""
    if comment is not None:
        extra_xml += f"<arxiv:comment>{html.escape(comment)}</arxiv:comment>"
    if journal_ref is not None:
        extra_xml += f"<arxiv:journal_ref>{html.escape(journal_ref)}</arxiv:journal_ref>"
    if doi is not None:
        extra_xml += f"<arxiv:doi>{html.escape(doi)}</arxiv:doi>"
    cats_xml = "".join(
        f'<category term="{html.escape(c)}" scheme="http://arxiv.org/schemas/atom"/>'
        for c in categories
    )
    pri = html.escape(categories[0])
    link_id = html.escape(short_id or "missing")
    return (
        f"<entry>"
        f"{id_tag}"
        f"<updated>{_iso_z(updated)}</updated>"
        f"<published>{_iso_z(published)}</published>"
        f"<title>{html.escape(title)}</title>"
        f"<summary>{html.escape(summary)}</summary>"
        f"{extra_xml}"
        f"{auth_xml}"
        f'<arxiv:primary_category xmlns:arxiv="http://arxiv.org/schemas/atom" term="{pri}" scheme="http://arxiv.org/schemas/atom"/>'
        f"{cats_xml}"
        f'<link href="http://arxiv.org/abs/{link_id}" rel="alternate" type="text/html"/>'
        f"</entry>"
    )


def _atom_feed_xml(
    *,
    total_results: int,
    start_index: int,
    items_per_page: int,
    entries_xml: list[str],
    raw_override: str | None = None,
) -> bytes:
    if raw_override is not None:
        return raw_override.encode("utf-8")
    body = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<feed xmlns="http://www.w3.org/2005/Atom"\n'
        '      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"\n'
        '      xmlns:arxiv="http://arxiv.org/schemas/atom">\n'
        "  <title>arXiv Query Fixture</title>\n"
        "  <id>http://arxiv.org/api/fixture</id>\n"
        "  <updated>2026-12-08T12:00:00Z</updated>\n"
        f"  <opensearch:totalResults>{total_results}</opensearch:totalResults>\n"
        f"  <opensearch:startIndex>{start_index}</opensearch:startIndex>\n"
        f"  <opensearch:itemsPerPage>{items_per_page}</opensearch:itemsPerPage>\n"
        + "\n".join(entries_xml)
        + "\n</feed>\n"
    )
    return body.encode("utf-8")


def _parse_query_params(url: str) -> tuple[str, str | None, datetime | None, datetime | None, int, int]:
    qs = parse_qs(urlparse(url).query)
    search_query = qs["search_query"][0]
    start = int(qs.get("start", ["0"])[0])
    max_results = int(qs.get("max_results", ["200"])[0])
    parts = search_query.split(" AND ")
    cat = parts[0].split("cat:", 1)[1].strip()
    if len(parts) == 1:
        return cat, None, None, None, start, max_results
    field_name, bounds = parts[1].split(":[", 1)
    start_s, end_s = bounds.rstrip("]").split(" TO ")
    start_dt = datetime.strptime(start_s, "%Y%m%d%H%M").replace(tzinfo=timezone.utc)
    end_dt = datetime.strptime(end_s, "%Y%m%d%H%M").replace(tzinfo=timezone.utc)
    return cat, field_name, start_dt, end_dt, start, max_results


class _InMemoryAtomAdapter(requests.adapters.BaseAdapter):
    def __init__(self,responder: Callable[[str], tuple[int, bytes]]) -> None:
        super().__init__()
        self._responder = responder
        self.urls: list[str] = []

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        self.urls.append(request.url)
        status_code, payload = self._responder(request.url)
        resp = requests.Response()
        resp.status_code = status_code
        resp._content = payload
        resp.headers["Content-Type"] = "application/atom+xml; charset=utf-8"
        resp.url = request.url
        return resp

    def close(self) -> None:
        pass


def _make_atom_client(
    responder: Callable[[str], tuple[int, bytes]],
    *,
    page_size: int = 200,
) -> tuple[arxiv.Client, _InMemoryAtomAdapter]:
    adapter = _InMemoryAtomAdapter(responder)
    client = arxiv.Client(page_size=page_size, delay_seconds=0.0, num_retries=0)
    client._session.mount("https://", adapter)
    client._session.mount("http://", adapter)
    return client, adapter


def test_b7_atom_http200_incomplete_and_valid_feeds_via_cli_and_client(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    t0 = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t0_ms = int(t0.timestamp() * 1000)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (t0_ms, t0_ms, t0_ms))
            c.execute("INSERT INTO producer_state VALUES ('cs.AI', ?, ?, ?)", (t0_ms, t0_ms, t0_ms))
    finally:
        c.close()

    # 1. Real CLI subprocess against loopback HTTPServer serving HTTP 200 totalResults=3 with 0 entries
    mode_box = {"mode": "empty_positive"}

    class _AtomHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            _, _, _, _, start, ipp = _parse_query_params(self.path)
            if mode_box["mode"] == "empty_positive":
                body = _atom_feed_xml(total_results=3, start_index=start, items_per_page=ipp, entries_xml=[])
            else:
                body = _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _AtomHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        repo_root = Path(__file__).resolve().parent.parent
        cli_script = tmp_path / "run_cli_loopback.py"
        cli_script.write_text(
            (
                "import arxiv, sys\n"
                f"sys.path.insert(0, {str(repo_root)!r})\n"
                f"arxiv.Client.query_url_format = 'http://127.0.0.1:{srv.server_port}/api/query?{{}}'\n"
                "from producer.producer import main\n"
                "raise SystemExit(main(sys.argv[1:]))\n"
            ),
            encoding="utf-8",
        )
        env = os.environ.copy()
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
            env.pop(k, None)
        env["NO_PROXY"] = "127.0.0.1,localhost"
        env["ARXIV_DELAY_SECONDS"] = "3.0"
        env["CATEGORIES"] = "cs.LG"
        proc = subprocess.run(
            [sys.executable, str(cli_script), "--once", "--db-path", str(db_path), "--store-dir", str(store_dir)],
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 2
        assert "Empty page" in proc.stderr or "totalResults=3" in proc.stderr
    finally:
        srv.shutdown()
        srv.server_close()

    # 2. Malformed entry missing <id> (totalResults=2) must NOT commit the 1 valid entry
    def _resp_missing_id(url: str) -> tuple[int, bytes]:
        _, _, _, _, start, ipp = _parse_query_params(url)
        entries = [
            _atom_entry_xml("2612.00001v1", "Good", "S", ["cs.LG"], t1 - timedelta(hours=1), t1 - timedelta(hours=1)),
            _atom_entry_xml(None, "Broken", "S", ["cs.LG"], t1 - timedelta(hours=1), t1 - timedelta(hours=1)),
        ]
        return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=entries)

    with pytest.raises(CoverageError, match="Malformed Atom entry"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
            client_factory=lambda _cfg: _make_atom_client(_resp_missing_id)[0], now_fn=lambda: t1,
        )

    # 3. 400-entry feed replaying first 200 entries on page 2 + short page 2 on second category
    page1_entries = [
        _atom_entry_xml(f"2612.{i + 1:05d}v1", f"P{i}", "S", ["cs.LG"], t1 - timedelta(minutes=10), t1 - timedelta(minutes=10))
        for i in range(200)
    ]

    def _resp_replayed_page2(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            return 200, _atom_feed_xml(total_results=400, start_index=start, items_per_page=ipp, entries_xml=page1_entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    with pytest.raises(CoverageError, match="Duplicate/replayed entry"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
            client_factory=lambda _cfg: _make_atom_client(_resp_replayed_page2, page_size=200)[0], now_fn=lambda: t1,
        )

    # 4. Two categories: cs.LG valid (1 entry), cs.AI fails on page 2 with short count (50 vs 200 for total=400)
    def _resp_cat2_short_page2(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if cat == "cs.LG" and field_name == "submittedDate":
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp,
                entries_xml=[_atom_entry_xml("2612.01001v1", "LG1", "S", ["cs.LG"], t1 - timedelta(hours=2), t1 - timedelta(hours=2))],
            )
        if cat == "cs.LG" and field_name is None:
            return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
        if cat == "cs.AI" and field_name == "submittedDate":
            if start == 0:
                entries = [
                    _atom_entry_xml(f"2612.{2000 + i:05d}v1", f"AI{i}", "S", ["cs.AI"], t1 - timedelta(minutes=20), t1 - timedelta(minutes=20))
                    for i in range(200)
                ]
                return 200, _atom_feed_xml(total_results=400, start_index=0, items_per_page=ipp, entries_xml=entries)
            short_entries = [
                _atom_entry_xml(f"2612.{2200 + i:05d}v1", f"AI{200 + i}", "S", ["cs.AI"], t1 - timedelta(minutes=25), t1 - timedelta(minutes=25))
                for i in range(50)
            ]
            return 200, _atom_feed_xml(total_results=400, start_index=200, items_per_page=ipp, entries_xml=short_entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    with pytest.raises(CoverageError, match="Short/mismatched page entry count"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG", "cs.AI"],
            client_factory=lambda _cfg: _make_atom_client(_resp_cat2_short_page2, page_size=200)[0], now_fn=lambda: t1,
        )

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        wms = {r["category"]: r["last_successful_watermark"] for r in c.execute("SELECT * FROM producer_state").fetchall()}
        assert wms == {"cs.LG": t0_ms, "cs.AI": t0_ms}
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE category='cs.LG'").fetchone()[0] == 201
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE category='cs.AI'").fetchone()[0] == 200
    finally:
        c.close()

    # 5. Out-of-range record in range mode fails cleanly
    def _resp_out_of_range(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "lastUpdatedDate":
            bad = _atom_entry_xml("2612.02058v2", "Out", "S", ["cs.LG"], t0, t1 + timedelta(days=5))
            return 200, _atom_feed_xml(total_results=1, start_index=0, items_per_page=ipp, entries_xml=[bad])
        return 200, _atom_feed_xml(total_results=0, start_index=0, items_per_page=ipp, entries_xml=[])

    with pytest.raises(CoverageError, match="Out-of-range lastUpdatedDate"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG"], update_strategy="range",
            client_factory=lambda _cfg: _make_atom_client(_resp_out_of_range)[0], now_fn=lambda: t1,
        )

    # 6. Valid zero-result feed + valid short final page (250 total: 200 + 50) commit cleanly
    def _resp_valid_250(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if cat == "cs.AI":
            return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
        if cat == "cs.LG" and field_name == "submittedDate":
            end_i = min(250, start + ipp)
            entries = [
                _atom_entry_xml(f"2612.{3000 + i:05d}v1", f"Valid {i}", "S", ["cs.LG"], t1 - timedelta(hours=1), t1 - timedelta(hours=1))
                for i in range(start, end_i)
            ]
            return 200, _atom_feed_xml(total_results=250, start_index=start, items_per_page=ipp, entries_xml=entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_ok = run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG", "cs.AI"],
        client_factory=lambda _cfg: _make_atom_client(_resp_valid_250, page_size=200)[0], now_fn=lambda: t1,
    )
    assert rep_ok.papers_inserted == 250


def test_b7_changed_total_post_crossing_reversal_and_invalid_base_id(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    t0 = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t0_ms = int(t0.timestamp() * 1000)

    # 1. totalResults changing 400 -> 201 across pages fails in BOTH range and sort_fallback
    for strat in ("range", "sort_fallback"):
        db_ct = tmp_path / f"ct_{strat}" / "store.sqlite3"
        initialize_database(db_path=db_ct, store_dir=db_ct.parent)
        c = conn(db_path=db_ct, store_dir=db_ct.parent)
        try:
            with write_tx(c):
                c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (t0_ms, t0_ms, t0_ms))
        finally:
            c.close()

        def _resp_changed_total(url: str) -> tuple[int, bytes]:
            cat, field_name, _, _, start, ipp = _parse_query_params(url)
            if field_name == "submittedDate":
                return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
            if start == 0:
                entries = [
                    _atom_entry_xml(
                        f"2612.{40000 + i:05d}v1", f"CT{i}", "S", ["cs.LG"],
                        t1 - timedelta(hours=2), t1 - timedelta(minutes=i + 1),
                    )
                    for i in range(200)
                ]
                return 200, _atom_feed_xml(total_results=400, start_index=0, items_per_page=ipp, entries_xml=entries)
            one = [
                _atom_entry_xml(
                    "2612.40200v1", "CT200", "S", ["cs.LG"],
                    t1 - timedelta(hours=2), t1 - timedelta(minutes=201),
                )
            ]
            return 200, _atom_feed_xml(total_results=201, start_index=200, items_per_page=ipp, entries_xml=one)

        with pytest.raises(CoverageError, match="Inconsistent OpenSearch totalResults"):
            run_producer(
                db_path=db_ct, store_dir=db_ct.parent, categories=["cs.LG"], update_strategy=strat,
                client_factory=lambda _cfg: _make_atom_client(_resp_changed_total, page_size=200)[0],
                now_fn=lambda: t1,
            )

        c = conn(db_path=db_ct, store_dir=db_ct.parent)
        try:
            assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
            assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
            assert c.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0] == 200
            assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == t0_ms
            run_st = c.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0]
            assert run_st == "failed"
        finally:
            c.close()

    # 2. sort_fallback order reversal AFTER a strict crossing on the same page fails before yielding
    db_rev = tmp_path / "rev_fallback" / "store.sqlite3"
    initialize_database(db_path=db_rev, store_dir=db_rev.parent)
    c = conn(db_path=db_rev, store_dir=db_rev.parent)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (t0_ms, t0_ms, t0_ms))
    finally:
        c.close()

    # target_lower is t0 - 3d = Dec 2 12:00Z
    target_lower = t0 - timedelta(days=3)

    def _resp_post_crossing_reversal(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
        entries = [
            _atom_entry_xml("2612.41001v1", "Recent", "S", ["cs.LG"], t1 - timedelta(days=1), t1 - timedelta(minutes=10)),
            _atom_entry_xml("2612.41002v1", "BelowFloor", "S", ["cs.LG"], target_lower - timedelta(days=5), target_lower - timedelta(hours=1)),
            _atom_entry_xml("2612.41003v1", "ReversalInWindow", "S", ["cs.LG"], t1 - timedelta(days=1), t1 - timedelta(hours=1)),
        ]
        return 200, _atom_feed_xml(total_results=3, start_index=0, items_per_page=ipp, entries_xml=entries)

    with pytest.raises(CoverageError, match="Non-descending LastUpdatedDate order"):
        run_producer(
            db_path=db_rev, store_dir=db_rev.parent, categories=["cs.LG"], update_strategy="sort_fallback",
            client_factory=lambda _cfg: _make_atom_client(_resp_post_crossing_reversal)[0],
            now_fn=lambda: t1,
        )
    c = conn(db_path=db_rev, store_dir=db_rev.parent)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
        assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == t0_ms
        assert c.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
    finally:
        c.close()

    # 3. Invalid base ID with valid v1 suffix (http://arxiv.org/abs/not-an-arxiv-idv1) via loopback CLI -> exit 2
    db_badid = tmp_path / "bad_id" / "store.sqlite3"
    initialize_database(db_path=db_badid, store_dir=db_badid.parent)
    c = conn(db_path=db_badid, store_dir=db_badid.parent)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (t0_ms, t0_ms, t0_ms))
    finally:
        c.close()

    class _BadIdHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            _, field_name, ws, we, start, ipp = _parse_query_params(self.path)
            ts_valid = we if we is not None else t1
            if field_name == "submittedDate":
                entries = [_atom_entry_xml("not-an-arxiv-idv1", "Bad ID", "S", ["cs.LG"], ts_valid, ts_valid)]
                body = _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=entries)
            else:
                body = _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _BadIdHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        repo_root = Path(__file__).resolve().parent.parent
        cli_script = tmp_path / "run_cli_badid.py"
        cli_script.write_text(
            (
                "import arxiv, sys\n"
                f"sys.path.insert(0, {str(repo_root)!r})\n"
                f"arxiv.Client.query_url_format = 'http://127.0.0.1:{srv.server_port}/api/query?{{}}'\n"
                "from producer.producer import main\n"
                "raise SystemExit(main(sys.argv[1:]))\n"
            ),
            encoding="utf-8",
        )
        env = os.environ.copy()
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
            env.pop(k, None)
        env["NO_PROXY"] = "127.0.0.1,localhost"
        env["ARXIV_DELAY_SECONDS"] = "3.0"
        env["CATEGORIES"] = "cs.LG"
        proc = subprocess.run(
            [sys.executable, str(cli_script), "--once", "--db-path", str(db_badid), "--store-dir", str(db_badid.parent)],
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 2
        assert "Invalid arXiv base identifier" in proc.stderr
    finally:
        srv.shutdown()
        srv.server_close()

    c = conn(db_path=db_badid, store_dir=db_badid.parent)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
        assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == t0_ms
        assert c.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
    finally:
        c.close()


def test_b10_cli_once_and_backfill_success_json_exit0(tmp_path: Path) -> None:
    """Both --once and --backfill-category succeed as CLI invocations with exit 0 and JSON stdout."""
    now_approx = datetime.now(timezone.utc)

    class _SuccessAtomHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            cat, field_name, _, _, start, ipp = _parse_query_params(self.path)
            if field_name == "submittedDate":
                pub = now_approx - timedelta(hours=2)
                e = _atom_entry_xml("2612.45001v1", f"CLI Valid {cat}", "Summary", [cat], pub, pub)
                body = _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
            else:
                body = _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _SuccessAtomHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        repo_root = Path(__file__).resolve().parent.parent
        wrapper = tmp_path / "run_cli_main.py"
        wrapper.write_text(
            (
                "import arxiv, runpy, sys\n"
                f"sys.path.insert(0, {str(repo_root)!r})\n"
                f"arxiv.Client.query_url_format = 'http://127.0.0.1:{srv.server_port}/api/query?{{}}'\n"
                "orig_init = arxiv.Client.__init__\n"
                "def _fast_init(self, *a, **kw):\n"
                "    kw['delay_seconds'] = 0.0\n"
                "    return orig_init(self, *a, **kw)\n"
                "arxiv.Client.__init__ = _fast_init\n"
                "sys.argv = ['producer.producer'] + sys.argv[1:]\n"
                "runpy.run_module('producer.producer', run_name='__main__')\n"
            ),
            encoding="utf-8",
        )
        for label, extra_args in (
            ("once", ["--once"]),
            ("backfill", ["--backfill-category", "cs.LG", "--days", "3"]),
        ):
            db_cli = tmp_path / f"cli_{label}" / "store.sqlite3"
            store_cli = db_cli.parent
            initialize_database(db_path=db_cli, store_dir=store_cli)
            env = os.environ.copy()
            for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                env.pop(k, None)
            env["NO_PROXY"] = "127.0.0.1,localhost"
            env["ARXIV_DELAY_SECONDS"] = "3.0"
            env["CATEGORIES"] = "cs.LG"
            env["ARXIV_STORE_DIR"] = str(store_cli)
            env["ARXIV_DB_PATH"] = str(db_cli)
            proc = subprocess.run(
                [sys.executable, str(wrapper), *extra_args, "--db-path", str(db_cli), "--store-dir", str(store_cli)],
                cwd=str(repo_root),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert proc.returncode == 0, f"{label} CLI failed ({proc.returncode}): {proc.stderr}"
            payload = json.loads(proc.stdout)
            assert payload["papers_inserted"] == 1
            assert payload["versions_inserted"] == 1
            assert payload["jobs_enqueued"] == 1

            c = conn(db_path=db_cli, store_dir=store_cli)
            try:
                assert c.execute("SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.45001'").fetchone()[0] == 1
                assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE arxiv_id='2612.45001'").fetchone()[0] == 1
                wm = c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0]
                assert wm is not None
                run_row = c.execute("SELECT status FROM producer_runs WHERE run_id=?", (payload["run_id"],)).fetchone()
                assert run_row["status"] == "committed"
            finally:
                c.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_b8_short_backfill_covers_outage_gap_before_advancing_watermark(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    dec1 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    dec15 = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
    dec1_ms = int(dec1.timestamp() * 1000)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (dec1_ms, dec1_ms, dec1_ms))
    finally:
        c.close()

    # Papers in the 14-day outage gap (Dec 3 & Dec 6) plus an older updated v2 inside outage gap
    older_pub = dec1 - timedelta(days=30)
    outage_papers = [
        ("2612.00101v1", datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)),
        ("2612.00102v1", datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)),
        ("2612.00103v1", datetime(2026, 12, 14, 15, 0, tzinfo=timezone.utc)),
    ]
    outage_v2_upd = datetime(2026, 12, 6, 11, 0, tzinfo=timezone.utc)
    observed_bounds: list[tuple[str, datetime, datetime]] = []

    def _outage_resp(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, we, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            observed_bounds.append((field_name, ws, we))
            matched = [
                _atom_entry_xml(sid, f"T {sid}", "S", [cat], dt, dt)
                for sid, dt in outage_papers
                if ws <= dt <= we
            ]
            return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=matched)
        if field_name == "lastUpdatedDate":
            observed_bounds.append((field_name, ws, we))
            entries = (
                [_atom_entry_xml("2611.00010v2", "Outage v2 Older", "S2", [cat], older_pub, outage_v2_upd)]
                if ws <= outage_v2_upd <= we
                else []
            )
            return 200, _atom_feed_xml(total_results=len(entries), start_index=start, items_per_page=ipp, entries_xml=entries)
        older_entry = _atom_entry_xml("2611.00010v2", "Outage v2 Older", "S2", [cat], older_pub, outage_v2_upd)
        floor_marker = _atom_entry_xml("2611.99999v1", "Floor", "S", [cat], dec1 - timedelta(days=5), dec1 - timedelta(days=4))
        return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[older_entry, floor_marker])

    # Run 1-day backfill on Dec 15 (sort_fallback): must cover Dec 3, Dec 6, AND older v2 updated on Dec 6!
    rep = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        backfill_days=1,
        update_strategy="sort_fallback",
        client_factory=lambda _cfg: _make_atom_client(_outage_resp)[0],
        now_fn=lambda: dec15,
    )
    assert rep.papers_inserted == 4
    assert observed_bounds[0] == (
        "submittedDate",
        datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
        dec15,
    )

    # Verify range strategy ALSO recovers outage submissions & older v2 when seeded with dec1 watermark
    db_rng = db_path.parent.parent / "b8_range" / "store.sqlite3"
    initialize_database(db_path=db_rng, store_dir=db_rng.parent)
    cr = conn(db_path=db_rng, store_dir=db_rng.parent)
    try:
        with write_tx(cr):
            cr.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (dec1_ms, dec1_ms, dec1_ms))
    finally:
        cr.close()
    observed_bounds.clear()
    rep_rng = run_producer(
        db_path=db_rng,
        store_dir=db_rng.parent,
        categories=["cs.LG"],
        backfill_days=1,
        update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_outage_resp)[0],
        now_fn=lambda: dec15,
    )
    assert rep_rng.papers_inserted == 4
    assert observed_bounds[1] == (
        "lastUpdatedDate",
        datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
        dec15,
    )

    # New category with no watermark runs only requested backfill_days=1
    observed_bounds.clear()
    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.NI"],
        backfill_days=1,
        client_factory=lambda _cfg: _make_atom_client(_outage_resp)[0],
        now_fn=lambda: dec15,
    )
    assert observed_bounds[0] == (
        "submittedDate",
        datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc),
        dec15,
    )


def test_b9_repeated_staging_observations_conflict_and_category_union(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    t0 = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    t_now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    # 1. Conflicting observations between submittedDate and sort_fallback for SAME key fail BEFORE ingest
    def _conflict_same_cat(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            e = _atom_entry_xml("2612.00501v1", "Title One", "S1", ["cs.LG"], t0, t0)
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        e = _atom_entry_xml("2612.00501v1", "Title Mutated", "S1", ["cs.LG", "cs.AI"], t0, t0 + timedelta(minutes=30))
        floor = _atom_entry_xml("2612.00001v1", "Floor", "S", ["cs.LG"], t0 - timedelta(days=5), t0 - timedelta(days=4))
        return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])

    with pytest.raises(ProducerError, match="Conflicting repeated staging observation.*2612.00501"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
            client_factory=lambda _cfg: _make_atom_client(_conflict_same_cat)[0], now_fn=lambda: t_now,
        )

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] is None
    finally:
        c.close()

    # 2. Matching hashes across submittedDate & sort_fallback union categories and pick newest update's primary_category
    def _matching_union(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if cat == "cs.LG" and field_name == "submittedDate":
            e = _atom_entry_xml("2612.00502v1", "Stable Title", "Stable Abs", ["cs.LG", "cs.DC"], t0, t0)
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        if cat == "cs.LG":
            e = _atom_entry_xml("2612.00502v1", "Stable Title", "Stable Abs", ["cs.AI", "cs.LG"], t0, t0 + timedelta(minutes=45))
            floor = _atom_entry_xml("2612.00001v1", "Floor", "S", ["cs.LG"], t0 - timedelta(days=5), t0 - timedelta(days=4))
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
        client_factory=lambda _cfg: _make_atom_client(_matching_union)[0], now_fn=lambda: t_now,
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        row = c.execute("SELECT primary_category, categories_json FROM papers WHERE arxiv_id='2612.00502'").fetchone()
        assert row["primary_category"] == "cs.AI"
        assert set(json.loads(row["categories_json"])) == {"cs.AI", "cs.LG", "cs.DC"}
    finally:
        c.close()

    # 3. Cross-category conflict between cs.LG and cs.AI fails before committing ANY category
    def _conflict_cross_cat(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            title = "Cross Title A" if cat == "cs.LG" else "Cross Title B"
            e = _atom_entry_xml("2612.00503v1", title, "S", [cat], t0, t0)
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    with pytest.raises(ProducerError, match="Conflicting staged observations across categories.*2612.00503"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG", "cs.AI"],
            client_factory=lambda _cfg: _make_atom_client(_conflict_cross_cat)[0], now_fn=lambda: t_now + timedelta(hours=1),
        )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.00503'").fetchone()[0] == 0
    finally:
        c.close()

    # 4. B9 three-observation primary rank separation + exact tie-break + staging TTL cleanup
    from producer.producer import _flush_staging_batch, _merge_paper_version_group

    u_ms = int(t0.timestamp() * 1000)
    u_minus_1h = u_ms - 3600 * 1000
    base_item = {
        "arxiv_id": "2612.00504",
        "version": 1,
        "title": "Rank Title",
        "summary": "Rank Abs",
        "authors_json": '["A"]',
        "content_hash": "rankhash1",
        "arxiv_published_at": u_minus_1h,
        "arxiv_updated_at": u_ms,
        "primary_category": "cs.AI",
        "categories_json": '["cs.AI"]',
    }
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _flush_staging_batch(c, "r_rank", "cs.AI", [dict(base_item)], 100)
        _flush_staging_batch(
            c, "r_rank", "cs.LG",
            [{**base_item, "primary_category": "cs.LG", "categories_json": '["cs.LG"]'}],
            200,
        )
        # Third observation on cs.AI at older update time U-1h with newer fetched_ms=300 MUST NOT raise rank to (U, 300)!
        _flush_staging_batch(
            c, "r_rank", "cs.AI",
            [{**base_item, "arxiv_updated_at": u_minus_1h, "primary_category": "cs.AI", "categories_json": '["cs.AI", "cs.DC"]'}],
            300,
        )
        rows = c.execute(
            "SELECT * FROM staging_papers WHERE run_id='r_rank' AND arxiv_id='2612.00504' ORDER BY category"
        ).fetchall()
        row_ai = [r for r in rows if r["category"] == "cs.AI"][0]
        assert int(row_ai["arxiv_updated_at"]) == u_ms
        assert int(row_ai["primary_fetched_at"]) == 100
        assert int(row_ai["source_fetched_at"]) == 300
        merged = _merge_paper_version_group(rows)
        assert merged["primary_category"] == "cs.LG"
        assert set(json.loads(merged["categories_json"])) == {"cs.LG", "cs.AI", "cs.DC"}

        # Exact cross-category tie (U, 200) vs (U, 200) breaks by ascending source category ('cs.AI' < 'cs.LG')
        _flush_staging_batch(c, "r_tie", "cs.LG", [{**base_item, "primary_category": "cs.LG", "categories_json": '["cs.LG"]'}], 200)
        _flush_staging_batch(c, "r_tie", "cs.AI", [dict(base_item)], 200)
        tie_rows = c.execute("SELECT * FROM staging_papers WHERE run_id='r_tie' ORDER BY category DESC").fetchall()
        merged_tie = _merge_paper_version_group(tie_rows)
        assert merged_tie["primary_category"] == "cs.AI"
        assert json.loads(merged_tie["categories_json"]) == ["cs.AI", "cs.LG"]

        # Staging TTL purge deletes >24h old runs while keeping <24h rows,
        # rows with recent source_fetched_at despite old primary_fetched_at,
        # AND >24h rows belonging to the currently active run_id.
        now_ms = int((t_now + timedelta(hours=26)).timestamp() * 1000)
        ms_25h_ago = now_ms - 25 * 3600 * 1000
        ms_23h_ago = now_ms - 23 * 3600 * 1000
        with write_tx(c):
            c.execute("DELETE FROM staging_papers")
            c.execute(
                """INSERT INTO staging_papers VALUES (
                    'stale_25h', 'cs.LG', '2612.00510', 1, 'T', 'S', '["A"]', 'h1', 100, 100, 'cs.LG', '["cs.LG"]', ?, ?
                )""",
                (ms_25h_ago, ms_25h_ago),
            )
            c.execute(
                """INSERT INTO staging_papers VALUES (
                    'fresh_23h', 'cs.LG', '2612.00511', 1, 'T', 'S', '["A"]', 'h2', 100, 100, 'cs.LG', '["cs.LG"]', ?, ?
                )""",
                (ms_23h_ago, ms_23h_ago),
            )
            c.execute(
                """INSERT INTO staging_papers VALUES (
                    'mixed_23h', 'cs.LG', '2612.00512', 1, 'T', 'S', '["A"]', 'h3', 100, 100, 'cs.LG', '["cs.LG"]', ?, ?
                )""",
                (ms_23h_ago, ms_25h_ago),
            )
            c.execute(
                """INSERT INTO staging_papers VALUES (
                    'active_ttl_run', 'cs.LG', '2612.00513', 1, 'T', 'S', '["A"]', 'h4', 100, 100, 'cs.LG', '["cs.LG"]', ?, ?
                )""",
                (ms_25h_ago, ms_25h_ago),
            )
    finally:
        c.close()

    t_ttl_run = t_now + timedelta(hours=26)
    observed_mid_run_runs: list[set[str]] = []

    def _ttl_probe_resp(url: str) -> tuple[int, bytes]:
        if not observed_mid_run_runs:
            c_mid = conn(db_path=db_path, store_dir=store_dir)
            try:
                observed_mid_run_runs.append(
                    {r[0] for r in c_mid.execute("SELECT run_id FROM staging_papers").fetchall()}
                )
            finally:
                c_mid.close()
        return 200, _atom_feed_xml(
            total_results=3,
            start_index=_parse_query_params(url)[4],
            items_per_page=_parse_query_params(url)[5],
            entries_xml=[],
        )

    with pytest.raises(CoverageError, match="Empty page"):
        run_producer(
            db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
            client_factory=lambda _cfg: _make_atom_client(_ttl_probe_resp)[0],
            now_fn=lambda: t_ttl_run,
            run_id="active_ttl_run",
        )
    assert observed_mid_run_runs and observed_mid_run_runs[0] == {
        "fresh_23h",
        "mixed_23h",
        "active_ttl_run",
    }
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        remaining_runs = {r[0] for r in c.execute("SELECT run_id FROM staging_papers").fetchall()}
        assert "stale_25h" not in remaining_runs
        assert "fresh_23h" in remaining_runs
        assert "mixed_23h" in remaining_runs
        assert "active_ttl_run" in remaining_runs
    finally:
        c.close()


def test_m4_minute_bucket_splitting_and_production_5000_cap_8000_backlog(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Production 5000 cap on sub-minute [12:00:30, 12:01:30] -> rounds to [12:00, 12:02] & splits cleanly
    db1 = tmp_path / "m4_2min" / "store.sqlite3"
    initialize_database(db_path=db1, store_dir=db1.parent)
    m_start = datetime(2026, 12, 8, 12, 0, 30, tzinfo=timezone.utc)
    m_end = datetime(2026, 12, 8, 12, 1, 30, tzinfo=timezone.utc)
    m0 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    m1 = datetime(2026, 12, 8, 12, 1, tzinfo=timezone.utc)
    m2 = datetime(2026, 12, 8, 12, 2, tzinfo=timezone.utc)

    # Seed 5,000 items: 2,500 in [12:00, 12:01) and 2,500 in [12:01:00, 12:02]
    # Including an exact boundary item at 12:01:00 matched by both child buckets!
    split_records: list[tuple[str, datetime]] = []
    for i in range(2500):
        split_records.append((f"2612.{10000 + i:05d}v1", m0 + timedelta(seconds=min(59, i % 60))))
    split_records.append(("2612.12500v1", m1))  # exact 12:01:00 boundary!
    for i in range(2499):
        split_records.append((f"2612.{12501 + i:05d}v1", m1 + timedelta(seconds=1 + (i % 59))))

    from producer.producer import ProducerReport, _fetch_date_window, load_producer_config

    def _resp_2min(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, we, start, ipp = _parse_query_params(url)
        matched = [
            _atom_entry_xml(sid, f"T {sid}", "S", [cat], dt, dt)
            for sid, dt in split_records
            if ws <= dt <= we
        ]
        page_slice = matched[start : start + ipp]
        return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=page_slice)

    c1 = conn(db_path=db1, store_dir=db1.parent)
    try:
        client1, adapter1 = _make_atom_client(_resp_2min, page_size=2000)
        cfg1 = load_producer_config(categories=["cs.LG"])
        rep1 = ProducerReport(run_id="r2min", categories=["cs.LG"])
        _fetch_date_window(c1, client1, "r2min", "cs.LG", "submittedDate", m_start, m_end, cfg1, rep1)
        assert rep1.windows_split == 1
        wire_spans = [
            (ws.strftime("%H%M"), we.strftime("%H%M"))
            for ws, we in (_parse_query_params(u)[2:4] for u in adapter1.urls)
        ]
        assert ("1200", "1202") in wire_spans
        assert ("1200", "1201") in wire_spans
        assert ("1201", "1202") in wire_spans
        assert c1.execute("SELECT COUNT(*) FROM staging_papers WHERE run_id='r2min'").fetchone()[0] == 5000
    finally:
        c1.close()

    # 2. Single queried minute [12:00, 12:01] saturated at 5,000 MUST fail at depth 0 (preserving page-1 staging & failed run status)
    db_sat1 = tmp_path / "sat_1min" / "store.sqlite3"
    initialize_database(db_path=db_sat1, store_dir=db_sat1.parent)
    wm_sat = int((m0 - timedelta(days=1)).timestamp() * 1000)
    c1b = conn(db_path=db_sat1, store_dir=db_sat1.parent)
    try:
        with write_tx(c1b):
            c1b.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (wm_sat, wm_sat, wm_sat))
    finally:
        c1b.close()

    def _resp_1min_sat(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, we, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            # Normal 1-min window saturated (returns valid 200 entries on first page + prior non-saturated window row)
            n_entries = max(0, min(ipp, 5000 - start))
            entries = [
                _atom_entry_xml(f"2612.{90000 + start + i:05d}v1", "Sat", "S", ["cs.LG"], ws, ws)
                for i in range(n_entries)
            ]
            return 200, _atom_feed_xml(total_results=5000, start_index=start, items_per_page=ipp, entries_xml=entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    with pytest.raises(CoverageError, match="Window saturated"):
        c1b = conn(db_path=db_sat1, store_dir=db_sat1.parent)
        try:
            cfg1 = load_producer_config(categories=["cs.LG"])
            _fetch_date_window(
                c1b, _make_atom_client(_resp_1min_sat)[0], "r1min", "cs.LG", "submittedDate",
                m0 + timedelta(seconds=10), m0 + timedelta(seconds=50), cfg1, ProducerReport(run_id="r1min"),
            )
        finally:
            c1b.close()

    # 2b. End-to-end CLI 1-minute saturation after prior category stage flush -> exit 2, failed run, retained staging & watermarks
    db_sat_e2e = tmp_path / "sat_1min_e2e" / "store.sqlite3"
    initialize_database(db_path=db_sat_e2e, store_dir=db_sat_e2e.parent)
    e2e_end = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    e2e_wm_ai = int((e2e_end - timedelta(days=1)).timestamp() * 1000)
    e2e_wm_lg = int((e2e_end - timedelta(days=1)).timestamp() * 1000)
    sat_bucket_start = e2e_end - timedelta(minutes=1)
    c_e2e = conn(db_path=db_sat_e2e, store_dir=db_sat_e2e.parent)
    try:
        with write_tx(c_e2e):
            c_e2e.execute("INSERT INTO producer_state VALUES ('cs.AI', ?, ?, ?)", (e2e_wm_ai, e2e_wm_ai, e2e_wm_ai))
            c_e2e.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (e2e_wm_lg, e2e_wm_lg, e2e_wm_lg))
    finally:
        c_e2e.close()

    sat_page_entries = [
        _atom_entry_xml(f"2612.{95000 + i:05d}v1", f"Sat {i}", "S", ["cs.LG"], sat_bucket_start + timedelta(seconds=30), sat_bucket_start + timedelta(seconds=30))
        for i in range(200)
    ]

    class _OneMinSatHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            cat, field_name, ws, we, start, ipp = _parse_query_params(self.path)
            if cat == "cs.AI" and field_name == "submittedDate":
                e = _atom_entry_xml("2612.94001v1", "Prior AI", "S", ["cs.AI"], ws, ws)
                body = _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
            elif cat == "cs.LG" and field_name == "submittedDate" and ws <= sat_bucket_start and we >= e2e_end:
                body = _atom_feed_xml(total_results=5000, start_index=start, items_per_page=ipp, entries_xml=sat_page_entries[:ipp])
            else:
                body = _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv_sat = HTTPServer(("127.0.0.1", 0), _OneMinSatHandler)
    threading.Thread(target=srv_sat.serve_forever, daemon=True).start()
    try:
        repo_root = Path(__file__).resolve().parent.parent
        sat_script = tmp_path / "run_cli_1min_sat.py"
        sat_script.write_text(
            (
                "import arxiv, sys\n"
                "from datetime import datetime, timezone\n"
                f"sys.path.insert(0, {str(repo_root)!r})\n"
                f"arxiv.Client.query_url_format = 'http://127.0.0.1:{srv_sat.server_port}/api/query?{{}}'\n"
                "orig_init = arxiv.Client.__init__\n"
                "def _fast_init(self, *a, **kw):\n"
                "    kw['delay_seconds'] = 0.0\n"
                "    return orig_init(self, *a, **kw)\n"
                "arxiv.Client.__init__ = _fast_init\n"
                "import producer.producer as pp\n"
                "pp._now_utc = lambda: datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)\n"
                "raise SystemExit(pp.main(sys.argv[1:]))\n"
            ),
            encoding="utf-8",
        )
        env = os.environ.copy()
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
            env.pop(k, None)
        env["NO_PROXY"] = "127.0.0.1,localhost"
        env["ARXIV_DELAY_SECONDS"] = "3.0"
        env["CATEGORIES"] = "cs.AI,cs.LG"
        env["MAX_WINDOW_SPLIT_DEPTH"] = "15"
        proc_sat = subprocess.run(
            [
                sys.executable,
                str(sat_script),
                "--once",
                "--update-strategy",
                "range",
                "--db-path",
                str(db_sat_e2e),
                "--store-dir",
                str(db_sat_e2e.parent),
            ],
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc_sat.returncode == 2, proc_sat.stderr
        assert "Window saturated" in proc_sat.stderr
        assert "depth=12" in proc_sat.stderr or "depth=13" in proc_sat.stderr
    finally:
        srv_sat.shutdown()
        srv_sat.server_close()

    c_e2e = conn(db_path=db_sat_e2e, store_dir=db_sat_e2e.parent)
    try:
        assert c_e2e.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
        wms_sat = {r["category"]: r["last_successful_watermark"] for r in c_e2e.execute("SELECT * FROM producer_state").fetchall()}
        assert wms_sat == {"cs.AI": e2e_wm_ai, "cs.LG": e2e_wm_lg}
        assert c_e2e.execute("SELECT COUNT(*) FROM staging_papers WHERE category='cs.AI'").fetchone()[0] == 1
        assert c_e2e.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
    finally:
        c_e2e.close()

    # 3. Depth-8 saturation on a 10-day range fails cleanly at depth 8 with failed run, preserved watermark & staging
    db_d8 = tmp_path / "sat_d8" / "store.sqlite3"
    initialize_database(db_path=db_d8, store_dir=db_d8.parent)
    d10_start = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    d10_end = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    d8_wm = int((d10_start + timedelta(days=3)).timestamp() * 1000)
    c_d8 = conn(db_path=db_d8, store_dir=db_d8.parent)
    try:
        with write_tx(c_d8):
            c_d8.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (d8_wm, d8_wm, d8_wm))
    finally:
        c_d8.close()

    def _resp_always_5000(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, _, start, ipp = _parse_query_params(url)
        if cat == "cs.AI" and field_name == "submittedDate":
            # Prior category succeeds and writes staging before cs.LG hits depth 8
            e = _atom_entry_xml("2612.88888v1", "Prior OK", "S", ["cs.AI"], ws, ws)
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        if cat == "cs.LG" and field_name == "submittedDate":
            n_entries = max(0, min(ipp, 5000 - start))
            entries = [
                _atom_entry_xml(f"2612.{50000 + start + i:05d}v1", "Dense", "S", ["cs.LG"], ws, ws)
                for i in range(n_entries)
            ]
            return 200, _atom_feed_xml(total_results=5000, start_index=start, items_per_page=ipp, entries_xml=entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    with pytest.raises(CoverageError, match="at depth=8"):
        run_producer(
            db_path=db_d8, store_dir=db_d8.parent, categories=["cs.AI", "cs.LG"], update_strategy="range",
            client_factory=lambda _cfg: _make_atom_client(_resp_always_5000)[0], now_fn=lambda: d10_end,
        )
    c_d8 = conn(db_path=db_d8, store_dir=db_d8.parent)
    try:
        assert c_d8.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
        assert c_d8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == d8_wm
        assert c_d8.execute("SELECT COUNT(*) FROM staging_papers WHERE category='cs.AI'").fetchone()[0] == 1
    finally:
        c_d8.close()

    # 4. Production 5,000 cap with 8,000 papers across two categories with cross-listed union & tie-break
    db8k = tmp_path / "m4_8k" / "store.sqlite3"
    end_dt = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    start_dt = end_dt - timedelta(days=3)
    step_sec = int((end_dt - start_dt).total_seconds()) // 8050
    all_8k = [
        (f"2612.{i + 1:05d}v1", start_dt + timedelta(seconds=(i + 1) * step_sec))
        for i in range(8000)
    ]
    shared_ids = {f"2612.{i + 1:05d}v1" for i in range(5)}

    def _resp_8k_range(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, we, start, ipp = _parse_query_params(url)
        if cat == "cs.LG":
            matched = [
                _atom_entry_xml(
                    sid,
                    f"P8K {sid}",
                    "Abstract text",
                    ["cs.LG", "cs.AI"] if sid in shared_ids else ["cs.LG"],
                    dt,
                    dt,
                )
                for sid, dt in reversed(all_8k)
                if ws <= dt <= we
            ]
        else:
            # cs.AI sees shared_ids cross-listed with higher updated timestamp & extra cs.DC membership
            matched = [
                _atom_entry_xml(
                    sid,
                    f"P8K {sid}",
                    "Abstract text",
                    ["cs.AI", "cs.LG", "cs.DC"],
                    dt,
                    dt + timedelta(minutes=1),
                )
                for sid, dt in reversed(all_8k)
                if sid in shared_ids and ws <= dt <= we
            ]
        if len(matched) >= 5000:
            # First page validated (200 entries) before splitter recurses
            return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=matched[:ipp])
        page_slice = matched[start : start + ipp]
        return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=page_slice)

    rep_8k = run_producer(
        db_path=db8k,
        store_dir=db8k.parent,
        categories=["cs.LG", "cs.AI"],
        update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_resp_8k_range, page_size=200)[0],
        now_fn=lambda: end_dt,
    )
    assert rep_8k.windows_split > 0
    assert rep_8k.papers_inserted == 8000
    assert rep_8k.jobs_enqueued == 8000
    c8_check = conn(db_path=db8k, store_dir=db8k.parent)
    try:
        sh = c8_check.execute("SELECT primary_category, categories_json FROM papers WHERE arxiv_id='2612.00001'").fetchone()
        assert sh["primary_category"] == "cs.AI"
        assert set(json.loads(sh["categories_json"])) == {"cs.AI", "cs.LG", "cs.DC"}
    finally:
        c8_check.close()

    # 5. REAL SQLite trigger failure inside final BEGIN IMMEDIATE rolls back existing dirtyable paper, fresh paper, jobs, versions & both watermarks
    c8 = conn(db_path=db8k, store_dir=db8k.parent)
    try:
        old_wm_lg = c8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0]
        old_wm_ai = c8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.AI'").fetchone()[0]
        papers_before = c8.execute("SELECT COUNT(*) FROM papers").fetchone()[0]
        vers_before = c8.execute("SELECT COUNT(*) FROM paper_versions").fetchone()[0]
        jobs_before = c8.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0]
        dirty_before = c8.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0]
        with write_tx(c8):
            c8.execute(
                """CREATE TRIGGER abort_wm_cs_ai
                   BEFORE UPDATE ON producer_state
                   WHEN NEW.category = 'cs.AI'
                   BEGIN
                       SELECT RAISE(ABORT, 'injected tx trigger fault');
                   END"""
            )
    finally:
        c8.close()

    with pytest.raises(sqlite3.IntegrityError, match="injected tx trigger fault"):
        def _resp_trigger_tx(url: str) -> tuple[int, bytes]:
            cat, field_name, _, _, start, ipp = _parse_query_params(url)
            if cat == "cs.LG" and field_name == "submittedDate":
                # Version advance on existing paper 2612.00001 -> would bump paper/version/job/dirty_date!
                e = _atom_entry_xml("2612.00001v2", "V2 Should Rollback", "Abs2", ["cs.LG"], end_dt - timedelta(days=2), end_dt + timedelta(hours=1))
                return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
            if cat == "cs.AI" and field_name == "submittedDate":
                e = _atom_entry_xml("2612.99001v1", "Fresh AI Rollback", "S", ["cs.AI"], end_dt + timedelta(hours=1), end_dt + timedelta(hours=1))
                return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
            return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

        run_producer(
            db_path=db8k,
            store_dir=db8k.parent,
            categories=["cs.LG", "cs.AI"],
            update_strategy="range",
            client_factory=lambda _cfg: _make_atom_client(_resp_trigger_tx)[0],
            now_fn=lambda: end_dt + timedelta(days=1),
        )

    c8 = conn(db_path=db8k, store_dir=db8k.parent)
    try:
        assert c8.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == papers_before
        assert c8.execute("SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.99001'").fetchone()[0] == 0
        assert c8.execute("SELECT latest_version FROM papers WHERE arxiv_id='2612.00001'").fetchone()[0] == 1
        assert c8.execute("SELECT COUNT(*) FROM paper_versions").fetchone()[0] == vers_before
        assert c8.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == jobs_before
        assert c8.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == dirty_before
        assert c8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == old_wm_lg
        assert c8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.AI'").fetchone()[0] == old_wm_ai
        assert c8.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0] == 2
        assert c8.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
    finally:
        c8.close()


def test_m4_bounded_streaming_merge_tracemalloc_and_version_dirty_predicates(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    from producer.producer import ProducerReport, _apply_staged_ingest, _flush_staging_batch

    # 1. Verify _apply_staged_ingest Python heap stays bounded (does not scale linearly with 1 KiB rows)
    def _measure_merge_peak(n_rows: int, tag: str) -> int:
        dbp = tmp_path / f"mem_{tag}" / "store.sqlite3"
        initialize_database(db_path=dbp, store_dir=dbp.parent)
        mc = conn(db_path=dbp, store_dir=dbp.parent)
        try:
            abs_text = "x" * 1024
            now_ms = 1_796_700_000_000
            for start_i in range(0, n_rows, 200):
                batch = [
                    {
                        "arxiv_id": f"2612.{i:05d}",
                        "version": 1,
                        "title": f"Mem Title {i}",
                        "summary": abs_text,
                        "authors_json": '["A"]',
                        "content_hash": f"h{i}",
                        "arxiv_published_at": now_ms,
                        "arxiv_updated_at": now_ms,
                        "primary_category": "cs.LG",
                        "categories_json": '["cs.LG"]',
                    }
                    for i in range(start_i, min(n_rows, start_i + 200))
                ]
                _flush_staging_batch(mc, f"r_{tag}", "cs.LG", batch, now_ms)
            prof = get_analysis_profile()
            rep = ProducerReport(run_id=f"r_{tag}")
            tracemalloc.start()
            _apply_staged_ingest(mc, f"r_{tag}", {"cs.LG": now_ms}, prof, now_ms, rep)
            _, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            assert rep.papers_inserted == n_rows
            return peak
        finally:
            mc.close()

    peak_200 = _measure_merge_peak(200, "200")
    peak_4k = _measure_merge_peak(4000, "4k")
    # 4,000 x 1 KiB rows materialized in Python was ~8-16 MB; streaming stays < 1.5 MB!
    assert peak_4k < 1_500_000, f"Streaming merge peaked too high: 200={peak_200}, 4k={peak_4k}"

    # 2. Version-only bump (same categories & URLs), metadata-only update, idempotent repeat, & same-ms monotonic dirty
    db_dirty = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_dirty, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run1 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    # Initial v1 insert (new papers do NOT mark dirty dates before analysis)
    def _v1_init(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml("2612.02058v1", "Initial Title", "Abs 1", ["cs.LG"], t_pub, t_pub),
                _atom_entry_xml("2612.02059v1", "Other Same Day", "Abs 2", ["cs.LG"], t_pub, t_pub),
            ]
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    run_producer(
        db_path=db_dirty, store_dir=store_dir, categories=["cs.LG"], update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_v1_init)[0], now_fn=lambda: t_run1,
    )
    dc = conn(db_path=db_dirty, store_dir=store_dir)
    try:
        assert dc.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
    finally:
        dc.close()

    # Version-only bump: 2612.02058v1 -> v2 with IDENTICAL categories ["cs.LG"] & URLs -> MUST mark dirty!
    t_run2 = t_run1 + timedelta(minutes=5)

    def _v2_only_bump(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "lastUpdatedDate":
            entries = [
                _atom_entry_xml("2612.02058v2", "Revised v2 Title", "Abs v2", ["cs.LG"], t_pub, t_run2 - timedelta(minutes=1)),
                _atom_entry_xml("2612.02059v1", "Other Same Day", "Abs 2", ["cs.LG"], t_pub, t_pub),
            ]
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=entries)
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_bump = run_producer(
        db_path=db_dirty, store_dir=store_dir, categories=["cs.LG"], update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_v2_only_bump)[0], now_fn=lambda: t_run2,
    )
    assert rep_bump.dirty_dates_marked == 1
    t_run2_ms = int(t_run2.timestamp() * 1000)

    # Idempotent repeat run -> marks ZERO dirty dates!
    rep_idem = run_producer(
        db_path=db_dirty, store_dir=store_dir, categories=["cs.LG"], update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_v2_only_bump)[0], now_fn=lambda: t_run2 + timedelta(seconds=10),
    )
    assert rep_idem.dirty_dates_marked == 0

    # Same-millisecond metadata-only change -> increments existing dirty_date timestamp monotonically (+1)!
    def _meta_same_ms(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "lastUpdatedDate":
            e = _atom_entry_xml("2612.02059v1", "Other Same Day", "Abs 2", ["cs.LG", "cs.AI"], t_pub, t_run2 - timedelta(seconds=1))
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_same_ms = run_producer(
        db_path=db_dirty, store_dir=store_dir, categories=["cs.LG"], update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_meta_same_ms)[0], now_fn=lambda: t_run2,
    )
    assert rep_same_ms.dirty_dates_marked == 1
    dc = conn(db_path=db_dirty, store_dir=store_dir)
    try:
        ts_dirty = dc.execute("SELECT updated_at FROM publisher_dirty_dates WHERE paper_date='2026-12-06'").fetchone()[0]
        assert ts_dirty == t_run2_ms + 1
    finally:
        dc.close()


def test_m5_v0_to_v1_reconciliation_10day_outage_and_conflict_rejection(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    legacy_row = {
        "id": "2611.00100",
        "title": "Old Legacy Title",
        "summary": "Legacy summary",
        "authors": ["Legacy Author"],
        "categories": ["cs.DC", "cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2611.00100",
        "pdf": "https://arxiv.org/pdf/2611.00100",
        "AI": {"tldr": "T", "motivation": "M", "method": "Me", "result": "R", "conclusion": "C"},
        "relevance_score": 8,
        "relevance_reason": "Matched",
        "topic": "Systems",
        "deep": False,
        "trend_tags": ["t1"],
    }
    (data_dir / "2026-11-10_AI_enhanced_English.jsonl").write_text(
        json.dumps(legacy_row) + "\n", encoding="utf-8"
    )
    import_legacy_jsonl(data_dir=data_dir, db_path=db_path, store_dir=store_dir, dry_run=False)

    current_prof = get_analysis_profile()
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                    arxiv_id, version, analysis_profile, status, created_at
                ) VALUES ('2611.00100', 0, ?, 'PENDING', 1000)""",
                (current_prof,),
            )
    finally:
        c.close()

    t_pub = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    t_now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    def _resp_v1(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name is None:
            e = _atom_entry_xml("2611.00100v1", "True Official v1 Title", "Official v1 abs", ["cs.LG", "cs.DC"], t_pub, t_now - timedelta(hours=2), authors=["Official Author"])
            floor = _atom_entry_xml("2611.00001v1", "Floor", "S", ["cs.LG"], t_pub, t_now - timedelta(days=5))
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep = run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
        client_factory=lambda _cfg: _make_atom_client(_resp_v1)[0], now_fn=lambda: t_now,
    )
    assert rep.versions_inserted == 1 and rep.jobs_superseded == 1 and rep.dirty_dates_marked == 1

    # Publisher rebuild preserves v0 legacy snapshot pairing while v1 job is still PENDING
    rebuild_all_from_db(db_path=db_path, store_dir=store_dir, data_dir=data_dir, assets_dir=assets_dir)
    line = json.loads((data_dir / "2026-11-10_AI_enhanced_English.jsonl").read_text(encoding="utf-8").splitlines()[0])
    assert line["title"] == "Old Legacy Title"

    # Subsequent confirmed v1 content_hash mismatch rejects overwrite & leaves v1 job/version untouched
    def _resp_bad_v1(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name is None:
            e = _atom_entry_xml("2611.00100v1", "Tampered v1", "Bad abs", ["cs.LG"], t_pub, t_now + timedelta(minutes=10), authors=["Official Author"])
            floor = _atom_entry_xml("2611.00001v1", "Floor", "S", ["cs.LG"], t_pub, t_now - timedelta(days=5))
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_bad = run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"],
        client_factory=lambda _cfg: _make_atom_client(_resp_bad_v1)[0], now_fn=lambda: t_now + timedelta(days=10),
    )
    assert rep_bad.version_conflicts == 1
    assert _format_arxiv_minute_bounds(datetime(2026, 12, 3, 23, 35, 16, tzinfo=timezone.utc), datetime(2026, 12, 3, 23, 35, 55, tzinfo=timezone.utc)) == ("202612032335", "202612032336")


def test_m5_sort_fallback_5000_cap_equality_and_plus1s_cli_exit2(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """Production MAX_RESULTS_PER_WINDOW=5000 sort_fallback fails (exit 2) on ==lower and +1s."""
    wm_dt = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    target_lower = wm_dt - timedelta(days=3)  # 2026-12-05T12:00:00Z
    wm_ms = int(wm_dt.timestamp() * 1000)

    for case_name, oldest_dt in (
        ("equal_bound", target_lower),
        ("plus_1s_bound", target_lower + timedelta(seconds=1)),
    ):
        db_case = tmp_path / case_name / "store.sqlite3"
        initialize_database(db_path=db_case, store_dir=db_case.parent)
        c = conn(db_path=db_case, store_dir=db_case.parent)
        try:
            with write_tx(c):
                c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (wm_ms, wm_ms, wm_ms))
        finally:
            c.close()

        # Prebuild 5,000 valid descending XML entries ending at oldest_dt (never < target_lower).
        entries_5k = []
        top_dt = oldest_dt + timedelta(hours=10)
        for i in range(5000):
            ts_i = oldest_dt if i == 4999 else top_dt - timedelta(seconds=i)
            entries_5k.append(
                _atom_entry_xml(f"2612.{70000 + i:05d}v1", f"Fallback {i}", "S", ["cs.LG"], ts_i, ts_i)
            )

        class _FallbackHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                _, field_name, _, _, start, ipp = _parse_query_params(self.path)
                if field_name == "submittedDate":
                    body = _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])
                else:
                    page_slice = entries_5k[start : start + ipp]
                    body = _atom_feed_xml(
                        total_results=5500, start_index=start, items_per_page=ipp, entries_xml=page_slice
                    )
                self.send_response(200)
                self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        srv = HTTPServer(("127.0.0.1", 0), _FallbackHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            repo_root = Path(__file__).resolve().parent.parent
            cli_script = tmp_path / f"run_cli_{case_name}.py"
            cli_script.write_text(
                (
                    "import arxiv, sys\n"
                    f"sys.path.insert(0, {str(repo_root)!r})\n"
                    f"arxiv.Client.query_url_format = 'http://127.0.0.1:{srv.server_port}/api/query?{{}}'\n"
                    "orig_init = arxiv.Client.__init__\n"
                    "def _fast_init(self, *a, **kw):\n"
                    "    kw['delay_seconds'] = 0.0\n"
                    "    kw['page_size'] = 500\n"
                    "    return orig_init(self, *a, **kw)\n"
                    "arxiv.Client.__init__ = _fast_init\n"
                    "from producer.producer import main\n"
                    "raise SystemExit(main(sys.argv[1:]))\n"
                ),
                encoding="utf-8",
            )
            env = os.environ.copy()
            for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                env.pop(k, None)
            env["NO_PROXY"] = "127.0.0.1,localhost"
            env["ARXIV_DELAY_SECONDS"] = "3.0"
            env["CATEGORIES"] = "cs.LG"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(cli_script),
                    "--once",
                    "--update-strategy",
                    "sort_fallback",
                    "--db-path",
                    str(db_case),
                    "--store-dir",
                    str(db_case.parent),
                ],
                cwd=str(repo_root),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert proc.returncode == 2, f"{case_name} expected exit 2, got {proc.returncode}: {proc.stderr}"
            assert "5000/5000" in proc.stderr
        finally:
            srv.shutdown()
            srv.server_close()

        c = conn(db_path=db_case, store_dir=db_case.parent)
        try:
            assert c.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0] == 5000
            assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
            assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == wm_ms
        finally:
            c.close()


def test_b11_profile_switch_does_not_enqueue_unchanged_or_lower_versions(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """After switching profile, ordinary Producer runs only enqueue new papers or genuine version advances."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    focus_a = tmp_path / "focus_a.txt"
    focus_b = tmp_path / "focus_b.txt"
    focus_a.write_text("Focus Area Alpha", encoding="utf-8")
    focus_b.write_text("Focus Area Beta", encoding="utf-8")
    prof_a = get_analysis_profile(focus_a)
    prof_b = get_analysis_profile(focus_b)
    assert prof_a != prof_b

    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_v2 = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
    t_now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    # Ingest v2 under profile A and store SUCCEEDED result for prof_a
    def _init_v2(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            e = _atom_entry_xml("2612.60001v2", "V2 Title", "V2 Abs", ["cs.LG"], t_pub, t_v2)
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"], focus_path=focus_a,
        client_factory=lambda _cfg: _make_atom_client(_init_v2)[0], now_fn=lambda: t_now,
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET status='SUCCEEDED' WHERE arxiv_id='2612.60001' AND version=2 AND analysis_profile=?", (prof_a,))
            c.execute(
                """INSERT INTO analysis_results(
                    arxiv_id, version, analysis_profile, input_hash, prompt_version, decision, relevance, payload_json, created_at, updated_at
                ) VALUES ('2612.60001', 2, ?, 'ih', 'p1', 'INCLUDE', 8, '{}', 1000, 1000)""",
                (prof_a,),
            )
    finally:
        c.close()

    # Switch to profile B, serve ONLY v1 -> MUST NOT enqueue v2 under prof_b!
    def _only_v1(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name is None:
            e = _atom_entry_xml("2612.60001v1", "V1 Old Title", "V1 Abs", ["cs.LG"], t_pub, t_now - timedelta(hours=1))
            floor = _atom_entry_xml("2612.00001v1", "Floor", "S", ["cs.LG"], t_pub - timedelta(days=5), t_pub - timedelta(days=5))
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_v1 = run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"], focus_path=focus_b,
        client_factory=lambda _cfg: _make_atom_client(_only_v1)[0], now_fn=lambda: t_now + timedelta(minutes=10),
    )
    assert rep_v1.jobs_enqueued == 0

    # Serve same-version v2 repeat under profile B -> still MUST NOT enqueue v2 under prof_b!
    def _repeat_v2(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name is None:
            e = _atom_entry_xml("2612.60001v2", "V2 Title", "V2 Abs", ["cs.LG"], t_pub, t_now + timedelta(minutes=5))
            floor = _atom_entry_xml("2612.00001v1", "Floor", "S", ["cs.LG"], t_pub - timedelta(days=5), t_pub - timedelta(days=5))
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_rep = run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"], focus_path=focus_b,
        client_factory=lambda _cfg: _make_atom_client(_repeat_v2)[0], now_fn=lambda: t_now + timedelta(minutes=20),
    )
    assert rep_rep.jobs_enqueued == 0

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE arxiv_id='2612.60001' AND analysis_profile=?", (prof_b,)).fetchone()[0] == 0
        assert c.execute("SELECT latest_version FROM papers WHERE arxiv_id='2612.60001'").fetchone()[0] == 2
    finally:
        c.close()

    # Genuine advance v2 -> v3 DOES enqueue v3 under profile B!
    def _bump_v3(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name is None:
            e = _atom_entry_xml("2612.60001v3", "V3 New Title", "V3 Abs", ["cs.LG"], t_pub, t_now + timedelta(minutes=25))
            floor = _atom_entry_xml("2612.00001v1", "Floor", "S", ["cs.LG"], t_pub - timedelta(days=5), t_pub - timedelta(days=5))
            return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e, floor])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_v3 = run_producer(
        db_path=db_path, store_dir=store_dir, categories=["cs.LG"], focus_path=focus_b,
        client_factory=lambda _cfg: _make_atom_client(_bump_v3)[0], now_fn=lambda: t_now + timedelta(minutes=30),
    )
    assert rep_v3.jobs_enqueued == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j = c.execute(
            "SELECT version, status FROM analysis_jobs WHERE arxiv_id='2612.60001' AND analysis_profile=?",
            (prof_b,),
        ).fetchone()
        assert (j["version"], j["status"]) == (3, "PENDING")
    finally:
        c.close()


def test_b12_wrong_category_atom_fails_both_strategies_preserving_crosslist(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """Wrong-category Atom entries fail CoverageError in both strategies without advancing watermarks."""
    t_now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t_wm = t_now - timedelta(days=1)
    wm_ms = int(t_wm.timestamp() * 1000)

    # 1. Range strategy: valid submittedDate page stages 1 row, then lastUpdatedDate serves cs.NI-only entry
    db_range = tmp_path / "b12_range" / "store.sqlite3"
    initialize_database(db_path=db_range, store_dir=db_range.parent)
    c = conn(db_path=db_range, store_dir=db_range.parent)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (wm_ms, wm_ms, wm_ms))
    finally:
        c.close()

    def _resp_wrong_range(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            e = _atom_entry_xml("2612.81001v1", "Valid LG", "S", ["cs.LG"], t_now - timedelta(hours=2), t_now - timedelta(hours=2))
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        if field_name == "lastUpdatedDate":
            e_bad = _atom_entry_xml("2612.81002v1", "Wrong NI", "S", ["cs.NI"], t_now - timedelta(hours=1), t_now - timedelta(hours=1))
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e_bad])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    with pytest.raises(CoverageError) as exc_r:
        run_producer(
            db_path=db_range, store_dir=db_range.parent, categories=["cs.LG"], update_strategy="range",
            client_factory=lambda _cfg: _make_atom_client(_resp_wrong_range)[0], now_fn=lambda: t_now,
        )
    msg_r = str(exc_r.value)
    assert "2612.81002v1" in msg_r and "cs.NI" in msg_r and "offset=0" in msg_r and "query=" in msg_r

    c = conn(db_path=db_range, store_dir=db_range.parent)
    try:
        assert c.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
        assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == wm_ms
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE arxiv_id='2612.81001'").fetchone()[0] == 1
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
    finally:
        c.close()

    # 2. sort_fallback strategy: valid submittedDate page stages 1 row, then crossing page has below-floor cs.NI-only entry
    db_fb = tmp_path / "b12_fb" / "store.sqlite3"
    initialize_database(db_path=db_fb, store_dir=db_fb.parent)
    c = conn(db_path=db_fb, store_dir=db_fb.parent)
    try:
        with write_tx(c):
            c.execute("INSERT INTO producer_state VALUES ('cs.LG', ?, ?, ?)", (wm_ms, wm_ms, wm_ms))
    finally:
        c.close()

    def _resp_wrong_fb(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            e = _atom_entry_xml("2612.81003v1", "Valid LG Sub", "S", ["cs.LG"], t_now - timedelta(hours=3), t_now - timedelta(hours=3))
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e])
        e_ok = _atom_entry_xml("2612.81003v1", "Valid LG Sub", "S", ["cs.LG"], t_now - timedelta(hours=3), t_now - timedelta(hours=3))
        e_bad_floor = _atom_entry_xml("2612.81004v1", "Wrong Floor NI", "S", ["cs.NI"], t_wm - timedelta(days=5), t_wm - timedelta(days=5))
        return 200, _atom_feed_xml(total_results=2, start_index=start, items_per_page=ipp, entries_xml=[e_ok, e_bad_floor])

    with pytest.raises(CoverageError) as exc_f:
        run_producer(
            db_path=db_fb, store_dir=db_fb.parent, categories=["cs.LG"], update_strategy="sort_fallback",
            client_factory=lambda _cfg: _make_atom_client(_resp_wrong_fb)[0], now_fn=lambda: t_now,
        )
    msg_f = str(exc_f.value)
    assert "2612.81004v1" in msg_f and "cs.NI" in msg_f and "offset=0" in msg_f and "query=" in msg_f

    c = conn(db_path=db_fb, store_dir=db_fb.parent)
    try:
        assert c.execute("SELECT status FROM producer_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0] == "failed"
        assert c.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == wm_ms
        assert c.execute("SELECT COUNT(*) FROM staging_papers WHERE arxiv_id='2612.81003'").fetchone()[0] == 1
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
    finally:
        c.close()

    # 3. Valid cross-list (primary_category='cs.RO', categories=['cs.RO', 'cs.ET', 'cs.NI']) queried under cs.NI succeeds
    db_xl = tmp_path / "b12_xl" / "store.sqlite3"
    initialize_database(db_path=db_xl, store_dir=db_xl.parent)

    def _resp_valid_xl(url: str) -> tuple[int, bytes]:
        _, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name is None:
            e_xl = _atom_entry_xml(
                "2612.81005v1", "Valid Crosslist", "S", ["cs.RO", "cs.ET", "cs.NI"],
                t_now - timedelta(hours=2), t_now - timedelta(hours=2),
            )
            return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[e_xl])
        return 200, _atom_feed_xml(total_results=0, start_index=start, items_per_page=ipp, entries_xml=[])

    rep_xl = run_producer(
        db_path=db_xl, store_dir=db_xl.parent, categories=["cs.NI"], update_strategy="sort_fallback",
        client_factory=lambda _cfg: _make_atom_client(_resp_valid_xl)[0], now_fn=lambda: t_now,
    )
    assert rep_xl.papers_inserted == 1
    c = conn(db_path=db_xl, store_dir=db_xl.parent)
    try:
        row_xl = c.execute("SELECT primary_category, categories_json FROM papers WHERE arxiv_id='2612.81005'").fetchone()
        assert row_xl["primary_category"] == "cs.RO"
        assert json.loads(row_xl["categories_json"]) == ["cs.RO", "cs.ET", "cs.NI"]
    finally:
        c.close()


def test_task4a_producer_metadata_capture_absent_refresh_removal_and_malformed(
    isolated_env: dict[str, Path],
) -> None:
    from quality.models import (
        MAX_ARXIV_COMMENTS_LENGTH,
        MAX_ARXIV_DOI_LENGTH,
        MAX_ARXIV_JOURNAL_REF_LENGTH,
    )

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t_fetch = datetime(2026, 12, 8, 12, 0, 5, tzinfo=timezone.utc)
    t_commit = datetime(2026, 12, 8, 12, 0, 9, tzinfo=timezone.utc)

    # Run 1: one paper with comment/journal/DOI and one with absent optional fields.
    def _run1(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml(
                    "2612.03001v1",
                    "Metadata Paper",
                    "Abstract One",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="Accepted at MLSys 2026. Code: https://github.com/Org/Repo",
                    journal_ref="Journal X 2026",
                    doi="10.1234/example.1",
                ),
                _atom_entry_xml(
                    "2612.03002v1",
                    "No Optional Fields",
                    "Abstract Two",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                ),
            ]
            return 200, _atom_feed_xml(
                total_results=2, start_index=start, items_per_page=ipp, entries_xml=entries
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client1, adapter1 = _make_atom_client(_run1)
    calls = iter([t_run, t_fetch, t_commit])

    def _now1() -> datetime:
        try:
            return next(calls)
        except StopIteration:
            return t_commit

    report1 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client1,
        now_fn=_now1,
    )
    assert report1.papers_inserted == 2
    assert report1.versions_inserted == 2
    assert len(adapter1.urls) == 2

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        obs = c.execute(
            """SELECT comments, journal_ref, doi, observed_at, source,
                      identity_provenance, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03001' AND version=1"""
        ).fetchall()
        assert len(obs) == 1
        row = obs[0]
        assert row["comments"] == (
            "Accepted at MLSys 2026. Code: https://github.com/Org/Repo"
        )
        assert row["journal_ref"] == "Journal X 2026"
        assert row["doi"] == "10.1234/example.1"
        assert int(row["observed_at"]) == int(t_fetch.timestamp() * 1000)
        assert row["source"] == "arxiv"
        assert row["identity_provenance"] == "verified_exact"
        assert int(row["fetch_token"]) > 0
        decls = c.execute(
            """SELECT repo_key, declaration_provenance
               FROM quality_repository_declarations
               WHERE arxiv_id='2612.03001' ORDER BY repo_key"""
        ).fetchall()
        assert [(d["repo_key"], d["declaration_provenance"]) for d in decls] == [
            ("org/repo", "verified_exact")
        ]
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations WHERE arxiv_id='2612.03001' AND ended_at IS NULL"
        ).fetchone()[0] == 1

        absent = c.execute(
            """SELECT comments, journal_ref, doi, observed_at
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03002' AND version=1"""
        ).fetchone()
        assert absent is not None
        assert absent["comments"] is None
        assert absent["journal_ref"] is None
        assert absent["doi"] is None
        assert int(absent["observed_at"]) == int(t_fetch.timestamp() * 1000)
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.03002'"
        ).fetchone()[0] == 0
    finally:
        c.close()

    # Run 2: same content hash, comment refresh removes the link.
    t_run2 = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)
    t_fetch2 = datetime(2026, 12, 8, 13, 0, 4, tzinfo=timezone.utc)
    t_commit2 = datetime(2026, 12, 8, 13, 0, 8, tzinfo=timezone.utc)

    def _run2(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml(
                    "2612.03001v1",
                    "Metadata Paper",
                    "Abstract One",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="No repository link now.",
                    journal_ref="Journal X 2026",
                    doi="10.1234/example.1",
                )
            ]
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=entries
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client2, adapter2 = _make_atom_client(_run2)
    calls2 = iter([t_run2, t_fetch2, t_commit2])

    def _now2() -> datetime:
        try:
            return next(calls2)
        except StopIteration:
            return t_commit2

    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client2,
        now_fn=_now2,
    )
    assert len(adapter2.urls) == len(adapter1.urls)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        observations = c.execute(
            """SELECT comments, observed_at, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03001' AND version=1
               ORDER BY fetch_token ASC"""
        ).fetchall()
        assert [r["comments"] for r in observations] == [
            "Accepted at MLSys 2026. Code: https://github.com/Org/Repo",
            "No repository link now.",
        ]
        assert int(observations[1]["observed_at"]) == int(
            t_fetch2.timestamp() * 1000
        )
        assert int(observations[1]["fetch_token"]) > int(
            observations[0]["fetch_token"]
        )
        ended = c.execute(
            """SELECT ended_at FROM quality_repository_associations
               WHERE arxiv_id='2612.03001' AND repo_key='org/repo'"""
        ).fetchone()
        assert ended is not None and ended["ended_at"] is not None
    finally:
        c.close()

    # Run 3: over-limit optional fields are rejected without failing ingestion.
    t_run3 = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)
    t_fetch3 = datetime(2026, 12, 8, 14, 0, 3, tzinfo=timezone.utc)
    t_commit3 = datetime(2026, 12, 8, 14, 0, 6, tzinfo=timezone.utc)

    def _run3(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml(
                    "2612.03003v1",
                    "Malformed Optional Paper",
                    "Abstract Three",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="x" * (MAX_ARXIV_COMMENTS_LENGTH + 10),
                    journal_ref="j" * (MAX_ARXIV_JOURNAL_REF_LENGTH + 10),
                    doi="d" * (MAX_ARXIV_DOI_LENGTH + 10),
                )
            ]
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=entries
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client3, _adapter3 = _make_atom_client(_run3)
    calls3 = iter([t_run3, t_fetch3, t_commit3])

    def _now3() -> datetime:
        try:
            return next(calls3)
        except StopIteration:
            return t_commit3

    report3 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client3,
        now_fn=_now3,
    )
    assert report3.papers_inserted == 1
    assert report3.versions_inserted == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute(
            "SELECT COUNT(*) FROM paper_versions WHERE arxiv_id='2612.03003' AND version=1"
        ).fetchone()[0] == 1
        malformed_obs = c.execute(
            """SELECT comments, journal_ref, doi, observed_at
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03003' AND version=1"""
        ).fetchone()
        assert malformed_obs is not None
        assert malformed_obs["comments"] is None
        assert malformed_obs["journal_ref"] is None
        assert malformed_obs["doi"] is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.03003'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_task4a_cross_category_winner_and_version_conflict_guard(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    # Same version observed in two categories with tied staging rank: ascending
    # category cs.AI wins, so its sidecar payload/declaration must be persisted.
    def _tie_feed(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name != "submittedDate" or cat not in ("cs.AI", "cs.LG"):
            return 200, _atom_feed_xml(
                total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
            )
        comment = (
            "Code: https://github.com/Tie/One"
            if cat == "cs.AI"
            else "Code: https://github.com/Tie/Two"
        )
        entry = _atom_entry_xml(
            "2612.03010v1",
            "Tie Paper",
            "Tie Abstract",
            ["cs.AI", "cs.LG"],
            t_pub,
            t_pub,
            comment=comment,
        )
        return 200, _atom_feed_xml(
            total_results=1, start_index=start, items_per_page=ipp, entries_xml=[entry]
        )

    client, _adapter = _make_atom_client(_tie_feed)
    report = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG", "cs.AI"],
        update_strategy="range",
        client_factory=lambda _cfg: client,
        now_fn=lambda: t_run,
    )
    assert report.papers_inserted == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        obs = c.execute(
            """SELECT comments
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03010' AND version=1"""
        ).fetchall()
        assert [r["comments"] for r in obs] == [
            "Code: https://github.com/Tie/One"
        ]
        decls = c.execute(
            """SELECT repo_key FROM quality_repository_declarations
               WHERE arxiv_id='2612.03010'"""
        ).fetchall()
        assert [d["repo_key"] for d in decls] == ["tie/one"]
    finally:
        c.close()

    # Version content conflict preserves existing row and admits no new metadata observation.
    def _conflict_run1(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entry = _atom_entry_xml(
                "2612.03011v1",
                "Original Title",
                "Original Abstract",
                ["cs.LG"],
                t_pub,
                t_pub,
                comment="Code: https://github.com/Conflict/One",
            )
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=[entry]
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client1, _ = _make_atom_client(_conflict_run1)
    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client1,
        now_fn=lambda: t_run,
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        before_count = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.03011'"
        ).fetchone()[0]
        before_obs = c.execute(
            "SELECT comments, observed_at, fetch_token FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.03011'"
        ).fetchone()
        original_hash = c.execute(
            "SELECT content_hash FROM paper_versions WHERE arxiv_id='2612.03011' AND version=1"
        ).fetchone()[0]
    finally:
        c.close()
    assert before_count == 1

    t_run2 = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)

    def _conflict_run2(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entry = _atom_entry_xml(
                "2612.03011v1",
                "Changed Title",
                "Changed Abstract",
                ["cs.LG"],
                t_pub,
                t_pub,
                comment="Code: https://github.com/Conflict/Two",
            )
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=[entry]
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client2, _ = _make_atom_client(_conflict_run2)
    rep2 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client2,
        now_fn=lambda: t_run2,
    )
    assert rep2.version_conflicts == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute(
            "SELECT content_hash FROM paper_versions WHERE arxiv_id='2612.03011' AND version=1"
        ).fetchone()[0] == original_hash
        after_rows = c.execute(
            """SELECT comments, observed_at, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03011'"""
        ).fetchall()
        assert len(after_rows) == 1
        assert after_rows[0]["comments"] == before_obs["comments"]
        assert int(after_rows[0]["observed_at"]) == int(before_obs["observed_at"])
        assert int(after_rows[0]["fetch_token"]) == int(before_obs["fetch_token"])
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.03011' AND repo_key='conflict/two'"
        ).fetchone()[0] == 0
    finally:
        c.close()
