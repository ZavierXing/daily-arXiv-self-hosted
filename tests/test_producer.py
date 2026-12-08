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
) -> str:
    id_tag = f"<id>http://arxiv.org/abs/{html.escape(short_id)}</id>" if short_id is not None else ""
    auth_xml = "".join(
        f"<author><name>{html.escape(a)}</name></author>" for a in (authors or ["Alice Researcher"])
    )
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

    # Papers in the 14-day outage gap (Dec 3 & Dec 6) plus Dec 14
    outage_papers = [
        ("2612.00101v1", datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)),
        ("2612.00102v1", datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)),
        ("2612.00103v1", datetime(2026, 12, 14, 15, 0, tzinfo=timezone.utc)),
    ]
    observed_bounds: list[tuple[str, datetime, datetime]] = []

    def _outage_resp(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, we, start, ipp = _parse_query_params(url)
        if field_name is not None:
            observed_bounds.append((field_name, ws, we))
            matched = [
                _atom_entry_xml(sid, f"T {sid}", "S", [cat], dt, dt)
                for sid, dt in outage_papers
                if ws <= dt <= we
            ]
            return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=matched)
        floor_marker = _atom_entry_xml("2611.99999v1", "Floor", "S", [cat], dec1 - timedelta(days=5), dec1 - timedelta(days=4))
        return 200, _atom_feed_xml(total_results=1, start_index=start, items_per_page=ipp, entries_xml=[floor_marker])

    # Run 1-day backfill on Dec 15: must expand back to Dec 1 - 3d = Nov 28, covering Dec 3 & Dec 6!
    rep = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        backfill_days=1,
        client_factory=lambda _cfg: _make_atom_client(_outage_resp)[0],
        now_fn=lambda: dec15,
    )
    assert rep.papers_inserted == 3
    assert observed_bounds[0] == (
        "submittedDate",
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

    # 2. Single queried minute [12:00, 12:01] saturated at 5,000 MUST fail at depth 0
    with pytest.raises(CoverageError, match="Window saturated"):
        def _resp_1min_sat(url: str) -> tuple[int, bytes]:
            _, _, _, _, start, ipp = _parse_query_params(url)
            n_entries = max(0, min(ipp, 5000 - start))
            entries = [
                _atom_entry_xml(f"2612.{90000 + start + i:05d}v1", "Sat", "S", ["cs.LG"], m0, m0)
                for i in range(n_entries)
            ]
            return 200, _atom_feed_xml(total_results=5000, start_index=start, items_per_page=ipp, entries_xml=entries)
        c1b = conn(db_path=db1, store_dir=db1.parent)
        try:
            cfg1 = load_producer_config(categories=["cs.LG"])
            _fetch_date_window(
                c1b, _make_atom_client(_resp_1min_sat)[0], "r1min", "cs.LG", "submittedDate",
                m0 + timedelta(seconds=10), m0 + timedelta(seconds=50), cfg1, ProducerReport(run_id="r1min"),
            )
        finally:
            c1b.close()

    # 3. Depth-8 saturation on a 10-day range fails cleanly at depth 8
    d10_start = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    d10_end = datetime(2026, 12, 11, 0, 0, tzinfo=timezone.utc)
    def _resp_always_5000(url: str) -> tuple[int, bytes]:
        _, _, ws, _, start, ipp = _parse_query_params(url)
        n_entries = max(0, min(ipp, 5000 - start))
        entries = [
            _atom_entry_xml(f"2612.{50000 + start + i:05d}v1", "Dense", "S", ["cs.LG"], ws, ws)
            for i in range(n_entries)
        ]
        return 200, _atom_feed_xml(total_results=5000, start_index=start, items_per_page=ipp, entries_xml=entries)

    with pytest.raises(CoverageError, match="at depth=8"):
        c1c = conn(db_path=db1, store_dir=db1.parent)
        try:
            cfg1 = load_producer_config(categories=["cs.LG"])
            _fetch_date_window(
                c1c, _make_atom_client(_resp_always_5000)[0], "rd8", "cs.LG", "submittedDate",
                d10_start, d10_end, cfg1, ProducerReport(run_id="rd8"),
            )
        finally:
            c1c.close()

    # 4. Production 5,000 cap with 8,000 papers in primary range mode (submittedDate + lastUpdatedDate)
    db8k = tmp_path / "m4_8k" / "store.sqlite3"
    end_dt = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    start_dt = end_dt - timedelta(days=3)
    step_sec = int((end_dt - start_dt).total_seconds()) // 8050
    all_8k = [
        (f"2612.{i + 1:05d}v1", start_dt + timedelta(seconds=(i + 1) * step_sec))
        for i in range(8000)
    ]

    def _resp_8k_range(url: str) -> tuple[int, bytes]:
        cat, field_name, ws, we, start, ipp = _parse_query_params(url)
        matched = [
            _atom_entry_xml(sid, f"P8K {sid}", "Abstract text", [cat], dt, dt)
            for sid, dt in reversed(all_8k)
            if ws <= dt <= we
        ]
        if len(matched) >= 5000:
            # First page validated (200 entries) before splitter recurses
            return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=matched[:ipp])
        page_slice = matched[start : start + ipp]
        return 200, _atom_feed_xml(total_results=len(matched), start_index=start, items_per_page=ipp, entries_xml=page_slice)

    rep_8k = run_producer(
        db_path=db8k,
        store_dir=db8k.parent,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: _make_atom_client(_resp_8k_range, page_size=200)[0],
        now_fn=lambda: end_dt,
    )
    assert rep_8k.windows_split > 0
    assert rep_8k.papers_inserted == 8000
    assert rep_8k.jobs_enqueued == 8000

    # 5. Final transaction failure rolls back ALL papers, versions, jobs, and watermarks cleanly
    c8 = conn(db_path=db8k, store_dir=db8k.parent)
    try:
        old_wm = c8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0]
    finally:
        c8.close()

    import producer.producer as prod_mod

    real_upsert_dirty = prod_mod._apply_staged_ingest

    def _fail_final_commit(c, run_id, wms, prof, now_ms, rep):
        raise ProducerError("injected final commit failure")

    monkeypatch.setattr(prod_mod, "_apply_staged_ingest", _fail_final_commit)
    with pytest.raises(ProducerError, match="injected final commit failure"):
        run_producer(
            db_path=db8k,
            store_dir=db8k.parent,
            categories=["cs.LG"],
            update_strategy="range",
            client_factory=lambda _cfg: _make_atom_client(
                lambda u: (
                    200,
                    _atom_feed_xml(
                        total_results=1 if _parse_query_params(u)[1] == "submittedDate" else 0,
                        start_index=_parse_query_params(u)[4],
                        items_per_page=_parse_query_params(u)[5],
                        entries_xml=[
                            _atom_entry_xml("2612.99001v1", "ShouldRollback", "S", ["cs.LG"], end_dt + timedelta(hours=1), end_dt + timedelta(hours=1))
                        ] if _parse_query_params(u)[1] == "submittedDate" else [],
                    ),
                )
            )[0],
            now_fn=lambda: end_dt + timedelta(days=1),
        )
    monkeypatch.undo()

    c8 = conn(db_path=db8k, store_dir=db8k.parent)
    try:
        assert c8.execute("SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.99001'").fetchone()[0] == 0
        assert c8.execute("SELECT last_successful_watermark FROM producer_state WHERE category='cs.LG'").fetchone()[0] == old_wm
        assert c8.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0] >= 1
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
