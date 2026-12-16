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

__all__ = [
    name for name in list(globals()) if not name.startswith("__")
]
