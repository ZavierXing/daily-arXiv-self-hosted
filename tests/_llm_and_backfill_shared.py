"""Tests for strict Codex CLI driver, 12+1 marker parser, profile backfill, and Consumer CLI wiring."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Sequence

import pytest

from ai.llm import (
    REQUIRED_ALL_MARKERS,
    CodexConfigError,
    CodexError,
    MarkerParseError,
    build_analysis_prompt,
    compute_analysis_input_hash,
    load_codex_config,
    parse_analysis_markers,
    run_codex_exec,
    validate_startup_profile_and_focus,
)
from consumer.config import load_consumer_config
from consumer.consumer import JobSuccessOutput, main as consumer_main, run_consumer_once
from producer.enqueue_profile_backfill import BackfillError, enqueue_profile_backfill
from publisher.publisher import format_jsonl_record
from storage.config import ConfigError, DEFAULT_PROMPT_VERSION, get_analysis_profile
from storage.db import conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database


def _make_item_block(idx: int, *, performance: str = "1.8x throughput over baseline") -> str:
    return (
        f"@@ITEM {idx}@@\n"
        "@@RELEVANCE@@ 8\n"
        "@@DECISION@@ INCLUDE\n"
        "@@CONTENT@@ TRAINING\n"
        "@@TOPICS@@ distributed training; fault tolerance\n"
        f"@@TLDR@@ Paper {idx} improves checkpoint recovery.\n"
        f"@@MOTIVATION@@ Reduce GPU idle time during failures for item {idx}.\n"
        "@@METHOD@@ Asynchronous sharded state snapshots.\n"
        "@@RESULT@@ Cuts recovery overhead by 45%.\n"
        "@@CONCLUSION@@ Practical for large clusters.\n"
        "@@CORE_PROBLEM@@ Checkpoint stalls on node loss.\n"
        "@@APPROACH@@ Pipelined CPU-host staging.\n"
        f"@@PERFORMANCE@@ {performance}\n"
        "@@ENGINEERING_VALUE@@ High drop-in applicability.\n"
        "@@RELEVANCE_REASON@@ Directly addresses fault-tolerant distributed ML.\n"
    )


def _write_fake_codex(path: Path, script_body: str) -> Path:
    path.write_text("#!" + sys.executable + "\n" + script_body, encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _setup_codex_home(
    codex_home: Path,
    *,
    provider_id: str = "openai_no_retry",
    wire_api: str = "responses",
    request_max_retries: int = 0,
    stream_max_retries: int = 0,
    requires_openai_auth: bool = True,
    env_key: str | None = None,
    base_url: str | None = None,
    write_auth_json: bool = True,
    model: str = "gpt-6-luna",
    effort: str = "max",
) -> Path:
    codex_home.mkdir(parents=True, exist_ok=True)
    lines = [
        f'model = "{model}"',
        f'model_reasoning_effort = "{effort}"',
        f'model_provider = "{provider_id}"',
        "",
        f"[model_providers.{provider_id}]",
        'name = "OpenAI Zero Retry"',
        f'wire_api = "{wire_api}"',
        f"request_max_retries = {request_max_retries}",
        f"stream_max_retries = {stream_max_retries}",
    ]
    if base_url is not None:
        lines.append(f'base_url = "{base_url}"')
    if requires_openai_auth:
        lines.append("requires_openai_auth = true")
    if env_key is not None:
        lines.append(f'env_key = "{env_key}"')
    (codex_home / "config.toml").write_text("\n".join(lines) + "\n", encoding="utf-8")
    if write_auth_json:
        (codex_home / "auth.json").write_text(
            '{"tokens": {"access_token": "fixture-token"}}', encoding="utf-8"
        )
    return codex_home




























def _seed_paper_row(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    title: str = "Valid Title",
    summary: str = "Valid Abstract",
    paper_date: str = "2026-12-08",
    profile: str,
    created_at: int = 1000,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                first_seen_at, latest_version_first_seen_at, latest_version,
                categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
            ) VALUES (?, ?, 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
            (arxiv_id, paper_date),
        )
        c.execute(
            """INSERT INTO paper_versions (
                arxiv_id, version, title, summary, authors_json, content_hash,
                content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
            ) VALUES (?, 1, ?, ?, '["Author"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
            (arxiv_id, title, summary, f"ch_{arxiv_id}"),
        )
        c.execute(
            "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
            "VALUES (?, 1, ?, 'PENDING', ?)",
            (arxiv_id, profile, created_at),
        )

__all__ = [
    name for name in list(globals()) if not name.startswith("__")
]
