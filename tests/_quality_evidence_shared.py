"""Offline tests for source-backed evidence contracts, eligibility, storage, and retention."""

from __future__ import annotations

import ast
import importlib.util
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from quality.eligibility import (
    FreshnessPolicy,
    comments_contain_publication_statement,
)
from quality.models import (
    ARXIV_SOURCE,
    CITATION_ACCEPTED,
    GITHUB_SOURCE,
    MAX_ARXIV_COMMENTS_LENGTH,
    MAX_ARXIV_DOI_LENGTH,
    MAX_ARXIV_JOURNAL_REF_LENGTH,
    MAX_ARXIV_SUMMARY_LENGTH,
    MAX_ARXIV_TITLE_LENGTH,
    MAX_DECLARATION_TEXT_LENGTH,
    MAX_MANIFEST_JSON_BYTES,
    MAX_MANIFEST_JSON_COLLECTION_SIZE,
    MAX_MANIFEST_JSON_DEPTH,
    MAX_MANIFEST_JSON_STRING_LENGTH,
    MAX_PROVIDER_JSON_COLLECTION_SIZE,
    MAX_PROVIDER_JSON_STRING_LENGTH,
    MAX_PROVIDER_RESPONSE_BYTES,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.outcomes import (
    ProviderResponse,
    SourceOutcome,
    canonical_repository_from_identity,
    classify_github_repository_response,
    classify_semantic_scholar_response,
    is_valid_provider_timestamp,
    parse_github_declarations,
    parse_github_declarations_from_fields,
    parse_github_response_full_name,
    semantic_scholar_lookup_path,
)
from quality.storage import (
    allocate_fetch_token,
    commit_citation_outcome,
    commit_repository_outcome,
    get_arxiv_metadata_attempt,
    get_citation_attempt,
    get_provider_state,
    get_repository_attempt,
    provider_wait_until,
    list_arxiv_metadata_observations,
    list_citation_observations,
    list_repository_observations,
    project_paper_evidence,
    prune_unreferenced_repository_evidence,
    record_arxiv_metadata_attempt,
    record_arxiv_metadata_observation,
    record_citation_attempt,
    record_citation_observation,
    record_repository_attempt,
    record_repository_observation,
)
from retention.retention import run_retention
from storage.db import DatabaseNotInitializedError, conn, write_tx
from storage.migrate import (
    MigrationError,
    _build_reference_db,
    _validate_target_schema,
    initialize_database,
)
from storage.schema import TARGET_SCHEMA_VERSION, TARGET_TABLES, dumps_json_strict

NOW = 1_765_000_000_000


def _seed_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    paper_date: str = "2026-12-10",
    seen_ms: int = NOW,
    summary: str | None = None,
) -> None:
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
                seen_ms,
                seen_ms,
                seen_ms,
                seen_ms,
                version,
                dumps_json_strict(["cs.LG"]),
                "cs.LG",
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                seen_ms,
                seen_ms,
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
                f"Title for {arxiv_id}",
                summary if summary is not None else f"Summary for {arxiv_id}",
                dumps_json_strict(["Author A"]),
                f"hash_{arxiv_id}_v{version}",
                seen_ms,
                seen_ms,
                seen_ms,
            ),
        )


_UNSET = object()


def _record_meta(
    c: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    returned_id: Any = _UNSET,
    returned_version: Any = _UNSET,
    **kwargs: Any,
):
    if returned_id is _UNSET and returned_version is _UNSET:
        returned_id = f"{arxiv_id}v{version}"
    elif returned_id is _UNSET:
        returned_id = None
    if returned_version is _UNSET:
        returned_version = None
    return record_arxiv_metadata_observation(
        c,
        arxiv_id=arxiv_id,
        version=version,
        now_ms=now_ms,
        returned_id=returned_id,
        returned_version=returned_version,
        **kwargs,
    )


def _validated_store(isolated_env: dict[str, Path]) -> sqlite3.Connection:
    initialize_database(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    return conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])


def _drop_columns_if_present(
    raw: sqlite3.Connection, table: str, columns: tuple[str, ...]
) -> None:
    existing = {
        str(row[1]) for row in raw.execute(f"PRAGMA table_info({table})").fetchall()
    }
    for column in columns:
        if column in existing:
            raw.execute(f"ALTER TABLE {table} DROP COLUMN {column}")


def _downgrade_schema(db_path: Path, version: int) -> None:
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        if version <= 4:
            for table in (
                "quality_provider_state",
                "quality_repository_declarations",
                "quality_repository_observations",
            ):
                _drop_columns_if_present(
                    raw, table, ("failure_token_cutoff", "declaration_provenance", "fact_provenance")
                )
            if version <= 3:
                _drop_columns_if_present(
                    raw,
                    "quality_repository_associations",
                    ("declaration_provenance",),
                )
        if version <= 3:
            for name in (
                "quality_repository_association_events",
                "quality_repository_association_observations",
            ):
                raw.execute(f"DROP TABLE {name}")
            _drop_columns_if_present(
                raw,
                "quality_arxiv_metadata_observations",
                ("identity_provenance",),
            )
        if version <= 2:
            for name in (
                "quality_repository_attempt_events",
                "quality_repository_associations",
                "quality_provider_attempts",
            ):
                raw.execute(f"DROP TABLE {name}")
        raw.execute(
            "UPDATE schema_meta SET value=? WHERE key='target_schema_version'",
            (str(version),),
        )
        raw.commit()
    finally:
        raw.close()


def _downgrade_to_v2_schema(db_path: Path) -> None:
    _downgrade_schema(db_path, 2)


def _downgrade_to_v3_schema(db_path: Path) -> None:
    _downgrade_schema(db_path, 3)


def _downgrade_to_v4_schema(db_path: Path) -> None:
    _downgrade_schema(db_path, 4)


def _ss_ok(arxiv_id: str, count: Any) -> ProviderResponse:
    return ProviderResponse(
        status=200,
        body={"externalIds": {"ArXiv": arxiv_id}, "citationCount": count},
    )


def _gh_ok(full_name: str, **overrides: Any) -> ProviderResponse:
    payload: dict[str, Any] = {
        "full_name": full_name,
        "private": False,
        "visibility": "public",
        "stargazers_count": 120,
        "forks_count": 15,
        "archived": False,
        "pushed_at": "2026-12-01T12:00:00Z",
    }
    payload.update(overrides)
    return ProviderResponse(status=200, body=payload)


def _raw_seed_paper_version(
    raw: sqlite3.Connection, arxiv_id: str, now_ms: int
) -> None:
    raw.execute(
        """INSERT INTO papers (
               arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
               first_seen_at, latest_version_first_seen_at, latest_version,
               categories_json, primary_category, abs_url, pdf_url,
               created_at, updated_at
           ) VALUES (?, '2025-12-10', ?, ?, ?, ?, 1, '["cs.LG"]', 'cs.LG',
                     ?, ?, ?, ?)""",
        (
            arxiv_id,
            now_ms,
            now_ms,
            now_ms,
            now_ms,
            f"https://arxiv.org/abs/{arxiv_id}",
            f"https://arxiv.org/pdf/{arxiv_id}",
            now_ms,
            now_ms,
        ),
    )
    raw.execute(
        """INSERT INTO paper_versions (
               arxiv_id, version, title, summary, authors_json, content_hash,
               content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
           ) VALUES (?, 1, 'Title', 'Summary', '["A"]', ?, 'arxiv_api', ?, ?, ?)""",
        (arxiv_id, f"hash_{arxiv_id}", now_ms, now_ms, now_ms),
    )
















def _walk_values(obj: Any) -> list[Any]:
    values: list[Any] = []
    if isinstance(obj, dict):
        for key, value in obj.items():
            values.append(key)
            values.extend(_walk_values(value))
    elif isinstance(obj, list):
        for item in obj:
            values.extend(_walk_values(item))
    else:
        values.append(obj)
    return values


























def _binding_ids(c: sqlite3.Connection, pid: str, repo_key: str) -> tuple[int, int]:
    decl = c.execute(
        """SELECT declaration_id FROM quality_repository_declarations
           WHERE arxiv_id=? AND repo_key=? ORDER BY declaration_id DESC LIMIT 1""",
        (pid, repo_key),
    ).fetchone()
    assoc = c.execute(
        """SELECT association_id FROM quality_repository_associations
           WHERE arxiv_id=? AND repo_key=? ORDER BY association_id DESC LIMIT 1""",
        (pid, repo_key),
    ).fetchone()
    assert decl is not None and assoc is not None
    return int(decl["declaration_id"]), int(assoc["association_id"])
































def _quality_state_snapshot(c: sqlite3.Connection) -> tuple[Any, ...]:
    def rows(sql: str) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in c.execute(sql).fetchall()]

    return (
        rows("SELECT revision, publication_token FROM quality_state WHERE id=1"),
        rows("SELECT * FROM quality_provider_state ORDER BY provider"),
        rows("SELECT * FROM quality_provider_attempts ORDER BY provider, fetch_token"),
        rows("SELECT * FROM quality_repository_attempt_events ORDER BY event_id"),
        rows("SELECT * FROM quality_repository_attempts ORDER BY repo_key"),
        rows("SELECT * FROM quality_repository_observations ORDER BY observation_id"),
        rows("SELECT * FROM quality_repository_association_events ORDER BY association_id, event_id"),
        rows("SELECT * FROM quality_repository_association_observations ORDER BY association_id, observation_id"),
        rows("SELECT * FROM quality_citation_attempts ORDER BY arxiv_id, provider"),
        rows("SELECT * FROM quality_citation_observations ORDER BY observation_id"),
        rows("SELECT * FROM quality_arxiv_metadata_observations ORDER BY observation_id"),
        rows("SELECT * FROM quality_arxiv_metadata_attempts ORDER BY arxiv_id, version"),
    )


def _released_v1_schema_tables(tmp_path: Path) -> tuple[Any, ...]:
    baseline_src = subprocess.check_output(
        ["git", "show", "23d8bcf:storage/schema.py"],
        cwd=str(Path(__file__).resolve().parent.parent),
        text=True,
    )
    schema_path = tmp_path / "released_v1_schema.py"
    schema_path.write_text(baseline_src, encoding="utf-8")
    spec = importlib.util.spec_from_file_location("released_v1_schema_fixture", schema_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module.TARGET_TABLES


def _create_released_v1_store(
    store_dir: Path,
    tmp_path: Path,
    *,
    marker: str = "1",
    seed: bool = False,
) -> Path:
    store_dir.mkdir(parents=True, exist_ok=True)
    store_dir.chmod(0o700)
    db_path = store_dir / "store.sqlite3"
    raw = sqlite3.connect(str(db_path))
    try:
        for table_spec in _released_v1_schema_tables(tmp_path):
            raw.execute(table_spec.create_sql)
            for index_sql in table_spec.indexes_sql:
                raw.execute(index_sql)
        raw.execute(
            "INSERT INTO schema_meta(key, value) VALUES ('target_schema_version', ?)",
            (marker,),
        )
        if seed:
            raw.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url,
                       created_at, updated_at
                   ) VALUES ('2612.90111','2026-12-10',1000,1000,1000,1000,1,
                             '["cs.LG"]','cs.LG',
                             'https://arxiv.org/abs/2612.90111',
                             'https://arxiv.org/pdf/2612.90111',1000,1000)"""
            )
            raw.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash,
                       content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.90111',1,'Released title','Released summary',
                             '["Author"]','released_hash','arxiv_api',1000,1000,1000)"""
            )
            raw.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash, prompt_version,
                       decision, relevance, payload_json, created_at, updated_at
                   ) VALUES ('2612.90111',1,'profile','input_hash','prompt_v1',
                             'INCLUDE',4,'{"summary":"kept"}',1000,1000)"""
            )
            raw.execute(
                "INSERT INTO publisher_dirty_dates(paper_date, updated_at) VALUES ('2026-12-10', 2000)"
            )
        raw.commit()
    finally:
        raw.close()
    db_path.chmod(0o600)
    return db_path


def _db_state(db_path: Path) -> tuple[bytes, str]:
    probe = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        mode = str(probe.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    finally:
        probe.close()
    return db_path.read_bytes(), mode




















def _bounded_json_payload(base: dict[str, Any], target_bytes: int) -> dict[str, Any]:
    payload = dict(base)
    payload["extra"] = ["a" * 16_000 for _ in range(16)]
    payload["extra"].append("")
    compact = json.dumps(
        payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")
    padding = target_bytes - len(compact)
    assert 0 <= padding <= 16_000
    payload["extra"][-1] = "p" * padding
    assert len(
        json.dumps(
            payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
    ) == target_bytes
    return payload

__all__ = [
    name for name in list(globals()) if not name.startswith("__")
]
