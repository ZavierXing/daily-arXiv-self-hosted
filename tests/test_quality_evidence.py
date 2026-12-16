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


def test_schema_migration_upgrade_idempotency_and_foreign_keys(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_state"] == "CREATE"
    assert rep.actions["quality_arxiv_metadata_observations"] == "CREATE"
    assert rep.actions["quality_repository_declarations"] == "CREATE"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        fk_tables = {
            spec.name
            for spec in TARGET_TABLES
            if spec.name.startswith("quality_")
            and c.execute(f"PRAGMA foreign_key_list({spec.name})").fetchall()
        }
        assert fk_tables == {
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
            "quality_repository_declarations",
            "quality_repository_associations",
            "quality_repository_association_observations",
            "quality_repository_association_events",
            "quality_citation_observations",
            "quality_citation_attempts",
        }
    finally:
        ref.close()
        c.close()

    rep2 = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep2.actions.values())

    # Recreate the pre-quality schema by removing the new tables, then migrate it.
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        for name in (
            "quality_repository_association_events",
            "quality_repository_association_observations",
            "quality_repository_attempt_events",
            "quality_repository_associations",
            "quality_repository_declarations",
            "quality_repository_attempts",
            "quality_repository_observations",
            "quality_citation_attempts",
            "quality_citation_observations",
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
            "quality_provider_attempts",
            "quality_provider_state",
            "quality_state",
        ):
            raw.execute(f"DROP TABLE {name}")
        raw.execute(
            "UPDATE schema_meta SET value='1' WHERE key='target_schema_version'"
        )
        raw.commit()
    finally:
        raw.close()

    rep_upgrade = initialize_database(db_path=db_path, store_dir=store_dir)
    for name in (
        "quality_state",
        "quality_provider_state",
        "quality_provider_attempts",
        "quality_arxiv_metadata_attempts",
        "quality_arxiv_metadata_observations",
        "quality_repository_declarations",
        "quality_repository_associations",
        "quality_repository_observations",
        "quality_repository_attempts",
        "quality_repository_attempt_events",
        "quality_citation_observations",
        "quality_citation_attempts",
    ):
        assert rep_upgrade.actions[name] == "CREATE"

    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert (
            c.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0]
            == TARGET_SCHEMA_VERSION
        )
        _seed_paper(c, "2612.90001")
        _seed_paper(c, "2612.90002")
        now = NOW
        with write_tx(c):
            c.execute(
                """INSERT INTO quality_arxiv_metadata_observations (
                       arxiv_id, version, comments, journal_ref, doi, observed_at,
                       source, source_version, fetch_token, revision
                   ) VALUES ('2612.90001', 1, 'Code: https://github.com/a/b', NULL, NULL, ?, 'arxiv', 'v1', 1, 1)""",
                (now,),
            )
            obs_id = int(
                c.execute("SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations").fetchone()[0]
            )
            c.execute(
                """INSERT INTO quality_repository_declarations (
                       observation_id, arxiv_id, version, repo_key, declared_url, declared_at
                   ) VALUES (?, '2612.90001', 1, 'a/b', 'https://github.com/a/b', ?)""",
                (obs_id, now),
            )
            c.execute(
                """INSERT INTO quality_citation_observations (
                       arxiv_id, provider, returned_arxiv_id, citation_count,
                       observed_at, source_version, fetch_token, revision
                   ) VALUES ('2612.90001', 'semantic_scholar', '2612.90001', 0, ?, 'v1', 1, 1)""",
                (now,),
            )
            c.execute(
                """INSERT INTO quality_citation_attempts (
                       arxiv_id, provider, last_outcome, last_attempt_at,
                       next_retry_at, no_record_until, error_class,
                       last_fetch_token, last_revision
                   ) VALUES ('2612.90001', 'semantic_scholar', 'matched_count', ?, NULL, NULL, NULL, 1, 1)""",
                (now,),
            )
            c.execute(
                """INSERT INTO quality_repository_observations (
                       repo_key, canonical_url, archived, stars, forks, pushed_at,
                       observed_at, source, source_version, fetch_token, revision
                   ) VALUES ('a/b', 'https://github.com/a/b', 0, NULL, NULL, NULL, ?, 'github', 'v1', 1, 1)""",
                (now,),
            )
    finally:
        ref.close()
    try:
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.90001'")
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.90001'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.90001'"
        ).fetchone()[0] == 0
        with write_tx(c):
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.90001'")
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations WHERE arxiv_id='2612.90001'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_attempts WHERE arxiv_id='2612.90001'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='a/b'"
        ).fetchone()[0] == 1
        pruned = prune_unreferenced_repository_evidence(c)
        assert pruned["observations_deleted"] == 1

        # Declaration ownership must match its parent observation's paper/version.
        _seed_paper(c, "2612.90004")
        _seed_paper(c, "2612.90005")
        with write_tx(c):
            cur = c.execute(
                """INSERT INTO quality_arxiv_metadata_observations (
                       arxiv_id, version, comments, journal_ref, doi, observed_at,
                       source, source_version, fetch_token, revision
                   ) VALUES ('2612.90004', 1, 'x', NULL, NULL, ?, 'arxiv', 'v1', 2, 2)""",
                (now + 1,),
            )
            obs_id = int(cur.lastrowid)
        with pytest.raises(sqlite3.IntegrityError):
            with write_tx(c):
                c.execute(
                    """INSERT INTO quality_repository_declarations (
                           observation_id, arxiv_id, version, repo_key,
                           declared_url, declared_at
                       ) VALUES (?, '2612.90005', 1, 'a/b', 'https://github.com/a/b', ?)""",
                    (obs_id, now + 2),
                )
    finally:
        c.close()

    rep3 = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep3.actions.values())


def test_semantic_scholar_request_and_response_fixtures() -> None:
    assert (
        semantic_scholar_lookup_path("2612.12345v3")
        == "/graph/v1/paper/arXiv:2612.12345?fields=externalIds,citationCount"
    )
    assert (
        semantic_scholar_lookup_path("hep-th/9901001")
        == "/graph/v1/paper/arXiv:hep-th/9901001?fields=externalIds,citationCount"
    )
    with pytest.raises(ValueError):
        semantic_scholar_lookup_path("not-an-id")
    with pytest.raises(ValueError):
        semantic_scholar_lookup_path("https://evil.example/2612.12345")

    zero = classify_semantic_scholar_response(_ss_ok("2612.12345", 0), "2612.12345")
    assert zero.outcome == CITATION_ACCEPTED
    assert zero.accepted is True and zero.value == 0
    assert zero.returned_arxiv_id == "2612.12345"

    positive = classify_semantic_scholar_response(_ss_ok("2612.12345v2", 42), "2612.12345")
    assert positive.outcome == CITATION_ACCEPTED and positive.value == 42

    legacy = classify_semantic_scholar_response(
        _ss_ok("hep-th/9901001v2", 3), "hep-th/9901001"
    )
    assert legacy.outcome == CITATION_ACCEPTED and legacy.value == 3
    assert legacy.returned_arxiv_id == "hep-th/9901001"

    # A non-arXiv URL ending in the expected numeric identifier is not a match.
    for bad_returned in (
        "https://evil.example/2612.12345",
        "arxiv.org/abs/2612.12345",
        "http://example.com/hep-th/9901001",
        " 2612.12345 with words",
    ):
        rejected = classify_semantic_scholar_response(
            _ss_ok(bad_returned, 0), "2612.12345"
        )
        assert rejected.outcome == "missing_returned_id"
        assert rejected.accepted is False and rejected.value is None

    no_count = classify_semantic_scholar_response(
        ProviderResponse(status=200, body={"externalIds": {"ArXiv": "2612.12345"}}),
        "2612.12345",
    )
    assert no_count.outcome == "matched_without_count" and no_count.value is None
    assert not no_count.accepted

    null_count = classify_semantic_scholar_response(
        ProviderResponse(
            status=200,
            body={"externalIds": {"ArXiv": "2612.12345"}, "citationCount": None},
        ),
        "2612.12345",
    )
    assert null_count.outcome == "matched_without_count"

    missing_id = classify_semantic_scholar_response(
        ProviderResponse(status=200, body={"externalIds": {"DOI": "10/x"}, "citationCount": 5}),
        "2612.12345",
    )
    assert missing_id.outcome == "missing_returned_id" and missing_id.value is None

    malformed_id = classify_semantic_scholar_response(
        ProviderResponse(
            status=200, body={"externalIds": {"ArXiv": 123}, "citationCount": 5}
        ),
        "2612.12345",
    )
    assert malformed_id.outcome == "missing_returned_id"

    conflict = classify_semantic_scholar_response(_ss_ok("2612.99999", 7), "2612.12345")
    assert conflict.outcome == "conflicting_id" and conflict.value is None
    assert conflict.returned_arxiv_id == "2612.99999"

    for bad_count in (True, -1, "42", 1.5):
        malformed = classify_semantic_scholar_response(
            _ss_ok("2612.12345", bad_count), "2612.12345"
        )
        assert malformed.outcome == "malformed"
        assert malformed.category == "protocol_failure"
        assert malformed.value is None

    malformed_json = classify_semantic_scholar_response(
        ProviderResponse(status=200, text="{not-json"), "2612.12345"
    )
    assert malformed_json.outcome == "malformed"

    not_indexed = classify_semantic_scholar_response(
        ProviderResponse(status=404, body={"error": "not found"}), "2612.12345"
    )
    assert not_indexed.outcome == "not_indexed" and not_indexed.no_record is True
    assert not_indexed.value is None

    auth = classify_semantic_scholar_response(
        ProviderResponse(status=401, body={"error": "unauthorized"}), "2612.12345"
    )
    assert auth.outcome == "authorization_failure" and auth.paused is True
    assert auth.authorization_failure is True and auth.rate_limited is False

    quota_403 = classify_semantic_scholar_response(
        ProviderResponse(status=403, body={"error": "quota exceeded"}), "2612.12345"
    )
    assert quota_403.outcome == "rate_limited" and quota_403.rate_limited is True

    rate = classify_semantic_scholar_response(
        ProviderResponse(status=429, headers={"Retry-After": "30"}), "2612.12345"
    )
    assert rate.outcome == "rate_limited" and rate.retry_after_ms == 30_000
    assert rate.paused is True and rate.no_record is False

    server = classify_semantic_scholar_response(
        ProviderResponse(status=503, headers={"retry-after": "12"}), "2612.12345"
    )
    assert server.outcome == "server_error" and server.retry_after_ms == 12_000
    assert server.accepted is False

    for malformed_wait in ("Infinity", "-Infinity", "NaN", "-5", "1e99999"):
        malformed_rate = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": malformed_wait}),
            "2612.12345",
        )
        assert malformed_rate.outcome == "rate_limited"
        assert malformed_rate.retry_after_ms is None
    bad_reset = classify_semantic_scholar_response(
        ProviderResponse(
            status=429, headers={"X-RateLimit-Reset": "9999999999999999999999"}
        ),
        "2612.12345",
        now_ms=NOW,
    )
    assert bad_reset.outcome == "rate_limited" and bad_reset.retry_after_ms is None

    timeout = classify_semantic_scholar_response(
        ProviderResponse(status=None, error_class="timeout"), "2612.12345"
    )
    network = classify_semantic_scholar_response(
        ProviderResponse(status=None, error_class="connection_reset"), "2612.12345"
    )
    assert timeout.outcome == "timeout" and timeout.accepted is False
    assert network.outcome == "network_error" and network.accepted is False


def test_github_declaration_and_response_fixtures() -> None:
    decls = parse_github_declarations(
        "Code: https://github.com/Foo/Bar.git. Mirror https://github.com/foo/bar/tree/main "
        "and https://github.com/Baz/Qux, ignore https://gitlab.com/a/b and https://github.com/only-owner"
    )
    assert [(d.key, d.canonical_url) for d in decls] == [
        ("foo/bar", "https://github.com/Foo/Bar"),
        ("baz/qux", "https://github.com/Baz/Qux"),
    ]
    assert parse_github_declarations_from_fields(
        "Journal https://github.com/A/B", "DOI 10.1/x"
    )[0].key == "a/b"
    # Non-GitHub URLs containing a GitHub-looking path and truncated repo segments are rejected.
    assert parse_github_declarations(
        "https://evil.example/github.com/Foo/Bar "
        "https://github.com/Foo/Bar$baz "
        "ftp://github.com/Foo/Bar "
        "https://github.com:badport/Foo/Bar "
        "https://user@github.com/Foo/Bar"
    ) == ()
    assert [d.key for d in parse_github_declarations("see github.com/Bare/Repo.")] == [
        "bare/repo"
    ]

    requested = canonical_repository_from_identity("Foo/Bar")
    assert requested is not None and requested.key == "foo/bar"
    assert canonical_repository_from_identity("https://github.com/Foo/Bar") is not None
    assert canonical_repository_from_identity("https://evil.example/Foo/Bar") is None
    assert canonical_repository_from_identity("https://github.com/Foo/Bar$baz") is None
    assert canonical_repository_from_identity("Foo/Bar$baz") is None

    public = classify_github_repository_response(_gh_ok("Foo/Bar"), requested)
    assert public.outcome == "accessible" and public.accepted is True
    assert public.facts["stars"] == 120 and public.facts["forks"] == 15
    assert public.facts["archived"] is False

    archived = classify_github_repository_response(
        _gh_ok("Foo/Bar", archived=True), requested
    )
    assert archived.outcome == "archived" and archived.accepted is True
    assert archived.facts["archived"] is True

    mismatch = classify_github_repository_response(_gh_ok("Other/Repo"), requested)
    assert mismatch.outcome == "identity_mismatch" and mismatch.accepted is False

    # Matching identity alone is not enough: explicit public visibility and typed archive data are required.
    missing_visibility = classify_github_repository_response(
        ProviderResponse(
            status=200,
            body={"full_name": "Foo/Bar", "archived": False},
        ),
        requested,
    )
    assert missing_visibility.outcome == "malformed"
    assert missing_visibility.accepted is False

    missing_archived = classify_github_repository_response(
        ProviderResponse(
            status=200,
            body={"full_name": "Foo/Bar", "private": False},
        ),
        requested,
    )
    assert missing_archived.outcome == "malformed"
    assert missing_archived.reason == "missing_archived"

    invalid_public = classify_github_repository_response(
        ProviderResponse(
            status=200,
            body={
                "full_name": "Foo/Bar",
                "visibility": "secret",
                "archived": False,
            },
        ),
        requested,
    )
    assert invalid_public.outcome == "malformed"
    assert invalid_public.reason == "invalid_visibility"
    assert invalid_public.accepted is False

    assert parse_github_declarations(
        "ftp://host.example/x=(github.com/demo/project) "
        "git://host.example/x=(github.com/demo/project) "
        "https://host.example/x=(github.com/demo/project)"
    ) == ()
    assert [d.key for d in parse_github_declarations(
        "mirror ftp://host.example/x=(github.com/demo/project) "
        "then standalone github.com/Demo/Project."
    )] == ["demo/project"]

    for overrides in (
        {"private": True},
        {"visibility": "private"},
        {"visibility": "internal"},
    ):
        nonpublic = classify_github_repository_response(
            _gh_ok("Foo/Bar", **overrides), requested
        )
        assert nonpublic.outcome == "inaccessible"
        assert nonpublic.definitive_inaccessible is True
        assert nonpublic.accepted is False

    not_found = classify_github_repository_response(
        ProviderResponse(status=404, body={"message": "Not Found"}), requested
    )
    assert not_found.outcome == "inaccessible"
    assert not_found.definitive_inaccessible is True
    assert not_found.reason == "private_or_missing"

    legal = classify_github_repository_response(
        ProviderResponse(status=451, body={"message": "Unavailable For Legal Reasons"}),
        requested,
    )
    assert legal.outcome == "inaccessible" and legal.reason == "legal_block"

    forbidden = classify_github_repository_response(
        ProviderResponse(status=403, body={"message": "Forbidden"}), requested
    )
    assert forbidden.outcome == "authorization_failure"
    assert forbidden.paused is True and forbidden.authorization_failure is True
    assert forbidden.definitive_inaccessible is False

    rate_403 = classify_github_repository_response(
        ProviderResponse(
            status=403,
            headers={"X-RateLimit-Remaining": "0", "Retry-After": "60"},
            body={"message": "API rate limit exceeded"},
        ),
        requested,
    )
    assert rate_403.outcome == "rate_limited" and rate_403.retry_after_ms == 60_000
    assert rate_403.rate_limited is True

    rate_429 = classify_github_repository_response(
        ProviderResponse(status=429, headers={"Retry-After": "45"}), requested
    )
    assert rate_429.outcome == "rate_limited" and rate_429.retry_after_ms == 45_000

    server = classify_github_repository_response(
        ProviderResponse(status=502, body={}), requested
    )
    assert server.outcome == "server_error"

    timeout = classify_github_repository_response(
        ProviderResponse(status=None, error_class="timeout"), requested
    )
    assert timeout.outcome == "timeout"

    allowed = classify_github_repository_response(
        ProviderResponse(
            status=301, headers={"Location": "https://api.github.com/repos/FOO/BAR"}
        ),
        requested,
    )
    assert allowed.outcome == "redirect_allowed" and allowed.canonical_repo == "foo/bar"

    for location in (
        "https://api.github.com/repos/Other/Repo",
        "https://evil.example/repos/Foo/Bar",
        "http://api.github.com/repos/Foo/Bar",
        "/repos/Foo/Bar",
        "https://api.github.com:notaport/repos/Foo/Bar",
        "https://[bad-ipv6/repos/Foo/Bar",
    ):
        rejected = classify_github_repository_response(
            ProviderResponse(status=302, headers={"Location": location}), requested
        )
        assert rejected.outcome == "redirect_rejected"
        assert rejected.accepted is False

    malformed = classify_github_repository_response(
        ProviderResponse(status=200, text="{bad"), requested
    )
    assert malformed.outcome == "malformed"

    bad_type = classify_github_repository_response(
        _gh_ok("Foo/Bar", stargazers_count=-1), requested
    )
    assert bad_type.outcome == "malformed" and bad_type.accepted is False


def test_observation_attempt_storage_idempotency_subject_guard_and_monotonic_tokens(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.91001")
        _seed_paper(c, "2612.91002", version=0)
        _seed_paper(
            c,
            "2612.91003",
            summary="Abstract ending with Code: https://github.com/Summary/Link",
        )
        _seed_paper(
            c,
            "2612.91004",
            summary="Legacy abstract with Code: https://github.com/Legacy/Stored",
        )
        before = project_paper_evidence(
            c, arxiv_id="2612.91001", version=1, now_ms=NOW
        )
        assert before["recorded_publication"]["state"] == "unavailable"
        assert before["recorded_publication"]["unavailable_reason"] == "metadata_not_observed"
        assert before["citation_count"]["state"] == "unavailable"
        assert before["citation_count"]["unavailable_reason"] == "never_checked"
        assert before["citation_count"]["count"] is None
        assert before["repositories"] == []
        assert before["repository_status"]["unavailable_reason"] == "metadata_not_observed"

        # Synthetic v0 has no arXiv version metadata and no version declarations.
        v0 = project_paper_evidence(c, arxiv_id="2612.91002", version=0, now_ms=NOW)
        assert v0["recorded_publication"]["unavailable_reason"] == "no_arxiv_version"
        assert v0["repository_status"]["unavailable_reason"] == "no_arxiv_version"
        no_v0 = _record_meta(
            c, arxiv_id="2612.91002", version=0, now_ms=NOW, comments="x"
        )
        assert no_v0.accepted is False and no_v0.outcome == "no_arxiv_version"
        assert list_arxiv_metadata_observations(c, "2612.91002", 0) == []

        token = allocate_fetch_token(c, NOW + 1)
        first = _record_meta(
            c,
            arxiv_id="2612.91001",
            version=1,
            now_ms=NOW + 2,
            comments="Accepted at ExampleConf 2026. Code: https://github.com/A/Repo",
            journal_ref="Journal of Tests 1 (2026)",
            doi="10.1000/test.1",
            fetch_token=token,
        )
        assert first.accepted is True and first.publication_token == 1
        duplicate = _record_meta(
            c,
            arxiv_id="2612.91001",
            version=1,
            now_ms=NOW + 3,
            comments="Accepted at ExampleConf 2026. Code: https://github.com/A/Repo",
            journal_ref="Journal of Tests 1 (2026)",
            doi="10.1000/test.1",
            fetch_token=token,
        )
        assert duplicate.duplicate is True and duplicate.accepted is False
        assert len(list_arxiv_metadata_observations(c, "2612.91001", 1)) == 1

        evidence = project_paper_evidence(
            c, arxiv_id="2612.91001", version=1, now_ms=NOW + 10
        )
        pub = evidence["recorded_publication"]
        assert pub["state"] == "current" and pub["current"] is True
        assert pub["provenance"] == "arxiv_recorded_author_supplied"
        assert pub["source"] == "arxiv" and pub["scope"] == "version"
        assert pub["comments"].startswith("Accepted at ExampleConf")
        assert pub["journal_ref"] == "Journal of Tests 1 (2026)"
        assert pub["doi"] == "10.1000/test.1"
        assert len(pub["history"]) == 1
        assert evidence["repositories"][0]["repo_key"] == "a/repo"
        assert evidence["repositories"][0]["state"] == "unavailable"
        assert evidence["repositories"][0]["unavailable_reason"] == "never_checked"

        # A repository link in the fetched version summary is an explicit version declaration,
        # but the stored summary alone must never renew declarations on a later observation.
        _record_meta(
            c,
            arxiv_id="2612.91003",
            version=1,
            now_ms=NOW + 4,
            summary="Abstract ending with Code: https://github.com/Summary/Link",
            comments=None,
            returned_id="2612.91003v1",
        )
        summary_ev = project_paper_evidence(
            c, arxiv_id="2612.91003", version=1, now_ms=NOW + 5
        )
        assert [r["repo_key"] for r in summary_ev["repositories"]] == ["summary/link"]
        refreshed = _record_meta(
            c,
            arxiv_id="2612.91003",
            version=1,
            now_ms=NOW + 6,
            summary="Refreshed abstract with no link",
            comments=None,
            returned_id="2612.91003",
            returned_version=1,
        )
        assert refreshed.accepted is True
        after_refresh = project_paper_evidence(
            c, arxiv_id="2612.91003", version=1, now_ms=NOW + 7
        )
        assert after_refresh["repositories"] == []
        assert after_refresh["repository_status"]["unavailable_reason"] == "declaration_removed"

        # A legacy-inferred retained summary with a link is not used when the fetched entry lacks it.
        with write_tx(c):
            c.execute(
                """UPDATE paper_versions SET content_source='legacy_inferred'
                   WHERE arxiv_id='2612.91004' AND version=1"""
            )
        _record_meta(
            c,
            arxiv_id="2612.91004",
            version=1,
            now_ms=NOW + 8,
            summary="Fetched entry abstract without repository URL",
            comments=None,
        )
        legacy_ev = project_paper_evidence(
            c, arxiv_id="2612.91004", version=1, now_ms=NOW + 9
        )
        assert legacy_ev["repositories"] == []
        assert legacy_ev["repository_status"]["unavailable_reason"] == "no_declared_repository"

        # Supplied returned identity/version must match the target exactly.
        mismatch_id = _record_meta(
            c,
            arxiv_id="2612.91001",
            version=1,
            now_ms=NOW + 9,
            comments="should not write",
            returned_id="2612.99999v1",
        )
        assert mismatch_id.accepted is False and mismatch_id.outcome == "identity_mismatch"
        mismatch_version = _record_meta(
            c,
            arxiv_id="2612.91001",
            version=1,
            now_ms=NOW + 9,
            comments="should not write",
            returned_id="2612.91001v2",
        )
        assert mismatch_version.accepted is False and mismatch_version.outcome == "identity_mismatch"
        with pytest.raises(ValueError):
            _record_meta(
                c,
                arxiv_id="2612.91001",
                version=1,
                now_ms=NOW + 9,
                source="not_arxiv",
            )
        with pytest.raises(ValueError):
            record_citation_observation(
                c,
                arxiv_id="2612.91001",
                citation_count=1,
                returned_arxiv_id="https://evil.example/2612.91001",
                now_ms=NOW + 9,
            )
        with pytest.raises(ValueError):
            record_citation_observation(
                c,
                arxiv_id="2612.91001",
                citation_count=1,
                returned_arxiv_id="2612.91001",
                now_ms=NOW + 9,
                provider="other_provider",
            )

        # Missing subjects never create rows.
        missing_paper = _record_meta(
            c, arxiv_id="2612.99999", version=1, now_ms=NOW, comments="x"
        )
        assert missing_paper.subject_missing is True
        missing_version = _record_meta(
            c, arxiv_id="2612.91001", version=9, now_ms=NOW, comments="x"
        )
        assert missing_version.subject_missing is True
        missing_citation = record_citation_observation(
            c, arxiv_id="2612.99999", citation_count=1, returned_arxiv_id="2612.99999", now_ms=NOW
        )
        assert missing_citation.subject_missing is True
        assert c.execute("SELECT COUNT(*) FROM quality_citation_observations").fetchone()[0] == 0

        # Newer accepted result cannot be replaced by an older in-flight result.
        old_token = allocate_fetch_token(c, NOW + 20)
        new_token = allocate_fetch_token(c, NOW + 21)
        assert new_token > old_token > token
        newer = record_citation_observation(
            c,
            arxiv_id="2612.91001",
            citation_count=7,
            returned_arxiv_id="2612.91001",
            now_ms=NOW + 30,
            fetch_token=new_token,
        )
        assert newer.accepted is True and newer.publication_token > first.publication_token
        stale = record_citation_observation(
            c,
            arxiv_id="2612.91001",
            citation_count=3,
            returned_arxiv_id="2612.91001",
            now_ms=NOW + 31,
            fetch_token=old_token,
        )
        assert stale.stale is True and stale.accepted is False
        assert [o.citation_count for o in list_citation_observations(c, "2612.91001")] == [7]

        # Attempt-only updates are separately persisted and do not replace accepted values.
        failed_token = allocate_fetch_token(c, NOW + 40)
        transient = record_citation_attempt(
            c,
            arxiv_id="2612.91001",
            outcome="timeout",
            now_ms=NOW + 41,
            fetch_token=failed_token,
            error_class="timeout",
        )
        assert transient.accepted is True
        assert transient.publication_token == newer.publication_token + 1
        attempt = get_citation_attempt(c, "2612.91001")
        assert attempt is not None and attempt.last_outcome == "timeout"
        assert project_paper_evidence(
            c, arxiv_id="2612.91001", version=1, now_ms=NOW + 50
        )["citation_count"]["count"] == 7
        older_failure = record_citation_attempt(
            c,
            arxiv_id="2612.91001",
            outcome="server_error",
            now_ms=NOW + 51,
            fetch_token=token,
        )
        assert older_failure.stale is True
        assert get_citation_attempt(c, "2612.91001").last_outcome == "timeout"

        # Arxiv metadata attempt state is distinct from observations too.
        meta_attempt_token = allocate_fetch_token(c, NOW + 60)
        meta_attempt = record_arxiv_metadata_attempt(
            c,
            arxiv_id="2612.91001",
            version=1,
            outcome="timeout",
            now_ms=NOW + 61,
            fetch_token=meta_attempt_token,
        )
        assert meta_attempt.accepted is True
        assert get_arxiv_metadata_attempt(c, "2612.91001", 1).last_outcome == "timeout"
        latest_meta = list_arxiv_metadata_observations(c, "2612.91001", 1)[0]
        assert latest_meta.comments == pub["comments"]
    finally:
        c.close()


def test_citation_zero_missing_conflict_not_indexed_and_provider_pause(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    c = _validated_store(isolated_env)
    try:
        for idx in range(1, 7):
            _seed_paper(c, f"2612.9200{idx}")
        _seed_paper(c, "2612.93001")

        zero_token = allocate_fetch_token(c, NOW + 1)
        zero_out = classify_semantic_scholar_response(_ss_ok("2612.92001", 0), "2612.92001")
        res = commit_citation_outcome(
            c,
            arxiv_id="2612.92001",
            outcome=zero_out,
            now_ms=NOW + 2,
            fetch_token=zero_token,
        )
        assert res.accepted is True
        zero_ev = project_paper_evidence(
            c, arxiv_id="2612.92001", version=1, now_ms=NOW + 3
        )["citation_count"]
        assert zero_ev["current"] is True and zero_ev["count"] == 0
        assert zero_ev["scope"] == "paper" and zero_ev["source"] == "semantic_scholar"
        assert zero_ev["observed_at"] == NOW + 2

        cases = [
            ("2612.92002", ProviderResponse(status=200, body={"externalIds": {"ArXiv": "2612.92002"}}), "matched_without_count"),
            ("2612.92003", _ss_ok("2612.99999", 4), "conflicting_id"),
            ("2612.92004", ProviderResponse(status=404, body={"error": "not found"}), "not_indexed"),
            ("2612.92005", ProviderResponse(status=503, body={}), "server_error"),
            ("2612.92006", ProviderResponse(status=200, text="{bad"), "malformed"),
        ]
        for idx, (pid, response, expected) in enumerate(cases, start=1):
            token = allocate_fetch_token(c, NOW + 10 + idx)
            classified = classify_semantic_scholar_response(response, pid)
            assert classified.outcome == expected
            commit_citation_outcome(
                c,
                arxiv_id=pid,
                outcome=classified,
                now_ms=NOW + 20 + idx,
                fetch_token=token,
            )
            ev = project_paper_evidence(c, arxiv_id=pid, version=1, now_ms=NOW + 30)["citation_count"]
            assert ev["state"] == "unavailable"
            assert ev["current"] is False
            assert ev["count"] is None
            assert ev["unavailable_reason"] == expected
            assert ev["latest_attempt"]["outcome"] == expected
            assert list_citation_observations(c, pid) == []
            if expected == "not_indexed":
                attempt = get_citation_attempt(c, pid)
                assert attempt.no_record_until == NOW + 23 + 24 * 3600 * 1000
            if expected == "malformed":
                state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
                assert state is not None and state.health in ("degraded", "paused")

        # Authorization failure pauses the provider without creating a per-paper miss.
        _seed_paper(c, "2612.92007")
        auth_token = allocate_fetch_token(c, NOW + 100)
        auth = classify_semantic_scholar_response(
            ProviderResponse(status=401, body={"error": "invalid key"}), "2612.92007"
        )
        auth_res = commit_citation_outcome(
            c,
            arxiv_id="2612.92007",
            outcome=auth,
            now_ms=NOW + 101,
            fetch_token=auth_token,
        )
        assert auth_res.accepted is False
        assert get_citation_attempt(c, "2612.92007") is None
        assert list_citation_observations(c, "2612.92007") == []
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None
        assert state.health == "paused" and state.paused_until == NOW + 101 + 3600 * 1000
        assert state.last_error_class == "authorization_failure"
        ev7 = project_paper_evidence(c, arxiv_id="2612.92007", version=1, now_ms=NOW + 102)["citation_count"]
        assert ev7["state"] == "unavailable" and ev7["count"] is None
        assert ev7["unavailable_reason"] == "never_checked"
        assert ev7["latest_attempt"] is None

        # A later 429 honors explicit wait instructions and extends the shared cooldown.
        rate_token = allocate_fetch_token(c, NOW + 110)
        rate_out = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": "120"}), "2612.92007"
        )
        commit_citation_outcome(
            c,
            arxiv_id="2612.92007",
            outcome=rate_out,
            now_ms=NOW + 111,
            fetch_token=rate_token,
        )
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.health == "paused"
        # An existing longer cooldown is never shortened by a shorter wait instruction.
        assert state.paused_until == NOW + 101 + 3600_000
        assert state.last_error_class == "rate_limited"
        assert get_citation_attempt(c, "2612.92007") is None

        long_rate_token = allocate_fetch_token(c, NOW + 112)
        long_rate_out = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": "7200"}), "2612.92007"
        )
        commit_citation_outcome(
            c,
            arxiv_id="2612.92007",
            outcome=long_rate_out,
            now_ms=NOW + 113,
            fetch_token=long_rate_token,
        )
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == NOW + 113 + 7_200_000

        # Freshness policy env is configurable per source and rejects invalid values.
        monkeypatch.setenv("QUALITY_CITATION_FRESHNESS_SECONDS", "60")
        monkeypatch.setenv("QUALITY_REPOSITORY_FRESHNESS_SECONDS", "30")
        policy = FreshnessPolicy.from_env()
        assert policy.citation_freshness_ms == 60_000
        assert policy.repository_freshness_ms == 30_000
        monkeypatch.setenv("QUALITY_ARXIV_FRESHNESS_SECONDS", "0")
        with pytest.raises(ValueError):
            FreshnessPolicy.from_env()
    finally:
        c.close()


def test_repository_eligibility_archived_inaccessible_removed_declaration_and_restore(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.94001")
        _seed_paper(c, "2612.94002", version=0)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=1_000_000,
            citation_freshness_ms=1_000_000,
            repository_freshness_ms=100_000,
        )
        meta_token = allocate_fetch_token(c, NOW + 1)
        _record_meta(
            c,
            arxiv_id="2612.94001",
            version=1,
            now_ms=NOW + 2,
            comments=(
                "Code: https://github.com/Org/Public "
                "and https://github.com/Org/Archived"
            ),
            fetch_token=meta_token,
        )
        repo_a = canonical_repository_from_identity("Org/Public")
        repo_b = canonical_repository_from_identity("Org/Archived")
        public_decl, _public_assoc = _binding_ids(c, "2612.94001", "org/public")
        archived_decl, _archived_assoc = _binding_ids(c, "2612.94001", "org/archived")

        token_a = allocate_fetch_token(c, NOW + 10)
        out_a = classify_github_repository_response(
            _gh_ok("Org/Public", stargazers_count=12, forks_count=3), repo_a
        )
        commit_repository_outcome(
            c,
            repo_key="Org/Public",
            outcome=out_a,
            now_ms=NOW + 11,
            fetch_token=token_a,
            declaration_id=public_decl,
        )
        token_b = allocate_fetch_token(c, NOW + 12)
        out_b = classify_github_repository_response(
            _gh_ok("Org/Archived", archived=True), repo_b
        )
        commit_repository_outcome(
            c,
            repo_key="Org/Archived",
            outcome=out_b,
            now_ms=NOW + 13,
            fetch_token=token_b,
            declaration_id=archived_decl,
        )

        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 20, policy=policy
        )
        assert ev["repository_status"]["state"] == "current"
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["org/public"]["current"] is True
        assert by_key["org/public"]["accessible"] is True
        assert by_key["org/public"]["archived"] is False
        assert by_key["org/public"]["stars"] == 12
        assert by_key["org/public"]["forks"] == 3
        assert by_key["org/public"]["pushed_at"] == "2026-12-01T12:00:00Z"
        assert by_key["org/public"]["freshness_deadline"] == NOW + 11 + 100_000
        assert by_key["org/archived"]["current"] is True
        assert by_key["org/archived"]["accessible"] is True
        assert by_key["org/archived"]["archived"] is True

        # Definitive inaccessible response removes current eligibility immediately,
        # retains earlier observation as history, and leaves other repos untouched.
        gone_token = allocate_fetch_token(c, NOW + 30)
        gone = classify_github_repository_response(
            ProviderResponse(status=404, body={"message": "Not Found"}), repo_a
        )
        commit_repository_outcome(
            c,
            repo_key="Org/Public",
            outcome=gone,
            now_ms=NOW + 31,
            fetch_token=gone_token,
            declaration_id=public_decl,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 32, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["org/public"]["state"] == "inaccessible"
        assert by_key["org/public"]["current"] is False
        assert by_key["org/public"]["accessible"] is False
        assert by_key["org/public"]["stars"] is None
        assert len(by_key["org/public"]["history"]) == 1
        assert by_key["org/public"]["history"][0]["stars"] == 12
        assert by_key["org/archived"]["current"] is True

        # Timeout does not prove removal while the accepted observation is fresh.
        timeout_token = allocate_fetch_token(c, NOW + 40)
        timeout = classify_github_repository_response(
            ProviderResponse(status=None, error_class="timeout"), repo_a
        )
        commit_repository_outcome(
            c,
            repo_key="Org/Public",
            outcome=timeout,
            now_ms=NOW + 41,
            fetch_token=timeout_token,
            declaration_id=public_decl,
        )
        # Still inaccessible because a successful definitive result is newest.
        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 42, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["org/public"]["state"] == "inaccessible"

        # Later accessible check restores eligibility and replaces the blocking attempt.
        restored_token = allocate_fetch_token(c, NOW + 50)
        restored = classify_github_repository_response(
            _gh_ok("Org/Public", stargazers_count=25, forks_count=4), repo_a
        )
        commit_repository_outcome(
            c,
            repo_key="Org/Public",
            outcome=restored,
            now_ms=NOW + 51,
            fetch_token=restored_token,
            declaration_id=public_decl,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 52, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["org/public"]["current"] is True
        assert by_key["org/public"]["stars"] == 25
        assert len(by_key["org/public"]["history"]) == 2

        # Timeout after a fresh success preserves eligibility until freshness expiry.
        timeout_after = allocate_fetch_token(c, NOW + 60)
        commit_repository_outcome(
            c,
            repo_key="Org/Public",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), repo_a
            ),
            now_ms=NOW + 61,
            fetch_token=timeout_after,
            declaration_id=public_decl,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 62, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["org/public"]["current"] is True
        assert by_key["org/public"]["latest_attempt"]["outcome"] == "timeout"
        ev_expired = project_paper_evidence(
            c,
            arxiv_id="2612.94001",
            version=1,
            now_ms=NOW + 51 + 100_000,
            policy=policy,
        )
        by_key_exp = {r["repo_key"]: r for r in ev_expired["repositories"]}
        assert by_key_exp["org/public"]["state"] == "stale"
        assert by_key_exp["org/public"]["current"] is False
        assert by_key_exp["org/public"]["stars"] is None
        assert len(by_key_exp["org/public"]["history"]) == 2
        assert by_key_exp["org/archived"]["current"] is False

        # Successful metadata refresh without declarations removes current eligibility
        # immediately; earlier declarations remain historical only.
        cleared_token = allocate_fetch_token(c, NOW + 70)
        _record_meta(
            c,
            arxiv_id="2612.94001",
            version=1,
            now_ms=NOW + 71,
            comments="No repository link now.",
            fetch_token=cleared_token,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 72, policy=policy
        )
        assert ev["repositories"] == []
        assert ev["repository_status"]["state"] == "unavailable"
        assert ev["repository_status"]["unavailable_reason"] == "declaration_removed"
        history_decls = ev["repository_status"]["declaration_history"]
        assert len(history_decls) == 2
        assert all(entry["active"] is False for entry in history_decls)
        assert {entry["repo_key"] for entry in history_decls} == {"org/public", "org/archived"}
        # Dated GitHub facts remain visible as history after the declaration is removed.
        public_hist = next(
            entry for entry in history_decls if entry["repo_key"] == "org/public"
        )
        assert public_hist["declared_url"] == "https://github.com/Org/Public"
        assert public_hist["observations"]
        assert public_hist["observations"][0]["stars"] == 25
        assert public_hist["observations"][0]["pushed_at"] == "2026-12-01T12:00:00Z"
        assert public_hist["observations"][0]["observed_at"] == NOW + 51
        archived_hist = next(
            entry for entry in history_decls if entry["repo_key"] == "org/archived"
        )
        assert archived_hist["observations"][0]["archived"] is True

        # Re-adding the declaration restores eligibility from the still-fresh observation.
        readd_token = allocate_fetch_token(c, NOW + 80)
        _record_meta(
            c,
            arxiv_id="2612.94001",
            version=1,
            now_ms=NOW + 81,
            comments="Code: https://github.com/Org/Public",
            fetch_token=readd_token,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 82, policy=policy
        )
        assert [r["repo_key"] for r in ev["repositories"]] == ["org/public"]
        assert ev["repositories"][0]["current"] is True
        assert any(entry["active"] for entry in ev["repository_status"]["declaration_history"])
        readd_decl, _readd_assoc = _binding_ids(c, "2612.94001", "org/public")

        # Synthetic v0 never receives version-scoped evidence; paper-scoped citation still works.
        cit_token = allocate_fetch_token(c, NOW + 90)
        record_citation_observation(
            c,
            arxiv_id="2612.94002",
            citation_count=0,
            returned_arxiv_id="2612.94002",
            now_ms=NOW + 91,
            fetch_token=cit_token,
        )
        v0 = project_paper_evidence(c, arxiv_id="2612.94002", version=0, now_ms=NOW + 92)
        assert v0["recorded_publication"]["unavailable_reason"] == "no_arxiv_version"
        assert v0["repository_status"]["unavailable_reason"] == "no_arxiv_version"
        assert v0["citation_count"]["current"] is True and v0["citation_count"]["count"] == 0

        # Independent source failure never alters another source's projection state.
        before_other = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 95, policy=policy
        )
        repo_token = allocate_fetch_token(c, NOW + 100)
        record_repository_attempt(
            c,
            repo_key="Org/Public",
            outcome="server_error",
            now_ms=NOW + 101,
            fetch_token=repo_token,
            declaration_id=readd_decl,
            error_class="http_500",
        )
        after_other = project_paper_evidence(
            c, arxiv_id="2612.94001", version=1, now_ms=NOW + 102, policy=policy
        )
        assert after_other["recorded_publication"] == before_other["recorded_publication"]
        assert after_other["citation_count"] == before_other["citation_count"]
        assert after_other["repositories"][0]["current"] is True

        # GitHub credential rejection pauses that provider without touching per-repo state.
        before_attempt = get_repository_attempt(c, "org/public")
        before_observations = list_repository_observations(c, "org/public")
        gh_auth = classify_github_repository_response(
            ProviderResponse(status=401, body={"message": "Bad credentials"}), repo_a
        )
        gh_auth_token = allocate_fetch_token(c, NOW + 110)
        auth_commit = commit_repository_outcome(
            c,
            repo_key="Org/Public",
            outcome=gh_auth,
            now_ms=NOW + 111,
            fetch_token=gh_auth_token,
            declaration_id=readd_decl,
        )
        assert auth_commit.accepted is False
        assert get_repository_attempt(c, "org/public") == before_attempt
        assert list_repository_observations(c, "org/public") == before_observations
        gh_state = get_provider_state(c, GITHUB_SOURCE)
        assert gh_state is not None and gh_state.health == "paused"
        assert gh_state.paused_until == NOW + 111 + 3600_000
    finally:
        c.close()


def test_freshness_policy_expiry_history_and_restore(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.95001")
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=500,
            citation_freshness_ms=500,
            repository_freshness_ms=500,
        )
        _record_meta(
            c,
            arxiv_id="2612.95001",
            version=1,
            now_ms=1000,
            comments="Accepted at Conf; code https://github.com/X/Y",
        )
        record_citation_observation(
            c,
            arxiv_id="2612.95001",
            citation_count=0,
            returned_arxiv_id="2612.95001",
            now_ms=1000,
        )
        decl_fresh, _assoc_fresh = _binding_ids(c, "2612.95001", "x/y")
        record_repository_observation(
            c,
            repo_key="X/Y",
            now_ms=1000,
            stars=5,
            declaration_id=decl_fresh,
        )
        fresh = project_paper_evidence(
            c, arxiv_id="2612.95001", version=1, now_ms=1499, policy=policy
        )
        assert fresh["recorded_publication"]["current"] is True
        assert fresh["citation_count"]["current"] is True
        assert fresh["repositories"][0]["current"] is True

        expired = project_paper_evidence(
            c, arxiv_id="2612.95001", version=1, now_ms=1500, policy=policy
        )
        assert expired["recorded_publication"]["state"] == "stale"
        assert expired["recorded_publication"]["current"] is False
        assert expired["recorded_publication"]["comments"] is None
        assert expired["recorded_publication"]["history"][0]["comments"].startswith("Accepted")
        assert expired["citation_count"]["state"] == "stale"
        assert expired["citation_count"]["count"] is None
        assert expired["citation_count"]["history"][0]["count"] == 0
        assert expired["citation_count"]["history"][0]["observed_at"] == 1000
        assert expired["repositories"][0]["state"] == "stale"
        assert expired["repositories"][0]["current"] is False
        assert expired["repositories"][0]["history"][0]["stars"] == 5

        # Later success restores currency and adds dated history.
        _record_meta(
            c,
            arxiv_id="2612.95001",
            version=1,
            now_ms=2000,
            comments="Accepted at Conf; code https://github.com/X/Y",
        )
        record_citation_observation(
            c,
            arxiv_id="2612.95001",
            citation_count=4,
            returned_arxiv_id="2612.95001",
            now_ms=2000,
        )
        decl_restored, _assoc_restored = _binding_ids(c, "2612.95001", "x/y")
        record_repository_observation(
            c,
            repo_key="X/Y",
            now_ms=2000,
            stars=9,
            declaration_id=decl_restored,
        )
        restored = project_paper_evidence(
            c, arxiv_id="2612.95001", version=1, now_ms=2001, policy=policy
        )
        assert restored["recorded_publication"]["current"] is True
        assert restored["citation_count"]["current"] is True
        assert restored["citation_count"]["count"] == 4
        assert [h["count"] for h in restored["citation_count"]["history"]] == [4, 0]
        assert restored["repositories"][0]["current"] is True
        assert restored["repositories"][0]["stars"] == 9
        assert [h["stars"] for h in restored["repositories"][0]["history"]] == [9, 5]
    finally:
        c.close()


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


def test_projection_emits_only_allowed_claims_without_scores_or_quality_labels(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.96001")
        _record_meta(
            c,
            arxiv_id="2612.96001",
            version=1,
            now_ms=NOW,
            comments="Accepted at ExampleConf 2026; code https://github.com/A/B",
            journal_ref="Journal 2026",
            doi="10.1/abc",
        )
        record_citation_observation(
            c,
            arxiv_id="2612.96001",
            citation_count=0,
            returned_arxiv_id="2612.96001",
            now_ms=NOW,
        )
        decl_ab, _assoc_ab = _binding_ids(c, "2612.96001", "a/b")
        record_repository_observation(
            c,
            repo_key="A/B",
            now_ms=NOW,
            archived=False,
            stars=0,
            forks=0,
            declaration_id=decl_ab,
        )
        evidence = project_paper_evidence(
            c, arxiv_id="2612.96001", version=1, now_ms=NOW + 1
        )
        assert set(evidence) == {
            "schema_version",
            "paper_id",
            "version",
            "recorded_publication",
            "citation_count",
            "repositories",
            "repository_status",
        }
        assert evidence["recorded_publication"]["scope"] == "version"
        assert evidence["citation_count"]["scope"] == "paper"
        assert evidence["citation_count"]["source"] == "semantic_scholar"
        assert evidence["citation_count"]["count"] == 0
        assert evidence["citation_count"]["current"] is True
        assert evidence["repository_status"]["scope"] == "version"
        assert evidence["repositories"][0]["scope"] == "version"
        assert evidence["repositories"][0]["repo_key"] == "a/b"
        assert evidence["repositories"][0]["accessible"] is True

        all_keys = {str(v) for v in _walk_values(evidence) if isinstance(v, str)}
        forbidden_keys = {
            "quality_score",
            "score",
            "score_value",
            "quality_tier",
            "tier",
            "venue",
            "venue_tier",
            "venue_normalized",
            "quality_tags",
            "rubric",
            "accepted",
            "peer_reviewed",
            "peer_review",
            "retracted",
            "withdrawn",
            "artifact",
            "reproducible",
            "h_index",
            "author_h_index",
            "influential_citations",
        }
        assert not (all_keys & forbidden_keys)
        forbidden_tokens = {
            "ARXIV_ONLY",
            "HIGH_CITED",
            "INFLUENTIAL",
            "TOP_VENUE",
            "ACCEPTED",
            "CODE",
            "ARTIFACT",
            "RIGOR_ABSTRACT_HIGH",
            "quality >= 4",
            "quality_tier",
            "quality_score",
        }
        assert not any(token in str(v) for v in _walk_values(evidence) for token in forbidden_tokens)
        json.dumps(evidence, ensure_ascii=False)

        # Missing venue / citation / declaration stays unavailable, never negative.
        _seed_paper(c, "2612.96002")
        empty = project_paper_evidence(
            c, arxiv_id="2612.96002", version=1, now_ms=NOW
        )
        assert empty["recorded_publication"]["state"] == "unavailable"
        assert empty["recorded_publication"]["unavailable_reason"] == "metadata_not_observed"
        assert empty["citation_count"]["count"] is None
        assert empty["citation_count"]["state"] == "unavailable"
        assert empty["repositories"] == []
        assert empty["repository_status"]["unavailable_reason"] == "metadata_not_observed"
    finally:
        c.close()


def test_out_of_order_watermarks_for_observations_attempts_and_definitive_state(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98001")
        _seed_paper(c, "2612.98002")
        _seed_paper(c, "2612.98003")
        _seed_paper(c, "2612.98004")
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            citation_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        meta_token = allocate_fetch_token(c, NOW + 1)
        _record_meta(
            c,
            arxiv_id="2612.98001",
            version=1,
            now_ms=NOW + 2,
            comments=(
                "Accepted at Conf. https://github.com/Water/One "
                "https://github.com/Water/Two"
            ),
            fetch_token=meta_token,
        )
        repo_a = canonical_repository_from_identity("Water/One")
        repo_b = canonical_repository_from_identity("Water/Two")
        decl_one, _assoc_one = _binding_ids(c, "2612.98001", "water/one")
        decl_two, _assoc_two = _binding_ids(c, "2612.98001", "water/two")

        # Timeout completes before an earlier definitive 451: definitive state still blocks.
        definitive_token = allocate_fetch_token(c, NOW + 10)
        timeout_token = allocate_fetch_token(c, NOW + 11)
        assert definitive_token < timeout_token
        timeout_res = commit_repository_outcome(
            c,
            repo_key="Water/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), repo_a
            ),
            now_ms=NOW + 12,
            fetch_token=timeout_token,
            declaration_id=decl_one,
        )
        assert timeout_res.accepted is True
        definitive_res = commit_repository_outcome(
            c,
            repo_key="Water/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}), repo_a
            ),
            now_ms=NOW + 13,
            fetch_token=definitive_token,
            declaration_id=decl_one,
        )
        assert definitive_res.accepted is True
        assert definitive_res.publication_token == timeout_res.publication_token + 1
        assert definitive_res.details["definitive_updated"] is True
        assert definitive_res.details["latest_attempt_updated"] is False
        attempt = get_repository_attempt(c, "water/one")
        assert attempt is not None
        assert attempt.last_outcome == "timeout"
        assert attempt.last_fetch_token == timeout_token
        assert attempt.definitive_outcome == "inaccessible"
        assert attempt.definitive_reason == "legal_block"
        assert attempt.definitive_attempted_at == NOW + 13
        assert attempt.definitive_fetch_token == definitive_token
        ev = project_paper_evidence(
            c, arxiv_id="2612.98001", version=1, now_ms=NOW + 14, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["water/one"]["state"] == "inaccessible"
        assert by_key["water/one"]["current"] is False
        assert by_key["water/one"]["latest_attempt"]["outcome"] == "timeout"
        assert by_key["water/one"]["definitive"]["outcome"] == "inaccessible"
        assert by_key["water/one"]["definitive"]["reason"] == "legal_block"
        assert by_key["water/one"]["definitive"]["attempted_at"] == NOW + 13

        # Definitive completes first, then a higher-token timeout: definitive state survives.
        def2_token = allocate_fetch_token(c, NOW + 20)
        timeout2_token = allocate_fetch_token(c, NOW + 21)
        first_def = commit_repository_outcome(
            c,
            repo_key="Water/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=404, body={"message": "missing"}), repo_b
            ),
            now_ms=NOW + 22,
            fetch_token=def2_token,
            declaration_id=decl_two,
        )
        assert first_def.accepted is True
        later_timeout = commit_repository_outcome(
            c,
            repo_key="Water/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), repo_b
            ),
            now_ms=NOW + 23,
            fetch_token=timeout2_token,
            declaration_id=decl_two,
        )
        assert later_timeout.accepted is True
        attempt2 = get_repository_attempt(c, "water/two")
        assert attempt2.last_outcome == "timeout"
        assert attempt2.last_fetch_token == timeout2_token
        assert attempt2.definitive_outcome == "inaccessible"
        assert attempt2.definitive_reason == "private_or_missing"
        ev = project_paper_evidence(
            c, arxiv_id="2612.98001", version=1, now_ms=NOW + 24, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["water/two"]["state"] == "inaccessible"

        # An older definitive result cannot replace a newer accepted definitive state.
        old_def_token = allocate_fetch_token(c, NOW + 24)
        newer_def_token = allocate_fetch_token(c, NOW + 25)
        newer_def = commit_repository_outcome(
            c,
            repo_key="Water/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "newer legal"}), repo_b
            ),
            now_ms=NOW + 26,
            fetch_token=newer_def_token,
            declaration_id=decl_two,
        )
        assert newer_def.accepted is True
        fenced = commit_repository_outcome(
            c,
            repo_key="Water/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=404, body={"message": "older missing"}), repo_b
            ),
            now_ms=NOW + 27,
            fetch_token=old_def_token,
            declaration_id=decl_two,
        )
        assert fenced.stale is True and fenced.accepted is False
        attempt2_fenced = get_repository_attempt(c, "water/two")
        assert attempt2_fenced.definitive_reason == "legal_block"
        assert attempt2_fenced.definitive_fetch_token == newer_def_token

        # A higher-token success clears the definitive state and restores eligibility.
        restore_token = allocate_fetch_token(c, NOW + 30)
        restore = commit_repository_outcome(
            c,
            repo_key="Water/One",
            outcome=classify_github_repository_response(
                _gh_ok("Water/One", stargazers_count=9), repo_a
            ),
            now_ms=NOW + 31,
            fetch_token=restore_token,
            declaration_id=decl_one,
        )
        assert restore.accepted is True
        attempt = get_repository_attempt(c, "water/one")
        assert attempt.definitive_outcome is None
        assert attempt.definitive_fetch_token is None
        assert attempt.last_outcome == "accessible"
        ev = project_paper_evidence(
            c, arxiv_id="2612.98001", version=1, now_ms=NOW + 32, policy=policy
        )
        by_key = {r["repo_key"]: r for r in ev["repositories"]}
        assert by_key["water/one"]["current"] is True
        assert by_key["water/one"]["stars"] == 9
        assert by_key["water/two"]["state"] == "inaccessible"

        # arXiv observation watermark is independent from a higher-token transient attempt.
        meta2_token = allocate_fetch_token(c, NOW + 40)
        _record_meta(
            c,
            arxiv_id="2612.98002",
            version=1,
            now_ms=NOW + 41,
            comments="Accepted at Conf. https://github.com/Meta/Repo",
            fetch_token=meta2_token,
        )
        remove_token = allocate_fetch_token(c, NOW + 42)
        meta_timeout_token = allocate_fetch_token(c, NOW + 43)
        timeout_commit = record_arxiv_metadata_attempt(
            c,
            arxiv_id="2612.98002",
            version=1,
            outcome="timeout",
            now_ms=NOW + 44,
            fetch_token=meta_timeout_token,
        )
        assert timeout_commit.accepted is True
        removing = _record_meta(
            c,
            arxiv_id="2612.98002",
            version=1,
            now_ms=NOW + 45,
            summary="Refreshed abstract without link",
            comments="No publication link now",
            fetch_token=remove_token,
        )
        assert removing.accepted is True
        assert removing.outcome == "observed"
        assert removing.publication_token > timeout_commit.publication_token
        latest = list_arxiv_metadata_observations(c, "2612.98002", 1)[0]
        assert latest.comments == "No publication link now"
        attempt_meta = get_arxiv_metadata_attempt(c, "2612.98002", 1)
        assert attempt_meta.last_outcome == "timeout"
        assert attempt_meta.last_fetch_token == meta_timeout_token
        ev = project_paper_evidence(
            c, arxiv_id="2612.98002", version=1, now_ms=NOW + 46, policy=policy
        )
        assert ev["repositories"] == []
        assert ev["repository_status"]["unavailable_reason"] == "declaration_removed"
        assert ev["recorded_publication"]["latest_attempt"]["outcome"] == "timeout"

        # Higher-token arXiv success updates the latest attempt and restores declaration.
        recover_meta_token = allocate_fetch_token(c, NOW + 50)
        recovered_meta = _record_meta(
            c,
            arxiv_id="2612.98002",
            version=1,
            now_ms=NOW + 51,
            comments="Accepted at Conf. https://github.com/Meta/Repo",
            fetch_token=recover_meta_token,
        )
        assert recovered_meta.accepted is True
        assert get_arxiv_metadata_attempt(c, "2612.98002", 1).last_outcome == "observed"
        ev = project_paper_evidence(
            c, arxiv_id="2612.98002", version=1, now_ms=NOW + 52, policy=policy
        )
        assert [r["repo_key"] for r in ev["repositories"]] == ["meta/repo"]

        # Citation observation watermark is independent from a higher-token failed attempt.
        obs_token = allocate_fetch_token(c, NOW + 60)
        fail_token = allocate_fetch_token(c, NOW + 61)
        fail_res = commit_citation_outcome(
            c,
            arxiv_id="2612.98003",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, body={}), "2612.98003"
            ),
            now_ms=NOW + 62,
            fetch_token=fail_token,
        )
        assert fail_res.accepted is True
        citation_obs = commit_citation_outcome(
            c,
            arxiv_id="2612.98003",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.98003", 5), "2612.98003"
            ),
            now_ms=NOW + 63,
            fetch_token=obs_token,
        )
        assert citation_obs.accepted is True
        assert list_citation_observations(c, "2612.98003")[0].citation_count == 5
        assert get_citation_attempt(c, "2612.98003").last_outcome == "server_error"
        ev = project_paper_evidence(
            c, arxiv_id="2612.98003", version=1, now_ms=NOW + 64, policy=policy
        )["citation_count"]
        assert ev["current"] is True and ev["count"] == 5
        assert ev["latest_attempt"]["outcome"] == "server_error"
        newer_obs_token = allocate_fetch_token(c, NOW + 65)
        newer_obs = record_citation_observation(
            c,
            arxiv_id="2612.98003",
            citation_count=6,
            returned_arxiv_id="2612.98003",
            now_ms=NOW + 66,
            fetch_token=newer_obs_token,
        )
        assert newer_obs.accepted is True
        assert get_citation_attempt(c, "2612.98003").last_outcome == "matched_count"
        stale_older = record_citation_observation(
            c,
            arxiv_id="2612.98003",
            citation_count=99,
            returned_arxiv_id="2612.98003",
            now_ms=NOW + 67,
            fetch_token=obs_token,
        )
        assert stale_older.stale is True
        assert [o.citation_count for o in list_citation_observations(c, "2612.98003")] == [6, 5]
    finally:
        c.close()


def test_provider_pause_replay_waits_and_malformed_header_fallbacks(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98101")
        _seed_paper(c, "2612.98102")
        _seed_paper(c, "2612.98103", summary="Code: https://github.com/Safe/Proceed")
        policy = FreshnessPolicy(rate_limit_pause_ms=30_000, transient_retry_ms=10_000)

        rate_token = allocate_fetch_token(c, NOW + 1)
        rate = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": "60"}), "2612.98101"
        )
        first = commit_citation_outcome(
            c,
            arxiv_id="2612.98101",
            outcome=rate,
            now_ms=NOW + 2,
            fetch_token=rate_token,
            policy=policy,
        )
        assert first.accepted is False and first.duplicate is False
        assert first.details["outcome"] == "rate_limited"
        assert first.details["paused_until"] == NOW + 2 + 60_000
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None
        paused_until = state.paused_until
        revision = state.revision
        failure_token = state.last_failure_token
        assert failure_token == rate_token

        # Replaying the same provider-level attempt token is idempotent.
        replay = commit_citation_outcome(
            c,
            arxiv_id="2612.98102",
            outcome=rate,
            now_ms=NOW + 7_002,
            fetch_token=rate_token,
            policy=policy,
        )
        assert replay.duplicate is True and replay.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == paused_until
        assert state.revision == revision
        assert state.last_failure_token == failure_token
        assert get_citation_attempt(c, "2612.98101") is None
        assert get_citation_attempt(c, "2612.98102") is None

        # A 503 explicit wait drives both the provider deadline and the target retry time.
        transient_token = allocate_fetch_token(c, NOW + 10)
        server = classify_semantic_scholar_response(
            ProviderResponse(status=503, headers={"Retry-After": "120"}), "2612.98101"
        )
        server_res = commit_citation_outcome(
            c,
            arxiv_id="2612.98101",
            outcome=server,
            now_ms=NOW + 11,
            fetch_token=transient_token,
            policy=policy,
        )
        assert server_res.accepted is True
        provider_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        attempt = get_citation_attempt(c, "2612.98101")
        assert attempt is not None
        assert attempt.next_retry_at == NOW + 11 + 120_000
        assert provider_state.retry_at == NOW + 11 + 120_000
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 11 + 120_000
        assert server_res.details["outcome"] == "server_error"
        assert server_res.details["effective_retry_at"] == NOW + 11 + 120_000

        # An unexpired provider wait is preserved across a later successful completion.
        success_token = allocate_fetch_token(c, NOW + 20)
        success = commit_citation_outcome(
            c,
            arxiv_id="2612.98102",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.98102", 3), "2612.98102"
            ),
            now_ms=NOW + 21,
            fetch_token=success_token,
            policy=policy,
        )
        assert success.accepted is True
        provider_after_success = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert provider_after_success.paused_until == provider_state.paused_until
        assert provider_after_success.retry_at == provider_state.retry_at
        assert provider_after_success.health == "paused"
        assert provider_after_success.last_failure_token == transient_token

        # Malformed waits fall back to configured backoff without raising or blocking other sources.
        malformed_token = allocate_fetch_token(c, NOW + 30)
        malformed_rate = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": "Infinity"}),
            "2612.98101",
        )
        assert malformed_rate.outcome == "rate_limited"
        assert malformed_rate.retry_after_ms is None
        malformed_res = commit_citation_outcome(
            c,
            arxiv_id="2612.98101",
            outcome=malformed_rate,
            now_ms=NOW + 31,
            fetch_token=malformed_token,
            policy=policy,
        )
        assert malformed_res.accepted is False
        fallback_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert fallback_state.last_outcome == "rate_limited"
        # Existing longer unexpired wait is still honored; configured fallback is used otherwise.
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == max(
            NOW + 31 + policy.rate_limit_pause_ms,
            provider_state.retry_at or 0,
            provider_state.paused_until or 0,
        )
        # Other sources still proceed independently.
        _record_meta(
            c,
            arxiv_id="2612.98103",
            version=1,
            now_ms=NOW + 33,
            summary="Code: https://github.com/Safe/Proceed",
            fetch_token=allocate_fetch_token(c, NOW + 32),
        )
        safety_decl, _safety_assoc = _binding_ids(c, "2612.98103", "safe/proceed")
        repo_token = allocate_fetch_token(c, NOW + 34)
        repo_res = commit_repository_outcome(
            c,
            repo_key="Safe/Proceed",
            outcome=classify_github_repository_response(
                _gh_ok("Safe/Proceed"), "Safe/Proceed"
            ),
            now_ms=NOW + 35,
            fetch_token=repo_token,
            declaration_id=safety_decl,
            policy=policy,
        )
        assert repo_res.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.98103", version=1, now_ms=NOW + 36, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 120

        # Malformed redirect port and malformed waits never escape the classifier.
        redirect = classify_github_repository_response(
            ProviderResponse(
                status=302,
                headers={"Location": "https://api.github.com:notaport/repos/Safe/Proceed"},
            ),
            "Safe/Proceed",
        )
        assert redirect.outcome == "redirect_rejected"
        bad_wait = classify_github_repository_response(
            ProviderResponse(status=429, headers={"Retry-After": "NaN"}),
            "Safe/Proceed",
        )
        assert bad_wait.outcome == "rate_limited" and bad_wait.retry_after_ms is None
    finally:
        c.close()


def test_repository_declaration_guards_deletion_removal_and_shared_survivors(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98201")
        _seed_paper(c, "2612.98202")
        _seed_paper(c, "2612.98203")
        _seed_paper(c, "2612.98204")
        _seed_paper(c, "2612.98205")

        def _decl_id(pid: str, repo_key: str) -> int:
            row = c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND repo_key=? ORDER BY declaration_id DESC LIMIT 1""",
                (pid, repo_key),
            ).fetchone()
            assert row is not None
            return int(row["declaration_id"])

        # Two papers share the same repository declaration/observation.
        _record_meta(
            c,
            arxiv_id="2612.98201",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Shared/Survive",
        )
        _record_meta(
            c,
            arxiv_id="2612.98202",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Shared/Survive",
        )
        decl_a = _decl_id("2612.98201", "shared/survive")
        decl_b = _decl_id("2612.98202", "shared/survive")
        first_obs = record_repository_observation(
            c,
            repo_key="Shared/Survive",
            now_ms=NOW + 3,
            stars=4,
            fetch_token=allocate_fetch_token(c, NOW + 2),
            declaration_id=decl_a,
        )
        assert first_obs.accepted is True
        # Delete paper A directly and prune; B keeps the declaration and shared observation.
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.98201'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.98201'")
        pruned = prune_unreferenced_repository_evidence(c)
        assert pruned["observations_deleted"] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='shared/survive'"
        ).fetchone()[0] == 1
        # A write claiming the deleted declaration is rejected and does not advance publication.
        token_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        rejected_claim = record_repository_observation(
            c,
            repo_key="Shared/Survive",
            now_ms=NOW + 4,
            stars=5,
            fetch_token=allocate_fetch_token(c, NOW + 3),
            declaration_id=decl_a,
        )
        assert rejected_claim.subject_missing is True
        assert rejected_claim.outcome == "declaration_missing"
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == token_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='shared/survive'"
        ).fetchone()[0] == 1
        # The surviving paper's declaration accepts and shares the updated observation.
        survivor_obs = record_repository_observation(
            c,
            repo_key="Shared/Survive",
            now_ms=NOW + 5,
            stars=7,
            fetch_token=allocate_fetch_token(c, NOW + 4),
            declaration_id=decl_b,
        )
        assert survivor_obs.accepted is True
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.98202", version=1, now_ms=NOW + 6
        )
        assert ev_b["repositories"][0]["current"] is True
        assert ev_b["repositories"][0]["stars"] == 7

        # Probe started before deletion: after the last declaration disappears, both write paths reject.
        _record_meta(
            c,
            arxiv_id="2612.98203",
            version=1,
            now_ms=NOW + 10,
            comments="Code: https://github.com/Late/Probe",
        )
        probe_token = allocate_fetch_token(c, NOW + 11)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.98203'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.98203'")
        prune_unreferenced_repository_evidence(c)
        pub_before_late = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        rev_before_late = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0]
        late_obs = record_repository_observation(
            c,
            repo_key="Late/Probe",
            now_ms=NOW + 12,
            stars=1,
            fetch_token=probe_token,
        )
        assert late_obs.subject_missing is True and late_obs.outcome == "declaration_missing"
        late_attempt = record_repository_attempt(
            c,
            repo_key="Late/Probe",
            outcome="timeout",
            now_ms=NOW + 13,
            fetch_token=allocate_fetch_token(c, NOW + 12),
        )
        assert late_attempt.subject_missing is True
        late_commit = commit_repository_outcome(
            c,
            repo_key="Late/Probe",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), "Late/Probe"
            ),
            now_ms=NOW + 14,
            fetch_token=probe_token,
        )
        assert late_commit.subject_missing is True
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_late
        # No fetch-token allocation or publication advance happens for rejected claims.
        assert c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0] >= rev_before_late
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='late/probe'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempts WHERE repo_key='late/probe'"
        ).fetchone()[0] == 0

        # A metadata refresh that removes a declaration invalidates late lookups for that claim.
        _record_meta(
            c,
            arxiv_id="2612.98204",
            version=1,
            now_ms=NOW + 20,
            comments="Code: https://github.com/Removed/Repo",
        )
        removed_decl = _decl_id("2612.98204", "removed/repo")
        _record_meta(
            c,
            arxiv_id="2612.98204",
            version=1,
            now_ms=NOW + 21,
            summary="Refreshed without repository",
            comments="No link",
        )
        removed_lookup = record_repository_observation(
            c,
            repo_key="Removed/Repo",
            now_ms=NOW + 22,
            fetch_token=allocate_fetch_token(c, NOW + 22),
            declaration_id=removed_decl,
        )
        assert removed_lookup.subject_missing is True
        removed_attempt = record_repository_attempt(
            c,
            repo_key="Removed/Repo",
            outcome="timeout",
            now_ms=NOW + 23,
            fetch_token=allocate_fetch_token(c, NOW + 23),
            declaration_id=removed_decl,
        )
        assert removed_attempt.subject_missing is True

        # A surviving active declaration can still accept shared lookups after a removal.
        _record_meta(
            c,
            arxiv_id="2612.98205",
            version=1,
            now_ms=NOW + 30,
            comments="Code: https://github.com/Removed/Repo",
        )
        active_decl = _decl_id("2612.98205", "removed/repo")
        shared_after_removal = record_repository_observation(
            c,
            repo_key="Removed/Repo",
            now_ms=NOW + 31,
            stars=2,
            fetch_token=allocate_fetch_token(c, NOW + 30),
            declaration_id=active_decl,
        )
        assert shared_after_removal.accepted is True
    finally:
        c.close()


def test_projection_attempt_comments_publication_rules_and_source_identity(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98301")
        _seed_paper(c, "2612.98302")
        _seed_paper(c, "2612.98303")
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=10_000,
        )
        attempt_token = allocate_fetch_token(c, NOW + 1)
        record_arxiv_metadata_attempt(
            c,
            arxiv_id="2612.98301",
            version=1,
            outcome="timeout",
            now_ms=NOW + 2,
            fetch_token=attempt_token,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.98301", version=1, now_ms=NOW + 3, policy=policy
        )
        pub = ev["recorded_publication"]
        assert pub["state"] == "unavailable"
        assert pub["scope"] == "version"
        assert pub["unavailable_reason"] == "timeout"
        assert pub["latest_attempt"]["outcome"] == "timeout"
        assert pub["latest_attempt"]["scope"] == "version"
        assert pub["latest_attempt"]["attempted_at"] == NOW + 2

        # Non-publication comments stay attributed metadata, not a publication claim.
        _record_meta(
            c,
            arxiv_id="2612.98301",
            version=1,
            now_ms=NOW + 4,
            comments="15 pages, 2 figures",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.98301", version=1, now_ms=NOW + 5, policy=policy
        )
        pub = ev["recorded_publication"]
        assert pub["state"] == "unavailable" and pub["current"] is False
        assert pub["unavailable_reason"] == "no_recorded_publication_info"
        assert pub["comments"] == "15 pages, 2 figures"
        assert pub["provenance"] == "arxiv_recorded_author_supplied"

        # An actual publication statement makes it current while retaining original comments.
        _record_meta(
            c,
            arxiv_id="2612.98301",
            version=1,
            now_ms=NOW + 6,
            comments="To appear in ExampleConf 2026; 15 pages, 2 figures",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.98301", version=1, now_ms=NOW + 7, policy=policy
        )
        pub = ev["recorded_publication"]
        assert pub["state"] == "current" and pub["current"] is True
        assert pub["comments"] == "To appear in ExampleConf 2026; 15 pages, 2 figures"

        # DOI/journal reference drive recorded publication; submitted-only comments do not.
        _record_meta(
            c,
            arxiv_id="2612.98302",
            version=1,
            now_ms=NOW + 8,
            doi="10.1000/abc",
        )
        ev2 = project_paper_evidence(
            c, arxiv_id="2612.98302", version=1, now_ms=NOW + 9, policy=policy
        )
        assert ev2["recorded_publication"]["current"] is True
        assert ev2["recorded_publication"]["doi"] == "10.1000/abc"
        _record_meta(
            c,
            arxiv_id="2612.98303",
            version=1,
            now_ms=NOW + 10,
            comments="Submitted to a workshop; 12 pages",
        )
        ev3 = project_paper_evidence(
            c, arxiv_id="2612.98303", version=1, now_ms=NOW + 11, policy=policy
        )
        assert ev3["recorded_publication"]["current"] is False
        assert ev3["recorded_publication"]["unavailable_reason"] == "no_recorded_publication_info"

        # Rows with arbitrary source identities are not relabeled as arXiv evidence.
        with write_tx(c):
            c.execute(
                """INSERT INTO quality_arxiv_metadata_observations (
                       arxiv_id, version, comments, journal_ref, doi, observed_at,
                       source, source_version, fetch_token, revision
                   ) VALUES ('2612.98303', 1, 'Accepted at Fake', NULL, NULL, ?, 'other', 'v1', ?, 999)""",
                (NOW + 12, allocate_fetch_token(c, NOW + 12)),
            )
        ev3_again = project_paper_evidence(
            c, arxiv_id="2612.98303", version=1, now_ms=NOW + 13, policy=policy
        )
        assert ev3_again["recorded_publication"]["current"] is False
        assert ev3_again["recorded_publication"]["source"] == "arxiv"
    finally:
        c.close()


def test_retention_schema_upgrade_boundary_before_and_after_migration(
    isolated_env: dict[str, Path],
) -> None:
    import subprocess

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        for name in (
            "quality_repository_association_events",
            "quality_repository_association_observations",
            "quality_repository_attempt_events",
            "quality_repository_associations",
            "quality_repository_declarations",
            "quality_repository_attempts",
            "quality_repository_observations",
            "quality_citation_attempts",
            "quality_citation_observations",
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
            "quality_provider_attempts",
            "quality_provider_state",
            "quality_state",
        ):
            raw.execute(f"DROP TABLE {name}")
        raw.execute(
            "UPDATE schema_meta SET value='1' WHERE key='target_schema_version'"
        )
        raw.commit()
    finally:
        raw.close()

    with pytest.raises(DatabaseNotInitializedError):
        conn(db_path=db_path, store_dir=store_dir)

    def _fake_run_cmd(cmd: list[str], **kwargs: Any) -> Any:
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    rc, report = run_retention(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        current_profile="prof",
        run_cmd=_fake_run_cmd,
        now_ms_fn=lambda: NOW,
    )
    assert rc == 2
    assert report["status"] == "failed"
    assert "target schema" in report["error"]

    rep_migrate = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep_migrate.actions["quality_state"] == "CREATE"
    rc2, report2 = run_retention(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        current_profile="prof",
        run_cmd=_fake_run_cmd,
        now_ms_fn=lambda: NOW,
    )
    assert rc2 == 0, report2
    assert report2["status"] == "ok"


def test_arxiv_observation_requires_versioned_returned_identity_and_replay_equal_declarations(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99001")
        _seed_paper(c, "2612.99002")
        first_token = allocate_fetch_token(c, NOW + 1)
        first = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99001",
            version=1,
            now_ms=NOW + 2,
            comments="Accepted at Conf. https://github.com/One/Repo",
            returned_id="2612.99001v1",
            fetch_token=first_token,
        )
        assert first.accepted is True
        token_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        declarations_before = [
            tuple(row)
            for row in c.execute(
                "SELECT repo_key, declared_url FROM quality_repository_declarations ORDER BY repo_key"
            ).fetchall()
        ]
        assert declarations_before == [
            ("one/repo", "https://github.com/One/Repo")
        ]

        # Unversioned returned ID, absent identity, and mismatched identities are rejected
        # without accepted evidence or publication-token changes.
        rejected_cases = [
            dict(returned_id="2612.99001"),
            dict(returned_id=None, returned_version=None),
            dict(returned_id="2612.99001v2"),
            dict(returned_id="2612.99002v1"),
            dict(returned_id="2612.99001v1", returned_version=2),
            dict(returned_id="https://evil.example/2612.99001v1"),
        ]
        for idx, extra in enumerate(rejected_cases):
            result = record_arxiv_metadata_observation(
                c,
                arxiv_id="2612.99001",
                version=1,
                now_ms=NOW + 10 + idx,
                comments="Replacement with no declaration",
                fetch_token=allocate_fetch_token(c, NOW + 9 + idx),
                **extra,
            )
            assert result.accepted is False
            assert result.outcome == "identity_mismatch"
            assert c.execute(
                "SELECT publication_token FROM quality_state WHERE id=1"
            ).fetchone()[0] == token_before
            assert len(list_arxiv_metadata_observations(c, "2612.99001", 1)) == 1
            assert [
                tuple(row)
                for row in c.execute(
                    "SELECT repo_key, declared_url FROM quality_repository_declarations ORDER BY repo_key"
                ).fetchall()
            ] == declarations_before

        # Explicit version supplied via returned_version is accepted.
        explicit_version = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99001",
            version=1,
            now_ms=NOW + 30,
            comments="Accepted at Conf. https://github.com/One/Repo",
            returned_id="2612.99001",
            returned_version=1,
            fetch_token=allocate_fetch_token(c, NOW + 29),
        )
        assert explicit_version.accepted is True

        # Reusing a token with a different abstract link is not a duplicate.
        token2 = allocate_fetch_token(c, NOW + 40)
        base_observation = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99002",
            version=1,
            now_ms=NOW + 41,
            comments="Accepted at Conf.",
            summary="Code: https://github.com/Replay/One",
            returned_id="2612.99002v1",
            fetch_token=token2,
        )
        assert base_observation.accepted is True
        pub_after_base = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        changed_replay = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99002",
            version=1,
            now_ms=NOW + 42,
            comments="Accepted at Conf.",
            summary="Code: https://github.com/Replay/Two",
            returned_id="2612.99002v1",
            fetch_token=token2,
        )
        assert changed_replay.accepted is False
        assert changed_replay.duplicate is False
        assert changed_replay.stale is True
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_after_base
        assert len(list_arxiv_metadata_observations(c, "2612.99002", 1)) == 1
        replay_decls = c.execute(
            "SELECT repo_key FROM quality_repository_declarations WHERE arxiv_id='2612.99002'"
        ).fetchall()
        assert [row["repo_key"] for row in replay_decls] == ["replay/one"]

        same_replay = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99002",
            version=1,
            now_ms=NOW + 43,
            comments="Accepted at Conf.",
            summary="Code: https://github.com/Replay/One",
            returned_id="2612.99002v1",
            fetch_token=token2,
        )
        assert same_replay.duplicate is True
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_after_base
    finally:
        c.close()


def test_github_response_identity_declaration_and_redirect_strict_fixtures() -> None:
    assert parse_github_response_full_name("demo/project") is not None
    for bad_identity in (
        "https://github.com/demo/project/issues",
        "demo/project/issues",
        "/demo/project",
        "demo/project/",
        "demo//project",
        "demo/../project",
        " demo/project",
        "demo/project?x=1",
    ):
        assert parse_github_response_full_name(bad_identity) is None

    requested = canonical_repository_from_identity("demo/project")
    bad_response = classify_github_repository_response(
        _gh_ok("https://github.com/demo/project/issues"), requested
    )
    assert bad_response.outcome == "identity_mismatch"
    assert bad_response.accepted is False
    bad_response_extra = classify_github_repository_response(
        _gh_ok("demo/project/issues"), requested
    )
    assert bad_response_extra.outcome == "identity_mismatch"
    good_response = classify_github_repository_response(_gh_ok("demo/project"), requested)
    assert good_response.outcome == "accessible"

    # Declaration parser validates complete unambiguous paths; subpages are accepted only cleanly.
    accepted_decls = parse_github_declarations(
        "https://github.com/demo/project "
        "https://github.com/demo/project/ "
        "https://github.com/demo/project/issues "
        "https://github.com/demo/project/tree/main "
        "https://github.com/demo/project/blob/main/file.py"
    )
    assert [decl.key for decl in accepted_decls] == ["demo/project"]
    rejected_text = (
        "https://github.com/demo/project;other "
        "https://github.com/demo/project/../another "
        "https://github.com/demo//project "
        "https://github.com/demo/project/tree/../another "
        "https://github.com/demo/project/tree/main;param "
        "https://github.com/demo/project%2Fother "
        "https://evil.example/github.com/demo/project"
    )
    assert parse_github_declarations(rejected_text) == ()

    # Redirect target validation checks the entire API path and returns the validated destination.
    allowed = classify_github_repository_response(
        ProviderResponse(
            status=301,
            headers={"Location": "https://api.github.com/repos/demo/project"},
        ),
        requested,
    )
    assert allowed.outcome == "redirect_allowed"
    assert allowed.redirect_url == "https://api.github.com/repos/demo/project"
    assert allowed.canonical_repo == "demo/project"
    for location in (
        "https://api.github.com/repos/demo/project;param",
        "https://api.github.com/repos/demo/project/issues",
        "https://api.github.com/repos/demo/project/../other",
        "https://api.github.com/repos/demo/./project",
        "https://api.github.com/repos/demo/project?x=1",
        "https://api.github.com/repos/demo/project#frag",
        "https://api.github.com/repos/demo//project",
    ):
        rejected = classify_github_repository_response(
            ProviderResponse(status=302, headers={"Location": location}),
            requested,
        )
        assert rejected.outcome == "redirect_rejected"
        assert rejected.canonical_repo == "demo/project"


def test_provider_service_waits_independent_of_target_order_and_deletion(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        for pid in (
            "2612.99101",
            "2612.99102",
            "2612.99103",
            "2612.99104",
            "2612.99105",
            "2612.99106",
        ):
            _seed_paper(c, pid)
        policy = FreshnessPolicy(
            auth_pause_ms=60_000,
            rate_limit_pause_ms=30_000,
            transient_retry_ms=10_000,
        )

        # Lower-token 503 completes after a higher-token accepted citation count.
        low_token = allocate_fetch_token(c, NOW + 1)
        high_token = allocate_fetch_token(c, NOW + 2)
        assert low_token < high_token
        accepted = commit_citation_outcome(
            c,
            arxiv_id="2612.99101",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.99101", 8), "2612.99101"
            ),
            now_ms=NOW + 3,
            fetch_token=high_token,
            policy=policy,
        )
        assert accepted.accepted is True
        late_503 = commit_citation_outcome(
            c,
            arxiv_id="2612.99101",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "120"}),
                "2612.99101",
            ),
            now_ms=NOW + 10,
            fetch_token=low_token,
            policy=policy,
        )
        assert late_503.accepted is False and late_503.stale is True
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 10 + 120_000
        assert get_citation_attempt(c, "2612.99101").last_outcome == "matched_count"
        citation_ev = project_paper_evidence(
            c, arxiv_id="2612.99101", version=1, now_ms=NOW + 11, policy=policy
        )["citation_count"]
        assert citation_ev["current"] is True and citation_ev["count"] == 8

        # Replaying the same failure token after expiry cannot extend the wait.
        state_before_replay = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        old_deadline = state_before_replay.retry_at
        after_expiry = NOW + 10 + 200_000
        replay = commit_citation_outcome(
            c,
            arxiv_id="2612.99101",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "120"}),
                "2612.99101",
            ),
            now_ms=after_expiry,
            fetch_token=low_token,
            policy=policy,
        )
        assert replay.accepted is False and replay.stale is True
        state_after_replay = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state_after_replay.retry_at == old_deadline
        assert state_after_replay.revision == state_before_replay.revision
        assert provider_wait_until(
            c, SEMANTIC_SCHOLAR_SOURCE, now_ms=after_expiry
        ) is None

        # Semantic Scholar 401 invalid-key body with a wait header stays authorization pause.
        auth = classify_semantic_scholar_response(
            ProviderResponse(
                status=401,
                headers={"Retry-After": "120"},
                body={"error": "invalid api key"},
            ),
            "2612.99102",
            now_ms=NOW + 20,
        )
        assert auth.outcome == "authorization_failure"
        assert auth.authorization_failure is True and auth.rate_limited is False
        assert auth.retry_after_ms == 120_000

        # GitHub cross-target out-of-order failures keep longest unexpired wait independent
        # of latest-failure token ordering.
        _record_meta(
            c,
            arxiv_id="2612.99103",
            version=1,
            now_ms=NOW + 30,
            comments="Code: https://github.com/Race/One",
        )
        _record_meta(
            c,
            arxiv_id="2612.99104",
            version=1,
            now_ms=NOW + 31,
            comments="Code: https://github.com/Race/Two",
        )
        race_one_decl, _race_one_assoc = _binding_ids(c, "2612.99103", "race/one")
        race_two_decl, _race_two_assoc = _binding_ids(c, "2612.99104", "race/two")
        gh_low = allocate_fetch_token(c, NOW + 32)
        gh_high = allocate_fetch_token(c, NOW + 33)
        assert gh_low < gh_high
        long_wait_policy = FreshnessPolicy(transient_retry_ms=120_000)
        # Higher-token server error commits first.
        first_gh = commit_repository_outcome(
            c,
            repo_key="Race/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "Race/Two",
            ),
            now_ms=NOW + 34,
            fetch_token=gh_high,
            declaration_id=race_two_decl,
            policy=policy,
        )
        assert first_gh.accepted is True
        # Lower-token timeout completes second with a longer wait: wait extends, while
        # higher-token latest failure ordering remains the latest outcome.
        second_gh = commit_repository_outcome(
            c,
            repo_key="Race/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"),
                "Race/One",
            ),
            now_ms=NOW + 35,
            fetch_token=gh_low,
            declaration_id=race_one_decl,
            policy=long_wait_policy,
        )
        assert second_gh.accepted is True
        gh_state = get_provider_state(c, GITHUB_SOURCE)
        assert gh_state.last_failure_token == gh_high
        assert gh_state.last_outcome == "server_error"
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 35 + 120_000

        # arXiv late lower-token rate limit after higher-token success still stores pause.
        arxiv_low = allocate_fetch_token(c, NOW + 40)
        arxiv_high = allocate_fetch_token(c, NOW + 41)
        success_meta = _record_meta(
            c,
            arxiv_id="2612.99105",
            version=1,
            now_ms=NOW + 42,
            comments="Accepted at Conf.",
            fetch_token=arxiv_high,
        )
        assert success_meta.accepted is True
        late_arxiv = record_arxiv_metadata_attempt(
            c,
            arxiv_id="2612.99105",
            version=1,
            outcome="rate_limited",
            now_ms=NOW + 50,
            fetch_token=arxiv_low,
            retry_after_ms=180_000,
            policy=policy,
        )
        assert late_arxiv.accepted is False and late_arxiv.stale is True
        assert provider_wait_until(c, ARXIV_SOURCE) == NOW + 50 + 180_000
        assert get_arxiv_metadata_attempt(c, "2612.99105", 1).last_outcome == "observed"

        # Deletion while GitHub and citation requests are in flight still records their waits.
        _record_meta(
            c,
            arxiv_id="2612.99106",
            version=1,
            now_ms=NOW + 60,
            comments="Code: https://github.com/Deleted/Repo",
        )
        deleted_repo_decl, deleted_repo_assoc = _binding_ids(
            c, "2612.99106", "deleted/repo"
        )
        deleted_github_token = allocate_fetch_token(c, NOW + 61)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.99106'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.99106'")
        deleted_github = commit_repository_outcome(
            c,
            repo_key="Deleted/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=503, headers={"Retry-After": "240"}),
                "Deleted/Repo",
            ),
            now_ms=NOW + 70,
            fetch_token=deleted_github_token,
            declaration_id=deleted_repo_decl,
            association_id=deleted_repo_assoc,
            policy=policy,
        )
        assert deleted_github.subject_missing is True
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 70 + 240_000

        deleted_citation_token = allocate_fetch_token(c, NOW + 71)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.99102'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.99102'")
        deleted_citation = commit_citation_outcome(
            c,
            arxiv_id="2612.99102",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "300"}),
                "2612.99102",
            ),
            now_ms=NOW + 72,
            fetch_token=deleted_citation_token,
            policy=policy,
        )
        assert deleted_citation.subject_missing is True
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 72 + 300_000
    finally:
        c.close()


def test_historical_declaration_intervals_removal_redeclaration_and_shared_refresh(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99201")
        _seed_paper(c, "2612.99202")
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            citation_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=100,
            comments="Code: https://github.com/Shared/Interval",
        )
        _record_meta(
            c,
            arxiv_id="2612.99202",
            version=1,
            now_ms=101,
            comments="Code: https://github.com/Shared/Interval",
        )
        decl_a = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.99201' AND repo_key='shared/interval'"""
            ).fetchone()[0]
        )
        decl_b = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.99202' AND repo_key='shared/interval'"""
            ).fetchone()[0]
        )
        first_obs = classify_github_repository_response(
            _gh_ok("Shared/Interval", stargazers_count=1), "Shared/Interval"
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=first_obs,
            now_ms=105,
            fetch_token=allocate_fetch_token(c, 104),
            declaration_id=decl_a,
            policy=policy,
        )
        timeout = classify_github_repository_response(
            ProviderResponse(status=None, error_class="timeout"), "Shared/Interval"
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=timeout,
            now_ms=106,
            fetch_token=allocate_fetch_token(c, 105),
            declaration_id=decl_a,
            policy=policy,
        )

        # Paper A removes its declaration at 110; B keeps it.
        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=110,
            comments="No link now",
            summary="Refreshed abstract",
        )
        # Shared refresh at 120 belongs to B, not to A's ended interval.
        refreshed = classify_github_repository_response(
            _gh_ok("Shared/Interval", stargazers_count=9), "Shared/Interval"
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=refreshed,
            now_ms=120,
            fetch_token=allocate_fetch_token(c, 119),
            declaration_id=decl_b,
            policy=policy,
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99201", version=1, now_ms=121, policy=policy
        )
        history_a = ev_a["repository_status"]["declaration_history"]
        assert len(history_a) == 1
        old_interval = history_a[0]
        assert old_interval["active"] is False
        assert old_interval["ended_at"] == 110
        assert old_interval["ended_revision"] is not None
        assert [o["stars"] for o in old_interval["observations"]] == [1]
        assert old_interval["latest_attempt"]["outcome"] == "timeout"
        assert old_interval["outcomes"]
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99202", version=1, now_ms=121, policy=policy
        )
        assert ev_b["repositories"][0]["current"] is True
        assert ev_b["repositories"][0]["stars"] == 9
        assert [o["stars"] for o in ev_b["repositories"][0]["history"]] == [9, 1]
        assert len(ev_b["repository_status"]["declaration_history"]) == 1
        assert ev_b["repository_status"]["declaration_history"][0]["active"] is True

        # Redeclaration starts a separate interval that reuses the current shared observation
        # while retaining its original observation time; the closed interval stays frozen.
        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=130,
            comments="Code: https://github.com/Shared/Interval",
        )
        ev_a2 = project_paper_evidence(
            c, arxiv_id="2612.99201", version=1, now_ms=131, policy=policy
        )
        history_a2 = ev_a2["repository_status"]["declaration_history"]
        assert len(history_a2) == 2
        assert history_a2[0]["ended_at"] == 110
        assert [o["stars"] for o in history_a2[0]["observations"]] == [1]
        new_interval = history_a2[1]
        assert new_interval["active"] is True
        assert new_interval["started_at"] == 130
        assert [o["stars"] for o in new_interval["observations"]] == [9]
        assert new_interval["observations"][0]["observed_at"] == 120
        assert new_interval["latest_attempt"]["outcome"] == "accessible"
        assert new_interval["outcomes"]

        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=132,
            comments="Code: https://github.com/Shared/Interval",
        )
        decl_a_new = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.99201' AND repo_key='shared/interval'
                   ORDER BY declaration_id DESC LIMIT 1"""
            ).fetchone()[0]
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Interval", stargazers_count=12), "Shared/Interval"
            ),
            now_ms=140,
            fetch_token=allocate_fetch_token(c, 139),
            declaration_id=decl_a_new,
            policy=policy,
        )
        ev_a3 = project_paper_evidence(
            c, arxiv_id="2612.99201", version=1, now_ms=141, policy=policy
        )
        history_a3 = ev_a3["repository_status"]["declaration_history"]
        assert [o["stars"] for o in history_a3[0]["observations"]] == [1]
        assert [o["stars"] for o in history_a3[1]["observations"]] == [12, 9]
        ev_b3 = project_paper_evidence(
            c, arxiv_id="2612.99202", version=1, now_ms=141, policy=policy
        )
        assert ev_b3["repositories"][0]["current"] is True
        assert ev_b3["repositories"][0]["stars"] == 12
        assert [o["stars"] for o in ev_b3["repositories"][0]["history"]] == [
            12,
            9,
            1,
        ]
    finally:
        c.close()


def test_projection_publication_statement_negative_pending_unrelated_and_positive(
    isolated_env: dict[str, Path],
) -> None:
    false_cases = (
        "Not yet accepted for publication.",
        "We tested 5 accepted inputs.",
        "15 pages, 2 figures",
        "Under review at ExampleConf.",
        "Submitted to ExampleConf; 12 pages",
        "Not published in a journal yet.",
        "The system accepted 5 inputs.",
        "We discuss the proceedings of MLSys.",
        "Under review, with a decision to appear next week.",
        "We were delighted that our artifact was accepted at MLSys.",
        "Not (yet) accepted at MLSys.",
        "Our paper discusses a toolkit accepted at MLSys.",
        "We ask whether this work was accepted at MLSys.",
        "This paper presents a toolkit accepted at MLSys.",
        "Our paper describes a method accepted at MLSys.",
    )
    for comments in false_cases:
        assert comments_contain_publication_statement(comments) is False, comments
    true_cases = (
        "Accepted at MLSys 2026.",
        "To appear in CVPR 2026.",
        "Our paper was accepted for publication in Journal X.",
        "Published in Proceedings of ExampleConf 2026",
        "Accepted by the program committee.",
        "Camera-ready accepted at MLSys 2026.",
        "Our paper was accepted at MLSys 2026.",
        "This work has been accepted at MLSys 2026.",
    )
    for comments in true_cases:
        assert comments_contain_publication_statement(comments) is True, comments

    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99301")
        _seed_paper(c, "2612.99302")
        _seed_paper(c, "2612.99303")
        _seed_paper(c, "2612.99304")
        _seed_paper(c, "2612.99305")
        _seed_paper(c, "2612.99306")
        _seed_paper(c, "2612.99307")
        _seed_paper(c, "2612.99308")
        _seed_paper(c, "2612.99309")
        _record_meta(
            c,
            arxiv_id="2612.99301",
            version=1,
            now_ms=NOW + 1,
            comments="Not yet accepted for publication.",
        )
        _record_meta(
            c,
            arxiv_id="2612.99302",
            version=1,
            now_ms=NOW + 2,
            comments="We tested 5 accepted inputs.",
        )
        _record_meta(
            c,
            arxiv_id="2612.99303",
            version=1,
            now_ms=NOW + 3,
            comments="Accepted at MLSys 2026.",
        )
        extra_false = (
            ("2612.99304", "We discuss the proceedings of MLSys."),
            ("2612.99305", "Under review, with a decision to appear next week."),
            ("2612.99306", "We were delighted that our artifact was accepted at MLSys."),
            ("2612.99307", "Not (yet) accepted at MLSys."),
            ("2612.99308", "Our paper discusses a toolkit accepted at MLSys."),
            ("2612.99309", "We ask whether this work was accepted at MLSys."),
        )
        for idx, (pid, comments) in enumerate(extra_false, start=1):
            _record_meta(
                c,
                arxiv_id=pid,
                version=1,
                now_ms=NOW + 10 + idx,
                comments=comments,
            )
        for pid, expected in (
            (
                ("2612.99301", "Not yet accepted for publication."),
                ("2612.99302", "We tested 5 accepted inputs."),
            )
            + extra_false
        ):
            pub = project_paper_evidence(
                c, arxiv_id=pid, version=1, now_ms=NOW + 4
            )["recorded_publication"]
            assert pub["current"] is False
            assert pub["state"] == "unavailable"
            assert pub["unavailable_reason"] == "no_recorded_publication_info"
            assert pub["comments"] == expected
            assert pub["provenance"] == "arxiv_recorded_author_supplied"
        good_pub = project_paper_evidence(
            c, arxiv_id="2612.99303", version=1, now_ms=NOW + 4
        )["recorded_publication"]
        assert good_pub["current"] is True
        assert good_pub["comments"] == "Accepted at MLSys 2026."
    finally:
        c.close()


def test_provider_input_bounds_parser_to_commit_and_other_sources_continue(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(rate_limit_pause_ms=15_000, transient_retry_ms=5_000)
        for idx in range(1, 5):
            _seed_paper(c, f"2612.9940{idx}")
        _record_meta(
            c,
            arxiv_id="2612.99404",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Bounds/Safe",
        )
        bounds_decl, _bounds_assoc = _binding_ids(c, "2612.99404", "bounds/safe")

        huge_reset = classify_semantic_scholar_response(
            ProviderResponse(
                status=429,
                headers={"X-RateLimit-Reset": "9" * 400},
            ),
            "2612.99401",
            now_ms=NOW + 2,
        )
        assert huge_reset.outcome == "rate_limited"
        assert huge_reset.retry_after_ms is None
        huge_reset_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99401",
            outcome=huge_reset,
            now_ms=NOW + 3,
            fetch_token=allocate_fetch_token(c, NOW + 2),
            policy=policy,
        )
        assert huge_reset_commit.accepted is False
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 3 + 15_000

        huge_id = classify_semantic_scholar_response(
            _ss_ok("2612.99402v" + "9" * 5000, 0), "2612.99402"
        )
        assert huge_id.outcome == "missing_returned_id"
        assert huge_id.accepted is False
        huge_id_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99402",
            outcome=huge_id,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        assert huge_id_commit.accepted is True
        assert list_citation_observations(c, "2612.99402") == []
        assert get_citation_attempt(c, "2612.99402").last_outcome == "missing_returned_id"

        huge_count = classify_semantic_scholar_response(
            _ss_ok("2612.99401", 2**63), "2612.99401"
        )
        assert huge_count.outcome == "malformed"
        assert huge_count.category == "protocol_failure"
        assert huge_count.value is None
        huge_count_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99401",
            outcome=huge_count,
            now_ms=NOW + 20,
            fetch_token=allocate_fetch_token(c, NOW + 19),
            policy=policy,
        )
        assert huge_count_commit.accepted is True
        assert list_citation_observations(c, "2612.99401") == []
        assert get_citation_attempt(c, "2612.99401").last_outcome == "malformed"

        huge_stars = classify_github_repository_response(
            _gh_ok("Bounds/Safe", stargazers_count=2**63), "Bounds/Safe"
        )
        assert huge_stars.outcome == "malformed"
        assert huge_stars.reason == "invalid_stars"
        huge_stars_commit = commit_repository_outcome(
            c,
            repo_key="Bounds/Safe",
            outcome=huge_stars,
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 29),
            declaration_id=bounds_decl,
            policy=policy,
        )
        assert huge_stars_commit.accepted is True
        assert list_repository_observations(c, "bounds/safe") == []
        assert get_repository_attempt(c, "bounds/safe").last_outcome == "malformed"

        huge_forks = classify_github_repository_response(
            _gh_ok("Bounds/Safe", forks_count=2**64), "Bounds/Safe"
        )
        assert huge_forks.outcome == "malformed" and huge_forks.reason == "invalid_forks"

        with pytest.raises(ValueError):
            record_citation_observation(
                c,
                arxiv_id="2612.99401",
                citation_count=2**63,
                returned_arxiv_id="2612.99401",
                now_ms=NOW + 40,
                fetch_token=allocate_fetch_token(c, NOW + 39),
            )
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Bounds/Safe",
                now_ms=NOW + 41,
                stars=2**63,
                fetch_token=allocate_fetch_token(c, NOW + 40),
            )

        # A valid response from another source still commits after each rejected input.
        metadata_ok = _record_meta(
            c,
            arxiv_id="2612.99403",
            version=1,
            now_ms=NOW + 50,
            comments="Accepted at MLSys 2026.",
            fetch_token=allocate_fetch_token(c, NOW + 49),
        )
        assert metadata_ok.accepted is True
        citation_ok = commit_citation_outcome(
            c,
            arxiv_id="2612.99403",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.99403", 0), "2612.99403"
            ),
            now_ms=NOW + 51,
            fetch_token=allocate_fetch_token(c, NOW + 50),
            policy=policy,
        )
        assert citation_ok.accepted is True
        repo_ok = commit_repository_outcome(
            c,
            repo_key="Bounds/Safe",
            outcome=classify_github_repository_response(
                _gh_ok("Bounds/Safe", stargazers_count=1), "Bounds/Safe"
            ),
            now_ms=NOW + 52,
            fetch_token=allocate_fetch_token(c, NOW + 51),
            declaration_id=bounds_decl,
            policy=policy,
        )
        assert repo_ok.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.99403", version=1, now_ms=NOW + 53, policy=policy
        )
        assert ev["citation_count"]["current"] is True
        assert ev["citation_count"]["count"] == 0
        ev_repo = project_paper_evidence(
            c, arxiv_id="2612.99404", version=1, now_ms=NOW + 53, policy=policy
        )
        assert ev_repo["repositories"][0]["current"] is True
        assert ev_repo["repositories"][0]["stars"] == 1
    finally:
        c.close()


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


def test_repository_binding_tracks_continuous_association_and_rejects_removal_redeclaration_deletion(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        # Continuous refresh keeps the stable association open while replacing the declaration row.
        _seed_paper(c, "2612.99601")
        _record_meta(
            c,
            arxiv_id="2612.99601",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Continue/Repo",
        )
        old_decl, assoc_id = _binding_ids(c, "2612.99601", "continue/repo")
        check_token = allocate_fetch_token(c, NOW + 2)
        _record_meta(
            c,
            arxiv_id="2612.99601",
            version=1,
            now_ms=NOW + 3,
            comments="Code: https://github.com/Continue/Repo",
            journal_ref="Journal 2026",
        )
        new_decl, assoc_id_after = _binding_ids(c, "2612.99601", "continue/repo")
        assert new_decl != old_decl and assoc_id_after == assoc_id
        continuous = commit_repository_outcome(
            c,
            repo_key="Continue/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Continue/Repo",
            ),
            now_ms=NOW + 4,
            fetch_token=check_token,
            declaration_id=old_decl,
            policy=policy,
        )
        assert continuous.accepted is True
        attempt = get_repository_attempt(c, "continue/repo")
        assert attempt.definitive_outcome == "inaccessible"
        ev = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=NOW + 5, policy=policy
        )
        assert ev["repositories"][0]["state"] == "inaccessible"

        # Stable association_id binding survives refresh too.
        _seed_paper(c, "2612.99602")
        _record_meta(
            c,
            arxiv_id="2612.99602",
            version=1,
            now_ms=NOW + 10,
            comments="Code: https://github.com/Stable/Repo",
        )
        _decl_b, assoc_b = _binding_ids(c, "2612.99602", "stable/repo")
        _record_meta(
            c,
            arxiv_id="2612.99602",
            version=1,
            now_ms=NOW + 11,
            comments="Code: https://github.com/Stable/Repo",
        )
        bound_obs = commit_repository_outcome(
            c,
            repo_key="Stable/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Stable/Repo", stargazers_count=7), "Stable/Repo"
            ),
            now_ms=NOW + 12,
            fetch_token=allocate_fetch_token(c, NOW + 11),
            association_id=assoc_b,
            policy=policy,
        )
        assert bound_obs.accepted is True

        # Removal terminates the association; a check bound before removal is rejected.
        _seed_paper(c, "2612.99603")
        _record_meta(
            c,
            arxiv_id="2612.99603",
            version=1,
            now_ms=NOW + 20,
            comments="Code: https://github.com/Removed/Repo",
        )
        removed_decl, removed_assoc = _binding_ids(c, "2612.99603", "removed/repo")
        removal_token = allocate_fetch_token(c, NOW + 21)
        _record_meta(
            c,
            arxiv_id="2612.99603",
            version=1,
            now_ms=NOW + 22,
            comments="No link",
            summary="Removed",
        )
        rejected_removed = commit_repository_outcome(
            c,
            repo_key="Removed/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Removed/Repo"), "Removed/Repo"
            ),
            now_ms=NOW + 23,
            fetch_token=removal_token,
            declaration_id=removed_decl,
            association_id=removed_assoc,
            policy=policy,
        )
        assert rejected_removed.subject_missing is True
        assert list_repository_observations(c, "removed/repo") == []

        # Redeclaration opens a new interval; old bindings stay invalid, new bindings work.
        _seed_paper(c, "2612.99604")
        _record_meta(
            c,
            arxiv_id="2612.99604",
            version=1,
            now_ms=NOW + 30,
            comments="Code: https://github.com/Redeclare/Repo",
        )
        first_decl, first_assoc = _binding_ids(c, "2612.99604", "redeclare/repo")
        first_token = allocate_fetch_token(c, NOW + 31)
        _record_meta(
            c,
            arxiv_id="2612.99604",
            version=1,
            now_ms=NOW + 32,
            comments="No link",
        )
        _record_meta(
            c,
            arxiv_id="2612.99604",
            version=1,
            now_ms=NOW + 33,
            comments="Code: https://github.com/Redeclare/Repo",
        )
        second_decl, second_assoc = _binding_ids(c, "2612.99604", "redeclare/repo")
        assert second_assoc != first_assoc
        stale_redeclare = commit_repository_outcome(
            c,
            repo_key="Redeclare/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Redeclare/Repo"), "Redeclare/Repo"
            ),
            now_ms=NOW + 34,
            fetch_token=first_token,
            declaration_id=first_decl,
            association_id=first_assoc,
            policy=policy,
        )
        assert stale_redeclare.subject_missing is True
        fresh_redeclare = commit_repository_outcome(
            c,
            repo_key="Redeclare/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Redeclare/Repo", stargazers_count=3), "Redeclare/Repo"
            ),
            now_ms=NOW + 35,
            fetch_token=allocate_fetch_token(c, NOW + 34),
            declaration_id=second_decl,
            association_id=second_assoc,
            policy=policy,
        )
        assert fresh_redeclare.accepted is True

        # Shared surviving association remains valid for its own check after another paper is deleted.
        _seed_paper(c, "2612.99605")
        _seed_paper(c, "2612.99606")
        _record_meta(
            c,
            arxiv_id="2612.99605",
            version=1,
            now_ms=NOW + 40,
            comments="Code: https://github.com/Shared/Live",
        )
        _record_meta(
            c,
            arxiv_id="2612.99606",
            version=1,
            now_ms=NOW + 41,
            comments="Code: https://github.com/Shared/Live",
        )
        _decl_deleted, assoc_deleted = _binding_ids(c, "2612.99605", "shared/live")
        _decl_survivor, assoc_survivor = _binding_ids(c, "2612.99606", "shared/live")
        survivor_token = allocate_fetch_token(c, NOW + 42)
        deleted_token = allocate_fetch_token(c, NOW + 43)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.99605'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.99605'")
        rejected_deleted = commit_repository_outcome(
            c,
            repo_key="Shared/Live",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Live", stargazers_count=1), "Shared/Live"
            ),
            now_ms=NOW + 44,
            fetch_token=deleted_token,
            declaration_id=_decl_deleted,
            association_id=assoc_deleted,
            policy=policy,
        )
        assert rejected_deleted.subject_missing is True
        survivor_result = commit_repository_outcome(
            c,
            repo_key="Shared/Live",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Live", stargazers_count=11), "Shared/Live"
            ),
            now_ms=NOW + 45,
            fetch_token=survivor_token,
            declaration_id=_decl_survivor,
            association_id=assoc_survivor,
            policy=policy,
        )
        assert survivor_result.accepted is True
        ev_survivor = project_paper_evidence(
            c, arxiv_id="2612.99606", version=1, now_ms=NOW + 46, policy=policy
        )
        assert ev_survivor["repositories"][0]["current"] is True
        assert ev_survivor["repositories"][0]["stars"] == 11
    finally:
        c.close()


def test_populated_schema_v2_upgrade_reconstructs_history_provenance_and_replay_fence(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    _downgrade_to_v2_schema(db_path)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=ON")
        for pid in ("2612.99501", "2612.99502"):
            raw.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url,
                       created_at, updated_at
                   ) VALUES (?, '2025-12-10', ?, ?, ?, ?, 1, '["cs.LG"]', 'cs.LG',
                             ?, ?, ?, ?)""",
                (
                    pid,
                    NOW,
                    NOW,
                    NOW,
                    NOW,
                    f"https://arxiv.org/abs/{pid}",
                    f"https://arxiv.org/pdf/{pid}",
                    NOW,
                    NOW,
                ),
            )
            raw.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash,
                       content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES (?, 1, 'Title', 'Summary', '["A"]', ?, 'arxiv_api', ?, ?, ?)""",
                (pid, f"hash_{pid}", NOW, NOW, NOW),
            )
        raw.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 20, 10, ?)""",
            (NOW,),
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99501', 1, 'Code: https://github.com/Legacy/Repo',
                         NULL, NULL, 100, 'arxiv', 'arxiv_metadata_v1', 1, 1)"""
        )
        obs_a1 = int(raw.execute("SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations").fetchone()[0])
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99501', 1, 'legacy/repo',
                         'https://github.com/Legacy/Repo', 100)""",
            (obs_a1,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('legacy/repo', 'https://github.com/Legacy/Repo', 0, 5, 1,
                         '2026-12-01T12:00:00Z', 110, 'github', 'github_repo_v1', 2, 2)"""
        )
        raw.execute(
            """INSERT INTO quality_repository_attempts (
                   repo_key, last_outcome, last_attempt_at, next_retry_at,
                   error_class, definitive_outcome, definitive_reason,
                   definitive_attempted_at, definitive_fetch_token, definitive_revision,
                   last_fetch_token, last_revision
               ) VALUES ('legacy/repo', 'timeout', 120, 130, 'timeout',
                         NULL, NULL, NULL, NULL, NULL, 3, 3)"""
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99501', 1, 'No link now', NULL, NULL, 130,
                         'arxiv', 'arxiv_metadata_v1', 4, 4)"""
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99502', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/Legacy/Repo',
                         NULL, NULL, 140, 'arxiv', 'arxiv_metadata_v1', 5, 5)"""
        )
        obs_b1 = int(raw.execute("SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations").fetchone()[0])
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99502', 1, 'legacy/repo',
                         'https://github.com/Legacy/Repo', 140)""",
            (obs_b1,),
        )
        raw.execute(
            """INSERT INTO quality_provider_state (
                   provider, health, paused_until, retry_at, last_attempt_at,
                   last_success_at, last_outcome, last_error_class,
                   last_failure_token, revision, updated_at
               ) VALUES ('semantic_scholar', 'paused', 2000, 2000, 1000,
                         NULL, 'rate_limited', 'rate_limited', 77, 9, 1000)"""
        )
        raw.commit()
    finally:
        raw.close()

    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_repository_associations"] == "CREATE"
    assert rep.actions["quality_provider_attempts"] == "CREATE"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE identity_provenance='legacy_unverified'"
            ).fetchone()[0]
            == 3
        )
        associations = c.execute(
            "SELECT * FROM quality_repository_associations ORDER BY association_id"
        ).fetchall()
        assert len(associations) == 2
        assert associations[0]["arxiv_id"] == "2612.99501"
        assert associations[0]["ended_at"] == 130
        assert associations[1]["arxiv_id"] == "2612.99502"
        assert associations[1]["ended_at"] is None
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in associations
        )
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in c.execute(
                "SELECT declaration_provenance FROM quality_repository_declarations"
            ).fetchall()
        )
        migrated_facts = c.execute(
            """SELECT fact_provenance, pushed_at FROM quality_repository_observations"""
        ).fetchall()
        assert [(r["fact_provenance"], r["pushed_at"]) for r in migrated_facts] == [
            ("verified_exact", "2026-12-01T12:00:00Z")
        ]
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events"
        ).fetchone()[0] >= 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_observations"
        ).fetchone()[0] >= 2
        provider_attempt = c.execute(
            "SELECT * FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()
        assert provider_attempt is not None
        assert int(provider_attempt["fetch_token"]) == 77
        assert provider_attempt["retry_at"] == 2000
        migrated_provider_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert migrated_provider_state is not None
        assert migrated_provider_state.failure_token_cutoff == 77

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99501", version=1, now_ms=150, policy=policy
        )
        assert ev_a["recorded_publication"]["current"] is False
        assert (
            ev_a["recorded_publication"]["unavailable_reason"]
            == "unverified_version_provenance"
        )
        assert len(ev_a["recorded_publication"]["history"]) == 2
        assert all(
            entry["identity_provenance"] == "legacy_unverified"
            for entry in ev_a["recorded_publication"]["history"]
        )
        history_a = ev_a["repository_status"]["declaration_history"]
        assert len(history_a) == 1
        assert history_a[0]["ended_at"] == 130
        assert [o["stars"] for o in history_a[0]["observations"]] == [5]
        assert history_a[0]["observations"][0]["observed_at"] == 110
        assert history_a[0]["latest_attempt"]["outcome"] == "timeout"

        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99502", version=1, now_ms=150, policy=policy
        )
        assert ev_b["repositories"] == []
        assert (
            ev_b["repository_status"]["unavailable_reason"]
            == "unverified_version_provenance"
        )
        history_b = ev_b["repository_status"]["declaration_history"]
        assert len(history_b) == 1
        assert history_b[0]["active"] is True
        assert [o["stars"] for o in history_b[0]["observations"]] == [5]
        assert history_b[0]["observations"][0]["observed_at"] == 110
        assert history_b[0]["latest_attempt"]["outcome"] == "timeout"

        # Verified refresh promotes paper B and retains legacy metadata in history.
        refresh = _record_meta(
            c,
            arxiv_id="2612.99502",
            version=1,
            now_ms=200,
            comments=(
                "Accepted at MLSys 2026. Code: https://github.com/Legacy/Repo"
            ),
        )
        assert refresh.accepted is True
        ev_b2 = project_paper_evidence(
            c, arxiv_id="2612.99502", version=1, now_ms=201, policy=policy
        )
        assert ev_b2["recorded_publication"]["current"] is True
        assert ev_b2["recorded_publication"]["identity_provenance"] == "verified_exact"
        assert [
            entry["identity_provenance"]
            for entry in ev_b2["recorded_publication"]["history"]
        ] == ["verified_exact", "legacy_unverified"]
        assert ev_b2["repositories"][0]["current"] is True
        assert ev_b2["repositories"][0]["stars"] == 5
        assert len(ev_b2["repository_status"]["declaration_history"]) == 1

        # Replaying the migrated 429 token after its deadline cannot arm a new wait.
        pub_before_replay = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        replay = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "5"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=77,
            policy=policy,
        )
        assert replay.duplicate is True and replay.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 2000 and state.retry_at == 2000
        assert state.revision == 9
        assert state.failure_token_cutoff == 77
        assert provider_wait_until(
            c, SEMANTIC_SCHOLAR_SOURCE, now_ms=5000
        ) is None

        # Every pre-upgrade token at or below the v2 cutoff stays stale and cannot extend
        # deadlines or rewrite provider state.
        older_pre_upgrade = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "5"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=1,
            policy=policy,
        )
        assert older_pre_upgrade.stale is True
        assert older_pre_upgrade.accepted is False
        assert older_pre_upgrade.duplicate is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 2000 and state.retry_at == 2000
        assert state.revision == 9
        assert state.failure_token_cutoff == 77
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_replay
        assert get_citation_attempt(c, "2612.99501") is None
        stale_transient = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "5"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=1,
            policy=policy,
        )
        assert stale_transient.stale is True
        assert stale_transient.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 2000 and state.retry_at == 2000
        assert state.revision == 9
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_replay
        assert get_citation_attempt(c, "2612.99501") is None

        # Tokens above the cutoff dispatch independently, including out-of-order arrivals.
        new_token = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "10"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=78,
            policy=policy,
        )
        assert new_token.accepted is False and new_token.stale is False
        assert new_token.duplicate is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 15_000 and state.retry_at == 15_000
        assert state.last_failure_token == 78
        assert state.failure_token_cutoff == 77

        auth_late_token = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=401, headers={"Retry-After": "20"}),
                "2612.99501",
            ),
            now_ms=6000,
            fetch_token=90,
            policy=policy,
        )
        assert auth_late_token.accepted is False
        rate_out_of_order = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "30"}),
                "2612.99501",
            ),
            now_ms=6001,
            fetch_token=80,
            policy=policy,
        )
        assert rate_out_of_order.accepted is False
        assert rate_out_of_order.duplicate is False
        assert rate_out_of_order.stale is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.last_failure_token == 90
        assert state.last_outcome == "authorization_failure"
        assert state.paused_until == 36_001 and state.retry_at == 36_001
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 4
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_replay
        assert get_citation_attempt(c, "2612.99501") is None
    finally:
        ref.close()
        c.close()

    rep_rerun = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep_rerun.actions.values())
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).failure_token_cutoff == 77
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_observations"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts"
        ).fetchone()[0] == 4
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id IN ('2612.99501','2612.99502')")
            c.execute("DELETE FROM papers WHERE arxiv_id IN ('2612.99501','2612.99502')")
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_observations"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events"
        ).fetchone()[0] == 0
        pruned = prune_unreferenced_repository_evidence(c)
        assert pruned["observations_deleted"] >= 1
        assert pruned["attempt_events_deleted"] >= 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_github_strict_paths_and_cross_repository_outcome_rejection(
    isolated_env: dict[str, Path],
) -> None:
    reject_decls = (
        "https://github.com/demo/project/..",
        "https://github.com/demo/project/.",
        "https://github.com/demo/project;",
        "https://github.com/demo/project;other",
        "https://github.com:/demo/project",
        "https://github.com:bad/demo/project",
    )
    for text in reject_decls:
        assert parse_github_declarations(text) == (), text
    assert [d.key for d in parse_github_declarations(
        "See https://github.com/demo/project. and https://github.com/demo/project,"
    )] == ["demo/project"]

    requested = canonical_repository_from_identity("demo/project")
    allowed = classify_github_repository_response(
        ProviderResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/demo/project"},
        ),
        requested,
    )
    assert allowed.outcome == "redirect_allowed"
    assert allowed.redirect_url == "https://api.github.com/repos/demo/project"
    for location in (
        "https://api.github.com:/repos/demo/project",
        "https://api.github.com:bad/repos/demo/project",
        "https://api.github.com/repos/demo/project;",
        "https://api.github.com/repos/demo/project/..",
    ):
        rejected = classify_github_repository_response(
            ProviderResponse(status=302, headers={"Location": location}), requested
        )
        assert rejected.outcome == "redirect_rejected", location

    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99701")
        _record_meta(
            c,
            arxiv_id="2612.99701",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        demo_decl, _demo_assoc = _binding_ids(c, "2612.99701", "demo/project")
        current = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok("Demo/Project", stargazers_count=5), "Demo/Project"
            ),
            now_ms=NOW + 2,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            declaration_id=demo_decl,
        )
        assert current.accepted is True
        attempt_before = get_repository_attempt(c, "demo/project")
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        wrong_repo_outcome = classify_github_repository_response(
            ProviderResponse(status=451, body={"message": "legal"}),
            "Other/Project",
        )
        assert wrong_repo_outcome.canonical_repo == "other/project"
        wrong_commit = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=wrong_repo_outcome,
            now_ms=NOW + 3,
            fetch_token=allocate_fetch_token(c, NOW + 2),
            declaration_id=demo_decl,
        )
        assert wrong_commit.accepted is False
        assert wrong_commit.details["reason"] == "outcome_request_mismatch"
        assert get_repository_attempt(c, "demo/project") == attempt_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        ev = project_paper_evidence(
            c, arxiv_id="2612.99701", version=1, now_ms=NOW + 4
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 5
        assert ev["repositories"][0]["state"] == "current"
    finally:
        c.close()


def test_association_history_reuse_closure_and_latest_attempt_token_ordering(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        for pid in ("2612.99801", "2612.99802", "2612.99803", "2612.99804"):
            _seed_paper(c, pid)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        _record_meta(
            c,
            arxiv_id="2612.99801",
            version=1,
            now_ms=100,
            comments="Code: https://github.com/Shared/Reuse",
        )
        reuse_decl, _reuse_assoc = _binding_ids(c, "2612.99801", "shared/reuse")
        initial_obs = commit_repository_outcome(
            c,
            repo_key="Shared/Reuse",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Reuse", stargazers_count=5), "Shared/Reuse"
            ),
            now_ms=110,
            fetch_token=allocate_fetch_token(c, 109),
            declaration_id=reuse_decl,
            policy=policy,
        )
        assert initial_obs.accepted is True

        # Paper B declares the same repo at 120; it reuses the accepted observation from 110.
        _record_meta(
            c,
            arxiv_id="2612.99802",
            version=1,
            now_ms=120,
            comments="Code: https://github.com/Shared/Reuse",
        )
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99802", version=1, now_ms=121, policy=policy
        )
        assert ev_b["repositories"][0]["current"] is True
        assert ev_b["repositories"][0]["stars"] == 5
        hist_b = ev_b["repository_status"]["declaration_history"]
        assert len(hist_b) == 1
        assert [o["stars"] for o in hist_b[0]["observations"]] == [5]
        assert hist_b[0]["observations"][0]["observed_at"] == 110
        assert hist_b[0]["latest_attempt"]["outcome"] == "accessible"

        # Closing B's association freezes its linked evidence.
        _record_meta(
            c,
            arxiv_id="2612.99802",
            version=1,
            now_ms=130,
            comments="Removed link",
        )
        refreshed = commit_repository_outcome(
            c,
            repo_key="Shared/Reuse",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Reuse", stargazers_count=9), "Shared/Reuse"
            ),
            now_ms=140,
            fetch_token=allocate_fetch_token(c, 139),
            declaration_id=reuse_decl,
            policy=policy,
        )
        assert refreshed.accepted is True
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99801", version=1, now_ms=141, policy=policy
        )
        assert ev_a["repositories"][0]["stars"] == 9
        ev_b_closed = project_paper_evidence(
            c, arxiv_id="2612.99802", version=1, now_ms=141, policy=policy
        )
        hist_b_closed = ev_b_closed["repository_status"]["declaration_history"]
        assert hist_b_closed[0]["ended_at"] == 130
        assert [o["stars"] for o in hist_b_closed[0]["observations"]] == [5]
        assert hist_b_closed[0]["latest_attempt"]["outcome"] == "accessible"
        assert len(hist_b_closed[0]["outcomes"]) == 1

        # Higher-token timeout committed first, lower-token definitive 451 later:
        # latest attempt stays timeout by fetch token while definitive state is retained.
        _record_meta(
            c,
            arxiv_id="2612.99803",
            version=1,
            now_ms=200,
            comments="Code: https://github.com/Order/Repo",
        )
        order_decl, _order_assoc = _binding_ids(c, "2612.99803", "order/repo")
        low = allocate_fetch_token(c, 210)
        high = allocate_fetch_token(c, 211)
        assert low < high
        timeout = commit_repository_outcome(
            c,
            repo_key="Order/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), "Order/Repo"
            ),
            now_ms=220,
            fetch_token=high,
            declaration_id=order_decl,
            policy=policy,
        )
        assert timeout.accepted is True
        definitive = commit_repository_outcome(
            c,
            repo_key="Order/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}), "Order/Repo"
            ),
            now_ms=230,
            fetch_token=low,
            declaration_id=order_decl,
            policy=policy,
        )
        assert definitive.accepted is True
        assert get_repository_attempt(c, "order/repo").last_outcome == "timeout"
        ev_order = project_paper_evidence(
            c, arxiv_id="2612.99803", version=1, now_ms=231, policy=policy
        )
        entry = ev_order["repository_status"]["declaration_history"][0]
        assert entry["latest_attempt"]["outcome"] == "timeout"
        assert entry["latest_attempt"]["fetch_token"] == high
        assert entry["definitive"]["outcome"] == "inaccessible"
        assert entry["definitive"]["reason"] == "legal_block"
        assert {item["outcome"] for item in entry["outcomes"]} == {
            "timeout",
            "inaccessible",
        }
        assert ev_order["repositories"][0]["state"] == "inaccessible"

        # Reverse order: lower-token definitive first, higher-token timeout later.
        _record_meta(
            c,
            arxiv_id="2612.99804",
            version=1,
            now_ms=300,
            comments="Code: https://github.com/Order/Two",
        )
        order_two_decl, _order_two_assoc = _binding_ids(
            c, "2612.99804", "order/two"
        )
        low2 = allocate_fetch_token(c, 310)
        high2 = allocate_fetch_token(c, 311)
        first_def = commit_repository_outcome(
            c,
            repo_key="Order/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=404, body={"message": "gone"}), "Order/Two"
            ),
            now_ms=320,
            fetch_token=low2,
            declaration_id=order_two_decl,
            policy=policy,
        )
        assert first_def.accepted is True
        later_timeout = commit_repository_outcome(
            c,
            repo_key="Order/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), "Order/Two"
            ),
            now_ms=330,
            fetch_token=high2,
            declaration_id=order_two_decl,
            policy=policy,
        )
        assert later_timeout.accepted is True
        ev_order2 = project_paper_evidence(
            c, arxiv_id="2612.99804", version=1, now_ms=331, policy=policy
        )
        entry2 = ev_order2["repository_status"]["declaration_history"][0]
        assert entry2["latest_attempt"]["outcome"] == "timeout"
        assert entry2["latest_attempt"]["fetch_token"] == high2
        assert entry2["definitive"]["outcome"] == "inaccessible"
        assert entry2["definitive"]["reason"] == "private_or_missing"
    finally:
        c.close()


def test_semantic_scholar_401_with_quota_header_stays_authorization_failure(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99901")
        policy = FreshnessPolicy(auth_pause_ms=60_000, rate_limit_pause_ms=1_000)
        outcome = classify_semantic_scholar_response(
            ProviderResponse(
                status=401,
                headers={
                    "Retry-After": "10",
                    "X-RateLimit-Remaining": "0",
                },
                body={"error": "Invalid API key"},
            ),
            "2612.99901",
            now_ms=NOW,
        )
        assert outcome.outcome == "authorization_failure"
        assert outcome.authorization_failure is True
        assert outcome.rate_limited is False
        assert outcome.retry_after_ms == 10_000
        result = commit_citation_outcome(
            c,
            arxiv_id="2612.99901",
            outcome=outcome,
            now_ms=NOW + 5,
            fetch_token=allocate_fetch_token(c, NOW + 4),
            policy=policy,
        )
        assert result.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.last_outcome == "authorization_failure"
        assert state.health == "paused"
        assert state.paused_until == NOW + 5 + 10_000
        assert get_citation_attempt(c, "2612.99901") is None
        assert list_citation_observations(c, "2612.99901") == []
    finally:
        c.close()


def test_malformed_reset_and_pushed_at_inputs_do_not_abort_collection(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(rate_limit_pause_ms=7_000, transient_retry_ms=3_000)
        _seed_paper(c, "2612.99911")
        _seed_paper(c, "2612.99912")
        _record_meta(
            c,
            arxiv_id="2612.99912",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Malformed/Repo",
        )
        malformed_decl, _malformed_assoc = _binding_ids(
            c, "2612.99912", "malformed/repo"
        )
        weird_reset = classify_semantic_scholar_response(
            ProviderResponse(
                status=429,
                headers={"X-RateLimit-Reset": "²"},
            ),
            "2612.99911",
            now_ms=NOW,
        )
        assert weird_reset.outcome == "rate_limited"
        assert weird_reset.retry_after_ms is None
        weird_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99911",
            outcome=weird_reset,
            now_ms=NOW + 2,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            policy=policy,
        )
        assert weird_commit.accepted is False
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 2 + 7_000

        for bad_pushed_at in (
            "yesterday",
            "2026-12-01T12:00:00Z" + "\ud800",
            "2026-12-01",
            "2026-12-01X12:00:00Z",
            12345,
        ):
            malformed = classify_github_repository_response(
                _gh_ok("Malformed/Repo", pushed_at=bad_pushed_at), "Malformed/Repo"
            )
            assert malformed.outcome == "malformed", bad_pushed_at
            assert malformed.reason == "invalid_pushed_at"
            malformed_commit = commit_repository_outcome(
                c,
                repo_key="Malformed/Repo",
                outcome=malformed,
                now_ms=NOW + 10,
                fetch_token=allocate_fetch_token(c, NOW + 9),
                declaration_id=malformed_decl,
                policy=policy,
            )
            assert list_repository_observations(c, "malformed/repo") == []
            assert get_repository_attempt(c, "malformed/repo").last_outcome == "malformed"
            assert malformed_commit.accepted is True
            # Clear attempt/token state for the next malformed fixture without changing provider waits.
            with write_tx(c):
                c.execute("DELETE FROM quality_repository_attempt_events WHERE repo_key='malformed/repo'")
                c.execute("DELETE FROM quality_repository_attempts WHERE repo_key='malformed/repo'")

        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Malformed/Repo",
                now_ms=NOW + 20,
                pushed_at="yesterday",
                fetch_token=allocate_fetch_token(c, NOW + 19),
            )
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Malformed/Repo",
                now_ms=NOW + 21,
                pushed_at="2026-12-01T12:00:00Z" + "\ud800",
                fetch_token=allocate_fetch_token(c, NOW + 20),
            )
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Malformed/Repo",
                now_ms=NOW + 22,
                pushed_at="2026-12-01X12:00:00Z",
                fetch_token=allocate_fetch_token(c, NOW + 21),
                declaration_id=malformed_decl,
            )
        valid = commit_repository_outcome(
            c,
            repo_key="Malformed/Repo",
            outcome=classify_github_repository_response(
                _gh_ok(
                    "Malformed/Repo",
                    stargazers_count=2,
                    pushed_at="2026-12-01T12:00:00Z",
                ),
                "Malformed/Repo",
            ),
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 29),
            declaration_id=malformed_decl,
            policy=policy,
        )
        assert valid.accepted is True
        other_metadata = _record_meta(
            c,
            arxiv_id="2612.99911",
            version=1,
            now_ms=NOW + 31,
            comments="Accepted at MLSys 2026.",
        )
        assert other_metadata.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.99912", version=1, now_ms=NOW + 32, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 2
    finally:
        c.close()


def test_quality_modules_have_no_llm_or_network_client_imports() -> None:
    root = Path(__file__).resolve().parent.parent / "quality"
    forbidden_prefixes = ("ai", "arxiv", "requests", "httpx", "urllib.request", "http.client")
    for path in sorted(root.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), (path, alias.name)
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                assert not module.startswith(forbidden_prefixes), (path, module)


def test_retention_removes_version_scoped_evidence_and_prunes_shared_repository_data(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    c = _validated_store(isolated_env)
    now = NOW
    old_date = "2024-01-02"
    fresh_date = "2025-12-05"
    old_ms = 1_700_000_000_000
    try:
        _seed_paper(c, "2612.97001", paper_date=old_date, seen_ms=old_ms)
        _seed_paper(c, "2612.97002", paper_date=old_date, seen_ms=old_ms)
        _seed_paper(c, "2612.97003", paper_date=fresh_date, seen_ms=now)
        # Expired paper 1 declares unique and shared repositories.
        _record_meta(
            c,
            arxiv_id="2612.97001",
            version=1,
            now_ms=now - 10_000,
            comments=(
                "Code: https://github.com/Unique/Expired "
                "and https://github.com/Shared/Repo"
            ),
        )
        # Expired paper 2 declares its own unique repository.
        _record_meta(
            c,
            arxiv_id="2612.97002",
            version=1,
            now_ms=now - 9_000,
            comments="Code: https://github.com/Second/Expired",
        )
        # Surviving paper declares the shared repository.
        _record_meta(
            c,
            arxiv_id="2612.97003",
            version=1,
            now_ms=now - 8_000,
            comments="Code: https://github.com/Shared/Repo",
        )
        unique_decl, _unique_assoc = _binding_ids(
            c, "2612.97001", "unique/expired"
        )
        shared_decl, _shared_assoc = _binding_ids(
            c, "2612.97003", "shared/repo"
        )
        second_decl, _second_assoc = _binding_ids(
            c, "2612.97002", "second/expired"
        )
        for repo, decl_id in (
            ("Unique/Expired", unique_decl),
            ("Shared/Repo", shared_decl),
            ("Second/Expired", second_decl),
        ):
            record_repository_observation(
                c,
                repo_key=repo,
                now_ms=now - 7_000,
                stars=11,
                declaration_id=decl_id,
            )
        record_citation_observation(
            c,
            arxiv_id="2612.97001",
            citation_count=9,
            returned_arxiv_id="2612.97001",
            now_ms=now - 6_000,
        )
        record_citation_attempt(
            c,
            arxiv_id="2612.97001",
            outcome="timeout",
            now_ms=now - 5_000,
        )
        record_repository_attempt(
            c,
            repo_key="Unique/Expired",
            outcome="timeout",
            now_ms=now - 4_000,
            declaration_id=unique_decl,
        )
    finally:
        c.close()

    commands: list[list[str]] = []

    def _fake_run_cmd(cmd: list[str], **kwargs: Any) -> Any:
        import subprocess

        commands.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    rc, report = run_retention(
        db_path=isolated_env["db_path"],
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        current_profile="prof",
        run_cmd=_fake_run_cmd,
        now_ms_fn=lambda: now,
    )
    assert rc == 0, report
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 2

    c = conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        for pid in ("2612.97001", "2612.97002"):
            assert c.execute(
                "SELECT COUNT(*) FROM papers WHERE arxiv_id=?", (pid,)
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_citation_observations WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_citation_attempts WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key IN ('unique/expired','second/expired')"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempts WHERE repo_key='unique/expired'"
        ).fetchone()[0] == 0
        # Repository observation shared with a surviving paper remains.
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='shared/repo'"
        ).fetchone()[0] == 1
        ev = project_paper_evidence(
            c, arxiv_id="2612.97003", version=1, now_ms=now
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 11
    finally:
        c.close()


def test_populated_schema_v3_upgrade_keeps_legacy_declarations_and_validates_facts(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    _downgrade_to_v3_schema(db_path)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=ON")
        for pid in ("2612.99601", "2612.99602"):
            _raw_seed_paper_version(raw, pid, NOW)
        raw.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 30, 10, ?)""",
            (NOW,),
        )
        # Legacy v3 parser accepted a declaration inferred from an invalid dotted path.
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99601', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/demo/project/..',
                         NULL, NULL, 100, 'arxiv', 'arxiv_metadata_v1', 1, 1)"""
        )
        obs_a = int(
            raw.execute(
                "SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0]
        )
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99601', 1, 'demo/project',
                         'https://github.com/demo/project', 100)""",
            (obs_a,),
        )
        raw.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision,
                   ended_at, ended_observation_id, ended_revision
               ) VALUES ('2612.99601', 1, 'demo/project',
                         'https://github.com/demo/project', 100, ?, 1,
                         NULL, NULL, NULL)""",
            (obs_a,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('demo/project', 'https://github.com/demo/project',
                         0, 3, 1, 'yesterday', 110, 'github', 'github_repo_v1', 2, 2)"""
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99602', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/Valid/Repo',
                         NULL, NULL, 120, 'arxiv', 'arxiv_metadata_v1', 3, 3)"""
        )
        obs_b = int(
            raw.execute(
                "SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0]
        )
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99602', 1, 'valid/repo',
                         'https://github.com/Valid/Repo', 120)""",
            (obs_b,),
        )
        raw.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision,
                   ended_at, ended_observation_id, ended_revision
               ) VALUES ('2612.99602', 1, 'valid/repo',
                         'https://github.com/Valid/Repo', 120, ?, 3,
                         NULL, NULL, NULL)""",
            (obs_b,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('valid/repo', 'https://github.com/Valid/Repo',
                         0, 9, 2, '2026-12-01T12:00:00Z', 130,
                         'github', 'github_repo_v1', 4, 4)"""
        )
        raw.commit()
    finally:
        raw.close()

    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_repository_association_observations"] == "CREATE"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute(
            """SELECT COUNT(*) FROM quality_arxiv_metadata_observations
               WHERE identity_provenance='verified_exact'"""
        ).fetchone()[0] == 2
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in c.execute(
                "SELECT declaration_provenance FROM quality_repository_declarations"
            ).fetchall()
        )
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in c.execute(
                "SELECT declaration_provenance FROM quality_repository_associations"
            ).fetchall()
        )
        facts = {
            row["repo_key"]: (row["fact_provenance"], row["pushed_at"])
            for row in c.execute(
                "SELECT repo_key, fact_provenance, pushed_at FROM quality_repository_observations"
            ).fetchall()
        }
        assert facts == {
            "demo/project": ("legacy_unverified", None),
            "valid/repo": ("verified_exact", "2026-12-01T12:00:00Z"),
        }

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=150, policy=policy
        )
        assert ev_a["recorded_publication"]["current"] is True
        assert ev_a["recorded_publication"]["identity_provenance"] == "verified_exact"
        assert ev_a["repositories"] == []
        assert (
            ev_a["repository_status"]["unavailable_reason"]
            == "unverified_declaration_provenance"
        )
        hist_a = ev_a["repository_status"]["declaration_history"][0]
        assert hist_a["declaration_provenance"] == "legacy_unverified"
        assert hist_a["observations"][0]["pushed_at"] is None
        assert hist_a["observations"][0]["fact_provenance"] == "legacy_unverified"
        assert hist_a["observations"][0]["facts_scope"] == "repository"

        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99602", version=1, now_ms=150, policy=policy
        )
        assert ev_b["recorded_publication"]["current"] is True
        assert ev_b["repositories"] == []
        assert (
            ev_b["repository_status"]["unavailable_reason"]
            == "unverified_declaration_provenance"
        )
        hist_b = ev_b["repository_status"]["declaration_history"][0]
        assert hist_b["observations"][0]["fact_provenance"] == "verified_exact"

        # Verified metadata refresh promotes the association/declaration, but the invalid
        # migrated fact stays legacy history until a verified repository response arrives.
        refresh_a = _record_meta(
            c,
            arxiv_id="2612.99601",
            version=1,
            now_ms=200,
            comments="Accepted at MLSys 2026. Code: https://github.com/demo/project",
        )
        assert refresh_a.accepted is True
        ev_a2 = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=201, policy=policy
        )
        assert ev_a2["recorded_publication"]["current"] is True
        assert len(ev_a2["repositories"]) == 1
        assert ev_a2["repositories"][0]["current"] is False
        assert (
            ev_a2["repositories"][0]["unavailable_reason"]
            == "unverified_repository_facts"
        )
        assert (
            ev_a2["repository_status"]["declaration_history"][0][
                "declaration_provenance"
            ]
            == "verified_exact"
        )

        decl_a, assoc_a = _binding_ids(c, "2612.99601", "demo/project")
        new_repo = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok(
                    "Demo/Project",
                    stargazers_count=12,
                    pushed_at="2026-12-15T09:30:00Z",
                ),
                "Demo/Project",
            ),
            now_ms=210,
            fetch_token=allocate_fetch_token(c, 209),
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert new_repo.accepted is True
        ev_a3 = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=211, policy=policy
        )
        repo_a3 = ev_a3["repositories"][0]
        assert repo_a3["current"] is True and repo_a3["stars"] == 12
        assert repo_a3["pushed_at"] == "2026-12-15T09:30:00Z"
        assert [
            entry["fact_provenance"] for entry in repo_a3["history"]
        ] == ["verified_exact", "legacy_unverified"]
        assert [entry["pushed_at"] for entry in repo_a3["history"]] == [
            "2026-12-15T09:30:00Z",
            None,
        ]

        # Valid migrated facts become current after the verified metadata refresh.
        refresh_b = _record_meta(
            c,
            arxiv_id="2612.99602",
            version=1,
            now_ms=220,
            comments="Accepted at MLSys 2026. Code: https://github.com/Valid/Repo",
        )
        assert refresh_b.accepted is True
        ev_b2 = project_paper_evidence(
            c, arxiv_id="2612.99602", version=1, now_ms=221, policy=policy
        )
        assert ev_b2["repositories"][0]["current"] is True
        assert ev_b2["repositories"][0]["stars"] == 9
        assert ev_b2["repositories"][0]["pushed_at"] == "2026-12-01T12:00:00Z"
        assert ev_b2["repositories"][0]["declaration_provenance"] == "verified_exact"
        assert ev_b2["repository_status"]["declaration_history"][0][
            "declaration_provenance"
        ] == "verified_exact"
    finally:
        ref.close()
        c.close()

    rep_rerun = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep_rerun.actions.values())


def test_populated_schema_v4_upgrade_rejects_cross_separator_timestamp_and_promotes_refresh(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    _downgrade_to_v4_schema(db_path)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=ON")
        _raw_seed_paper_version(raw, "2612.99603", NOW)
        raw.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 20, 10, ?)""",
            (NOW,),
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision,
                   identity_provenance
               ) VALUES ('2612.99603', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/X/Y',
                         NULL, NULL, 100, 'arxiv', 'arxiv_metadata_v1', 1, 1,
                         'verified_exact')"""
        )
        obs_id = int(
            raw.execute(
                "SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0]
        )
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99603', 1, 'x/y',
                         'https://github.com/X/Y', 100)""",
            (obs_id,),
        )
        raw.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision,
                   ended_at, ended_observation_id, ended_revision
               ) VALUES ('2612.99603', 1, 'x/y', 'https://github.com/X/Y',
                         100, ?, 1, NULL, NULL, NULL)""",
            (obs_id,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('x/y', 'https://github.com/X/Y',
                         0, 4, 1, '2026-12-01X12:00:00Z', 110,
                         'github', 'github_repo_v1', 2, 2)"""
        )
        raw.commit()
    finally:
        raw.close()

    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_repository_observations"] == "ALTER"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute(
            """SELECT identity_provenance FROM quality_arxiv_metadata_observations"""
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_declarations"""
        ).fetchone()[0] == "legacy_unverified"
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_associations"""
        ).fetchone()[0] == "legacy_unverified"
        migrated_fact = c.execute(
            """SELECT fact_provenance, pushed_at FROM quality_repository_observations"""
        ).fetchone()
        assert migrated_fact["fact_provenance"] == "legacy_unverified"
        assert migrated_fact["pushed_at"] is None

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.99603", version=1, now_ms=150, policy=policy
        )
        assert ev["recorded_publication"]["current"] is True
        assert ev["recorded_publication"]["identity_provenance"] == "verified_exact"
        assert ev["repositories"] == []
        assert (
            ev["repository_status"]["unavailable_reason"]
            == "unverified_declaration_provenance"
        )
        assert (
            ev["repository_status"]["declaration_history"][0]["observations"][0][
                "pushed_at"
            ]
            is None
        )

        refresh = _record_meta(
            c,
            arxiv_id="2612.99603",
            version=1,
            now_ms=200,
            comments="Accepted at MLSys 2026. Code: https://github.com/X/Y",
        )
        assert refresh.accepted is True
        ev2 = project_paper_evidence(
            c, arxiv_id="2612.99603", version=1, now_ms=201, policy=policy
        )
        assert ev2["repositories"][0]["current"] is False
        assert (
            ev2["repositories"][0]["unavailable_reason"]
            == "unverified_repository_facts"
        )

        # Fresh classification and storage reject the old fromisoformat-only separator.
        bad = classify_github_repository_response(
            _gh_ok("X/Y", pushed_at="2026-12-01X12:00:00Z"), "X/Y"
        )
        assert bad.outcome == "malformed"
        assert bad.reason == "invalid_pushed_at"
        decl_id, assoc_id = _binding_ids(c, "2612.99603", "x/y")
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="X/Y",
                now_ms=210,
                pushed_at="2026-12-01X12:00:00Z",
                declaration_id=decl_id,
                association_id=assoc_id,
            )

        restored = commit_repository_outcome(
            c,
            repo_key="X/Y",
            outcome=classify_github_repository_response(
                _gh_ok("X/Y", stargazers_count=6), "X/Y"
            ),
            now_ms=220,
            fetch_token=allocate_fetch_token(c, 219),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert restored.accepted is True
        ev3 = project_paper_evidence(
            c, arxiv_id="2612.99603", version=1, now_ms=221, policy=policy
        )
        assert ev3["repositories"][0]["current"] is True
        assert ev3["repositories"][0]["stars"] == 6
        assert ev3["repositories"][0]["pushed_at"] == "2026-12-01T12:00:00Z"

        # Fresh v5 writes record explicit verified provenance on each layer.
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_declarations
               WHERE observation_id=(
                   SELECT MAX(observation_id) FROM quality_repository_declarations
               )"""
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_associations
               WHERE association_id=?""",
            (assoc_id,),
        ).fetchone()[0] == "verified_exact"
        fact_rows = c.execute(
            """SELECT fact_provenance, pushed_at FROM quality_repository_observations
               ORDER BY observation_id"""
        ).fetchall()
        assert [row["fact_provenance"] for row in fact_rows] == [
            "legacy_unverified",
            "verified_exact",
        ]
    finally:
        ref.close()
        c.close()

    rep_rerun = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep_rerun.actions.values())


def test_missing_binding_and_cross_target_dispatch_rejected_before_mutation(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
            auth_pause_ms=60_000,
        )
        for pid in ("2612.97101", "2612.97102", "2612.97103", "2612.97104"):
            _seed_paper(c, pid)
        _record_meta(
            c,
            arxiv_id="2612.97101",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        _record_meta(
            c,
            arxiv_id="2612.97102",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Other/Project",
        )
        _record_meta(
            c,
            arxiv_id="2612.97103",
            version=1,
            now_ms=NOW + 3,
            comments="Code: https://github.com/Shared/Project",
        )
        _record_meta(
            c,
            arxiv_id="2612.97104",
            version=1,
            now_ms=NOW + 4,
            comments="Code: https://github.com/Shared/Project",
        )
        old_c_decl, old_c_assoc = _binding_ids(c, "2612.97103", "shared/project")
        _record_meta(
            c,
            arxiv_id="2612.97103",
            version=1,
            now_ms=NOW + 5,
            comments="No link now",
        )
        decl_a, assoc_a = _binding_ids(c, "2612.97101", "demo/project")
        decl_b, assoc_b = _binding_ids(c, "2612.97102", "other/project")

        pub0 = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        rev0 = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0]

        # Both lower-level writers and target-scoped dispatch reject missing bindings.
        missing_obs = record_repository_observation(
            c, repo_key="Demo/Project", now_ms=NOW + 10, stars=1
        )
        assert missing_obs.outcome == "declaration_missing"
        assert missing_obs.subject_missing is True
        assert missing_obs.details["reason"] == "binding_required"
        missing_attempt = record_repository_attempt(
            c,
            repo_key="Demo/Project",
            outcome="malformed",
            now_ms=NOW + 11,
        )
        assert missing_attempt.outcome == "declaration_missing"
        assert missing_attempt.subject_missing is True
        missing_commit = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok("Demo/Project", stargazers_count=2**63), "Demo/Project"
            ),
            now_ms=NOW + 12,
            policy=policy,
        )
        assert missing_commit.outcome == "declaration_missing"
        assert missing_commit.subject_missing is True
        missing_success = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok("Demo/Project"), "Demo/Project"
            ),
            now_ms=NOW + 13,
            policy=policy,
        )
        assert missing_success.outcome == "declaration_missing"
        assert missing_success.subject_missing is True
        assert get_provider_state(c, GITHUB_SOURCE) is None
        assert list_repository_observations(c, "demo/project") == []
        assert get_repository_attempt(c, "demo/project") is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub0
        assert c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0] == rev0

        # A closed association is rejected even when another paper keeps the repo open.
        closed_outcome = classify_github_repository_response(
            ProviderResponse(status=451, body={"message": "legal"}),
            "Shared/Project",
        )
        closed_result = commit_repository_outcome(
            c,
            repo_key="Shared/Project",
            outcome=closed_outcome,
            now_ms=NOW + 14,
            fetch_token=allocate_fetch_token(c, NOW + 14),
            declaration_id=old_c_decl,
            association_id=old_c_assoc,
            policy=policy,
        )
        assert closed_result.outcome == "declaration_missing"
        assert closed_result.subject_missing is True
        unbound_result = commit_repository_outcome(
            c,
            repo_key="Shared/Project",
            outcome=closed_outcome,
            now_ms=NOW + 15,
            fetch_token=allocate_fetch_token(c, NOW + 15),
            policy=policy,
        )
        assert unbound_result.outcome == "declaration_missing"
        assert unbound_result.details["reason"] == "binding_required"
        assert get_repository_attempt(c, "shared/project") is None
        assert list_repository_observations(c, "shared/project") == []

        # A response for Demo/Project that returns Other/Project is bound to Demo/Project
        # as the request target; dispatch to Other/Project is rejected untouched.
        mismatch = classify_github_repository_response(
            _gh_ok("Other/Project"), "Demo/Project"
        )
        assert mismatch.outcome == "identity_mismatch"
        assert mismatch.requested_repo == "demo/project"
        assert mismatch.canonical_repo == "other/project"
        assert mismatch.returned_repo == "other/project"
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        wrong_target = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=mismatch,
            now_ms=NOW + 20,
            fetch_token=allocate_fetch_token(c, NOW + 20),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert wrong_target.accepted is False
        assert wrong_target.outcome == "identity_mismatch"
        assert wrong_target.details["reason"] == "outcome_request_mismatch"
        assert get_repository_attempt(c, "other/project") is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='other/project'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        own_target = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=mismatch,
            now_ms=NOW + 21,
            fetch_token=allocate_fetch_token(c, NOW + 21),
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert own_target.accepted is True
        assert own_target.outcome == "identity_mismatch"
        assert get_repository_attempt(c, "demo/project").last_outcome == "identity_mismatch"
        assert get_repository_attempt(c, "other/project") is None

        # Malformed and definitive outcomes are target-scoped too and do not cross targets.
        provider_before = get_provider_state(c, GITHUB_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        malformed_demo = classify_github_repository_response(
            _gh_ok("Demo/Project", pushed_at="yesterday"), "Demo/Project"
        )
        assert malformed_demo.outcome == "malformed"
        wrong_malformed = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=malformed_demo,
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 30),
            declaration_id=decl_b,
            policy=policy,
        )
        assert wrong_malformed.outcome == "identity_mismatch"
        assert get_provider_state(c, GITHUB_SOURCE) == provider_before
        def_demo = classify_github_repository_response(
            ProviderResponse(status=404, body={"message": "missing"}),
            "Demo/Project",
        )
        wrong_definitive = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=def_demo,
            now_ms=NOW + 31,
            fetch_token=allocate_fetch_token(c, NOW + 31),
            declaration_id=decl_b,
            policy=policy,
        )
        assert wrong_definitive.outcome == "identity_mismatch"
        assert get_repository_attempt(c, "other/project") is None
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        # Provider-wide failures remain target-lifetime independent: they update provider
        # state and wait without mutating a mismatched target attempt.
        transient_outcome = classify_github_repository_response(
            ProviderResponse(status=503, headers={"Retry-After": "5"}),
            "Demo/Project",
        )
        cross_transient = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=transient_outcome,
            now_ms=NOW + 40,
            fetch_token=allocate_fetch_token(c, NOW + 40),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert cross_transient.accepted is False
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 40 + 5_000
        assert get_repository_attempt(c, "other/project") is None
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        auth_outcome = classify_github_repository_response(
            ProviderResponse(status=401, body={"message": "Bad credentials"}),
            "Demo/Project",
        )
        cross_auth = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=auth_outcome,
            now_ms=NOW + 41,
            fetch_token=allocate_fetch_token(c, NOW + 41),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert cross_auth.accepted is False
        assert get_provider_state(c, GITHUB_SOURCE).last_outcome == "authorization_failure"
        assert get_repository_attempt(c, "other/project") is None

        # Citation target-scoped outcomes require an exact request identity first.
        not_indexed_a = classify_semantic_scholar_response(
            ProviderResponse(status=404, body={"error": "missing"}),
            "2612.97101",
        )
        assert not_indexed_a.requested_arxiv_id == "2612.97101"
        ss_before = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        cross_404 = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=not_indexed_a,
            now_ms=NOW + 50,
            fetch_token=allocate_fetch_token(c, NOW + 50),
            policy=policy,
        )
        assert cross_404.outcome == "identity_mismatch"
        assert cross_404.details["reason"] == "outcome_request_mismatch"
        assert get_citation_attempt(c, "2612.97102") is None
        assert list_citation_observations(c, "2612.97102") == []
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) == ss_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        own_404 = commit_citation_outcome(
            c,
            arxiv_id="2612.97101",
            outcome=not_indexed_a,
            now_ms=NOW + 51,
            fetch_token=allocate_fetch_token(c, NOW + 51),
            policy=policy,
        )
        assert own_404.accepted is True
        assert get_citation_attempt(c, "2612.97101").last_outcome == "not_indexed"
        assert get_citation_attempt(c, "2612.97102") is None

        conflicting_a = classify_semantic_scholar_response(
            _ss_ok("2612.97102", 4), "2612.97101"
        )
        assert conflicting_a.outcome == "conflicting_id"
        cross_conflict = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=conflicting_a,
            now_ms=NOW + 52,
            fetch_token=allocate_fetch_token(c, NOW + 52),
            policy=policy,
        )
        assert cross_conflict.outcome == "identity_mismatch"
        assert get_citation_attempt(c, "2612.97102") is None
        own_conflict = commit_citation_outcome(
            c,
            arxiv_id="2612.97101",
            outcome=conflicting_a,
            now_ms=NOW + 53,
            fetch_token=allocate_fetch_token(c, NOW + 53),
            policy=policy,
        )
        assert own_conflict.accepted is True
        assert get_citation_attempt(c, "2612.97101").last_outcome == "conflicting_id"
        assert get_citation_attempt(c, "2612.97102") is None

        missing_id_a = classify_semantic_scholar_response(
            ProviderResponse(
                status=200, body={"externalIds": {}, "citationCount": 4}
            ),
            "2612.97101",
        )
        assert missing_id_a.outcome == "missing_returned_id"
        no_count_a = classify_semantic_scholar_response(
            ProviderResponse(
                status=200, body={"externalIds": {"ArXiv": "2612.97101"}}
            ),
            "2612.97101",
        )
        assert no_count_a.outcome == "matched_without_count"
        for outcome in (missing_id_a, no_count_a):
            rejected = commit_citation_outcome(
                c,
                arxiv_id="2612.97102",
                outcome=outcome,
                now_ms=NOW + 54,
                fetch_token=allocate_fetch_token(c, NOW + 54),
                policy=policy,
            )
            assert rejected.outcome == "identity_mismatch"
            assert get_citation_attempt(c, "2612.97102") is None

        accepted_a = classify_semantic_scholar_response(
            _ss_ok("2612.97101", 5), "2612.97101"
        )
        cross_accept = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=accepted_a,
            now_ms=NOW + 55,
            fetch_token=allocate_fetch_token(c, NOW + 55),
            policy=policy,
        )
        assert cross_accept.outcome == "identity_mismatch"
        assert list_citation_observations(c, "2612.97102") == []
        assert get_citation_attempt(c, "2612.97102") is None
        own_accept = commit_citation_outcome(
            c,
            arxiv_id="2612.97101",
            outcome=accepted_a,
            now_ms=NOW + 56,
            fetch_token=allocate_fetch_token(c, NOW + 56),
            policy=policy,
        )
        assert own_accept.accepted is True
        assert list_citation_observations(c, "2612.97101")[0].citation_count == 5

        malformed_a = classify_semantic_scholar_response(
            _ss_ok("2612.97101", 2**63), "2612.97101"
        )
        assert malformed_a.outcome == "malformed"
        ss_before = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        cross_malformed = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=malformed_a,
            now_ms=NOW + 57,
            fetch_token=allocate_fetch_token(c, NOW + 57),
            policy=policy,
        )
        assert cross_malformed.outcome == "identity_mismatch"
        assert get_citation_attempt(c, "2612.97102") is None
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) == ss_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        # Outcomes without request identity are rejected for target-scoped writes.
        missing_req_citation = SourceOutcome(
            outcome="not_indexed", reason="not_indexed", no_record=True
        )
        rejected_missing_req = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=missing_req_citation,
            now_ms=NOW + 58,
            fetch_token=53,
            policy=policy,
        )
        assert rejected_missing_req.outcome == "identity_mismatch"
        assert rejected_missing_req.details["reason"] == "missing_request_identity"
        assert get_citation_attempt(c, "2612.97102") is None
        demo_attempt_before = get_repository_attempt(c, "demo/project")
        provider_before = get_provider_state(c, GITHUB_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        missing_req_repo = SourceOutcome(
            outcome="inaccessible",
            reason="private_or_missing",
            definitive_inaccessible=True,
            canonical_repo="other/project",
        )
        rejected_repo_req = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=missing_req_repo,
            now_ms=NOW + 59,
            fetch_token=54,
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert rejected_repo_req.outcome == "identity_mismatch"
        assert rejected_repo_req.details["reason"] == "missing_request_identity"
        assert get_repository_attempt(c, "demo/project") == demo_attempt_before
        assert get_provider_state(c, GITHUB_SOURCE) == provider_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
    finally:
        c.close()


def test_github_fetch_token_conflicts_in_both_orders_and_new_success(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=3_000,
        )
        for pid in ("2612.97201", "2612.97202"):
            _seed_paper(c, pid)
        _record_meta(
            c,
            arxiv_id="2612.97201",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Conflict/One",
        )
        _record_meta(
            c,
            arxiv_id="2612.97202",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Conflict/Two",
        )
        decl_one, assoc_one = _binding_ids(c, "2612.97201", "conflict/one")
        decl_two, assoc_two = _binding_ids(c, "2612.97202", "conflict/two")

        # Definitive first, then conflicting public success with the same token.
        token_one = allocate_fetch_token(c, NOW + 10)
        definitive = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Conflict/One",
            ),
            now_ms=NOW + 11,
            fetch_token=token_one,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert definitive.accepted is True
        attempt_before = get_repository_attempt(c, "conflict/one")
        event_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/one'"
        ).fetchone()[0]
        link_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_one,),
        ).fetchone()[0]
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        conflicting_success = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
            ),
            now_ms=NOW + 12,
            fetch_token=token_one,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert conflicting_success.accepted is False
        assert conflicting_success.outcome == "conflicting_replay"
        assert list_repository_observations(c, "conflict/one") == []
        assert get_repository_attempt(c, "conflict/one") == attempt_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/one'"
        ).fetchone()[0] == event_count_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_one,),
        ).fetchone()[0] == link_count_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        ev = project_paper_evidence(
            c, arxiv_id="2612.97201", version=1, now_ms=NOW + 13, policy=policy
        )
        assert ev["repositories"][0]["state"] == "inaccessible"

        identical_failure = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Conflict/One",
            ),
            now_ms=NOW + 14,
            fetch_token=token_one,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert identical_failure.accepted is False
        assert identical_failure.duplicate is True
        assert get_repository_attempt(c, "conflict/one") == attempt_before
        assert list_repository_observations(c, "conflict/one") == []

        # A new token restores current eligibility.
        token_restore = allocate_fetch_token(c, NOW + 15)
        restored = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
            ),
            now_ms=NOW + 16,
            fetch_token=token_restore,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert restored.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.97201", version=1, now_ms=NOW + 17, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 7
        assert get_repository_attempt(c, "conflict/one").definitive_outcome is None

        # Success first, then conflicting definitive with the same token.
        token_two = allocate_fetch_token(c, NOW + 20)
        success = commit_repository_outcome(
            c,
            repo_key="Conflict/Two",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/Two", stargazers_count=9), "Conflict/Two"
            ),
            now_ms=NOW + 21,
            fetch_token=token_two,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert success.accepted is True
        observations_before = list_repository_observations(c, "conflict/two")
        attempt_before = get_repository_attempt(c, "conflict/two")
        event_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/two'"
        ).fetchone()[0]
        link_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_two,),
        ).fetchone()[0]
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        conflicting_definitive = commit_repository_outcome(
            c,
            repo_key="Conflict/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Conflict/Two",
            ),
            now_ms=NOW + 22,
            fetch_token=token_two,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert conflicting_definitive.accepted is False
        assert conflicting_definitive.outcome == "conflicting_replay"
        assert list_repository_observations(c, "conflict/two") == observations_before
        assert get_repository_attempt(c, "conflict/two") == attempt_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/two'"
        ).fetchone()[0] == event_count_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_two,),
        ).fetchone()[0] == link_count_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        ev = project_paper_evidence(
            c, arxiv_id="2612.97202", version=1, now_ms=NOW + 23, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 9

        # Lower-level writers also reject conflicts under both orders and tokens.
        same_token_changed = record_repository_observation(
            c,
            repo_key="Conflict/Two",
            now_ms=NOW + 24,
            stars=99,
            fetch_token=token_two,
            declaration_id=decl_two,
        )
        assert same_token_changed.accepted is False
        assert same_token_changed.outcome == "conflicting_replay"
        assert list_repository_observations(c, "conflict/two") == observations_before
        same_token_attempt = record_repository_attempt(
            c,
            repo_key="Conflict/Two",
            outcome="malformed",
            now_ms=NOW + 25,
            fetch_token=token_two,
            declaration_id=decl_two,
        )
        assert same_token_attempt.outcome == "conflicting_replay"
        assert get_repository_attempt(c, "conflict/two") == attempt_before
        identical_success = commit_repository_outcome(
            c,
            repo_key="Conflict/Two",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/Two", stargazers_count=9), "Conflict/Two"
            ),
            now_ms=NOW + 26,
            fetch_token=token_two,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert identical_success.duplicate is True
        assert identical_success.accepted is False
        assert list_repository_observations(c, "conflict/two") == observations_before
    finally:
        c.close()


def test_repository_association_history_and_effective_definitive_state(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        for pid in ("2612.97301", "2612.97302", "2612.97303"):
            _seed_paper(c, pid)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        _record_meta(
            c,
            arxiv_id="2612.97301",
            version=1,
            now_ms=100,
            comments="Code: https://github.com/Shared/History",
        )
        _record_meta(
            c,
            arxiv_id="2612.97302",
            version=1,
            now_ms=101,
            comments="Code: https://github.com/Shared/History",
        )
        decl_a, assoc_a = _binding_ids(c, "2612.97301", "shared/history")
        decl_b, assoc_b = _binding_ids(c, "2612.97302", "shared/history")
        first = commit_repository_outcome(
            c,
            repo_key="Shared/History",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/History", stargazers_count=1), "Shared/History"
            ),
            now_ms=105,
            fetch_token=allocate_fetch_token(c, 104),
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert first.accepted is True
        _record_meta(
            c,
            arxiv_id="2612.97301",
            version=1,
            now_ms=110,
            comments="Removed link",
        )
        second = commit_repository_outcome(
            c,
            repo_key="Shared/History",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/History", stargazers_count=2), "Shared/History"
            ),
            now_ms=120,
            fetch_token=allocate_fetch_token(c, 119),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert second.accepted is True
        _record_meta(
            c,
            arxiv_id="2612.97301",
            version=1,
            now_ms=130,
            comments="Code: https://github.com/Shared/History",
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.97301", version=1, now_ms=131, policy=policy
        )
        assert ev_a["repositories"][0]["current"] is True
        assert ev_a["repositories"][0]["stars"] == 2
        assert ev_a["repositories"][0]["facts_scope"] == "repository"
        assert [entry["stars"] for entry in ev_a["repositories"][0]["history"]] == [2]
        assert all(
            entry["facts_scope"] == "repository"
            for entry in ev_a["repositories"][0]["history"]
        )
        history_a = ev_a["repository_status"]["declaration_history"]
        assert len(history_a) == 2
        assert [entry["stars"] for entry in history_a[0]["observations"]] == [1]
        assert [entry["stars"] for entry in history_a[1]["observations"]] == [2]
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.97302", version=1, now_ms=131, policy=policy
        )
        assert [entry["stars"] for entry in ev_b["repositories"][0]["history"]] == [
            2,
            1,
        ]
        assert ev_b["repositories"][0]["current"] is True

        # Effective definitive state clears after a higher-token success even when a later
        # transient attempt arrives; past definitive outcomes remain in history.
        _record_meta(
            c,
            arxiv_id="2612.97303",
            version=1,
            now_ms=200,
            comments="Code: https://github.com/Recover/Repo",
        )
        decl_c, assoc_c = _binding_ids(c, "2612.97303", "recover/repo")
        low = allocate_fetch_token(c, 210)
        high = allocate_fetch_token(c, 211)
        assert low < high
        definitive = commit_repository_outcome(
            c,
            repo_key="Recover/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=404, body={"message": "gone"}),
                "Recover/Repo",
            ),
            now_ms=212,
            fetch_token=low,
            declaration_id=decl_c,
            association_id=assoc_c,
            policy=policy,
        )
        assert definitive.accepted is True
        ev_c1 = project_paper_evidence(
            c, arxiv_id="2612.97303", version=1, now_ms=213, policy=policy
        )
        assert ev_c1["repositories"][0]["state"] == "inaccessible"
        entry_c1 = ev_c1["repository_status"]["declaration_history"][0]
        assert entry_c1["definitive"]["outcome"] == "inaccessible"
        assert len(entry_c1["definitive_history"]) == 1

        recovered = commit_repository_outcome(
            c,
            repo_key="Recover/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Recover/Repo", stargazers_count=5), "Recover/Repo"
            ),
            now_ms=214,
            fetch_token=high,
            declaration_id=decl_c,
            association_id=assoc_c,
            policy=policy,
        )
        assert recovered.accepted is True
        ev_c2 = project_paper_evidence(
            c, arxiv_id="2612.97303", version=1, now_ms=215, policy=policy
        )
        assert ev_c2["repositories"][0]["current"] is True
        assert ev_c2["repositories"][0]["stars"] == 5
        entry_c2 = ev_c2["repository_status"]["declaration_history"][0]
        assert entry_c2["definitive"] is None
        assert len(entry_c2["definitive_history"]) == 1
        assert entry_c2["definitive_history"][0]["outcome"] == "inaccessible"
        assert entry_c2["definitive_history"][0]["reason"] == "private_or_missing"

        late_timeout = commit_repository_outcome(
            c,
            repo_key="Recover/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"),
                "Recover/Repo",
            ),
            now_ms=216,
            fetch_token=allocate_fetch_token(c, 215),
            declaration_id=decl_c,
            association_id=assoc_c,
            policy=policy,
        )
        assert late_timeout.accepted is True
        ev_c3 = project_paper_evidence(
            c, arxiv_id="2612.97303", version=1, now_ms=217, policy=policy
        )
        assert ev_c3["repositories"][0]["current"] is True
        assert ev_c3["repositories"][0]["stars"] == 5
        assert ev_c3["repositories"][0]["latest_attempt"]["outcome"] == "timeout"
        assert ev_c3["repositories"][0]["definitive"] is None
        entry_c3 = ev_c3["repository_status"]["declaration_history"][0]
        assert entry_c3["latest_attempt"]["outcome"] == "timeout"
        assert entry_c3["definitive"] is None
        assert len(entry_c3["definitive_history"]) == 1
        assert {event["outcome"] for event in entry_c3["outcomes"]} == {
            "inaccessible",
            "accessible",
            "timeout",
        }
    finally:
        c.close()


def test_semantic_scholar_403_invalid_key_quota_text_is_authorization_failure(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.97401")
        _seed_paper(c, "2612.97402")
        policy = FreshnessPolicy(auth_pause_ms=60_000, rate_limit_pause_ms=1_000)
        auth = classify_semantic_scholar_response(
            ProviderResponse(
                status=403,
                headers={
                    "Retry-After": "10",
                    "X-RateLimit-Remaining": "0",
                },
                body={"error": "Invalid API key. Quota information is unavailable."},
            ),
            "2612.97401",
            now_ms=NOW,
        )
        assert auth.outcome == "authorization_failure"
        assert auth.authorization_failure is True
        assert auth.rate_limited is False
        assert auth.retry_after_ms == 10_000
        auth_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.97401",
            outcome=auth,
            now_ms=NOW + 5,
            fetch_token=allocate_fetch_token(c, NOW + 4),
            policy=policy,
        )
        assert auth_commit.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None
        assert state.health == "paused"
        assert state.last_outcome == "authorization_failure"
        assert state.last_error_class == "authorization_failure"
        assert state.paused_until == NOW + 5 + 10_000
        assert state.retry_at == NOW + 5 + 10_000
        assert get_citation_attempt(c, "2612.97401") is None
        assert list_citation_observations(c, "2612.97401") == []

        quota = classify_semantic_scholar_response(
            ProviderResponse(
                status=403,
                headers={"Retry-After": "10"},
                body={"error": "Quota exceeded for this API key."},
            ),
            "2612.97402",
            now_ms=NOW + 20,
        )
        assert quota.outcome == "rate_limited"
        assert quota.rate_limited is True
        assert quota.authorization_failure is False
        assert quota.retry_after_ms == 10_000
        quota_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.97402",
            outcome=quota,
            now_ms=NOW + 21,
            fetch_token=allocate_fetch_token(c, NOW + 20),
            policy=policy,
        )
        assert quota_commit.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.health == "paused"
        assert state.last_outcome == "rate_limited"
        assert state.paused_until == NOW + 21 + 10_000
        assert get_citation_attempt(c, "2612.97401") is None
        assert get_citation_attempt(c, "2612.97402") is None
        assert list_citation_observations(c, "2612.97401") == []
        assert list_citation_observations(c, "2612.97402") == []
    finally:
        c.close()


def test_deeply_nested_json_classifies_malformed_and_other_sources_commit(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            citation_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.97501")
        _record_meta(
            c,
            arxiv_id="2612.97501",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Deep/Repo",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.97501", "deep/repo")
        initial_citation = commit_citation_outcome(
            c,
            arxiv_id="2612.97501",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.97501", 3), "2612.97501"
            ),
            now_ms=NOW + 2,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            policy=policy,
        )
        assert initial_citation.accepted is True

        nested_array = "[" * 10_000 + "]" * 10_000
        deep_ss_text = (
            '{"externalIds":{"ArXiv":"2612.97501"},"citationCount":9,"x":'
            + nested_array
            + "}"
        )
        deep_ss = classify_semantic_scholar_response(
            ProviderResponse(status=200, text=deep_ss_text), "2612.97501"
        )
        assert deep_ss.outcome == "malformed"
        assert deep_ss.reason == "invalid_json"
        assert deep_ss.accepted is False
        deep_ss_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.97501",
            outcome=deep_ss,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        assert deep_ss_commit.accepted is True
        assert [o.citation_count for o in list_citation_observations(c, "2612.97501")] == [3]
        assert get_citation_attempt(c, "2612.97501").last_outcome == "malformed"

        deep_ss_body: dict[str, Any] = {
            "externalIds": {"ArXiv": "2612.97501"},
            "citationCount": 9,
            "extra": [],
        }
        current = deep_ss_body["extra"]
        for _ in range(5_000):
            nxt: list[Any] = []
            current.append(nxt)
            current = nxt
        deep_ss_dict = classify_semantic_scholar_response(
            ProviderResponse(status=200, body=deep_ss_body), "2612.97501"
        )
        assert deep_ss_dict.outcome == "malformed"
        assert deep_ss_dict.reason == "invalid_json"

        repo_ok = commit_repository_outcome(
            c,
            repo_key="Deep/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Deep/Repo", stargazers_count=8), "Deep/Repo"
            ),
            now_ms=NOW + 20,
            fetch_token=allocate_fetch_token(c, NOW + 19),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert repo_ok.accepted is True
        repo_observations_before = list_repository_observations(c, "deep/repo")
        assert len(repo_observations_before) == 1

        deep_gh_text = (
            '{"full_name":"Deep/Repo","private":false,"archived":false,"x":'
            + nested_array
            + "}"
        )
        deep_gh = classify_github_repository_response(
            ProviderResponse(status=200, text=deep_gh_text), "Deep/Repo"
        )
        assert deep_gh.outcome == "malformed"
        assert deep_gh.reason == "invalid_json"
        assert deep_gh.accepted is False
        deep_gh_commit = commit_repository_outcome(
            c,
            repo_key="Deep/Repo",
            outcome=deep_gh,
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 29),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert deep_gh_commit.accepted is True
        assert list_repository_observations(c, "deep/repo") == repo_observations_before
        assert get_repository_attempt(c, "deep/repo").last_outcome == "malformed"

        deep_gh_body: dict[str, Any] = {
            "full_name": "Deep/Repo",
            "private": False,
            "archived": False,
            "extra": [],
        }
        current = deep_gh_body["extra"]
        for _ in range(5_000):
            nxt: list[Any] = []
            current.append(nxt)
            current = nxt
        deep_gh_dict = classify_github_repository_response(
            ProviderResponse(status=200, body=deep_gh_body), "Deep/Repo"
        )
        assert deep_gh_dict.outcome == "malformed"
        assert deep_gh_dict.reason == "invalid_json"

        # Existing evidence is intact and a valid write from another source still commits.
        ev_before = project_paper_evidence(
            c, arxiv_id="2612.97501", version=1, now_ms=NOW + 31, policy=policy
        )
        assert ev_before["citation_count"]["current"] is True
        assert ev_before["citation_count"]["count"] == 3
        assert ev_before["repositories"][0]["current"] is True
        assert ev_before["repositories"][0]["stars"] == 8

        citation_ok = commit_citation_outcome(
            c,
            arxiv_id="2612.97501",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.97501", 4), "2612.97501"
            ),
            now_ms=NOW + 40,
            fetch_token=allocate_fetch_token(c, NOW + 39),
            policy=policy,
        )
        assert citation_ok.accepted is True
        ev_after = project_paper_evidence(
            c, arxiv_id="2612.97501", version=1, now_ms=NOW + 41, policy=policy
        )
        assert ev_after["citation_count"]["current"] is True
        assert ev_after["citation_count"]["count"] == 4
        assert ev_after["repositories"][0]["current"] is True
        assert ev_after["repositories"][0]["stars"] == 8
    finally:
        c.close()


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


def test_schema_v5_released_v1_upgrade_and_fail_closed_markers(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    # Fresh creation remains canonical v5.
    fresh_store = tmp_path / "fresh_v5"
    initialize_database(db_path=fresh_store / "store.sqlite3", store_dir=fresh_store)
    fresh = conn(db_path=fresh_store / "store.sqlite3", store_dir=fresh_store)
    ref = _build_reference_db()
    try:
        assert (
            fresh.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0]
            == TARGET_SCHEMA_VERSION
            == "5"
        )
        assert _validate_target_schema(fresh, ref) == []
    finally:
        ref.close()
        fresh.close()

    # Positive released-v1 fixture is built from the released 23d8bcf DDL, not by
    # downgrading a v5 database, and preserves seeded released data through upgrade.
    v1_store = tmp_path / "released_v1"
    v1_db = _create_released_v1_store(v1_store, tmp_path, marker="1", seed=True)
    report = initialize_database(db_path=v1_db, store_dir=v1_store)
    assert report.actions["quality_state"] == "CREATE"
    assert report.actions["quality_repository_associations"] == "CREATE"
    c = conn(db_path=v1_db, store_dir=v1_store)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert (
            c.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0]
            == "5"
        )
        assert tuple(
            c.execute(
                """SELECT arxiv_id, paper_date, latest_version FROM papers
                   WHERE arxiv_id='2612.90111'"""
            ).fetchone()
        ) == ("2612.90111", "2026-12-10", 1)
        assert tuple(
            c.execute(
                """SELECT title, summary, content_source FROM paper_versions
                   WHERE arxiv_id='2612.90111' AND version=1"""
            ).fetchone()
        ) == ("Released title", "Released summary", "arxiv_api")
        assert tuple(
            c.execute(
                """SELECT decision, relevance, payload_json FROM analysis_results
                   WHERE arxiv_id='2612.90111' AND version=1"""
            ).fetchone()
        ) == ("INCLUDE", 4, '{"summary":"kept"}')
        assert tuple(
            c.execute(
                "SELECT paper_date, updated_at FROM publisher_dirty_dates"
            ).fetchone()
        ) == ("2026-12-10", 2000)
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        ref.close()
        c.close()
    rerun = initialize_database(db_path=v1_db, store_dir=v1_store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())

    # Missing marker on a populated v5 database fails before changing bytes/mode.
    missing_store = tmp_path / "missing_marker"
    missing_db = _create_released_v1_store(missing_store, tmp_path, marker="1", seed=True)
    initialize_database(db_path=missing_db, store_dir=missing_store)
    raw = sqlite3.connect(str(missing_db))
    try:
        raw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw.execute("PRAGMA journal_mode=DELETE")
        raw.execute("DELETE FROM schema_meta WHERE key='target_schema_version'")
        raw.commit()
    finally:
        raw.close()
    before = _db_state(missing_db)
    with pytest.raises(MigrationError, match="Missing schema version marker"):
        initialize_database(db_path=missing_db, store_dir=missing_store)
    assert _db_state(missing_db) == before

    # Missing schema_meta table on a database with quality tables fails closed.
    no_meta_store = tmp_path / "missing_schema_meta"
    no_meta_db = no_meta_store / "store.sqlite3"
    initialize_database(db_path=no_meta_db, store_dir=no_meta_store)
    raw = sqlite3.connect(str(no_meta_db))
    try:
        raw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw.execute("PRAGMA journal_mode=DELETE")
        raw.execute("DROP TABLE schema_meta")
        raw.commit()
    finally:
        raw.close()
    before = _db_state(no_meta_db)
    with pytest.raises(MigrationError, match="Missing schema metadata"):
        initialize_database(db_path=no_meta_db, store_dir=no_meta_store)
    assert _db_state(no_meta_db) == before

    # Unsupported marker in DELETE journal mode raises without byte or WAL changes.
    unsupported_store = tmp_path / "unsupported_marker"
    unsupported_db = _create_released_v1_store(
        unsupported_store, tmp_path, marker="99", seed=True
    )
    assert _db_state(unsupported_db)[1] == "delete"
    before = _db_state(unsupported_db)
    with pytest.raises(MigrationError, match="Unsupported or corrupt schema version"):
        initialize_database(db_path=unsupported_db, store_dir=unsupported_store)
    assert _db_state(unsupported_db) == before
    assert _db_state(unsupported_db)[1] == "delete"

    # SQLite identifier matching resolves Schema_Meta case-insensitively before WAL.
    case_store = tmp_path / "case_variant_unsupported_marker"
    case_db = _create_released_v1_store(case_store, tmp_path, marker="99", seed=True)
    raw = sqlite3.connect(str(case_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO schema_meta_tmp")
        raw.execute("ALTER TABLE schema_meta_tmp RENAME TO Schema_Meta")
        raw.commit()
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "99"
    finally:
        raw.close()
    assert _db_state(case_db)[1] == "delete"
    before = _db_state(case_db)
    with pytest.raises(MigrationError, match="Unsupported or corrupt schema version"):
        initialize_database(db_path=case_db, store_dir=case_store)
    assert _db_state(case_db) == before
    assert _db_state(case_db)[1] == "delete"

    # A view at the reserved metadata name is corrupt and rejected before WAL.
    view_store = tmp_path / "view_reserved_metadata"
    view_db = _create_released_v1_store(view_store, tmp_path, marker="99", seed=True)
    raw = sqlite3.connect(str(view_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO original_schema_meta")
        raw.execute(
            "CREATE VIEW Schema_Meta AS SELECT key, value FROM original_schema_meta"
        )
        raw.commit()
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "99"
    finally:
        raw.close()
    assert _db_state(view_db)[1] == "delete"
    before = _db_state(view_db)
    with pytest.raises(MigrationError, match="reserved schema_meta name is a view"):
        initialize_database(db_path=view_db, store_dir=view_store)
    assert _db_state(view_db) == before
    assert _db_state(view_db)[1] == "delete"

    # An index occupying the reserved metadata name is corrupt and rejected before WAL.
    index_store = tmp_path / "index_reserved_metadata"
    index_db = _create_released_v1_store(index_store, tmp_path, marker="99", seed=True)
    raw = sqlite3.connect(str(index_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO original_schema_meta")
        raw.execute(
            "CREATE INDEX Schema_Meta ON original_schema_meta(value)"
        )
        raw.commit()
    finally:
        raw.close()
    assert _db_state(index_db)[1] == "delete"
    before = _db_state(index_db)
    with pytest.raises(MigrationError, match="reserved schema_meta name is a index"):
        initialize_database(db_path=index_db, store_dir=index_store)
    assert _db_state(index_db) == before
    assert _db_state(index_db)[1] == "delete"

    # A case-variant quality table is still quality evidence when the marker is missing.
    case_quality_store = tmp_path / "case_variant_quality_table"
    case_quality_db = case_quality_store / "store.sqlite3"
    initialize_database(db_path=case_quality_db, store_dir=case_quality_store)
    raw = sqlite3.connect(str(case_quality_db))
    try:
        raw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw.execute("PRAGMA journal_mode=DELETE")
        raw.execute("ALTER TABLE quality_state RENAME TO quality_state_tmp")
        raw.execute("ALTER TABLE quality_state_tmp RENAME TO Quality_State")
        raw.execute("DELETE FROM schema_meta WHERE key='target_schema_version'")
        raw.commit()
    finally:
        raw.close()
    before = _db_state(case_quality_db)
    with pytest.raises(MigrationError, match="Missing schema version marker"):
        initialize_database(db_path=case_quality_db, store_dir=case_quality_store)
    assert _db_state(case_quality_db) == before

    # A recognized marker with a case-variant metadata table still upgrades/validates.
    case_positive_store = tmp_path / "case_variant_positive"
    case_positive_db = _create_released_v1_store(
        case_positive_store, tmp_path, marker="1", seed=True
    )
    raw = sqlite3.connect(str(case_positive_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO schema_meta_tmp")
        raw.execute("ALTER TABLE schema_meta_tmp RENAME TO Schema_Meta")
        raw.commit()
    finally:
        raw.close()
    initialize_database(db_path=case_positive_db, store_dir=case_positive_store)
    c = conn(db_path=case_positive_db, store_dir=case_positive_store)
    ref = _build_reference_db()
    try:
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "5"
        assert _validate_target_schema(c, ref) == []
    finally:
        ref.close()
        c.close()

    # Duplicate markers fail closed and leave contents/mode untouched.
    duplicate_store = tmp_path / "duplicate_marker"
    duplicate_store.mkdir(parents=True)
    duplicate_store.chmod(0o700)
    duplicate_db = duplicate_store / "store.sqlite3"
    raw = sqlite3.connect(str(duplicate_db))
    try:
        raw.execute("CREATE TABLE schema_meta (key TEXT, value TEXT)")
        raw.execute(
            "INSERT INTO schema_meta VALUES ('target_schema_version','5'), "
            "('target_schema_version','4')"
        )
        raw.commit()
    finally:
        raw.close()
    duplicate_db.chmod(0o600)
    before = _db_state(duplicate_db)
    with pytest.raises(MigrationError, match="duplicate target_schema_version"):
        initialize_database(db_path=duplicate_db, store_dir=duplicate_store)
    assert _db_state(duplicate_db) == before

    # Unreadable schema_meta fails closed and leaves contents/mode untouched.
    unreadable_store = tmp_path / "unreadable_marker"
    unreadable_store.mkdir(parents=True)
    unreadable_store.chmod(0o700)
    unreadable_db = unreadable_store / "store.sqlite3"
    raw = sqlite3.connect(str(unreadable_db))
    try:
        raw.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY)")
        raw.commit()
    finally:
        raw.close()
    unreadable_db.chmod(0o600)
    before = _db_state(unreadable_db)
    with pytest.raises(MigrationError, match="Schema metadata is unreadable"):
        initialize_database(db_path=unreadable_db, store_dir=unreadable_store)
    assert _db_state(unreadable_db) == before


def test_conflicting_repository_replays_do_not_mutate_provider_target_or_publication(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
            rate_limit_pause_ms=30_000,
        )
        _seed_paper(c, "2612.90201")
        _seed_paper(c, "2612.90202")
        _record_meta(
            c,
            arxiv_id="2612.90201",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Conflict/One",
        )
        _record_meta(
            c,
            arxiv_id="2612.90202",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Pause/Repo",
        )
        decl_one, assoc_one = _binding_ids(c, "2612.90201", "conflict/one")
        decl_two, assoc_two = _binding_ids(c, "2612.90202", "pause/repo")

        # Success first, then conflicting transient/malformed/paused/success-payload replays.
        token_success = allocate_fetch_token(c, NOW + 10)
        success = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
            ),
            now_ms=NOW + 11,
            fetch_token=token_success,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert success.accepted is True
        snapshot = _quality_state_snapshot(c)
        conflicts = (
            classify_github_repository_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "Conflict/One",
            ),
            classify_github_repository_response(
                _gh_ok("Conflict/One", pushed_at="yesterday"), "Conflict/One"
            ),
            classify_github_repository_response(
                ProviderResponse(status=429, headers={"Retry-After": "30"}),
                "Conflict/One",
            ),
            classify_github_repository_response(
                ProviderResponse(status=401, body={"message": "Bad credentials"}),
                "Conflict/One",
            ),
            classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=99), "Conflict/One"
            ),
        )
        for outcome in conflicts:
            result = commit_repository_outcome(
                c,
                repo_key="Conflict/One",
                outcome=outcome,
                now_ms=NOW + 12,
                fetch_token=token_success,
                declaration_id=decl_one,
                association_id=assoc_one,
                policy=policy,
            )
            assert result.accepted is False, outcome.outcome
            assert result.outcome == "conflicting_replay", outcome.outcome
            assert _quality_state_snapshot(c) == snapshot
        exact_replay = classify_github_repository_response(
            _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
        )
        replay_result = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=exact_replay,
            now_ms=NOW + 13,
            fetch_token=token_success,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert replay_result.accepted is False and replay_result.duplicate is True
        assert _quality_state_snapshot(c) == snapshot

        # Paused provider first, then a success under the same token is rejected untouched.
        token_rate = allocate_fetch_token(c, NOW + 20)
        rate_outcome = classify_github_repository_response(
            ProviderResponse(status=429, headers={"Retry-After": "30"}),
            "Pause/Repo",
        )
        assert rate_outcome.outcome == "rate_limited"
        paused = commit_repository_outcome(
            c,
            repo_key="Pause/Repo",
            outcome=rate_outcome,
            now_ms=NOW + 21,
            fetch_token=token_rate,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert paused.accepted is False
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 21 + 30_000
        snapshot = _quality_state_snapshot(c)
        reverse_success = commit_repository_outcome(
            c,
            repo_key="Pause/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Pause/Repo", stargazers_count=3), "Pause/Repo"
            ),
            now_ms=NOW + 22,
            fetch_token=token_rate,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert reverse_success.accepted is False
        assert reverse_success.outcome == "conflicting_replay"
        assert _quality_state_snapshot(c) == snapshot
        assert list_repository_observations(c, "pause/repo") == []
        assert get_repository_attempt(c, "pause/repo") is None

        # A distinct token still commits and restores eligibility.
        restored = commit_repository_outcome(
            c,
            repo_key="Pause/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Pause/Repo", stargazers_count=3), "Pause/Repo"
            ),
            now_ms=NOW + 23,
            fetch_token=allocate_fetch_token(c, NOW + 22),
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert restored.accepted is True
    finally:
        c.close()


def test_commit_boundary_enforces_request_and_returned_identities(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.90301")
        _seed_paper(c, "2612.90302")
        _record_meta(
            c,
            arxiv_id="2612.90301",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.90301", "demo/project")
        typed_token = allocate_fetch_token(c, NOW + 9)
        snapshot = _quality_state_snapshot(c)

        good_repo_outcome = classify_github_repository_response(
            _gh_ok("Demo/Project", stargazers_count=4), "Demo/Project"
        )
        for bad_returned in (None, "", "other/project"):
            typed = SourceOutcome(
                outcome="accessible",
                accepted=True,
                requested_repo="demo/project",
                returned_repo=bad_returned,
                facts=good_repo_outcome.facts,
            )
            rejected = commit_repository_outcome(
                c,
                repo_key="Demo/Project",
                outcome=typed,
                now_ms=NOW + 10,
                fetch_token=typed_token,
                declaration_id=decl_id,
                association_id=assoc_id,
                policy=policy,
            )
            assert rejected.accepted is False
            assert rejected.outcome == "identity_mismatch"
            assert rejected.details["reason"] == "returned_identity_mismatch"
        assert _quality_state_snapshot(c) == snapshot

        # Missing request identity still carries provider timing, never target mutation.
        typed_transient = SourceOutcome(
            outcome="server_error", reason="http_503", retry_after_ms=5_000
        )
        transient_token = allocate_fetch_token(c, NOW + 19)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        transient_commit = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=typed_transient,
            now_ms=NOW + 20,
            fetch_token=transient_token,
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert transient_commit.accepted is False
        assert get_provider_state(c, GITHUB_SOURCE) is not None
        assert get_provider_state(c, GITHUB_SOURCE).health == "degraded"
        assert get_repository_attempt(c, "demo/project") is None
        assert list_repository_observations(c, "demo/project") == []
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='demo/project'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        citation_token = allocate_fetch_token(c, NOW + 29)
        citation_transient = commit_citation_outcome(
            c,
            arxiv_id="2612.90302",
            outcome=SourceOutcome(
                outcome="server_error", reason="http_503", retry_after_ms=5_000
            ),
            now_ms=NOW + 30,
            fetch_token=citation_token,
            policy=policy,
        )
        assert citation_transient.accepted is False
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).health == "degraded"
        assert get_citation_attempt(c, "2612.90302") is None
        assert list_citation_observations(c, "2612.90302") == []
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        ss_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        returned_token = allocate_fetch_token(c, NOW + 39)
        returned_mismatch = SourceOutcome(
            outcome=CITATION_ACCEPTED,
            accepted=True,
            value=5,
            requested_arxiv_id="2612.90302",
            returned_arxiv_id="2612.99999",
        )
        rejected_citation = commit_citation_outcome(
            c,
            arxiv_id="2612.90302",
            outcome=returned_mismatch,
            now_ms=NOW + 40,
            fetch_token=returned_token,
            policy=policy,
        )
        assert rejected_citation.accepted is False
        assert rejected_citation.outcome == "identity_mismatch"
        assert rejected_citation.details["reason"] == "returned_identity_mismatch"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) == ss_state
        assert list_citation_observations(c, "2612.90302") == []
        assert get_citation_attempt(c, "2612.90302") is None
    finally:
        c.close()


def test_publication_question_uri_span_timestamp_and_403_fixtures(
    isolated_env: dict[str, Path],
) -> None:
    for comments in (
        "Accepted at MLSys?",
        "Published online code and datasets.",
        "To appear in ExampleConf?",
        "Published online tools and benchmarks.",
    ):
        assert comments_contain_publication_statement(comments) is False, comments
    for comments in (
        "Accepted at MLSys 2026.",
        "Our paper was accepted at MLSys 2026.",
        "To appear in CVPR 2026.",
        "Published online in Nature 2026.",
        "Accepted at MLSys 2026? We will see.",  # second sentence is not a publication claim
    ):
        expected = comments != "Accepted at MLSys 2026? We will see."
        assert comments_contain_publication_statement(comments) is expected, comments

    for text in (
        "Code: data:text/plain,(github.com/demo/project)",
        "Code: data:text/plain,(https://github.com/demo/project)",
        "Code: mailto:user@example.com?cc=github.com/demo/project",
        "Code: ftp://host.example/github.com/demo/project",
    ):
        assert parse_github_declarations(text) == (), text
    assert [d.key for d in parse_github_declarations(
        "Code: data:text/plain,(github.com/demo/project) real github.com/Demo/Project."
    )] == ["demo/project"]
    assert [d.key for d in parse_github_declarations(
        "Code:https://github.com/Demo/Project"
    )] == ["demo/project"]

    for bad_timestamp in (
        "2026-12-01T12:00:00+00:99",
        "2026-12-01T12:00:00-12:60",
        "2026-12-01T12:00:00+24:00",
        "2026-12-01X12:00:00Z",
        "yesterday",
    ):
        assert is_valid_provider_timestamp(bad_timestamp) is False, bad_timestamp
        malformed = classify_github_repository_response(
            _gh_ok("Demo/Project", pushed_at=bad_timestamp), "Demo/Project"
        )
        assert malformed.outcome == "malformed"
        assert malformed.reason == "invalid_pushed_at"
    for good_timestamp in (
        "2026-12-01T12:00:00Z",
        "2026-12-01T12:00:00.123Z",
        "2026-12-01T12:00:00+14:00",
        "2026-12-01T12:00:00-05:30",
    ):
        assert is_valid_provider_timestamp(good_timestamp) is True, good_timestamp
    good_gh = classify_github_repository_response(
        _gh_ok("Demo/Project", pushed_at="2026-12-01T12:00:00+14:00"),
        "Demo/Project",
    )
    assert good_gh.outcome == "accessible"
    assert good_gh.facts["pushed_at"] == "2026-12-01T12:00:00+14:00"

    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            auth_pause_ms=60_000,
            rate_limit_pause_ms=1_000,
        )
        _seed_paper(c, "2612.90401")
        _seed_paper(c, "2612.90402")
        _record_meta(
            c,
            arxiv_id="2612.90401",
            version=1,
            now_ms=NOW + 1,
            comments="Accepted at MLSys?",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.90401", version=1, now_ms=NOW + 2, policy=policy
        )
        assert ev["recorded_publication"]["current"] is False
        assert ev["recorded_publication"]["unavailable_reason"] == "no_recorded_publication_info"
        assert ev["recorded_publication"]["comments"] == "Accepted at MLSys?"
        _record_meta(
            c,
            arxiv_id="2612.90401",
            version=1,
            now_ms=NOW + 3,
            comments="Published online code and datasets.",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.90401", version=1, now_ms=NOW + 4, policy=policy
        )
        assert ev["recorded_publication"]["current"] is False
        _record_meta(
            c,
            arxiv_id="2612.90401",
            version=1,
            now_ms=NOW + 5,
            comments="Code: data:text/plain,(github.com/demo/project)",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.90401", version=1, now_ms=NOW + 6, policy=policy
        )
        assert ev["repositories"] == []
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.90401'"
        ).fetchone()[0] == 0

        auth = classify_semantic_scholar_response(
            ProviderResponse(
                status=403,
                headers={"Retry-After": "10", "X-RateLimit-Remaining": "0"},
                body={"error": "Your API key is invalid. Quota information is unavailable."},
            ),
            "2612.90402",
            now_ms=NOW,
        )
        assert auth.outcome == "authorization_failure"
        assert auth.authorization_failure is True and auth.rate_limited is False
        assert auth.retry_after_ms == 10_000
        auth_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.90402",
            outcome=auth,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        assert auth_commit.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.health == "paused"
        assert state.last_outcome == "authorization_failure"
        assert state.paused_until == NOW + 10 + 10_000
        assert get_citation_attempt(c, "2612.90402") is None
        assert list_citation_observations(c, "2612.90402") == []
    finally:
        c.close()


def test_bounded_metadata_and_provider_payload_limits(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.90501")
        _record_meta(
            c,
            arxiv_id="2612.90501",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.90501", "demo/project")
        before = c.execute(
            "SELECT revision, publication_token FROM quality_state WHERE id=1"
        ).fetchone()
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0]
        cases = (
            ("comments", "x" * (MAX_ARXIV_COMMENTS_LENGTH + 1), "text_too_long"),
            ("journal_ref", "x" * (MAX_ARXIV_JOURNAL_REF_LENGTH + 1), "text_too_long"),
            ("doi", "x" * (MAX_ARXIV_DOI_LENGTH + 1), "text_too_long"),
            ("summary", "x" * (MAX_ARXIV_SUMMARY_LENGTH + 1), "text_too_long"),
            ("title", "x" * (MAX_ARXIV_TITLE_LENGTH + 1), "text_too_long"),
            ("comments", "ok\x00bad", "invalid_text_control"),
            ("comments", "ok\ud800", "invalid_text_encoding"),
            ("comments", 123, "invalid_text_type"),
        )
        for field_name, value, reason in cases:
            rejected = _record_meta(
                c,
                arxiv_id="2612.90501",
                version=1,
                now_ms=NOW + 2,
                **{field_name: value},
            )
            assert rejected.accepted is False
            assert rejected.outcome == "invalid_input"
            assert rejected.details["field"] == field_name
            assert rejected.details["reason"] == reason
            after = c.execute(
                "SELECT revision, publication_token FROM quality_state WHERE id=1"
            ).fetchone()
            assert after == before
            assert c.execute(
                "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0] == obs_before
        boundary = _record_meta(
            c,
            arxiv_id="2612.90501",
            version=1,
            now_ms=NOW + 3,
            comments="a" * MAX_ARXIV_COMMENTS_LENGTH,
        )
        assert boundary.accepted is True
        assert len(
            list_arxiv_metadata_observations(c, "2612.90501", 1)[0].comments or ""
        ) == MAX_ARXIV_COMMENTS_LENGTH

        assert parse_github_declarations(
            " ".join(f"https://github.com/owner{i}/repo" for i in range(33))
        ) == ()
        assert parse_github_declarations(
            "x" * (MAX_DECLARATION_TEXT_LENGTH + 1)
        ) == ()
        assert parse_github_declarations(
            "https://github.com/demo/project/" + "a" * 2048
        ) == ()

        huge_body = (
            '{"externalIds":{"ArXiv":"2612.90501"},"citationCount":1}'
            + " " * MAX_PROVIDER_RESPONSE_BYTES
        )
        assert classify_semantic_scholar_response(
            ProviderResponse(status=200, text=huge_body), "2612.90501"
        ).outcome == "malformed"
        huge_string = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": "x" * (MAX_PROVIDER_JSON_STRING_LENGTH + 1),
                },
            ),
            "2612.90501",
        )
        assert huge_string.outcome == "malformed"
        huge_collection = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": [0] * (MAX_PROVIDER_JSON_COLLECTION_SIZE + 1),
                },
            ),
            "2612.90501",
        )
        assert huge_collection.outcome == "malformed"
        nonfinite = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": float("inf"),
                },
            ),
            "2612.90501",
        )
        assert nonfinite.outcome == "malformed"
        huge_number = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": 10**100,
                },
            ),
            "2612.90501",
        )
        assert huge_number.outcome == "malformed"
        huge_gh = classify_github_repository_response(
            ProviderResponse(
                status=200,
                body={
                    "full_name": "Demo/Project",
                    "private": False,
                    "archived": False,
                    "extra": "x" * (MAX_PROVIDER_JSON_STRING_LENGTH + 1),
                },
            ),
            "Demo/Project",
        )
        assert huge_gh.outcome == "malformed"
        for outcome in (huge_string, huge_collection, nonfinite, huge_gh):
            commit_repository_outcome(
                c,
                repo_key="Demo/Project",
                outcome=outcome,
                now_ms=NOW + 20,
                fetch_token=allocate_fetch_token(c, NOW + 19),
                declaration_id=decl_id,
                association_id=assoc_id,
            )
            assert list_repository_observations(c, "demo/project") == []
    finally:
        c.close()


def test_provider_json_utf8_byte_limit_and_invalid_unicode_matrix() -> None:
    big_strings = ["界" * 12_000 for _ in range(10)]

    ss_payload = {
        "externalIds": {"ArXiv": "2612.90601"},
        "citationCount": 0,
        "extra": big_strings,
    }
    ss_text = json.dumps(ss_payload, ensure_ascii=False)
    assert len(ss_text) < MAX_PROVIDER_RESPONSE_BYTES
    assert len(ss_text.encode("utf-8")) > MAX_PROVIDER_RESPONSE_BYTES
    ss_responses = (
        ProviderResponse(status=200, body=ss_text.encode("utf-8")),
        ProviderResponse(status=200, body=ss_text),
        ProviderResponse(status=200, text=ss_text),
        ProviderResponse(status=200, body=ss_payload),
    )
    for response in ss_responses:
        outcome = classify_semantic_scholar_response(response, "2612.90601")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"
        assert outcome.accepted is False

    gh_payload = {
        "full_name": "Limit/Repo",
        "private": False,
        "visibility": "public",
        "archived": False,
        "stargazers_count": 1,
        "forks_count": 0,
        "pushed_at": "2026-12-01T12:00:00Z",
        "extra": big_strings,
    }
    gh_text = json.dumps(gh_payload, ensure_ascii=False)
    assert len(gh_text) < MAX_PROVIDER_RESPONSE_BYTES
    assert len(gh_text.encode("utf-8")) > MAX_PROVIDER_RESPONSE_BYTES
    gh_responses = (
        ProviderResponse(status=200, body=gh_text.encode("utf-8")),
        ProviderResponse(status=200, body=gh_text),
        ProviderResponse(status=200, text=gh_text),
        ProviderResponse(status=200, body=gh_payload),
    )
    for response in gh_responses:
        outcome = classify_github_repository_response(response, "Limit/Repo")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"
        assert outcome.accepted is False

    bad_unicode = "bad-\ud800"
    ss_bad_payload = {
        "externalIds": {"ArXiv": "2612.90601"},
        "citationCount": 0,
        "extra": bad_unicode,
    }
    ss_bad_text = json.dumps(ss_bad_payload, ensure_ascii=True)
    for response in (
        ProviderResponse(status=200, body=ss_bad_text.encode("utf-8")),
        ProviderResponse(status=200, body=ss_bad_text),
        ProviderResponse(status=200, text=ss_bad_text),
        ProviderResponse(status=200, body=ss_bad_payload),
    ):
        outcome = classify_semantic_scholar_response(response, "2612.90601")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"

    gh_bad_payload = dict(gh_payload)
    gh_bad_payload["extra"] = bad_unicode
    assert gh_bad_payload["pushed_at"] == "2026-12-01T12:00:00Z"
    gh_bad_text = json.dumps(gh_bad_payload, ensure_ascii=True)
    for response in (
        ProviderResponse(status=200, body=gh_bad_text.encode("utf-8")),
        ProviderResponse(status=200, body=gh_bad_text),
        ProviderResponse(status=200, text=gh_bad_text),
        ProviderResponse(status=200, body=gh_bad_payload),
    ):
        outcome = classify_github_repository_response(response, "Limit/Repo")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"

    # Valid zero citation and archived repository success remain accepted.
    zero = classify_semantic_scholar_response(
        _ss_ok("2612.90602", 0), "2612.90602"
    )
    assert zero.outcome == CITATION_ACCEPTED and zero.accepted is True
    assert zero.value == 0
    archived = classify_github_repository_response(
        _gh_ok("Limit/Repo", archived=True), "Limit/Repo"
    )
    assert archived.outcome == "archived" and archived.accepted is True
    assert archived.facts["archived"] is True


def test_superseded_citation_token_replay_conflict_and_inflight_older_success(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.90701")
        _seed_paper(c, "2612.90702")

        token_a = allocate_fetch_token(c, NOW + 1)
        not_indexed = classify_semantic_scholar_response(
            ProviderResponse(status=404, body={"error": "not found"}),
            "2612.90701",
        )
        assert not_indexed.outcome == "not_indexed"
        first = commit_citation_outcome(
            c,
            arxiv_id="2612.90701",
            outcome=not_indexed,
            now_ms=NOW + 2,
            fetch_token=token_a,
            policy=policy,
        )
        assert first.accepted is True
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) is None
        row_a = c.execute(
            """SELECT outcome, pause_until, retry_at FROM quality_provider_attempts
               WHERE provider='semantic_scholar' AND fetch_token=?""",
            (token_a,),
        ).fetchone()
        assert tuple(row_a) == ("not_indexed", None, None)

        token_b = allocate_fetch_token(c, NOW + 3)
        assert token_b > token_a
        matched_without_count = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={"externalIds": {"ArXiv": "2612.90701"}},
            ),
            "2612.90701",
        )
        assert matched_without_count.outcome == "matched_without_count"
        second = commit_citation_outcome(
            c,
            arxiv_id="2612.90701",
            outcome=matched_without_count,
            now_ms=NOW + 4,
            fetch_token=token_b,
            policy=policy,
        )
        assert second.accepted is True
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert get_citation_attempt(c, "2612.90701").last_outcome == "matched_without_count"
        snapshot = _quality_state_snapshot(c)

        replay_zero = classify_semantic_scholar_response(
            _ss_ok("2612.90701", 0), "2612.90701"
        )
        assert replay_zero.outcome == CITATION_ACCEPTED
        conflict = commit_citation_outcome(
            c,
            arxiv_id="2612.90701",
            outcome=replay_zero,
            now_ms=NOW + 5,
            fetch_token=token_a,
            policy=policy,
        )
        assert conflict.accepted is False
        assert conflict.outcome == "conflicting_replay"
        assert conflict.details["existing_outcome"] == "not_indexed"
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90701") == []
        assert get_citation_attempt(c, "2612.90701").last_outcome == "matched_without_count"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None

        # A genuinely in-flight older success after a newer transient failure remains valid.
        old_token = allocate_fetch_token(c, NOW + 10)
        new_token = allocate_fetch_token(c, NOW + 11)
        assert old_token < new_token
        transient = commit_citation_outcome(
            c,
            arxiv_id="2612.90702",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "2612.90702",
            ),
            now_ms=NOW + 12,
            fetch_token=new_token,
            policy=policy,
        )
        assert transient.accepted is True
        assert get_citation_attempt(c, "2612.90702").last_outcome == "server_error"
        older_success = commit_citation_outcome(
            c,
            arxiv_id="2612.90702",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90702", 5), "2612.90702"
            ),
            now_ms=NOW + 13,
            fetch_token=old_token,
            policy=policy,
        )
        assert older_success.accepted is True
        assert [o.citation_count for o in list_citation_observations(c, "2612.90702")] == [5]
        assert get_citation_attempt(c, "2612.90702").last_outcome == "server_error"
        ev = project_paper_evidence(
            c, arxiv_id="2612.90702", version=1, now_ms=NOW + 14, policy=policy
        )
        assert ev["citation_count"]["current"] is True
        assert ev["citation_count"]["count"] == 5
    finally:
        c.close()


def test_question_and_non_paper_comments_never_project_publication_claims(
    isolated_env: dict[str, Path],
) -> None:
    false_comments = (
        "Accepted at MLSys 2.0?",
        "Accepted as a GitHub pull request.",
        "Published in our GitHub repository.",
        "Our work was accepted for funding.",
        "Published as a press release.",
        "Accepted at MLSys\n2026?",
        "Accepted by our supervisor.",
        "Published in our lab.",
        "Accepted for inclusion in the internal reading list.",
        "Accepted by Alice.",
        "Accepted at our department in 2026.",
        "Accepted for inclusion in the 2026 planning packet.",
        "Accepted at our HR department.",
        "Accepted by our science department.",
        "Accepted at the conference registration desk.",
        "Accepted by the program committee for our employee orientation.",
        "Published as a paper exercise.",
        "Accepted at the conference for Employee Orientation.",
        "Published as the program committee.",
        "Published by the program committee.",
        "Accepted at the IEEE workshop for Employee Orientation.",
    )
    true_comments = (
        "Accepted at MLSys 2026.",
        "Our paper was accepted at MLSys 2026.",
        "Accepted by the program committee.",
        "Accepted by the program committee of MLSys 2026.",
        "Accepted for publication in a special issue.",
        "Accepted for inclusion in the proceedings of ExampleConf 2026.",
    )
    for comments in false_comments:
        assert comments_contain_publication_statement(comments) is False, comments
    for comments in true_comments:
        assert comments_contain_publication_statement(comments) is True, comments

    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(arxiv_metadata_freshness_ms=10_000_000)
        for idx, comments in enumerate(false_comments, start=1):
            pid = f"2612.{90800 + idx:05d}"
            _seed_paper(c, pid)
            result = _record_meta(
                c,
                arxiv_id=pid,
                version=1,
                now_ms=NOW + idx,
                comments=comments,
            )
            assert result.accepted is True
            ev = project_paper_evidence(
                c, arxiv_id=pid, version=1, now_ms=NOW + 10, policy=policy
            )["recorded_publication"]
            assert ev["current"] is False
            assert ev["state"] == "unavailable"
            assert ev["unavailable_reason"] == "no_recorded_publication_info"
            assert ev["comments"] == comments
            assert ev["provenance"] == "arxiv_recorded_author_supplied"

        for idx, comments in enumerate(true_comments, start=1):
            pid = f"2612.{90920 + idx:05d}"
            _seed_paper(c, pid)
            result = _record_meta(
                c,
                arxiv_id=pid,
                version=1,
                now_ms=NOW + 20 + idx,
                comments=comments,
            )
            assert result.accepted is True
            positive = project_paper_evidence(
                c, arxiv_id=pid, version=1, now_ms=NOW + 40, policy=policy
            )["recorded_publication"]
            assert positive["current"] is True
            assert positive["comments"] == comments
    finally:
        c.close()


def test_transport_error_codes_are_fixed_and_redact_synthetic_text(
    isolated_env: dict[str, Path], caplog: pytest.LogCaptureFixture
) -> None:
    marker = "synthetic-credential-marker-7f3a"
    caplog.set_level("DEBUG")
    ss_outcome = classify_semantic_scholar_response(
        ProviderResponse(status=None, error_class=marker), "2612.90901"
    )
    gh_outcome = classify_github_repository_response(
        ProviderResponse(status=None, error_class=marker), "Safe/Repo"
    )
    for outcome in (ss_outcome, gh_outcome):
        assert outcome.outcome == "network_error"
        assert outcome.reason == "network_error"
        assert marker not in repr(outcome)

    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(transient_retry_ms=5_000)
        _seed_paper(c, "2612.90901")
        _seed_paper(c, "2612.90902")
        _record_meta(
            c,
            arxiv_id="2612.90902",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Safe/Repo",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.90902", "safe/repo")

        ss_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.90901",
            outcome=ss_outcome,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        gh_commit = commit_repository_outcome(
            c,
            repo_key="Safe/Repo",
            outcome=gh_outcome,
            now_ms=NOW + 11,
            fetch_token=allocate_fetch_token(c, NOW + 10),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        for commit_result in (ss_commit, gh_commit):
            assert marker not in repr(commit_result)
            assert commit_result.details["error_class"] == "network_error"

        # Even a directly constructed typed outcome carrying marker text is sanitized.
        typed_ss = commit_citation_outcome(
            c,
            arxiv_id="2612.90901",
            outcome=SourceOutcome(
                outcome="server_error",
                reason=marker,
                requested_arxiv_id="2612.90901",
                retry_after_ms=5_000,
            ),
            now_ms=NOW + 12,
            fetch_token=allocate_fetch_token(c, NOW + 11),
            policy=policy,
        )
        typed_gh = commit_repository_outcome(
            c,
            repo_key="Safe/Repo",
            outcome=SourceOutcome(
                outcome="server_error",
                reason=marker,
                requested_repo="safe/repo",
                retry_after_ms=5_000,
            ),
            now_ms=NOW + 13,
            fetch_token=allocate_fetch_token(c, NOW + 12),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        for commit_result in (typed_ss, typed_gh):
            assert marker not in repr(commit_result)
            assert commit_result.details["error_class"] == "server_error"

        database_dump = []
        for table in (
            "quality_provider_state",
            "quality_provider_attempts",
            "quality_citation_attempts",
            "quality_citation_observations",
            "quality_repository_attempts",
            "quality_repository_attempt_events",
            "quality_repository_observations",
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
        ):
            database_dump.extend(
                tuple(row) for row in c.execute(f"SELECT * FROM {table}").fetchall()
            )
        assert marker not in repr(database_dump)
        assert marker not in repr(get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE))
        assert marker not in repr(get_provider_state(c, GITHUB_SOURCE))
        assert marker not in caplog.text
    finally:
        c.close()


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


def test_provider_json_exact_limit_boundaries_and_in_limit_multibyte() -> None:
    for target_bytes, expected_ok in (
        (MAX_PROVIDER_RESPONSE_BYTES - 1, True),
        (MAX_PROVIDER_RESPONSE_BYTES, True),
        (MAX_PROVIDER_RESPONSE_BYTES + 1, False),
    ):
        payload = _bounded_json_payload(
            {"externalIds": {"ArXiv": "2612.90603"}, "citationCount": 0},
            target_bytes,
        )
        compact = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for response in (
            ProviderResponse(status=200, body=compact.encode("utf-8")),
            ProviderResponse(status=200, body=compact),
            ProviderResponse(status=200, text=compact),
            ProviderResponse(status=200, body=payload),
        ):
            outcome = classify_semantic_scholar_response(response, "2612.90603")
            if expected_ok:
                assert outcome.outcome == CITATION_ACCEPTED, target_bytes
                assert outcome.accepted is True and outcome.value == 0
            else:
                assert outcome.outcome == "malformed", target_bytes
                assert outcome.reason == "invalid_json"
                assert outcome.accepted is False

    gh_base = {
        "full_name": "Limit/Repo",
        "private": False,
        "visibility": "public",
        "archived": True,
        "stargazers_count": 1,
        "forks_count": 0,
        "pushed_at": "2026-12-01T12:00:00Z",
    }
    for target_bytes, expected_ok in (
        (MAX_PROVIDER_RESPONSE_BYTES - 1, True),
        (MAX_PROVIDER_RESPONSE_BYTES, True),
        (MAX_PROVIDER_RESPONSE_BYTES + 1, False),
    ):
        payload = _bounded_json_payload(gh_base, target_bytes)
        compact = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for response in (
            ProviderResponse(status=200, body=compact.encode("utf-8")),
            ProviderResponse(status=200, body=compact),
            ProviderResponse(status=200, text=compact),
            ProviderResponse(status=200, body=payload),
        ):
            outcome = classify_github_repository_response(response, "Limit/Repo")
            if expected_ok:
                assert outcome.outcome == "archived", target_bytes
                assert outcome.accepted is True
                assert outcome.facts["archived"] is True
            else:
                assert outcome.outcome == "malformed", target_bytes
                assert outcome.reason == "invalid_json"
                assert outcome.accepted is False

    # A single in-limit 6,000-character multibyte string is valid at ~18 KB UTF-8.
    ss_multi = {
        "externalIds": {"ArXiv": "2612.90604"},
        "citationCount": 0,
        "extra": "界" * 6_000,
    }
    gh_multi = dict(gh_base)
    gh_multi["extra"] = "界" * 6_000
    for payload, compact, kind in (
        (
            ss_multi,
            json.dumps(ss_multi, ensure_ascii=False, separators=(",", ":")),
            "s2",
        ),
        (
            gh_multi,
            json.dumps(gh_multi, ensure_ascii=False, separators=(",", ":")),
            "gh",
        ),
    ):
        assert len(compact.encode("utf-8")) > 18_000
        responses = (
            ProviderResponse(status=200, body=compact.encode("utf-8")),
            ProviderResponse(status=200, body=compact),
            ProviderResponse(status=200, text=compact),
            ProviderResponse(status=200, body=payload),
        )
        for response in responses:
            if kind == "s2":
                outcome = classify_semantic_scholar_response(response, "2612.90604")
                assert outcome.outcome == CITATION_ACCEPTED
                assert outcome.value == 0
            else:
                outcome = classify_github_repository_response(response, "Limit/Repo")
                assert outcome.outcome == "archived"
                assert outcome.accepted is True


def test_stale_citation_completion_records_ledger_and_blocks_conflict_replay(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.90703")
        _seed_paper(c, "2612.90704")
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        token_a = allocate_fetch_token(c, NOW + 1)
        token_b = allocate_fetch_token(c, NOW + 2)
        assert token_a < token_b
        first_b = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(
                    status=200,
                    body={"externalIds": {"ArXiv": "2612.90703"}},
                ),
                "2612.90703",
            ),
            now_ms=NOW + 3,
            fetch_token=token_b,
            policy=policy,
        )
        assert first_b.accepted is True
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        state_before_stale = c.execute(
            "SELECT revision, publication_token FROM quality_state WHERE id=1"
        ).fetchone()
        attempt_before = get_citation_attempt(c, "2612.90703")

        stale_not_indexed = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=404, body={"error": "not found"}),
                "2612.90703",
            ),
            now_ms=NOW + 4,
            fetch_token=token_a,
            policy=policy,
        )
        assert stale_not_indexed.accepted is False
        assert stale_not_indexed.outcome == "stale_ignored"
        assert stale_not_indexed.stale is True
        assert tuple(
            c.execute(
                "SELECT revision, publication_token FROM quality_state WHERE id=1"
            ).fetchone()
        ) == tuple(state_before_stale)
        assert get_citation_attempt(c, "2612.90703") == attempt_before
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        receipt_a = c.execute(
            """SELECT outcome, pause_until, retry_at FROM quality_provider_attempts
               WHERE provider='semantic_scholar' AND fetch_token=?""",
            (token_a,),
        ).fetchone()
        assert tuple(receipt_a) == ("not_indexed", None, None)

        snapshot = _quality_state_snapshot(c)
        replay_zero = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90703", 0), "2612.90703"
            ),
            now_ms=NOW + 5,
            fetch_token=token_a,
            policy=policy,
        )
        assert replay_zero.accepted is False
        assert replay_zero.outcome == "conflicting_replay"
        assert replay_zero.details["existing_outcome"] == "not_indexed"
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90703") == []
        assert get_citation_attempt(c, "2612.90703").last_outcome == "matched_without_count"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None

        # Direct writers also reject consumed tokens before subject/provider effects.
        direct_observed = record_citation_observation(
            c,
            arxiv_id="2612.90703",
            citation_count=0,
            returned_arxiv_id="2612.90703",
            now_ms=NOW + 6,
            fetch_token=token_a,
        )
        assert direct_observed.accepted is False
        assert direct_observed.outcome == "conflicting_replay"
        assert _quality_state_snapshot(c) == snapshot
        direct_attempt = record_citation_attempt(
            c,
            arxiv_id="2612.90703",
            outcome="not_indexed",
            now_ms=NOW + 7,
            fetch_token=token_a,
        )
        assert direct_attempt.accepted is False
        assert direct_attempt.stale is True
        assert _quality_state_snapshot(c) == snapshot

        # Consumed count tokens cannot be reused on another subject after reopen/deletion.
        count_token = allocate_fetch_token(c, NOW + 10)
        first_count = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90703", 4), "2612.90703"
            ),
            now_ms=NOW + 11,
            fetch_token=count_token,
            policy=policy,
        )
        assert first_count.accepted is True
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.90703'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.90703'")
        snapshot = _quality_state_snapshot(c)
        stale_reuse = commit_citation_outcome(
            c,
            arxiv_id="2612.90704",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90704", 0), "2612.90704"
            ),
            now_ms=NOW + 12,
            fetch_token=count_token,
            policy=policy,
        )
        assert stale_reuse.accepted is False
        assert stale_reuse.outcome in ("stale_ignored", "duplicate")
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90704") == []
        assert get_citation_attempt(c, "2612.90704") is None

        # Reopen the database and try the same consumed token on the second paper.
        c.close()
        c = conn(
            db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
        )
        snapshot = _quality_state_snapshot(c)
        reopened_reuse = commit_citation_outcome(
            c,
            arxiv_id="2612.90704",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90704", 0), "2612.90704"
            ),
            now_ms=NOW + 13,
            fetch_token=count_token,
            policy=policy,
        )
        assert reopened_reuse.accepted is False
        assert reopened_reuse.outcome in ("stale_ignored", "duplicate")
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90704") == []

        # A classified transient still records an operational provider retry.
        transient_token = allocate_fetch_token(c, NOW + 20)
        transient = commit_citation_outcome(
            c,
            arxiv_id="2612.90704",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "2612.90704",
            ),
            now_ms=NOW + 21,
            fetch_token=transient_token,
            policy=policy,
        )
        assert transient.accepted is True
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 21 + 30_000
    finally:
        c.close()


def test_wire_json_exponent_literals_not_reencoded_for_size() -> None:
    def build_wire(provider_kind: str, target_bytes: int) -> tuple[str, dict[str, Any]]:
        numbers = ",".join(["1e9"] * 8)
        strings = ",".join(['"' + "a" * 16_000 + '"' for _ in range(16)])
        if provider_kind == "s2":
            prefix = (
                '{"externalIds":{"ArXiv":"2612.90605"},"citationCount":0,'
                f'"numbers":[{numbers}],"extra":[{strings},'
            )
            suffix = "]}"
        else:
            prefix = (
                '{"full_name":"Limit/Repo","private":false,"visibility":"public",'
                '"archived":true,"stargazers_count":1,"forks_count":0,'
                '"pushed_at":"2026-12-01T12:00:00Z",'
                f'"numbers":[{numbers}],"extra":[{strings},'
            )
            suffix = "]}"
        base = prefix + '"' + '"' + suffix
        padding = target_bytes - len(base.encode("utf-8"))
        assert 0 < padding <= MAX_PROVIDER_JSON_STRING_LENGTH
        wire = prefix + '"' + "p" * padding + '"' + suffix
        assert len(wire.encode("utf-8")) == target_bytes
        return wire, json.loads(wire)

    for provider_kind in ("s2", "gh"):
        wire, decoded = build_wire(provider_kind, MAX_PROVIDER_RESPONSE_BYTES)
        compact_decoded = json.dumps(
            decoded, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        assert len(compact_decoded) > MAX_PROVIDER_RESPONSE_BYTES
        for response in (
            ProviderResponse(status=200, body=wire.encode("utf-8")),
            ProviderResponse(status=200, body=wire),
            ProviderResponse(status=200, text=wire),
        ):
            if provider_kind == "s2":
                outcome = classify_semantic_scholar_response(response, "2612.90605")
                assert outcome.outcome == CITATION_ACCEPTED
                assert outcome.accepted is True and outcome.value == 0
            else:
                outcome = classify_github_repository_response(response, "Limit/Repo")
                assert outcome.outcome == "archived"
                assert outcome.accepted is True
                assert outcome.facts["archived"] is True
        decoded_response = ProviderResponse(status=200, body=decoded)
        if provider_kind == "s2":
            rejected = classify_semantic_scholar_response(
                decoded_response, "2612.90605"
            )
        else:
            rejected = classify_github_repository_response(
                decoded_response, "Limit/Repo"
            )
        assert rejected.outcome == "malformed"
        assert rejected.reason == "invalid_json"
        assert rejected.accepted is False


def test_citation_deletion_before_first_completion_records_receipt_and_blocks_replay(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.90705")
        _seed_paper(c, "2612.90706")
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.90705'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.90705'")

        def receipt(token: int) -> tuple[Any, ...] | None:
            row = c.execute(
                """SELECT outcome, pause_until, retry_at FROM quality_provider_attempts
                   WHERE provider='semantic_scholar' AND fetch_token=?""",
                (token,),
            ).fetchone()
            return tuple(row) if row is not None else None

        def state_row() -> tuple[Any, ...]:
            return tuple(
                c.execute(
                    "SELECT revision, publication_token FROM quality_state WHERE id=1"
                ).fetchone()
            )

        def replay_assertions(token: int, kind: str) -> None:
            snapshot = _quality_state_snapshot(c)
            if kind == "matched_count":
                stale_count = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        _ss_ok("2612.90706", 0), "2612.90706"
                    ),
                    now_ms=NOW + 90,
                    fetch_token=token,
                    policy=policy,
                )
                assert stale_count.accepted is False
                assert stale_count.outcome in ("stale_ignored", "duplicate")
                assert _quality_state_snapshot(c) == snapshot
                conflict_404 = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        ProviderResponse(status=404, body={"error": "missing"}),
                        "2612.90706",
                    ),
                    now_ms=NOW + 91,
                    fetch_token=token,
                    policy=policy,
                )
                assert conflict_404.accepted is False
                assert conflict_404.outcome == "conflicting_replay"
                assert _quality_state_snapshot(c) == snapshot
            else:
                stale_404 = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        ProviderResponse(status=404, body={"error": "missing"}),
                        "2612.90706",
                    ),
                    now_ms=NOW + 92,
                    fetch_token=token,
                    policy=policy,
                )
                assert stale_404.accepted is False
                assert stale_404.outcome in ("stale_ignored", "duplicate")
                assert _quality_state_snapshot(c) == snapshot
                conflict_count = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        _ss_ok("2612.90706", 0), "2612.90706"
                    ),
                    now_ms=NOW + 93,
                    fetch_token=token,
                    policy=policy,
                )
                assert conflict_count.accepted is False
                assert conflict_count.outcome == "conflicting_replay"
                assert _quality_state_snapshot(c) == snapshot

        # Typed count completion after deletion records matched_count and returns subject_missing.
        token_typed_count = allocate_fetch_token(c, NOW + 1)
        state_before = state_row()
        typed_count = commit_citation_outcome(
            c,
            arxiv_id="2612.90705",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90705", 0), "2612.90705"
            ),
            now_ms=NOW + 2,
            fetch_token=token_typed_count,
            policy=policy,
        )
        assert typed_count.accepted is False
        assert typed_count.subject_missing is True
        assert typed_count.outcome == "subject_missing"
        assert state_row() == state_before
        assert receipt(token_typed_count) == ("matched_count", None, None)
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert list_citation_observations(c, "2612.90706") == []
        replay_assertions(token_typed_count, "matched_count")

        # Typed no-count completion after deletion records not_indexed and returns subject_missing.
        token_typed_404 = allocate_fetch_token(c, NOW + 10)
        state_before = state_row()
        typed_404 = commit_citation_outcome(
            c,
            arxiv_id="2612.90705",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=404, body={"error": "missing"}),
                "2612.90705",
            ),
            now_ms=NOW + 11,
            fetch_token=token_typed_404,
            policy=policy,
        )
        assert typed_404.accepted is False
        assert typed_404.subject_missing is True
        assert typed_404.outcome == "subject_missing"
        assert state_row() == state_before
        assert receipt(token_typed_404) == ("not_indexed", None, None)
        replay_assertions(token_typed_404, "not_indexed")

        # Direct count writer after deletion records matched_count and blocks reuse.
        token_direct_count = allocate_fetch_token(c, NOW + 20)
        state_before = state_row()
        direct_count = record_citation_observation(
            c,
            arxiv_id="2612.90705",
            citation_count=0,
            returned_arxiv_id="2612.90705",
            now_ms=NOW + 21,
            fetch_token=token_direct_count,
        )
        assert direct_count.accepted is False
        assert direct_count.subject_missing is True
        assert state_row() == state_before
        assert receipt(token_direct_count) == ("matched_count", None, None)
        replay_assertions(token_direct_count, "matched_count")

        # Direct attempt writer after deletion records not_indexed and blocks reuse.
        token_direct_404 = allocate_fetch_token(c, NOW + 30)
        state_before = state_row()
        direct_404 = record_citation_attempt(
            c,
            arxiv_id="2612.90705",
            outcome="not_indexed",
            now_ms=NOW + 31,
            fetch_token=token_direct_404,
            error_class="not_indexed",
        )
        assert direct_404.accepted is False
        assert direct_404.subject_missing is True
        assert state_row() == state_before
        assert receipt(token_direct_404) == ("not_indexed", None, None)
        replay_assertions(token_direct_404, "not_indexed")

        # Reopen the database and verify consumed tokens remain blocked on the retained paper.
        c.close()
        c = conn(
            db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
        )
        for token, kind in (
            (token_typed_count, "matched_count"),
            (token_typed_404, "not_indexed"),
            (token_direct_count, "matched_count"),
            (token_direct_404, "not_indexed"),
        ):
            replay_assertions(token, kind)
        assert list_citation_observations(c, "2612.90706") == []
    finally:
        c.close()


def test_digest_manifest_contract_fixtures_and_bounds(tmp_path: Path) -> None:
    from publisher.manifest import (
        MANIFEST_PROVENANCES,
        MANIFEST_SCHEMA_VERSION,
        SUMMARY_LOCALES,
        ManifestError,
        manifest_object_path,
        manifest_object_relpath,
        parse_digest_manifest,
        validate_digest_manifest,
    )

    fixture_dir = Path(__file__).resolve().parent / "fixtures" / "manifest"
    valid_text = (fixture_dir / "valid_two_locale.json").read_text(encoding="utf-8")
    valid = json.loads(valid_text)
    assert MANIFEST_SCHEMA_VERSION == 1
    assert SUMMARY_LOCALES == frozenset({"English", "Chinese"})
    assert MANIFEST_PROVENANCES == frozenset({"db_published", "preserved_snapshot"})
    assert parse_digest_manifest(valid_text) == valid
    assert parse_digest_manifest(valid_text.encode("utf-8")) == valid
    assert parse_digest_manifest(valid) == valid
    assert validate_digest_manifest(valid) == valid
    digest = valid["dates"]["2026-12-10"]["summaries"]["English"]["digest"]
    assert manifest_object_relpath(digest) == f"objects/{digest}"
    assert manifest_object_path(tmp_path, digest) == tmp_path / "objects" / digest
    with pytest.raises(ManifestError):
        manifest_object_relpath("not-a-digest")

    rejections = json.loads(
        (fixture_dir / "rejections.json").read_text(encoding="utf-8")
    )
    for name, document in rejections.items():
        for raw in (document, json.dumps(document)):
            with pytest.raises(ManifestError) as exc:
                parse_digest_manifest(raw)
            assert str(exc.value) == "invalid digest manifest", name

    for bad_raw in (
        "not json",
        "[1,2]",
        "1",
        b"\xff\xfe",
        None,
        123,
        '{"schema_version":1,"dates":{},"dates":{}}',
        '{"schema_version":1,"dates":{},"x":"\\ud800"}',
    ):
        with pytest.raises(ManifestError):
            parse_digest_manifest(bad_raw)

    # Wire byte boundary: whitespace at the limit is accepted; one byte more rejects.
    padding = MAX_MANIFEST_JSON_BYTES - len(valid_text.encode("utf-8"))
    at_limit = valid_text + " " * padding
    assert len(at_limit.encode("utf-8")) == MAX_MANIFEST_JSON_BYTES
    assert parse_digest_manifest(at_limit) == valid
    with pytest.raises(ManifestError):
        parse_digest_manifest(at_limit + " ")
    with pytest.raises(ManifestError):
        parse_digest_manifest((at_limit + " ").encode("utf-8"))
    # Decoded object compact size limit: otherwise valid large manifests cross the boundary.
    from datetime import date, timedelta

    def large_decoded_manifest(count: int) -> dict[str, Any]:
        start = date(2020, 1, 1)
        dates: dict[str, Any] = {}
        for idx in range(count):
            dates[(start + timedelta(days=idx)).isoformat()] = {
                "summaries": {
                    "English": {
                        "digest": "a" * 64,
                        "provenance": "db_published",
                    }
                }
            }
        return {"schema_version": 1, "dates": dates}

    in_limit = large_decoded_manifest(500)
    assert len(
        json.dumps(in_limit, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    ) < MAX_MANIFEST_JSON_BYTES
    assert parse_digest_manifest(in_limit) == in_limit
    too_large = large_decoded_manifest(9900)
    assert len(too_large["dates"]) <= MAX_MANIFEST_JSON_COLLECTION_SIZE
    assert len(
        json.dumps(too_large, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    ) > MAX_MANIFEST_JSON_BYTES
    with pytest.raises(ManifestError):
        parse_digest_manifest(too_large)
    with pytest.raises(ManifestError):
        validate_digest_manifest(too_large)

    # Structural bounds: depth, string length, collection size, invalid types.
    nested: Any = 0
    for _ in range(MAX_MANIFEST_JSON_DEPTH):
        nested = {"x": nested}
    with pytest.raises(ManifestError):
        parse_digest_manifest(nested)
    with pytest.raises(ManifestError):
        parse_digest_manifest(
            {"schema_version": 1, "dates": {}, "x": "a" * (MAX_MANIFEST_JSON_STRING_LENGTH + 1)}
        )
    with pytest.raises(ManifestError):
        parse_digest_manifest(
            {
                "schema_version": 1,
                "dates": {},
                "x": [0] * (MAX_MANIFEST_JSON_COLLECTION_SIZE + 1),
            }
        )


def test_provider_wire_duplicate_keys_rejected_before_materialization() -> None:
    duplicate_ss = (
        '{"externalIds":{"ArXiv":"2612.00002","ArXiv":"2612.00001"},'
        '"citationCount":0}'
    )
    duplicate_gh = (
        '{"full_name":"Other/Repo","full_name":"Limit/Repo","private":false,'
        '"visibility":"public","archived":true,"stargazers_count":1,'
        '"forks_count":0,"pushed_at":"2026-12-01T12:00:00Z"}'
    )
    surrogate_ss = (
        '{"externalIds":{"ArXiv":"2612.00006"},"citationCount":0,'
        '"other":"\\ud800","other":"ok"}'
    )
    surrogate_gh = (
        '{"full_name":"Limit/Repo","private":false,"visibility":"public",'
        '"archived":true,"stargazers_count":1,"forks_count":0,'
        '"pushed_at":"2026-12-01T12:00:00Z",'
        '"other":"\\ud800","other":"ok"}'
    )
    for raw in (duplicate_ss, surrogate_ss):
        for response in (
            ProviderResponse(status=200, body=raw.encode("utf-8")),
            ProviderResponse(status=200, body=raw),
            ProviderResponse(status=200, text=raw),
        ):
            outcome = classify_semantic_scholar_response(response, "2612.00001")
            assert outcome.outcome == "malformed"
            assert outcome.reason == "invalid_json"
            assert outcome.accepted is False
            assert outcome.value is None
    for raw in (duplicate_gh, surrogate_gh):
        for response in (
            ProviderResponse(status=200, body=raw.encode("utf-8")),
            ProviderResponse(status=200, body=raw),
            ProviderResponse(status=200, text=raw),
        ):
            outcome = classify_github_repository_response(response, "Limit/Repo")
            assert outcome.outcome == "malformed"
            assert outcome.reason == "invalid_json"
            assert outcome.accepted is False
    # Duplicate keys in nested objects and top-level objects are also rejected.
    nested = (
        '{"externalIds":{"ArXiv":"2612.00001","nested":{"k":1,"k":2}},'
        '"citationCount":0}'
    )
    top_dup = (
        '{"externalIds":{"ArXiv":"2612.00001"},"citationCount":0,"citationCount":0}'
    )
    for raw in (nested, top_dup):
        outcome = classify_semantic_scholar_response(
            ProviderResponse(status=200, body=raw), "2612.00001"
        )
        assert outcome.outcome == "malformed"
        assert outcome.accepted is False
