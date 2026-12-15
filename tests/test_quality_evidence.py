"""Offline tests for source-backed evidence contracts, eligibility, storage, and retention."""

from __future__ import annotations

import ast
import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from quality.eligibility import FreshnessPolicy
from quality.models import (
    CITATION_ACCEPTED,
    GITHUB_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.outcomes import (
    ProviderResponse,
    canonical_repository_from_identity,
    classify_github_repository_response,
    classify_semantic_scholar_response,
    parse_github_declarations,
    parse_github_declarations_from_fields,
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
from storage.db import conn, write_tx
from storage.migrate import (
    _build_reference_db,
    _validate_target_schema,
    initialize_database,
)
from storage.schema import TARGET_TABLES, dumps_json_strict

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


def _validated_store(isolated_env: dict[str, Path]) -> sqlite3.Connection:
    initialize_database(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    return conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])


def _ss_ok(arxiv_id: str, count: Any) -> ProviderResponse:
    return ProviderResponse(
        status=200,
        body={"externalIds": {"ArXiv": arxiv_id}, "citationCount": count},
    )


def _gh_ok(full_name: str, **overrides: Any) -> ProviderResponse:
    payload: dict[str, Any] = {
        "full_name": full_name,
        "stargazers_count": 120,
        "forks_count": 15,
        "archived": False,
        "pushed_at": "2026-12-01T12:00:00Z",
    }
    payload.update(overrides)
    return ProviderResponse(status=200, body=payload)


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
            "quality_repository_declarations",
            "quality_repository_attempts",
            "quality_repository_observations",
            "quality_citation_attempts",
            "quality_citation_observations",
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
            "quality_provider_state",
            "quality_state",
        ):
            raw.execute(f"DROP TABLE {name}")
        raw.commit()
    finally:
        raw.close()

    rep_upgrade = initialize_database(db_path=db_path, store_dir=store_dir)
    for name in (
        "quality_state",
        "quality_provider_state",
        "quality_arxiv_metadata_attempts",
        "quality_arxiv_metadata_observations",
        "quality_repository_declarations",
        "quality_repository_observations",
        "quality_repository_attempts",
        "quality_citation_observations",
        "quality_citation_attempts",
    ):
        assert rep_upgrade.actions[name] == "CREATE"

    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        _seed_paper(c, "2612.90001")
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
    finally:
        c.close()

    rep3 = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep3.actions.values())


def test_semantic_scholar_request_and_response_fixtures() -> None:
    assert (
        semantic_scholar_lookup_path("2612.12345v3")
        == "/graph/v1/paper/arXiv:2612.12345?fields=externalIds,citationCount"
    )
    with pytest.raises(ValueError):
        semantic_scholar_lookup_path("not-an-id")

    zero = classify_semantic_scholar_response(_ss_ok("2612.12345", 0), "2612.12345")
    assert zero.outcome == CITATION_ACCEPTED
    assert zero.accepted is True and zero.value == 0
    assert zero.returned_arxiv_id == "2612.12345"

    positive = classify_semantic_scholar_response(_ss_ok("2612.12345v2", 42), "2612.12345")
    assert positive.outcome == CITATION_ACCEPTED and positive.value == 42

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

    requested = canonical_repository_from_identity("Foo/Bar")
    assert requested is not None and requested.key == "foo/bar"
    assert canonical_repository_from_identity("https://github.com/Foo/Bar") is not None
    assert canonical_repository_from_identity("https://evil.example/Foo/Bar") is None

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
    assert forbidden.outcome == "inaccessible" and forbidden.reason == "forbidden"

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
        no_v0 = record_arxiv_metadata_observation(
            c, arxiv_id="2612.91002", version=0, now_ms=NOW, comments="x"
        )
        assert no_v0.accepted is False and no_v0.outcome == "no_arxiv_version"
        assert list_arxiv_metadata_observations(c, "2612.91002", 0) == []

        token = allocate_fetch_token(c, NOW + 1)
        first = record_arxiv_metadata_observation(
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
        duplicate = record_arxiv_metadata_observation(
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

        # A repository link in the version summary is also an explicit version declaration.
        record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.91003",
            version=1,
            now_ms=NOW + 4,
            comments=None,
        )
        summary_ev = project_paper_evidence(
            c, arxiv_id="2612.91003", version=1, now_ms=NOW + 5
        )
        assert [r["repo_key"] for r in summary_ev["repositories"]] == ["summary/link"]

        # Missing subjects never create rows.
        missing_paper = record_arxiv_metadata_observation(
            c, arxiv_id="2612.99999", version=1, now_ms=NOW, comments="x"
        )
        assert missing_paper.subject_missing is True
        missing_version = record_arxiv_metadata_observation(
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
        record_arxiv_metadata_observation(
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

        token_a = allocate_fetch_token(c, NOW + 10)
        out_a = classify_github_repository_response(
            _gh_ok("Org/Public", stargazers_count=12, forks_count=3), repo_a
        )
        commit_repository_outcome(
            c, repo_key="Org/Public", outcome=out_a, now_ms=NOW + 11, fetch_token=token_a
        )
        token_b = allocate_fetch_token(c, NOW + 12)
        out_b = classify_github_repository_response(
            _gh_ok("Org/Archived", archived=True), repo_b
        )
        commit_repository_outcome(
            c, repo_key="Org/Archived", outcome=out_b, now_ms=NOW + 13, fetch_token=token_b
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
            c, repo_key="Org/Public", outcome=gone, now_ms=NOW + 31, fetch_token=gone_token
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
            c, repo_key="Org/Public", outcome=timeout, now_ms=NOW + 41, fetch_token=timeout_token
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
            c, repo_key="Org/Public", outcome=restored, now_ms=NOW + 51, fetch_token=restored_token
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
        record_arxiv_metadata_observation(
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

        # Re-adding the declaration restores eligibility from the still-fresh observation.
        readd_token = allocate_fetch_token(c, NOW + 80)
        record_arxiv_metadata_observation(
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
        record_arxiv_metadata_observation(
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
        record_repository_observation(
            c, repo_key="X/Y", now_ms=1000, stars=5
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
        record_arxiv_metadata_observation(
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
        record_repository_observation(
            c, repo_key="X/Y", now_ms=2000, stars=9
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
        record_arxiv_metadata_observation(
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
        record_repository_observation(
            c, repo_key="A/B", now_ms=NOW, archived=False, stars=0, forks=0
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
        record_arxiv_metadata_observation(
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
        record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.97002",
            version=1,
            now_ms=now - 9_000,
            comments="Code: https://github.com/Second/Expired",
        )
        # Surviving paper declares the shared repository.
        record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.97003",
            version=1,
            now_ms=now - 8_000,
            comments="Code: https://github.com/Shared/Repo",
        )
        for repo in ("Unique/Expired", "Shared/Repo", "Second/Expired"):
            record_repository_observation(
                c, repo_key=repo, now_ms=now - 7_000, stars=11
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
