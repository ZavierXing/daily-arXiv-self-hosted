"""Focused regressions for code-review findings."""

from __future__ import annotations

import copy
import json
import sqlite3
import subprocess
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

import pytest

import test_authorization_manifest as auth_base
import test_identity_worker as wb
import test_quality_identity as qi
import test_quality_snapshot as qs
import test_semantic_scholar_enricher as s2
import test_storage_v6 as v6base
from acquisition.openalex import fetch_openalex_work
from acquisition.transport import HttpResponse
from quality.openalex import (
    OPENALEX_STATUS_FOUND,
    OpenAlexParseError,
    parse_openalex_work_record,
)
from quality.authorization import (
    AuthorizationManifestError,
    apply_authorization_manifest,
    check_claim_authorization,
    parse_authorization_manifest,
    validate_authorization_current,
)
from quality.identity import (
    _github_repository_keys,
    curated_publishable,
    pre_analysis_eligible,
    resolve_identity,
    select_publication_winner,
)
from quality.identity_models import IdentityContractError, canonical_arxiv_identity
from quality.identity_storage import (
    IdentityStorageError,
    record_identity_candidate_failure,
    persist_authorization_batch,
    revoke_authorization_batch,
)
from quality.models import MAX_OPERATIONAL_RETRY_AFTER_MS
from quality.screening import ScreeningInputError
from quality.screening_snapshot_queries import chunked_in_rows
from quality.semantic_scholar import (
    S2_STATUS_AUTH_FAILURE,
    S2_STATUS_CEILING_EXCEEDED,
    S2_STATUS_MISMATCHED,
    S2_STATUS_RATE_LIMITED,
    S2_STATUS_REDIRECT_REJECTED,
    S2_STATUS_TIMEOUT,
    S2_STATUS_VERIFIED,
    SemanticScholarIdentityOutcome,
    classify_semantic_scholar_identity_response,
    parse_semantic_scholar_retry_after_ms,
)
from quality.semantic_scholar_worker import (
    _candidate_metadata,
    _commit_cached_observation,
    _load_cached_observation,
)
from quality.scoring import DisplayThresholds, filter_for_display
from storage.db import write_tx
from storage.migrate import (
    MigrationError,
    _build_reference_db,
    _drop_displaced_or_drifted_indexes,
    _rebuild_generic,
    initialize_database,
)
from storage.schema import TARGET_TABLE_MAP, dumps_json_strict


def test_authorization_batch_requires_latest_resolution_and_allows_refresh_replay(
    tmp_path: Path,
) -> None:
    c, _, _ = auth_base.open_store(tmp_path, "latest_resolution_auth")
    try:
        seeded = auth_base.seed_paper(c, "2605.10001")
        auth = auth_base.authorization_for(
            seeded, batch_id="batch-refresh", report_id="report-refresh"
        )
        manifest = auth_base.manifest_for(
            [auth], batch_id="batch-refresh", report_id="report-refresh"
        )
        first = apply_authorization_manifest(
            c, manifest, now_ms=auth_base.NOW, registry=auth_base.REGISTRY
        )
        assert first == {"members_inserted": 1, "members_total": 1}
        new_id = auth_base.add_newer_resolution(
            c,
            seeded,
            observed_at=2100,
            evidence_fingerprint="sha256:" + "9" * 64,
        )
        replay = apply_authorization_manifest(
            c, manifest, now_ms=auth_base.NOW + 1, registry=auth_base.REGISTRY
        )
        assert replay == {"members_inserted": 0, "members_total": 1}
        member = c.execute(
            "SELECT resolution_id FROM quality_authorization_members WHERE batch_id='batch-refresh'"
        ).fetchone()
        assert int(member["resolution_id"]) == new_id

        ineligible = pre_analysis_eligible(
            seeded.metadata, auth_base.REGISTRY, [], evidence_cutoff_ms=1000
        )
        assert ineligible.eligible is False
        auth_base.add_newer_resolution(
            c,
            seeded,
            observed_at=2200,
            evidence_fingerprint="sha256:" + "8" * 64,
            eligibility=ineligible,
        )
        late = replace(
            auth, batch_id="batch-late", report_id="report-late"
        )
        with pytest.raises(IdentityStorageError) as exc_info:
            persist_authorization_batch(
                c,
                batch_id="batch-late",
                report_id="report-late",
                registry_snapshot_id=late.registry_snapshot_id,
                identity_rule_version=late.identity_rule_version,
                eligibility_rule_version=late.eligibility_rule_version,
                authorizations=[late],
                now_ms=auth_base.NOW,
            )
        assert exc_info.value.code == "ineligible_resolution"
    finally:
        c.close()


def test_resolution_trigger_rejects_json_coercions_and_migration_revalidates_rows(
    tmp_path: Path,
) -> None:
    c, db_path, store = v6base._fresh_v6(tmp_path, "trigger_shape")
    try:
        v6base._seed_paper_version(c, "2605.12345", 1)
        eligibility, _ = v6base._eligible_fixture()
        from quality.identity_storage import record_identity_resolution

        record_identity_resolution(c, eligibility, observed_at=1000)
        row = c.execute(
            "SELECT * FROM quality_identity_resolutions LIMIT 1"
        ).fetchone()
        columns = [key for key in row.keys() if key != "resolution_id"]
        base_payload = json.loads(row["resolution_json"])

        def insert_variant(payload: dict[str, Any], suffix: str) -> None:
            values = []
            for column in columns:
                if column == "resolution_json":
                    values.append(dumps_json_strict(payload))
                elif column == "evidence_fingerprint":
                    values.append("sha256:" + suffix * 64)
                else:
                    values.append(row[column])
            placeholders = ",".join("?" for _ in columns)
            quoted = ",".join(f'"{column}"' for column in columns)
            with pytest.raises(sqlite3.IntegrityError):
                with write_tx(c):
                    c.execute(
                        f"INSERT INTO quality_identity_resolutions ({quoted}) "
                        f"VALUES ({placeholders})",
                        tuple(values),
                    )

        integer_bool = copy.deepcopy(base_payload)
        integer_bool["matched_authors"][0]["qualifying"] = 1
        insert_variant(integer_bool, "1")
        empty_author = copy.deepcopy(base_payload)
        empty_author["matched_authors"][0]["author_id"] = ""
        insert_variant(empty_author, "2")
        string_element = copy.deepcopy(base_payload)
        string_element["matched_authors"] = ["not-an-object"]
        insert_variant(string_element, "3")
        bad_projects = copy.deepcopy(base_payload)
        bad_projects["matched_authors"][0]["project_ids"] = "not-an-array"
        insert_variant(bad_projects, "4")
    finally:
        c.close()

    c, db_path2, store2 = v6base._fresh_v6(tmp_path, "trigger_revalidate_migrate")
    try:
        v6base._seed_paper_version(c, "2605.12345", 1)
        eligibility, _ = v6base._eligible_fixture()
        record_identity_resolution(c, eligibility, observed_at=1000)
        row = c.execute(
            "SELECT * FROM quality_identity_resolutions LIMIT 1"
        ).fetchone()
        columns = [key for key in row.keys() if key != "resolution_id"]
        payload = json.loads(row["resolution_json"])
        payload["matched_authors"][0]["qualifying"] = 1
        values = []
        for column in columns:
            if column == "resolution_json":
                values.append(dumps_json_strict(payload))
            elif column == "evidence_fingerprint":
                values.append("sha256:" + "5" * 64)
            else:
                values.append(row[column])
    finally:
        c.close()

    raw = sqlite3.connect(str(db_path2))
    try:
        raw.executescript(
            "DROP TRIGGER trg_q_identity_res_invariants; "
            "DROP TRIGGER trg_q_identity_res_immutable;"
        )
        quoted = ",".join(f'"{column}"' for column in columns)
        placeholders = ",".join("?" for _ in columns)
        raw.execute(
            f"INSERT INTO quality_identity_resolutions ({quoted}) "
            f"VALUES ({placeholders})",
            tuple(values),
        )
        raw.commit()
    finally:
        raw.close()
    with pytest.raises(MigrationError, match="Invalid persisted identity resolution"):
        initialize_database(db_path=db_path2, store_dir=store2)


def test_canonical_arxiv_identity_rejects_urls_unicode_and_huge_versions() -> None:
    for bad in (
        "https://evil.example/foo/2605.12345v1",
        "２６０５.１２３４５",
        "2605.12345v01",
        "2605.12345v" + "9" * 5000,
    ):
        with pytest.raises(IdentityContractError):
            canonical_arxiv_identity(bad, 1)
    assert canonical_arxiv_identity("2605.12345", 1) == ("2605.12345", 1)


def test_worker_deadline_and_ceiling_accounting_does_not_degrade_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    c, _, _ = wb._new_store(tmp_path, "s2_deadline_rollback")
    try:
        with auth_base.write_tx(c):
            c.execute(
                """INSERT INTO quality_identity_provider_state (
                       provider, health, last_attempt_at, revision, updated_at,
                       consecutive_failures
                   ) VALUES ('semantic_scholar', 'ok', 400, 1, 500, 0)"""
            )
        before = dict(
            c.execute(
                "SELECT * FROM quality_identity_provider_state "
                "WHERE provider='semantic_scholar'"
            ).fetchone()
        )
        calls: list[Any] = []

        def forbidden(req: Any, timeout: int) -> HttpResponse:
            calls.append(req)
            return s2._s2_response(s2._s2_payload())

        values = iter([0.0, 0.0, 1.0, 1.0, 1.0])
        result = s2._run_s2(
            c,
            forbidden,
            monotonic=lambda: next(values),
            max_elapsed_ms=1,
        )
        after = dict(
            c.execute(
                "SELECT * FROM quality_identity_provider_state "
                "WHERE provider='semantic_scholar'"
            ).fetchone()
        )
        assert result.status == "partial"
        assert result.stopped_reason == "elapsed_ceiling"
        assert calls == []
        assert after == before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_provider_attempts"
        ).fetchone()[0] == 0
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "oa_deadline_rollback")
    try:
        with auth_base.write_tx(c):
            c.execute(
                """INSERT INTO quality_identity_provider_state (
                       provider, health, last_attempt_at, revision, updated_at,
                       consecutive_failures
                   ) VALUES ('openalex', 'ok', 400, 1, 500, 0)"""
            )
        before = dict(
            c.execute(
                "SELECT * FROM quality_identity_provider_state "
                "WHERE provider='openalex'"
            ).fetchone()
        )
        calls: list[Any] = []

        def forbidden_oa(req: Any, timeout: int) -> HttpResponse:
            calls.append(req)
            return wb._ok_response()

        values = iter([0.0, 0.0, 1.0, 1.0, 1.0])
        result = wb._run_worker(
            c,
            forbidden_oa,
            monotonic=lambda: next(values),
            max_elapsed_ms=1,
        )
        after = dict(
            c.execute(
                "SELECT * FROM quality_identity_provider_state "
                "WHERE provider='openalex'"
            ).fetchone()
        )
        assert result.status == "partial"
        assert result.stopped_reason == "elapsed_ceiling"
        assert calls == []
        assert after == before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "s2_ceiling_success_commit")
    try:
        outcome = SemanticScholarIdentityOutcome(
            status=S2_STATUS_CEILING_EXCEEDED,
            supplemental_status="error",
            reason="response_ceiling",
            sent=True,
            sent_count=1,
            received_at_ms=wb.NOW + 10,
        )
        adapter = type(
            "FakeAdapter",
            (),
            {"fetch": lambda self, *a, **kw: outcome},
        )()
        monkeypatch.setattr(
            "quality.semantic_scholar_worker._candidate_adapter",
            lambda **kwargs: (adapter, {"count": 1}),
        )
        result = s2._run_s2(c, wb._QueueTransport())
        state = c.execute(
            "SELECT * FROM quality_identity_provider_state WHERE provider='semantic_scholar'"
        ).fetchone()
        assert result.status == "partial"
        assert result.stopped_reason == "ceiling_exceeded"
        assert state["health"] == "ok"
        assert state["paused_until"] is None and state["retry_at"] is None
        assert c.execute(
            "SELECT outcome, error_class FROM quality_identity_provider_attempts "
            "WHERE provider='semantic_scholar'"
        ).fetchone()[:] == ("ceiling_exceeded", None)
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "s2_ceiling_rollback")
    try:
        with auth_base.write_tx(c):
            c.execute(
                """INSERT INTO quality_identity_provider_state (
                       provider, health, last_attempt_at, revision, updated_at,
                       consecutive_failures
                   ) VALUES ('semantic_scholar', 'ok', 400, 1, 500, 0)"""
            )
        before = dict(
            c.execute(
                "SELECT * FROM quality_identity_provider_state "
                "WHERE provider='semantic_scholar'"
            ).fetchone()
        )
        outcome = SemanticScholarIdentityOutcome(
            status=S2_STATUS_TIMEOUT,
            supplemental_status="error",
            reason="deadline_exceeded",
            sent=False,
            sent_count=0,
            received_at_ms=wb.NOW + 10,
        )
        adapter = type(
            "FakeAdapter",
            (),
            {"fetch": lambda self, *a, **kw: outcome},
        )()
        monkeypatch.setattr(
            "quality.semantic_scholar_worker._candidate_adapter",
            lambda **kwargs: (adapter, {"count": 0}),
        )
        result = s2._run_s2(c, wb._QueueTransport())
        after = dict(
            c.execute(
                "SELECT * FROM quality_identity_provider_state "
                "WHERE provider='semantic_scholar'"
            ).fetchone()
        )
        assert result.status == "partial"
        assert after == before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "oa_redirect_ceiling")
    try:
        path = (
            "/works?per-page=10&filter=doi%3A10.48550%2Farxiv."
            + wb.ARXIV_ID
        )
        transport = wb._QueueTransport(
            HttpResponse(
                status=302,
                headers={"Location": f"https://api.openalex.org{path}"},
                body=b"",
            ),
            wb._ok_response(),
        )
        result = wb._run_worker(c, transport, max_requests=1)
        state = c.execute(
            "SELECT * FROM quality_identity_provider_state WHERE provider='openalex'"
        ).fetchone()
        assert result.status == "partial"
        assert result.stopped_reason == "ceiling_exceeded"
        assert state["health"] == "ok"
        assert state["paused_until"] is None and state["retry_at"] is None
        assert c.execute(
            "SELECT outcome, error_class FROM quality_identity_provider_attempts "
            "WHERE provider='openalex'"
        ).fetchone()[:] == ("ceiling_exceeded", None)
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
        assert len(transport.calls) == 1
    finally:
        c.close()


def test_authorization_timestamp_empty_manifest_and_deep_json_guards(
    tmp_path: Path,
) -> None:
    c, _, _ = auth_base.open_store(tmp_path, "auth_guards")
    try:
        seeded = auth_base.seed_paper(c, "2605.10001")
        auth = auth_base.authorization_for(
            seeded, batch_id="batch-guard", report_id="report-guard"
        )
        assert validate_authorization_current(
            c, auth, now_ms=False, registry=auth_base.REGISTRY
        ) == (False, "invalid_timestamp")
        assert validate_authorization_current(
            c, auth, now_ms=None, registry=auth_base.REGISTRY  # type: ignore[arg-type]
        ) == (False, "invalid_timestamp")
        assert check_claim_authorization(
            c,
            arxiv_id=seeded.arxiv_id,
            version=1,
            analysis_profile=auth_base.PROFILE,
            now_ms=False,  # type: ignore[arg-type]
            registry=auth_base.REGISTRY,
        ) == (False, "invalid_timestamp")
        manifest = auth_base.manifest_for(
            [auth], batch_id="batch-guard", report_id="report-guard"
        )
        apply_authorization_manifest(
            c, manifest, now_ms=auth_base.NOW, registry=auth_base.REGISTRY
        )
        empty = auth_base.manifest_for(
            [], batch_id="batch-guard", report_id="report-guard"
        )
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(
                c, empty, now_ms=auth_base.NOW, registry=auth_base.REGISTRY
            )
        assert exc_info.value.code == "batch_member_mismatch"
        revoke_authorization_batch(c, "batch-guard", now_ms=auth_base.NOW + 1)
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(
                c, empty, now_ms=auth_base.NOW + 2, registry=auth_base.REGISTRY
            )
        assert exc_info.value.code == "batch_revoked"
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c,
                auth_base.manifest_for(
                    [], batch_id="empty-new", report_id="empty-new"
                ),
                now_ms=auth_base.NOW,
                active_registry_snapshot_id="sha256:" + "0" * 64,
                registry=auth_base.REGISTRY,
            )
    finally:
        c.close()

    nested = "[" * 5000 + "]" * 5000
    raw_manifest = (
        '{"schema_version":1,"batch_id":"b","report_id":"r",'
        f'"source":{{"x":{nested}}},"entries":[],'
        '"manifest_id":"manifest-v1-0000000000000000"}'
    )
    with pytest.raises(AuthorizationManifestError):
        parse_authorization_manifest(raw_manifest)
    from quality.screening_snapshot import _strict_json

    with pytest.raises(ScreeningInputError):
        _strict_json(nested, code="invalid_snapshot", field="deep")


def test_work_alignment_blank_names_and_truncated_extra_authors_conflict() -> None:
    registry = qi._fixture_registry()
    metadata = qi._metadata(authors=("   ",))
    work = qi._work(authors=(qi._work_author(name="---", author_id="A1001"),))
    resolution = resolve_identity(metadata, registry, [work])
    assert resolution.identity_status != "identity_verified"
    assert "metadata_author_name_missing" in resolution.reasons

    metadata2 = qi._metadata(authors=("Tri Dao",))
    work2 = qi._work(
        authors=(
            qi._work_author(name="Tri Dao", author_id="A1001"),
            qi._work_author(name="Other Author", author_id="A9999"),
        ),
        authors_truncated=True,
    )
    resolution2 = resolve_identity(metadata2, registry, [work2])
    assert resolution2.identity_status == "identity_conflict"
    assert "author_count_mismatch" in resolution2.conflicts


def test_semantic_scholar_403_classification_redirect_loop_and_retry_cap() -> None:
    def classify(response: Any):
        return classify_semantic_scholar_identity_response(
            response, s2.ARXIV_ID, s2.VERSION, now_ms=s2.NOW
        )

    auth = classify(
        s2._s2_response(
            status=403,
            headers={
                "X-RateLimit-Limit": "100",
                "X-RateLimit-Remaining": "99",
            },
            body=b"invalid api key",
        )
    )
    assert auth.status == S2_STATUS_AUTH_FAILURE
    rate = classify(
        s2._s2_response(
            status=403,
            headers={"X-RateLimit-Limit": "100", "X-RateLimit-Remaining": "0"},
        )
    )
    assert rate.status == S2_STATUS_RATE_LIMITED
    body_rate = classify(
        s2._s2_response(status=403, body=b"rate limit exceeded")
    )
    assert body_rate.status == S2_STATUS_RATE_LIMITED

    request_path = s2.semantic_scholar_identity_lookup_path(
        s2.ARXIV_ID, s2.VERSION
    )
    calls: list[Any] = []

    def loop_transport(req: Any, timeout_ms: int) -> HttpResponse:
        calls.append(req)
        return s2._s2_response(
            status=302,
            headers={"Location": f"https://api.semanticscholar.org{request_path}"},
            body=b"",
        )

    outcome = s2.fetch_semantic_scholar_identity(
        s2.ARXIV_ID,
        s2.VERSION,
        transport=loop_transport,
        config=s2.SemanticScholarConfig(max_redirects=4),
        clock=lambda: s2.NOW,
        monotonic=lambda: 0.0,
    )
    assert outcome.status == S2_STATUS_REDIRECT_REJECTED
    assert outcome.reason == "redirect_loop"
    assert len(calls) == 1

    assert (
        parse_semantic_scholar_retry_after_ms({"Retry-After": "2592000"})
        == MAX_OPERATIONAL_RETRY_AFTER_MS
    )
    assert parse_semantic_scholar_retry_after_ms(
        {"Retry-After": "999999999999"}
    ) is None


def test_s2_worker_toctou_and_cached_stale_metadata(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "s2_toctou")
    try:
        metadata = s2.load_current_verified_metadata(c, wb.ARXIV_ID, 1)
        assert metadata is not None
        fp = s2.metadata_observation_fingerprint(metadata)
        record_identity_candidate_failure(
            c,
            "semantic_scholar",
            wb.ARXIV_ID,
            1,
            fp,
            fetch_token=1,
            outcome="http_error",
            error_class="http_error",
            now_ms=wb.NOW,
            terminal=False,
            retry_at=None,
        )

        def concurrent_response(req: Any, timeout: int) -> HttpResponse:
            del req, timeout
            record_identity_candidate_failure(
                c,
                "semantic_scholar",
                wb.ARXIV_ID,
                1,
                fp,
                fetch_token=None,
                outcome="malformed",
                error_class="malformed",
                now_ms=wb.NOW + 1,
                terminal=False,
                retry_at=None,
            )
            return s2._s2_response(status=400, body=b"")

        result = s2._run_s2(c, wb._QueueTransport(concurrent_response))
        assert result.candidates_failed_terminal == 1
        assert result.outcomes[0].outcome == "candidate_terminal"
        attempt = s2.get_identity_candidate_attempt(
            c, "semantic_scholar", wb.ARXIV_ID, 1, fp
        )
        assert attempt is not None and attempt.attempts == 3 and attempt.terminal
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "s2_cached_stale")
    try:
        s2._seed_openalex(c)
        s2._run_s2(c, wb._QueueTransport(s2._s2_response(s2._s2_payload())))
        candidate = _candidate_metadata(c, wb.ARXIV_ID, 1)
        assert candidate is not None
        config = s2._s2_config()
        cached = _load_cached_observation(
            c, candidate, now_ms=wb.NOW + 20, ttl_ms=config.ttl_ms
        )
        assert cached is not None
        resolution_count = c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions"
        ).fetchone()[0]
        with auth_base.write_tx(c):
            c.execute(
                "UPDATE paper_versions SET title='Changed Title' "
                "WHERE arxiv_id=? AND version=1",
                (wb.ARXIV_ID,),
            )
        outcome, written = _commit_cached_observation(
            c,
            candidate=candidate,
            registry=s2.REGISTRY,
            cached=cached,
            config=config,
        )
        assert outcome.outcome == "stale_metadata"
        assert written == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions"
        ).fetchone()[0] == resolution_count
    finally:
        c.close()


def test_cutoff_metadata_loading_and_resolution_observed_at(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "cutoff_metadata", seed=False)
    try:
        wb._seed_metadata(
            c,
            wb.ARXIV_ID,
            1,
            fetch_token=1,
            revision=1,
            observed_at=1000,
        )
        wb._seed_metadata(
            c,
            wb.ARXIV_ID,
            1,
            fetch_token=2,
            revision=2,
            observed_at=3000,
        )
        from quality.identity_worker import _load_verified_metadata

        old = _load_verified_metadata(c, wb.ARXIV_ID, 1, as_of_ms=2000)
        assert old.metadata.fetch_token == 1
        s2_candidate = _candidate_metadata(c, wb.ARXIV_ID, 1, as_of_ms=2000)
        assert s2_candidate is not None
        assert s2_candidate.metadata.fetch_token == 1
    finally:
        c.close()


def test_snapshot_s2_attempt_isolation_chunking_and_relevance_guards(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = qs.build_snapshot_fixture(tmp_path)
    variant = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "s2_attempt_variant",
        """
        DELETE FROM quality_identity_observations WHERE arxiv_id='2605.50005';
        INSERT INTO quality_identity_observations (
            arxiv_id, version, provider, fetch_token, observed_at, source,
            source_version, identity_provenance, normalized_payload_json
        ) VALUES ('2605.50005', 1, 'semantic_scholar', 900, 1000,
                  'semantic_scholar', 'semantic_scholar_graph_v1',
                  'verified_exact', '{}');
        INSERT INTO quality_identity_provider_attempts (
            provider, fetch_token, outcome, error_class, received_at,
            pause_until, retry_at, revision
        ) VALUES ('semantic_scholar', 900, 'verified', NULL, 1000, NULL, NULL, 900);
        """,
    )
    run = qs._run_snapshot(tmp_path, variant, output_name="s2_attempt_out")
    paper = next(
        item for item in run.report["papers"] if item["arxiv_id"] == "2605.50005"
    )
    version = paper["versions"][0]
    assert version["lookup"]["attempted"] is False
    assert version["lookup"]["attempt_records"] == 0
    assert any(
        attempt["provider"] == "semantic_scholar"
        for attempt in version["attempts"]
    )

    legacy_rel = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "legacy_relevance_variant",
        """
        UPDATE analysis_results
        SET payload_json='{"legacy_relevance_exact": 1.5}'
        WHERE arxiv_id='2605.50001' AND version=1 AND analysis_profile='current';
        """,
    )
    relevance_run = qs._run_snapshot(
        tmp_path, legacy_rel, output_name="legacy_relevance_out"
    )
    p1 = next(
        item for item in relevance_run.report["papers"]
        if item["arxiv_id"] == "2605.50001"
    )
    assert p1["versions"][0]["analysis_results"][0]["relevance"] == 1.5

    inf_variant = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "inf_relevance_variant",
        """
        UPDATE analysis_results SET relevance=9e999
        WHERE arxiv_id='2605.50001' AND version=1 AND analysis_profile='current';
        """,
    )
    with pytest.raises(ScreeningInputError, match="invalid relevance"):
        qs._run_snapshot(tmp_path, inf_variant, output_name="inf_relevance_out")

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 4)
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        conn.executemany(
            "INSERT INTO items (id) VALUES (?)", [(i,) for i in range(20)]
        )
        rows = chunked_in_rows(
            conn,
            "SELECT id FROM items WHERE id IN ({placeholders})",
            tuple(range(20)),
            chunk_size=3,
        )
        assert sorted(int(row["id"]) for row in rows) == list(range(20))
    finally:
        conn.close()


def test_identity_github_keys_profiles_and_tie_observation_determinism() -> None:
    assert _github_repository_keys("github.com/Owner/Repo") == {"owner/repo"}
    assert _github_repository_keys("https://github.com:443/Owner/Repo") == {
        "owner/repo"
    }
    assert _github_repository_keys(
        "https://evil.example/?u=https://github.com/Dao-AILab/flash-attention"
    ) == set()
    assert _github_repository_keys(
        "https://github.com/Dao-AILab/../flash-attention"
    ) == set()

    candidates = [
        qi.AnalysisCandidate(qi.ARXIV_ID, 1, "a", "INCLUDE", 9, 10),
        qi.AnalysisCandidate(qi.ARXIV_ID, 1, "b", "INCLUDE", 9, 10),
    ]
    winner = select_publication_winner(
        candidates,
        current_profile="current",
        legacy_profiles=("a", "b", "a"),
    )
    assert winner is not None and winner.analysis_profile == "a"
    with pytest.raises(IdentityContractError):
        select_publication_winner(
            candidates, current_profile="current", legacy_profiles="ab"
        )
    with pytest.raises(IdentityContractError):
        curated_publishable(
            candidates[0],
            qi._metadata(),
            qi._fixture_registry(),
            [qi._work()],
            legacy_profiles="ab",
        )

    registry = qi._fixture_registry()
    metadata = qi._metadata()
    obs_a = qi._work(
        observation_id=301,
        fetch_token=1,
        authors=(qi._work_author(name="Tri Dao", author_id="A1001"),),
    )
    obs_b = qi._work(
        observation_id=302,
        fetch_token=2,
        authors=(qi._work_author(name="TRI DAO", author_id="A1001"),),
    )
    first = resolve_identity(metadata, registry, [obs_a, obs_b])
    second = resolve_identity(metadata, registry, [obs_b, obs_a])
    assert first.resolution_fingerprint == second.resolution_fingerprint
    assert first.matched_authors == second.matched_authors


def test_migrate_case_variant_cleanup_and_generic_sequence_preservation(
    tmp_path: Path,
) -> None:
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    ref = _build_reference_db()
    try:
        c.executescript(
            """
            CREATE TABLE "QUALITY_IDENTITY_OBSERVATIONS" (source TEXT);
            CREATE INDEX extraneous_case_idx
            ON "QUALITY_IDENTITY_OBSERVATIONS"(source);
            CREATE TRIGGER extraneous_case_trigger
            AFTER INSERT ON "QUALITY_IDENTITY_OBSERVATIONS"
            BEGIN SELECT 1; END;
            """
        )
        _drop_displaced_or_drifted_indexes(
            c, ref, {"quality_identity_observations": "ALTER"}
        )
        assert c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' "
            "AND name='extraneous_case_idx'"
        ).fetchone() is None
        assert c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='trigger' "
            "AND name='extraneous_case_trigger'"
        ).fetchone() is None
    finally:
        ref.close()
        c.close()

    c2, _, _ = v6base._fresh_v6(tmp_path, "sequence_preserve")
    try:
        v6base._seed_paper_version(c2, "2605.12345", 1)
        eligibility, _ = v6base._eligible_fixture()
        from quality.identity_storage import record_identity_resolution

        first_id = record_identity_resolution(c2, eligibility, observed_at=1000)
        second_id = record_identity_resolution(
            c2,
            eligibility,
            observed_at=1001,
            evidence_fingerprint="sha256:" + "7" * 64,
        )
        assert second_id == first_id + 1
        c2.execute(
            "DELETE FROM quality_identity_resolutions WHERE resolution_id=?",
            (second_id,),
        )
        assert c2.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='quality_identity_resolutions'"
        ).fetchone()[0] >= second_id
        spec = TARGET_TABLE_MAP["quality_identity_resolutions"]
        with write_tx(c2):
            _rebuild_generic(c2, spec)
        third_id = record_identity_resolution(
            c2,
            eligibility,
            observed_at=1002,
            evidence_fingerprint="sha256:" + "6" * 64,
        )
        assert third_id > second_id
    finally:
        c2.close()


def test_consumer_exit_held_after_successful_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import test_consumer_authorization as ca
    from consumer.config import ConsumerConfig
    from consumer.consumer import JobSuccessOutput, run_consumer_once

    store = tmp_path / "consumer_held_after_batch"
    store.mkdir()
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    c = auth_base.conn(db_path=db_path, store_dir=store)
    try:
        approved = auth_base.seed_paper(c, "2605.10001", fetch_token=1)
        auth = auth_base.authorization_for(
            approved, batch_id="batch-run", report_id="report-run"
        )
        apply_authorization_manifest(
            c,
            auth_base.manifest_for(
                [auth], batch_id="batch-run", report_id="report-run"
            ),
            now_ms=ca.NOW,
            registry=auth_base.REGISTRY,
        )
        ca.add_job(c, approved.arxiv_id, created_at=10)
        held = auth_base.seed_paper(c, "2605.10002", fetch_token=2)
        ca.add_job(
            c,
            held.arxiv_id,
            status="RETRY_WAIT",
            next_retry_at=ca.NOW - 1,
            attempt_count=1,
            created_at=20,
        )
    finally:
        c.close()

    monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "1800")
    monkeypatch.setenv("QUOTA_COOLDOWN", "600")
    cfg = ConsumerConfig(
        analysis_profile=ca.PROFILE,
        focus_text="focus",
        focus_hash="f" * 32,
        prompt_version="p1",
        authorization_enforcement=True,
        authorization_registry_path=str(ca.REGISTRY_PATH),
    )

    def runner(jobs, hb):
        del hb
        return [
            JobSuccessOutput(
                job_id=jobs[0].job_id,
                input_hash="ih",
                prompt_version="p1",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
        ]

    report = run_consumer_once(
        db_path=db_path,
        store_dir=store,
        data_dir=tmp_path / "data",
        assets_dir=tmp_path / "assets",
        config=cfg,
        runner=runner,
        now_ms_fn=lambda: ca.NOW,
        now_mono_fn=lambda: 0.0,
    )
    assert report.batches_run == 1
    assert report.status == "held"
    c = auth_base.conn(db_path=db_path, store_dir=store)
    try:
        next_run = c.execute(
            "SELECT next_run_at FROM consumer_state WHERE id=1"
        ).fetchone()[0]
        assert int(next_run) >= ca.NOW + 1_800_000
    finally:
        c.close()


def test_provider_parser_adapter_edge_guards() -> None:
    work = wb._work_payload()
    work["doi"] = "https://doi.org/10.48550/arxiv.2605.99999"
    work["ids"] = {
        "openalex": work["id"],
        "doi": "https://doi.org/10.48550/arxiv.2605.12345",
    }
    with pytest.raises(OpenAlexParseError) as exc_info:
        parse_openalex_work_record(work)
    assert exc_info.value.code == "conflicting_doi"

    openalex_body = json.dumps(
        {"meta": {"count": 1}, "results": [wb._work_payload()]}
    ).encode("utf-8")
    oa_outcome = fetch_openalex_work(
        wb.ARXIV_ID,
        1,
        transport=lambda req, timeout: HttpResponse(
            status=200, body=openalex_body, text=""
        ),
        clock=lambda: wb.NOW,
        monotonic=lambda: 0.0,
    )
    assert oa_outcome.status == OPENALEX_STATUS_FOUND

    s2_body = json.dumps(s2._s2_payload()).encode("utf-8")
    s2_outcome = s2.fetch_semantic_scholar_identity(
        s2.ARXIV_ID,
        s2.VERSION,
        transport=lambda req, timeout: HttpResponse(
            status=200, body=s2_body, text=""
        ),
        clock=lambda: s2.NOW,
        monotonic=lambda: 0.0,
    )
    assert s2_outcome.status == S2_STATUS_VERIFIED


def test_docs_and_frontend_review_fixes(tmp_path: Path) -> None:
    for doc in (
        "docs/rollout-runbook.md",
        "docs/GUIDE.md",
        "docs/GUIDE.zh-CN.md",
    ):
        text = Path(doc).read_text(encoding="utf-8")
        assert "arxiv-consumer-scheduler.timer" in text
        assert "arxiv-consumer-boot.timer" in text
        assert "arxiv-retention.timer" in text

    node = subprocess.run(["node", "--version"], capture_output=True, text=True)
    assert node.returncode == 0
    script = Path(tmp_path) / "check_stats.js"
    script.write_text(
        """
const fs = require('fs');
const vm = require('vm');
let src = fs.readFileSync(process.argv[2], 'utf8');
src = src.replace(/global\\.StatsView = \\{[^;]*\\};/,
  'global.StatsView = { _fallbackLegacyParse: fallbackLegacyParse, _toStatPaper: toStatPaper };');
const sandbox = { I18n: { t: (k) => k, category: (c) => c }, console };
sandbox.window = sandbox;
vm.runInNewContext(src, sandbox);
const parsed = sandbox.StatsView._fallbackLegacyParse(JSON.stringify({
  id: '2605.12345', title: 'T', summary: 'S', categories: ['cs.LG'],
  trend_tags: ['tag-a'], relevance_score: 7
}), '2026-12-10');
const paper = sandbox.StatsView._toStatPaper(parsed[0]);
if (paper.tags.length !== 1 || paper.tags[0] !== 'tag-a' || paper.score !== 7) {
  throw new Error(JSON.stringify(paper));
}
""",
        encoding="utf-8",
    )
    result = subprocess.run(
        ["node", str(script), "js/statistic.js"],
        cwd=Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    app = Path("js/app.js").read_text(encoding="utf-8")
    assert "effective = hasCuratedPapers() ? 'relevance' : 'quality';" in app
    assert "function fmtDate(d) { return esc(d || ''); }" in app
    curated = Path("js/curated.js").read_text(encoding="utf-8")
    assert "ai.tldr" in curated
