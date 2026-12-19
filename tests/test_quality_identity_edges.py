from __future__ import annotations

from dataclasses import replace

import pytest

import test_quality_identity as base
from quality.identity import (
    IDENTITY_STATUS_CONFLICT,
    IDENTITY_STATUS_UNVERIFIED,
    IDENTITY_STATUS_VERIFIED,
    PROVIDER_OPENALEX,
    PROVIDER_SEMANTIC_SCHOLAR,
    AnalysisCandidate,
    AuthorizationError,
    IdentityContractError,
    PaperMetadata,
    WorkInstitution,
    WorkObservation,
    analysis_authorized,
    build_analysis_authorization,
    canonical_arxiv_doi,
    curated_publishable,
    evaluate_curated_publication,
    normalize_doi,
    pre_analysis_eligible,
    resolve_identity,
    work_observation_payload_hash,
)

ARXIV_ID = base.ARXIV_ID
ARXIV_DOI = base.ARXIV_DOI
TITLE = base.TITLE
_fixture_registry = base._fixture_registry
_metadata = base._metadata
_work = base._work
_work_author = base._work_author


def test_doi_validation_conflicting_arxiv_aliases_and_placeholders() -> None:
    registry = _fixture_registry()
    wrong_base_work = _work(
        doi="10.48550/arxiv.2605.99999",
        linked_dois=("10.1000/a",),
    )
    probe_metadata = _metadata(doi="10.1000/a")
    probe = resolve_identity(probe_metadata, registry, [wrong_base_work])
    assert probe.identity_status == IDENTITY_STATUS_CONFLICT
    assert "arxiv_doi_conflict" in probe.conflicts
    assert pre_analysis_eligible(
        probe_metadata, registry, [wrong_base_work]
    ).eligible is False
    winner = AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 1)
    assert curated_publishable(
        winner, probe_metadata, registry, [wrong_base_work]
    ) is False
    with pytest.raises(AuthorizationError) as exc_info:
        build_analysis_authorization(
            probe_metadata,
            registry,
            [wrong_base_work],
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )
    assert exc_info.value.code == "ineligible_for_authorization"

    mixed_links = resolve_identity(
        _metadata(),
        registry,
        [
            _work(
                linked_dois=(
                    ARXIV_DOI,
                    "10.48550/arxiv.2605.99999",
                )
            )
        ],
    )
    assert mixed_links.identity_status == IDENTITY_STATUS_CONFLICT
    assert "arxiv_doi_conflict" in mixed_links.conflicts
    assert curated_publishable(
        winner,
        _metadata(),
        registry,
        [
            _work(
                linked_dois=(
                    ARXIV_DOI,
                    "10.48550/arxiv.2605.99999",
                )
            )
        ],
    ) is False

    wrong_metadata_doi = resolve_identity(
        _metadata(doi="10.48550/arxiv.2605.99999"),
        registry,
        [_work()],
    )
    assert wrong_metadata_doi.identity_status == IDENTITY_STATUS_CONFLICT
    assert "arxiv_doi_conflict" in wrong_metadata_doi.conflicts

    placeholder_metadata = _metadata(doi="n/a")
    placeholder_work = _work(doi="n/a", linked_dois=("n/a",))
    assert normalize_doi("n/a") == ""
    assert normalize_doi("10.0000/0000") == ""
    assert normalize_doi("10.1000/a") == "10.1000/a"
    placeholder = resolve_identity(
        placeholder_metadata, registry, [placeholder_work]
    )
    assert placeholder.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_doi_missing" in placeholder.reasons
    assert pre_analysis_eligible(
        placeholder_metadata, registry, [placeholder_work]
    ).eligible is False
    assert curated_publishable(
        winner, placeholder_metadata, registry, [placeholder_work]
    ) is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            placeholder_metadata,
            registry,
            [placeholder_work],
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )

    valid_journal_metadata = _metadata(doi="10.1000/journal.123")
    valid_journal_work = _work(linked_dois=("10.1000/journal.123",))
    valid_journal = resolve_identity(
        valid_journal_metadata, registry, [valid_journal_work]
    )
    assert valid_journal.identity_status == IDENTITY_STATUS_VERIFIED
    assert (
        valid_journal.method
        == "openalex_work_journal_doi_alias_authorships"
    )
    assert pre_analysis_eligible(
        valid_journal_metadata, registry, [valid_journal_work]
    ).eligible is True
    assert curated_publishable(
        winner, valid_journal_metadata, registry, [valid_journal_work]
    ) is True


def test_work_evidence_version_binding_and_required_provenance() -> None:
    registry = _fixture_registry()
    metadata_v1 = _metadata(version=1)
    metadata_v2 = _metadata(version=2)
    work_v1 = _work(version=1)
    work_v2 = replace(work_v1, version=2)

    assert work_observation_payload_hash(work_v1) != work_observation_payload_hash(work_v2)
    assert ARXIV_DOI == canonical_arxiv_doi(ARXIV_ID)
    assert "v2" not in ARXIV_DOI
    assert pre_analysis_eligible(metadata_v2, registry, [work_v2]).eligible is True

    reused_v1 = resolve_identity(metadata_v2, registry, [work_v1])
    assert reused_v1.identity_status == IDENTITY_STATUS_CONFLICT
    assert "work_envelope_mismatch" in reused_v1.conflicts
    assert pre_analysis_eligible(metadata_v2, registry, [work_v1]).eligible is False
    assert curated_publishable(
        AnalysisCandidate(ARXIV_ID, 2, "current", "INCLUDE", 9, 1),
        metadata_v2,
        registry,
        [work_v1],
    ) is False
    failed_current = evaluate_curated_publication(
        [
            AnalysisCandidate(ARXIV_ID, 2, "current", "INCLUDE", 9, 20),
            AnalysisCandidate(ARXIV_ID, 1, "legacy", "INCLUDE", 8, 10),
        ],
        registry=registry,
        metadata_by_version={
            (ARXIV_ID, 1): metadata_v1,
            (ARXIV_ID, 2): metadata_v2,
        },
        observations_by_version={
            (ARXIV_ID, 1): [work_v1],
            (ARXIV_ID, 2): [work_v1],
        },
        current_profile="current",
        legacy_profiles=("legacy",),
        decisions=("INCLUDE",),
    )
    assert failed_current.publishable is False
    assert failed_current.winner is not None
    assert failed_current.winner.version == 2
    assert "work_envelope_mismatch" in failed_current.reasons

    omitted_metadata = PaperMetadata(
        arxiv_id=ARXIV_ID,
        version=1,
        title=TITLE,
        summary="A systems paper.",
        authors=("Tri Dao",),
    )
    omitted_eligibility = pre_analysis_eligible(
        omitted_metadata, registry, [work_v1]
    )
    assert omitted_eligibility.eligible is False
    assert "metadata_not_verified_exact" in omitted_eligibility.reasons

    missing_metadata_identity = replace(
        metadata_v1,
        observation_id=None,
        fetch_token=None,
    )
    missing_identity_eligibility = pre_analysis_eligible(
        missing_metadata_identity, registry, [work_v1]
    )
    assert missing_identity_eligibility.eligible is False
    assert "metadata_observation_identity_missing" in missing_identity_eligibility.reasons
    for bad_observation_id in ("", "   "):
        bad_metadata_id = replace(metadata_v1, observation_id=bad_observation_id)
        assert pre_analysis_eligible(
            bad_metadata_id, registry, [work_v1]
        ).eligible is False
        bad_work_id = replace(work_v1, observation_id=bad_observation_id)
        assert pre_analysis_eligible(
            metadata_v1, registry, [bad_work_id]
        ).eligible is False

    omitted_work = WorkObservation(
        provider=PROVIDER_OPENALEX,
        work_id="W1",
        title=TITLE,
        authors=(_work_author(),),
        linked_dois=(ARXIV_DOI,),
    )
    omitted_work_eligibility = pre_analysis_eligible(
        metadata_v1, registry, [omitted_work]
    )
    assert omitted_work_eligibility.eligible is False
    assert "work_observation_not_verified_exact" in omitted_work_eligibility.reasons

    missing_work_identity = replace(
        work_v1,
        observation_id=None,
        fetch_token=None,
    )
    missing_work_identity_eligibility = pre_analysis_eligible(
        metadata_v1, registry, [missing_work_identity]
    )
    assert missing_work_identity_eligibility.eligible is False
    assert "work_observation_identity_missing" in missing_work_identity_eligibility.reasons

    missing_work_scope = replace(work_v1, arxiv_id=None, version=None)
    missing_scope_eligibility = pre_analysis_eligible(
        metadata_v1, registry, [missing_work_scope]
    )
    assert missing_scope_eligibility.eligible is False
    assert "work_envelope_missing" in missing_scope_eligibility.reasons
    for one_sided in (
        replace(work_v1, arxiv_id=ARXIV_ID, version=None),
        replace(work_v1, arxiv_id=None, version=1),
    ):
        one_sided_eligibility = pre_analysis_eligible(
            metadata_v1, registry, [one_sided]
        )
        assert one_sided_eligibility.eligible is False
        assert "work_envelope_missing" in one_sided_eligibility.reasons
    for invalid_envelope in (
        replace(work_v1, arxiv_id="not-an-id", version=1),
        replace(work_v1, arxiv_id=f"{ARXIV_ID}v2v3", version=3),
    ):
        invalid_envelope_result = resolve_identity(
            metadata_v1, registry, [invalid_envelope]
        )
        assert invalid_envelope_result.identity_status == IDENTITY_STATUS_UNVERIFIED
        assert "work_envelope_invalid" in invalid_envelope_result.reasons
        assert pre_analysis_eligible(
            metadata_v1, registry, [invalid_envelope]
        ).eligible is False
    valid_auth = build_analysis_authorization(
        metadata_v1,
        registry,
        [work_v1],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
    )
    assert analysis_authorized(
        metadata_v1,
        registry,
        [replace(work_v1, arxiv_id="not-an-id", version=1)],
        valid_auth,
        trusted_authorization=valid_auth,
        analysis_profile="current",
    ) is False

    undated_work = replace(work_v1, observed_at=None)
    undated_eligibility = pre_analysis_eligible(
        metadata_v1, registry, [undated_work], evidence_cutoff_ms=1000
    )
    assert undated_eligibility.eligible is False
    assert "work_observation_undated" in undated_eligibility.reasons

    undated_metadata = replace(metadata_v1, observed_at=None)
    undated_metadata_eligibility = pre_analysis_eligible(
        undated_metadata, registry, [work_v1], evidence_cutoff_ms=1000
    )
    assert undated_metadata_eligibility.eligible is False
    assert "metadata_observation_undated" in undated_metadata_eligibility.reasons


def test_analysis_authorization_requires_trusted_exact_membership() -> None:
    registry = _fixture_registry()
    metadata = _metadata()
    work = _work()
    authorization = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
        expires_at_ms=1200,
    )

    def authorized(submitted, trusted, *, profile="current", now_ms=1000):
        return analysis_authorized(
            metadata,
            registry,
            [work],
            submitted,
            trusted_authorization=trusted,
            analysis_profile=profile,
            now_ms=now_ms,
        )

    assert authorized(authorization, authorization) is True
    assert authorized(
        replace(authorization, expires_at_ms=None), authorization, now_ms=1300
    ) is False
    assert authorized(authorization, authorization, now_ms=1300) is False
    assert authorized(authorization, authorization, now_ms=None) is False
    assert authorized(authorization, None) is False

    nonexpiring = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
    )
    assert authorized(nonexpiring, nonexpiring, now_ms=5000) is True
    for field, value in (
        ("batch_id", "other-batch"),
        ("report_id", "other-report"),
        ("analysis_profile", "new"),
        ("resolution_fingerprint", "sha256:" + "0" * 64),
        ("metadata_observation_fingerprint", "sha256:" + "1" * 64),
        ("identity_rule_version", "v2"),
        ("eligibility_rule_version", "v2"),
        ("registry_snapshot_id", "sha256:" + "2" * 64),
        ("arxiv_id", "2605.99999"),
        ("version", 2),
        ("expires_at_ms", 999999),
        ("state", "revoked"),
    ):
        mutated = replace(nonexpiring, **{field: value})
        check_profile = "new" if field == "analysis_profile" else "current"
        assert authorized(
            mutated,
            nonexpiring,
            profile=check_profile,
            now_ms=5000,
        ) is False, field
        assert authorized(
            nonexpiring,
            mutated,
            profile=check_profile,
            now_ms=5000,
        ) is False, f"trusted-{field}"

    cutoff_auth = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
        evidence_cutoff_ms=1000,
    )
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        cutoff_auth,
        trusted_authorization=cutoff_auth,
        analysis_profile="current",
        evidence_cutoff_ms=1000,
    ) is True
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        cutoff_auth,
        trusted_authorization=cutoff_auth,
        analysis_profile="current",
        evidence_cutoff_ms=1001,
    ) is False

    revoked = replace(nonexpiring, state="revoked")
    assert authorized(revoked, revoked, now_ms=5000) is False
    malformed = replace(nonexpiring, resolution_fingerprint="not-a-hash")
    assert authorized(malformed, malformed, now_ms=5000) is False
    assert authorized(
        replace(nonexpiring, batch_id=""),
        replace(nonexpiring, batch_id=""),
        now_ms=5000,
    ) is False


def test_metadata_source_must_be_exact_arxiv_and_lab_parents_compare() -> None:
    registry = _fixture_registry()
    metadata = _metadata()
    work = _work()
    winner = AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 1)

    wrong_source = replace(metadata, source="github")
    wrong_source_resolution = resolve_identity(wrong_source, registry, [work])
    assert wrong_source_resolution.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "metadata_source_not_arxiv" in wrong_source_resolution.reasons
    assert pre_analysis_eligible(wrong_source, registry, [work]).eligible is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            wrong_source,
            registry,
            [work],
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )
    assert curated_publishable(winner, wrong_source, registry, [work]) is False
    valid_auth = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
    )
    assert analysis_authorized(
        wrong_source,
        registry,
        [work],
        valid_auth,
        trusted_authorization=valid_auth,
        analysis_profile="current",
    ) is False
    assert pre_analysis_eligible(metadata, registry, [work]).eligible is True

    mixed_primary = _work(
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1003", "Princeton University"),),
                raw_affiliations=("Dao Lab",),
            ),
        )
    )
    primary_mixed = resolve_identity(metadata, registry, [mixed_primary])
    assert primary_mixed.identity_status == IDENTITY_STATUS_CONFLICT
    assert "affiliation_conflict" in primary_mixed.conflicts
    assert pre_analysis_eligible(metadata, registry, [mixed_primary]).eligible is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            metadata,
            registry,
            [mixed_primary],
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )
    assert curated_publishable(winner, metadata, registry, [mixed_primary]) is False

    supplemental_mixed = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1003", "Princeton University"),),
                raw_affiliations=("Dao Lab",),
            ),
        ),
    )
    supplemental_result = resolve_identity(
        metadata, registry, [work, supplemental_mixed]
    )
    assert supplemental_result.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_affiliation_conflict" in supplemental_result.conflicts
    assert pre_analysis_eligible(
        metadata, registry, [work, supplemental_mixed]
    ).eligible is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            metadata,
            registry,
            [work, supplemental_mixed],
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )
    assert curated_publishable(
        winner, metadata, registry, [work, supplemental_mixed]
    ) is False

    agreeing_work = _work(
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1002", "Stanford University"),),
                raw_affiliations=("Stanford University", "Dao Lab"),
            ),
        )
    )
    agreeing = resolve_identity(metadata, registry, [agreeing_work])
    assert agreeing.identity_status == IDENTITY_STATUS_VERIFIED
    assert agreeing.conflicts == ()
    assert pre_analysis_eligible(metadata, registry, [agreeing_work]).eligible is True
    agreeing_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1002", "Stanford University"),),
                raw_affiliations=("Stanford University", "Dao Lab"),
            ),
        ),
    )
    agreeing_both = resolve_identity(
        metadata, registry, [agreeing_work, agreeing_supplemental]
    )
    assert agreeing_both.identity_status == IDENTITY_STATUS_VERIFIED
    assert agreeing_both.conflicts == ()
    assert pre_analysis_eligible(
        metadata, registry, [agreeing_work, agreeing_supplemental]
    ).eligible is True


def test_authorization_rederivation_returns_false_for_malformed_work_types() -> None:
    registry = _fixture_registry()
    metadata = _metadata()
    work = _work()
    authorization = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
    )
    trusted = replace(authorization)
    for bad_work in (
        replace(work, version="1"),
        replace(work, version=True),
        replace(work, arxiv_id=123),
    ):
        assert analysis_authorized(
            metadata,
            registry,
            [bad_work],
            authorization,
            trusted_authorization=trusted,
            analysis_profile="current",
        ) is False
        with pytest.raises(IdentityContractError):
            build_analysis_authorization(
                metadata,
                registry,
                [bad_work],
                batch_id="batch-1",
                report_id="report-1",
                analysis_profile="current",
            )
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        authorization,
        trusted_authorization=trusted,
        analysis_profile="current",
    ) is True
