from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path

import pytest

from quality.identity import (
    AUTHORIZATION_STATE_ACTIVE,
    ENDORSEMENT_LAB,
    ENDORSEMENT_ORGANIZATION,
    ENDORSEMENT_PROJECT_CONTRIBUTOR,
    ENDORSEMENT_TIER_A_AUTHOR,
    ENDORSEMENT_UNIVERSITY,
    IDENTITY_STATUS_CONFLICT,
    IDENTITY_STATUS_UNVERIFIED,
    IDENTITY_STATUS_VERIFIED,
    IdentityContractError,
    PROVIDER_OPENALEX,
    PROVIDER_SEMANTIC_SCHOLAR,
    RECALL_AUTHOR_ALIAS,
    RECALL_AUTHOR_AMBIGUOUS,
    RECALL_DECLARED_REPOSITORY_URL,
    RECALL_PROJECT_KEYWORD,
    SUPPLEMENTAL_CONFLICT,
    SUPPLEMENTAL_CONSISTENT,
    SUPPLEMENTAL_IGNORED_UNVERIFIED,
    SUPPLEMENTAL_INCOMPLETE,
    SUPPLEMENTAL_NOT_PROVIDED,
    AnalysisAuthorization,
    AnalysisCandidate,
    AuthorizationError,
    PaperMetadata,
    WorkAuthor,
    WorkInstitution,
    WorkObservation,
    analysis_authorized,
    build_analysis_authorization,
    canonical_arxiv_doi,
    canonical_arxiv_identity,
    curated_publishable,
    evaluate_curated_publication,
    metadata_observation_fingerprint,
    normalize_doi,
    pre_analysis_eligible,
    recall_candidate,
    resolve_identity,
    select_publication_winner,
    work_observation_payload_hash,
)
from quality.registry import create_registry_bundle, load_registry_bundle

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "registry_v1"
ARXIV_ID = "2605.12345"
ARXIV_DOI = canonical_arxiv_doi(ARXIV_ID)
TITLE = "Efficient Kernels"
CONTENT_HASH = "a" * 64


def _fixture_registry():
    return load_registry_bundle(FIXTURE_DIR)


def _metadata(**overrides) -> PaperMetadata:
    values = {
        "arxiv_id": ARXIV_ID,
        "version": 1,
        "title": TITLE,
        "summary": "A systems paper.",
        "authors": ("Tri Dao",),
        "content_hash": CONTENT_HASH,
        "comments": None,
        "journal_ref": None,
        "doi": None,
        "observation_id": 101,
        "source": "arxiv",
        "source_version": "v1",
        "fetch_token": 1,
        "revision": 1,
        "observed_at": 1000,
        "identity_provenance": "verified_exact",
    }
    values.update(overrides)
    return PaperMetadata(**values)


def _work_author(
    name: str = "Tri Dao",
    author_id: str | None = "A1001",
    institutions: tuple[WorkInstitution, ...] = (
        WorkInstitution("I1003", "Princeton University"),
    ),
    raw_affiliations: tuple[str, ...] = ("Princeton University",),
    collective: bool = False,
) -> WorkAuthor:
    return WorkAuthor(
        name=name,
        author_id=author_id,
        institutions=institutions,
        raw_affiliations=raw_affiliations,
        collective=collective,
    )


def _work(**overrides) -> WorkObservation:
    values = {
        "provider": PROVIDER_OPENALEX,
        "work_id": "W1",
        "arxiv_id": ARXIV_ID,
        "version": 1,
        "title": TITLE,
        "authors": (_work_author(),),
        "linked_dois": (ARXIV_DOI,),
        "doi": None,
        "authors_truncated": False,
        "observed_at": 1000,
        "observation_id": 201,
        "fetch_token": 2,
        "revision": 1,
        "source_version": "v1",
        "identity_provenance": "verified_exact",
    }
    values.update(overrides)
    return WorkObservation(**values)


def _ambiguous_registry():
    authors = [
        {
            "openalex_id": "A2001",
            "name": "Wei-Ming Chen",
            "aliases": [],
            "tier": "A",
            "provenance": ["reviewed_seed"],
            "confidence": 0.9,
            "updated_at": "2026-12-19",
        },
        {
            "openalex_id": "A2002",
            "name": "Wei-Ming Chen",
            "aliases": [],
            "tier": "B",
            "provenance": ["reviewed_seed"],
            "confidence": 0.8,
            "updated_at": "2026-12-19",
        },
    ]
    return create_registry_bundle(
        authors=authors,
        organizations=[],
        labs=[],
        projects=[],
        sources=["reviewed_seed"],
        generated_at="2026-12-19",
        ambiguous_aliases={
            "authors": [
                {
                    "alias": "Wei-Ming Chen",
                    "targets": ["A2001", "A2002"],
                    "provenance": ["reviewed_seed"],
                }
            ]
        },
    )


def _contributor_registry():
    return create_registry_bundle(
        authors=[
            {
                "openalex_id": "A3001",
                "name": "Bob Builder",
                "aliases": [],
                "tier": "B",
                "provenance": ["reviewed_seed"],
                "confidence": 0.7,
                "updated_at": "2026-12-19",
            }
        ],
        organizations=[],
        labs=[],
        projects=[
            {
                "project_id": "proj1",
                "name": "Project One",
                "aliases": [],
                "repo": "example/proj1",
                "urls": ["https://github.com/example/proj1"],
                "core_contributors": [
                    {
                        "author_id": "A3001",
                        "role": "core_contributor",
                        "evidence": "commit_history",
                    }
                ],
                "provenance": ["reviewed_seed"],
                "confidence": 0.8,
                "updated_at": "2026-12-19",
            }
        ],
        sources=["reviewed_seed"],
        generated_at="2026-12-19",
    )


def test_recall_candidate_returns_hints_only() -> None:
    registry = _fixture_registry()

    unique = recall_candidate(_metadata(), registry)
    assert unique.is_candidate is True
    assert RECALL_AUTHOR_ALIAS in unique.reasons
    assert unique.author_candidate_ids == ("A1001",)

    ambiguous = recall_candidate(
        _metadata(authors=("Wei-Ming Chen",)), registry
    )
    assert ambiguous.is_candidate is True
    assert RECALL_AUTHOR_AMBIGUOUS in ambiguous.reasons
    assert ambiguous.author_candidate_ids == ("A1002", "A1003")

    keyword = recall_candidate(
        _metadata(authors=("Unknown Person",), title="FlashAttention kernels"),
        registry,
    )
    assert keyword.is_candidate is True
    assert RECALL_PROJECT_KEYWORD in keyword.reasons
    assert keyword.project_candidate_ids == ("flash-attention",)

    url = recall_candidate(
        _metadata(
            authors=("Unknown Person",),
            title="A paper",
            summary="Code at https://github.com/Dao-AILab/flash-attention",
        ),
        registry,
    )
    assert url.is_candidate is True
    assert RECALL_DECLARED_REPOSITORY_URL in url.reasons
    assert url.project_candidate_ids == ("flash-attention",)

    none = recall_candidate(
        _metadata(
            authors=("Unknown Person",),
            title="Unrelated",
            summary="No signals here.",
        ),
        registry,
    )
    assert none.is_candidate is False
    assert none.reasons == ()


@dataclass(frozen=True)
class _GuardedMetadata(PaperMetadata):
    @property
    def decision(self):
        raise AssertionError("semantic decision must not be read")

    @property
    def relevance(self):
        raise AssertionError("relevance must not be read")

    @property
    def quality_score(self):
        raise AssertionError("quality_score must not be read")


def test_verified_identity_and_pre_analysis_eligibility_are_circularity_free() -> None:
    registry = _fixture_registry()
    metadata = _GuardedMetadata(
        arxiv_id=ARXIV_ID,
        version=1,
        title=TITLE,
        summary="A systems paper.",
        authors=("Tri Dao",),
        content_hash=CONTENT_HASH,
        observation_id=101,
        source="arxiv",
        source_version="v1",
        fetch_token=1,
        revision=1,
        observed_at=1000,
        identity_provenance="verified_exact",
    )
    work = _work()

    resolution = resolve_identity(metadata, registry, [work])
    assert resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert resolution.method == "openalex_work_doi_authorships"
    assert resolution.work_id == "W1"
    assert resolution.title_match == "exact_normalized"
    assert resolution.conflicts == ()
    assert resolution.matched_authors[0].author_id == "A1001"
    assert resolution.matched_authors[0].qualifying is True
    assert ENDORSEMENT_TIER_A_AUTHOR in resolution.endorsements
    assert ENDORSEMENT_UNIVERSITY in resolution.endorsements
    assert resolution.matched_organizations[0].openalex_id == "I1003"
    assert resolution.relied_on_author_ids == ("A1001",)
    assert resolution.relied_on_organization_ids == ("I1003",)
    assert resolution.matched_entity_ids == ("A1001", "I1003", "flash-attention")
    assert resolution.confidence == "high"
    assert resolution.ambiguity_state == "none"
    assert resolution.unresolved_entities == ()
    assert resolution.resolution_fingerprint.startswith("sha256:")

    eligibility = pre_analysis_eligible(metadata, registry, [work])
    assert eligibility.eligible is True
    assert eligibility.reasons == ()
    assert eligibility.resolution_fingerprint == resolution.resolution_fingerprint
    assert eligibility.metadata_observation_fingerprint.startswith("sha256:")
    assert eligibility.registry_snapshot_id == registry.snapshot_id
    authorization = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
    )
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is True


def test_identity_negative_truth_table() -> None:
    registry = _fixture_registry()
    metadata = _metadata()

    wrong_title = resolve_identity(
        metadata, registry, [_work(title="Different Title")]
    )
    assert wrong_title.identity_status == IDENTITY_STATUS_CONFLICT
    assert wrong_title.confidence == "none"
    assert "title_mismatch" in wrong_title.conflicts
    assert pre_analysis_eligible(
        metadata, registry, [_work(title="Different Title")]
    ).eligible is False

    wrong_order = resolve_identity(
        metadata,
        registry,
        [
            _work(
                authors=(
                    _work_author(name="Someone Else", author_id="A9999"),
                )
            )
        ],
    )
    assert wrong_order.identity_status == IDENTITY_STATUS_CONFLICT
    assert "author_order_mismatch" in wrong_order.conflicts

    wrong_count = resolve_identity(
        metadata,
        registry,
        [
            _work(
                authors=(
                    _work_author(),
                    _work_author(name="Coauthor", author_id="A9999"),
                )
            )
        ],
    )
    assert wrong_count.identity_status == IDENTITY_STATUS_CONFLICT
    assert "author_count_mismatch" in wrong_count.conflicts

    wrong_doi = resolve_identity(
        metadata,
        registry,
        [_work(linked_dois=("10.1000/wrong",))],
    )
    assert wrong_doi.identity_status == IDENTITY_STATUS_CONFLICT
    assert "doi_mismatch" in wrong_doi.conflicts

    mismatched_journal = resolve_identity(
        _metadata(doi="10.1000/journal.123"),
        registry,
        [_work(linked_dois=(ARXIV_DOI,))],
    )
    assert mismatched_journal.identity_status == IDENTITY_STATUS_CONFLICT
    assert "journal_doi_mismatch" in mismatched_journal.conflicts

    missing = resolve_identity(metadata, registry, [])
    assert missing.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_not_found" in missing.reasons

    truncated = resolve_identity(
        metadata,
        registry,
        [_work(authors=(_work_author(),), authors_truncated=True)],
    )
    assert truncated.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_authors_truncated" in truncated.reasons
    assert truncated.conflicts == ()

    missing_author = resolve_identity(
        _metadata(authors=("Tri Dao", "Coauthor")),
        registry,
        [_work(authors=(_work_author(),), authors_truncated=True)],
    )
    assert missing_author.identity_status == IDENTITY_STATUS_UNVERIFIED

    work_doi_missing = resolve_identity(
        metadata, registry, [_work(linked_dois=(), doi=None)]
    )
    assert work_doi_missing.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_doi_missing" in work_doi_missing.reasons

    work_id_missing = resolve_identity(
        metadata, registry, [_work(work_id="")]
    )
    assert work_id_missing.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_id_missing" in work_id_missing.reasons

    blank_work_author = resolve_identity(
        metadata,
        registry,
        [_work(authors=(_work_author(name="   "),))],
    )
    assert blank_work_author.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_author_name_missing" in blank_work_author.reasons

    missing_metadata_authors = resolve_identity(
        _metadata(authors=()), registry, [_work()]
    )
    assert missing_metadata_authors.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "metadata_authors_missing" in missing_metadata_authors.reasons

    missing_work_authors = resolve_identity(
        metadata, registry, [_work(authors=())]
    )
    assert missing_work_authors.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_authors_missing" in missing_work_authors.reasons

    exact_plus_incomplete = resolve_identity(
        metadata,
        registry,
        [_work(work_id="W1"), _work(work_id="W2", authors=())],
    )
    assert exact_plus_incomplete.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "multiple_incomplete_works" in exact_plus_incomplete.reasons

    mismatched_alongside_linked = resolve_identity(
        metadata,
        registry,
        [
            _work(work_id="W1"),
            _work(work_id="W2", linked_dois=("10.1000/wrong",)),
        ],
    )
    assert mismatched_alongside_linked.identity_status == IDENTITY_STATUS_CONFLICT
    assert "doi_mismatch" in mismatched_alongside_linked.conflicts

    missing_doi_alongside_linked = resolve_identity(
        metadata,
        registry,
        [
            _work(work_id="W1"),
            _work(work_id="W2", linked_dois=(), doi=None),
        ],
    )
    assert missing_doi_alongside_linked.identity_status == IDENTITY_STATUS_CONFLICT
    assert "unlinked_work_conflict" in missing_doi_alongside_linked.conflicts

    legacy_work = resolve_identity(
        metadata,
        registry,
        [_work(identity_provenance="legacy_unverified")],
    )
    assert legacy_work.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_observation_not_verified_exact" in legacy_work.reasons

    legacy_metadata = resolve_identity(
        _metadata(identity_provenance="legacy_unverified"), registry, [_work()]
    )
    assert legacy_metadata.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "metadata_not_verified_exact" in legacy_metadata.reasons
    legacy_eligibility = pre_analysis_eligible(
        _metadata(identity_provenance="legacy_unverified"), registry, [_work()]
    )
    assert legacy_eligibility.eligible is False
    assert "metadata_not_verified_exact" in legacy_eligibility.reasons

    multiple_conflict = resolve_identity(
        metadata,
        registry,
        [
            _work(work_id="W1"),
            _work(work_id="W2", title="Different Title"),
        ],
    )
    assert multiple_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "multiple_works_conflict" in multiple_conflict.conflicts

    multiple_unmatched = resolve_identity(
        metadata,
        registry,
        [
            _work(work_id="W1", title="Wrong One"),
            _work(work_id="W2", title="Wrong Two"),
        ],
    )
    assert multiple_unmatched.identity_status == IDENTITY_STATUS_CONFLICT
    assert multiple_unmatched.identity_status != IDENTITY_STATUS_VERIFIED

    multiple_consistent = resolve_identity(
        metadata,
        registry,
        [_work(work_id="W2"), _work(work_id="W1")],
    )
    assert multiple_consistent.identity_status == IDENTITY_STATUS_VERIFIED
    assert multiple_consistent.work_id == "W1"
    assert "multiple_consistent_works" in multiple_consistent.reasons


def test_canonical_arxiv_identity_and_version_rules() -> None:
    assert canonical_arxiv_identity("2605.12345v2", 2) == ("2605.12345", 2)
    for arxiv_id, version in (
        ("2605.12345v2", 1),
        ("2605.12345v2v3", 3),
        ("2605.12345v2v3", 2),
        ("2605.12345", 0),
        ("2605.12345", True),
        ("not-an-id", 1),
    ):
        with pytest.raises(IdentityContractError) as exc_info:
            canonical_arxiv_identity(arxiv_id, version)
        assert exc_info.value.code == "invalid_arxiv_identity"

    registry = _fixture_registry()
    metadata = _metadata(arxiv_id="2605.12345v2", version=2)
    assert pre_analysis_eligible(metadata, registry, [_work(version=2)]).eligible is True


def test_journal_doi_alias_requires_work_linkage_and_normalizes_doi() -> None:
    registry = _fixture_registry()
    assert normalize_doi("https://doi.org/10.1000/JOURNAL.123") == "10.1000/journal.123"
    assert normalize_doi("doi:10.1000/Test") == "10.1000/test"
    assert canonical_arxiv_doi(ARXIV_ID) == ARXIV_DOI

    metadata = _metadata(doi="https://doi.org/10.1000/JOURNAL.123")
    journal_linked = resolve_identity(
        metadata,
        registry,
        [_work(linked_dois=("10.1000/journal.123",))],
    )
    assert journal_linked.identity_status == IDENTITY_STATUS_VERIFIED
    assert (
        journal_linked.method
        == "openalex_work_journal_doi_alias_authorships"
    )
    assert pre_analysis_eligible(
        metadata,
        registry,
        [_work(linked_dois=("10.1000/journal.123",))],
    ).eligible is True

    not_linked = resolve_identity(
        metadata,
        registry,
        [_work(linked_dois=(ARXIV_DOI,))],
    )
    assert not_linked.identity_status == IDENTITY_STATUS_CONFLICT
    assert "journal_doi_mismatch" in not_linked.conflicts


def test_ambiguous_author_resolution_uses_only_aligned_position_id() -> None:
    registry = _ambiguous_registry()

    resolved = resolve_identity(
        _metadata(authors=("Wei-Ming Chen",)),
        registry,
        [
            _work(
                authors=(
                    _work_author(
                        name="Wei-Ming Chen",
                        author_id="A2001",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                )
            )
        ],
    )
    assert resolved.identity_status == IDENTITY_STATUS_VERIFIED
    assert [item.author_id for item in resolved.matched_authors] == ["A2001"]
    assert resolved.matched_authors[0].tier == "A"
    assert resolved.ambiguous_authors == ()
    assert ENDORSEMENT_TIER_A_AUTHOR in resolved.endorsements
    assert pre_analysis_eligible(
        _metadata(authors=("Wei-Ming Chen",)),
        registry,
        [
            _work(
                authors=(
                    _work_author(
                        name="Wei-Ming Chen",
                        author_id="A2001",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                )
            )
        ],
    ).eligible is True

    tier_b = resolve_identity(
        _metadata(authors=("Wei-Ming Chen",)),
        registry,
        [
            _work(
                authors=(
                    _work_author(
                        name="Wei-Ming Chen",
                        author_id="A2002",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                )
            )
        ],
    )
    assert tier_b.identity_status == IDENTITY_STATUS_VERIFIED
    assert tier_b.matched_authors[0].qualifying is False
    assert tier_b.endorsements == ()

    unresolved = resolve_identity(
        _metadata(authors=("Wei-Ming Chen",)),
        registry,
        [
            _work(
                authors=(
                    _work_author(
                        name="Wei-Ming Chen",
                        author_id="A9999",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                )
            )
        ],
    )
    assert unresolved.matched_authors == ()
    assert unresolved.ambiguous_authors == ("wei ming chen",)
    assert "unresolved_ambiguous_author" in unresolved.reasons
    unresolved_eligibility = pre_analysis_eligible(
        _metadata(authors=("Wei-Ming Chen",)),
        registry,
        [
            _work(
                authors=(
                    _work_author(
                        name="Wei-Ming Chen",
                        author_id="A9999",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                )
            )
        ],
    )
    assert unresolved_eligibility.eligible is False
    assert "no_qualifying_endorsement" in unresolved_eligibility.reasons

    wrong_position_meta = _metadata(authors=("Wei-Ming Chen", "Jane Doe"))
    wrong_position_work = _work(
        authors=(
            _work_author(
                name="Wei-Ming Chen",
                author_id="A9999",
                institutions=(),
                raw_affiliations=(),
            ),
            _work_author(
                name="Jane Doe",
                author_id="A2001",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    assert registry.get_author("A2001") is not None
    wrong_position = resolve_identity(
        wrong_position_meta, registry, [wrong_position_work]
    )
    assert wrong_position.identity_status == IDENTITY_STATUS_VERIFIED
    assert wrong_position.matched_authors == ()
    assert wrong_position.endorsements == ()
    assert "author:0:wei ming chen:A9999" in wrong_position.unresolved_entities
    assert "author:1:jane doe:A2001" in wrong_position.unresolved_entities
    wrong_position_eligibility = pre_analysis_eligible(
        wrong_position_meta, registry, [wrong_position_work]
    )
    assert wrong_position_eligibility.eligible is False

    fixture_registry = _fixture_registry()
    assert fixture_registry.get_author("A1002") is not None
    fixture_wrong_position = resolve_identity(
        _metadata(authors=("Wei-Ming Chen", "Jane Doe")),
        fixture_registry,
        [
            _work(
                authors=(
                    _work_author(
                        name="Wei-Ming Chen",
                        author_id="A9999",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                    _work_author(
                        name="Jane Doe",
                        author_id="A1002",
                        institutions=(),
                        raw_affiliations=(),
                    ),
                )
            )
        ],
    )
    assert fixture_wrong_position.matched_authors == ()
    assert fixture_wrong_position.endorsements == ()


def test_organization_university_lab_and_profile_affiliation_rules() -> None:
    registry = _fixture_registry()
    metadata = _metadata(authors=("External Author",))

    university_work = _work(
        authors=(
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=("Stanford University",),
            ),
        )
    )
    university = resolve_identity(metadata, registry, [university_work])
    assert university.identity_status == IDENTITY_STATUS_VERIFIED
    assert ENDORSEMENT_UNIVERSITY in university.endorsements
    assert university.relied_on_organization_ids == ("I1002",)
    assert pre_analysis_eligible(metadata, registry, [university_work]).eligible is True

    organization_work = _work(
        authors=(
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(WorkInstitution("I1001", "NVIDIA"),),
                raw_affiliations=(),
            ),
        )
    )
    organization = resolve_identity(metadata, registry, [organization_work])
    assert ENDORSEMENT_ORGANIZATION in organization.endorsements
    assert organization.relied_on_organization_ids == ("I1001",)
    assert pre_analysis_eligible(metadata, registry, [organization_work]).eligible is True

    lab_work = _work(
        authors=(
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=("FlashAttention Lab",),
            ),
        )
    )
    lab = resolve_identity(metadata, registry, [lab_work])
    assert ENDORSEMENT_LAB in lab.endorsements
    assert lab.matched_labs[0].lab_id == "flash-attention-lab"
    assert lab.relied_on_lab_ids == ("flash-attention-lab",)
    assert pre_analysis_eligible(metadata, registry, [lab_work]).eligible is True

    profile_only_metadata = _metadata(authors=("Jane Researcher",))
    profile_only_work = _work(
        authors=(
            _work_author(
                name="Jane Researcher",
                author_id="A1004",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    profile_only = resolve_identity(
        profile_only_metadata, registry, [profile_only_work]
    )
    assert profile_only.identity_status == IDENTITY_STATUS_VERIFIED
    assert profile_only.matched_authors[0].author_id == "A1004"
    assert profile_only.matched_authors[0].qualifying is False
    assert profile_only.matched_organizations == ()
    assert profile_only.matched_labs == ()
    assert profile_only.matched_projects == ()
    assert profile_only.endorsements == ()
    profile_eligibility = pre_analysis_eligible(
        profile_only_metadata, registry, [profile_only_work]
    )
    assert profile_eligibility.eligible is False
    assert "no_qualifying_endorsement" in profile_eligibility.reasons

    conflicting_work = _work(
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1001", "NVIDIA"),),
                raw_affiliations=("Princeton University",),
            ),
        )
    )
    conflict = resolve_identity(_metadata(), registry, [conflicting_work])
    assert conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "affiliation_conflict" in conflict.conflicts
    assert pre_analysis_eligible(_metadata(), registry, [conflicting_work]).eligible is False

    id_name_conflict_work = _work(
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1003", "NVIDIA"),),
                raw_affiliations=(),
            ),
        )
    )
    id_name_conflict = resolve_identity(
        _metadata(), registry, [id_name_conflict_work]
    )
    assert id_name_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "affiliation_id_name_conflict" in id_name_conflict.conflicts

    id_unknown_name_work = _work(
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1003", "Made Up University"),),
                raw_affiliations=(),
            ),
        )
    )
    id_unknown_name = resolve_identity(
        _metadata(), registry, [id_unknown_name_work]
    )
    assert id_unknown_name.identity_status == IDENTITY_STATUS_CONFLICT
    assert "affiliation_id_name_conflict" in id_unknown_name.conflicts

    unknown_affiliation_work = _work(
        authors=(
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=("Mystery Institute",),
            ),
        )
    )
    unknown_affiliation = resolve_identity(
        metadata, registry, [unknown_affiliation_work]
    )
    assert unknown_affiliation.identity_status == IDENTITY_STATUS_VERIFIED
    assert unknown_affiliation.endorsements == ()
    assert "affiliation:mystery institute" in unknown_affiliation.unresolved_entities
    assert pre_analysis_eligible(metadata, registry, [unknown_affiliation_work]).eligible is False

    unknown_org_id_work = _work(
        authors=(
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(WorkInstitution("I9999", "Mystery Org"),),
                raw_affiliations=(),
            ),
        )
    )
    unknown_org_id = resolve_identity(metadata, registry, [unknown_org_id_work])
    assert "organization:I9999" in unknown_org_id.unresolved_entities
    assert "organization_not_in_registry" in unknown_org_id.reasons


def test_project_contributor_and_url_only_papers() -> None:
    contributor_registry = _contributor_registry()
    metadata = _metadata(authors=("Bob Builder",))
    work = _work(
        authors=(
            _work_author(
                name="Bob Builder",
                author_id="A3001",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    resolution = resolve_identity(metadata, contributor_registry, [work])
    assert resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert resolution.matched_authors[0].qualifying is True
    assert ENDORSEMENT_PROJECT_CONTRIBUTOR in resolution.endorsements
    assert resolution.relied_on_author_ids == ("A3001",)
    assert resolution.relied_on_project_ids == ("proj1",)
    assert resolution.matched_projects[0].verified is True
    assert pre_analysis_eligible(metadata, contributor_registry, [work]).eligible is True

    registry = _fixture_registry()
    url_metadata = _metadata(
        authors=("Unknown Author",),
        summary="Code: https://github.com/Dao-AILab/flash-attention",
    )
    url_work = _work(
        authors=(
            _work_author(
                name="Unknown Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    url_resolution = resolve_identity(url_metadata, registry, [url_work])
    assert url_resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert url_resolution.endorsements == ()
    assert any(
        item.project_id == "flash-attention" and not item.verified
        for item in url_resolution.matched_projects
    )
    url_eligibility = pre_analysis_eligible(url_metadata, registry, [url_work])
    assert url_eligibility.eligible is False
    assert "no_qualifying_endorsement" in url_eligibility.reasons
    assert "declared_repository_url_hint" in url_eligibility.reasons
    winner = AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 1)
    assert curated_publishable(winner, url_metadata, registry, [url_work]) is False


def test_mixed_coauthors_collectives_and_supplemental_conflicts() -> None:
    registry = _fixture_registry()
    metadata = _metadata(
        authors=("Tri Dao", "Wei-Ming Chen", "The BigScience Workshop")
    )
    primary = _work(
        authors=(
            _work_author(),
            _work_author(
                name="Wei-Ming Chen",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
            ),
            _work_author(
                name="The BigScience Workshop",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
                collective=True,
            ),
        )
    )
    mixed = resolve_identity(metadata, registry, [primary])
    assert mixed.identity_status == IDENTITY_STATUS_VERIFIED
    assert mixed.matched_authors[0].author_id == "A1001"
    assert mixed.ambiguous_authors == ("wei ming chen",)
    assert mixed.ambiguity_state == "unresolved"
    assert mixed.conflicts == ()
    assert pre_analysis_eligible(metadata, registry, [primary]).eligible is True

    supplemental_ok = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(),
            _work_author(
                name="Wei-Ming Chen",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
            ),
            _work_author(
                name="The BigScience Workshop",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
                collective=True,
            ),
        ),
    )
    consistent = resolve_identity(_metadata(), registry, [_work(), supplemental_ok])
    assert consistent.identity_status == IDENTITY_STATUS_VERIFIED
    assert consistent.supplemental_status == SUPPLEMENTAL_CONSISTENT
    assert pre_analysis_eligible(_metadata(), registry, [_work(), supplemental_ok]).eligible is True

    missing_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        title="",
        authors=(),
    )
    incomplete = resolve_identity(
        _metadata(), registry, [_work(), missing_supplemental]
    )
    assert incomplete.supplemental_status == SUPPLEMENTAL_INCOMPLETE
    assert incomplete.identity_status == IDENTITY_STATUS_VERIFIED
    assert incomplete.conflicts == ()
    assert pre_analysis_eligible(_metadata(), registry, [_work(), missing_supplemental]).eligible is True

    unverified_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        title="Different Title",
        identity_provenance="legacy_unverified",
    )
    ignored = resolve_identity(
        _metadata(), registry, [_work(), unverified_supplemental]
    )
    assert ignored.supplemental_status == SUPPLEMENTAL_IGNORED_UNVERIFIED
    assert ignored.identity_status == IDENTITY_STATUS_VERIFIED
    assert pre_analysis_eligible(_metadata(), registry, [_work(), unverified_supplemental]).eligible is True

    contradictory_author = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                name="Not Tri Dao",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
            ),
        ),
    )
    author_conflict = resolve_identity(
        _metadata(), registry, [_work(), contradictory_author]
    )
    assert author_conflict.supplemental_status == SUPPLEMENTAL_CONFLICT
    assert "supplemental_author_conflict" in author_conflict.conflicts
    assert author_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert pre_analysis_eligible(
        _metadata(), registry, [_work(), contradictory_author]
    ).eligible is False

    contradictory_affiliation = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
        ),
    )
    affiliation_conflict = resolve_identity(
        _metadata(), registry, [_work(), contradictory_affiliation]
    )
    assert affiliation_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_affiliation_conflict" in affiliation_conflict.conflicts

    org_only_metadata = _metadata(authors=("External Author",))
    org_only_primary = _work(
        authors=(
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=("Stanford University",),
            ),
        )
    )
    org_only_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                name="Different Author",
                author_id=None,
                institutions=(),
                raw_affiliations=("Stanford University",),
            ),
        ),
    )
    org_only_conflict = resolve_identity(
        org_only_metadata, registry, [org_only_primary, org_only_supplemental]
    )
    assert org_only_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_author_conflict" in org_only_conflict.conflicts
    assert pre_analysis_eligible(
        org_only_metadata, registry, [org_only_primary, org_only_supplemental]
    ).eligible is False

    two_org_metadata = _metadata(authors=("Tri Dao", "External Author"))
    two_org_primary = _work(
        authors=(
            _work_author(),
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
        )
    )
    union_mask_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
            _work_author(
                name="External Author",
                author_id=None,
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
        ),
    )
    union_mask = resolve_identity(
        two_org_metadata, registry, [two_org_primary, union_mask_supplemental]
    )
    assert union_mask.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_affiliation_conflict" in union_mask.conflicts

    truncated_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                name="Wrong Relied Author",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
            ),
        ),
        authors_truncated=True,
    )
    truncated_conflict = resolve_identity(
        _metadata(), registry, [_work(), truncated_supplemental]
    )
    assert truncated_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_author_conflict" in truncated_conflict.conflicts

    unresolved_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Unknown Lab",),
            ),
        ),
    )
    unresolved_supp = resolve_identity(
        _metadata(), registry, [_work(), unresolved_supplemental]
    )
    assert unresolved_supp.supplemental_status == SUPPLEMENTAL_INCOMPLETE
    assert unresolved_supp.conflicts == ()
    assert "supplemental_affiliation_unresolved" in unresolved_supp.reasons
    assert "supplemental:affiliation:unknown lab" in unresolved_supp.unresolved_entities
    assert pre_analysis_eligible(
        _metadata(), registry, [_work(), unresolved_supplemental]
    ).eligible is True

    coauthor_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(),
            _work_author(
                name="Different Coauthor",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
            ),
            _work_author(
                name="The BigScience Workshop",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
                collective=True,
            ),
        ),
    )
    coauthor_mismatch = resolve_identity(
        metadata, registry, [primary, coauthor_supplemental]
    )
    assert coauthor_mismatch.identity_status == IDENTITY_STATUS_VERIFIED
    assert coauthor_mismatch.conflicts == ()
    assert pre_analysis_eligible(
        metadata, registry, [primary, coauthor_supplemental]
    ).eligible is True

    no_supplemental = resolve_identity(_metadata(), registry, [_work()])
    assert no_supplemental.supplemental_status == SUPPLEMENTAL_NOT_PROVIDED

    lab_parent_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Dao Lab",),
            ),
        ),
    )
    lab_parent_conflict = resolve_identity(
        _metadata(), registry, [_work(), lab_parent_supplemental]
    )
    assert lab_parent_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_affiliation_conflict" in lab_parent_conflict.conflicts
    assert pre_analysis_eligible(
        _metadata(), registry, [_work(), lab_parent_supplemental]
    ).eligible is False

    author_only_primary = _work(
        authors=(
            _work_author(institutions=(), raw_affiliations=()),
        )
    )
    author_only_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1003", "Princeton University"),),
                raw_affiliations=("Stanford University",),
            ),
        ),
    )
    author_only = resolve_identity(
        _metadata(), registry, [author_only_primary, author_only_supplemental]
    )
    assert author_only.identity_status == IDENTITY_STATUS_VERIFIED
    assert author_only.supplemental_status == SUPPLEMENTAL_CONSISTENT
    assert author_only.conflicts == ()
    assert pre_analysis_eligible(
        _metadata(), registry, [author_only_primary, author_only_supplemental]
    ).eligible is True

    primary_lab = _work(
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Dao Lab",),
            ),
        )
    )
    parent_matching_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Stanford University",),
            ),
        ),
    )
    parent_matching = resolve_identity(
        _metadata(), registry, [primary_lab, parent_matching_supplemental]
    )
    assert parent_matching.identity_status == IDENTITY_STATUS_VERIFIED
    assert parent_matching.supplemental_status == SUPPLEMENTAL_CONSISTENT
    assert parent_matching.conflicts == ()
    assert pre_analysis_eligible(
        _metadata(), registry, [primary_lab, parent_matching_supplemental]
    ).eligible is True

    unrelated_meta = _metadata(authors=("Tri Dao", "External Author"))
    unrelated_primary = _work(
        authors=(
            _work_author(),
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    unrelated_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(),
            _work_author(
                name="External Author",
                author_id=None,
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
        ),
    )
    unrelated = resolve_identity(
        unrelated_meta, registry, [unrelated_primary, unrelated_supplemental]
    )
    assert unrelated.identity_status == IDENTITY_STATUS_VERIFIED
    assert unrelated.supplemental_status == SUPPLEMENTAL_CONSISTENT
    assert pre_analysis_eligible(
        unrelated_meta, registry, [unrelated_primary, unrelated_supplemental]
    ).eligible is True

    reverse_primary = _work(
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Stanford University",),
            ),
        )
    )
    reverse_child_lab = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Dao Lab",),
            ),
        ),
    )
    reverse_match = resolve_identity(
        _metadata(), registry, [reverse_primary, reverse_child_lab]
    )
    assert reverse_match.identity_status == IDENTITY_STATUS_VERIFIED
    assert reverse_match.supplemental_status == SUPPLEMENTAL_CONSISTENT
    assert reverse_match.conflicts == ()

    multi_lab_meta = _metadata(authors=("Tri Dao", "External Author"))
    multi_lab_primary = _work(
        authors=(
            _work_author(),
            _work_author(
                name="External Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
        )
    )
    multi_lab_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(),
                raw_affiliations=("Dao Lab",),
            ),
            _work_author(
                name="External Author",
                author_id=None,
                institutions=(),
                raw_affiliations=("NVIDIA",),
            ),
        ),
    )
    multi_lab_mask = resolve_identity(
        multi_lab_meta, registry, [multi_lab_primary, multi_lab_supplemental]
    )
    assert multi_lab_mask.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_affiliation_conflict" in multi_lab_mask.conflicts

    internal_aff_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                institutions=(WorkInstitution("I1003", "Princeton University"),),
                raw_affiliations=("Stanford University",),
            ),
        ),
    )
    internal_aff_conflict = resolve_identity(
        _metadata(), registry, [_work(), internal_aff_supplemental]
    )
    assert internal_aff_conflict.identity_status == IDENTITY_STATUS_CONFLICT
    assert "supplemental_affiliation_conflict" in internal_aff_conflict.conflicts

    undated_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        observed_at=None,
    )
    undated_supp = resolve_identity(
        _metadata(),
        registry,
        [_work(), undated_supplemental],
        evidence_cutoff_ms=1000,
    )
    assert undated_supp.identity_status == IDENTITY_STATUS_VERIFIED
    assert undated_supp.supplemental_status == SUPPLEMENTAL_NOT_PROVIDED
    assert pre_analysis_eligible(
        _metadata(),
        registry,
        [_work(), undated_supplemental],
        evidence_cutoff_ms=1000,
    ).eligible is True

    untraceable_supplemental = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        observation_id=None,
        fetch_token=None,
    )
    preserve_primary = resolve_identity(
        _metadata(), registry, [_work(), untraceable_supplemental]
    )
    assert preserve_primary.identity_status == IDENTITY_STATUS_VERIFIED
    assert preserve_primary.supplemental_status == SUPPLEMENTAL_INCOMPLETE
    assert preserve_primary.conflicts == ()
    assert pre_analysis_eligible(
        _metadata(), registry, [_work(), untraceable_supplemental]
    ).eligible is True


def test_fingerprints_change_on_pinned_evidence_metadata_and_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = _fixture_registry()
    metadata = _metadata()
    work = _work()
    base_metadata = metadata_observation_fingerprint(metadata)
    assert base_metadata == metadata_observation_fingerprint(metadata)
    assert base_metadata != metadata_observation_fingerprint(
        replace(metadata, comments="Now with comments")
    )
    assert base_metadata != metadata_observation_fingerprint(
        replace(metadata, journal_ref="Journal 2026")
    )
    assert base_metadata != metadata_observation_fingerprint(
        replace(metadata, doi="10.1000/journal.123")
    )
    assert base_metadata != metadata_observation_fingerprint(
        replace(metadata, observation_id=999)
    )
    assert base_metadata != metadata_observation_fingerprint(
        replace(metadata, content_hash="b" * 64)
    )
    assert base_metadata != metadata_observation_fingerprint(
        replace(metadata, identity_provenance="legacy_unverified")
    )

    base_resolution = resolve_identity(metadata, registry, [work])
    assert base_resolution.resolution_fingerprint == resolve_identity(
        metadata, registry, [work]
    ).resolution_fingerprint
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata, registry, [work], evidence_cutoff_ms=1000
    ).resolution_fingerprint
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata,
        registry,
        [replace(work, observation_id=999)],
    ).resolution_fingerprint
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata,
        registry,
        [replace(work, fetch_token=999)],
    ).resolution_fingerprint
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata,
        registry,
        [replace(work, observed_at=900)],
    ).resolution_fingerprint
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata,
        registry,
        [replace(work, identity_provenance="legacy_unverified")],
    ).resolution_fingerprint

    documents = registry.to_documents()
    other_snapshot = create_registry_bundle(
        authors=documents["authors"]["authors"],
        organizations=documents["organizations"]["organizations"],
        labs=documents["labs"]["labs"],
        projects=documents["projects"]["projects"],
        sources=["other_source"],
        generated_at=documents["manifest"]["generated_at"],
        ambiguous_aliases={
            "authors": documents["authors"]["ambiguous_aliases"],
        },
    )
    assert other_snapshot.snapshot_id != registry.snapshot_id
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata, other_snapshot, [work]
    ).resolution_fingerprint

    monkeypatch.setattr(
        "quality.identity.IDENTITY_RESOLUTION_RULE_VERSION", "v2"
    )
    assert base_resolution.resolution_fingerprint != resolve_identity(
        metadata, registry, [work]
    ).resolution_fingerprint


def test_analysis_authorization_binds_freshness_and_pre_analysis_eligibility() -> None:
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
    assert authorization.state == AUTHORIZATION_STATE_ACTIVE
    assert authorization.arxiv_id == ARXIV_ID
    assert authorization.version == 1
    assert authorization.registry_snapshot_id == registry.snapshot_id
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is True
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="other",
    ) is False
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        replace(authorization, resolution_fingerprint="sha256:" + "0" * 64),
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        replace(
            authorization,
            metadata_observation_fingerprint="sha256:" + "1" * 64,
        ),
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False

    changed_comments = replace(metadata, comments="changed comment")
    assert analysis_authorized(
        changed_comments,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False
    changed_journal = replace(metadata, journal_ref="Journal Ref")
    assert analysis_authorized(
        changed_journal,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False
    changed_version = replace(metadata, version=2)
    assert analysis_authorized(
        changed_version,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False
    new_conflict = _work(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id="S2",
        authors=(
            _work_author(
                name="Different Author",
                author_id=None,
                institutions=(),
                raw_affiliations=(),
            ),
        ),
    )
    assert analysis_authorized(
        metadata,
        registry,
        [work, new_conflict],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False

    assert analysis_authorized(
        metadata,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
        evidence_cutoff_ms=2000,
    ) is False
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
        evidence_cutoff_ms=500,
    ) is False

    other_registry = create_registry_bundle(
        authors=registry.to_documents()["authors"]["authors"],
        organizations=registry.to_documents()["organizations"]["organizations"],
        labs=registry.to_documents()["labs"]["labs"],
        projects=registry.to_documents()["projects"]["projects"],
        sources=["other_source"],
        generated_at="2026-12-19",
        ambiguous_aliases={
            "authors": registry.to_documents()["authors"]["ambiguous_aliases"],
        },
    )
    assert analysis_authorized(
        metadata,
        other_registry,
        [work],
        authorization,
        trusted_authorization=authorization,
        analysis_profile="current",
    ) is False

    expiring = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
        expires_at_ms=1000,
    )
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        expiring,
        trusted_authorization=expiring,
        analysis_profile="current",
        now_ms=999,
    ) is True
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        expiring,
        trusted_authorization=expiring,
        analysis_profile="current",
        now_ms=1000,
    ) is False
    assert analysis_authorized(
        metadata,
        registry,
        [work],
        replace(expiring, state="revoked"),
        trusted_authorization=replace(expiring, state="revoked"),
        analysis_profile="current",
        now_ms=999,
    ) is False

    tier_b_metadata = _metadata(authors=("Wei-Ming Chen",))
    tier_b_work = _work(
        authors=(
            _work_author(
                name="Wei-Ming Chen",
                author_id="A1002",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    with pytest.raises(AuthorizationError) as exc_info:
        build_analysis_authorization(
            tier_b_metadata,
            registry,
            [tier_b_work],
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )
    assert exc_info.value.code == "ineligible_for_authorization"

    ineligible = pre_analysis_eligible(
        tier_b_metadata, registry, [tier_b_work]
    )
    assert ineligible.eligible is False
    forged = AnalysisAuthorization(
        batch_id="batch-1",
        report_id="report-1",
        arxiv_id=ineligible.identity.arxiv_id,
        version=ineligible.identity.version,
        analysis_profile="current",
        resolution_fingerprint=ineligible.resolution_fingerprint,
        metadata_observation_fingerprint=(
            ineligible.metadata_observation_fingerprint
        ),
        registry_snapshot_id=registry.snapshot_id,
        identity_rule_version="v1",
        eligibility_rule_version="v1",
    )
    assert analysis_authorized(
        tier_b_metadata,
        registry,
        [tier_b_work],
        forged,
        trusted_authorization=forged,
        analysis_profile="current",
    ) is False


def test_publication_winner_rule_and_curated_publishable() -> None:
    registry = _fixture_registry()
    metadata = _metadata()
    work = _work()
    observations = {(ARXIV_ID, 1): [work]}
    metadata_by_version = {(ARXIV_ID, 1): metadata}
    winner = AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 10)
    assert curated_publishable(winner, metadata, registry, [work]) is True
    assert curated_publishable(
        replace(winner, decision="UNCERTAIN"), metadata, registry, [work]
    ) is False
    assert curated_publishable(
        replace(winner, decision="EXCLUDE"), metadata, registry, [work]
    ) is False
    assert curated_publishable(
        winner,
        metadata,
        registry,
        [work],
        decisions=("EXCLUDE",),
    ) is False
    assert curated_publishable(
        winner,
        metadata,
        registry,
        [work],
        decisions=("INCLUDE", "UNCERTAIN"),
    ) is True
    assert curated_publishable(
        replace(winner, version=2), metadata, registry, [work]
    ) is False
    assert curated_publishable(
        replace(winner, analysis_profile="bogus"),
        metadata,
        registry,
        [work],
    ) is False
    assert curated_publishable(
        replace(winner, analysis_profile="legacy"),
        metadata,
        registry,
        [work],
        current_profile="current",
        legacy_profiles=("legacy",),
    ) is True

    legacy_result = evaluate_curated_publication(
        [AnalysisCandidate(ARXIV_ID, 1, "legacy", "INCLUDE", 8, 10)],
        registry=registry,
        metadata_by_version=metadata_by_version,
        observations_by_version=observations,
        current_profile="current",
        legacy_profiles=("legacy",),
        decisions=("INCLUDE",),
    )
    assert legacy_result.publishable is True
    assert legacy_result.winner is not None
    assert legacy_result.winner.analysis_profile == "legacy"

    current_exclude_result = evaluate_curated_publication(
        [
            AnalysisCandidate(ARXIV_ID, 1, "current", "EXCLUDE", 9, 10),
            AnalysisCandidate(ARXIV_ID, 1, "legacy", "INCLUDE", 8, 10),
        ],
        registry=registry,
        metadata_by_version=metadata_by_version,
        observations_by_version=observations,
        current_profile="current",
        legacy_profiles=("legacy",),
        decisions=("INCLUDE",),
    )
    assert current_exclude_result.publishable is False
    assert current_exclude_result.winner is not None
    assert current_exclude_result.winner.analysis_profile == "current"
    assert "decision_not_include" in current_exclude_result.reasons
    assert "decision_not_configured" in current_exclude_result.reasons

    newer_unverified_result = evaluate_curated_publication(
        [AnalysisCandidate(ARXIV_ID, 2, "current", "INCLUDE", 9, 20)],
        registry=registry,
        metadata_by_version=metadata_by_version,
        observations_by_version=observations,
        current_profile="current",
        decisions=("INCLUDE",),
    )
    assert newer_unverified_result.publishable is False
    assert newer_unverified_result.winner is not None
    assert newer_unverified_result.winner.version == 2
    assert "winner_evidence_missing" in newer_unverified_result.reasons

    newer_unverified_vs_legacy = evaluate_curated_publication(
        [
            AnalysisCandidate(ARXIV_ID, 2, "current", "INCLUDE", 9, 20),
            AnalysisCandidate(ARXIV_ID, 1, "legacy", "INCLUDE", 8, 10),
        ],
        registry=registry,
        metadata_by_version=metadata_by_version,
        observations_by_version=observations,
        current_profile="current",
        legacy_profiles=("legacy",),
        decisions=("INCLUDE",),
    )
    assert newer_unverified_vs_legacy.publishable is False
    assert newer_unverified_vs_legacy.winner is not None
    assert newer_unverified_vs_legacy.winner.version == 2

    newer_unverified_present = evaluate_curated_publication(
        [
            AnalysisCandidate(ARXIV_ID, 2, "current", "INCLUDE", 9, 20),
            AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 8, 10),
        ],
        registry=registry,
        metadata_by_version={
            (ARXIV_ID, 1): metadata,
            (ARXIV_ID, 2): replace(
                metadata,
                version=2,
                identity_provenance="legacy_unverified",
            ),
        },
        observations_by_version={
            (ARXIV_ID, 1): [work],
            (ARXIV_ID, 2): [replace(work, version=2)],
        },
        current_profile="current",
        decisions=("INCLUDE",),
    )
    assert newer_unverified_present.publishable is False
    assert newer_unverified_present.winner is not None
    assert newer_unverified_present.winner.version == 2
    assert "metadata_not_verified_exact" in newer_unverified_present.reasons

    older_analyzed = evaluate_curated_publication(
        [AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 10)],
        registry=registry,
        metadata_by_version=metadata_by_version,
        observations_by_version=observations,
        current_profile="current",
        decisions=("INCLUDE",),
    )
    assert older_analyzed.publishable is True

    failed_winner = evaluate_curated_publication(
        [AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 10)],
        registry=registry,
        metadata_by_version={
            (ARXIV_ID, 1): replace(metadata, identity_provenance="legacy_unverified")
        },
        observations_by_version=observations,
        current_profile="current",
        decisions=("INCLUDE",),
    )
    assert failed_winner.publishable is False
    assert failed_winner.winner is not None

    candidates = [
        AnalysisCandidate(ARXIV_ID, 5, "legacy", "INCLUDE", 9, 10),
        AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 10),
    ]
    selected = select_publication_winner(
        candidates, current_profile="current", legacy_profiles=("legacy",)
    )
    assert selected is not None
    assert selected.analysis_profile == "current"
    assert selected.version == 1

    newer_current = select_publication_winner(
        [
            AnalysisCandidate(ARXIV_ID, 2, "current", "INCLUDE", 9, 10),
            AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 20),
        ],
        current_profile="current",
    )
    assert newer_current is not None and newer_current.version == 2

    tie_updated = select_publication_winner(
        [
            AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 10),
            AnalysisCandidate(ARXIV_ID, 1, "legacy-b", "INCLUDE", 9, 10),
            AnalysisCandidate(ARXIV_ID, 1, "legacy-a", "INCLUDE", 9, 10),
        ],
        current_profile="current",
        legacy_profiles=("legacy-a", "legacy-b"),
    )
    assert tie_updated is not None and tie_updated.analysis_profile == "current"

    winner_legacy_order = select_publication_winner(
        [
            AnalysisCandidate(ARXIV_ID, 1, "legacy-a", "INCLUDE", 9, 10),
            AnalysisCandidate(ARXIV_ID, 1, "legacy-b", "INCLUDE", 9, 10),
        ],
        current_profile="current",
        legacy_profiles=("legacy-a", "legacy-b"),
    )
    assert winner_legacy_order is not None
    assert winner_legacy_order.analysis_profile == "legacy-a"

    work_hash = work_observation_payload_hash(work)
    assert work_hash.startswith("sha256:")
    assert work_hash != work_observation_payload_hash(replace(work, fetch_token=9))
