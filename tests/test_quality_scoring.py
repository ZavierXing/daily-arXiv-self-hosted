from __future__ import annotations

import json
from dataclasses import replace
from decimal import localcontext

import pytest
import test_quality_identity as base

from quality.identity import (
    AnalysisCandidate,
    curated_publishable,
    resolve_identity,
)
from quality.identity_models import MatchedAuthor, WorkInstitution
from quality.registry import create_registry_bundle
from quality.scoring import (
    COMPONENT_AUTHOR,
    COMPONENT_CODE,
    COMPONENT_ENGINEERING_INNOVATION,
    COMPONENT_EXPERIMENT_CREDIBILITY,
    COMPONENT_ORDER,
    COMPONENT_ORGANIZATION,
    COMPONENT_RELEVANCE,
    COMPONENT_UNKNOWN,
    COMPONENT_VENUE,
    QUALITY_RULE_VERSION,
    QUALITY_WEIGHTS,
    VENUE_TABLE_VERSION,
    ComponentInput,
    DisplayThresholds,
    RepositoryEvidence,
    ScoringInput,
    ScoringInputError,
    VenueEvidence,
    filter_for_display,
    load_venue_table,
    passes_display_thresholds,
    project_quality,
    rank_quality_projections,
    score_components,
)

ARXIV_ID = base.ARXIV_ID
TITLE = base.TITLE


def _registry():
    return base._fixture_registry()


def _metadata(**overrides):
    return base._metadata(**overrides)


def _work(**overrides):
    return base._work(**overrides)


def _resolution(evidence_cutoff_ms: int | None = 1000, **work_overrides):
    registry = _registry()
    return registry, resolve_identity(
        _metadata(),
        registry,
        [_work(**work_overrides)],
        evidence_cutoff_ms=evidence_cutoff_ms,
    )


def _mixed_input(registry, resolution, **overrides) -> ScoringInput:
    values = {
        "arxiv_id": ARXIV_ID,
        "version": 1,
        "analysis_profile": "current",
        "analysis_revision": 7,
        "relevance": 9,
        "decision": "INCLUDE",
        "identity": resolution,
        "repositories": (
            RepositoryEvidence(
                project_id="flash-attention",
                state="accessible",
                verified=True,
                observed_at=900,
            ),
        ),
        "venues": (
            VenueEvidence(
                venue_id="NeurIPS",
                year=2025,
                basis="comments",
                controlled=True,
                verified=True,
                observed_at=900,
            ),
        ),
        "evidence_cutoff_ms": 1000,
    }
    values.update(overrides)
    return ScoringInput(**values)


def _two_project_registry():
    return create_registry_bundle(
        authors=[
            {
                "openalex_id": "A1",
                "name": "Alice Researcher",
                "aliases": [],
                "tier": "A",
                "provenance": ["reviewed_seed"],
                "confidence": 0.9,
                "updated_at": "2026-12-19",
            }
        ],
        organizations=[],
        labs=[],
        projects=[
            {
                "project_id": "p1",
                "name": "Project One",
                "aliases": [],
                "repo": "example/p1",
                "core_contributors": [],
                "provenance": ["reviewed_seed"],
                "confidence": 0.9,
                "updated_at": "2026-12-19",
            },
            {
                "project_id": "p2",
                "name": "Project Two",
                "aliases": [],
                "repo": "example/p2",
                "core_contributors": [],
                "provenance": ["reviewed_seed"],
                "confidence": 0.9,
                "updated_at": "2026-12-19",
            },
        ],
        sources=["reviewed_seed"],
        generated_at="2026-12-19",
    )


def _unknown_input(**overrides) -> ScoringInput:
    values = {
        "arxiv_id": ARXIV_ID,
        "version": 1,
        "analysis_profile": "current",
        "analysis_revision": 1,
        "relevance": None,
        "decision": None,
        "identity": None,
        "repositories": (),
        "venues": (),
        "evidence_cutoff_ms": None,
    }
    values.update(overrides)
    return ScoringInput(**values)


def test_frozen_weight_table_and_component_goldens() -> None:
    assert QUALITY_RULE_VERSION == "v1"
    assert dict(QUALITY_WEIGHTS) == {
        "relevance": 25,
        "engineering_innovation": 20,
        "experiment_credibility": 15,
        "author_track_record": 15,
        "organization_lab": 10,
        "code_reproducibility": 10,
        "venue": 5,
    }
    assert sum(QUALITY_WEIGHTS.values()) == 100

    all_known = score_components(
        [
            ComponentInput(
                name=name,
                state="known",
                value=1.0,
                source="test",
            )
            for name in COMPONENT_ORDER
        ]
    )
    assert all_known.quality_score == 100.0
    assert all_known.quality_coverage == 1.0
    assert {item.contribution for item in all_known.components.values()} == {
        25.0,
        20.0,
        15.0,
        15.0,
        10.0,
        10.0,
        5.0,
    }

    all_unknown = score_components({})
    assert all_unknown.quality_score == 0.0
    assert all_unknown.quality_coverage == 0.0
    assert all(item.state == COMPONENT_UNKNOWN for item in all_unknown.components.values())

    relevance_only = score_components(
        {
            COMPONENT_RELEVANCE: ComponentInput(
                name=COMPONENT_RELEVANCE,
                state="known",
                value=1.0,
                source="llm",
            )
        }
    )
    assert relevance_only.quality_score == 25.0
    assert relevance_only.quality_coverage == 0.25


def test_projection_golden_mixed_case_and_unknown_projection() -> None:
    registry, resolution = _resolution()
    projection = project_quality(_mixed_input(registry, resolution), registry)
    assert projection.quality_score == 60.5
    assert projection.quality_coverage == 0.65
    assert projection.quality_rule_version == "v1"
    assert projection.components[COMPONENT_RELEVANCE].value == 0.9
    assert projection.components[COMPONENT_RELEVANCE].source == "llm"
    assert projection.components[COMPONENT_AUTHOR].value == 1.0
    assert projection.components[COMPONENT_ORGANIZATION].value == 0.8
    assert projection.components[COMPONENT_CODE].value == 1.0
    assert projection.components[COMPONENT_VENUE].value == 1.0
    stage_b_innovation = projection.components[COMPONENT_ENGINEERING_INNOVATION]
    stage_b_experiment = projection.components[COMPONENT_EXPERIMENT_CREDIBILITY]
    for component, weight in ((stage_b_innovation, 20), (stage_b_experiment, 15)):
        assert component.state == COMPONENT_UNKNOWN
        assert component.value is None
        assert component.effective_value == 0.0
        assert component.contribution == 0.0
        assert component.known is False
        assert component.weight == weight
        assert component.reason == "stage_b_llm_disabled"
    assert projection.quality_tags == (
        "abstract_only",
        "trusted_author",
        "verified_author",
        "verified_organization",
        "verified_repo",
        "verified_venue",
    )
    assert projection.decision == "INCLUDE"
    assert projection.relevance == 9
    payload = projection.to_dict()
    assert payload["quality_score"] == 60.5
    assert payload["quality_coverage"] == 0.65
    assert list(payload["quality_components"]) == list(COMPONENT_ORDER)
    json.dumps(payload, allow_nan=False)

    empty = project_quality(_unknown_input(), registry)
    assert empty.quality_score == 0.0
    assert empty.quality_coverage == 0.0
    assert empty.quality_tags == ("abstract_only",)
    assert empty.quality_rule_version == "v1"


def test_relevance_normalization_malformed_and_clamp() -> None:
    registry = _registry()
    clamped_high = project_quality(
        _unknown_input(relevance=12), registry
    )
    assert clamped_high.components[COMPONENT_RELEVANCE].state == "known"
    assert clamped_high.components[COMPONENT_RELEVANCE].value == 1.0
    assert clamped_high.quality_score == 25.0
    assert clamped_high.relevance == 12

    clamped_low = project_quality(_unknown_input(relevance=-3), registry)
    assert clamped_low.components[COMPONENT_RELEVANCE].value == 0.0
    assert clamped_low.components[COMPONENT_RELEVANCE].known is True
    assert clamped_low.quality_coverage == 0.25

    for invalid in (None, float("nan"), float("inf"), True, "9"):
        projection = project_quality(_unknown_input(relevance=invalid), registry)
        component = projection.components[COMPONENT_RELEVANCE]
        assert component.state == COMPONENT_UNKNOWN
        assert component.effective_value == 0.0
        assert projection.quality_score == 0.0
        assert projection.quality_coverage == 0.0
        json.dumps(projection.to_dict(), allow_nan=False)


def test_inferred_credit_and_multiple_repository_max() -> None:
    registry = _registry()
    declared_projection = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence(
                    project_id="flash-attention",
                    state="declared",
                    verified=False,
                    observed_at=900,
                ),
            )
        ),
        registry,
    )
    code = declared_projection.components[COMPONENT_CODE]
    assert code.state == "inferred"
    assert code.value == 0.5
    assert code.effective_value == 0.25
    assert code.contribution == 2.5
    assert code.known is False
    assert declared_projection.quality_score == 2.5
    assert declared_projection.quality_coverage == 0.0
    assert declared_projection.quality_tags == (
        "abstract_only",
        "declared_repo",
        "inferred_evidence",
    )

    capped = score_components(
        {
            COMPONENT_CODE: ComponentInput(
                name=COMPONENT_CODE,
                state="inferred",
                value=0.9,
                source="repository_evidence",
            )
        }
    )
    assert capped.components[COMPONENT_CODE].effective_value == 0.25
    assert capped.quality_score == 2.5
    below_cap = score_components(
        {
            COMPONENT_CODE: ComponentInput(
                name=COMPONENT_CODE,
                state="inferred",
                value=0.4,
                source="repository_evidence",
            )
        }
    )
    assert below_cap.components[COMPONENT_CODE].effective_value == 0.2
    assert below_cap.components[COMPONENT_CODE].contribution == 2.0
    assert below_cap.quality_score == 2.0
    assert below_cap.quality_coverage == 0.0

    multi_registry = _two_project_registry()
    multi = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("p1", "accessible", True, 900),
                RepositoryEvidence("p2", "archived", True, 900),
            )
        ),
        multi_registry,
    )
    assert multi.components[COMPONENT_CODE].value == 1.0
    assert multi.components[COMPONENT_CODE].matched == ("p1", "p2")
    assert multi.quality_coverage == 0.1

    archived = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("p1", "archived", True, 900),
                RepositoryEvidence("p2", "declared", False, 900),
            )
        ),
        multi_registry,
    )
    assert archived.components[COMPONENT_CODE].state == "inferred"
    assert archived.components[COMPONENT_CODE].value == 0.5
    assert archived.quality_score == 2.5
    assert archived.quality_coverage == 0.0

    inaccessible = project_quality(
        _unknown_input(
            repositories=(RepositoryEvidence("p1", "inaccessible", True, 900),)
        ),
        multi_registry,
    )
    assert inaccessible.components[COMPONENT_CODE].state == "known"
    assert inaccessible.components[COMPONENT_CODE].value == 0.0
    assert inaccessible.quality_coverage == 0.1

    explicit_verified_wins = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("p1", "archived", True, 900),
                RepositoryEvidence("p1", "declared", False, 900),
            )
        ),
        multi_registry,
    )
    assert explicit_verified_wins.components[COMPONENT_CODE].state == "known"
    assert explicit_verified_wins.components[COMPONENT_CODE].value == 0.25


def test_identity_declared_project_infers_code_without_evidence_collapse() -> None:
    registry = _registry()
    metadata = _metadata(
        authors=("Unknown Author",),
        summary="Code: https://github.com/Dao-AILab/flash-attention",
    )
    work = _work(
        authors=(
            base._work_author(
                name="Unknown Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    resolution = resolve_identity(metadata, registry, [work], evidence_cutoff_ms=1000)
    projection = project_quality(_mixed_input(registry, resolution, decision="INCLUDE"), registry)
    # The explicit accessible repository still dominates the declared hint.
    assert projection.components[COMPONENT_CODE].state == "known"
    assert projection.components[COMPONENT_CODE].value == 1.0

    declared_only = project_quality(
        _mixed_input(
            registry,
            resolution,
            relevance=None,
            repositories=(),
            venues=(),
        ),
        registry,
    )
    assert declared_only.components[COMPONENT_CODE].state == "inferred"
    assert declared_only.components[COMPONENT_CODE].value == 0.5
    assert declared_only.components[COMPONENT_CODE].contribution == 2.5
    assert declared_only.quality_coverage == 0.0


def test_overlapping_lab_org_and_duplicate_author_contributions_score_once() -> None:
    registry = _registry()
    metadata = _metadata()
    work = _work(
        authors=(
            base._work_author(
                institutions=(),
                raw_affiliations=("FlashAttention Lab", "Princeton University"),
            ),
        )
    )
    resolution = resolve_identity(metadata, registry, [work], evidence_cutoff_ms=1000)
    assert resolution.matched_labs
    assert resolution.matched_organizations
    projection = project_quality(
        _mixed_input(registry, resolution, repositories=(), venues=()), registry
    )
    organization = projection.components[COMPONENT_ORGANIZATION]
    assert organization.value == 1.0
    assert organization.contribution == 10.0
    assert organization.weight == 10
    assert set(organization.matched) == {"flash-attention-lab", "I1003"}
    assert "verified_lab" in projection.quality_tags
    assert projection.quality_coverage == 0.5

    duplicate_author = resolution.matched_authors[0]
    duplicate_resolution = replace(
        resolution,
        matched_authors=(
            duplicate_author,
            replace(duplicate_author, position=1),
            replace(duplicate_author, author_id=duplicate_author.author_id, position=2),
        ),
        matched_projects=resolution.matched_projects + resolution.matched_projects,
    )
    duplicate_projection = project_quality(
        _mixed_input(
            registry,
            duplicate_resolution,
            repositories=(),
            venues=(),
        ),
        registry,
    )
    author = duplicate_projection.components[COMPONENT_AUTHOR]
    assert author.value == 1.0
    assert author.contribution == 15.0
    assert author.matched == ("A1001",)
    assert duplicate_projection.quality_score == projection.quality_score


def test_tier_b_author_and_org_only_values() -> None:
    registry = _registry()
    metadata = _metadata(authors=("Wei-Ming Chen",))
    work = _work(
        authors=(
            base._work_author(
                name="Wei-Ming Chen",
                author_id="A1002",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    resolution = resolve_identity(metadata, registry, [work], evidence_cutoff_ms=1000)
    projection = project_quality(
        _mixed_input(
            registry, resolution, relevance=None, repositories=(), venues=()
        ),
        registry,
    )
    author = projection.components[COMPONENT_AUTHOR]
    assert author.state == "known"
    assert author.value == 0.4
    assert author.contribution == 6.0
    assert projection.quality_score == 6.0
    assert projection.quality_coverage == 0.15
    assert projection.quality_tags == ("abstract_only", "verified_author")


def test_stale_evidence_and_cutoff_boundaries() -> None:
    registry = _registry()
    stale = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("flash-attention", "accessible", True, 900),
            ),
            venues=(
                VenueEvidence("NeurIPS", 2025, "comments", True, True, 900),
            ),
            evidence_cutoff_ms=800,
        ),
        registry,
    )
    assert stale.components[COMPONENT_CODE].state == COMPONENT_UNKNOWN
    assert stale.components[COMPONENT_VENUE].state == COMPONENT_UNKNOWN
    assert stale.quality_score == 0.0
    assert stale.quality_coverage == 0.0

    missing_time = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("flash-attention", "accessible", True, None),
            ),
            venues=(VenueEvidence("NeurIPS", 2025, "comments", True, True, None),),
            evidence_cutoff_ms=800,
        ),
        registry,
    )
    assert missing_time.components[COMPONENT_CODE].state == COMPONENT_UNKNOWN
    assert missing_time.components[COMPONENT_VENUE].state == COMPONENT_UNKNOWN

    inclusive = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("flash-attention", "accessible", True, 800),
            ),
            venues=(VenueEvidence("NeurIPS", 2025, "comments", True, True, 800),),
            evidence_cutoff_ms=800,
        ),
        registry,
    )
    assert inclusive.components[COMPONENT_CODE].value == 1.0
    assert inclusive.components[COMPONENT_VENUE].value == 1.0
    assert inclusive.quality_coverage == 0.15


def test_venue_doi_only_and_controlled_checks() -> None:
    registry = _registry()
    for evidence in (
        VenueEvidence("NeurIPS", 2025, "doi_only", True, True, 900),
        VenueEvidence("NeurIPS", 2025, "doi", True, True, 900),
        VenueEvidence("NeurIPS", 2025, "comments", False, True, 900),
        VenueEvidence("NeurIPS", 2025, "comments", True, False, 900),
        VenueEvidence("NeurIPS", 2025, "comments"),
    ):
        projection = project_quality(
            _unknown_input(venues=(evidence,), evidence_cutoff_ms=1000), registry
        )
        assert projection.components[COMPONENT_VENUE].state == COMPONENT_UNKNOWN
        assert projection.quality_coverage == 0.0

    accepted = project_quality(
        _unknown_input(
            venues=(
                VenueEvidence("ICML", 2025, "journal_ref", True, True, 900),
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert accepted.components[COMPONENT_VENUE].value == 1.0
    assert accepted.components[COMPONENT_VENUE].matched == ("ICML",)
    assert accepted.quality_score == 5.0
    assert accepted.quality_coverage == 0.05


def test_rounding_half_up_and_threshold_display_only() -> None:
    rounded = score_components(
        {
            COMPONENT_RELEVANCE: ComponentInput(
                name=COMPONENT_RELEVANCE,
                state="known",
                value=0.999,
                source="llm",
            )
        }
    )
    assert rounded.quality_score == 24.98

    registry, resolution = _resolution()
    projection = project_quality(_mixed_input(registry, resolution), registry)
    snapshot = (
        projection.quality_score,
        projection.quality_coverage,
        projection.quality_tags,
        projection.input_fingerprint,
    )
    assert passes_display_thresholds(projection) is True
    assert passes_display_thresholds(
        projection, DisplayThresholds(min_score=60.5, min_coverage=0.65)
    ) is True
    assert passes_display_thresholds(
        projection, DisplayThresholds(min_score=60.51)
    ) is False
    assert passes_display_thresholds(
        projection, DisplayThresholds(min_coverage=0.6501)
    ) is False
    assert filter_for_display(
        [projection], DisplayThresholds(min_score=61)
    ) == ()
    assert filter_for_display([projection]) == (projection,)
    assert (
        projection.quality_score,
        projection.quality_coverage,
        projection.quality_tags,
        projection.input_fingerprint,
    ) == snapshot

    zero = project_quality(_unknown_input(), registry)
    assert passes_display_thresholds(zero) is True
    assert filter_for_display(
        [zero], DisplayThresholds(min_score=60, min_coverage=0.55)
    ) == ()
    assert zero.quality_score == 0.0
    assert zero.quality_coverage == 0.0


def test_sort_key_and_tied_deterministic_ordering() -> None:
    registry, resolution = _resolution()
    base_projection = project_quality(_mixed_input(registry, resolution), registry)

    def with_key(score: float, coverage: float, relevance: float, arxiv_id: str):
        relevance_score = replace(
            base_projection.components[COMPONENT_RELEVANCE],
            effective_value=relevance,
        )
        components = dict(base_projection.components)
        components[COMPONENT_RELEVANCE] = relevance_score
        return replace(
            base_projection,
            arxiv_id=arxiv_id,
            quality_score=score,
            quality_coverage=coverage,
            components=components,
            relevance=relevance * 10,
        )

    p_second = with_key(80.0, 0.7, 0.9, "2605.00002")
    p_first = with_key(80.0, 0.7, 0.9, "2605.00001")
    p_low_relevance = with_key(80.0, 0.7, 0.8, "2605.00000")
    p_low_coverage = with_key(80.0, 0.6, 1.0, "2605.00000")
    p_low_score = with_key(70.0, 1.0, 1.0, "2605.00000")
    ranked = rank_quality_projections(
        [
            p_second,
            p_low_score,
            p_first,
            p_low_relevance,
            p_low_coverage,
        ]
    )
    assert [item.arxiv_id for item in ranked] == [
        "2605.00001",
        "2605.00002",
        "2605.00000",
        "2605.00000",
        "2605.00000",
    ]
    assert ranked[2] is p_low_relevance
    assert ranked[3] is p_low_coverage
    assert ranked[4] is p_low_score


def test_fingerprint_changes_on_rules_registry_cutoff_winner_and_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry, resolution = _resolution()
    input_value = _mixed_input(registry, resolution)
    projection = project_quality(input_value, registry)
    assert projection.input_fingerprint.startswith("sha256:")
    assert projection.input_fingerprint == project_quality(
        input_value, registry
    ).input_fingerprint

    res_999 = resolve_identity(
        _metadata(), registry, [_work()], evidence_cutoff_ms=999
    )
    assert projection.input_fingerprint != project_quality(
        _mixed_input(registry, res_999, evidence_cutoff_ms=999), registry
    ).input_fingerprint
    assert projection.input_fingerprint != project_quality(
        _mixed_input(registry, resolution, analysis_profile="other"), registry
    ).input_fingerprint
    assert projection.input_fingerprint != project_quality(
        _mixed_input(registry, resolution, analysis_revision=8), registry
    ).input_fingerprint
    assert projection.input_fingerprint != project_quality(
        _mixed_input(
            registry,
            resolution,
            repositories=(
                RepositoryEvidence("flash-attention", "archived", True, 900),
            ),
        ),
        registry,
    ).input_fingerprint
    assert projection.input_fingerprint != project_quality(
        _mixed_input(
            registry,
            resolution,
            venues=(
                VenueEvidence("ICML", 2025, "comments", True, True, 900),
            ),
        ),
        registry,
    ).input_fingerprint

    changed_resolution = resolve_identity(
        _metadata(),
        registry,
        [_work(observation_id=999)],
        evidence_cutoff_ms=1000,
    )
    assert changed_resolution.resolution_fingerprint != resolution.resolution_fingerprint
    assert projection.input_fingerprint != project_quality(
        _mixed_input(registry, changed_resolution), registry
    ).input_fingerprint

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
    no_identity = _unknown_input(
        repositories=(
            RepositoryEvidence("flash-attention", "accessible", True, 900),
        )
    )
    base_scoring = project_quality(no_identity, registry)
    alt_scoring = project_quality(no_identity, other_registry)
    assert base_scoring.input_fingerprint != alt_scoring.input_fingerprint
    assert base_scoring.input_fingerprint != project_quality(
        _unknown_input(
            version=2,
            repositories=(
                RepositoryEvidence("flash-attention", "accessible", True, 900),
            ),
        ),
        registry,
    ).input_fingerprint

    monkeypatch.setattr("quality.scoring.QUALITY_RULE_VERSION", "v2")
    changed_rule = project_quality(input_value, registry)
    assert changed_rule.quality_rule_version == "v2"
    assert changed_rule.input_fingerprint != projection.input_fingerprint


def test_negative_malformed_inputs_rejected_or_mapped_unknown() -> None:
    registry, resolution = _resolution()
    input_value = _mixed_input(registry, resolution)

    with pytest.raises(ScoringInputError) as exc_info:
        score_components(
            [
                ComponentInput(COMPONENT_RELEVANCE, "known", 1.0),
                ComponentInput(COMPONENT_RELEVANCE, "known", 1.0),
            ]
        )
    assert exc_info.value.code == "duplicate_component"

    with pytest.raises(ScoringInputError) as exc_info:
        score_components({"not_a_component": ComponentInput("not_a_component", "unknown")})
    assert exc_info.value.code == "unknown_component"

    for bad_value in (float("nan"), float("inf"), -0.1, 1.1, True, "0.5"):
        with pytest.raises(ScoringInputError) as exc_info:
            score_components(
                {
                    COMPONENT_RELEVANCE: ComponentInput(
                        COMPONENT_RELEVANCE, "known", bad_value
                    )
                }
            )
        assert exc_info.value.code in {
            "invalid_component_value",
            "invalid_component_input",
        }

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(registry, resolution, stage_b_values={"engineering_innovation": 1.0}),
            registry,
        )
    assert exc_info.value.code == "stage_b_disabled"

    for profile in ("", "   ", None):
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(
                _mixed_input(registry, resolution, analysis_profile=profile), registry
            )
        assert exc_info.value.code == "missing_analysis_profile"
    for revision in (None, "", "   ", True):
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(
                _mixed_input(registry, resolution, analysis_revision=revision), registry
            )
        assert exc_info.value.code in {
            "missing_analysis_revision",
            "invalid_analysis_revision",
        }

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(registry, resolution, version=2), registry
        )
    assert exc_info.value.code == "identity_version_mismatch"

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(
                registry,
                replace(resolution, registry_snapshot_id="sha256:" + "0" * 64),
            ),
            registry,
        )
    assert exc_info.value.code == "identity_registry_mismatch"

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(
                registry,
                resolution,
                repositories=("not-evidence",),
            ),
            registry,
        )
    assert exc_info.value.code == "invalid_repositories"

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(
                registry,
                resolution,
                repositories=(
                    RepositoryEvidence("missing-project", "accessible", True, 900),
                ),
            ),
            registry,
        )
    assert exc_info.value.code == "unknown_repository_project"

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(
                registry,
                resolution,
                repositories=(
                    RepositoryEvidence("flash-attention", "weird", True, 900),
                ),
            ),
            registry,
        )
    assert exc_info.value.code == "invalid_repository_state"

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _mixed_input(
                registry,
                resolution,
                venues=(
                    VenueEvidence("NeurIPS", "2025", "comments", True, True, 900),
                ),
            ),
            registry,
        )
    assert exc_info.value.code == "invalid_venue_year"

    with pytest.raises(ScoringInputError) as exc_info:
        passes_display_thresholds(
            project_quality(input_value, registry),
            DisplayThresholds(min_score=float("nan")),
        )
    assert exc_info.value.code == "invalid_thresholds"


def test_decision_and_relevance_passthrough_unchanged() -> None:
    registry, resolution = _resolution()
    included = project_quality(
        _mixed_input(registry, resolution, decision="INCLUDE", relevance=9), registry
    )
    excluded = project_quality(
        _mixed_input(registry, resolution, decision="EXCLUDE", relevance=9), registry
    )
    assert included.decision == "INCLUDE"
    assert excluded.decision == "EXCLUDE"
    assert included.relevance == excluded.relevance == 9
    assert included.quality_score == excluded.quality_score == 60.5
    assert included.quality_coverage == excluded.quality_coverage == 0.65
    assert included.input_fingerprint != excluded.input_fingerprint


def test_fingerprint_canonicalizes_evidence_order_duplicates_and_stale_inputs() -> None:
    registry = _two_project_registry()
    repo_a = RepositoryEvidence("p1", "accessible", True, 900)
    repo_b = RepositoryEvidence("p2", "archived", True, 900)
    venue_a = VenueEvidence("NeurIPS", 2025, "comments", True, True, 900)
    venue_b = VenueEvidence("ICML", 2025, "journal_ref", True, True, 900)
    first = project_quality(
        _unknown_input(
            repositories=(repo_a, repo_b),
            venues=(venue_a, venue_b),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    reordered = project_quality(
        _unknown_input(
            repositories=(repo_b, repo_a, repo_a),
            venues=(venue_b, venue_a, venue_b),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert first.input_fingerprint == reordered.input_fingerprint
    assert first.quality_score == reordered.quality_score

    stale_a = project_quality(
        _unknown_input(
            repositories=(RepositoryEvidence("p1", "accessible", True, 900),),
            evidence_cutoff_ms=800,
        ),
        registry,
    )
    stale_b = project_quality(
        _unknown_input(
            repositories=(RepositoryEvidence("p1", "accessible", True, 901),),
            evidence_cutoff_ms=800,
        ),
        registry,
    )
    assert stale_a.components[COMPONENT_CODE].state == COMPONENT_UNKNOWN
    assert stale_b.components[COMPONENT_CODE].state == COMPONENT_UNKNOWN
    assert stale_a.input_fingerprint != stale_b.input_fingerprint


def test_negative_scoring_api_inputs_and_display_isolation() -> None:
    registry, resolution = _resolution()
    valid = _mixed_input(registry, resolution)
    for bad_cutoff in ("1000", True, 1.5):
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(_mixed_input(registry, resolution, evidence_cutoff_ms=bad_cutoff), registry)
        assert exc_info.value.code == "invalid_evidence_cutoff"
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(_mixed_input(registry, resolution, decision=5), registry)
    assert exc_info.value.code == "invalid_decision"
    for bad_arxiv, bad_version in (("bad", 1), (ARXIV_ID, 0), (ARXIV_ID, True)):
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(_unknown_input(arxiv_id=bad_arxiv, version=bad_version), registry)
        assert exc_info.value.code == "invalid_arxiv_identity"

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(_mixed_input(registry, resolution, repositories=None), registry)
    assert exc_info.value.code == "invalid_evidence"
    for field in ("repositories", "venues"):
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(_mixed_input(registry, resolution, **{field: "bad"}), registry)
        assert exc_info.value.code in {"invalid_repositories", "invalid_venues"}
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(_mixed_input(registry, resolution, venues=(object(),)), registry)
    assert exc_info.value.code == "invalid_venues"

    repo_cases = (
        (RepositoryEvidence("flash-attention", "accessible", True, "900"), "invalid_repository_observed_at"),
        (RepositoryEvidence("flash-attention", "accessible", "yes", 900), "invalid_repository_verified"),
        (RepositoryEvidence("flash-attention", "bad", True, 900), "invalid_repository_state"),
        (RepositoryEvidence("flash-attention", "declared", True, 900), "invalid_repository_state"),
        (RepositoryEvidence("flash-attention", "accessible", False, 900), "invalid_repository_state"),
    )
    for evidence, code in repo_cases:
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(_mixed_input(registry, resolution, repositories=(evidence,)), registry)
        assert exc_info.value.code == code
    venue_cases = (
        (VenueEvidence("NeurIPS", 2025, "comments", True, True, "900"), "invalid_venue_observed_at"),
        (VenueEvidence("NeurIPS", 2025, "comments", "yes", True, 900), "invalid_venue_flags"),
        (VenueEvidence("NeurIPS", 2025, "comments", True, "yes", 900), "invalid_venue_flags"),
        (VenueEvidence("NeurIPS", 0, "comments", True, True, 900), "invalid_venue_year"),
        (VenueEvidence("NeurIPS", 9999, "comments", True, True, 900), "invalid_venue_year"),
    )
    for evidence, code in venue_cases:
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(_mixed_input(registry, resolution, venues=(evidence,)), registry)
        assert exc_info.value.code == code
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(_mixed_input(registry, resolution, stage_b_values="bad"), registry)
    assert exc_info.value.code == "invalid_stage_b_values"
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(_mixed_input(registry, resolution, identity=object()), registry)
    assert exc_info.value.code == "invalid_identity"
    with pytest.raises(ScoringInputError) as exc_info:
        score_components(
            {
                COMPONENT_RELEVANCE: ComponentInput(
                    COMPONENT_RELEVANCE, "known", 10**400
                )
            }
        )
    assert exc_info.value.code == "invalid_component_value"
    with pytest.raises(ScoringInputError) as exc_info:
        score_components(
            {
                COMPONENT_RELEVANCE: ComponentInput(
                    COMPONENT_RELEVANCE, ["known"], 1.0
                )
            }
        )
    assert exc_info.value.code == "invalid_component_state"
    with pytest.raises(ScoringInputError) as exc_info:
        score_components(
            {
                COMPONENT_RELEVANCE: ComponentInput(
                    COMPONENT_RELEVANCE, "known", 1.0, matched=5
                )
            }
        )
    assert exc_info.value.code == "invalid_component_matched"

    projection = project_quality(valid, registry)
    for thresholds in (
        DisplayThresholds(min_score=True),
        DisplayThresholds(min_score=-1),
        DisplayThresholds(min_score=101),
        DisplayThresholds(min_score=10**400),
        DisplayThresholds(min_coverage=False),
        DisplayThresholds(min_coverage=-0.1),
        DisplayThresholds(min_coverage=1.1),
        "bad",
    ):
        with pytest.raises(ScoringInputError) as exc_info:
            passes_display_thresholds(projection, thresholds)
        assert exc_info.value.code == "invalid_thresholds"
    with pytest.raises(ScoringInputError) as exc_info:
        passes_display_thresholds("bad")
    assert exc_info.value.code == "invalid_projection"
    for invalid_batch in ("bad", [object()]):
        with pytest.raises(ScoringInputError) as exc_info:
            rank_quality_projections(invalid_batch)
        assert exc_info.value.code == "invalid_projections"
        with pytest.raises(ScoringInputError) as exc_info:
            filter_for_display(invalid_batch)
        assert exc_info.value.code == "invalid_projections"

    below_threshold = filter_for_display(
        [projection], DisplayThresholds(min_score=61)
    )
    assert below_threshold == ()
    assert projection.quality_score == 60.5
    assert projection.quality_coverage == 0.65
    winner = AnalysisCandidate(ARXIV_ID, 1, "current", "INCLUDE", 9, 1)
    assert curated_publishable(
        winner, _metadata(), registry, [_work()]
    ) is True


def test_conflicting_identity_does_not_earn_scoring_credit() -> None:
    registry = _registry()
    conflict_work = _work(
        authors=(
            base._work_author(
                raw_affiliations=("Dao Lab",),
            ),
        )
    )
    conflict_resolution = resolve_identity(
        _metadata(), registry, [conflict_work], evidence_cutoff_ms=1000
    )
    assert conflict_resolution.identity_status == "identity_conflict"
    conflict_projection = project_quality(
        _unknown_input(identity=conflict_resolution, evidence_cutoff_ms=1000),
        registry,
    )
    assert conflict_projection.quality_score == 0.0
    assert conflict_projection.quality_coverage == 0.0
    assert conflict_projection.quality_tags == ("abstract_only",)
    assert conflict_projection.components[COMPONENT_AUTHOR].state == "unknown"
    assert conflict_projection.components[COMPONENT_AUTHOR].reason == "identity_conflict"
    assert conflict_projection.components[COMPONENT_AUTHOR].matched == ()
    assert conflict_projection.components[COMPONENT_ORGANIZATION].state == "unknown"
    assert conflict_projection.components[COMPONENT_ORGANIZATION].reason == "identity_conflict"
    assert conflict_projection.components[COMPONENT_CODE].state == "unknown"

    agreeing_work = _work(
        authors=(
            base._work_author(
                institutions=(WorkInstitution("I1002", "Stanford University"),),
                raw_affiliations=("Stanford University", "Dao Lab"),
            ),
        )
    )
    agreeing_resolution = resolve_identity(
        _metadata(), registry, [agreeing_work], evidence_cutoff_ms=1000
    )
    assert agreeing_resolution.identity_status == "identity_verified"
    agreeing_projection = project_quality(
        _unknown_input(identity=agreeing_resolution, evidence_cutoff_ms=1000),
        registry,
    )
    assert agreeing_projection.quality_score == 25.0
    assert agreeing_projection.quality_coverage == 0.25
    assert set(agreeing_projection.quality_tags) == {
        "abstract_only",
        "trusted_author",
        "verified_author",
        "verified_lab",
        "verified_organization",
    }
    assert agreeing_projection.components[COMPONENT_AUTHOR].matched == ("A1001",)
    assert agreeing_projection.components[COMPONENT_ORGANIZATION].matched == (
        "I1002",
        "flash-attention-lab",
    )


def test_identity_cutoff_must_match_projection_boundary() -> None:
    registry = _registry()
    unpinned = resolve_identity(_metadata(), registry, [_work()])
    assert unpinned.evidence_cutoff_ms is None
    for cutoff in (999, 1000):
        with pytest.raises(ScoringInputError) as exc_info:
            project_quality(
                _unknown_input(identity=unpinned, evidence_cutoff_ms=cutoff),
                registry,
            )
        assert exc_info.value.code == "identity_cutoff_mismatch"

    later = resolve_identity(
        _metadata(), registry, [_work()], evidence_cutoff_ms=1001
    )
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _unknown_input(identity=later, evidence_cutoff_ms=1000), registry
        )
    assert exc_info.value.code == "identity_cutoff_mismatch"

    fresh_999 = resolve_identity(
        _metadata(), registry, [_work()], evidence_cutoff_ms=999
    )
    p_999 = project_quality(
        _unknown_input(identity=fresh_999, evidence_cutoff_ms=999), registry
    )
    assert p_999.quality_score == 0.0
    assert p_999.quality_coverage == 0.0
    assert p_999.components[COMPONENT_AUTHOR].state == "unknown"

    fresh_1000 = resolve_identity(
        _metadata(), registry, [_work()], evidence_cutoff_ms=1000
    )
    p_1000 = project_quality(
        _unknown_input(identity=fresh_1000, evidence_cutoff_ms=1000), registry
    )
    assert p_1000.quality_score == 23.0
    assert p_1000.quality_coverage == 0.25
    assert p_1000.components[COMPONENT_AUTHOR].value == 1.0
    assert p_1000.components[COMPONENT_ORGANIZATION].value == 0.8

    declared_metadata = _metadata(
        authors=("Unknown Author",),
        summary="Code: https://github.com/Dao-AILab/flash-attention",
    )
    declared_work = _work(
        authors=(
            base._work_author(
                name="Unknown Author",
                author_id="A9999",
                institutions=(),
                raw_affiliations=(),
            ),
        )
    )
    declared_999 = resolve_identity(
        declared_metadata, registry, [declared_work], evidence_cutoff_ms=999
    )
    declared_projection_999 = project_quality(
        _unknown_input(
            identity=declared_999, evidence_cutoff_ms=999, repositories=(), venues=()
        ),
        registry,
    )
    assert declared_projection_999.quality_score == 0.0
    assert declared_projection_999.components[COMPONENT_CODE].state == "unknown"

    declared_1000 = resolve_identity(
        declared_metadata, registry, [declared_work], evidence_cutoff_ms=1000
    )
    assert declared_1000.identity_status == "identity_verified"
    declared_projection_1000 = project_quality(
        _unknown_input(
            identity=declared_1000, evidence_cutoff_ms=1000, repositories=(), venues=()
        ),
        registry,
    )
    assert declared_projection_1000.components[COMPONENT_CODE].state == "inferred"
    assert declared_projection_1000.components[COMPONENT_CODE].value == 0.5
    assert declared_projection_1000.quality_score == 2.5
    assert declared_projection_1000.quality_coverage == 0.0


def test_decimal_relevance_half_up_boundary_through_projection() -> None:
    registry = _registry()
    cases = (
        (0.0219, 0.05, False),
        (0.022, 0.06, True),
        (0.0221, 0.06, True),
    )
    for relevance, expected_score, threshold_pass in cases:
        projection = project_quality(
            _unknown_input(relevance=relevance), registry
        )
        assert projection.quality_score == expected_score
        assert projection.relevance == relevance
        assert projection.components[COMPONENT_RELEVANCE].effective_value == pytest.approx(
            relevance / 10
        )
        assert passes_display_thresholds(
            projection, DisplayThresholds(min_score=0.06)
        ) is threshold_pass


def test_original_relevance_tie_break_and_missing_last() -> None:
    registry = _registry()
    p_10 = project_quality(
        _unknown_input(arxiv_id="2605.00001", relevance=10), registry
    )
    p_11 = project_quality(
        _unknown_input(arxiv_id="2605.00002", relevance=11), registry
    )
    assert p_10.quality_score == p_11.quality_score == 25.0
    assert p_10.quality_coverage == p_11.quality_coverage == 0.25
    for order in ([p_10, p_11], [p_11, p_10]):
        ranked = rank_quality_projections(order)
        assert [item.arxiv_id for item in ranked] == [
            "2605.00002",
            "2605.00001",
        ]
    p_missing = replace(p_10, arxiv_id="2605.00000", relevance=None)
    for order in ([p_missing, p_10], [p_10, p_missing]):
        ranked = rank_quality_projections(order)
        assert ranked[0] is p_10
        assert ranked[1] is p_missing


def test_controlled_venue_table_membership_and_and_digest() -> None:
    registry = _registry()
    table = load_venue_table()
    assert table.table_version == VENUE_TABLE_VERSION == "v1"
    assert table.digest.startswith("sha256:")
    assert "NeurIPS" in table.venues
    assert 2025 in table.venues["NeurIPS"]

    unknown = project_quality(
        _unknown_input(
            venues=(
                VenueEvidence("invented", 2025, "comments", True, True, 900),
            )
        ),
        registry,
    )
    wrong_year = project_quality(
        _unknown_input(
            venues=(
                VenueEvidence("NeurIPS", 2024, "comments", True, True, 900),
            )
        ),
        registry,
    )
    doi_only = project_quality(
        _unknown_input(
            venues=(
                VenueEvidence("NeurIPS", 2025, "doi_only", True, True, 900),
            )
        ),
        registry,
    )
    accepted = project_quality(
        _unknown_input(
            venues=(
                VenueEvidence("NeurIPS", 2025, "comments", True, True, 900),
            )
        ),
        registry,
    )
    for projection in (unknown, wrong_year, doi_only):
        assert projection.components[COMPONENT_VENUE].state == "unknown"
        assert projection.quality_score == 0.0
        assert projection.quality_coverage == 0.0
    assert accepted.components[COMPONENT_VENUE].state == "known"
    assert accepted.components[COMPONENT_VENUE].value == 1.0
    assert accepted.components[COMPONENT_VENUE].matched == ("NeurIPS",)
    assert accepted.quality_score == 5.0
    assert accepted.quality_coverage == 0.05


def test_fingerprint_includes_component_explanations() -> None:
    registry = _registry()
    missing = project_quality(_unknown_input(relevance=None), registry)
    invalid = project_quality(_unknown_input(relevance="x"), registry)
    assert missing.quality_score == invalid.quality_score == 0.0
    assert missing.components[COMPONENT_RELEVANCE].reason == "missing_relevance"
    assert invalid.components[COMPONENT_RELEVANCE].reason == "invalid_relevance"
    assert missing.input_fingerprint != invalid.input_fingerprint
    json.dumps(missing.to_dict(), allow_nan=False)
    json.dumps(invalid.to_dict(), allow_nan=False)


def test_repository_evidence_requires_explicit_verification_flag() -> None:
    registry = _registry()
    omitted = RepositoryEvidence("flash-attention", "accessible", observed_at=1)
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _unknown_input(repositories=(omitted,), evidence_cutoff_ms=1000),
            registry,
        )
    assert exc_info.value.code == "invalid_repository_verified"

    false_accessible = RepositoryEvidence(
        "flash-attention", "accessible", False, 1
    )
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _unknown_input(
                repositories=(false_accessible,), evidence_cutoff_ms=1000
            ),
            registry,
        )
    assert exc_info.value.code == "invalid_repository_state"

    false_declared = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("flash-attention", "declared", False, 1),
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert false_declared.components[COMPONENT_CODE].state == "inferred"
    assert false_declared.components[COMPONENT_CODE].value == 0.5
    assert false_declared.components[COMPONENT_CODE].contribution == 2.5
    assert false_declared.quality_score == 2.5
    assert false_declared.quality_coverage == 0.0

    true_accessible = project_quality(
        _unknown_input(
            repositories=(
                RepositoryEvidence("flash-attention", "accessible", True, 1),
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert true_accessible.components[COMPONENT_CODE].state == "known"
    assert true_accessible.components[COMPONENT_CODE].value == 1.0
    assert true_accessible.components[COMPONENT_CODE].contribution == 10.0
    assert true_accessible.quality_score == 10.0
    assert true_accessible.quality_coverage == 0.1


def test_strict_identity_cutoff_version_and_provenance_branches() -> None:
    registry, resolution = _resolution()
    assert resolution.evidence_cutoff_ms == 1000
    unpinned = resolve_identity(_metadata(), registry, [_work()])
    positive_unpinned = project_quality(
        _unknown_input(identity=unpinned, evidence_cutoff_ms=None), registry
    )
    assert positive_unpinned.quality_score == 23.0
    assert positive_unpinned.quality_coverage == 0.25

    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _unknown_input(
                identity=replace(resolution, evidence_cutoff_ms=True),
                evidence_cutoff_ms=1,
            ),
            registry,
        )
    assert exc_info.value.code == "identity_cutoff_mismatch"
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _unknown_input(
                identity=replace(resolution, evidence_cutoff_ms=1000.0),
                evidence_cutoff_ms=1000,
            ),
            registry,
        )
    assert exc_info.value.code == "identity_cutoff_mismatch"
    with pytest.raises(ScoringInputError) as exc_info:
        project_quality(
            _unknown_input(
                identity=replace(resolution, version=True),
                evidence_cutoff_ms=1000,
            ),
            registry,
        )
    assert exc_info.value.code == "identity_version_mismatch"

    unverified = project_quality(
        _unknown_input(
            identity=replace(
                resolution,
                identity_status="identity_unverified",
                conflicts=(),
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert unverified.quality_score == 0.0
    assert unverified.components[COMPONENT_AUTHOR].reason == "identity_unverified"
    assert unverified.components[COMPONENT_ORGANIZATION].reason == "identity_unverified"

    provenance = project_quality(
        _unknown_input(
            identity=replace(
                resolution,
                identity_provenance="legacy_unverified",
                conflicts=(),
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert provenance.quality_score == 0.0
    assert (
        provenance.components[COMPONENT_AUTHOR].reason
        == "identity_provenance_not_verified_exact"
    )
    conflict_flag = project_quality(
        _unknown_input(
            identity=replace(
                resolution,
                conflicts=("unexpected_conflict",),
                identity_status="identity_verified",
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert conflict_flag.components[COMPONENT_AUTHOR].reason == "identity_conflict"


def test_venue_table_loader_rejects_malformed_tables(tmp_path) -> None:
    base_table = {
        "schema_version": 1,
        "table_version": "v1",
        "venues": [{"venue_id": "NeurIPS", "years": [2025]}],
    }
    malformed_variants = [
        {**base_table, "schema_version": True},
        {**base_table, "schema_version": 1.0},
        {**base_table, "table_version": True},
        {**base_table, "venues": [
            {"venue_id": "NeurIPS", "years": [2025]},
            {"venue_id": "NeurIPS", "years": [2025]},
        ]},
        {**base_table, "venues": [
            {"venue_id": "NeurIPS", "years": [2025, 2025]},
        ]},
        {**base_table, "venues": [
            {"venue_id": "NeurIPS", "years": ["2025"]},
        ]},
        {**base_table, "venues": [
            {"venue_id": "NeurIPS", "years": [True]},
        ]},
        {**base_table, "venues": []},
    ]
    for index, payload in enumerate(malformed_variants):
        path = tmp_path / f"invalid-{index}.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        with pytest.raises(ScoringInputError) as exc_info:
            load_venue_table(str(path))
        assert exc_info.value.code == "invalid_venue_table"
    load_venue_table.cache_clear()


def test_fingerprint_sensitivity_to_venue_table_and_component_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = _registry()
    accepted = _unknown_input(
        venues=(VenueEvidence("NeurIPS", 2025, "comments", True, True, 900),),
        evidence_cutoff_ms=1000,
    )
    base_projection = project_quality(accepted, registry)
    table = load_venue_table()
    monkeypatch.setattr(
        "quality.scoring.load_venue_table",
        lambda: replace(table, digest="sha256:" + "0" * 64),
    )
    changed_digest = project_quality(accepted, registry)
    assert changed_digest.input_fingerprint != base_projection.input_fingerprint
    monkeypatch.setattr(
        "quality.scoring.load_venue_table",
        lambda: replace(table, table_version="v2"),
    )
    changed_version = project_quality(accepted, registry)
    assert changed_version.input_fingerprint != base_projection.input_fingerprint
    monkeypatch.undo()

    multi_registry = _two_project_registry()
    p1 = project_quality(
        _unknown_input(
            repositories=(RepositoryEvidence("p1", "accessible", True, 900),)
        ),
        multi_registry,
    )
    p2 = project_quality(
        _unknown_input(
            repositories=(RepositoryEvidence("p2", "accessible", True, 900),)
        ),
        multi_registry,
    )
    assert p1.quality_score == p2.quality_score == 10.0
    assert p1.quality_coverage == p2.quality_coverage == 0.1
    assert p1.components[COMPONENT_CODE].matched == ("p1",)
    assert p2.components[COMPONENT_CODE].matched == ("p2",)
    assert p1.input_fingerprint != p2.input_fingerprint


def test_huge_finite_relevance_clamps_and_exact_half_up_boundaries() -> None:
    registry = _registry()
    huge = 10**400
    projection = project_quality(_unknown_input(relevance=huge), registry)
    assert projection.quality_score == 25.0
    assert projection.quality_coverage == 0.25
    assert projection.relevance == huge
    assert projection.components[COMPONENT_RELEVANCE].value == 1.0
    json.dumps(projection.to_dict(), allow_nan=False)

    exact_half = score_components(
        {
            COMPONENT_RELEVANCE: ComponentInput(
                COMPONENT_RELEVANCE, "known", 0.0002, source="llm"
            )
        }
    )
    assert exact_half.quality_score == 0.01

    long_decimal = score_components(
        {
            COMPONENT_RELEVANCE: ComponentInput(
                COMPONENT_RELEVANCE,
                "known",
                0.0022,
                source="llm",
                decimal_value="0.0021999999999999999999999999999999",
            )
        }
    )
    assert long_decimal.quality_score == 0.05


def test_ordering_preserved_under_caller_decimal_precision() -> None:
    registry = _registry()
    for pair in ((9, 9.001), (10**400, 10**400 + 1)):
        rows = [
            project_quality(
                _unknown_input(
                    arxiv_id=f"2605.0000{index}",
                    relevance=value,
                ),
                registry,
            )
            for index, value in enumerate(pair, 1)
        ]
        for precision in (28, 3):
            with localcontext() as context:
                context.prec = precision
                for order in (rows, list(reversed(rows))):
                    ranked = rank_quality_projections(order)
                    assert [item.arxiv_id for item in ranked] == [
                        "2605.00002",
                        "2605.00001",
                    ]


def test_component_decimal_must_agree_with_numeric_value() -> None:
    for state in ("known", "inferred"):
        for numeric, decimal_text in ((0.0, "1"), (1.0, "0")):
            with pytest.raises(ScoringInputError) as exc_info:
                score_components(
                    {
                        COMPONENT_RELEVANCE: ComponentInput(
                            COMPONENT_RELEVANCE,
                            state,
                            numeric,
                            source="llm",
                            decimal_value=decimal_text,
                        )
                    }
                )
            assert exc_info.value.code == "invalid_component_value"
        matching = score_components(
            {
                COMPONENT_RELEVANCE: ComponentInput(
                    COMPONENT_RELEVANCE,
                    state,
                    1.0,
                    source="llm",
                    decimal_value="1",
                )
            }
        )
        assert matching.components[COMPONENT_RELEVANCE].value == 1.0

    long_precision = score_components(
        {
            COMPONENT_RELEVANCE: ComponentInput(
                COMPONENT_RELEVANCE,
                "known",
                0.0022,
                source="llm",
                decimal_value="0.0021999999999999999999999999999999",
            )
        }
    )
    assert long_precision.quality_score == 0.05


def test_conflicted_declaration_reason_and_independent_repository_credit() -> None:
    registry = _registry()
    metadata = _metadata(
        authors=("Tri Dao",),
        summary="Code: https://github.com/Dao-AILab/flash-attention",
    )
    work = _work(
        authors=(base._work_author(raw_affiliations=("Dao Lab",)),)
    )
    resolution = resolve_identity(
        metadata, registry, [work], evidence_cutoff_ms=1000
    )
    assert resolution.identity_status == "identity_conflict"
    conflicted = project_quality(
        _unknown_input(identity=resolution, evidence_cutoff_ms=1000),
        registry,
    )
    assert conflicted.components[COMPONENT_CODE].state == "unknown"
    assert conflicted.components[COMPONENT_CODE].reason == "identity_conflict"
    assert conflicted.components[COMPONENT_AUTHOR].reason == "identity_conflict"

    independent = project_quality(
        _unknown_input(
            identity=resolution,
            repositories=(
                RepositoryEvidence(
                    "flash-attention", "accessible", True, 900
                ),
            ),
            evidence_cutoff_ms=1000,
        ),
        registry,
    )
    assert independent.components[COMPONENT_CODE].state == "known"
    assert independent.components[COMPONENT_CODE].value == 1.0
    assert independent.quality_score == 10.0
    assert independent.quality_coverage == 0.1


def test_quality_package_lazy_exports_scoring() -> None:
    import quality

    assert quality.project_quality is project_quality
    assert quality.QualityProjection.__module__ == "quality.scoring"
