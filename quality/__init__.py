"""Source-backed evidence contracts, eligibility rules, and transactional storage."""

from __future__ import annotations

from importlib import import_module
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "COMPONENT_ORDER": ("quality.scoring", "COMPONENT_ORDER"),
    "ComponentInput": ("quality.scoring", "ComponentInput"),
    "ComponentScore": ("quality.scoring", "ComponentScore"),
    "DisplayThresholds": ("quality.scoring", "DisplayThresholds"),
    "QUALITY_RULE_VERSION": ("quality.scoring", "QUALITY_RULE_VERSION"),
    "QUALITY_WEIGHTS": ("quality.scoring", "QUALITY_WEIGHTS"),
    "VENUE_TABLE_VERSION": ("quality.scoring", "VENUE_TABLE_VERSION"),
    "VenueTable": ("quality.scoring", "VenueTable"),
    "load_venue_table": ("quality.scoring", "load_venue_table"),
    "QualityBreakdown": ("quality.scoring", "QualityBreakdown"),
    "QualityProjection": ("quality.scoring", "QualityProjection"),
    "RepositoryEvidence": ("quality.scoring", "RepositoryEvidence"),
    "ScoringInput": ("quality.scoring", "ScoringInput"),
    "ScoringInputError": ("quality.scoring", "ScoringInputError"),
    "VenueEvidence": ("quality.scoring", "VenueEvidence"),
    "filter_for_display": ("quality.scoring", "filter_for_display"),
    "passes_display_thresholds": (
        "quality.scoring",
        "passes_display_thresholds",
    ),
    "project_quality": ("quality.scoring", "project_quality"),
    "quality_sort_key": ("quality.scoring", "quality_sort_key"),
    "rank_quality_projections": (
        "quality.scoring",
        "rank_quality_projections",
    ),
    "score_components": ("quality.scoring", "score_components"),
    "AUTHORIZATION_MANIFEST_SCHEMA_VERSION": (
        "quality.authorization",
        "AUTHORIZATION_MANIFEST_SCHEMA_VERSION",
    ),
    "AuthorizationManifest": (
        "quality.authorization",
        "AuthorizationManifest",
    ),
    "AuthorizationManifestError": (
        "quality.authorization",
        "AuthorizationManifestError",
    ),
    "apply_authorization_manifest": (
        "quality.authorization",
        "apply_authorization_manifest",
    ),
    "build_authorization_manifest": (
        "quality.authorization",
        "build_authorization_manifest",
    ),
    "check_claim_authorization": (
        "quality.authorization",
        "check_claim_authorization",
    ),
    "parse_authorization_manifest": (
        "quality.authorization",
        "parse_authorization_manifest",
    ),
    "revoke_authorization_manifest": (
        "quality.authorization",
        "revoke_authorization_manifest",
    ),
    "validate_authorization_current": (
        "quality.authorization",
        "validate_authorization_current",
    ),
    "IdentityCandidateAttempt": (
        "quality.identity_storage",
        "IdentityCandidateAttempt",
    ),
    "IdentityProviderAdmission": (
        "quality.identity_storage",
        "IdentityProviderAdmission",
    ),
    "IdentityProviderCommitResult": (
        "quality.identity_storage",
        "IdentityProviderCommitResult",
    ),
    "IdentityProviderState": (
        "quality.identity_storage",
        "IdentityProviderState",
    ),
    "admit_identity_provider_request": (
        "quality.identity_storage",
        "admit_identity_provider_request",
    ),
    "commit_identity_provider_result": (
        "quality.identity_storage",
        "commit_identity_provider_result",
    ),
    "get_identity_candidate_attempt": (
        "quality.identity_storage",
        "get_identity_candidate_attempt",
    ),
    "record_identity_candidate_failure": (
        "quality.identity_storage",
        "record_identity_candidate_failure",
    ),
    "get_identity_provider_state": (
        "quality.identity_storage",
        "get_identity_provider_state",
    ),
    "identity_provider_wait_until": (
        "quality.identity_storage",
        "identity_provider_wait_until",
    ),
    "IdentityWorkerConfig": (
        "quality.identity_worker",
        "IdentityWorkerConfig",
    ),
    "IdentityWorkerError": (
        "quality.identity_worker",
        "IdentityWorkerError",
    ),
    "IdentityWorkerOutcome": (
        "quality.identity_worker",
        "IdentityWorkerOutcome",
    ),
    "IdentityWorkerResult": (
        "quality.identity_worker",
        "IdentityWorkerResult",
    ),
    "disabled_report": (
        "quality.identity_worker",
        "disabled_report",
    ),
    "run_identity_worker": (
        "quality.identity_worker",
        "run_identity_worker",
    ),
    "IdentityStorageError": (
        "quality.identity_storage",
        "IdentityStorageError",
    ),
    "persist_authorization_batch": (
        "quality.identity_storage",
        "persist_authorization_batch",
    ),
    "record_identity_observation": (
        "quality.identity_storage",
        "record_identity_observation",
    ),
    "record_identity_resolution": (
        "quality.identity_storage",
        "record_identity_resolution",
    ),
    "revoke_authorization_batch": (
        "quality.identity_storage",
        "revoke_authorization_batch",
    ),
    "AnalysisAuthorization": ("quality.identity", "AnalysisAuthorization"),
    "AnalysisCandidate": ("quality.identity", "AnalysisCandidate"),
    "AuthorizationError": ("quality.identity", "AuthorizationError"),
    "CuratedPublicationResult": (
        "quality.identity",
        "CuratedPublicationResult",
    ),
    "IDENTITY_RESOLUTION_RULE_VERSION": (
        "quality.identity",
        "IDENTITY_RESOLUTION_RULE_VERSION",
    ),
    "IDENTITY_STATUS_CONFLICT": (
        "quality.identity",
        "IDENTITY_STATUS_CONFLICT",
    ),
    "IDENTITY_STATUS_UNVERIFIED": (
        "quality.identity",
        "IDENTITY_STATUS_UNVERIFIED",
    ),
    "IDENTITY_STATUS_VERIFIED": (
        "quality.identity",
        "IDENTITY_STATUS_VERIFIED",
    ),
    "IdentityContractError": ("quality.identity", "IdentityContractError"),
    "IdentityResolution": ("quality.identity", "IdentityResolution"),
    "MatchedAuthor": ("quality.identity", "MatchedAuthor"),
    "MatchedLab": ("quality.identity", "MatchedLab"),
    "MatchedOrganization": ("quality.identity", "MatchedOrganization"),
    "MatchedProject": ("quality.identity", "MatchedProject"),
    "PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION": (
        "quality.identity",
        "PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION",
    ),
    "PaperMetadata": ("quality.identity", "PaperMetadata"),
    "PreAnalysisEligibility": (
        "quality.identity",
        "PreAnalysisEligibility",
    ),
    "RecallDecision": ("quality.identity", "RecallDecision"),
    "WorkAuthor": ("quality.identity", "WorkAuthor"),
    "WorkInstitution": ("quality.identity", "WorkInstitution"),
    "WorkObservation": ("quality.identity", "WorkObservation"),
    "analysis_authorized": ("quality.identity", "analysis_authorized"),
    "build_analysis_authorization": (
        "quality.identity",
        "build_analysis_authorization",
    ),
    "canonical_arxiv_doi": ("quality.identity", "canonical_arxiv_doi"),
    "canonical_arxiv_identity": (
        "quality.identity",
        "canonical_arxiv_identity",
    ),
    "curated_publishable": ("quality.identity", "curated_publishable"),
    "evaluate_curated_publication": (
        "quality.identity",
        "evaluate_curated_publication",
    ),
    "metadata_observation_fingerprint": (
        "quality.identity",
        "metadata_observation_fingerprint",
    ),
    "normalize_doi": ("quality.identity", "normalize_doi"),
    "normalize_identity_text": (
        "quality.identity",
        "normalize_identity_text",
    ),
    "pre_analysis_eligibility_invariants": (
        "quality.identity",
        "pre_analysis_eligibility_invariants",
    ),
    "pre_analysis_eligible": ("quality.identity", "pre_analysis_eligible"),
    "recall_candidate": ("quality.identity", "recall_candidate"),
    "resolve_identity": ("quality.identity", "resolve_identity"),
    "select_publication_winner": (
        "quality.identity",
        "select_publication_winner",
    ),
    "work_observation_payload_hash": (
        "quality.identity",
        "work_observation_payload_hash",
    ),
    "AliasResolution": ("quality.registry", "AliasResolution"),
    "AmbiguousAliasDeclaration": (
        "quality.registry",
        "AmbiguousAliasDeclaration",
    ),
    "AuthorRecord": ("quality.registry", "AuthorRecord"),
    "LabRecord": ("quality.registry", "LabRecord"),
    "OrganizationRecord": ("quality.registry", "OrganizationRecord"),
    "ProjectContributor": ("quality.registry", "ProjectContributor"),
    "ProjectRecord": ("quality.registry", "ProjectRecord"),
    "RegistryBundle": ("quality.registry", "RegistryBundle"),
    "RegistryError": ("quality.registry", "RegistryError"),
    "RegistryFormatError": ("quality.registry", "RegistryFormatError"),
    "RegistryValidationError": (
        "quality.registry",
        "RegistryValidationError",
    ),
    "RegistryVersionError": ("quality.registry", "RegistryVersionError"),
    "REGISTRY_SCHEMA_VERSION": ("quality.registry", "REGISTRY_SCHEMA_VERSION"),
    "MANIFEST_SCHEMA_VERSION": ("quality.screening", "MANIFEST_SCHEMA_VERSION"),
    "REPORT_SCHEMA_VERSION": ("quality.screening", "REPORT_SCHEMA_VERSION"),
    "SCREENING_FIXTURE_SCHEMA_VERSION": (
        "quality.screening",
        "SCREENING_FIXTURE_SCHEMA_VERSION",
    ),
    "screen_snapshot": (
        "quality.screening",
        "screen_snapshot",
    ),
    "ScreeningFixture": ("quality.screening", "ScreeningFixture"),
    "ScreeningInputError": ("quality.screening", "ScreeningInputError"),
    "ScreeningRun": ("quality.screening", "ScreeningRun"),
    "load_screening_fixture": (
        "quality.screening",
        "load_screening_fixture",
    ),
    "screen_fixture": ("quality.screening", "screen_fixture"),
    "create_registry_bundle": ("quality.registry", "create_registry_bundle"),
    "load_registry_bundle": ("quality.registry", "load_registry_bundle"),
    "normalize_registry_alias": (
        "quality.registry",
        "normalize_registry_alias",
    ),
    "parse_registry_bundle": ("quality.registry", "parse_registry_bundle"),
    "write_registry_bundle": ("quality.registry", "write_registry_bundle"),
    "OPENALEX_API_HOST": ("quality.openalex", "OPENALEX_API_HOST"),
    "OPENALEX_SOURCE_VERSION": ("quality.openalex", "OPENALEX_SOURCE_VERSION"),
    "OpenAlexParseError": ("quality.openalex", "OpenAlexParseError"),
    "OpenAlexWorkOutcome": ("quality.openalex", "OpenAlexWorkOutcome"),
    "OpenAlexWorkRecord": ("quality.openalex", "OpenAlexWorkRecord"),
    "canonical_openalex_request_identity": (
        "quality.openalex",
        "canonical_openalex_request_identity",
    ),
    "classify_openalex_response": (
        "quality.openalex",
        "classify_openalex_response",
    ),
    "openalex_work_lookup_path": ("quality.openalex", "openalex_work_lookup_path"),
    "parse_openalex_retry_after_ms": (
        "quality.openalex",
        "parse_openalex_retry_after_ms",
    ),
    "parse_openalex_work_record": ("quality.openalex", "parse_openalex_work_record"),
    "parse_openalex_works_payload": (
        "quality.openalex",
        "parse_openalex_works_payload",
    ),
    "validate_openalex_redirect": ("quality.openalex", "validate_openalex_redirect"),
    "SEMANTIC_SCHOLAR_API_HOST": (
        "quality.semantic_scholar",
        "SEMANTIC_SCHOLAR_API_HOST",
    ),
    "SEMANTIC_SCHOLAR_API_PORT": (
        "quality.semantic_scholar",
        "SEMANTIC_SCHOLAR_API_PORT",
    ),
    "SEMANTIC_SCHOLAR_IDENTITY_FIELDS": (
        "quality.semantic_scholar",
        "SEMANTIC_SCHOLAR_IDENTITY_FIELDS",
    ),
    "SEMANTIC_SCHOLAR_SOURCE_VERSION": (
        "quality.semantic_scholar",
        "SEMANTIC_SCHOLAR_SOURCE_VERSION",
    ),
    "S2_STATUS_VERIFIED": ("quality.semantic_scholar", "S2_STATUS_VERIFIED"),
    "S2_STATUS_AMBIGUOUS": ("quality.semantic_scholar", "S2_STATUS_AMBIGUOUS"),
    "S2_STATUS_NOT_FOUND": ("quality.semantic_scholar", "S2_STATUS_NOT_FOUND"),
    "S2_STATUS_MISMATCHED": ("quality.semantic_scholar", "S2_STATUS_MISMATCHED"),
    "S2_STATUS_PARTIAL": ("quality.semantic_scholar", "S2_STATUS_PARTIAL"),
    "S2_STATUS_RATE_LIMITED": (
        "quality.semantic_scholar",
        "S2_STATUS_RATE_LIMITED",
    ),
    "S2_STATUS_AUTH_FAILURE": (
        "quality.semantic_scholar",
        "S2_STATUS_AUTH_FAILURE",
    ),
    "S2_STATUS_TIMEOUT": ("quality.semantic_scholar", "S2_STATUS_TIMEOUT"),
    "S2_STATUS_NETWORK_ERROR": (
        "quality.semantic_scholar",
        "S2_STATUS_NETWORK_ERROR",
    ),
    "S2_STATUS_SERVER_ERROR": (
        "quality.semantic_scholar",
        "S2_STATUS_SERVER_ERROR",
    ),
    "S2_STATUS_HTTP_ERROR": ("quality.semantic_scholar", "S2_STATUS_HTTP_ERROR"),
    "S2_STATUS_MALFORMED": ("quality.semantic_scholar", "S2_STATUS_MALFORMED"),
    "S2_STATUS_OVERSIZED": ("quality.semantic_scholar", "S2_STATUS_OVERSIZED"),
    "S2_STATUS_REDIRECT": ("quality.semantic_scholar", "S2_STATUS_REDIRECT"),
    "S2_STATUS_REDIRECT_REJECTED": (
        "quality.semantic_scholar",
        "S2_STATUS_REDIRECT_REJECTED",
    ),
    "S2_STATUS_INVALID_IDENTIFIER": (
        "quality.semantic_scholar",
        "S2_STATUS_INVALID_IDENTIFIER",
    ),
    "S2_STATUS_CEILING_EXCEEDED": (
        "quality.semantic_scholar",
        "S2_STATUS_CEILING_EXCEEDED",
    ),
    "S2_SUPPLEMENTAL_AMBIGUOUS": (
        "quality.semantic_scholar",
        "S2_SUPPLEMENTAL_AMBIGUOUS",
    ),
    "S2_SUPPLEMENTAL_ERROR": (
        "quality.semantic_scholar",
        "S2_SUPPLEMENTAL_ERROR",
    ),
    "S2_SUPPLEMENTAL_NOT_FOUND": (
        "quality.semantic_scholar",
        "S2_SUPPLEMENTAL_NOT_FOUND",
    ),
    "S2_SUPPLEMENTAL_RATE_LIMITED": (
        "quality.semantic_scholar",
        "S2_SUPPLEMENTAL_RATE_LIMITED",
    ),
    "S2_SUPPLEMENTAL_VERIFIED": (
        "quality.semantic_scholar",
        "S2_SUPPLEMENTAL_VERIFIED",
    ),
    "SemanticScholarIdentityOutcome": (
        "quality.semantic_scholar",
        "SemanticScholarIdentityOutcome",
    ),
    "SemanticScholarParseError": (
        "quality.semantic_scholar",
        "SemanticScholarParseError",
    ),
    "canonical_semantic_scholar_request_identity": (
        "quality.semantic_scholar",
        "canonical_semantic_scholar_request_identity",
    ),
    "classify_semantic_scholar_identity_response": (
        "quality.semantic_scholar",
        "classify_semantic_scholar_identity_response",
    ),
    "parse_semantic_scholar_retry_after_ms": (
        "quality.semantic_scholar",
        "parse_semantic_scholar_retry_after_ms",
    ),
    "parse_semantic_scholar_identity_payload": (
        "quality.semantic_scholar",
        "parse_semantic_scholar_identity_payload",
    ),
    "semantic_scholar_identity_lookup_path": (
        "quality.semantic_scholar",
        "semantic_scholar_identity_lookup_path",
    ),
    "validate_semantic_scholar_redirect": (
        "quality.semantic_scholar",
        "validate_semantic_scholar_redirect",
    ),
    "SemanticScholarWorkerConfig": (
        "quality.semantic_scholar_worker",
        "SemanticScholarWorkerConfig",
    ),
    "SemanticScholarWorkerError": (
        "quality.semantic_scholar_worker",
        "SemanticScholarWorkerError",
    ),
    "SemanticScholarWorkerOutcome": (
        "quality.semantic_scholar_worker",
        "SemanticScholarWorkerOutcome",
    ),
    "SemanticScholarWorkerResult": (
        "quality.semantic_scholar_worker",
        "SemanticScholarWorkerResult",
    ),
    "disabled_semantic_scholar_report": (
        "quality.semantic_scholar_worker",
        "disabled_report",
    ),
    "run_semantic_scholar_worker": (
        "quality.semantic_scholar_worker",
        "run_semantic_scholar_worker",
    ),
    "ArxivMetadataAttempt": ("quality.models", "ArxivMetadataAttempt"),
    "ArxivMetadataObservation": ("quality.models", "ArxivMetadataObservation"),
    "CitationAttempt": ("quality.models", "CitationAttempt"),
    "CitationObservation": ("quality.models", "CitationObservation"),
    "CommitResult": ("quality.models", "CommitResult"),
    "ProviderState": ("quality.models", "ProviderState"),
    "RepositoryAttempt": ("quality.models", "RepositoryAttempt"),
    "RepositoryDeclaration": ("quality.models", "RepositoryDeclaration"),
    "RepositoryObservation": ("quality.models", "RepositoryObservation"),
    "FreshnessPolicy": ("quality.eligibility", "FreshnessPolicy"),
    "DEFAULT_FRESHNESS_POLICY": ("quality.eligibility", "DEFAULT_FRESHNESS_POLICY"),
    "ELIGIBILITY_RULE_VERSION": ("quality.eligibility", "ELIGIBILITY_RULE_VERSION"),
    "ELIGIBILITY_RULE_NAME": ("quality.eligibility", "ELIGIBILITY_RULE_NAME"),
    "evaluate_recorded_publication": ("quality.eligibility", "evaluate_recorded_publication"),
    "evaluate_citation": ("quality.eligibility", "evaluate_citation"),
    "evaluate_repository": ("quality.eligibility", "evaluate_repository"),
    "ProviderResponse": ("quality.outcomes", "ProviderResponse"),
    "SourceOutcome": ("quality.outcomes", "SourceOutcome"),
    "CanonicalRepository": ("quality.outcomes", "CanonicalRepository"),
    "classify_github_repository_response": (
        "quality.outcomes",
        "classify_github_repository_response",
    ),
    "parse_github_declarations": ("quality.outcomes", "parse_github_declarations"),
    "parse_github_response_full_name": (
        "quality.outcomes",
        "parse_github_response_full_name",
    ),
    "parse_provider_arxiv_id": ("quality.outcomes", "parse_provider_arxiv_id"),
    "strict_normalize_arxiv_id": ("quality.outcomes", "strict_normalize_arxiv_id"),
    "comments_contain_publication_statement": (
        "quality.eligibility",
        "comments_contain_publication_statement",
    ),
    "has_recorded_publication_information": (
        "quality.eligibility",
        "has_recorded_publication_information",
    ),
    "allocate_fetch_token": ("quality.storage", "allocate_fetch_token"),
    "record_arxiv_metadata_observation": (
        "quality.storage",
        "record_arxiv_metadata_observation",
    ),
    "record_arxiv_metadata_attempt": ("quality.storage", "record_arxiv_metadata_attempt"),
    "record_citation_observation": ("quality.storage", "record_citation_observation"),
    "record_citation_attempt": ("quality.storage", "record_citation_attempt"),
    "record_citation_provider_attempt": (
        "quality.storage",
        "record_citation_provider_attempt",
    ),
    "record_repository_observation": (
        "quality.storage",
        "record_repository_observation",
    ),
    "record_repository_attempt": ("quality.storage", "record_repository_attempt"),
    "record_repository_provider_attempt": (
        "quality.storage",
        "record_repository_provider_attempt",
    ),
    "record_provider_failure": ("quality.storage", "record_provider_failure"),
    "get_provider_state": ("quality.storage", "get_provider_state"),
    "provider_wait_until": ("quality.storage", "provider_wait_until"),
    "commit_citation_outcome": ("quality.storage", "commit_citation_outcome"),
    "commit_repository_outcome": ("quality.storage", "commit_repository_outcome"),
    "project_paper_evidence": ("quality.storage", "project_paper_evidence"),
    "project_paper_evidence_snapshot": (
        "quality.snapshot",
        "project_paper_evidence_snapshot",
    ),
    "evaluate_paper_evidence_snapshot": (
        "quality.snapshot",
        "evaluate_paper_evidence_snapshot",
    ),
    "DATE_EVIDENCE_SCHEMA_VERSION": (
        "quality.projection",
        "DATE_EVIDENCE_SCHEMA_VERSION",
    ),
    "date_evidence_version_key": (
        "quality.projection",
        "date_evidence_version_key",
    ),
    "project_date_evidence": ("quality.projection", "project_date_evidence"),
    "project_date_evidence_snapshot": (
        "quality.projection",
        "project_date_evidence_snapshot",
    ),
    "build_date_evidence_projection": (
        "quality.projection",
        "build_date_evidence_projection",
    ),
    "build_date_evidence": ("quality.projection", "build_date_evidence"),
    "resolve_member_evidence": (
        "quality.projection",
        "resolve_member_evidence",
    ),
    "list_repository_associations": ("quality.storage", "list_repository_associations"),
    "list_repository_attempt_events": (
        "quality.storage",
        "list_repository_attempt_events",
    ),
    "prune_unreferenced_repository_evidence": (
        "quality.storage",
        "prune_unreferenced_repository_evidence",
    ),
    "MAX_TARGET_SET_SIZE": ("quality.targets", "MAX_TARGET_SET_SIZE"),
    "TARGET_MODES": ("quality.targets", "TARGET_MODES"),
    "TARGET_POLICIES": ("quality.targets", "TARGET_POLICIES"),
    "TARGET_POLICY_DISPLAYED": ("quality.targets", "TARGET_POLICY_DISPLAYED"),
    "TARGET_POLICY_PRE_GATE": ("quality.targets", "TARGET_POLICY_PRE_GATE"),
    "TARGET_SOURCE_PRE_GATE": ("quality.targets", "TARGET_SOURCE_PRE_GATE"),
    "TargetRecord": ("quality.targets", "TargetRecord"),
    "TargetRequest": ("quality.targets", "TargetRequest"),
    "TargetSet": ("quality.targets", "TargetSet"),
    "TargetSetError": ("quality.targets", "TargetSetError"),
    "TargetSetLimitError": ("quality.targets", "TargetSetLimitError"),
    "build_pre_gate_target_set": ("quality.targets", "build_pre_gate_target_set"),
    "build_target_set": ("quality.targets", "build_target_set"),
    "create_target_set": ("quality.targets", "create_target_set"),
    "load_target_set": ("quality.targets", "load_target_set"),
    "persist_target_set": ("quality.targets", "persist_target_set"),
    "TARGET_SET_SNAPSHOT_VERSION": (
        "quality.targets",
        "TARGET_SET_SNAPSHOT_VERSION",
    ),
    "serialize_target_set": ("quality.targets", "serialize_target_set"),
    "deserialize_target_set": ("quality.targets", "deserialize_target_set"),
    "DEFAULT_BUDGET_RETRY_MS": ("quality.worker", "DEFAULT_BUDGET_RETRY_MS"),
    "DEFAULT_LEASE_MS": ("quality.worker", "DEFAULT_LEASE_MS"),
    "DEFAULT_PROVIDER_BUDGETS": ("quality.worker", "DEFAULT_PROVIDER_BUDGETS"),
    "DEFAULT_RETRY_DELAY_MS": ("quality.worker", "DEFAULT_RETRY_DELAY_MS"),
    "WorkerBudgetState": ("quality.worker", "WorkerBudgetState"),
    "WorkerContext": ("quality.worker", "WorkerContext"),
    "WorkerError": ("quality.worker", "WorkerError"),
    "WorkerFetchResult": ("quality.worker", "WorkerFetchResult"),
    "WorkerRunResult": ("quality.worker", "WorkerRunResult"),
    "WorkerRunState": ("quality.worker", "WorkerRunState"),
    "WorkerStateError": ("quality.worker", "WorkerStateError"),
    "WorkerWorkItem": ("quality.worker", "WorkerWorkItem"),
    "create_successor_worker_run": (
        "quality.worker",
        "create_successor_worker_run",
    ),
    "initialize_worker_run": ("quality.worker", "initialize_worker_run"),
    "inspect_worker_run": ("quality.worker", "inspect_worker_run"),
    "run_quality_worker": ("quality.worker", "run_quality_worker"),
}

__all__ = sorted(_LAZY_EXPORTS)


def __getattr__(name: str) -> Any:
    try:
        module_name, attribute = _LAZY_EXPORTS[name]
    except KeyError as exc:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from exc
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(__all__)
