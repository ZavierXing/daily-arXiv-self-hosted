"""Source-backed evidence contracts, eligibility rules, and transactional storage."""

from __future__ import annotations

from importlib import import_module
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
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
    "evaluate_recorded_publication": ("quality.eligibility", "evaluate_recorded_publication"),
    "evaluate_citation": ("quality.eligibility", "evaluate_citation"),
    "evaluate_repository": ("quality.eligibility", "evaluate_repository"),
    "ProviderResponse": ("quality.outcomes", "ProviderResponse"),
    "SourceOutcome": ("quality.outcomes", "SourceOutcome"),
    "CanonicalRepository": ("quality.outcomes", "CanonicalRepository"),
    "classify_semantic_scholar_response": (
        "quality.outcomes",
        "classify_semantic_scholar_response",
    ),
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
    "semantic_scholar_lookup_path": ("quality.outcomes", "semantic_scholar_lookup_path"),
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
    "record_repository_observation": (
        "quality.storage",
        "record_repository_observation",
    ),
    "record_repository_attempt": ("quality.storage", "record_repository_attempt"),
    "record_provider_failure": ("quality.storage", "record_provider_failure"),
    "get_provider_state": ("quality.storage", "get_provider_state"),
    "provider_wait_until": ("quality.storage", "provider_wait_until"),
    "commit_citation_outcome": ("quality.storage", "commit_citation_outcome"),
    "commit_repository_outcome": ("quality.storage", "commit_repository_outcome"),
    "project_paper_evidence": ("quality.storage", "project_paper_evidence"),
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
    "TargetRecord": ("quality.targets", "TargetRecord"),
    "TargetRequest": ("quality.targets", "TargetRequest"),
    "TargetSet": ("quality.targets", "TargetSet"),
    "TargetSetError": ("quality.targets", "TargetSetError"),
    "TargetSetLimitError": ("quality.targets", "TargetSetLimitError"),
    "build_target_set": ("quality.targets", "build_target_set"),
    "create_target_set": ("quality.targets", "create_target_set"),
    "load_target_set": ("quality.targets", "load_target_set"),
    "persist_target_set": ("quality.targets", "persist_target_set"),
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
