"""Provider acquisition adapters and request budgeting."""

from __future__ import annotations

from importlib import import_module
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "ProviderBudget": ("acquisition.budget", "ProviderBudget"),
    "ArxivAttemptConfig": ("acquisition.arxiv", "ArxivAttemptConfig"),
    "ArxivAttemptError": ("acquisition.arxiv", "ArxivAttemptError"),
    "ArxivAttemptRejected": ("acquisition.arxiv", "ArxivAttemptRejected"),
    "ArxivAttemptSession": ("acquisition.arxiv", "ArxivAttemptSession"),
    "ArxivAttemptTimeout": ("acquisition.arxiv", "ArxivAttemptTimeout"),
    "GitHubAdapter": ("acquisition.github", "GitHubAdapter"),
    "GitHubConfig": ("acquisition.github", "GitHubConfig"),
    "GitHubFetchResult": ("acquisition.github", "GitHubFetchResult"),
    "HttpRequest": ("acquisition.transport", "HttpRequest"),
    "HttpResponse": ("acquisition.transport", "HttpResponse"),
    "SemanticScholarAdapter": (
        "acquisition.semantic_scholar",
        "SemanticScholarAdapter",
    ),
    "SemanticScholarConfig": (
        "acquisition.semantic_scholar",
        "SemanticScholarConfig",
    ),
    "SemanticScholarFetchResult": (
        "acquisition.semantic_scholar",
        "SemanticScholarFetchResult",
    ),
    "default_github_https_transport": (
        "acquisition.github",
        "default_github_https_transport",
    ),
    "default_https_transport": (
        "acquisition.semantic_scholar",
        "default_https_transport",
    ),
    "fetch_exact_arxiv_version": (
        "acquisition.arxiv",
        "fetch_exact_arxiv_version",
    ),
    "fetch_exact_arxiv_versions": (
        "acquisition.arxiv",
        "fetch_exact_arxiv_versions",
    ),
    "fetch_github_repository": (
        "acquisition.github",
        "fetch_github_repository",
    ),
    "install_arxiv_attempt_session": (
        "acquisition.arxiv",
        "install_arxiv_attempt_session",
    ),
    "validate_arxiv_query_url": (
        "acquisition.arxiv",
        "validate_arxiv_query_url",
    ),
    "fetch_semantic_scholar_citation": (
        "acquisition.semantic_scholar",
        "fetch_semantic_scholar_citation",
    ),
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
