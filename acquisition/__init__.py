"""Provider acquisition adapters and request budgeting."""

from __future__ import annotations

from importlib import import_module
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "ProviderBudget": ("acquisition.budget", "ProviderBudget"),
    "HttpRequest": ("acquisition.semantic_scholar", "HttpRequest"),
    "HttpResponse": ("acquisition.semantic_scholar", "HttpResponse"),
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
    "default_https_transport": (
        "acquisition.semantic_scholar",
        "default_https_transport",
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
