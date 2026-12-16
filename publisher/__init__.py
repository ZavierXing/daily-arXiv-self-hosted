"""Static JSONL and manifest publisher backed by SQLite."""

from __future__ import annotations

from importlib import import_module
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "ManifestError": ("publisher.manifest", "ManifestError"),
    "parse_digest_manifest": ("publisher.manifest", "parse_digest_manifest"),
    "validate_digest_manifest": ("publisher.manifest", "validate_digest_manifest"),
    "manifest_object_relpath": ("publisher.manifest", "manifest_object_relpath"),
    "manifest_object_path": ("publisher.manifest", "manifest_object_path"),
    "PublisherError": ("publisher.publisher", "PublisherError"),
    "RebuildReport": ("publisher.publisher", "RebuildReport"),
    "build_appendix_c_sql": ("publisher.publisher", "build_appendix_c_sql"),
    "drain_dirty_from_db": ("publisher.publisher", "drain_dirty_from_db"),
    "ensure_managed_english_filename": ("publisher.publisher", "ensure_managed_english_filename"),
    "format_jsonl_record": ("publisher.publisher", "format_jsonl_record"),
    "rebuild_all_from_db": ("publisher.publisher", "rebuild_all_from_db"),
    "validate_existing_managed_jsonl": ("publisher.publisher", "validate_existing_managed_jsonl"),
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
