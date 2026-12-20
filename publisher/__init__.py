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
    "SelectionContext": ("publisher.selection", "SelectionContext"),
    "TargetResolution": ("publisher.selection", "TargetResolution"),
    "build_appendix_c_sql": ("publisher.selection", "build_appendix_c_sql"),
    "iter_displayed_records": ("publisher.selection", "iter_displayed_records"),
    "iter_pre_gate_evidence_records": (
        "publisher.selection",
        "iter_pre_gate_evidence_records",
    ),
    "select_pre_gate_evidence_records": (
        "publisher.selection",
        "select_pre_gate_evidence_records",
    ),
    "resolve_paper_target": ("publisher.selection", "resolve_paper_target"),
    "resolve_selection_context": ("publisher.selection", "resolve_selection_context"),
    "resolve_target": ("publisher.selection", "resolve_target"),
    "resolve_version_target": ("publisher.selection", "resolve_version_target"),
    "select_displayed_records": ("publisher.selection", "select_displayed_records"),
    "drain_dirty_from_db": ("publisher.publisher", "drain_dirty_from_db"),
    "cutover_to_digest": ("publisher.publisher", "cutover_to_digest"),
    "ensure_managed_english_filename": ("publisher.publisher", "ensure_managed_english_filename"),
    "format_jsonl_record": ("publisher.publisher", "format_jsonl_record"),
    "project_date_evidence": ("quality.projection", "project_date_evidence"),
    "project_date_evidence_snapshot": (
        "quality.projection",
        "project_date_evidence_snapshot",
    ),
    "resolve_member_evidence": (
        "quality.projection",
        "resolve_member_evidence",
    ),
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
