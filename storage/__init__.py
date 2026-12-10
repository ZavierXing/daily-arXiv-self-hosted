"""Storage package for SQLite WAL database, locking, config, and schema migration."""

from __future__ import annotations

from importlib import import_module
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "ConfigError": ("storage.config", "ConfigError"),
    "compute_research_focus_hash": ("storage.config", "compute_research_focus_hash"),
    "get_analysis_profile": ("storage.config", "get_analysis_profile"),
    "get_assets_dir": ("storage.config", "get_assets_dir"),
    "get_data_dir": ("storage.config", "get_data_dir"),
    "get_db_path": ("storage.config", "get_db_path"),
    "get_lock_path": ("storage.config", "get_lock_path"),
    "get_publish_legacy_profiles": ("storage.config", "get_publish_legacy_profiles"),
    "get_repo_root": ("storage.config", "get_repo_root"),
    "get_store_dir": ("storage.config", "get_store_dir"),
    "validate_lease_config": ("storage.config", "validate_lease_config"),
    "DatabaseNotInitializedError": ("storage.db", "DatabaseNotInitializedError"),
    "assert_sqlite_capabilities": ("storage.db", "assert_sqlite_capabilities"),
    "conn": ("storage.db", "conn"),
    "read_tx": ("storage.db", "read_tx"),
    "write_tx": ("storage.db", "write_tx"),
    "LockAcquisitionError": ("storage.locks", "LockAcquisitionError"),
    "LockOrderError": ("storage.locks", "LockOrderError"),
    "file_lock": ("storage.locks", "file_lock"),
    "MigrationError": ("storage.migrate", "MigrationError"),
    "MigrationReport": ("storage.migrate", "MigrationReport"),
    "initialize_database": ("storage.migrate", "initialize_database"),
    "verify_store_permissions": ("storage.migrate", "verify_store_permissions"),
    "LEGACY_REC": ("storage.schema", "LEGACY_REC"),
    "TARGET_SCHEMA_VERSION": ("storage.schema", "TARGET_SCHEMA_VERSION"),
    "compute_content_hash": ("storage.schema", "compute_content_hash"),
    "is_valid_date_str": ("storage.schema", "is_valid_date_str"),
    "normalize_arxiv_id": ("storage.schema", "normalize_arxiv_id"),
    "parse_arxiv_id_version": ("storage.schema", "parse_arxiv_id_version"),
    "parse_managed_english_filename": ("storage.schema", "parse_managed_english_filename"),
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
