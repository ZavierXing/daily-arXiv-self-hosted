"""Storage package for SQLite WAL database, locking, config, and schema migration."""

from storage.config import (
    ConfigError,
    compute_research_focus_hash,
    get_analysis_profile,
    get_assets_dir,
    get_data_dir,
    get_db_path,
    get_lock_path,
    get_publish_legacy_profiles,
    get_repo_root,
    get_store_dir,
    validate_lease_config,
)
from storage.db import (
    DatabaseNotInitializedError,
    assert_sqlite_capabilities,
    conn,
    read_tx,
    write_tx,
)
from storage.locks import LockAcquisitionError, LockOrderError, file_lock
from storage.migrate import (
    MigrationError,
    MigrationReport,
    initialize_database,
    verify_store_permissions,
)
from storage.schema import (
    LEGACY_REC,
    TARGET_SCHEMA_VERSION,
    compute_content_hash,
    is_valid_date_str,
    normalize_arxiv_id,
    parse_arxiv_id_version,
    parse_managed_english_filename,
)

__all__ = [
    "ConfigError",
    "DatabaseNotInitializedError",
    "LEGACY_REC",
    "LockAcquisitionError",
    "LockOrderError",
    "MigrationError",
    "MigrationReport",
    "TARGET_SCHEMA_VERSION",
    "assert_sqlite_capabilities",
    "compute_content_hash",
    "compute_research_focus_hash",
    "conn",
    "file_lock",
    "get_analysis_profile",
    "get_assets_dir",
    "get_data_dir",
    "get_db_path",
    "get_lock_path",
    "get_publish_legacy_profiles",
    "get_repo_root",
    "get_store_dir",
    "initialize_database",
    "is_valid_date_str",
    "normalize_arxiv_id",
    "parse_arxiv_id_version",
    "parse_managed_english_filename",
    "read_tx",
    "validate_lease_config",
    "verify_store_permissions",
    "write_tx",
]
