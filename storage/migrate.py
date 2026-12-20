"""Transactional SQLite schema initialization and baseline-to-target migration."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from storage.config import get_db_path, get_store_dir
from storage.db import assert_sqlite_capabilities, configure_connection
from storage.locks import ensure_private_dir_tree, file_lock
from storage.schema import (
    LEGACY_REC,
    TARGET_SCHEMA_VERSION,
    TARGET_TABLE_MAP,
    TARGET_TABLES,
    TableSpec,
    normalize_arxiv_id,
)


class MigrationError(RuntimeError):
    """Raised when schema migration or pre-commit validation fails."""


# Released baseline is schema version 1 and the current canonical target is version 6.
# Legacy version "0" is the historical migration sentinel used by older stores/tests;
# unreleased intermediate versions 2-4 remain advisory for existing upgrade coverage.
_KNOWN_SCHEMA_VERSIONS = frozenset({"0", "1", "2", "3", "4", "5", "6"})
_QUALITY_TABLE_NAMES = frozenset(
    spec.name for spec in TARGET_TABLES if spec.name.startswith("quality_")
)
_ASCII_LOWER_TABLE = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"
)


def _sqlite_name_key(name: str) -> str:
    """SQLite folds ASCII letters in identifiers; match that resolution."""
    return name.translate(_ASCII_LOWER_TABLE)


def _find_existing_table(existing: set[str], reserved_name: str) -> str | None:
    target_key = _sqlite_name_key(reserved_name)
    matches = sorted(
        name for name in existing if _sqlite_name_key(name) == target_key
    )
    return matches[0] if matches else None


def _component_has_quality_tables(existing: set[str]) -> bool:
    reserved = {_sqlite_name_key(name) for name in _QUALITY_TABLE_NAMES}
    return any(_sqlite_name_key(name) in reserved for name in existing)


def _find_reserved_metadata_object(
    c: sqlite3.Connection,
) -> tuple[str, str] | None:
    rows = c.execute(
        "SELECT type, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
    ).fetchall()
    matches = sorted(
        ((str(row["type"]), str(row["name"])) for row in rows
         if _sqlite_name_key(str(row["name"])) == "schema_meta"),
        key=lambda item: (item[0], item[1]),
    )
    if not matches:
        return None
    if len(matches) > 1:
        raise MigrationError(
            "Corrupt schema metadata: multiple reserved schema_meta objects"
        )
    return matches[0]


def _validate_existing_schema_marker(
    c: sqlite3.Connection,
    existing: set[str],
    metadata_table: str | None = None,
) -> tuple[str | None, str | None]:
    metadata_object = _find_reserved_metadata_object(c)
    if metadata_object is not None:
        object_type, object_name = metadata_object
        if object_type != "table":
            raise MigrationError(
                "Corrupt schema metadata: reserved schema_meta name is a "
                f"{object_type}, not a table"
            )
        metadata_table = object_name
    if metadata_table is not None:
        try:
            rows = c.execute(
                f"SELECT value FROM {_quote_ident(metadata_table)} "
                "WHERE key='target_schema_version'"
            ).fetchall()
        except sqlite3.Error as exc:
            raise MigrationError(
                "Schema metadata is unreadable; refusing to migrate"
            ) from exc
        if len(rows) > 1:
            raise MigrationError(
                "Corrupt schema metadata: duplicate target_schema_version markers"
            )
        if not rows:
            if _component_has_quality_tables(existing):
                raise MigrationError(
                    "Missing schema version marker on a database with quality tables"
                )
            return None, metadata_table
        value = rows[0]["value"]
        if not isinstance(value, str) or value not in _KNOWN_SCHEMA_VERSIONS:
            raise MigrationError(
                f"Unsupported or corrupt schema version: {value!r}"
            )
        return value, metadata_table
    if _component_has_quality_tables(existing):
        raise MigrationError(
            "Missing schema metadata on a database with quality tables"
        )
    return None, None


class _MigrationCursor(sqlite3.Cursor):
    """Cursor that forbids implicit-COMMIT executescript() inside active migration transactions."""

    def executescript(self, sql_script: str) -> sqlite3.Cursor:
        if self.connection.in_transaction:
            raise MigrationError(
                "executescript() is forbidden inside an active migration transaction"
            )
        return super().executescript(sql_script)


class _MigrationConnection(sqlite3.Connection):
    """SQLite connection that forbids executescript() across connection and all cursors."""

    def cursor(self, factory: type[sqlite3.Cursor] | None = None) -> sqlite3.Cursor:
        if factory is None:
            return super().cursor(_MigrationCursor)
        if not isinstance(factory, type) or not issubclass(factory, _MigrationCursor):
            raise MigrationError("Custom cursor factories must inherit from _MigrationCursor")
        return super().cursor(factory)

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql: str, seq_of_parameters: Any, /) -> sqlite3.Cursor:
        return self.cursor().executemany(sql, seq_of_parameters)

    def executescript(self, sql_script: str) -> sqlite3.Cursor:
        if self.in_transaction:
            raise MigrationError(
                "executescript() is forbidden inside an active migration transaction"
            )
        return super().executescript(sql_script)


@dataclass
class MigrationReport:
    actions: dict[str, str] = field(default_factory=dict)
    marks_merged: int = 0
    reviews_merged: int = 0
    source_backfilled: int = 0
    batch_id_backfilled: int = 0
    papers_backfilled: int = 0
    orphan_job_attempts_before: int = 0
    orphan_job_attempts_after: int = 0
    sqlite_version: str = sqlite3.sqlite_version


def _normalize_sql(sql: str | None) -> str:
    if not sql:
        return ""
    s = re.sub(r"--[^\n]*", " ", sql)
    s = re.sub(r"\s+", " ", s).strip()
    s = re.sub(r"\bCREATE TABLE IF NOT EXISTS\b", "CREATE TABLE", s, flags=re.IGNORECASE)
    s = re.sub(r'"([A-Za-z_][A-Za-z0-9_]*)"', r"\1", s)
    s = re.sub(r"\bCREATE UNIQUE INDEX IF NOT EXISTS\b", "CREATE UNIQUE INDEX", s, flags=re.IGNORECASE)
    s = re.sub(r"\bCREATE INDEX IF NOT EXISTS\b", "CREATE INDEX", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*\(\s*", "(", s)
    s = re.sub(r"\s*\)\s*", ")", s)
    s = re.sub(r"\s*,\s*", ",", s)
    return s


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _table_columns(c: sqlite3.Connection, table: str) -> list[tuple[Any, ...]]:
    rows = c.execute(f"PRAGMA table_info({_quote_ident(table)})").fetchall()
    return [
        (r["name"], (r["type"] or "").upper(), int(r["notnull"]), r["dflt_value"], int(r["pk"]))
        for r in rows
    ]


def _table_indexes(
    c: sqlite3.Connection, table: str
) -> tuple[dict[str, tuple[int, tuple[str, ...]]], set[tuple[str, ...]]]:
    explicit: dict[str, tuple[int, tuple[str, ...]]] = {}
    unique_sets: set[tuple[str, ...]] = set()
    for idx in c.execute(f"PRAGMA index_list({_quote_ident(table)})").fetchall():
        idx_name = idx["name"]
        unique = int(idx["unique"])
        cols = tuple(
            r["name"]
            for r in sorted(
                c.execute(f"PRAGMA index_info({_quote_ident(idx_name)})").fetchall(),
                key=lambda x: int(x["seqno"]),
            )
        )
        if idx["origin"] == "u" or idx_name.startswith("sqlite_autoindex_"):
            if unique:
                unique_sets.add(cols)
        else:
            explicit[idx_name] = (unique, cols)
    return explicit, unique_sets


def _table_index_sqls(c: sqlite3.Connection, table: str) -> dict[str, str]:
    rows = c.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='index' "
        "AND tbl_name=? COLLATE NOCASE AND sql IS NOT NULL",
        (table,),
    ).fetchall()
    return {r["name"]: _normalize_sql(r["sql"]) for r in rows}


def _table_trigger_sqls(c: sqlite3.Connection, table: str) -> dict[str, str]:
    rows = c.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' "
        "AND tbl_name=? COLLATE NOCASE AND sql IS NOT NULL",
        (table,),
    ).fetchall()
    return {r["name"]: _normalize_sql(r["sql"]) for r in rows}


def _managed_trigger_names(ref: sqlite3.Connection) -> set[str]:
    names: set[str] = set()
    for spec in TARGET_TABLES:
        if not spec.triggers_sql:
            continue
        for name in _table_trigger_sqls(ref, spec.name):
            names.add(_sqlite_name_key(name))
    return names


def _table_relevant_trigger_sqls(
    c: sqlite3.Connection,
    spec: TableSpec,
    managed_trigger_names: set[str],
) -> dict[str, str]:
    triggers = _table_trigger_sqls(c, spec.name)
    if spec.triggers_sql:
        return triggers
    return {
        name: sql
        for name, sql in triggers.items()
        if _sqlite_name_key(name) in managed_trigger_names
    }


def _table_fks(c: sqlite3.Connection, table: str) -> list[tuple[str, str, str, str, str]]:
    rows = c.execute(f"PRAGMA foreign_key_list({_quote_ident(table)})").fetchall()
    return sorted(
        (
            r["table"],
            r["from"],
            r["to"] or "",
            (r["on_update"] or "").upper(),
            (r["on_delete"] or "").upper(),
        )
        for r in rows
    )


def _table_sql(c: sqlite3.Connection, table: str) -> str:
    row = c.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' "
        "AND name=? COLLATE NOCASE",
        (table,),
    ).fetchone()
    if row is None:
        return ""
    raw_sql = row["sql"] or ""
    actual_name = str(row["name"])
    if actual_name != table and raw_sql:
        pattern = re.compile(
            r'(?is)\A(\s*CREATE\s+TABLE\s+)(?:"'
            + re.escape(actual_name)
            + r'"|'
            + re.escape(actual_name)
            + r')(?=\s*\()'
        )
        raw_sql = pattern.sub(lambda m: m.group(1) + f'"{table}"', raw_sql, count=1)
    return _normalize_sql(raw_sql)


def _build_reference_db() -> sqlite3.Connection:
    ref = sqlite3.connect(":memory:", isolation_level=None)
    ref.row_factory = sqlite3.Row
    ref.execute("PRAGMA foreign_keys=ON")
    for spec in TARGET_TABLES:
        ref.execute(spec.create_sql)
        for idx_sql in spec.indexes_sql:
            ref.execute(idx_sql)
        for trigger_sql in spec.triggers_sql:
            ref.execute(trigger_sql)
    return ref


def _validate_target_schema(c: sqlite3.Connection, ref: sqlite3.Connection) -> list[str]:
    errors: list[str] = []
    managed_trigger_names = _managed_trigger_names(ref)
    for spec in TARGET_TABLES:
        name = spec.name
        got_cols = _table_columns(c, name)
        exp_cols = _table_columns(ref, name)
        if got_cols != exp_cols:
            errors.append(f"{name}: column mismatch got={got_cols} expected={exp_cols}")

        got_idx, got_uniq = _table_indexes(c, name)
        exp_idx, exp_uniq = _table_indexes(ref, name)
        if got_idx != exp_idx:
            errors.append(f"{name}: index mismatch got={got_idx} expected={exp_idx}")
        if got_uniq != exp_uniq:
            errors.append(f"{name}: unique constraint mismatch got={got_uniq} expected={exp_uniq}")

        got_idx_sqls = _table_index_sqls(c, name)
        exp_idx_sqls = _table_index_sqls(ref, name)
        if got_idx_sqls != exp_idx_sqls:
            errors.append(
                f"{name}: index SQL mismatch got={got_idx_sqls} expected={exp_idx_sqls}"
            )

        got_triggers = _table_relevant_trigger_sqls(
            c, spec, managed_trigger_names
        )
        exp_triggers = _table_relevant_trigger_sqls(
            ref, spec, managed_trigger_names
        )
        if got_triggers != exp_triggers:
            errors.append(
                f"{name}: trigger mismatch got={got_triggers} expected={exp_triggers}"
            )

        got_fks = _table_fks(c, name)
        exp_fks = _table_fks(ref, name)
        if got_fks != exp_fks:
            errors.append(f"{name}: foreign key mismatch got={got_fks} expected={exp_fks}")

        got_sql = _table_sql(c, name)
        exp_sql = _table_sql(ref, name)
        if got_sql != exp_sql:
            errors.append(f"{name}: sqlite_master SQL mismatch")
    return errors


def _validate_persisted_resolution_rows(c: sqlite3.Connection) -> None:
    cursor = c.execute(
        "SELECT * FROM quality_identity_resolutions ORDER BY resolution_id"
    )
    first = cursor.fetchone()
    if first is None:
        return
    spec = TARGET_TABLE_MAP["quality_identity_resolutions"]
    checker = sqlite3.connect(":memory:")
    checker.row_factory = sqlite3.Row
    try:
        checker.execute(spec.create_sql)
        for trigger_sql in spec.triggers_sql:
            checker.execute(trigger_sql)
        columns = [row[1] for row in checker.execute(
            "PRAGMA table_info(quality_identity_resolutions)"
        ).fetchall()]
        column_sql = ", ".join(_quote_ident(column) for column in columns)
        placeholders = ", ".join("?" for _ in columns)
        insert_sql = (
            f"INSERT INTO quality_identity_resolutions ({column_sql}) "
            f"VALUES ({placeholders})"
        )
        row = first
        while row is not None:
            try:
                checker.execute(
                    insert_sql, tuple(row[column] for column in columns)
                )
            except sqlite3.Error as exc:
                raise MigrationError(
                    "Invalid persisted identity resolution row "
                    f"{row['resolution_id']}: {exc}"
                ) from exc
            checker.execute(
                "DELETE FROM quality_identity_resolutions WHERE resolution_id=?",
                (row["resolution_id"],),
            )
            row = cursor.fetchone()
    finally:
        cursor.close()
        checker.close()


def _existing_tables(c: sqlite3.Connection) -> set[str]:
    rows = c.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    ).fetchall()
    return {r["name"] for r in rows}


def _drop_table_indexes(c: sqlite3.Connection, table: str) -> None:
    rows = c.execute(
        "SELECT name FROM sqlite_master WHERE type='index' "
        "AND tbl_name=? COLLATE NOCASE AND sql IS NOT NULL",
        (table,),
    ).fetchall()
    for r in rows:
        c.execute(f"DROP INDEX IF EXISTS {_quote_ident(r['name'])}")


def _create_table_auxiliary_objects(
    c: sqlite3.Connection, spec: TableSpec
) -> None:
    for idx_sql in spec.indexes_sql:
        c.execute(idx_sql)
    for trigger_sql in spec.triggers_sql:
        c.execute(trigger_sql)


def _create_table_and_indexes(c: sqlite3.Connection, spec: TableSpec) -> None:
    c.execute(spec.create_sql)
    _create_table_auxiliary_objects(c, spec)


def _read_sequence(c: sqlite3.Connection, table_name: str) -> int:
    has_seq = c.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
    ).fetchone()
    if not has_seq:
        return 0
    row = c.execute("SELECT seq FROM sqlite_sequence WHERE name=?", (table_name,)).fetchone()
    return int(row["seq"]) if row else 0


def _ensure_sequence_at_least(c: sqlite3.Connection, table_name: str, min_seq: int) -> None:
    if min_seq <= 0:
        return
    has_seq = c.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
    ).fetchone()
    if not has_seq:
        return
    row = c.execute("SELECT seq FROM sqlite_sequence WHERE name=?", (table_name,)).fetchone()
    if row is None:
        c.execute("INSERT INTO sqlite_sequence(name, seq) VALUES (?, ?)", (table_name, min_seq))
    elif int(row["seq"]) < min_seq:
        c.execute("UPDATE sqlite_sequence SET seq=? WHERE name=?", (min_seq, table_name))


def _can_alter_trailing_columns(
    c: sqlite3.Connection, ref: sqlite3.Connection, table: str
) -> list[tuple[str, str, int, Any, int]] | None:
    got_cols = _table_columns(c, table)
    exp_cols = _table_columns(ref, table)
    if len(got_cols) >= len(exp_cols):
        return None
    if got_cols != exp_cols[: len(got_cols)]:
        return None
    if _table_fks(c, table) != _table_fks(ref, table):
        return None
    _, got_uniq = _table_indexes(c, table)
    _, exp_uniq = _table_indexes(ref, table)
    if got_uniq != exp_uniq:
        return None

    trailing = exp_cols[len(got_cols) :]
    for _, _, notnull, dflt, pk in trailing:
        if pk:
            return None
        if notnull and dflt is None:
            return None

    # Verify in-memory that adding these trailing columns to the existing CREATE TABLE SQL
    # produces the exact normalized target CREATE TABLE DDL (constraints/defaults/PK match).
    raw_row = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if not raw_row or not raw_row["sql"]:
        return None
    probe = sqlite3.connect(":memory:")
    probe.row_factory = sqlite3.Row
    try:
        probe.execute(raw_row["sql"])
        for col_name, col_type, notnull, dflt, _ in trailing:
            parts = [f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}"]
            if notnull:
                parts.append("NOT NULL")
            if dflt is not None:
                parts.append(f"DEFAULT {dflt}")
            probe.execute(" ".join(parts))
        altered_sql = _table_sql(probe, table)
    except sqlite3.Error:
        return None
    finally:
        probe.close()

    if altered_sql != _table_sql(ref, table):
        return None
    return trailing


def _needs_marks_normalization(c: sqlite3.Connection) -> bool:
    rows = c.execute("SELECT id FROM marks").fetchall()
    return any(normalize_arxiv_id(r["id"]) != r["id"] for r in rows)


def _needs_reviews_cleanup(c: sqlite3.Connection) -> bool:
    cols = {r["name"] for r in c.execute("PRAGMA table_info(reviews)").fetchall()}
    if "lang" not in cols:
        return True
    rows = c.execute("SELECT id, recommend, sections FROM reviews").fetchall()
    for r in rows:
        if normalize_arxiv_id(r["id"]) != r["id"]:
            return True
        if r["recommend"] in LEGACY_REC:
            return True
        try:
            sec = json.loads(r["sections"])
            if isinstance(sec, dict) and sec.get("recommend") in LEGACY_REC:
                return True
        except Exception:
            pass
    return False


def _plan_table_action(
    c: sqlite3.Connection,
    ref: sqlite3.Connection,
    spec: TableSpec,
    existing: set[str],
    managed_trigger_names: set[str] | None = None,
) -> str:
    name = spec.name
    if _find_existing_table(existing, name) is None:
        return "CREATE"
    if managed_trigger_names is None:
        managed_trigger_names = _managed_trigger_names(ref)

    got_cols = _table_columns(c, name)
    exp_cols = _table_columns(ref, name)
    got_idx, got_uniq = _table_indexes(c, name)
    exp_idx, exp_uniq = _table_indexes(ref, name)
    got_idx_sqls = _table_index_sqls(c, name)
    exp_idx_sqls = _table_index_sqls(ref, name)
    got_triggers = _table_relevant_trigger_sqls(
        c, spec, managed_trigger_names
    )
    exp_triggers = _table_relevant_trigger_sqls(
        ref, spec, managed_trigger_names
    )
    got_fks = _table_fks(c, name)
    exp_fks = _table_fks(ref, name)
    got_sql = _table_sql(c, name)
    exp_sql = _table_sql(ref, name)

    table_matches = (
        got_cols == exp_cols
        and got_uniq == exp_uniq
        and got_fks == exp_fks
        and got_sql == exp_sql
    )
    exact_schema = (
        table_matches
        and got_idx == exp_idx
        and got_idx_sqls == exp_idx_sqls
        and got_triggers == exp_triggers
    )

    if name == "marks" and (not table_matches or _needs_marks_normalization(c)):
        return "REBUILD"
    if name == "reviews" and (not table_matches or _needs_reviews_cleanup(c)):
        return "REBUILD"
    if exact_schema:
        return "UNCHANGED"

    # If only explicit indexes differ (missing, extra, or drifted predicate/sort/columns)
    if table_matches:
        return "ALTER"

    # Check if only trailing addable columns (plus possibly explicit indexes) differ
    trailing = _can_alter_trailing_columns(c, ref, name)
    if trailing is not None and name not in ("marks", "reviews", "analysis_jobs", "llm_attempts"):
        return "ALTER"

    return "REBUILD"


def _create_staging_table(c: sqlite3.Connection, spec: TableSpec) -> str:
    """Create staging table <name>__new, failing closed if the staging name is already taken."""
    tmp_name = f"{spec.name}__new"
    collision = c.execute(
        "SELECT type, name FROM sqlite_master WHERE lower(name) = lower(?)",
        (tmp_name,),
    ).fetchone()
    if collision is not None:
        raise MigrationError(
            f"Migration staging table collision: {collision['type']} {collision['name']!r} already exists"
        )
    create_tmp_sql = re.sub(
        rf"^\s*CREATE\s+TABLE\s+{re.escape(spec.name)}\b",
        f"CREATE TABLE {tmp_name}",
        spec.create_sql,
        count=1,
        flags=re.IGNORECASE,
    )
    try:
        c.execute(create_tmp_sql)
    except sqlite3.Error as exc:
        raise MigrationError(f"Failed to create staging table {tmp_name!r}: {exc}") from exc
    return tmp_name


def _rebuild_generic(
    c: sqlite3.Connection, spec: TableSpec, defaults: dict[str, str] | None = None
) -> None:
    name = spec.name
    existing_cols = {r["name"] for r in c.execute(f"PRAGMA table_info({_quote_ident(name)})").fetchall()}

    ref = sqlite3.connect(":memory:")
    ref.execute(spec.create_sql)
    target_cols = [r[1] for r in ref.execute(f"PRAGMA table_info({_quote_ident(name)})").fetchall()]
    ref.close()

    old_sequence = _read_sequence(c, name)
    tmp_name = _create_staging_table(c, spec)

    select_exprs: list[str] = []
    insert_cols: list[str] = []
    defaults = defaults or {}
    for col in target_cols:
        if col in existing_cols:
            insert_cols.append(f'"{col}"')
            if col in defaults:
                select_exprs.append(f'COALESCE("{col}", {defaults[col]})')
            else:
                select_exprs.append(f'"{col}"')
        elif col in defaults:
            insert_cols.append(f'"{col}"')
            select_exprs.append(defaults[col])

    if insert_cols:
        c.execute(
            f'INSERT INTO "{tmp_name}" ({", ".join(insert_cols)}) '
            f'SELECT {", ".join(select_exprs)} FROM "{name}"'
        )

    _drop_table_indexes(c, name)
    c.execute(f'DROP TABLE "{name}"')
    c.execute(f'ALTER TABLE "{tmp_name}" RENAME TO "{name}"')
    _create_table_auxiliary_objects(c, spec)
    _ensure_sequence_at_least(c, name, old_sequence)


def _rebuild_papers(c: sqlite3.Connection, spec: TableSpec, report: MigrationReport) -> None:
    existing_cols = {r["name"] for r in c.execute('PRAGMA table_info("papers")').fetchall()}
    if "latest_version_first_seen_at" in existing_cols:
        null_count = c.execute(
            "SELECT COUNT(*) FROM papers WHERE latest_version_first_seen_at IS NULL"
        ).fetchone()[0]
    else:
        null_count = c.execute("SELECT COUNT(*) FROM papers").fetchone()[0]
    report.papers_backfilled = int(null_count)

    _rebuild_generic(
        c,
        spec,
        defaults={
            "latest_version_first_seen_at": "first_seen_at",
            "created_at": "first_seen_at",
            "updated_at": "first_seen_at",
        },
    )


def _rebuild_paper_versions(c: sqlite3.Connection, spec: TableSpec) -> None:
    _rebuild_generic(
        c,
        spec,
        defaults={
            "content_source": "'arxiv_api'",
        },
    )


def _validate_and_capture_jobs(c: sqlite3.Connection) -> set[int]:
    """Validate every source analysis_jobs row has a unique non-null integer job_id before copying."""
    existing_cols = {r["name"] for r in c.execute('PRAGMA table_info("analysis_jobs")').fetchall()}
    if "job_id" not in existing_cols:
        rows = c.execute(
            "SELECT rowid AS _rowid, NULL AS job_id FROM analysis_jobs ORDER BY rowid ASC"
        ).fetchall()
    else:
        rows = c.execute(
            "SELECT rowid AS _rowid, job_id FROM analysis_jobs ORDER BY rowid ASC"
        ).fetchall()

    missing_or_bad: list[str] = []
    duplicates: list[str] = []
    seen_rowids: dict[int, int] = {}

    for r in rows:
        rowid = int(r["_rowid"])
        raw_job_id = r["job_id"]
        if type(raw_job_id) is not int:
            missing_or_bad.append(f"(rowid={rowid}, job_id={raw_job_id!r})")
            continue
        if raw_job_id in seen_rowids:
            duplicates.append(
                f"(rowid={rowid}, job_id={raw_job_id}, conflicts_with_rowid={seen_rowids[raw_job_id]})"
            )
            continue
        seen_rowids[raw_job_id] = rowid

    if missing_or_bad:
        raise MigrationError(
            "analysis_jobs has null or non-integer job_id values: "
            + ", ".join(missing_or_bad[:10])
        )
    if duplicates:
        raise MigrationError(
            "analysis_jobs has duplicate job_id values: " + ", ".join(duplicates[:10])
        )
    return set(seen_rowids.keys())


def _rebuild_analysis_jobs(c: sqlite3.Connection, spec: TableSpec) -> None:
    job_ids = _validate_and_capture_jobs(c)
    old_seq = _read_sequence(c, "analysis_jobs")
    old_max_id = max(job_ids) if job_ids else 0

    _rebuild_generic(
        c,
        spec,
        defaults={
            "attempt_count": "0",
            "max_attempts": "3",
            "lease_token": "0",
        },
    )
    _ensure_sequence_at_least(c, "analysis_jobs", max(old_seq, old_max_id))


def _validate_and_capture_attempts(
    c: sqlite3.Connection,
) -> dict[int, tuple[int, tuple[type, Any] | None]]:
    """Validate every source attempt row has a unique non-null integer identity and capture rowid + typed job_id."""
    existing_cols = {r["name"] for r in c.execute('PRAGMA table_info("llm_attempts")').fetchall()}
    has_id = "id" in existing_cols
    has_attempt_id = "attempt_id" in existing_cols
    if not has_id and not has_attempt_id:
        row_cnt = int(c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0])
        if row_cnt == 0:
            return {}
        raise MigrationError("llm_attempts has neither id nor attempt_id column")

    id_sel = "id" if has_id else "NULL AS id"
    att_sel = "attempt_id" if has_attempt_id else "NULL AS attempt_id"
    job_sel = "job_id" if "job_id" in existing_cols else "NULL AS job_id"
    rows = c.execute(
        f"SELECT rowid AS _rowid, {id_sel}, {att_sel}, {job_sel} FROM llm_attempts ORDER BY rowid ASC"
    ).fetchall()

    disagreeing: list[str] = []
    missing_or_bad: list[str] = []
    duplicates: list[str] = []
    seen_rowids: dict[int, int] = {}
    expected_pairs: dict[int, tuple[int, tuple[type, Any] | None]] = {}

    for r in rows:
        rowid = int(r["_rowid"])
        raw_id = r["id"]
        raw_att = r["attempt_id"]
        if raw_id is not None and raw_att is not None and (type(raw_id) is not type(raw_att) or raw_id != raw_att):
            disagreeing.append(f"(rowid={rowid}, id={raw_id!r}, attempt_id={raw_att!r})")
            continue

        mapped = raw_att if raw_att is not None else raw_id
        if type(mapped) is not int:
            missing_or_bad.append(f"(rowid={rowid}, id={raw_id!r}, attempt_id={raw_att!r})")
            continue

        if mapped in seen_rowids:
            duplicates.append(
                f"(rowid={rowid}, mapped={mapped}, conflicts_with_rowid={seen_rowids[mapped]}, "
                f"id={raw_id!r}, attempt_id={raw_att!r})"
            )
            continue

        seen_rowids[mapped] = rowid
        job_val = r["job_id"]
        expected_pairs[mapped] = (rowid, None if job_val is None else (type(job_val), job_val))

    if disagreeing:
        raise MigrationError(
            "llm_attempts has disagreeing id and attempt_id values: " + ", ".join(disagreeing[:10])
        )
    if missing_or_bad:
        raise MigrationError(
            "llm_attempts has null or non-integer attempt identities: "
            + ", ".join(missing_or_bad[:10])
        )
    if duplicates:
        raise MigrationError(
            "llm_attempts has duplicate mapped attempt identities: " + ", ".join(duplicates[:10])
        )
    return expected_pairs


def _rebuild_llm_attempts(
    c: sqlite3.Connection, spec: TableSpec, report: MigrationReport
) -> None:
    existing_cols = {r["name"] for r in c.execute('PRAGMA table_info("llm_attempts")').fetchall()}
    has_id = "id" in existing_cols
    has_attempt_id = "attempt_id" in existing_cols
    att_map = _validate_and_capture_attempts(c)

    if has_id and has_attempt_id:
        id_expr = "COALESCE(attempt_id, id)"
    elif has_attempt_id:
        id_expr = "attempt_id"
    elif has_id:
        id_expr = "id"
    else:
        id_expr = None

    old_seq = _read_sequence(c, "llm_attempts")
    old_max_id = max(att_map.keys()) if att_map else 0

    if "source" in existing_cols:
        src_nulls = c.execute(
            "SELECT COUNT(*) FROM llm_attempts WHERE source IS NULL"
        ).fetchone()[0]
    else:
        src_nulls = c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0]
    report.source_backfilled = int(src_nulls)

    if "batch_id" in existing_cols:
        bid_nulls = c.execute(
            "SELECT COUNT(*) FROM llm_attempts WHERE batch_id IS NULL"
        ).fetchone()[0]
    else:
        bid_nulls = c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0]
    report.batch_id_backfilled = int(bid_nulls)

    tmp_name = _create_staging_table(c, spec)

    if id_expr is not None:
        def _col_or(col: str, fallback: str) -> str:
            return f'COALESCE("{col}", {fallback})' if col in existing_cols else fallback

        job_expr = '"job_id"' if "job_id" in existing_cols else "NULL"
        source_expr = _col_or(
            "source", f"CASE WHEN ({job_expr}) IS NOT NULL THEN 'consumer' ELSE 'api_review' END"
        )
        batch_expr = _col_or("batch_id", f"'legacy-' || {id_expr}")
        arxiv_expr = '"arxiv_id"' if "arxiv_id" in existing_cols else "''"
        version_expr = _col_or("version", "0")
        profile_expr = _col_or("analysis_profile", "'legacy_unknown'")
        run_expr = '"run_id"' if "run_id" in existing_cols else "NULL"
        worker_expr = '"worker_id"' if "worker_id" in existing_cols else "NULL"
        lease_tok_expr = '"lease_token"' if "lease_token" in existing_cols else "NULL"
        started_expr = _col_or("started_at", "0")
        finished_expr = '"finished_at"' if "finished_at" in existing_cols else "NULL"
        outcome_expr = '"outcome"' if "outcome" in existing_cols else "NULL"
        err_expr = '"error_class"' if "error_class" in existing_cols else "NULL"
        retry_expr = '"retry_at"' if "retry_at" in existing_cols else "NULL"
        outcome_at_expr = '"outcome_at"' if "outcome_at" in existing_cols else "NULL"
        consumed_expr = '"consumed_at"' if "consumed_at" in existing_cols else "NULL"
        resp_expr = '"response_path"' if "response_path" in existing_cols else "NULL"

        c.execute(
            f"""
            INSERT INTO "{tmp_name}" (
                attempt_id, batch_id, source, job_id, arxiv_id, version, analysis_profile,
                run_id, worker_id, lease_token, started_at, finished_at, outcome,
                error_class, retry_at, outcome_at, consumed_at, response_path
            )
            SELECT
                {id_expr}, {batch_expr}, {source_expr}, {job_expr}, {arxiv_expr},
                {version_expr}, {profile_expr}, {run_expr}, {worker_expr}, {lease_tok_expr},
                {started_expr}, {finished_expr}, {outcome_expr}, {err_expr},
                {retry_expr}, {outcome_at_expr}, {consumed_expr}, {resp_expr}
            FROM llm_attempts
            """
        )

    _drop_table_indexes(c, "llm_attempts")
    c.execute("DROP TABLE llm_attempts")
    c.execute(f'ALTER TABLE "{tmp_name}" RENAME TO llm_attempts')
    _create_table_auxiliary_objects(c, spec)
    _ensure_sequence_at_least(c, "llm_attempts", max(old_seq, old_max_id))


def _rebuild_marks(c: sqlite3.Connection, spec: TableSpec, report: MigrationReport) -> None:
    rows = c.execute(
        "SELECT rowid, user, id, title, url, date, categories, relevance_score, topic, marked_at "
        "FROM marks ORDER BY marked_at ASC, rowid ASC"
    ).fetchall()
    kept: dict[tuple[str, str], sqlite3.Row] = {}
    for r in rows:
        key = (r["user"], normalize_arxiv_id(r["id"]))
        if key not in kept:
            kept[key] = r
    report.marks_merged += len(rows) - len(kept)

    tmp_name = _create_staging_table(c, spec)
    for (user, base_id), r in kept.items():
        c.execute(
            f'INSERT INTO "{tmp_name}" '
            "(user, id, title, url, date, categories, relevance_score, topic, marked_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                user,
                base_id,
                r["title"],
                r["url"],
                r["date"],
                r["categories"],
                r["relevance_score"],
                r["topic"],
                r["marked_at"],
            ),
        )

    _drop_table_indexes(c, "marks")
    c.execute("DROP TABLE marks")
    c.execute(f'ALTER TABLE "{tmp_name}" RENAME TO marks')
    _create_table_auxiliary_objects(c, spec)


def _normalize_review_recommend(
    recommend: str | None, sections_raw: str
) -> tuple[str | None, str]:
    col_rec = LEGACY_REC.get(recommend, recommend) if recommend is not None else None
    try:
        sec = json.loads(sections_raw)
    except Exception:
        return col_rec, sections_raw
    if isinstance(sec, dict):
        sec_rec = sec.get("recommend")
        new_sec_rec = LEGACY_REC.get(sec_rec, sec_rec)
        if new_sec_rec != sec_rec:
            sec["recommend"] = new_sec_rec
            return col_rec, json.dumps(sec, ensure_ascii=False)
    return col_rec, sections_raw


def _rebuild_reviews(c: sqlite3.Connection, spec: TableSpec, report: MigrationReport) -> None:
    cols = {r["name"] for r in c.execute("PRAGMA table_info(reviews)").fetchall()}
    lang_sel = "COALESCE(NULLIF(lang, ''), 'zh-CN')" if "lang" in cols else "'zh-CN'"
    rows = c.execute(
        f"SELECT rowid, user, id, mode, {lang_sel} AS lang, venue, model, title, "
        "sections, rating, recommend, confidence, elapsed, created_at FROM reviews"
    ).fetchall()

    def _sort_key(r: sqlite3.Row) -> tuple[int, int, str, int]:
        non_empty = sum(1 for k in ("venue", "model", "sections") if r[k])
        # Higher created_at first, more populated fields first, then deterministic id/rowid.
        return (-int(r["created_at"] or 0), -non_empty, str(r["id"]), int(r["rowid"]))

    kept: dict[tuple[str, str, str, str], sqlite3.Row] = {}
    for r in sorted(rows, key=_sort_key):
        key = (r["user"], normalize_arxiv_id(r["id"]), r["mode"], r["lang"])
        if key not in kept:
            kept[key] = r
    report.reviews_merged += len(rows) - len(kept)

    tmp_name = _create_staging_table(c, spec)
    for (user, base_id, mode, lang), r in kept.items():
        rec, sections = _normalize_review_recommend(r["recommend"], r["sections"])
        c.execute(
            f'INSERT INTO "{tmp_name}" '
            "(user, id, mode, lang, venue, model, title, sections, "
            "rating, recommend, confidence, elapsed, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                user,
                base_id,
                mode,
                lang,
                r["venue"],
                r["model"],
                r["title"],
                sections,
                r["rating"],
                rec,
                r["confidence"],
                r["elapsed"],
                r["created_at"],
            ),
        )

    _drop_table_indexes(c, "reviews")
    c.execute("DROP TABLE reviews")
    c.execute(f'ALTER TABLE "{tmp_name}" RENAME TO reviews')
    _create_table_auxiliary_objects(c, spec)


def _rebuild_review_inflight(c: sqlite3.Connection, spec: TableSpec) -> None:
    cols = {r["name"] for r in c.execute('PRAGMA table_info("review_inflight")').fetchall()}
    req_sel = "request_id" if "request_id" in cols else "NULL AS request_id"
    rows = c.execute(
        f"SELECT user, arxiv_id, mode, lang, {req_sel}, started_at, expires_at "
        "FROM review_inflight"
    ).fetchall()

    tmp_name = _create_staging_table(c, spec)

    seen_req_ids: set[str] = set()
    for r in rows:
        req_id = str(r["request_id"] or "").strip()
        while not req_id or req_id in seen_req_ids:
            req_id = str(uuid.uuid4())
        seen_req_ids.add(req_id)
        c.execute(
            f'INSERT INTO "{tmp_name}" '
            "(user, arxiv_id, mode, lang, request_id, started_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                r["user"],
                r["arxiv_id"],
                r["mode"],
                r["lang"],
                req_id,
                r["started_at"],
                r["expires_at"],
            ),
        )

    _drop_table_indexes(c, "review_inflight")
    c.execute("DROP TABLE review_inflight")
    c.execute(f'ALTER TABLE "{tmp_name}" RENAME TO review_inflight')
    _create_table_auxiliary_objects(c, spec)


def _count_orphan_job_attempts(c: sqlite3.Connection, existing: set[str]) -> int:
    if "llm_attempts" not in existing:
        return 0
    cols = {r["name"] for r in c.execute("PRAGMA table_info(llm_attempts)").fetchall()}
    if "job_id" not in cols:
        return 0
    if "analysis_jobs" not in existing:
        return int(
            c.execute("SELECT COUNT(*) FROM llm_attempts WHERE job_id IS NOT NULL").fetchone()[0]
        )
    job_cols = {r["name"] for r in c.execute("PRAGMA table_info(analysis_jobs)").fetchall()}
    if "job_id" not in job_cols:
        return int(
            c.execute("SELECT COUNT(*) FROM llm_attempts WHERE job_id IS NOT NULL").fetchone()[0]
        )
    return int(
        c.execute(
            "SELECT COUNT(*) FROM llm_attempts a "
            "WHERE a.job_id IS NOT NULL "
            "AND NOT EXISTS (SELECT 1 FROM analysis_jobs j WHERE j.job_id = a.job_id)"
        ).fetchone()[0]
    )


def _enforce_private_permissions(store_dir: Path, db_path: Path) -> None:
    if store_dir.exists():
        os.chmod(store_dir, 0o700)
    for candidate in (
        db_path,
        Path(f"{db_path}-wal"),
        Path(f"{db_path}-shm"),
    ):
        if candidate.exists():
            os.chmod(candidate, 0o600)


def verify_store_permissions(
    store_dir: str | os.PathLike[str] | None = None,
    db_path: str | os.PathLike[str] | None = None,
) -> None:
    """Verify designated store directory has exact mode 0700 and DB/sidecars have exact mode 0600."""
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    if not resolved_store_dir.is_dir():
        raise MigrationError(f"Store directory does not exist: {resolved_store_dir}")
    dir_mode = stat.S_IMODE(resolved_store_dir.stat().st_mode)
    if dir_mode != 0o700:
        raise MigrationError(
            f"Store directory {resolved_store_dir} has mode {oct(dir_mode)}; expected exact 0o700"
        )
    if not resolved_db_path.is_file():
        raise MigrationError(f"Database file does not exist: {resolved_db_path}")
    for candidate in (
        resolved_db_path,
        Path(f"{resolved_db_path}-wal"),
        Path(f"{resolved_db_path}-shm"),
    ):
        if candidate.exists():
            fmode = stat.S_IMODE(candidate.stat().st_mode)
            if fmode != 0o600:
                raise MigrationError(
                    f"Database file {candidate} has mode {oct(fmode)}; expected exact 0o600"
                )


def _drop_displaced_or_drifted_indexes(
    c: sqlite3.Connection,
    ref: sqlite3.Connection,
    planned: dict[str, str],
) -> None:
    """Drop displaced (case-insensitive), drifted, or extraneous explicit indexes globally before creating targets."""
    target_idx_owner_and_sql: dict[str, tuple[str, str, str]] = {}
    for spec in TARGET_TABLES:
        for idx_name, idx_sql in _table_index_sqls(ref, spec.name).items():
            target_idx_owner_and_sql[idx_name.lower()] = (idx_name, spec.name, idx_sql)

    existing_indexes = c.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
    ).fetchall()
    for r in existing_indexes:
        idx_name = r["name"]
        tbl_name = r["tbl_name"]
        idx_key = idx_name.lower()
        idx_sql_norm = _normalize_sql(r["sql"])
        target_spec = TARGET_TABLE_MAP.get(_sqlite_name_key(tbl_name))
        target_name = target_spec.name if target_spec is not None else None
        if idx_key in target_idx_owner_and_sql:
            exp_name, exp_tbl, exp_sql = target_idx_owner_and_sql[idx_key]
            if (
                idx_name != exp_name
                or tbl_name.lower() != exp_tbl.lower()
                or idx_sql_norm != exp_sql
                or planned.get(exp_tbl) == "REBUILD"
            ):
                c.execute(f"DROP INDEX IF EXISTS {_quote_ident(idx_name)}")
        elif target_name is not None and planned.get(target_name) in ("ALTER", "REBUILD"):
            c.execute(f"DROP INDEX IF EXISTS {_quote_ident(idx_name)}")

    target_trigger_owner_and_sql: dict[str, tuple[str, str, str]] = {}
    for spec in TARGET_TABLES:
        for trigger_name, trigger_sql in _table_trigger_sqls(ref, spec.name).items():
            target_trigger_owner_and_sql[trigger_name.lower()] = (
                trigger_name,
                spec.name,
                trigger_sql,
            )

    existing_triggers = c.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master "
        "WHERE type='trigger' AND sql IS NOT NULL"
    ).fetchall()
    for r in existing_triggers:
        trigger_name = r["name"]
        tbl_name = r["tbl_name"]
        trig_key = trigger_name.lower()
        trig_sql_norm = _normalize_sql(r["sql"])
        if trig_key in target_trigger_owner_and_sql:
            exp_name, exp_tbl, exp_sql = target_trigger_owner_and_sql[trig_key]
            if (
                trigger_name != exp_name
                or tbl_name.lower() != exp_tbl.lower()
                or trig_sql_norm != exp_sql
                or planned.get(exp_tbl) == "REBUILD"
            ):
                c.execute(f"DROP TRIGGER IF EXISTS {_quote_ident(trigger_name)}")
        elif (
            (target_trigger_spec := TARGET_TABLE_MAP.get(_sqlite_name_key(tbl_name)))
            is not None
            and planned.get(target_trigger_spec.name) in ("ALTER", "REBUILD")
            and target_trigger_spec.triggers_sql
        ):
            c.execute(f"DROP TRIGGER IF EXISTS {_quote_ident(trigger_name)}")


def _capture_id_stats(
    c: sqlite3.Connection, existing: set[str]
) -> tuple[
    tuple[set[int], int | None, int | None, int] | None,
    tuple[int, int | None, int | None, int] | None,
    dict[int, tuple[int, tuple[type, Any] | None]] | None,
]:
    jobs_stats = None
    if "analysis_jobs" in existing:
        job_ids_before = _validate_and_capture_jobs(c)
        jobs_stats = (
            job_ids_before,
            min(job_ids_before) if job_ids_before else None,
            max(job_ids_before) if job_ids_before else None,
            _read_sequence(c, "analysis_jobs"),
        )

    attempts_stats = None
    attempt_job_map = None
    if "llm_attempts" in existing:
        attempt_job_map = _validate_and_capture_attempts(c)
        attempts_stats = (
            len(attempt_job_map),
            min(attempt_job_map.keys()) if attempt_job_map else None,
            max(attempt_job_map.keys()) if attempt_job_map else None,
            _read_sequence(c, "llm_attempts"),
        )

    return jobs_stats, attempts_stats, attempt_job_map


_QUALITY_MIGRATION_TABLES = frozenset(
    {
        "quality_arxiv_metadata_observations",
        "quality_repository_declarations",
        "quality_repository_observations",
        "quality_repository_attempts",
        "quality_repository_associations",
        "quality_repository_attempt_events",
        "quality_provider_state",
        "quality_provider_attempts",
        "quality_repository_association_observations",
        "quality_repository_association_events",
    }
)


def _migrate_quality_evidence_data(
    c: sqlite3.Connection, previous_version: str | None
) -> None:
    existing = _existing_tables(c)
    existing_keys = {_sqlite_name_key(name) for name in existing}
    required_keys = {_sqlite_name_key(name) for name in _QUALITY_MIGRATION_TABLES}
    if not required_keys.issubset(existing_keys):
        return
    from quality.models import SQLITE_MAX_INT
    from quality.outcomes import (
        canonical_repository_from_identity,
        is_valid_provider_timestamp,
    )

    if previous_version == "3":
        c.execute(
            """UPDATE quality_arxiv_metadata_observations
               SET identity_provenance='verified_exact'
               WHERE identity_provenance='legacy_unverified'"""
        )

    if previous_version not in ("5", "6"):
        c.execute(
            """UPDATE quality_repository_declarations
               SET declaration_provenance='legacy_unverified'"""
        )
        c.execute(
            """UPDATE quality_repository_associations
               SET declaration_provenance='legacy_unverified'"""
        )
        fact_rows = c.execute(
            """SELECT observation_id, repo_key, canonical_url, archived,
                      stars, forks, pushed_at, observed_at, source,
                      source_version, fetch_token, revision
               FROM quality_repository_observations"""
        ).fetchall()
        for row in fact_rows:
            raw_pushed_at = row["pushed_at"]
            valid_pushed_at = raw_pushed_at is None or is_valid_provider_timestamp(
                raw_pushed_at
            )
            sanitized_pushed_at = raw_pushed_at if valid_pushed_at else None

            raw_repo_key = row["repo_key"]
            repo_identity = (
                canonical_repository_from_identity(raw_repo_key)
                if isinstance(raw_repo_key, str)
                else None
            )
            raw_url = row["canonical_url"]
            url_identity = (
                canonical_repository_from_identity(raw_url)
                if isinstance(raw_url, str)
                else None
            )

            def _valid_count_or_none(value: Any) -> bool:
                return value is None or (
                    isinstance(value, int)
                    and not isinstance(value, bool)
                    and 0 <= value <= SQLITE_MAX_INT
                )

            valid_fact = (
                repo_identity is not None
                and raw_repo_key == repo_identity.key
                and url_identity is not None
                and url_identity.key == repo_identity.key
                and isinstance(row["archived"], int)
                and not isinstance(row["archived"], bool)
                and int(row["archived"]) in (0, 1)
                and _valid_count_or_none(row["stars"])
                and _valid_count_or_none(row["forks"])
                and valid_pushed_at
                and isinstance(row["observed_at"], int)
                and not isinstance(row["observed_at"], bool)
                and row["source"] == "github"
                and isinstance(row["source_version"], str)
                and bool(row["source_version"].strip())
                and isinstance(row["fetch_token"], int)
                and not isinstance(row["fetch_token"], bool)
                and isinstance(row["revision"], int)
                and not isinstance(row["revision"], bool)
            )
            c.execute(
                """UPDATE quality_repository_observations
                   SET fact_provenance=?, pushed_at=?
                   WHERE observation_id=?""",
                (
                    "verified_exact" if valid_fact else "legacy_unverified",
                    sanitized_pushed_at,
                    int(row["observation_id"]),
                ),
            )

    if previous_version == "2":
        c.execute(
            """UPDATE quality_provider_state
               SET failure_token_cutoff=last_failure_token
               WHERE last_failure_token IS NOT NULL"""
        )

    groups = c.execute(
        """SELECT DISTINCT arxiv_id, version
           FROM quality_arxiv_metadata_observations
           WHERE source='arxiv'
           ORDER BY arxiv_id, version"""
    ).fetchall()
    for group in groups:
        arxiv_id = group["arxiv_id"]
        version = int(group["version"])
        if c.execute(
            """SELECT 1 FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? LIMIT 1""",
            (arxiv_id, version),
        ).fetchone() is not None:
            continue
        observations = c.execute(
            """SELECT observation_id, revision, observed_at
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=? AND source='arxiv'
               ORDER BY revision ASC, observation_id ASC""",
            (arxiv_id, version),
        ).fetchall()
        active: dict[str, int] = {}
        for obs in observations:
            declarations = c.execute(
                """SELECT repo_key, declared_url
                   FROM quality_repository_declarations
                   WHERE observation_id=? AND arxiv_id=? AND version=?
                   ORDER BY repo_key ASC""",
                (obs["observation_id"], arxiv_id, version),
            ).fetchall()
            keys = {row["repo_key"] for row in declarations}
            for key, assoc_id in list(active.items()):
                if key not in keys:
                    c.execute(
                        """UPDATE quality_repository_associations
                           SET ended_at=?, ended_observation_id=?, ended_revision=?
                           WHERE association_id=?""",
                        (
                            int(obs["observed_at"]),
                            int(obs["observation_id"]),
                            int(obs["revision"]),
                            assoc_id,
                        ),
                    )
                    del active[key]
            for row in declarations:
                key = row["repo_key"]
                if key in active:
                    c.execute(
                        """UPDATE quality_repository_associations
                           SET declared_url=? WHERE association_id=?""",
                        (row["declared_url"], active[key]),
                    )
                else:
                    cur = c.execute(
                        """INSERT INTO quality_repository_associations (
                               arxiv_id, version, repo_key, declared_url,
                               started_at, started_observation_id, started_revision
                           ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                        (
                            arxiv_id,
                            version,
                            key,
                            row["declared_url"],
                            int(obs["observed_at"]),
                            int(obs["observation_id"]),
                            int(obs["revision"]),
                        ),
                    )
                    active[key] = int(cur.lastrowid)

    repo_keys = {
        row["repo_key"]
        for row in c.execute(
            """SELECT repo_key FROM quality_repository_observations
               UNION
               SELECT repo_key FROM quality_repository_attempts
               UNION
               SELECT repo_key FROM quality_repository_declarations"""
        ).fetchall()
    }
    for repo_key in sorted(repo_keys):
        if c.execute(
            """SELECT 1 FROM quality_repository_attempt_events
               WHERE repo_key=? LIMIT 1""",
            (repo_key,),
        ).fetchone() is not None:
            continue
        obs_rows = c.execute(
            """SELECT observation_id, archived, observed_at, fetch_token, revision
               FROM quality_repository_observations
               WHERE repo_key=?
               ORDER BY fetch_token ASC, observation_id ASC""",
            (repo_key,),
        ).fetchall()
        for obs in obs_rows:
            c.execute(
                """INSERT OR IGNORE INTO quality_repository_attempt_events (
                       repo_key, outcome, error_class, attempted_at, next_retry_at,
                       definitive_outcome, definitive_reason, definitive_attempted_at,
                       definitive_fetch_token, definitive_revision,
                       fetch_token, revision
                   ) VALUES (?, ?, NULL, ?, NULL, NULL, NULL, NULL, NULL, NULL, ?, ?)""",
                (
                    repo_key,
                    "archived" if int(obs["archived"]) else "accessible",
                    int(obs["observed_at"]),
                    int(obs["fetch_token"]),
                    int(obs["revision"]),
                ),
            )
        attempt = c.execute(
            "SELECT * FROM quality_repository_attempts WHERE repo_key=?",
            (repo_key,),
        ).fetchone()
        if attempt is None:
            continue
        if (
            attempt["definitive_outcome"] is not None
            and attempt["definitive_fetch_token"] is not None
        ):
            c.execute(
                """INSERT OR IGNORE INTO quality_repository_attempt_events (
                       repo_key, outcome, error_class, attempted_at, next_retry_at,
                       definitive_outcome, definitive_reason, definitive_attempted_at,
                       definitive_fetch_token, definitive_revision,
                       fetch_token, revision
                   ) VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    repo_key,
                    attempt["definitive_outcome"],
                    attempt["definitive_reason"],
                    int(
                        attempt["definitive_attempted_at"]
                        if attempt["definitive_attempted_at"] is not None
                        else attempt["last_attempt_at"]
                    ),
                    attempt["definitive_outcome"],
                    attempt["definitive_reason"],
                    attempt["definitive_attempted_at"],
                    attempt["definitive_fetch_token"],
                    attempt["definitive_revision"],
                    attempt["definitive_fetch_token"],
                    int(
                        attempt["definitive_revision"]
                        if attempt["definitive_revision"] is not None
                        else attempt["last_revision"]
                    ),
                ),
            )
        same_definitive = (
            attempt["definitive_fetch_token"] is not None
            and int(attempt["definitive_fetch_token"])
            == int(attempt["last_fetch_token"])
        )
        c.execute(
            """INSERT OR IGNORE INTO quality_repository_attempt_events (
                   repo_key, outcome, error_class, attempted_at, next_retry_at,
                   definitive_outcome, definitive_reason, definitive_attempted_at,
                   definitive_fetch_token, definitive_revision,
                   fetch_token, revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                repo_key,
                attempt["last_outcome"],
                attempt["error_class"],
                int(attempt["last_attempt_at"]),
                attempt["next_retry_at"],
                attempt["definitive_outcome"] if same_definitive else None,
                attempt["definitive_reason"] if same_definitive else None,
                attempt["definitive_attempted_at"] if same_definitive else None,
                attempt["definitive_fetch_token"] if same_definitive else None,
                attempt["definitive_revision"] if same_definitive else None,
                int(attempt["last_fetch_token"]),
                int(attempt["last_revision"]),
            ),
        )

    associations = c.execute(
        """SELECT * FROM quality_repository_associations
           ORDER BY association_id ASC"""
    ).fetchall()
    for association in associations:
        assoc_id = int(association["association_id"])
        repo_key = association["repo_key"]
        started_revision = int(association["started_revision"])
        ended_revision = (
            int(association["ended_revision"])
            if association["ended_revision"] is not None
            else None
        )
        if c.execute(
            """SELECT 1 FROM quality_repository_association_observations
               WHERE association_id=? LIMIT 1""",
            (assoc_id,),
        ).fetchone() is None:
            observations = c.execute(
                """SELECT observation_id, revision, fetch_token
                   FROM quality_repository_observations
                   WHERE repo_key=?
                   ORDER BY fetch_token ASC, observation_id ASC""",
                (repo_key,),
            ).fetchall()
            to_link: list[int] = []
            for obs in observations:
                revision = int(obs["revision"])
                if revision >= started_revision and (
                    ended_revision is None or revision < ended_revision
                ):
                    to_link.append(int(obs["observation_id"]))
            earlier = [
                obs for obs in observations if int(obs["revision"]) < started_revision
            ]
            if earlier:
                latest_earlier = max(
                    earlier,
                    key=lambda row: (
                        int(row["fetch_token"]),
                        int(row["observation_id"]),
                    ),
                )
                to_link.append(int(latest_earlier["observation_id"]))
            for observation_id in dict.fromkeys(to_link):
                c.execute(
                    """INSERT OR IGNORE INTO quality_repository_association_observations (
                           association_id, observation_id, linked_at
                       ) VALUES (?, ?, ?)""",
                    (
                        assoc_id,
                        observation_id,
                        int(association["started_at"]),
                    ),
                )
        if c.execute(
            """SELECT 1 FROM quality_repository_association_events
               WHERE association_id=? LIMIT 1""",
            (assoc_id,),
        ).fetchone() is None:
            events = c.execute(
                """SELECT event_id, revision, fetch_token, definitive_outcome
                   FROM quality_repository_attempt_events
                   WHERE repo_key=?
                   ORDER BY revision ASC, event_id ASC""",
                (repo_key,),
            ).fetchall()
            event_ids: list[int] = []
            for event in events:
                revision = int(event["revision"])
                if revision >= started_revision and (
                    ended_revision is None or revision < ended_revision
                ):
                    event_ids.append(int(event["event_id"]))
            earlier_events = [
                event
                for event in events
                if int(event["revision"]) < started_revision
            ]
            if earlier_events:
                latest_event = max(
                    earlier_events,
                    key=lambda row: (
                        int(row["fetch_token"]),
                        int(row["revision"]),
                        int(row["event_id"]),
                    ),
                )
                event_ids.append(int(latest_event["event_id"]))
                definitive_earlier = [
                    event
                    for event in earlier_events
                    if event["definitive_outcome"] is not None
                ]
                if definitive_earlier:
                    latest_definitive = max(
                        definitive_earlier,
                        key=lambda row: (
                            int(row["fetch_token"]),
                            int(row["revision"]),
                            int(row["event_id"]),
                        ),
                    )
                    event_ids.append(int(latest_definitive["event_id"]))
            for event_id in dict.fromkeys(event_ids):
                c.execute(
                    """INSERT OR IGNORE INTO quality_repository_association_events (
                           association_id, event_id, linked_at
                       ) VALUES (?, ?, ?)""",
                    (assoc_id, event_id, int(association["started_at"])),
                )

    provider_states = c.execute(
        "SELECT * FROM quality_provider_state"
    ).fetchall()
    for state_row in provider_states:
        if state_row["last_failure_token"] is None:
            continue
        received_at = (
            int(state_row["last_attempt_at"])
            if state_row["last_attempt_at"] is not None
            else int(state_row["updated_at"])
        )
        c.execute(
            """INSERT OR IGNORE INTO quality_provider_attempts (
                   provider, fetch_token, outcome, error_class, received_at,
                   pause_until, retry_at, revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                state_row["provider"],
                int(state_row["last_failure_token"]),
                state_row["last_outcome"] or "migrated_failure",
                state_row["last_error_class"],
                received_at,
                state_row["paused_until"],
                state_row["retry_at"],
                int(state_row["revision"]),
            ),
        )


def initialize_database(
    db_path: str | os.PathLike[str] | None = None,
    *,
    store_dir: str | os.PathLike[str] | None = None,
    _test_fail_hook: Callable[[sqlite3.Connection], None] | None = None,
) -> MigrationReport:
    """Create or transactionally migrate store.sqlite3 under schema_migration.lock."""
    assert_sqlite_capabilities()
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    ensure_private_dir_tree(resolved_store_dir, dir_mode=0o700, chmod_final_existing=True)
    if resolved_db_path.parent != resolved_store_dir:
        ensure_private_dir_tree(resolved_db_path.parent, dir_mode=0o700, chmod_final_existing=False)

    lock_store_dir = resolved_store_dir
    report = MigrationReport()
    ref = _build_reference_db()

    try:
        with file_lock("schema_migration", store_dir=lock_store_dir):
            if not resolved_db_path.exists():
                fd = os.open(resolved_db_path, os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    os.fchmod(fd, 0o600)
                finally:
                    os.close(fd)
            _enforce_private_permissions(resolved_store_dir, resolved_db_path)

            c = sqlite3.connect(
                str(resolved_db_path),
                timeout=15.0,
                isolation_level=None,
                factory=_MigrationConnection,
            )
            try:
                c.row_factory = sqlite3.Row
                existing = _existing_tables(c)
                previous_version, metadata_table = _validate_existing_schema_marker(
                    c, existing
                )
                c.execute("PRAGMA journal_mode=WAL")
                configure_connection(c, busy_timeout_ms=15000, foreign_keys=True)
                _enforce_private_permissions(resolved_store_dir, resolved_db_path)
                if metadata_table is not None:
                    if (
                        previous_version == TARGET_SCHEMA_VERSION
                        and all(
                            _find_existing_table(existing, spec.name) is not None
                            for spec in TARGET_TABLES
                        )
                        and not _validate_target_schema(c, ref)
                        and not _needs_marks_normalization(c)
                        and not _needs_reviews_cleanup(c)
                        and _test_fail_hook is None
                    ):
                        fk_errors = c.execute("PRAGMA foreign_key_check").fetchall()
                        if fk_errors:
                            raise MigrationError(
                                f"PRAGMA foreign_key_check failed with {len(fk_errors)} violation(s)"
                            )
                        quick = c.execute("PRAGMA quick_check").fetchall()
                        if [r[0] for r in quick] != ["ok"]:
                            raise MigrationError(f"PRAGMA quick_check failed: {quick}")
                        c.execute("BEGIN IMMEDIATE")
                        try:
                            c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
                            c.execute("COMMIT")
                        except BaseException:
                            if c.in_transaction:
                                c.execute("ROLLBACK")
                            raise
                        _enforce_private_permissions(resolved_store_dir, resolved_db_path)
                        report.actions = {spec.name: "UNCHANGED" for spec in TARGET_TABLES}
                        return report

                jobs_stats_before, attempts_stats_before, attempt_job_map_before = _capture_id_stats(
                    c, existing
                )
                report.orphan_job_attempts_before = _count_orphan_job_attempts(c, existing)

                managed_trigger_names = _managed_trigger_names(ref)
                planned = {
                    spec.name: _plan_table_action(
                        c, ref, spec, existing, managed_trigger_names
                    )
                    for spec in TARGET_TABLES
                }
                report.actions = dict(planned)

                c.execute("PRAGMA foreign_keys=OFF")
                try:
                    c.execute("BEGIN IMMEDIATE")
                    _drop_displaced_or_drifted_indexes(c, ref, planned)
                    for spec in TARGET_TABLES:
                        action = planned[spec.name]
                        if action == "UNCHANGED":
                            continue
                        if action == "CREATE":
                            _create_table_and_indexes(c, spec)
                        elif action == "ALTER":
                            trailing = _can_alter_trailing_columns(c, ref, spec.name)
                            if trailing:
                                for col_name, col_type, notnull, dflt, _ in trailing:
                                    parts = [f"ALTER TABLE {spec.name} ADD COLUMN {col_name} {col_type}"]
                                    if notnull:
                                        parts.append("NOT NULL")
                                    if dflt is not None:
                                        parts.append(f"DEFAULT {dflt}")
                                    c.execute(" ".join(parts))

                            current_idx_keys = {k.lower() for k in _table_index_sqls(c, spec.name).keys()}
                            for idx_sql in spec.indexes_sql:
                                m = re.match(
                                    r'^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"([^"]+)"|([^\s(]+))',
                                    idx_sql,
                                    flags=re.IGNORECASE,
                                )
                                idx_name = (m.group(1) or m.group(2)) if m else idx_sql.split()[2]
                                if idx_name.lower() not in current_idx_keys:
                                    c.execute(idx_sql)
                            current_trigger_keys = {k.lower() for k in _table_trigger_sqls(c, spec.name).keys()}
                            for trigger_sql in spec.triggers_sql:
                                tm = re.match(
                                    r'^\s*CREATE\s+TRIGGER\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"([^"]+)"|([^\s(]+))',
                                    trigger_sql,
                                    flags=re.IGNORECASE,
                                )
                                trigger_name = (tm.group(1) or tm.group(2)) if tm else trigger_sql.split()[2]
                                if trigger_name.lower() not in current_trigger_keys:
                                    c.execute(trigger_sql)
                        elif action == "REBUILD":
                            if spec.name == "papers":
                                _rebuild_papers(c, spec, report)
                            elif spec.name == "paper_versions":
                                _rebuild_paper_versions(c, spec)
                            elif spec.name == "analysis_jobs":
                                _rebuild_analysis_jobs(c, spec)
                            elif spec.name == "llm_attempts":
                                _rebuild_llm_attempts(c, spec, report)
                            elif spec.name == "review_inflight":
                                _rebuild_review_inflight(c, spec)
                            elif spec.name == "marks":
                                _rebuild_marks(c, spec, report)
                            elif spec.name == "reviews":
                                _rebuild_reviews(c, spec, report)
                            else:
                                _rebuild_generic(c, spec)

                    c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
                    _migrate_quality_evidence_data(c, previous_version)

                    if _test_fail_hook is not None:
                        _test_fail_hook(c)

                    schema_errors = _validate_target_schema(c, ref)
                    if schema_errors:
                        raise MigrationError("Schema validation failed: " + "; ".join(schema_errors))

                    fk_errors = c.execute("PRAGMA foreign_key_check").fetchall()
                    if fk_errors:
                        raise MigrationError(
                            f"PRAGMA foreign_key_check failed with {len(fk_errors)} violation(s)"
                        )

                    integrity = c.execute("PRAGMA integrity_check").fetchall()
                    if [r[0] for r in integrity] != ["ok"]:
                        raise MigrationError(f"PRAGMA integrity_check failed: {integrity}")
                    _validate_persisted_resolution_rows(c)

                    # Verify primary-key identity, job_id pairs & sqlite_sequence high-water preservation
                    if jobs_stats_before is not None:
                        job_ids_before, min_b, max_b, seq_b = jobs_stats_before
                        actual_job_rows = c.execute("SELECT job_id FROM analysis_jobs").fetchall()
                        actual_job_ids: set[int] = set()
                        for r in actual_job_rows:
                            val = r["job_id"]
                            if type(val) is not int:
                                raise MigrationError(f"analysis_jobs has non-integer target job_id: {val!r}")
                            actual_job_ids.add(val)
                        if actual_job_ids != job_ids_before:
                            raise MigrationError(
                                f"analysis_jobs identity set mismatch: before={len(job_ids_before)} after={len(actual_job_ids)}"
                            )
                        row = c.execute(
                            "SELECT COUNT(*) AS cnt, MIN(job_id) AS mn, MAX(job_id) AS mx FROM analysis_jobs"
                        ).fetchone()
                        after_j = (
                            int(row["cnt"]),
                            int(row["mn"]) if row["mn"] is not None else None,
                            int(row["mx"]) if row["mx"] is not None else None,
                        )
                        if after_j != (len(job_ids_before), min_b, max_b):
                            raise MigrationError(
                                f"analysis_jobs identity mismatch: before={(len(job_ids_before), min_b, max_b)} after={after_j}"
                            )
                        req_seq_j = max(seq_b, max_b or 0)
                        if req_seq_j > 0 and _read_sequence(c, "analysis_jobs") < req_seq_j:
                            raise MigrationError(
                                f"analysis_jobs sqlite_sequence {_read_sequence(c, 'analysis_jobs')} < {req_seq_j}"
                            )

                    if attempts_stats_before is not None:
                        cnt_b, min_b, max_b, seq_b = attempts_stats_before
                        row = c.execute(
                            "SELECT COUNT(*) AS cnt, MIN(attempt_id) AS mn, MAX(attempt_id) AS mx FROM llm_attempts"
                        ).fetchone()
                        after_a = (
                            int(row["cnt"]),
                            int(row["mn"]) if row["mn"] is not None else None,
                            int(row["mx"]) if row["mx"] is not None else None,
                        )
                        if after_a != (cnt_b, min_b, max_b):
                            raise MigrationError(
                                f"llm_attempts identity mismatch: before={(cnt_b, min_b, max_b)} after={after_a}"
                            )
                        actual_attempt_job_map: dict[int, tuple[type, Any] | None] = {}
                        for r in c.execute("SELECT attempt_id, job_id FROM llm_attempts").fetchall():
                            att_val = r["attempt_id"]
                            if type(att_val) is not int:
                                raise MigrationError(f"llm_attempts has non-integer target attempt_id: {att_val!r}")
                            j_val = r["job_id"]
                            actual_attempt_job_map[att_val] = None if j_val is None else (type(j_val), j_val)
                        assert attempt_job_map_before is not None
                        if set(actual_attempt_job_map.keys()) != set(attempt_job_map_before.keys()):
                            raise MigrationError(
                                "llm_attempts identity set mismatch during (attempt_id, job_id) check"
                            )
                        for att_val, (src_rowid, exp_job) in attempt_job_map_before.items():
                            act_job = actual_attempt_job_map[att_val]
                            if act_job != exp_job:
                                raise MigrationError(
                                    f"llm_attempts (attempt_id, job_id) mapping mismatch at rowid={src_rowid} "
                                    f"attempt_id={att_val}: expected={exp_job!r} actual={act_job!r}"
                                )
                        req_seq_a = max(seq_b, max_b or 0)
                        if req_seq_a > 0 and _read_sequence(c, "llm_attempts") < req_seq_a:
                            raise MigrationError(
                                f"llm_attempts sqlite_sequence {_read_sequence(c, 'llm_attempts')} < {req_seq_a}"
                            )

                    report.orphan_job_attempts_after = _count_orphan_job_attempts(
                        c, {spec.name for spec in TARGET_TABLES}
                    )
                    if report.orphan_job_attempts_after != report.orphan_job_attempts_before:
                        raise MigrationError(
                            f"Orphan job attempt count changed from "
                            f"{report.orphan_job_attempts_before} to {report.orphan_job_attempts_after}"
                        )

                    c.execute(
                        "INSERT INTO schema_meta(key, value) VALUES ('target_schema_version', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (TARGET_SCHEMA_VERSION,),
                    )
                    c.execute("COMMIT")
                    _enforce_private_permissions(resolved_store_dir, resolved_db_path)
                except BaseException:
                    if c.in_transaction:
                        c.execute("ROLLBACK")
                    raise
                finally:
                    if not c.in_transaction:
                        c.execute("PRAGMA foreign_keys=ON")
            finally:
                c.close()
    finally:
        ref.close()

    return report


def main() -> int:
    import argparse

    ap = argparse.ArgumentParser(description="Initialize or migrate store.sqlite3")
    ap.add_argument("--db-path", default=None, help="Explicit path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Explicit ARXIV_STORE_DIR")
    args = ap.parse_args()
    rep = initialize_database(db_path=args.db_path, store_dir=args.store_dir)
    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
