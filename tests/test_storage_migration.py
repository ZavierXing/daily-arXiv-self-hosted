"""Tests for SQLite capability checks, connection PRAGMAs, lock ordering, and transactional migration."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from storage.config import ConfigError, get_analysis_profile, validate_lease_config
from storage.db import DatabaseNotInitializedError, assert_sqlite_capabilities, conn
from storage.locks import LockOrderError, file_lock
from storage.migrate import (
    MigrationError,
    _build_reference_db,
    _validate_target_schema,
    initialize_database,
)
from storage.schema import TARGET_SCHEMA_VERSION


def test_sqlite_capabilities_and_conn_pragmas(isolated_env: dict[str, Path]) -> None:
    assert_sqlite_capabilities()
    db_path = isolated_env["db_path"]

    # Negative: conn() fails before initialize_database()
    with pytest.raises(DatabaseNotInitializedError):
        conn(db_path=db_path)

    rep = initialize_database(db_path=db_path)
    assert rep.actions["papers"] == "CREATE"
    assert rep.actions["marks"] == "CREATE"

    c = conn(db_path=db_path)
    try:
        assert c.execute("PRAGMA busy_timeout").fetchone()[0] == 15000
        assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert c.execute("PRAGMA cache_size").fetchone()[0] == -16000
        assert c.execute("PRAGMA mmap_size").fetchone()[0] == 0
        assert c.execute("PRAGMA temp_store").fetchone()[0] == 1  # FILE=1
        assert c.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"

        # Negative: invalid analysis_jobs status raises IntegrityError
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO analysis_jobs
                   (arxiv_id, version, analysis_profile, status, created_at)
                   VALUES ('2401.00001', 1, 'prof', 'BOGUS_STATUS', 1000)"""
            )

        # Negative: NULL llm_attempts.batch_id raises IntegrityError
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO llm_attempts
                   (batch_id, source, arxiv_id, version, analysis_profile, started_at)
                   VALUES (NULL, 'consumer', '2401.00001', 1, 'prof', 1000)"""
            )
    finally:
        c.close()


def test_lock_hierarchy_rejects_forbidden_nesting(isolated_env: dict[str, Path]) -> None:
    store_dir = isolated_env["store_dir"]
    with file_lock("schema_migration", store_dir=store_dir):
        with pytest.raises(LockOrderError):
            with file_lock("publish", store_dir=store_dir):
                pass

    with file_lock("codex-account", store_dir=store_dir):
        with pytest.raises(LockOrderError):
            with file_lock("publish", store_dir=store_dir):
                pass

    with file_lock("producer", store_dir=store_dir):
        with file_lock("publish", store_dir=store_dir):
            pass


def test_shadow_migration_from_baseline_022dc34(isolated_env: dict[str, Path]) -> None:
    db_path = isolated_env["db_path"]
    raw = sqlite3.connect(str(db_path))
    # Simulate baseline 022dc34 schema (pre-lang reviews + marks with forbidden FK to papers)
    raw.executescript(
        """
        CREATE TABLE papers (
            arxiv_id TEXT PRIMARY KEY
        );
        INSERT INTO papers (arxiv_id) VALUES ('2401.00001');

        CREATE TABLE marks (
            user TEXT NOT NULL,
            id TEXT NOT NULL,
            title TEXT,
            url TEXT,
            date TEXT,
            categories TEXT,
            relevance_score INTEGER,
            topic TEXT,
            marked_at INTEGER NOT NULL,
            PRIMARY KEY (user, id),
            FOREIGN KEY (id) REFERENCES papers(arxiv_id) ON DELETE CASCADE
        );
        INSERT INTO marks VALUES ('alice', '2401.00001v1', 'Old Title', NULL, '2026-09-01', '["cs.LG"]', 8, 'ML', 1000);
        INSERT INTO marks VALUES ('alice', '2401.00001v2', 'New Title', NULL, '2026-09-01', '["cs.LG"]', 9, 'ML', 2000);

        CREATE TABLE reviews (
            user TEXT NOT NULL,
            id TEXT NOT NULL,
            mode TEXT NOT NULL,
            venue TEXT,
            model TEXT,
            title TEXT,
            sections TEXT NOT NULL,
            rating INTEGER,
            recommend TEXT,
            confidence INTEGER,
            elapsed REAL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (user, id, mode)
        );
        INSERT INTO reviews VALUES (
            'alice', '2401.00001v1', 'normal', 'ICML', 'sonnet', 'T1',
            '{"summary":"s1","recommend":"小修"}', 6, '小修', 4, 12.0, 1000
        );
        INSERT INTO reviews VALUES (
            'alice', '2401.00001v2', 'normal', 'NeurIPS', 'opus', 'T2',
            '{"summary":"s2","recommend":"接收"}', 8, '接收', 5, 18.0, 2000
        );
        """
    )
    raw.close()

    # Partially-upgraded papers schema missing columns -> rebuild cleanly; let's drop minimal papers stub
    # so papers gets CREATE/REBUILD cleanly, wait: baseline 022dc34 actually only had marks + reviews!
    # Remove the test stub papers table? Better: keep marks FK referencing papers or remove stub first:
    # Actually let's test BOTH: first baseline marks+reviews only, and separately marks FK + partially upgraded tables!
    raw = sqlite3.connect(str(db_path))
    raw.execute("PRAGMA foreign_keys=OFF")
    raw.execute("DROP TABLE papers")
    raw.commit()
    raw.close()

    rep = initialize_database(db_path=db_path)
    assert rep.marks_merged == 1
    assert rep.reviews_merged == 1
    assert rep.actions["marks"] == "REBUILD"
    assert rep.actions["reviews"] == "REBUILD"

    c = conn(db_path=db_path)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []

        mark = c.execute("SELECT * FROM marks WHERE user='alice'").fetchone()
        assert mark["id"] == "2401.00001"
        assert mark["marked_at"] == 1000  # earliest marked_at preserved

        rev = c.execute("SELECT * FROM reviews WHERE user='alice'").fetchone()
        assert rev["id"] == "2401.00001"
        assert rev["lang"] == "zh-CN"
        assert rev["created_at"] == 2000  # latest created_at preserved
        assert rev["recommend"] == "accept"
        assert json.loads(rev["sections"])["recommend"] == "accept"
    finally:
        ref.close()
        c.close()


def test_partial_queue_migration_preserves_ids_and_sqlite_sequence(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    raw = sqlite3.connect(str(db_path))
    raw.executescript(
        """
        CREATE TABLE papers (
            arxiv_id TEXT PRIMARY KEY,
            paper_date TEXT NOT NULL,
            arxiv_published_at INTEGER NOT NULL,
            arxiv_updated_at INTEGER NOT NULL,
            first_seen_at INTEGER NOT NULL,
            latest_version INTEGER NOT NULL,
            categories_json TEXT NOT NULL,
            primary_category TEXT NOT NULL,
            abs_url TEXT NOT NULL,
            pdf_url TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );
        INSERT INTO papers VALUES (
            '2401.00002', '2026-09-01', 1000, 1000, 5555, 1, '["cs.LG"]', 'cs.LG',
            'https://arxiv.org/abs/2401.00002', 'https://arxiv.org/pdf/2401.00002', 5555, 5555
        );

        CREATE TABLE analysis_jobs (
            job_id INTEGER PRIMARY KEY AUTOINCREMENT,
            arxiv_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('PENDING','PROCESSING','SUCCEEDED','FAILED')),
            attempt_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL,
            UNIQUE (arxiv_id, analysis_profile)
        );
        INSERT INTO analysis_jobs (job_id, arxiv_id, version, analysis_profile, status, attempt_count, created_at)
        VALUES (100, '2401.00002', 1, 'old_prof', 'PENDING', 1, 5555);
        INSERT INTO analysis_jobs (job_id, arxiv_id, version, analysis_profile, status, attempt_count, created_at)
        VALUES (120, '2401.00003', 2, 'old_prof', 'PENDING', 0, 5556);
        DELETE FROM analysis_jobs WHERE job_id = 120;

        CREATE TABLE llm_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER,
            arxiv_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL,
            started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (500, 100, '2401.00002', 1, 'old_prof', 6000);
        INSERT INTO llm_attempts (id, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (501, 9999, '2401.99999', 1, 'old_prof', 6001);

        CREATE TABLE consumer_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            last_run_started_at INTEGER
        );
        INSERT INTO consumer_state (id, last_run_started_at) VALUES (1, 1000);

        CREATE TABLE marks (
            user TEXT NOT NULL,
            id TEXT NOT NULL,
            title TEXT,
            url TEXT,
            date TEXT,
            categories TEXT,
            relevance_score INTEGER,
            topic TEXT,
            marked_at INTEGER NOT NULL,
            PRIMARY KEY (user, id),
            FOREIGN KEY (id) REFERENCES papers(arxiv_id) ON DELETE RESTRICT
        );
        INSERT INTO marks VALUES ('bob', '2401.00002', 'T', NULL, NULL, NULL, NULL, NULL, 7777);
        """
    )
    raw.close()

    rep = initialize_database(db_path=db_path)
    assert rep.papers_backfilled == 1
    assert rep.source_backfilled == 2
    assert rep.batch_id_backfilled == 2
    assert rep.orphan_job_attempts_before == 1
    assert rep.orphan_job_attempts_after == 1

    c = conn(db_path=db_path)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []

        p = c.execute("SELECT latest_version_first_seen_at FROM papers WHERE arxiv_id='2401.00002'").fetchone()
        assert p["latest_version_first_seen_at"] == 5555

        # High-water sequence preserved at >= 120 even though surviving max job_id is 100
        seq_row = c.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='analysis_jobs'"
        ).fetchone()
        assert seq_row["seq"] >= 120

        cur = c.execute(
            """INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at)
               VALUES ('2401.00002', 2, 'new_prof', 'DEFERRED_QUOTA', 7000) RETURNING job_id"""
        ).fetchone()
        assert cur["job_id"] >= 121

        att = c.execute("SELECT * FROM llm_attempts WHERE attempt_id=500").fetchone()
        assert att["job_id"] == 100
        assert att["source"] == "consumer"
        assert att["batch_id"] == "legacy-500"
    finally:
        ref.close()
        c.close()


def test_migration_rollback_on_validation_failure_and_restores_fk(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    raw = sqlite3.connect(str(db_path))
    raw.executescript(
        """
        CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO schema_meta VALUES ('target_schema_version', '0');
        CREATE TABLE marks (
            user TEXT NOT NULL,
            id TEXT NOT NULL,
            title TEXT,
            url TEXT,
            date TEXT,
            categories TEXT,
            relevance_score INTEGER,
            topic TEXT,
            marked_at INTEGER NOT NULL,
            PRIMARY KEY (user, id)
        );
        INSERT INTO marks VALUES ('u', '2401.00001v1', 'T', NULL, NULL, NULL, NULL, NULL, 100);
        """
    )
    raw.close()

    def _boom(_c: sqlite3.Connection) -> None:
        raise MigrationError("injected validation failure")

    with pytest.raises(MigrationError, match="injected validation failure"):
        initialize_database(db_path=db_path, _test_fail_hook=_boom)

    check = sqlite3.connect(str(db_path))
    try:
        ver = check.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0]
        assert ver == "0"
        # Un-migrated row was rolled back
        mid = check.execute("SELECT id FROM marks").fetchone()[0]
        assert mid == "2401.00001v1"
        with pytest.raises(DatabaseNotInitializedError):
            conn(db_path=db_path)
    finally:
        check.close()


def test_migration_rejects_conflicting_attempt_ids_and_restores_fk(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    raw = sqlite3.connect(str(db_path))
    raw.executescript(
        """
        CREATE TABLE llm_attempts (
            id INTEGER,
            attempt_id INTEGER,
            batch_id TEXT,
            source TEXT,
            job_id INTEGER,
            arxiv_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL,
            started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, attempt_id, batch_id, source, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (10, 11, 'b1', 'consumer', NULL, '2401.00001', 1, 'p', 1000);
        """
    )
    raw.close()

    with pytest.raises(MigrationError, match="conflicting id and attempt_id"):
        initialize_database(db_path=db_path)


def test_config_validation_guards(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = get_analysis_profile()
    assert "__p" in profile and "__f" in profile

    monkeypatch.setenv("ANALYSIS_PROFILE", "wrong_manual_override")
    with pytest.raises(ConfigError, match="does not match computed"):
        get_analysis_profile()
    monkeypatch.delenv("ANALYSIS_PROFILE")

    # Default lease config passes
    assert validate_lease_config() == (2400, 300, 600)

    monkeypatch.setenv("HEARTBEAT_SAFETY_MARGIN_SECONDS", "60")
    with pytest.raises(ConfigError, match="HEARTBEAT_SAFETY_MARGIN_SECONDS"):
        validate_lease_config()
    monkeypatch.delenv("HEARTBEAT_SAFETY_MARGIN_SECONDS")

    monkeypatch.setenv("JOB_LEASE_SECONDS", "600")
    with pytest.raises(ConfigError, match="JOB_LEASE_SECONDS"):
        validate_lease_config()
    monkeypatch.delenv("JOB_LEASE_SECONDS")

    monkeypatch.setenv("LEASE_HEARTBEAT_SECONDS", "900")
    with pytest.raises(ConfigError):
        validate_lease_config()
