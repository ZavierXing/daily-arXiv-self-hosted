"""Schema v6 storage contracts and migration/repair regression tests."""

from __future__ import annotations

import copy
import hashlib
import json
import runpy
import shutil
import sqlite3
from dataclasses import asdict, replace
from pathlib import Path

import pytest

import test_quality_identity as identity_base
from quality.identity import (
    AnalysisAuthorization,
    AuthorizationError,
    build_analysis_authorization,
    pre_analysis_eligible,
)
from quality.identity_models import (
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    WorkInstitution,
)
from quality.identity_storage import (
    IdentityStorageError,
    persist_authorization_batch,
    record_identity_observation,
    record_identity_resolution,
    revoke_authorization_batch,
)
from storage.db import DatabaseNotInitializedError, conn, write_tx
from storage.migrate import (
    MigrationError,
    _build_reference_db,
    _validate_target_schema,
    initialize_database,
)
from quality.registry import create_registry_bundle
from storage.schema import TARGET_SCHEMA_VERSION, TARGET_TABLES, dumps_json_strict

REPO_ROOT = Path(__file__).resolve().parent.parent
V5_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "schema_v5_populated.sql"
ARXIV_ID = identity_base.ARXIV_ID
VERSION = 1


def _make_db(tmp_path: Path, name: str) -> tuple[Path, Path]:
    store = tmp_path / name
    store.mkdir(parents=True, exist_ok=True)
    return store / "store.sqlite3", store


def _exec_sql(db_path: Path, sql: str) -> None:
    raw = sqlite3.connect(str(db_path))
    try:
        raw.executescript(sql)
        raw.commit()
    finally:
        raw.close()


def _create_v5_fixture_db(tmp_path: Path, name: str) -> tuple[Path, Path]:
    db_path, store = _make_db(tmp_path, name)
    _exec_sql(db_path, V5_FIXTURE.read_text(encoding="utf-8"))
    return db_path, store


def _seed_paper_version(
    c: sqlite3.Connection,
    arxiv_id: str,
    version: int = 1,
    *,
    title: str = "Efficient Kernels",
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT OR IGNORE INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?, '2026-12-10', 1000, 1000, 1000, 1000, ?, '[]',
                         'cs.LG', ?, NULL, 1000, 1000)""",
            (arxiv_id, version, f"https://arxiv.org/abs/{arxiv_id}"),
        )
        c.execute(
            """INSERT OR IGNORE INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json,
                   content_hash, content_source, arxiv_published_at,
                   arxiv_updated_at, first_seen_at
               ) VALUES (?, ?, ?, 'Summary', '[]', ?, 'arxiv_api', 1000, 1000, 1000)""",
            (arxiv_id, version, title, "b" * 64),
        )


def _fresh_v6(tmp_path: Path, name: str) -> tuple[sqlite3.Connection, Path, Path]:
    db_path, store = _make_db(tmp_path, name)
    initialize_database(db_path=db_path, store_dir=store)
    return conn(db_path=db_path, store_dir=store), db_path, store


def _assert_canonical_v6(c: sqlite3.Connection) -> None:
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
    finally:
        ref.close()


def test_fresh_v6_schema_contracts_and_status_guards(tmp_path: Path) -> None:
    c, db_path, store = _fresh_v6(tmp_path, "fresh_contract")
    try:
        assert TARGET_SCHEMA_VERSION == "6"
        _assert_canonical_v6(c)
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "6"
        assert [r["key"] for r in c.execute("SELECT key FROM schema_meta").fetchall()] == [
            "target_schema_version"
        ]

        # Job status CHECK remains unchanged: no approval status is introduced.
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO analysis_jobs
                   (arxiv_id, version, analysis_profile, status, created_at)
                   VALUES ('2605.12345', 1, 'p', 'AUTHORIZED', 1000)"""
            )
        job_sql = c.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='analysis_jobs'"
        ).fetchone()[0]
        for status in (
            "PENDING",
            "PROCESSING",
            "SUCCEEDED",
            "RETRY_WAIT",
            "DEFERRED_QUOTA",
            "FAILED",
            "SUPERSEDED",
        ):
            assert status in job_sql
        assert "AUTHORIZED" not in job_sql

        # Identity provider constraints and checks.
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_provider_state
                   (provider, health, revision, updated_at)
                   VALUES ('other', 'ok', 1, 1000)"""
            )
        c.execute(
            """INSERT INTO quality_identity_provider_state (
                   provider, health, paused_until, retry_at, last_attempt_at,
                   last_success_at, last_outcome, last_error_class,
                   last_failure_token, consecutive_failures, revision,
                   updated_at, failure_token_cutoff
               ) VALUES ('openalex', 'paused', 3000, 3000, 2000, 1000,
                         'rate_limited', 'rate_limited', 5, 2, 7, 2000, 5)"""
        )
        c.execute(
            """INSERT INTO quality_identity_provider_attempts (
                   provider, fetch_token, outcome, error_class, received_at,
                   pause_until, retry_at, revision
               ) VALUES ('openalex', 5, 'rate_limited', 'rate_limited',
                         2000, 3000, 3000, 7)"""
        )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_provider_attempts (
                       provider, fetch_token, outcome, received_at, revision
                   ) VALUES ('openalex', 5, 'timeout', 2001, 8)"""
            )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_provider_attempts (
                       provider, fetch_token, outcome, received_at, revision
                   ) VALUES ('other', 6, 'timeout', 2001, 8)"""
            )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_provider_attempts (
                       provider, fetch_token, outcome, received_at, revision
                   ) VALUES ('semantic_scholar', 7, 'timeout', 2001, 8)"""
            )

        # Dangling observations/resolutions/members are rejected by foreign keys.
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_observations (
                       arxiv_id, version, provider, fetch_token, observed_at,
                       source, source_version, identity_provenance,
                       normalized_payload_json
                   ) VALUES ('9999.99999', 1, 'openalex', 1, 1000, 'openalex',
                             'v1', 'verified_exact', '{}')"""
            )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_authorization_members (
                       batch_id, arxiv_id, version, analysis_profile, report_id,
                       resolution_id, resolution_fingerprint,
                       metadata_observation_fingerprint, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       created_at, updated_at
                   ) VALUES ('b', '2605.12345', 1, 'p', 'r', 999,
                             'sha256:bad', 'sha256:bad', 'sha256:bad', 'v1',
                             'v1', 1000, 1000)"""
            )
    finally:
        c.close()

    # A v5 marker database is not accepted by strict v6 connection opening.
    raw_db, raw_store = _create_v5_fixture_db(tmp_path, "v5_not_open")
    with pytest.raises(DatabaseNotInitializedError):
        conn(db_path=raw_db, store_dir=raw_store)


def test_v0_v1_v5_migration_matrix_reaches_canonical_v6(tmp_path: Path) -> None:
    fresh_c, _, _ = _fresh_v6(tmp_path, "matrix_fresh")
    try:
        # Sentinel v0: minimal historical metadata marker.
        v0_db, v0_store = _make_db(tmp_path, "matrix_v0")
        _exec_sql(
            v0_db,
            "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
            "INSERT INTO schema_meta VALUES ('target_schema_version', '0');",
        )
        initialize_database(db_path=v0_db, store_dir=v0_store)
        c0 = conn(db_path=v0_db, store_dir=v0_store)
        try:
            assert c0.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0] == "6"
            assert _validate_target_schema(c0, fresh_c) == []
        finally:
            c0.close()

        # Checked-in released v1 fixture schema.
        v1_mod = runpy.run_path(
            str(REPO_ROOT / "tests" / "fixtures" / "released_v1_schema.py")
        )
        v1_db, v1_store = _make_db(tmp_path, "matrix_v1")
        raw = sqlite3.connect(str(v1_db))
        try:
            for spec in v1_mod["TARGET_TABLES"]:
                raw.execute(spec.create_sql)
                for idx_sql in spec.indexes_sql:
                    raw.execute(idx_sql)
            raw.execute(
                "INSERT INTO schema_meta VALUES ('target_schema_version','1')"
            )
            raw.execute(
                """INSERT INTO marks (
                       user, id, title, url, date, categories, relevance_score,
                       topic, marked_at
                   ) VALUES ('alice', '2401.00001v1', 'Old Mark', NULL,
                             '2026-09-01', '["cs.LG"]', 8, 'ML', 1000)"""
            )
            raw.commit()
        finally:
            raw.close()
        initialize_database(db_path=v1_db, store_dir=v1_store)
        c1 = conn(db_path=v1_db, store_dir=v1_store)
        try:
            assert c1.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0] == "6"
            assert _validate_target_schema(c1, fresh_c) == []
            mark = c1.execute("SELECT id, title FROM marks").fetchone()
            assert (mark["id"], mark["title"]) == ("2401.00001", "Old Mark")
        finally:
            c1.close()

        # Frozen populated v5 fixture with verified provenance and provider state.
        v5_db, v5_store = _create_v5_fixture_db(tmp_path, "matrix_v5")
        v5_rep = initialize_database(db_path=v5_db, store_dir=v5_store)
        assert v5_rep.actions["quality_identity_observations"] == "CREATE"
        assert v5_rep.actions["quality_identity_resolutions"] == "CREATE"
        assert v5_rep.actions["quality_authorization_batches"] == "CREATE"
        assert v5_rep.actions["quality_authorization_members"] == "CREATE"
        assert v5_rep.actions["quality_identity_provider_state"] == "CREATE"
        c5 = conn(db_path=v5_db, store_dir=v5_store)
        try:
            assert c5.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0] == "6"
            assert _validate_target_schema(c5, fresh_c) == []
            assert c5.execute(
                "SELECT title FROM paper_versions WHERE arxiv_id=?",
                (ARXIV_ID,),
            ).fetchone()[0] == "Efficient Kernels"
            assert c5.execute(
                "SELECT status FROM analysis_jobs WHERE job_id=7"
            ).fetchone()[0] == "PENDING"
            assert c5.execute(
                "SELECT decision FROM analysis_results WHERE arxiv_id=?",
                (ARXIV_ID,),
            ).fetchone()[0] == "INCLUDE"
            assert c5.execute(
                "SELECT revision, publication_token FROM quality_state WHERE id=1"
            ).fetchone()[:] == (7, 3)
            assert c5.execute(
                "SELECT health, last_failure_token, failure_token_cutoff "
                "FROM quality_provider_state WHERE provider='openalex'"
            ).fetchone()[:] == ("paused", 5, 5)
            assert c5.execute(
                "SELECT outcome FROM quality_provider_attempts "
                "WHERE provider='openalex' AND fetch_token=5"
            ).fetchone()[0] == "rate_limited"
            assert c5.execute(
                "SELECT identity_provenance FROM quality_arxiv_metadata_observations "
                "WHERE observation_id=1"
            ).fetchone()[0] == "verified_exact"
            assert c5.execute(
                "SELECT declaration_provenance FROM quality_repository_declarations "
                "WHERE declaration_id=1"
            ).fetchone()[0] == "verified_exact"
            assert c5.execute(
                "SELECT declaration_provenance FROM quality_repository_associations "
                "WHERE association_id=1"
            ).fetchone()[0] == "verified_exact"
            assert c5.execute(
                "SELECT fact_provenance FROM quality_repository_observations "
                "WHERE observation_id=1"
            ).fetchone()[0] == "verified_exact"
            assert c5.execute(
                "SELECT paper_date FROM publisher_dirty_dates"
            ).fetchone()[0] == "2026-12-10"
        finally:
            c5.close()

        # Repeated v6 migration is idempotent and preserves rows/provenance.
        again = initialize_database(db_path=v5_db, store_dir=v5_store)
        assert all(action == "UNCHANGED" for action in again.actions.values())
        c5b = conn(db_path=v5_db, store_dir=v5_store)
        try:
            assert _validate_target_schema(c5b, fresh_c) == []
            assert c5b.execute(
                "SELECT fact_provenance, stars FROM quality_repository_observations "
                "WHERE observation_id=1"
            ).fetchone()[:] == ("verified_exact", 12)
            assert c5b.execute(
                "SELECT declaration_provenance FROM quality_repository_associations "
                "WHERE association_id=1"
            ).fetchone()[0] == "verified_exact"
        finally:
            c5b.close()
    finally:
        fresh_c.close()


def test_v6_repair_preserves_verified_repository_provenance(tmp_path: Path) -> None:
    db_path, store = _create_v5_fixture_db(tmp_path, "v6_repair")
    initialize_database(db_path=db_path, store_dir=store)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("DROP INDEX idx_q_repo_obs_observed_at")
        raw.execute("DROP INDEX idx_papers_date")
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "6"
        raw.commit()
    finally:
        raw.close()
    repair = initialize_database(db_path=db_path, store_dir=store)
    assert repair.actions["quality_repository_observations"] == "ALTER"
    assert repair.actions["papers"] == "ALTER"
    c = conn(db_path=db_path, store_dir=store)
    try:
        _assert_canonical_v6(c)
        assert c.execute(
            "SELECT declaration_provenance FROM quality_repository_declarations"
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            "SELECT declaration_provenance FROM quality_repository_associations"
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            "SELECT fact_provenance FROM quality_repository_observations"
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            "SELECT identity_provenance FROM quality_arxiv_metadata_observations"
        ).fetchone()[0] == "verified_exact"
    finally:
        c.close()
    rerun = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())


def test_previous_version_repairs_v2_cutoff_v3_promotion_and_v4_repository_validation(
    tmp_path: Path,
) -> None:
    # v2: provider cutoff backfill; metadata is not promoted; non-v5 repo declarations downgrade.
    db2, store2 = _create_v5_fixture_db(tmp_path, "repair_v2")
    _exec_sql(
        db2,
        """
        UPDATE schema_meta SET value='2' WHERE key='target_schema_version';
        UPDATE quality_provider_state
           SET failure_token_cutoff=NULL, last_failure_token=9;
        UPDATE quality_arxiv_metadata_observations
           SET identity_provenance='legacy_unverified';
        """,
    )
    initialize_database(db_path=db2, store_dir=store2)
    c2 = conn(db_path=db2, store_dir=store2)
    try:
        assert c2.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "6"
        _assert_canonical_v6(c2)
        assert c2.execute(
            "SELECT failure_token_cutoff FROM quality_provider_state "
            "WHERE provider='openalex'"
        ).fetchone()[0] == 9
        assert c2.execute(
            "SELECT identity_provenance FROM quality_arxiv_metadata_observations "
            "WHERE observation_id=1"
        ).fetchone()[0] == "legacy_unverified"
        assert c2.execute(
            "SELECT declaration_provenance FROM quality_repository_declarations"
        ).fetchone()[0] == "legacy_unverified"
        assert c2.execute(
            "SELECT declaration_provenance FROM quality_repository_associations"
        ).fetchone()[0] == "legacy_unverified"
        assert c2.execute(
            "SELECT fact_provenance FROM quality_repository_observations"
        ).fetchone()[0] == "verified_exact"
    finally:
        c2.close()

    # v3: legacy metadata provenance is promoted; declarations/associations downgrade.
    db3, store3 = _create_v5_fixture_db(tmp_path, "repair_v3")
    _exec_sql(
        db3,
        """
        UPDATE schema_meta SET value='3' WHERE key='target_schema_version';
        UPDATE quality_arxiv_metadata_observations
           SET identity_provenance='legacy_unverified';
        """,
    )
    initialize_database(db_path=db3, store_dir=store3)
    c3 = conn(db_path=db3, store_dir=store3)
    try:
        _assert_canonical_v6(c3)
        assert c3.execute(
            "SELECT identity_provenance FROM quality_arxiv_metadata_observations "
            "WHERE observation_id=1"
        ).fetchone()[0] == "verified_exact"
        assert c3.execute(
            "SELECT declaration_provenance FROM quality_repository_declarations"
        ).fetchone()[0] == "legacy_unverified"
        assert c3.execute(
            "SELECT declaration_provenance FROM quality_repository_associations"
        ).fetchone()[0] == "legacy_unverified"
        assert c3.execute(
            "SELECT fact_provenance FROM quality_repository_observations"
        ).fetchone()[0] == "verified_exact"
    finally:
        c3.close()

    # v4: invalid repository facts downgrade and sanitize timestamps.
    db4, store4 = _create_v5_fixture_db(tmp_path, "repair_v4")
    _exec_sql(
        db4,
        """
        UPDATE schema_meta SET value='4' WHERE key='target_schema_version';
        UPDATE quality_repository_observations
           SET repo_key='invalid key', pushed_at='not-a-timestamp';
        """,
    )
    initialize_database(db_path=db4, store_dir=store4)
    c4 = conn(db_path=db4, store_dir=store4)
    try:
        _assert_canonical_v6(c4)
        assert c4.execute(
            "SELECT fact_provenance, pushed_at FROM quality_repository_observations "
            "WHERE observation_id=1"
        ).fetchone()[:] == ("legacy_unverified", None)
        assert c4.execute(
            "SELECT declaration_provenance FROM quality_repository_declarations"
        ).fetchone()[0] == "legacy_unverified"
        assert c4.execute(
            "SELECT declaration_provenance FROM quality_repository_associations"
        ).fetchone()[0] == "legacy_unverified"
    finally:
        c4.close()


def test_v6_backup_restore_dry_run_and_injected_rollback(tmp_path: Path) -> None:
    db_path, store = _create_v5_fixture_db(tmp_path, "backup_source")
    initialize_database(db_path=db_path, store_dir=store)
    c = conn(db_path=db_path, store_dir=store)
    try:
        obs_id = record_identity_observation(
            c,
            arxiv_id=ARXIV_ID,
            version=1,
            provider="openalex",
            fetch_token=11,
            observed_at=1700,
            source="openalex",
            source_version="openalex_work_v1",
            identity_provenance="verified_exact",
            normalized_payload={"works": [{"work_id": "W1"}]},
        )
        assert obs_id > 0
    finally:
        c.close()

    backup_dir = tmp_path / "backup_drill"
    backup_dir.mkdir()
    backup_path = backup_dir / "store_backup.sqlite3"
    src = sqlite3.connect(str(db_path))
    dst = sqlite3.connect(str(backup_path))
    try:
        src.backup(dst)
    finally:
        src.close()
        dst.close()
    assert backup_path.exists()
    assert backup_path.parent != store

    restored_dir = tmp_path / "restore_drill"
    restored_dir.mkdir()
    restored_path = restored_dir / "store.sqlite3"
    shutil.copy2(backup_path, restored_path)
    rc = conn(db_path=restored_path, store_dir=restored_dir)
    try:
        _assert_canonical_v6(rc)
        assert rc.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "6"
        restored_obs = rc.execute(
            "SELECT normalized_payload_json, identity_provenance "
            "FROM quality_identity_observations WHERE observation_id=?",
            (obs_id,),
        ).fetchone()
        assert json.loads(restored_obs["normalized_payload_json"]) == {
            "works": [{"work_id": "W1"}]
        }
        assert restored_obs["identity_provenance"] == "verified_exact"
        assert rc.execute(
            "SELECT fact_provenance FROM quality_repository_observations"
        ).fetchone()[0] == "verified_exact"
        assert rc.execute(
            "SELECT health FROM quality_provider_state WHERE provider='openalex'"
        ).fetchone()[0] == "paused"
    finally:
        rc.close()
    rep = initialize_database(db_path=restored_path, store_dir=restored_dir)
    assert all(action == "UNCHANGED" for action in rep.actions.values())

    # Injected migration failure rolls back all v6 schema/data mutations.
    rollback_db, rollback_store = _create_v5_fixture_db(tmp_path, "rollback_v5")
    before_sql = Path(V5_FIXTURE).read_text(encoding="utf-8")

    def fail_after_migration(connection: sqlite3.Connection) -> None:
        assert connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='quality_identity_observations'"
        ).fetchone() is not None
        raise RuntimeError("injected v6 migration failure")

    with pytest.raises(RuntimeError, match="injected v6 migration failure"):
        initialize_database(
            db_path=rollback_db,
            store_dir=rollback_store,
            _test_fail_hook=fail_after_migration,
        )
    raw = sqlite3.connect(str(rollback_db))
    try:
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "5"
        assert raw.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='quality_identity_observations'"
        ).fetchone() is None
        assert raw.execute(
            "SELECT declaration_provenance FROM quality_repository_declarations"
        ).fetchone()[0] == "verified_exact"
        assert raw.execute(
            "SELECT fact_provenance FROM quality_repository_observations"
        ).fetchone()[0] == "verified_exact"
    finally:
        raw.close()
    assert before_sql == Path(V5_FIXTURE).read_text(encoding="utf-8")


def test_v6_unknown_marker_corrupt_rows_and_reference_guards(tmp_path: Path) -> None:
    db_path, store = _create_v5_fixture_db(tmp_path, "bad_markers")
    initialize_database(db_path=db_path, store_dir=store)
    _exec_sql(
        db_path,
        "UPDATE schema_meta SET value='99' WHERE key='target_schema_version';",
    )
    with pytest.raises(MigrationError, match="Unsupported or corrupt schema version"):
        initialize_database(db_path=db_path, store_dir=store)
    raw = sqlite3.connect(str(db_path))
    try:
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "99"
    finally:
        raw.close()

    c, _, _ = _fresh_v6(tmp_path, "corrupt_rows")
    try:
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_observations (
                       arxiv_id, version, provider, fetch_token, observed_at,
                       source, source_version, identity_provenance,
                       normalized_payload_json
                   ) VALUES ('9999.99999', 1, 'openalex', 1, 1000, 'x',
                             'v1', 'verified_exact', '{}')"""
            )
        _seed_paper_version(c, ARXIV_ID, 1)
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_resolutions (
                       arxiv_id, version, identity_rule_version,
                       eligibility_rule_version, registry_snapshot_id,
                       evidence_fingerprint, resolution_fingerprint,
                       metadata_observation_fingerprint, identity_status,
                       identity_provenance, pre_analysis_eligible,
                       eligibility_reasons_json, conflicts_json,
                       resolution_json, observed_at
                   ) VALUES (?, 1, 'v1', 'v1', 'sha256:' || printf('%064d', 0),
                             'sha256:' || printf('%064d', 0),
                             'sha256:' || printf('%064d', 0),
                             'sha256:' || printf('%064d', 0),
                             'bogus_status', 'verified_exact', 0, '[]', '[]',
                             '{}', 1000)""",
                (ARXIV_ID,),
            )
    finally:
        c.close()


def _eligible_fixture():
    registry = identity_base._fixture_registry()
    metadata = identity_base._metadata()
    work = identity_base._work()
    eligibility = pre_analysis_eligible(
        metadata, registry, [work], evidence_cutoff_ms=1000
    )
    authorization = build_analysis_authorization(
        metadata,
        registry,
        [work],
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
        evidence_cutoff_ms=1000,
    )
    return eligibility, authorization


def test_identity_storage_observations_resolutions_and_authorization_contracts(
    tmp_path: Path,
) -> None:
    c, _, _ = _fresh_v6(tmp_path, "identity_storage")
    try:
        _seed_paper_version(c, ARXIV_ID, VERSION)
        eligibility, authorization = _eligible_fixture()
        assert eligibility.eligible is True

        payload = {"provider": "openalex", "works": [{"work_id": "W1"}]}
        obs_id = record_identity_observation(
            c,
            arxiv_id=ARXIV_ID,
            version=VERSION,
            provider="openalex",
            fetch_token=21,
            observed_at=1000,
            source="openalex",
            source_version="openalex_work_v1",
            identity_provenance="verified_exact",
            normalized_payload=payload,
        )
        assert record_identity_observation(
            c,
            arxiv_id=ARXIV_ID,
            version=VERSION,
            provider="openalex",
            fetch_token=21,
            observed_at=1000,
            source="openalex",
            source_version="openalex_work_v1",
            identity_provenance="verified_exact",
            normalized_payload=payload,
        ) == obs_id
        with pytest.raises(IdentityStorageError) as exc_info:
            record_identity_observation(
                c,
                arxiv_id=ARXIV_ID,
                version=VERSION,
                provider="openalex",
                fetch_token=21,
                observed_at=1001,
                source="openalex",
                source_version="openalex_work_v1",
                identity_provenance="verified_exact",
                normalized_payload=payload,
            )
        assert exc_info.value.code == "conflicting_observation"
        with pytest.raises(IdentityStorageError):
            record_identity_observation(
                c,
                arxiv_id=ARXIV_ID,
                version=VERSION,
                provider="unknown",
                fetch_token=22,
                observed_at=1000,
                source="x",
                source_version="v1",
                identity_provenance="verified_exact",
                normalized_payload=payload,
            )
        with pytest.raises(IdentityStorageError):
            record_identity_observation(
                c,
                arxiv_id=ARXIV_ID,
                version=VERSION,
                provider="openalex",
                fetch_token=22,
                observed_at=1000,
                source="x",
                source_version="v1",
                identity_provenance="verified_exact",
                normalized_payload={"bad": float("nan")},
            )

        resolution_id = record_identity_resolution(
            c, eligibility, observed_at=1000
        )
        assert record_identity_resolution(
            c, eligibility, observed_at=1000
        ) == resolution_id
        with pytest.raises(IdentityStorageError) as exc_info:
            record_identity_resolution(c, eligibility, observed_at=1001)
        assert exc_info.value.code == "conflicting_resolution"

        result = persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1000,
        )
        assert result == {"members_inserted": 1, "members_total": 1}
        repeat = persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1001,
        )
        assert repeat == {"members_inserted": 0, "members_total": 1}
        member = c.execute(
            "SELECT * FROM quality_authorization_members WHERE batch_id='batch-1'"
        ).fetchone()
        assert member["arxiv_id"] == ARXIV_ID
        assert member["version"] == VERSION
        assert member["resolution_id"] == resolution_id
        assert member["pre_analysis_eligible"] == 1
        assert member["state"] == "active"
        assert member["resolution_fingerprint"] == authorization.resolution_fingerprint
        assert (
            member["metadata_observation_fingerprint"]
            == authorization.metadata_observation_fingerprint
        )
        batch = c.execute(
            "SELECT * FROM quality_authorization_batches WHERE batch_id='batch-1'"
        ).fetchone()
        assert batch["state"] == "active"

        # Ineligible resolution cannot back an authorization member.
        ineligible_id = "2605.99999"
        _seed_paper_version(c, ineligible_id, 1, title="Other Title")
        ineligible_metadata = identity_base._metadata(
            arxiv_id=ineligible_id,
            title="Other Title",
            authors=("Unknown Author",),
        )
        ineligible_eligibility = pre_analysis_eligible(
            ineligible_metadata,
            identity_base._fixture_registry(),
            [],
            evidence_cutoff_ms=1000,
        )
        assert ineligible_eligibility.eligible is False
        ineligible_resolution_id = record_identity_resolution(
            c, ineligible_eligibility, observed_at=1000
        )
        forged = AnalysisAuthorization(
            batch_id="batch-bad",
            report_id="report-bad",
            arxiv_id=ineligible_id,
            version=1,
            analysis_profile="current",
            resolution_fingerprint=ineligible_eligibility.resolution_fingerprint,
            metadata_observation_fingerprint=(
                ineligible_eligibility.metadata_observation_fingerprint
            ),
            registry_snapshot_id=ineligible_eligibility.registry_snapshot_id,
            identity_rule_version="v1",
            eligibility_rule_version="v1",
            state="active",
            expires_at_ms=None,
        )
        with pytest.raises(IdentityStorageError) as exc_info:
            persist_authorization_batch(
                c,
                batch_id="batch-bad",
                report_id="report-bad",
                registry_snapshot_id=forged.registry_snapshot_id,
                identity_rule_version="v1",
                eligibility_rule_version="v1",
                authorizations=[forged],
                now_ms=1000,
            )
        assert exc_info.value.code == "ineligible_resolution"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id='batch-bad'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-bad'"
        ).fetchone()[0] == 0

        # Direct SQL cannot bypass the eligibility FK gate or both fingerprints.
        c.execute(
            """INSERT INTO quality_authorization_batches (
                   batch_id, report_id, registry_snapshot_id,
                   identity_rule_version, eligibility_rule_version,
                   state, created_at, updated_at, revoked_at
               ) VALUES ('batch-direct', 'report-1', ?, 'v1', 'v1',
                         'active', 1000, 1000, NULL)""",
            (authorization.registry_snapshot_id,),
        )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_authorization_members (
                       batch_id, arxiv_id, version, analysis_profile, report_id,
                       resolution_id, resolution_fingerprint,
                       metadata_observation_fingerprint, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       created_at, updated_at
                   ) VALUES ('batch-direct', ?, 1, 'current', 'report-1',
                             ?, ?, ?, ?, 'v1', 'v1', 1000, 1000)""",
                (
                    ineligible_id,
                    ineligible_resolution_id,
                    forged.resolution_fingerprint,
                    forged.metadata_observation_fingerprint,
                    authorization.registry_snapshot_id,
                ),
            )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_authorization_members (
                       batch_id, arxiv_id, version, analysis_profile, report_id,
                       resolution_id, resolution_fingerprint,
                       metadata_observation_fingerprint, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       created_at, updated_at
                   ) VALUES ('batch-direct', ?, 1, 'current', 'report-1',
                             ?, ?, ?, ?, 'v1', 'v1', 1000, 1000)""",
                (
                    ARXIV_ID,
                    resolution_id,
                    "sha256:" + "0" * 64,
                    authorization.metadata_observation_fingerprint,
                    authorization.registry_snapshot_id,
                ),
            )

        # Forged/stale authorization does not leave a partial batch.
        forged_eligible = replace(
            authorization,
            batch_id="batch-forged",
            report_id="report-forged",
            resolution_fingerprint="sha256:" + "0" * 64,
        )
        with pytest.raises(IdentityStorageError):
            persist_authorization_batch(
                c,
                batch_id="batch-forged",
                report_id="report-forged",
                registry_snapshot_id=forged_eligible.registry_snapshot_id,
                identity_rule_version=forged_eligible.identity_rule_version,
                eligibility_rule_version=forged_eligible.eligibility_rule_version,
                authorizations=[forged_eligible],
                now_ms=1000,
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-forged'"
        ).fetchone()[0] == 0

        # Revocation is transactional and idempotent.
        assert revoke_authorization_batch(c, "batch-1", now_ms=2000) == 1
        assert revoke_authorization_batch(c, "batch-1", now_ms=2001) == 0
        revoked_batch = c.execute(
            "SELECT state, revoked_at FROM quality_authorization_batches "
            "WHERE batch_id='batch-1'"
        ).fetchone()
        assert (revoked_batch["state"], revoked_batch["revoked_at"]) == ("revoked", 2000)
        revoked_member = c.execute(
            "SELECT state, revoked_at FROM quality_authorization_members "
            "WHERE batch_id='batch-1'"
        ).fetchone()
        assert (revoked_member["state"], revoked_member["revoked_at"]) == (
            "revoked",
            2000,
        )

        # Immutable observations/resolutions cannot be updated in place.
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                "UPDATE quality_identity_observations SET source='tampered' WHERE observation_id=?",
                (obs_id,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                "UPDATE quality_identity_resolutions SET pre_analysis_eligible=1 WHERE resolution_id=?",
                (ineligible_resolution_id,),
            )

        # Separate lifetimes: observation deletion leaves derived rows; paper cascade cleans paper-scoped rows.
        c.execute(
            "DELETE FROM quality_identity_observations WHERE observation_id=?",
            (obs_id,),
        )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE resolution_id=?",
            (resolution_id,),
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-1'"
        ).fetchone()[0] == 1
        cascade_obs = record_identity_observation(
            c,
            arxiv_id=ARXIV_ID,
            version=VERSION,
            provider="openalex",
            fetch_token=23,
            observed_at=1002,
            source="openalex",
            source_version="openalex_work_v1",
            identity_provenance="verified_exact",
            normalized_payload={"works": []},
        )
        c.execute("DELETE FROM papers WHERE arxiv_id=?", (ARXIV_ID,))
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE observation_id=?",
            (cascade_obs,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id='batch-1'"
        ).fetchone()[0] == 1
    finally:
        c.close()


def _authorization_from_eligibility(
    eligibility,
    *,
    batch_id: str,
    report_id: str,
    profile: str = "current",
) -> AnalysisAuthorization:
    return AnalysisAuthorization(
        batch_id=batch_id,
        report_id=report_id,
        arxiv_id=eligibility.identity.arxiv_id,
        version=eligibility.identity.version,
        analysis_profile=profile,
        resolution_fingerprint=eligibility.resolution_fingerprint,
        metadata_observation_fingerprint=(
            eligibility.metadata_observation_fingerprint
        ),
        registry_snapshot_id=eligibility.registry_snapshot_id,
        identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
        eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
        state="active",
        expires_at_ms=None,
    )


def _direct_insert_resolution(
    c: sqlite3.Connection,
    eligibility,
    *,
    eligible_flag: int,
    evidence_fingerprint: str,
    payload_override: dict | None = None,
):
    resolution = eligibility.identity
    provenance = (
        resolution.identity_provenance
        if resolution.identity_provenance in ("legacy_unverified", "verified_exact")
        else "legacy_unverified"
    )
    if payload_override is not None:
        payload = copy.deepcopy(payload_override)
    else:
        payload = asdict(resolution)
        payload["identity_provenance"] = provenance
    return c.execute(
        """INSERT INTO quality_identity_resolutions (
               arxiv_id, version, identity_rule_version,
               eligibility_rule_version, registry_snapshot_id,
               evidence_fingerprint, resolution_fingerprint,
               metadata_observation_fingerprint, identity_status,
               identity_provenance, pre_analysis_eligible,
               eligibility_reasons_json, conflicts_json, resolution_json,
               observed_at, evidence_cutoff_ms
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            resolution.arxiv_id,
            resolution.version,
            IDENTITY_RESOLUTION_RULE_VERSION,
            PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            resolution.registry_snapshot_id,
            evidence_fingerprint,
            resolution.resolution_fingerprint,
            eligibility.metadata_observation_fingerprint,
            resolution.identity_status,
            provenance,
            int(eligible_flag),
            dumps_json_strict(list(eligibility.reasons)),
            dumps_json_strict(list(resolution.conflicts)),
            dumps_json_strict(payload),
            1000,
            resolution.evidence_cutoff_ms,
        ),
    )


def _fingerprint_for(label: str) -> str:
    return "sha256:" + hashlib.sha256(label.encode("utf-8")).hexdigest()


def test_persisted_eligibility_invariants_and_member_insertion_rejections(
    tmp_path: Path,
) -> None:
    c, _, _ = _fresh_v6(tmp_path, "eligibility_invariants")
    try:
        _seed_paper_version(c, ARXIV_ID, VERSION)
        fixture_registry = identity_base._fixture_registry()
        valid_work = identity_base._work()
        valid_metadata = identity_base._metadata()
        valid_eligibility = pre_analysis_eligible(
            valid_metadata, fixture_registry, [valid_work], evidence_cutoff_ms=1000
        )
        assert valid_eligibility.eligible is True

        tier_b_registry = create_registry_bundle(
            authors=[
                {
                    "openalex_id": "A9001",
                    "name": "Bob Builder",
                    "aliases": [],
                    "tier": "B",
                    "provenance": ["reviewed_seed"],
                    "confidence": 0.8,
                    "updated_at": "2026-12-19",
                }
            ],
            organizations=[],
            labs=[],
            projects=[],
            sources=["reviewed_seed"],
            generated_at="2026-12-19",
        )
        tier_b_metadata = identity_base._metadata(authors=("Bob Builder",))
        tier_b_work = identity_base._work(
            authors=(
                identity_base._work_author(
                    name="Bob Builder",
                    author_id="A9001",
                    institutions=(),
                    raw_affiliations=(),
                ),
            )
        )
        tier_b_eligibility = pre_analysis_eligible(
            tier_b_metadata,
            tier_b_registry,
            [tier_b_work],
            evidence_cutoff_ms=1000,
        )
        conflict_work = replace(valid_work, title="Different Work")
        conflict_eligibility = pre_analysis_eligible(
            valid_metadata,
            fixture_registry,
            [conflict_work],
            evidence_cutoff_ms=1000,
        )
        legacy_metadata = identity_base._metadata(
            identity_provenance="legacy_unverified"
        )
        legacy_eligibility = pre_analysis_eligible(
            legacy_metadata,
            fixture_registry,
            [valid_work],
            evidence_cutoff_ms=1000,
        )
        missing_eligibility = pre_analysis_eligible(
            valid_metadata,
            fixture_registry,
            [],
            evidence_cutoff_ms=1000,
        )
        cases = {
            "missing_work": missing_eligibility,
            "tier_b": tier_b_eligibility,
            "conflict": conflict_eligibility,
            "legacy": legacy_eligibility,
        }
        for name, eligibility in cases.items():
            assert eligibility.eligible is False, name
            forged = replace(eligibility, eligible=True)
            with pytest.raises(IdentityStorageError) as exc_info:
                record_identity_resolution(c, forged, observed_at=1000)
            assert exc_info.value.code == "inconsistent_eligibility"
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions "
                "WHERE resolution_fingerprint=?",
                (eligibility.resolution_fingerprint,),
            ).fetchone()[0] == 0

            resolution_id = record_identity_resolution(
                c, eligibility, observed_at=1000
            )
            assert resolution_id > 0
            authorization = _authorization_from_eligibility(
                eligibility,
                batch_id=f"batch-{name}",
                report_id=f"report-{name}",
            )
            with pytest.raises(IdentityStorageError) as exc_info:
                persist_authorization_batch(
                    c,
                    batch_id=authorization.batch_id,
                    report_id=authorization.report_id,
                    registry_snapshot_id=authorization.registry_snapshot_id,
                    identity_rule_version=authorization.identity_rule_version,
                    eligibility_rule_version=(
                        authorization.eligibility_rule_version
                    ),
                    authorizations=[authorization],
                    now_ms=1000,
                )
            assert exc_info.value.code == "ineligible_resolution"
            assert c.execute(
                "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id=?",
                (authorization.batch_id,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id=?",
                (authorization.batch_id,),
            ).fetchone()[0] == 0
            direct_batch = f"direct-{name}"
            c.execute(
                """INSERT INTO quality_authorization_batches (
                       batch_id, report_id, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       state, created_at, updated_at, revoked_at
                   ) VALUES (?, ?, ?, 'v1', 'v1', 'active', 1000, 1000, NULL)""",
                (
                    direct_batch,
                    f"direct-report-{name}",
                    eligibility.registry_snapshot_id,
                ),
            )
            with pytest.raises(sqlite3.IntegrityError):
                c.execute(
                    """INSERT INTO quality_authorization_members (
                           batch_id, arxiv_id, version, analysis_profile,
                           report_id, resolution_id, resolution_fingerprint,
                           metadata_observation_fingerprint,
                           registry_snapshot_id, identity_rule_version,
                           eligibility_rule_version, created_at, updated_at
                       ) VALUES (?, ?, 1, 'current', ?, ?, ?, ?, ?, 'v1',
                                 'v1', 1000, 1000)""",
                    (
                        direct_batch,
                        ARXIV_ID,
                        f"direct-report-{name}",
                        resolution_id,
                        eligibility.resolution_fingerprint,
                        eligibility.metadata_observation_fingerprint,
                        eligibility.registry_snapshot_id,
                    ),
                )

            with pytest.raises(sqlite3.IntegrityError):
                _direct_insert_resolution(
                    c,
                    forged,
                    eligible_flag=1,
                    evidence_fingerprint=_fingerprint_for(f"forged-{name}"),
                )

        # Valid eligible resolution replay and contradictory false-flag rejection.
        valid_resolution_id = record_identity_resolution(
            c, valid_eligibility, observed_at=1000
        )
        assert record_identity_resolution(
            c, valid_eligibility, observed_at=1000
        ) == valid_resolution_id
        with pytest.raises(IdentityStorageError) as exc_info:
            record_identity_resolution(
                c, replace(valid_eligibility, eligible=False), observed_at=1000
            )
        assert exc_info.value.code == "inconsistent_eligibility"
        with pytest.raises(sqlite3.IntegrityError):
            _direct_insert_resolution(
                c,
                replace(valid_eligibility, eligible=False),
                eligible_flag=0,
                evidence_fingerprint=_fingerprint_for("valid-ineligible"),
            )

        authorization = _authorization_from_eligibility(
            valid_eligibility, batch_id="batch-valid", report_id="report-valid"
        )
        assert persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1000,
        ) == {"members_inserted": 1, "members_total": 1}
        assert persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1001,
        ) == {"members_inserted": 0, "members_total": 1}

        # Mixed valid+ineligible batch rolls back with no partial membership.
        mixed_valid = replace(
            authorization, batch_id="batch-mixed", report_id="report-mixed"
        )
        mixed_ineligible = _authorization_from_eligibility(
            missing_eligibility,
            batch_id="batch-mixed",
            report_id="report-mixed",
            profile="secondary",
        )
        with pytest.raises(IdentityStorageError):
            persist_authorization_batch(
                c,
                batch_id="batch-mixed",
                report_id="report-mixed",
                registry_snapshot_id=authorization.registry_snapshot_id,
                identity_rule_version=authorization.identity_rule_version,
                eligibility_rule_version=authorization.eligibility_rule_version,
                authorizations=[mixed_valid, mixed_ineligible],
                now_ms=1000,
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-mixed'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members "
            "WHERE batch_id='batch-mixed'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def _populated_v6_db(
    tmp_path: Path, name: str
) -> tuple[Path, Path, int, int, AnalysisAuthorization]:
    db_path, store = _create_v5_fixture_db(tmp_path, name)
    initialize_database(db_path=db_path, store_dir=store)
    c = conn(db_path=db_path, store_dir=store)
    try:
        eligibility, authorization = _eligible_fixture()
        obs_id = record_identity_observation(
            c,
            arxiv_id=ARXIV_ID,
            version=VERSION,
            provider="openalex",
            fetch_token=51,
            observed_at=1000,
            source="openalex",
            source_version="openalex_work_v1",
            identity_provenance="verified_exact",
            normalized_payload={"works": [{"work_id": "W1"}]},
        )
        resolution_id = record_identity_resolution(
            c, eligibility, observed_at=1000
        )
        persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1000,
        )
    finally:
        c.close()
    return db_path, store, obs_id, resolution_id, authorization


def test_v6_trigger_validation_and_repair_preserves_schema_and_data(
    tmp_path: Path,
) -> None:
    db_path, store, obs_id, resolution_id, _ = _populated_v6_db(
        tmp_path, "trigger_repair"
    )
    c = conn(db_path=db_path, store_dir=store)
    try:
        _assert_canonical_v6(c)
    finally:
        c.close()

    # 1. Missing observation immutability trigger is detected and repaired.
    _exec_sql(db_path, "DROP TRIGGER trg_q_identity_obs_immutable;")
    c = conn(db_path=db_path, store_dir=store)
    ref = _build_reference_db()
    try:
        errors = _validate_target_schema(c, ref)
        assert any("quality_identity_observations: trigger mismatch" in e for e in errors)
    finally:
        ref.close()
        c.close()
    repair = initialize_database(db_path=db_path, store_dir=store)
    assert repair.actions["quality_identity_observations"] == "ALTER"
    c = conn(db_path=db_path, store_dir=store)
    try:
        _assert_canonical_v6(c)
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                "UPDATE quality_identity_observations SET source='tampered' "
                "WHERE observation_id=?",
                (obs_id,),
            )
        assert c.execute(
            "SELECT source FROM quality_identity_observations WHERE observation_id=?",
            (obs_id,),
        ).fetchone()[0] == "openalex"
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        c.close()
    rerun = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())

    # 2. Ineffective resolution trigger definition is detected and replaced.
    _exec_sql(
        db_path,
        """
        DROP TRIGGER trg_q_identity_res_immutable;
        CREATE TRIGGER trg_q_identity_res_immutable
        BEFORE UPDATE ON quality_identity_resolutions
        WHEN 0 BEGIN SELECT RAISE(ABORT, 'weakened'); END;
        """,
    )
    c = conn(db_path=db_path, store_dir=store)
    ref = _build_reference_db()
    try:
        errors = _validate_target_schema(c, ref)
        assert any("quality_identity_resolutions: trigger mismatch" in e for e in errors)
    finally:
        ref.close()
        c.close()
    repair = initialize_database(db_path=db_path, store_dir=store)
    assert repair.actions["quality_identity_resolutions"] == "ALTER"
    c = conn(db_path=db_path, store_dir=store)
    try:
        _assert_canonical_v6(c)
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                "UPDATE quality_identity_resolutions SET pre_analysis_eligible=0 "
                "WHERE resolution_id=?",
                (resolution_id,),
            )
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        c.close()
    rerun = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())

    # 3. Individual missing indexes on both populated tables repair without trigger replay errors.
    for table, index_name in (
        ("quality_identity_observations", "idx_q_identity_obs_latest"),
        ("quality_identity_resolutions", "idx_q_identity_res_paper"),
    ):
        _exec_sql(db_path, f"DROP INDEX {index_name};")
        repair = initialize_database(db_path=db_path, store_dir=store)
        assert repair.actions[table] == "ALTER"
        c = conn(db_path=db_path, store_dir=store)
        try:
            _assert_canonical_v6(c)
            assert c.execute(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name=?",
                (index_name,),
            ).fetchone() is not None
            with pytest.raises(sqlite3.IntegrityError):
                if table == "quality_identity_observations":
                    c.execute(
                        "UPDATE quality_identity_observations SET source='x' "
                        "WHERE observation_id=?",
                        (obs_id,),
                    )
                else:
                    c.execute(
                        "UPDATE quality_identity_resolutions SET pre_analysis_eligible=0 "
                        "WHERE resolution_id=?",
                        (resolution_id,),
                    )
            assert c.execute("PRAGMA foreign_key_check").fetchall() == []
            assert c.execute(
                "SELECT COUNT(*) FROM quality_authorization_members "
                "WHERE batch_id='batch-1'"
            ).fetchone()[0] == 1
            assert c.execute(
                "SELECT fact_provenance FROM quality_repository_observations"
            ).fetchone()[0] == "verified_exact"
        finally:
            c.close()
        rerun = initialize_database(db_path=db_path, store_dir=store)
        assert all(action == "UNCHANGED" for action in rerun.actions.values())

    # 4. A same-named trigger on the wrong owning table is rejected and repaired.
    _exec_sql(
        db_path,
        """
        DROP TRIGGER trg_q_identity_obs_immutable;
        CREATE TRIGGER trg_q_identity_obs_immutable
        BEFORE UPDATE ON marks BEGIN SELECT 1; END;
        """,
    )
    c = conn(db_path=db_path, store_dir=store)
    ref = _build_reference_db()
    try:
        errors = _validate_target_schema(c, ref)
        assert any("quality_identity_observations: trigger mismatch" in e for e in errors)
        assert any("marks: trigger mismatch" in e for e in errors)
    finally:
        ref.close()
        c.close()
    repair = initialize_database(db_path=db_path, store_dir=store)
    assert repair.actions["quality_identity_observations"] == "ALTER"
    assert repair.actions["marks"] == "ALTER"
    c = conn(db_path=db_path, store_dir=store)
    try:
        _assert_canonical_v6(c)
        owners = {
            r["tbl_name"]
            for r in c.execute(
                "SELECT tbl_name FROM sqlite_master WHERE type='trigger' "
                "AND name='trg_q_identity_obs_immutable'"
            ).fetchall()
        }
        assert owners == {"quality_identity_observations"}
    finally:
        c.close()
    rerun = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())


def test_v6_fast_path_rejects_dangling_members_and_accepts_clean_rerun(
    tmp_path: Path,
) -> None:
    db_path, store, _, resolution_id, _ = _populated_v6_db(
        tmp_path, "dangling_member"
    )
    clean = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in clean.actions.values())
    c = conn(db_path=db_path, store_dir=store)
    try:
        member_before = dict(
            c.execute(
                "SELECT * FROM quality_authorization_members WHERE batch_id='batch-1'"
            ).fetchone()
        )
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        c.close()

    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        raw.execute(
            "DELETE FROM quality_identity_resolutions WHERE resolution_id=?",
            (resolution_id,),
        )
        raw.commit()
        assert raw.execute("PRAGMA foreign_key_check").fetchall() != []
    finally:
        raw.close()

    with pytest.raises(MigrationError, match="PRAGMA foreign_key_check failed"):
        initialize_database(db_path=db_path, store_dir=store)

    raw = sqlite3.connect(str(db_path))
    try:
        raw.row_factory = sqlite3.Row
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "6"
        member_after = dict(
            raw.execute(
                "SELECT * FROM quality_authorization_members WHERE batch_id='batch-1'"
            ).fetchone()
        )
        assert member_after == member_before
        assert raw.execute(
            "SELECT 1 FROM quality_identity_resolutions WHERE resolution_id=?",
            (resolution_id,),
        ).fetchone() is None
        assert raw.execute("PRAGMA foreign_key_check").fetchall() != []
    finally:
        raw.close()


def _all_endorsement_eligibility():
    registry = identity_base._fixture_registry()
    metadata = identity_base._metadata()
    work = identity_base._work(
        authors=(
            identity_base._work_author(
                institutions=(
                    WorkInstitution("I1001", "NVIDIA"),
                    WorkInstitution("I1003", "Princeton University"),
                    WorkInstitution(None, "dao lab"),
                ),
                raw_affiliations=(),
            ),
        )
    )
    return pre_analysis_eligible(
        metadata, registry, [work], evidence_cutoff_ms=1000
    )


def test_persisted_endorsement_validation_all_kinds_and_forgeries(
    tmp_path: Path,
) -> None:
    c, _, _ = _fresh_v6(tmp_path, "endorsement_validation")
    try:
        _seed_paper_version(c, ARXIV_ID, VERSION)
        all_eligibility = _all_endorsement_eligibility()
        assert all_eligibility.eligible is True
        expected_endorsements = {
            "verified_tier_a_author",
            "verified_organization",
            "verified_university",
            "verified_lab",
            "verified_project_core_contributor",
        }
        assert set(all_eligibility.identity.endorsements) == expected_endorsements

        # Every genuine endorsement kind is accepted individually and stored.
        for index, endorsement in enumerate(sorted(expected_endorsements)):
            subset = replace(
                all_eligibility,
                identity=replace(
                    all_eligibility.identity, endorsements=(endorsement,)
                ),
            )
            stored_id = record_identity_resolution(
                c,
                subset,
                observed_at=1000,
                evidence_fingerprint=_fingerprint_for(f"valid-{endorsement}"),
            )
            assert stored_id > 0

        # Full genuine endorsement set succeeds, including direct SQL and authorization replay.
        full_id = record_identity_resolution(
            c,
            all_eligibility,
            observed_at=1000,
            evidence_fingerprint=_fingerprint_for("valid-all"),
        )
        assert full_id > 0
        direct = _direct_insert_resolution(
            c,
            all_eligibility,
            eligible_flag=1,
            evidence_fingerprint=_fingerprint_for("direct-valid-all"),
        )
        assert direct.rowcount == 1
        authorization = _authorization_from_eligibility(
            all_eligibility, batch_id="batch-all", report_id="report-all"
        )
        assert persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1000,
        ) == {"members_inserted": 1, "members_total": 1}
        assert persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1001,
        ) == {"members_inserted": 0, "members_total": 1}

        # Tier B-only evidence can never be relabeled as a qualifying endorsement.
        tier_b_registry = create_registry_bundle(
            authors=[
                {
                    "openalex_id": "A9001",
                    "name": "Bob Builder",
                    "aliases": [],
                    "tier": "B",
                    "provenance": ["reviewed_seed"],
                    "confidence": 0.8,
                    "updated_at": "2026-12-19",
                }
            ],
            organizations=[],
            labs=[],
            projects=[],
            sources=["reviewed_seed"],
            generated_at="2026-12-19",
        )
        tier_b_eligibility = pre_analysis_eligible(
            identity_base._metadata(authors=("Bob Builder",)),
            tier_b_registry,
            [
                identity_base._work(
                    authors=(
                        identity_base._work_author(
                            name="Bob Builder",
                            author_id="A9001",
                            institutions=(),
                            raw_affiliations=(),
                        ),
                    )
                )
            ],
            evidence_cutoff_ms=1000,
        )
        assert tier_b_eligibility.eligible is False
        forged_cases = (
            ("invented", ("invented",)),
            ("tier_b_token", ("verified_tier_b_author",)),
            ("none_element", (None,)),
            ("json_string_element", ("[null]",)),
            ("scalar_json_string", "[null]"),
            ("tier_a_on_tier_b", ("verified_tier_a_author",)),
        )
        for label, endorsements in forged_cases:
            forged = replace(
                tier_b_eligibility,
                eligible=True,
                reasons=(),
                identity=replace(
                    tier_b_eligibility.identity, endorsements=endorsements
                ),
            )
            with pytest.raises(IdentityStorageError) as exc_info:
                record_identity_resolution(
                    c,
                    forged,
                    observed_at=1000,
                    evidence_fingerprint=_fingerprint_for(f"forged-{label}"),
                )
            assert exc_info.value.code == "invalid_endorsement"
            with pytest.raises(IdentityStorageError) as exc_info:
                record_identity_resolution(
                    c,
                    replace(tier_b_eligibility, identity=forged.identity),
                    observed_at=1000,
                    evidence_fingerprint=_fingerprint_for(f"ineligible-{label}"),
                )
            assert exc_info.value.code == "invalid_endorsement"
            with pytest.raises(sqlite3.IntegrityError):
                _direct_insert_resolution(
                    c,
                    forged,
                    eligible_flag=1,
                    evidence_fingerprint=_fingerprint_for(f"direct-{label}"),
                )

        # Unsupported claims against intact entities are rejected by writer and trigger.
        unsupported_claims = {
            "org_without_org": replace(
                all_eligibility.identity,
                endorsements=("verified_organization",),
                matched_organizations=(),
                relied_on_organization_ids=(),
            ),
            "lab_without_lab": replace(
                all_eligibility.identity,
                endorsements=("verified_lab",),
                matched_labs=(),
                relied_on_lab_ids=(),
            ),
            "project_without_project": replace(
                all_eligibility.identity,
                endorsements=("verified_project_core_contributor",),
                matched_projects=(),
                relied_on_project_ids=(),
            ),
        }
        for label, identity in unsupported_claims.items():
            forged = replace(all_eligibility, eligible=True, reasons=(), identity=identity)
            with pytest.raises(IdentityStorageError):
                record_identity_resolution(
                    c,
                    forged,
                    observed_at=1000,
                    evidence_fingerprint=_fingerprint_for(f"unsupported-{label}"),
                )
            with pytest.raises(sqlite3.IntegrityError):
                _direct_insert_resolution(
                    c,
                    forged,
                    eligible_flag=1,
                    evidence_fingerprint=_fingerprint_for(f"direct-unsupported-{label}"),
                )
    finally:
        c.close()


def test_resolution_payload_column_bindings_and_replay(tmp_path: Path) -> None:
    c, _, _ = _fresh_v6(tmp_path, "payload_bindings")
    try:
        _seed_paper_version(c, ARXIV_ID, VERSION)
        eligibility, authorization = _eligible_fixture()
        base_payload = asdict(eligibility.identity)
        forged_payloads = {}

        p = copy.deepcopy(base_payload)
        p["resolution_fingerprint"] = _fingerprint_for("different")
        forged_payloads["fingerprint_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p.pop("resolution_fingerprint")
        forged_payloads["fingerprint_missing"] = p
        p = copy.deepcopy(base_payload)
        p["arxiv_id"] = "2605.99999"
        forged_payloads["arxiv_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p.pop("arxiv_id")
        forged_payloads["arxiv_missing"] = p
        p = copy.deepcopy(base_payload)
        p["version"] = 2
        forged_payloads["version_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p["version"] = "1"
        forged_payloads["version_type"] = p
        p = copy.deepcopy(base_payload)
        p.pop("version")
        forged_payloads["version_missing"] = p
        p = copy.deepcopy(base_payload)
        p["registry_snapshot_id"] = _fingerprint_for("other-registry")
        forged_payloads["registry_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p["evidence_cutoff_ms"] = 999
        forged_payloads["cutoff_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p["evidence_cutoff_ms"] = "1000"
        forged_payloads["cutoff_type"] = p
        p = copy.deepcopy(base_payload)
        p.pop("evidence_cutoff_ms")
        forged_payloads["cutoff_missing"] = p
        p = copy.deepcopy(base_payload)
        p["identity_status"] = "identity_unverified"
        forged_payloads["status_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p["identity_provenance"] = "legacy_unverified"
        forged_payloads["provenance_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p.pop("identity_provenance")
        forged_payloads["provenance_missing"] = p
        p = copy.deepcopy(base_payload)
        p["conflicts"] = ["title_mismatch"]
        forged_payloads["conflicts_mismatch"] = p
        p = copy.deepcopy(base_payload)
        p.pop("conflicts")
        forged_payloads["conflicts_missing"] = p

        for label, payload in forged_payloads.items():
            evidence_fp = _fingerprint_for(f"binding-{label}")
            with pytest.raises(sqlite3.IntegrityError):
                _direct_insert_resolution(
                    c,
                    eligibility,
                    eligible_flag=1,
                    evidence_fingerprint=evidence_fp,
                    payload_override=payload,
                )
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions "
                "WHERE evidence_fingerprint=?",
                (evidence_fp,),
            ).fetchone()[0] == 0

        # Genuine parent insertion must pass, with a distinct independent evidence key.
        genuine_fp = _fingerprint_for("genuine-binding")
        assert genuine_fp != eligibility.identity.resolution_fingerprint
        _direct_insert_resolution(
            c,
            eligibility,
            eligible_flag=1,
            evidence_fingerprint=genuine_fp,
        )
        assert c.execute(
            "SELECT evidence_fingerprint, resolution_fingerprint "
            "FROM quality_identity_resolutions WHERE evidence_fingerprint=?",
            (genuine_fp,),
        ).fetchone()[:] == (
            genuine_fp,
            eligibility.identity.resolution_fingerprint,
        )
        assert persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1000,
        ) == {"members_inserted": 1, "members_total": 1}
        assert persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1001,
        ) == {"members_inserted": 0, "members_total": 1}
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
        assert c.execute("PRAGMA quick_check").fetchall()[0][0] == "ok"
    finally:
        c.close()


def test_v6_fast_path_rejects_check_corruption_and_clean_copy_is_idempotent(
    tmp_path: Path,
) -> None:
    db_path, store = _create_v5_fixture_db(tmp_path, "check_corruption")
    initialize_database(db_path=db_path, store_dir=store)
    eligibility, authorization = _eligible_fixture()
    corrupt_identity = replace(eligibility.identity, endorsements=())
    corrupt_eligibility = replace(
        eligibility, eligible=True, reasons=(), identity=corrupt_identity
    )

    raw = sqlite3.connect(str(db_path))
    try:
        raw.row_factory = sqlite3.Row
        raw.execute("PRAGMA ignore_check_constraints=ON")
        _direct_insert_resolution(
            raw,
            corrupt_eligibility,
            eligible_flag=1,
            evidence_fingerprint=eligibility.identity.resolution_fingerprint,
        )
        raw.execute("PRAGMA ignore_check_constraints=OFF")
        raw.commit()
    finally:
        raw.close()

    c = conn(db_path=db_path, store_dir=store)
    try:
        persist_authorization_batch(
            c,
            batch_id=authorization.batch_id,
            report_id=authorization.report_id,
            registry_snapshot_id=authorization.registry_snapshot_id,
            identity_rule_version=authorization.identity_rule_version,
            eligibility_rule_version=authorization.eligibility_rule_version,
            authorizations=[authorization],
            now_ms=1000,
        )
        with write_tx(c):
            c.execute(
                "UPDATE consumer_state SET last_run_id='keep', updated_at=1234 WHERE id=1"
            )
    finally:
        c.close()

    raw = sqlite3.connect(str(db_path))
    try:
        raw.row_factory = sqlite3.Row
        assert raw.execute("PRAGMA foreign_key_check").fetchall() == []
        quick = raw.execute("PRAGMA quick_check").fetchall()
        assert [r[0] for r in quick] != ["ok"]
        assert any("CHECK constraint failed" in str(r[0]) for r in quick)
        before = {
            "marker": raw.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0],
            "parent": dict(
                raw.execute(
                    "SELECT * FROM quality_identity_resolutions WHERE resolution_id=1"
                ).fetchone()
            ),
            "member": dict(
                raw.execute(
                    "SELECT * FROM quality_authorization_members WHERE batch_id='batch-1'"
                ).fetchone()
            ),
            "consumer": dict(
                raw.execute("SELECT * FROM consumer_state WHERE id=1").fetchone()
            ),
        }
    finally:
        raw.close()

    with pytest.raises(MigrationError, match="PRAGMA quick_check failed"):
        initialize_database(db_path=db_path, store_dir=store)

    raw = sqlite3.connect(str(db_path))
    try:
        raw.row_factory = sqlite3.Row
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == before["marker"] == "6"
        assert dict(
            raw.execute(
                "SELECT * FROM quality_identity_resolutions WHERE resolution_id=1"
            ).fetchone()
        ) == before["parent"]
        assert dict(
            raw.execute(
                "SELECT * FROM quality_authorization_members WHERE batch_id='batch-1'"
            ).fetchone()
        ) == before["member"]
        assert dict(
            raw.execute("SELECT * FROM consumer_state WHERE id=1").fetchone()
        ) == before["consumer"]
        assert raw.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        raw.close()

    clean_db, clean_store, _, _, _ = _populated_v6_db(tmp_path, "clean_check")
    c = conn(db_path=clean_db, store_dir=clean_store)
    try:
        assert c.execute("PRAGMA quick_check").fetchall()[0][0] == "ok"
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        c.close()
    first = initialize_database(db_path=clean_db, store_dir=clean_store)
    second = initialize_database(db_path=clean_db, store_dir=clean_store)
    assert all(action == "UNCHANGED" for action in first.actions.values())
    assert all(action == "UNCHANGED" for action in second.actions.values())
    c = conn(db_path=clean_db, store_dir=clean_store)
    try:
        assert c.execute("PRAGMA quick_check").fetchall()[0][0] == "ok"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-1'"
        ).fetchone()[0] == 1
    finally:
        c.close()
