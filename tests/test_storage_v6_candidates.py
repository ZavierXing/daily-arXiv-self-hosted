"""Schema v6 candidate-attempt storage, migration and helper tests."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

import test_storage_v6 as base
from quality.identity_storage import (
    IdentityStorageError,
    get_identity_candidate_attempt,
    record_identity_candidate_failure,
    record_identity_resolution,
)
from storage.db import write_tx
from storage.migrate import initialize_database

ARXIV_ID = base.ARXIV_ID
FP_A = "sha256:" + "a" * 64
FP_B = "sha256:" + "b" * 64


def _insert_attempt(
    c: sqlite3.Connection,
    *,
    provider: str = "openalex",
    arxiv_id: str = ARXIV_ID,
    version: int = 1,
    fingerprint: str = FP_A,
    attempts: int = 1,
    terminal: int = 0,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO quality_identity_candidate_attempts (
                   provider, arxiv_id, version,
                   metadata_observation_fingerprint, attempts,
                   last_fetch_token, last_outcome, last_error_class,
                   last_attempt_at, retry_at, terminal, updated_at
               ) VALUES (?, ?, ?, ?, ?, 1, 'malformed', 'malformed',
                         1000, NULL, ?, 1000)""",
            (provider, arxiv_id, version, fingerprint, attempts, terminal),
        )


def test_fresh_v6_candidate_attempt_constraints_and_cascade(tmp_path: Path) -> None:
    c, _, _ = base._fresh_v6(tmp_path, "candidate_fresh")
    try:
        base._assert_canonical_v6(c)
        base._seed_paper_version(c, ARXIV_ID, 1)
        _insert_attempt(c)
        _insert_attempt(c, fingerprint=FP_B)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_attempt(c)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_attempt(c, provider="other", fingerprint="sha256:" + "c" * 64)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_attempt(c, fingerprint="sha256:" + "d" * 64, attempts=-1)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_attempt(c, fingerprint="sha256:" + "e" * 64, terminal=2)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_attempt(c, fingerprint="sha256:" + "f" * 64, version=0)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_attempt(
                c, fingerprint="sha256:" + "1" * 64, arxiv_id="2605.99999"
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 2
        c.execute("DELETE FROM papers WHERE arxiv_id=?", (ARXIV_ID,))
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_v5_migration_and_v6_rebuild_include_candidate_attempts(
    tmp_path: Path,
) -> None:
    db_path, store = base._create_v5_fixture_db(tmp_path, "candidate_migrate")
    report = initialize_database(db_path=db_path, store_dir=store)
    assert report.actions["quality_identity_candidate_attempts"] == "CREATE"
    c = base.conn(db_path=db_path, store_dir=store)
    try:
        base._assert_canonical_v6(c)
        base._seed_paper_version(c, "2605.00001", 1)
        stored = record_identity_candidate_failure(
            c,
            "openalex",
            "2605.00001",
            1,
            FP_A,
            fetch_token=5,
            outcome="malformed",
            error_class="malformed",
            now_ms=1200,
            terminal=False,
            retry_at=1500,
        )
        assert stored.attempts == 1
        # Simulate a drifted pre-release v6 candidate table that must rebuild.
        c.execute("DROP TABLE quality_identity_candidate_attempts")
        c.execute(
            """CREATE TABLE quality_identity_candidate_attempts (
                   provider TEXT NOT NULL,
                   arxiv_id TEXT NOT NULL,
                   version INTEGER NOT NULL,
                   metadata_observation_fingerprint TEXT NOT NULL,
                   attempts INTEGER NOT NULL,
                   last_fetch_token INTEGER,
                   last_outcome TEXT,
                   last_error_class TEXT,
                   last_attempt_at INTEGER,
                   retry_at INTEGER,
                   terminal INTEGER NOT NULL,
                   updated_at INTEGER NOT NULL,
                   PRIMARY KEY (
                       provider, arxiv_id, version,
                       metadata_observation_fingerprint
                   )
               )"""
        )
        c.execute(
            """INSERT INTO quality_identity_candidate_attempts VALUES (
                   'openalex', '2605.00001', 1, ?, 2, 5, 'timeout', 'timeout',
                   1200, 1500, 0, 1200
               )""",
            (FP_A,),
        )
    finally:
        c.close()
    repaired = initialize_database(db_path=db_path, store_dir=store)
    assert repaired.actions["quality_identity_candidate_attempts"] == "REBUILD"
    c = base.conn(db_path=db_path, store_dir=store)
    try:
        base._assert_canonical_v6(c)
        row = c.execute(
            """SELECT attempts, last_fetch_token, last_outcome, retry_at,
                      terminal, updated_at
               FROM quality_identity_candidate_attempts
               WHERE arxiv_id='2605.00001' AND metadata_observation_fingerprint=?""",
            (FP_A,),
        ).fetchone()
        assert tuple(row) == (2, 5, "timeout", 1500, 0, 1200)
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO quality_identity_candidate_attempts VALUES (
                       'bad', '2605.00001', 1, ?, 1, 1, 'x', 'x', 1, NULL, 0, 1
                   )""",
                (FP_B,),
            )
    finally:
        c.close()
    again = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in again.actions.values())


def test_candidate_attempt_helpers_increment_replay_and_fresh_fingerprint(
    tmp_path: Path,
) -> None:
    c, _, _ = base._fresh_v6(tmp_path, "candidate_helpers")
    try:
        base._seed_paper_version(c, ARXIV_ID, 1)
        assert get_identity_candidate_attempt(c, "openalex", ARXIV_ID, 1, FP_A) is None
        first = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_A,
            fetch_token=7,
            outcome="malformed",
            error_class="malformed",
            now_ms=1000,
            terminal=False,
            retry_at=None,
        )
        assert first.attempts == 1
        assert first.last_fetch_token == 7
        assert first.terminal is False
        duplicate = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_A,
            fetch_token=7,
            outcome="malformed",
            error_class="malformed",
            now_ms=1100,
            terminal=True,
            retry_at=9999,
        )
        assert duplicate == first
        with pytest.raises(IdentityStorageError) as exc_info:
            record_identity_candidate_failure(
                c,
                "openalex",
                ARXIV_ID,
                1,
                FP_A,
                fetch_token=7,
                outcome="timeout",
                error_class="timeout",
                now_ms=1200,
                terminal=False,
                retry_at=None,
            )
        assert exc_info.value.code == "conflicting_candidate_attempt"
        second = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_A,
            fetch_token=8,
            outcome="malformed",
            error_class="malformed",
            now_ms=2000,
            terminal=True,
            retry_at=None,
        )
        assert second.attempts == 2
        assert second.terminal is True
        assert second.last_fetch_token == 8
        stale = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_A,
            fetch_token=7,
            outcome="malformed",
            error_class="malformed",
            now_ms=2100,
            terminal=False,
            retry_at=None,
        )
        assert stale.attempts == 2
        assert stale.terminal is True
        fresh = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_B,
            fetch_token=9,
            outcome="malformed",
            error_class="malformed",
            now_ms=2200,
            terminal=False,
            retry_at=None,
        )
        assert fresh.attempts == 1
        assert fresh.terminal is False
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 2
        with pytest.raises(IdentityStorageError):
            get_identity_candidate_attempt(c, "other", ARXIV_ID, 1, FP_A)
    finally:
        c.close()


def test_explicit_identical_evidence_fingerprint_resolution_is_idempotent(
    tmp_path: Path,
) -> None:
    eligibility, _ = base._eligible_fixture()
    c, _, _ = base._fresh_v6(tmp_path, "resolution_idempotent")
    try:
        base._seed_paper_version(c, ARXIV_ID, 1)
        evidence_fp = "sha256:" + "9" * 64
        first = record_identity_resolution(
            c,
            eligibility,
            observed_at=1000,
            evidence_fingerprint=evidence_fp,
        )
        assert record_identity_resolution(
            c,
            eligibility,
            observed_at=1000,
            evidence_fingerprint=evidence_fp,
        ) == first
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE evidence_fingerprint=?",
            (evidence_fp,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_initialize_preserves_unmanaged_triggers_and_repairs_managed_triggers(
    tmp_path: Path,
) -> None:
    c, db_path, store = base._fresh_v6(tmp_path, "custom_trigger_preserve")
    try:
        with write_tx(c):
            c.execute(
                "INSERT OR IGNORE INTO producer_state (category) VALUES ('cs.AI')"
            )
    finally:
        c.close()

    base._exec_sql(
        db_path,
        """
        CREATE TRIGGER abort_wm_cs_ai
        BEFORE UPDATE ON producer_state
        WHEN NEW.category = 'cs.AI'
        BEGIN
            SELECT RAISE(ABORT, 'injected tx trigger fault');
        END;
        """,
    )

    clean = initialize_database(db_path=db_path, store_dir=store)
    assert clean.actions["producer_state"] == "UNCHANGED"
    c = base.conn(db_path=db_path, store_dir=store)
    try:
        assert c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='trigger' "
            "AND name='abort_wm_cs_ai'"
        ).fetchone() is not None
        with pytest.raises(sqlite3.IntegrityError, match="injected tx trigger fault"):
            c.execute(
                "UPDATE producer_state SET last_run_at=1 WHERE category='cs.AI'"
            )
        base._assert_canonical_v6(c)
    finally:
        c.close()

    base._exec_sql(
        db_path,
        """
        DROP TRIGGER trg_q_identity_obs_immutable;
        CREATE TRIGGER trg_q_identity_obs_immutable
        BEFORE UPDATE ON marks BEGIN SELECT 1; END;
        CREATE TRIGGER extraneous_obs_trigger
        AFTER INSERT ON quality_identity_observations BEGIN SELECT 1; END;
        """,
    )
    c = base.conn(db_path=db_path, store_dir=store)
    ref = base._build_reference_db()
    try:
        errors = base._validate_target_schema(c, ref)
        assert any("quality_identity_observations: trigger mismatch" in e for e in errors)
        assert any("marks: trigger mismatch" in e for e in errors)
        assert not any("producer_state: trigger mismatch" in e for e in errors)
    finally:
        ref.close()
        c.close()

    repair = initialize_database(db_path=db_path, store_dir=store)
    assert repair.actions["quality_identity_observations"] == "ALTER"
    assert repair.actions["marks"] == "ALTER"
    assert repair.actions["producer_state"] == "UNCHANGED"
    c = base.conn(db_path=db_path, store_dir=store)
    try:
        base._assert_canonical_v6(c)
        owners = {
            row["tbl_name"]
            for row in c.execute(
                "SELECT tbl_name FROM sqlite_master WHERE type='trigger' "
                "AND name='trg_q_identity_obs_immutable'"
            ).fetchall()
        }
        assert owners == {"quality_identity_observations"}
        assert c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='trigger' "
            "AND name='extraneous_obs_trigger'"
        ).fetchone() is None
        assert c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='trigger' "
            "AND name='abort_wm_cs_ai'"
        ).fetchone() is not None
        with pytest.raises(sqlite3.IntegrityError, match="injected tx trigger fault"):
            c.execute(
                "UPDATE producer_state SET last_run_at=1 WHERE category='cs.AI'"
            )
    finally:
        c.close()
    rerun = initialize_database(db_path=db_path, store_dir=store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())
