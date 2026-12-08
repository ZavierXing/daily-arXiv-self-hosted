"""Tests for SQLite capability checks, connection PRAGMAs, lock ordering, and transactional migration."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import subprocess
import sys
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
    verify_store_permissions,
)


def test_sqlite_capabilities_and_conn_pragmas(isolated_env: dict[str, Path]) -> None:
    assert_sqlite_capabilities()
    db_path = isolated_env["db_path"]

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

        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO analysis_jobs
                   (arxiv_id, version, analysis_profile, status, created_at)
                   VALUES ('2401.00001', 1, 'prof', 'BOGUS_STATUS', 1000)"""
            )

        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO llm_attempts
                   (batch_id, source, arxiv_id, version, analysis_profile, started_at)
                   VALUES (NULL, 'consumer', '2401.00001', 1, 'prof', 1000)"""
            )
    finally:
        c.close()


def test_private_store_permissions_under_umask_022(isolated_env: dict[str, Path]) -> None:
    store_dir = isolated_env["root"] / "private_var"
    db_path = store_dir / "store.sqlite3"
    old_umask = os.umask(0o022)
    try:
        initialize_database(db_path=db_path, store_dir=store_dir)
    finally:
        os.umask(old_umask)

    assert stat.S_IMODE(store_dir.stat().st_mode) == 0o700
    assert stat.S_IMODE(db_path.stat().st_mode) == 0o600
    for suffix in ("-wal", "-shm"):
        p = Path(f"{db_path}{suffix}")
        if p.exists():
            assert stat.S_IMODE(p.stat().st_mode) == 0o600
    verify_store_permissions(store_dir=store_dir, db_path=db_path)

    # Verify exact modes: 0500 / 0400 must be rejected, and active WAL sidecars checked
    os.chmod(db_path, 0o400)
    with pytest.raises(MigrationError, match="expected exact 0o600"):
        verify_store_permissions(store_dir=store_dir, db_path=db_path)

    os.chmod(db_path, 0o600)
    os.chmod(store_dir, 0o500)
    with pytest.raises(MigrationError, match="expected exact 0o700"):
        verify_store_permissions(store_dir=store_dir, db_path=db_path)

    os.chmod(store_dir, 0o700)
    c_wal = conn(db_path=db_path, store_dir=store_dir)
    try:
        c_wal.execute("BEGIN IMMEDIATE")
        c_wal.execute("INSERT INTO publisher_dirty_dates VALUES ('2026-09-01', 1)")
        c_wal.execute("COMMIT")
        verify_store_permissions(store_dir=store_dir, db_path=db_path)
    finally:
        c_wal.close()

    # Separate --db-path inside 0750 dir must NOT alter the 0750 dir mode, and locks stay in store_dir
    ext_dir = isolated_env["root"] / "ext_0750"
    ext_dir.mkdir(mode=0o750)
    os.chmod(ext_dir, 0o750)
    ext_db = ext_dir / "external.sqlite3"
    ext_store = isolated_env["root"] / "designated_store"
    initialize_database(db_path=ext_db, store_dir=ext_store)
    assert stat.S_IMODE(ext_dir.stat().st_mode) == 0o750
    assert stat.S_IMODE(ext_store.stat().st_mode) == 0o700
    assert stat.S_IMODE(ext_db.stat().st_mode) == 0o600
    assert (ext_store / "schema_migration.lock").exists()
    assert not (ext_dir / "schema_migration.lock").exists()

    # Restrictive umask 0777: nested two-component store & nested explicit DB paths succeed twice + WAL ops
    assert os.getuid() != 0
    nest_root = isolated_env["root"] / "nest_0750"
    nest_root.mkdir(mode=0o750)
    os.chmod(nest_root, 0o750)
    ext_db_root = isolated_env["root"] / "ext_db_0750"
    ext_db_root.mkdir(mode=0o750)
    os.chmod(ext_db_root, 0o750)

    nested_store = nest_root / "new" / "nested"
    nested_db = ext_db_root / "deep" / "sub" / "custom.sqlite3"
    old_umask = os.umask(0o777)
    try:
        initialize_database(db_path=nested_db, store_dir=nested_store)
        assert stat.S_IMODE((nested_store / "schema_migration.lock").stat().st_mode) == 0o600
        initialize_database(db_path=nested_db, store_dir=nested_store)
        with file_lock("publish", store_dir=nested_store):
            c_nest = conn(db_path=nested_db, store_dir=nested_store)
            try:
                c_nest.execute("BEGIN IMMEDIATE")
                c_nest.execute("INSERT INTO publisher_dirty_dates VALUES ('2026-09-02', 2)")
                c_nest.execute("COMMIT")
            finally:
                c_nest.close()
    finally:
        os.umask(old_umask)

    assert stat.S_IMODE(nest_root.stat().st_mode) == 0o750
    assert stat.S_IMODE(ext_db_root.stat().st_mode) == 0o750
    assert stat.S_IMODE((nest_root / "new").stat().st_mode) == 0o700
    assert stat.S_IMODE(nested_store.stat().st_mode) == 0o700
    assert stat.S_IMODE(nested_db.stat().st_mode) == 0o600
    assert stat.S_IMODE((nested_store / "publish.lock").stat().st_mode) == 0o600
    assert not (nested_db.parent / "schema_migration.lock").exists()
    assert not (nested_db.parent / "publish.lock").exists()
    verify_store_permissions(store_dir=nested_store, db_path=nested_db)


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


def test_tagged_baseline_022dc34_shadow_migration(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """Create a real DB using the exact tagged 022dc34 store.py code, back it up, and migrate."""
    baseline_store_src = subprocess.check_output(
        ["git", "show", "refactor-baseline-022dc34:deploy/api/store.py"],
        text=True,
    )
    baseline_mod_path = tmp_path / "baseline_store.py"
    baseline_mod_path.write_text(baseline_store_src, encoding="utf-8")

    baseline_dir = tmp_path / "baseline_var"
    baseline_dir.mkdir(parents=True, exist_ok=True)
    subprocess.check_call(
        [
            sys.executable,
            "-c",
            (
                "import importlib.util, os; "
                f"os.environ['ARXIV_STORE_DIR'] = {str(baseline_dir)!r}; "
                f"spec = importlib.util.spec_from_file_location('bstore', {str(baseline_mod_path)!r}); "
                "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); "
                "m.mark_put('alice', '2401.00001v1', {'title':'Old','date':'2026-09-01','categories':['cs.LG']}); "
                "m.mark_put('alice', '2401.00001v2', {'title':'New','date':'2026-09-01','categories':['cs.LG']}); "
                "m.review_put('alice', '2401.00001v1', 'normal', 'en', "
                "{'venue':'ICML','model':'opus','title':'Old','elapsed':5.0,"
                "'sections':{'summary':'s','rating':7,'recommend':'接收','confidence':4}}); "
                "m.review_put('alice', '2401.00001v2', 'normal', 'en', "
                "{'venue':'NeurIPS','model':'opus','title':'New','elapsed':8.0,"
                "'sections':{'summary':'s2','rating':9,'recommend':'accept','confidence':5}})"
            ),
        ]
    )

    shadow_db = isolated_env["db_path"]
    src_conn = sqlite3.connect(str(baseline_dir / "store.sqlite3"))
    dst_conn = sqlite3.connect(str(shadow_db))
    with dst_conn:
        src_conn.backup(dst_conn)
    src_conn.close()
    dst_conn.close()

    rep = initialize_database(db_path=shadow_db)
    assert rep.marks_merged == 1
    assert rep.reviews_merged == 1

    fresh_db = tmp_path / "fresh" / "store.sqlite3"
    initialize_database(db_path=fresh_db, store_dir=fresh_db.parent)

    c = conn(db_path=shadow_db)
    fresh = conn(db_path=fresh_db)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert _validate_target_schema(c, fresh) == []
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []
        m = c.execute("SELECT * FROM marks WHERE user='alice'").fetchone()
        assert m["id"] == "2401.00001"
        r = c.execute("SELECT * FROM reviews WHERE user='alice'").fetchone()
        assert r["id"] == "2401.00001"
        assert r["lang"] == "en"
        assert r["recommend"] == "accept"
    finally:
        ref.close()
        fresh.close()
        c.close()


def test_older_handwritten_schema_migration(isolated_env: dict[str, Path]) -> None:
    db_path = isolated_env["db_path"]
    raw = sqlite3.connect(str(db_path))
    raw.executescript(
        """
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
        assert mark["marked_at"] == 1000
        rev = c.execute("SELECT * FROM reviews WHERE user='alice'").fetchone()
        assert rev["id"] == "2401.00001"
        assert rev["lang"] == "zh-CN"
        assert rev["created_at"] == 2000
        assert rev["recommend"] == "accept"
        assert json.loads(rev["sections"])["recommend"] == "accept"
    finally:
        ref.close()
        c.close()


def test_partial_queue_migration_preserves_ids_inflight_and_sequences(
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
        INSERT INTO llm_attempts (id, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (550, 100, '2401.00002', 1, 'old_prof', 6002);
        DELETE FROM llm_attempts WHERE id = 550;

        CREATE TABLE consumer_state (
            id INTEGER PRIMARY KEY,
            last_run_started_at INTEGER
        );
        INSERT INTO consumer_state (id, last_run_started_at) VALUES (1, 1000);

        CREATE TABLE review_inflight (
            user TEXT NOT NULL,
            arxiv_id TEXT NOT NULL,
            mode TEXT NOT NULL,
            lang TEXT NOT NULL,
            started_at INTEGER NOT NULL,
            expires_at INTEGER NOT NULL,
            PRIMARY KEY (user, arxiv_id, mode, lang)
        );
        INSERT INTO review_inflight VALUES ('alice', '2401.00002v1', 'deep', 'en', 1000, 9000);
        INSERT INTO review_inflight VALUES ('alice', '2401.00002v2', 'deep', 'en', 1002, 9002);
        INSERT INTO review_inflight VALUES ('bob', '2401.00003', 'quick', 'zh-CN', 1001, 9001);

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
    assert rep.actions["consumer_state"] == "REBUILD"
    assert rep.actions["review_inflight"] == "REBUILD"

    c = conn(db_path=db_path)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute("PRAGMA foreign_key_list(marks)").fetchall() == []

        inflight = c.execute("SELECT * FROM review_inflight ORDER BY user, arxiv_id").fetchall()
        assert len(inflight) == 3
        assert [r["arxiv_id"] for r in inflight] == ["2401.00002v1", "2401.00002v2", "2401.00003"]
        req_ids = [r["request_id"] for r in inflight]
        assert all(req_ids) and len(set(req_ids)) == 3
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(
                """INSERT INTO review_inflight
                   (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('carol', '2401.00009', 'deep', 'en', ?, 1000, 9000)""",
                (inflight[0]["request_id"],),
            )

        job_seq = c.execute("SELECT seq FROM sqlite_sequence WHERE name='analysis_jobs'").fetchone()["seq"]
        att_seq = c.execute("SELECT seq FROM sqlite_sequence WHERE name='llm_attempts'").fetchone()["seq"]
        assert job_seq >= 120
        assert att_seq >= 550

        cur_j = c.execute(
            """INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at)
               VALUES ('2401.00002', 2, 'new_prof', 'DEFERRED_QUOTA', 7000) RETURNING job_id"""
        ).fetchone()
        assert cur_j["job_id"] >= 121

        cur_a = c.execute(
            """INSERT INTO llm_attempts (batch_id, source, arxiv_id, version, analysis_profile, started_at)
               VALUES ('b-next', 'consumer', '2401.00002', 2, 'new_prof', 7001) RETURNING attempt_id"""
        ).fetchone()
        assert cur_a["attempt_id"] >= 551

        att = c.execute("SELECT * FROM llm_attempts WHERE attempt_id=500").fetchone()
        assert att["job_id"] == 100
        assert att["source"] == "consumer"
        assert att["batch_id"] == "legacy-500"
    finally:
        ref.close()
        c.close()


def test_drifted_and_displaced_indexes_detected_and_repaired(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    # 1. Partial predicate drift + displaced index (idx_papers_date moved onto marks)
    raw = sqlite3.connect(str(db_path))
    raw.execute("DROP INDEX idx_papers_date")
    raw.execute("CREATE INDEX idx_papers_date ON marks(date)")
    raw.execute("DROP INDEX idx_marks_user_time")
    raw.execute("CREATE INDEX idx_marks_user_time ON marks(user, marked_at ASC)")
    raw.commit()
    raw.close()

    rep = initialize_database(db_path=db_path)
    assert rep.actions["papers"] == "ALTER"
    assert rep.actions["marks"] == "ALTER"

    c = conn(db_path=db_path)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
    finally:
        ref.close()
        c.close()

    # 2. Isolated wrong-column and predicate ALTER on papers
    raw = sqlite3.connect(str(db_path))
    raw.execute("DROP INDEX idx_papers_date")
    raw.execute("CREATE INDEX idx_papers_date ON papers(arxiv_id)")
    raw.commit()
    raw.close()

    rep2 = initialize_database(db_path=db_path)
    assert rep2.actions["papers"] == "ALTER"

    # 3. Isolated sort-order ALTER on marks
    raw = sqlite3.connect(str(db_path))
    raw.execute("DROP INDEX idx_marks_user_time")
    raw.execute("CREATE INDEX idx_marks_user_time ON marks(user, marked_at ASC)")
    raw.commit()
    raw.close()

    rep3 = initialize_database(db_path=db_path)
    assert rep3.actions["marks"] == "ALTER"

    # 4. Case-variant displaced index (IDX_PAPERS_DATE) on an unrelated extra table
    raw = sqlite3.connect(str(db_path))
    raw.execute("DROP INDEX idx_papers_date")
    raw.execute("CREATE TABLE extra_tbl (d TEXT)")
    raw.execute("CREATE INDEX IDX_PAPERS_DATE ON extra_tbl(d)")
    raw.commit()
    raw.close()

    rep4 = initialize_database(db_path=db_path)
    assert rep4.actions["papers"] == "ALTER"

    c = conn(db_path=db_path)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        extra_idx = c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND lower(name)='idx_papers_date' AND tbl_name='extra_tbl'"
        ).fetchone()
        assert extra_idx is None
    finally:
        ref.close()
        c.close()


def test_migration_rollback_on_real_fk_violation_and_restores_fk(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    initialize_database(db_path=db_path)

    raw = sqlite3.connect(str(db_path))
    raw.execute("PRAGMA foreign_keys=OFF")
    raw.execute("UPDATE schema_meta SET value='0' WHERE key='target_schema_version'")
    raw.execute(
        """INSERT INTO paper_versions
           (arxiv_id, version, title, summary, authors_json, content_hash,
            content_source, arxiv_published_at, arxiv_updated_at, first_seen_at)
           VALUES ('9999.99999', 1, 'Orphan', 'S', '[]', 'h', 'arxiv_api', 1, 1, 1)"""
    )
    raw.execute("DROP INDEX idx_papers_date")
    raw.commit()
    raw.close()

    # Spy on the exact migration connection before it closes to verify PRAGMA foreign_keys=ON in finally
    import storage.migrate as mig_mod

    observed_fk_before_close: list[int] = []
    real_connect = sqlite3.connect

    class _TrackingConnProxy:
        def __init__(self, inner: sqlite3.Connection) -> None:
            object.__setattr__(self, "_inner", inner)

        def __getattr__(self, item: str):
            return getattr(self._inner, item)

        def __setattr__(self, name: str, value) -> None:
            if name == "_inner":
                object.__setattr__(self, name, value)
            else:
                setattr(self._inner, name, value)

        def close(self) -> None:
            observed_fk_before_close.append(
                int(self._inner.execute("PRAGMA foreign_keys").fetchone()[0])
            )
            self._inner.close()

    def _wrapped_connect(database, *args, **kwargs):
        c_real = real_connect(database, *args, **kwargs)
        if str(database) == str(db_path):
            return _TrackingConnProxy(c_real)
        return c_real

    monkeypatch.setattr(mig_mod.sqlite3, "connect", _wrapped_connect)

    with pytest.raises(MigrationError, match="foreign_key_check failed"):
        initialize_database(db_path=db_path)

    assert observed_fk_before_close == [1]

    check = sqlite3.connect(str(db_path))
    try:
        ver = check.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0]
        assert ver == "0"
        idx = check.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_papers_date'"
        ).fetchone()
        assert idx is None
        with pytest.raises(DatabaseNotInitializedError):
            conn(db_path=db_path)
    finally:
        check.close()


def test_migration_rejects_null_duplicate_and_conflicting_attempt_ids(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    # 1. Disagreeing id vs attempt_id
    db_path = isolated_env["db_path"]
    raw = sqlite3.connect(str(db_path))
    raw.executescript(
        """
        CREATE TABLE llm_attempts (
            id INTEGER, attempt_id INTEGER, batch_id TEXT, source TEXT, job_id INTEGER,
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL, analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, attempt_id, batch_id, source, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (10, 11, 'b1', 'consumer', NULL, '2401.00001', 1, 'p', 1000);
        """
    )
    raw.close()
    with pytest.raises(MigrationError, match=r"id=10, attempt_id=11"):
        initialize_database(db_path=db_path)

    # 2. (1, NULL), (NULL, NULL), (10, NULL) must reject instead of inventing id=2
    db_null = tmp_path / "null_att" / "store.sqlite3"
    db_null.parent.mkdir(parents=True)
    raw2 = sqlite3.connect(str(db_null))
    raw2.executescript(
        """
        CREATE TABLE llm_attempts (
            id INTEGER, attempt_id INTEGER, batch_id TEXT, source TEXT, job_id INTEGER,
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL, analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts VALUES (1, NULL, 'b1', 'consumer', NULL, '2401.00001', 1, 'p', 1000);
        INSERT INTO llm_attempts VALUES (NULL, NULL, 'b2', 'consumer', NULL, '2401.00002', 1, 'p', 1001);
        INSERT INTO llm_attempts VALUES (10, NULL, 'b3', 'consumer', NULL, '2401.00003', 1, 'p', 1002);
        """
    )
    raw2.close()
    with pytest.raises(MigrationError, match=r"rowid=2.*id=None, attempt_id=None"):
        initialize_database(db_path=db_null, store_dir=db_null.parent)

    # 3. Duplicate mapped identity (4, NULL) and (NULL, 4) must identify both source rows
    db_dup = tmp_path / "dup_att" / "store.sqlite3"
    db_dup.parent.mkdir(parents=True)
    raw3 = sqlite3.connect(str(db_dup))
    raw3.executescript(
        """
        CREATE TABLE llm_attempts (
            id INTEGER, attempt_id INTEGER, batch_id TEXT, source TEXT, job_id INTEGER,
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL, analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts VALUES (4, NULL, 'b1', 'consumer', NULL, '2401.00001', 1, 'p', 1000);
        INSERT INTO llm_attempts VALUES (NULL, 4, 'b2', 'consumer', NULL, '2401.00002', 1, 'p', 1001);
        """
    )
    raw3.close()
    with pytest.raises(MigrationError, match=r"rowid=2, mapped=4, conflicts_with_rowid=1"):
        initialize_database(db_path=db_dup, store_dir=db_dup.parent)

    # 4. Target-shaped analysis_jobs with nullable job_id (1, NULL, 10) must reject & preserve state
    db_null_job = tmp_path / "null_job" / "store.sqlite3"
    db_null_job.parent.mkdir(parents=True)
    raw4 = sqlite3.connect(str(db_null_job))
    raw4.executescript(
        """
        CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO schema_meta VALUES ('target_schema_version', '0');
        CREATE TABLE analysis_jobs (
            job_id INTEGER,
            arxiv_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL,
            status TEXT NOT NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 3,
            run_id TEXT,
            last_attempt_run_id TEXT,
            worker_id TEXT,
            lease_until INTEGER,
            lease_token INTEGER NOT NULL DEFAULT 0,
            next_retry_at INTEGER,
            last_error TEXT,
            error_class TEXT,
            created_at INTEGER NOT NULL,
            started_at INTEGER,
            completed_at INTEGER,
            UNIQUE (arxiv_id, version, analysis_profile)
        );
        INSERT INTO analysis_jobs (job_id, arxiv_id, version, analysis_profile, status, created_at)
        VALUES (1, '2401.00001', 1, 'p1', 'PENDING', 1000);
        INSERT INTO analysis_jobs (job_id, arxiv_id, version, analysis_profile, status, created_at)
        VALUES (NULL, '2401.00002', 1, 'p2', 'PENDING', 1001);
        INSERT INTO analysis_jobs (job_id, arxiv_id, version, analysis_profile, status, created_at)
        VALUES (10, '2401.00003', 1, 'p3', 'PENDING', 1002);
        """
    )
    raw4.close()
    with pytest.raises(MigrationError, match=r"analysis_jobs has null or non-integer job_id.*rowid=2"):
        initialize_database(db_path=db_null_job, store_dir=db_null_job.parent)

    chk4 = sqlite3.connect(str(db_null_job))
    try:
        rows_after = chk4.execute("SELECT job_id, arxiv_id FROM analysis_jobs ORDER BY rowid").fetchall()
        assert rows_after == [(1, "2401.00001"), (None, "2401.00002"), (10, "2401.00003")]
        assert chk4.execute("SELECT value FROM schema_meta WHERE key='target_schema_version'").fetchone()[0] == "0"
    finally:
        chk4.close()

    # 5. Text job_id in llm_attempts vs int target column affinity must fail exact association check & rollback
    db_type_job = tmp_path / "type_job" / "store.sqlite3"
    db_type_job.parent.mkdir(parents=True)
    raw5 = sqlite3.connect(str(db_type_job))
    raw5.executescript(
        """
        CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO schema_meta VALUES ('target_schema_version', '0');
        CREATE TABLE llm_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id,
            arxiv_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL,
            started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (1, '100', '2401.00001', 1, 'p1', 1000);
        """
    )
    raw5.close()
    with pytest.raises(MigrationError, match=r"rowid=1.*attempt_id=1.*expected=\(<class 'str'>, '100'\).*actual=\(<class 'int'>, 100\)"):
        initialize_database(db_path=db_type_job, store_dir=db_type_job.parent)
    chk5 = sqlite3.connect(str(db_type_job))
    try:
        row5 = chk5.execute("SELECT id, job_id FROM llm_attempts").fetchone()
        assert row5 == (1, "100") and type(row5[1]) is str
        assert chk5.execute("SELECT value FROM schema_meta WHERE key='target_schema_version'").fetchone()[0] == "0"
    finally:
        chk5.close()

    # 6. Duplicate job_id values must reject with source rowids and preserve rows
    db_dup_job = tmp_path / "dup_job" / "store.sqlite3"
    db_dup_job.parent.mkdir(parents=True)
    raw6 = sqlite3.connect(str(db_dup_job))
    raw6.executescript(
        """
        CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO schema_meta VALUES ('target_schema_version', '0');
        CREATE TABLE analysis_jobs (
            job_id INTEGER, arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL
        );
        INSERT INTO analysis_jobs VALUES (7, '2401.00001', 1, 'p1', 'PENDING', 1000);
        INSERT INTO analysis_jobs VALUES (7, '2401.00002', 1, 'p2', 'PENDING', 1001);
        """
    )
    raw6.close()
    with pytest.raises(MigrationError, match=r"rowid=2, job_id=7, conflicts_with_rowid=1"):
        initialize_database(db_path=db_dup_job, store_dir=db_dup_job.parent)

    # 7. Empty analysis_jobs without job_id column AND llm_attempts without job_id column both migrate cleanly
    db_part_opt = tmp_path / "partial_opt" / "store.sqlite3"
    db_part_opt.parent.mkdir(parents=True)
    raw7 = sqlite3.connect(str(db_part_opt))
    raw7.executescript(
        """
        CREATE TABLE analysis_jobs (
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL
        );
        CREATE TABLE llm_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, arxiv_id, version, analysis_profile, started_at)
        VALUES (42, '2401.00009', 1, 'p1', 1000);
        """
    )
    raw7.close()
    initialize_database(db_path=db_part_opt, store_dir=db_part_opt.parent)
    c7 = conn(db_path=db_part_opt, store_dir=db_part_opt.parent)
    try:
        att7 = c7.execute("SELECT attempt_id, job_id, source FROM llm_attempts").fetchone()
        assert (att7["attempt_id"], att7["job_id"], att7["source"]) == (42, None, "api_review")
        assert c7.execute("SELECT seq FROM sqlite_sequence WHERE name='llm_attempts'").fetchone()[0] >= 42
    finally:
        c7.close()

    # 8. Empty ID-less analysis_jobs + legacy llm_attempts(id, job_id=99) counts 1 orphan & preserves (42, 99)
    db_emp_job_att = tmp_path / "emp_job_with_att" / "store.sqlite3"
    db_emp_job_att.parent.mkdir(parents=True)
    raw8 = sqlite3.connect(str(db_emp_job_att))
    raw8.executescript(
        """
        CREATE TABLE analysis_jobs (
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL
        );
        CREATE TABLE llm_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER,
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (42, 99, '2401.00009', 1, 'p1', 1000);
        """
    )
    raw8.close()
    rep8 = initialize_database(db_path=db_emp_job_att, store_dir=db_emp_job_att.parent)
    assert rep8.orphan_job_attempts_before == 1
    assert rep8.orphan_job_attempts_after == 1
    c8 = conn(db_path=db_emp_job_att, store_dir=db_emp_job_att.parent)
    try:
        att8 = c8.execute("SELECT attempt_id, job_id, source FROM llm_attempts").fetchone()
        assert (att8["attempt_id"], att8["job_id"], att8["source"]) == (42, 99, "consumer")
        assert c8.execute("SELECT seq FROM sqlite_sequence WHERE name='llm_attempts'").fetchone()[0] >= 42
    finally:
        c8.close()

    # 9. Populated ID-less analysis_jobs + linked attempt rejects with source rowid and preserves rows
    db_pop_idless = tmp_path / "pop_idless" / "store.sqlite3"
    db_pop_idless.parent.mkdir(parents=True)
    raw9 = sqlite3.connect(str(db_pop_idless))
    raw9.executescript(
        """
        CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO schema_meta VALUES ('target_schema_version', '0');
        CREATE TABLE analysis_jobs (
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL
        );
        INSERT INTO analysis_jobs VALUES ('2401.00001', 1, 'p1', 'PENDING', 1000);
        CREATE TABLE llm_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER,
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts (id, job_id, arxiv_id, version, analysis_profile, started_at)
        VALUES (42, 99, '2401.00009', 1, 'p1', 1000);
        """
    )
    raw9.close()
    with pytest.raises(MigrationError, match=r"analysis_jobs has null or non-integer job_id.*rowid=1"):
        initialize_database(db_path=db_pop_idless, store_dir=db_pop_idless.parent)
    chk9 = sqlite3.connect(str(db_pop_idless))
    try:
        assert chk9.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 1
        assert chk9.execute("SELECT id, job_id FROM llm_attempts").fetchall() == [(42, 99)]
        assert chk9.execute("SELECT value FROM schema_meta WHERE key='target_schema_version'").fetchone()[0] == "0"
    finally:
        chk9.close()

    # 10. Empty llm_attempts without id/attempt_id rebuilds cleanly; populated rejects
    db_emp_att = tmp_path / "emp_att_noid" / "store.sqlite3"
    db_emp_att.parent.mkdir(parents=True)
    raw10 = sqlite3.connect(str(db_emp_att))
    raw10.executescript(
        """
        CREATE TABLE llm_attempts (
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        """
    )
    raw10.close()
    initialize_database(db_path=db_emp_att, store_dir=db_emp_att.parent)
    c10 = conn(db_path=db_emp_att, store_dir=db_emp_att.parent)
    try:
        assert c10.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
    finally:
        c10.close()

    db_pop_att = tmp_path / "pop_att_noid" / "store.sqlite3"
    db_pop_att.parent.mkdir(parents=True)
    raw11 = sqlite3.connect(str(db_pop_att))
    raw11.executescript(
        """
        CREATE TABLE llm_attempts (
            arxiv_id TEXT NOT NULL, version INTEGER NOT NULL,
            analysis_profile TEXT NOT NULL, started_at INTEGER NOT NULL
        );
        INSERT INTO llm_attempts VALUES ('2401.00010', 1, 'p1', 1000);
        """
    )
    raw11.close()
    with pytest.raises(MigrationError, match="neither id nor attempt_id"):
        initialize_database(db_path=db_pop_att, store_dir=db_pop_att.parent)


def test_migration_staging_name_collision_rolls_back_and_concurrent_lock_race(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading
    import storage.locks as locks_mod

    # 1. Existing marks__new collision must abort without dropping marks__new or committing prior repairs
    db_col = tmp_path / "collision" / "store.sqlite3"
    initialize_database(db_path=db_col, store_dir=db_col.parent)
    c = conn(db_path=db_col, store_dir=db_col.parent)
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute(
            "INSERT INTO marks VALUES ('alice', '2401.00001v1', 'Title', NULL, NULL, NULL, NULL, NULL, 100)"
        )
        c.execute("COMMIT")
    finally:
        c.close()

    raw = sqlite3.connect(str(db_col))
    raw.executescript(
        """
        DROP INDEX idx_papers_date;
        UPDATE schema_meta SET value='0' WHERE key='target_schema_version';
        CREATE TABLE marks__new (note TEXT NOT NULL);
        INSERT INTO marks__new VALUES ('preserve-me');
        """
    )
    raw.close()

    with pytest.raises(MigrationError, match="marks__new"):
        initialize_database(db_path=db_col, store_dir=db_col.parent)

    chk = sqlite3.connect(str(db_col))
    try:
        assert chk.execute("SELECT note FROM marks__new").fetchall() == [("preserve-me",)]
        assert chk.execute("SELECT id FROM marks").fetchall() == [("2401.00001v1",)]
        assert (
            chk.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_papers_date'").fetchone()
            is None
        )
        assert chk.execute("SELECT value FROM schema_meta WHERE key='target_schema_version'").fetchone()[0] == "0"
    finally:
        chk.close()

    raw2 = sqlite3.connect(str(db_col))
    raw2.execute("DROP TABLE marks__new")
    raw2.close()
    rep = initialize_database(db_path=db_col, store_dir=db_col.parent)
    assert rep.actions["marks"] == "REBUILD"

    # 2. Concurrent first startup under umask 0777 pausing before fchmod reaches shared flock inode
    assert os.getuid() != 0
    race_store = tmp_path / "race_umask" / "new" / "store"
    race_db = race_store / "store.sqlite3"
    real_fchmod = locks_mod.os.fchmod
    caller2_err: list[BaseException] = []
    caller2_done = threading.Event()
    triggered = False

    def _pause_before_first_fchmod(fd: int, mode: int) -> None:
        nonlocal triggered
        if not triggered:
            triggered = True

            def _run_second() -> None:
                try:
                    initialize_database(db_path=race_db, store_dir=race_store)
                except BaseException as exc:  # pragma: no cover
                    caller2_err.append(exc)
                finally:
                    caller2_done.set()

            t = threading.Thread(target=_run_second)
            t.start()
            caller2_done.wait(timeout=10)
            t.join(timeout=10)
        real_fchmod(fd, mode)

    monkeypatch.setattr(locks_mod.os, "fchmod", _pause_before_first_fchmod)
    old_umask = os.umask(0o777)
    try:
        initialize_database(db_path=race_db, store_dir=race_store)
    finally:
        os.umask(old_umask)
        monkeypatch.undo()

    assert caller2_err == []
    assert triggered
    lock_file = race_store / "schema_migration.lock"
    assert lock_file.exists()
    assert stat.S_IMODE(lock_file.stat().st_mode) == 0o600
    assert [p.name for p in race_store.glob("*.tmp")] == []
    verify_store_permissions(store_dir=race_store, db_path=race_db)

    # 3. Concurrent nested directory race under umask 0777 pausing before intermediate dir chmod
    dir_root = tmp_path / "dir_race_0750"
    dir_root.mkdir(mode=0o750)
    os.chmod(dir_root, 0o750)
    ext_root = tmp_path / "ext_race_0750"
    ext_root.mkdir(mode=0o750)
    os.chmod(ext_root, 0o750)
    nest_store_r = dir_root / "new" / "nested"
    nest_db_r = ext_root / "deep" / "nested" / "store.sqlite3"

    real_chmod = locks_mod.os.chmod
    dir_caller2_err: list[BaseException] = []
    dir_caller2_done = threading.Event()
    dir_paused = False

    def _pause_before_temp_dir_chmod(path, mode):
        nonlocal dir_paused
        base = os.path.basename(os.fspath(path))
        if not dir_paused and base.startswith(".dir.new."):
            dir_paused = True

            def _run_second_dir() -> None:
                try:
                    initialize_database(db_path=nest_db_r, store_dir=nest_store_r)
                except BaseException as exc:  # pragma: no cover
                    dir_caller2_err.append(exc)
                finally:
                    dir_caller2_done.set()

            t = threading.Thread(target=_run_second_dir)
            t.start()
            dir_caller2_done.wait(timeout=10)
            t.join(timeout=10)
        real_chmod(path, mode)

    monkeypatch.setattr(locks_mod.os, "chmod", _pause_before_temp_dir_chmod)
    old_umask = os.umask(0o777)
    try:
        initialize_database(db_path=nest_db_r, store_dir=nest_store_r)
    finally:
        os.umask(old_umask)
        monkeypatch.undo()

    assert dir_caller2_err == [] and dir_paused
    assert stat.S_IMODE(dir_root.stat().st_mode) == 0o750
    assert stat.S_IMODE(ext_root.stat().st_mode) == 0o750
    assert stat.S_IMODE((dir_root / "new").stat().st_mode) == 0o700
    assert stat.S_IMODE((nest_store_r / "schema_migration.lock").stat().st_mode) == 0o600
    assert not list(dir_root.glob(".dir.*"))
    verify_store_permissions(store_dir=nest_store_r, db_path=nest_db_r)

    # 4. Temporary lock unlink PermissionError after os.link must close the opened fd cleanly
    unlink_store = tmp_path / "unlink_perm"
    unlink_store.mkdir(mode=0o700)
    opened_fds: list[int] = []
    closed_fds: list[int] = []
    real_open = locks_mod.os.open
    real_close = locks_mod.os.close
    real_unlink = Path.unlink

    def _track_open(path, flags, mode=0o777):
        fd = real_open(path, flags, mode)
        opened_fds.append(fd)
        return fd

    def _track_close(fd):
        closed_fds.append(fd)
        real_close(fd)

    def _fail_tmp_unlink(self, *args, **kwargs):
        if ".tmp" in self.name:
            raise PermissionError("simulated unlink failure")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(locks_mod.os, "open", _track_open)
    monkeypatch.setattr(locks_mod.os, "close", _track_close)
    monkeypatch.setattr(Path, "unlink", _fail_tmp_unlink)
    with pytest.raises(PermissionError, match="simulated unlink failure"):
        locks_mod._open_private_lock_file(unlink_store / "schema_migration.lock")
    monkeypatch.undo()
    assert len(opened_fds) == 1 and closed_fds == opened_fds

    # 5. executescript() on connection, cursor(), and execute() cursor must raise & roll back with FK=1
    import storage.migrate as mig_mod

    db_script = tmp_path / "script_guard" / "store.sqlite3"
    initialize_database(db_path=db_script, store_dir=db_script.parent)
    raw_s = sqlite3.connect(str(db_script))
    raw_s.executescript(
        """
        DROP INDEX idx_papers_date;
        UPDATE schema_meta SET value='0' WHERE key='target_schema_version';
        """
    )
    raw_s.close()

    fk_states_at_close: list[int] = []
    real_connect_s = sqlite3.connect

    class _ScriptSpyProxy:
        def __init__(self, inner: sqlite3.Connection) -> None:
            object.__setattr__(self, "_inner", inner)

        def __getattr__(self, item: str):
            return getattr(self._inner, item)

        def __setattr__(self, name: str, value) -> None:
            if name == "_inner":
                object.__setattr__(self, name, value)
            else:
                setattr(self._inner, name, value)

        def close(self) -> None:
            fk_states_at_close.append(int(self._inner.execute("PRAGMA foreign_keys").fetchone()[0]))
            self._inner.close()

    def _wrapped_connect_s(database, *args, **kwargs):
        c_real = real_connect_s(database, *args, **kwargs)
        if str(database) == str(db_script):
            return _ScriptSpyProxy(c_real)
        return c_real

    hooks = [
        lambda mc: mc.executescript("CREATE TABLE fault_probe(dummy INTEGER);"),
        lambda mc: mc.cursor().executescript("CREATE TABLE fault_probe(dummy INTEGER);"),
        lambda mc: mc.execute("SELECT 1").executescript("CREATE TABLE fault_probe(dummy INTEGER);"),
    ]
    for idx_hook, bad_hook in enumerate(hooks):
        monkeypatch.setattr(mig_mod.sqlite3, "connect", _wrapped_connect_s)
        with pytest.raises(MigrationError, match="executescript\\(\\) is forbidden"):
            initialize_database(
                db_path=db_script, store_dir=db_script.parent, _test_fail_hook=bad_hook
            )
        monkeypatch.undo()
        assert fk_states_at_close[-1] == 1, f"FK not restored for hook index {idx_hook}"

        chk_s = sqlite3.connect(str(db_script))
        try:
            assert (
                chk_s.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fault_probe'"
                ).fetchone()
                is None
            )
            assert (
                chk_s.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_papers_date'"
                ).fetchone()
                is None
            )
            assert (
                chk_s.execute(
                    "SELECT value FROM schema_meta WHERE key='target_schema_version'"
                ).fetchone()[0]
                == "0"
            )
        finally:
            chk_s.close()


def test_config_validation_guards(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = get_analysis_profile()
    assert "__p" in profile and "__f" in profile

    monkeypatch.setenv("ANALYSIS_PROFILE", "wrong_manual_override")
    with pytest.raises(ConfigError, match="does not match computed"):
        get_analysis_profile()
    monkeypatch.delenv("ANALYSIS_PROFILE")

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
