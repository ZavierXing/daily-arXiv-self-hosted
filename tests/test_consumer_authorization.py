"""Consumer authorization enforcement, held reporting, and backoff tests."""

from __future__ import annotations

import contextlib
import sqlite3
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_authorization_manifest as base
from consumer.config import ConsumerConfigError, load_consumer_config
import consumer.consumer as consumer_module
from consumer.config import ConsumerConfig
from consumer.consumer import claim_jobs_in_session, run_consumer_once
from consumer.queue import (
    QueueClaimabilityReport,
    claim_jobs,
    finalize_consumer_run_exit,
    report_queue_claimability,
)
from quality.authorization import (
    AuthorizationManifestError,
    apply_authorization_manifest,
    build_authorization_manifest,
    revoke_authorization_manifest,
)
from quality.identity_models import (
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
)
from quality.identity_storage import (
    persist_authorization_batch,
    record_identity_resolution,
)
from storage.db import write_tx

PROFILE = base.PROFILE
NOW = base.NOW
REGISTRY_PATH = Path(__file__).resolve().parent / "fixtures" / "registry_v1"
JOB_FIELDS = (
    "status",
    "attempt_count",
    "lease_token",
    "lease_until",
    "worker_id",
    "next_retry_at",
    "last_attempt_run_id",
    "run_id",
)


def add_job(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    profile: str = PROFILE,
    status: str = "PENDING",
    created_at: int = 10,
    attempt_count: int = 0,
    max_attempts: int = 3,
    next_retry_at: int | None = None,
    lease_token: int = 0,
    worker_id: str | None = None,
    lease_until: int | None = None,
) -> int:
    with write_tx(c):
        cur = c.execute(
            """INSERT INTO analysis_jobs (
                   arxiv_id, version, analysis_profile, status, attempt_count,
                   max_attempts, lease_token, next_retry_at, worker_id,
                   lease_until, created_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                arxiv_id,
                version,
                profile,
                status,
                attempt_count,
                max_attempts,
                lease_token,
                next_retry_at,
                worker_id,
                lease_until,
                created_at,
            ),
        )
        return int(cur.lastrowid)


def job_snapshot(c: sqlite3.Connection, arxiv_id: str) -> tuple:
    row = c.execute(
        f"SELECT {', '.join(JOB_FIELDS)} FROM analysis_jobs WHERE arxiv_id=?",
        (arxiv_id,),
    ).fetchone()
    assert row is not None
    return tuple(row)


def test_policy_disabled_default_and_config_environment(monkeypatch) -> None:
    default = load_consumer_config()
    assert default.authorization_enforcement is False
    assert default.authorization_registry_snapshot_id is None
    monkeypatch.setenv("QUALITY_AUTHORIZATION_ENFORCEMENT", "1")
    with pytest.raises(ConsumerConfigError):
        load_consumer_config()
    monkeypatch.setenv("QUALITY_RANKING_REGISTRY_DIR", str(REGISTRY_PATH))
    monkeypatch.setenv(
        "QUALITY_AUTHORIZATION_REGISTRY_SNAPSHOT_ID", "sha256:" + "a" * 64
    )
    enabled = load_consumer_config()
    assert enabled.authorization_enforcement is True
    assert enabled.authorization_registry_path == str(REGISTRY_PATH)
    assert enabled.authorization_registry_snapshot_id == "sha256:" + "a" * 64
    monkeypatch.setenv("QUALITY_AUTHORIZATION_ENFORCEMENT", "maybe")
    with pytest.raises(ConsumerConfigError):
        load_consumer_config()
    monkeypatch.setenv("QUALITY_AUTHORIZATION_ENFORCEMENT", "0")
    monkeypatch.setenv("QUALITY_AUTHORIZATION_REGISTRY_SNAPSHOT_ID", "bad")
    with pytest.raises(ConsumerConfigError):
        load_consumer_config()


def test_enforcement_disabled_claims_without_approval_and_enabled_fails_closed(
    tmp_path: Path,
) -> None:
    c, _, _ = base.open_store(tmp_path, "disabled_vs_enabled")
    try:
        seeded = base.seed_paper(c, "2605.10001")
        add_job(c, seeded.arxiv_id, created_at=10)
        # Default/disabled behavior is unchanged.
        disabled_report = report_queue_claimability(
            c, current_profile=PROFILE, now_ms=NOW, registry=base.REGISTRY)
        assert disabled_report.held == 1
        claimed = claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r0",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5)
        assert [job.arxiv_id for job in claimed] == [seeded.arxiv_id]

        # Reset job and verify enforcement with no approval yields no claim.
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs
                   SET status='PENDING', attempt_count=0, lease_token=0,
                       lease_until=NULL, worker_id=NULL, run_id=NULL,
                       last_attempt_run_id=NULL, next_retry_at=NULL,
                       started_at=NULL
                   WHERE arxiv_id=?""",
                (seeded.arxiv_id,),
            )
        fake_session = SimpleNamespace(is_active=True)
        assert claim_jobs_in_session(
            c,
            session=fake_session,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r1",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == (
            "PENDING",
            0,
            0,
            None,
            None,
            None,
            None,
            None,
        )
        held = report_queue_claimability(c, current_profile=PROFILE, now_ms=NOW, registry=base.REGISTRY)
        assert held == QueueClaimabilityReport(
            claimable=0,
            held=1,
            held_reasons={"no_active_approval": 1},
        )
        assert held.to_dict() == {
            "claimable": 0,
            "held": 1,
            "held_reasons": {"no_active_approval": 1},
        }

        # Empty manifest grants nothing and never widens consumption.
        empty = build_authorization_manifest(
            batch_id="empty-batch",
            report_id="empty-report",
            source={},
            entries=[],
        )
        assert apply_authorization_manifest(c, empty, now_ms=NOW, registry=base.REGISTRY) == {
            "members_inserted": 0,
            "members_total": 0,
        }
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r2",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
    finally:
        c.close()


def test_mixed_authorized_and_held_job_matrix_leaves_held_rows_unchanged(
    tmp_path: Path,
) -> None:
    c, _, _ = base.open_store(tmp_path, "mixed_matrix")
    try:
        # Two valid authorized jobs.
        auth_one = base.seed_paper(c, "2605.10001", fetch_token=1)
        auth_two = base.seed_paper(c, "2605.10002", fetch_token=2)
        a1 = base.authorization_for(
            auth_one, batch_id="batch-one", report_id="report-one"
        )
        a2 = base.authorization_for(
            auth_two, batch_id="batch-two", report_id="report-two"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for([a1], batch_id="batch-one", report_id="report-one"),
            now_ms=NOW, registry=base.REGISTRY)
        apply_authorization_manifest(
            c,
            base.manifest_for([a2], batch_id="batch-two", report_id="report-two"),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(c, auth_one.arxiv_id, created_at=10)
        add_job(c, auth_two.arxiv_id, created_at=20)

        # Different profile with a valid approval for current profile.
        diff = base.seed_paper(c, "2605.10003", fetch_token=3)
        a_diff = base.authorization_for(
            diff, batch_id="batch-diff", report_id="report-diff"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for([a_diff], batch_id="batch-diff", report_id="report-diff"),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(c, diff.arxiv_id, profile="other", created_at=30)

        # No approval.
        no_approval = base.seed_paper(c, "2605.10004", fetch_token=4)
        add_job(c, no_approval.arxiv_id, created_at=40)

        # Approved, then metadata comments change (content_hash unchanged).
        stale_meta = base.seed_paper(c, "2605.10005", fetch_token=5)
        a_stale = base.authorization_for(
            stale_meta, batch_id="batch-stale", report_id="report-stale"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_stale], batch_id="batch-stale", report_id="report-stale"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        base.add_metadata_observation(
            c, stale_meta, fetch_token=50, comments="changed"
        )
        add_job(c, stale_meta.arxiv_id, created_at=50)

        # Approved but member expires before claim.
        expired = base.seed_paper(c, "2605.10006", fetch_token=6)
        a_expired = base.authorization_for(
            expired,
            batch_id="batch-expired",
            report_id="report-expired",
            expires_at_ms=NOW + 50,
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_expired], batch_id="batch-expired", report_id="report-expired"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(c, expired.arxiv_id, created_at=60)

        # Approved then batch revoked.
        revoked = base.seed_paper(c, "2605.10007", fetch_token=7)
        a_revoked = base.authorization_for(
            revoked, batch_id="batch-revoked", report_id="report-revoked"
        )
        revoked_manifest = base.manifest_for(
            [a_revoked], batch_id="batch-revoked", report_id="report-revoked"
        )
        apply_authorization_manifest(c, revoked_manifest, now_ms=NOW, registry=base.REGISTRY)
        revoke_authorization_manifest(c, revoked_manifest, now_ms=NOW)
        add_job(c, revoked.arxiv_id, created_at=70)

        # Authorized but RETRY_WAIT next_retry_at future.
        retry_wait = base.seed_paper(c, "2605.10008", fetch_token=8)
        a_retry = base.authorization_for(
            retry_wait, batch_id="batch-retry", report_id="report-retry"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_retry], batch_id="batch-retry", report_id="report-retry"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(
            c,
            retry_wait.arxiv_id,
            status="RETRY_WAIT",
            next_retry_at=NOW + 1000,
            attempt_count=1,
            created_at=80,
        )

        # Authorized but DEFERRED_QUOTA future / attempt-exhausted retry due.
        deferred = base.seed_paper(c, "2605.10009", fetch_token=9)
        a_deferred = base.authorization_for(
            deferred, batch_id="batch-deferred", report_id="report-deferred"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_deferred], batch_id="batch-deferred", report_id="report-deferred"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(
            c,
            deferred.arxiv_id,
            status="DEFERRED_QUOTA",
            next_retry_at=NOW + 1000,
            attempt_count=1,
            created_at=90,
        )
        exhausted = base.seed_paper(c, "2605.10010", fetch_token=10)
        a_exhausted = base.authorization_for(
            exhausted, batch_id="batch-exhausted", report_id="report-exhausted"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_exhausted], batch_id="batch-exhausted", report_id="report-exhausted"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(
            c,
            exhausted.arxiv_id,
            status="RETRY_WAIT",
            next_retry_at=NOW - 1,
            attempt_count=3,
            max_attempts=3,
            created_at=100,
        )

        # Authorized obsolete version job (latest version is 2).
        obsolete = base.seed_paper(
            c, "2605.10011", version=1, latest_version=2, fetch_token=11
        )
        a_obsolete = base.authorization_for(
            obsolete, batch_id="batch-obsolete", report_id="report-obsolete"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_obsolete], batch_id="batch-obsolete", report_id="report-obsolete"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        add_job(c, obsolete.arxiv_id, version=1, created_at=110)

        # Approved metadata becomes non-verified_exact.
        legacy = base.seed_paper(c, "2605.10012", fetch_token=12)
        a_legacy = base.authorization_for(
            legacy, batch_id="batch-legacy", report_id="report-legacy"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [a_legacy], batch_id="batch-legacy", report_id="report-legacy"
            ),
            now_ms=NOW, registry=base.REGISTRY)
        base.add_metadata_observation(
            c, legacy, fetch_token=120, provenance="legacy_unverified"
        )
        add_job(c, legacy.arxiv_id, created_at=120)

        held_ids = [
            diff.arxiv_id,
            no_approval.arxiv_id,
            stale_meta.arxiv_id,
            expired.arxiv_id,
            revoked.arxiv_id,
            retry_wait.arxiv_id,
            deferred.arxiv_id,
            exhausted.arxiv_id,
            obsolete.arxiv_id,
            legacy.arxiv_id,
        ]
        before = {aid: job_snapshot(c, aid) for aid in held_ids}
        visibility = report_queue_claimability(
            c, current_profile=PROFILE, now_ms=NOW + 100, registry=base.REGISTRY)
        assert visibility.claimable == 2
        assert visibility.held == 5
        assert visibility.held_reasons == {
            "authorization_expired": 1,
            "metadata_fingerprint_mismatch": 1,
            "metadata_unverified_or_missing": 1,
            "no_active_approval": 2,
        }

        claimed = claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="worker",
            run_id="run-1",
            run_max_job_id=1000,
            lease_seconds=30,
            now_ms=NOW + 100,
            limit=10,
            supersede_obsolete_first=False,
            authorization_enforcement=True, registry=base.REGISTRY)
        assert [job.arxiv_id for job in claimed] == [
            auth_one.arxiv_id,
            auth_two.arxiv_id,
        ]
        for job in claimed:
            row = c.execute(
                "SELECT status, attempt_count, worker_id, run_id, lease_token "
                "FROM analysis_jobs WHERE job_id=?",
                (job.job_id,),
            ).fetchone()
            assert tuple(row) == ("PROCESSING", 1, "worker", "run-1", 1)
        for aid in held_ids:
            assert job_snapshot(c, aid) == before[aid], aid
        statuses = {
            row["status"]
            for row in c.execute("SELECT DISTINCT status FROM analysis_jobs").fetchall()
        }
        assert "AUTHORIZED" not in statuses
        # Reclaim in the same run claims nothing further; held rows stay untouched.
        again = claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="worker",
            run_id="run-1",
            run_max_job_id=1000,
            lease_seconds=30,
            now_ms=NOW + 100,
            limit=10,
            supersede_obsolete_first=False,
            authorization_enforcement=True, registry=base.REGISTRY)
        assert again == []
        for aid in held_ids:
            assert job_snapshot(c, aid) == before[aid]
    finally:
        c.close()


def test_newer_resolution_supersedes_claimable_approval(
    tmp_path: Path,
) -> None:
    c, _, _ = base.open_store(tmp_path, "stale_resolution_claim")
    try:
        seeded = base.seed_paper(c, "2605.10001")
        auth = base.authorization_for(seeded)
        apply_authorization_manifest(c, base.manifest_for([auth]), now_ms=NOW, registry=base.REGISTRY)
        add_job(c, seeded.arxiv_id, created_at=10)
        before = job_snapshot(c, seeded.arxiv_id)
        newer = base.pre_analysis_eligible(seeded.metadata, base.REGISTRY, [])
        record_identity_resolution(
            c,
            newer,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "a" * 64,
        )
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == before
        held = report_queue_claimability(c, current_profile=PROFILE, now_ms=NOW, registry=base.REGISTRY)
        assert held.held == 1
        assert held.held_reasons == {"stale_resolution": 1}
    finally:
        c.close()


def test_held_only_exit_sets_scheduler_backoff_without_mutating_attempts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    c, _, _ = base.open_store(tmp_path, "held_backoff")
    try:
        seeded = base.seed_paper(c, "2605.10001")
        add_job(c, seeded.arxiv_id, created_at=10)
        before = job_snapshot(c, seeded.arxiv_id)
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == before
        report = report_queue_claimability(c, current_profile=PROFILE, now_ms=NOW, registry=base.REGISTRY)
        assert report.held == 1 and report.claimable == 0
        monkeypatch.setenv("QUOTA_COOLDOWN", "1")
        monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "1800")
        next_run = finalize_consumer_run_exit(
            c,
            current_profile=PROFILE,
            baseline_ext_seq=0,
            finish_ms=NOW,
            queue_status="held",
            capped=False,
        )
        assert next_run >= NOW + 1_800_000
        state = c.execute(
            "SELECT next_run_at FROM consumer_state WHERE id=1"
        ).fetchone()
        assert int(state["next_run_at"]) == next_run
        assert int(state["next_run_at"]) > NOW
        assert job_snapshot(c, seeded.arxiv_id) == before
        assert c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
    finally:
        c.close()


def test_run_consumer_once_reports_held_only_and_persists_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = tmp_path / "consumer_held_store"
    store.mkdir()
    db_path = store / "store.sqlite3"
    from storage.migrate import initialize_database
    from storage.db import conn

    initialize_database(db_path=db_path, store_dir=store)
    c = conn(db_path=db_path, store_dir=store)
    try:
        seeded = base.seed_paper(c, "2605.10001")
        add_job(c, seeded.arxiv_id, created_at=10)
        before = job_snapshot(c, seeded.arxiv_id)
    finally:
        c.close()

    @contextlib.contextmanager
    def fake_session(*_args, **_kwargs):
        yield SimpleNamespace(is_active=True)

    monkeypatch.setattr(consumer_module, "codex_session", fake_session)
    monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "600")
    cfg = ConsumerConfig(
        analysis_profile=PROFILE,
        focus_text="focus",
        focus_hash="f" * 32,
        prompt_version="p1",
        authorization_enforcement=True,
        authorization_registry_path=str(REGISTRY_PATH),
    )
    report = run_consumer_once(
        db_path=db_path,
        store_dir=store,
        data_dir=tmp_path / "data",
        assets_dir=tmp_path / "assets",
        config=cfg,
        runner=lambda *_args, **_kwargs: [],
        now_ms_fn=lambda: NOW,
        now_mono_fn=lambda: 0.0,
    )
    assert report.status == "held"
    assert report.held == 1
    assert report.claimable == 0
    assert report.held_reasons == {"no_active_approval": 1}
    c = conn(db_path=db_path, store_dir=store)
    try:
        assert job_snapshot(c, seeded.arxiv_id) == before
        assert c.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
        next_run = c.execute(
            "SELECT next_run_at FROM consumer_state WHERE id=1"
        ).fetchone()[0]
        assert int(next_run) >= NOW + 600_000
    finally:
        c.close()

def test_claim_rejects_pre_existing_forged_cross_paper_member(
    tmp_path: Path,
) -> None:
    c, _, _ = base.open_store(tmp_path, "forged_member_claim")
    try:
        eligible = base.seed_paper(c, "2605.10001", fetch_token=1)
        other = base.seed_paper(
            c,
            "2605.10002",
            fetch_token=2,
            author="Other Author",
            author_id="A9999",
            eligible=False,
        )
        forged_identity = replace(
            eligible.eligibility.identity,
            arxiv_id=other.arxiv_id,
            version=other.version,
        )
        forged = replace(
            eligible.eligibility,
            metadata_observation_fingerprint=(
                other.eligibility.metadata_observation_fingerprint
            ),
            identity=forged_identity,
        )
        record_identity_resolution(
            c,
            forged,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "5" * 64,
        )
        forged_auth = replace(
            base.authorization_for(eligible),
            batch_id="batch-pre-forged",
            report_id="report-pre-forged",
            arxiv_id=other.arxiv_id,
            version=other.version,
            metadata_observation_fingerprint=(
                other.eligibility.metadata_observation_fingerprint
            ),
        )
        persist_authorization_batch(
            c,
            batch_id="batch-pre-forged",
            report_id="report-pre-forged",
            registry_snapshot_id=base.REGISTRY.snapshot_id,
            identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
            eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            authorizations=[forged_auth],
            now_ms=NOW,
        )
        add_job(c, other.arxiv_id, created_at=10)
        before = job_snapshot(c, other.arxiv_id)
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, other.arxiv_id) == before
        held = report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        assert held.held == 1
        assert held.held_reasons == {"resolution_evidence_mismatch": 1}
    finally:
        c.close()


def test_unknown_or_rotated_active_registry_fails_closed(
    tmp_path: Path,
) -> None:
    c, _, _ = base.open_store(tmp_path, "active_registry")
    try:
        seeded = base.seed_paper(c, "2605.10001")
        auth = base.authorization_for(
            seeded, batch_id="batch-reg", report_id="report-reg"
        )
        manifest = base.manifest_for(
            [auth], batch_id="batch-reg", report_id="report-reg"
        )
        apply_authorization_manifest(
            c, manifest, now_ms=NOW, registry=base.REGISTRY
        )
        add_job(c, seeded.arxiv_id, created_at=10)
        before = job_snapshot(c, seeded.arxiv_id)

        # Missing active registry fails closed with explicit reason.
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == before
        assert report_queue_claimability(
            c, current_profile=PROFILE, now_ms=NOW
        ).held_reasons == {"active_registry_unavailable": 1}

        # Invalid path is likewise unavailable.
        missing_path = tmp_path / "missing-registry"
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry_path=missing_path,
        ) == []
        assert report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry_path=missing_path,
        ).held_reasons == {"active_registry_unavailable": 1}

        # Registry rotation without inserting a new resolution still invalidates.
        rotated = replace(
            base.REGISTRY, snapshot_id="sha256:" + "f" * 64
        )
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=rotated,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == before
        assert report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=rotated,
        ).held_reasons == {"active_registry_mismatch": 1}

        # Nonempty apply without active registry is rejected, as is pin mismatch.
        new_auth = base.authorization_for(
            seeded, batch_id="batch-noreg", report_id="report-noreg"
        )
        new_manifest = base.manifest_for(
            [new_auth], batch_id="batch-noreg", report_id="report-noreg"
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, new_manifest, now_ms=NOW)
        assert exc_info.value.code == "active_registry_unavailable"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-noreg'"
        ).fetchone()[0] == 0
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(
                c,
                new_manifest,
                now_ms=NOW,
                registry=base.REGISTRY,
                active_registry_snapshot_id=rotated.snapshot_id,
            )
        assert exc_info.value.code == "active_registry_mismatch"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-noreg'"
        ).fetchone()[0] == 0

        # The genuine current registry claims normally.
        claimed = claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r-ok",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        )
        assert [job.arxiv_id for job in claimed] == [seeded.arxiv_id]
    finally:
        c.close()


def test_held_backoff_preserves_approved_retry_and_cooldown_constraints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "3600")

    # Mixed held due job + approved RETRY_WAIT due in 60 seconds.
    c, _, _ = base.open_store(tmp_path, "held_future_retry")
    try:
        unapproved = base.seed_paper(c, "2605.10001", fetch_token=1)
        add_job(c, unapproved.arxiv_id, created_at=10)
        authorized = base.seed_paper(c, "2605.10002", fetch_token=2)
        auth = base.authorization_for(
            authorized, batch_id="batch-retry2", report_id="report-retry2"
        )
        apply_authorization_manifest(
            c,
            base.manifest_for(
                [auth], batch_id="batch-retry2", report_id="report-retry2"
            ),
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        add_job(
            c,
            authorized.arxiv_id,
            status="RETRY_WAIT",
            next_retry_at=NOW + 60_000,
            attempt_count=1,
            created_at=20,
        )
        before_a = job_snapshot(c, unapproved.arxiv_id)
        before_b = job_snapshot(c, authorized.arxiv_id)
        report = report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        assert report.claimable == 0
        assert report.held == 1
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, unapproved.arxiv_id) == before_a
        assert job_snapshot(c, authorized.arxiv_id) == before_b
        monkeypatch.setenv("QUOTA_COOLDOWN", "3600")
        next_run = finalize_consumer_run_exit(
            c,
            current_profile=PROFILE,
            baseline_ext_seq=0,
            finish_ms=NOW,
            queue_status="held",
            capped=False,
        )
        assert next_run == NOW + 60_000
    finally:
        c.close()

    # Held-only due retry would otherwise wake immediately; held backoff applies.
    c, _, _ = base.open_store(tmp_path, "held_due_retry")
    try:
        due = base.seed_paper(c, "2610.10001", fetch_token=1)
        add_job(
            c,
            due.arxiv_id,
            status="RETRY_WAIT",
            next_retry_at=NOW - 1,
            attempt_count=1,
            created_at=10,
        )
        before = job_snapshot(c, due.arxiv_id)
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, due.arxiv_id) == before
        monkeypatch.setenv("QUOTA_COOLDOWN", "900")
        monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "1800")
        next_run = finalize_consumer_run_exit(
            c,
            current_profile=PROFILE,
            baseline_ext_seq=0,
            finish_ms=NOW,
            queue_status="held",
            capped=False,
        )
        assert next_run == NOW + 1_800_000
        assert job_snapshot(c, due.arxiv_id) == before
    finally:
        c.close()

    # Active account cooldown is preserved instead of being overridden by held backoff.
    c, _, _ = base.open_store(tmp_path, "held_active_cooldown")
    try:
        unapproved = base.seed_paper(c, "2610.10002", fetch_token=1)
        add_job(c, unapproved.arxiv_id, created_at=10)
        before = job_snapshot(c, unapproved.arxiv_id)
        with write_tx(c):
            c.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
            c.execute(
                "UPDATE consumer_state SET rate_limit_until=? WHERE id=1",
                (NOW + 300_000,),
            )
        monkeypatch.setenv("QUOTA_COOLDOWN", "3600")
        monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "1800")
        next_run = finalize_consumer_run_exit(
            c,
            current_profile=PROFILE,
            baseline_ext_seq=0,
            finish_ms=NOW,
            queue_status="held",
            capped=False,
        )
        assert next_run == NOW + 300_000
        assert job_snapshot(c, unapproved.arxiv_id) == before
    finally:
        c.close()

def test_claim_rejects_contradictory_envelope_pre_existing_member(
    tmp_path: Path,
) -> None:
    c, _, _ = base.open_store(tmp_path, "contradictory_member_claim")
    try:
        seeded = base.seed_paper(
            c,
            "2605.33001",
            payload_overrides={
                "requested_doi": base.canonical_arxiv_doi("2605.99999")
            },
        )
        auth = base.authorization_for(
            seeded,
            batch_id="batch-contradict",
            report_id="report-contradict",
        )
        persist_authorization_batch(
            c,
            batch_id="batch-contradict",
            report_id="report-contradict",
            registry_snapshot_id=base.REGISTRY.snapshot_id,
            identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
            eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            authorizations=[auth],
            now_ms=NOW,
        )
        add_job(c, seeded.arxiv_id, created_at=10)
        before = job_snapshot(c, seeded.arxiv_id)
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == before
        held = report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        assert held.claimable == 0
        assert held.held == 1
        assert held.held_reasons == {"resolution_evidence_unavailable": 1}
    finally:
        c.close()


def test_held_backoff_overdue_and_future_retry_permutations_and_external_schedule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUOTA_COOLDOWN", "3600")
    monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", "3600")

    for idx, (overdue_status, future_status) in enumerate(
        (("RETRY_WAIT", "DEFERRED_QUOTA"), ("DEFERRED_QUOTA", "RETRY_WAIT")),
        start=1,
    ):
        c, _, _ = base.open_store(tmp_path, f"mixed_retry_{idx}")
        try:
            overdue = base.seed_paper(
                c, f"2611.1000{idx}", fetch_token=1
            )
            add_job(
                c,
                overdue.arxiv_id,
                status=overdue_status,
                next_retry_at=NOW - 1,
                attempt_count=1,
                created_at=10,
            )
            future = base.seed_paper(
                c, f"2611.2000{idx}", fetch_token=2
            )
            auth = base.authorization_for(
                future,
                batch_id=f"batch-future-{idx}",
                report_id=f"report-future-{idx}",
            )
            apply_authorization_manifest(
                c,
                base.manifest_for(
                    [auth],
                    batch_id=f"batch-future-{idx}",
                    report_id=f"report-future-{idx}",
                ),
                now_ms=NOW,
                registry=base.REGISTRY,
            )
            add_job(
                c,
                future.arxiv_id,
                status=future_status,
                next_retry_at=NOW + 60_000,
                attempt_count=1,
                created_at=20,
            )
            before_overdue = job_snapshot(c, overdue.arxiv_id)
            before_future = job_snapshot(c, future.arxiv_id)
            visibility = report_queue_claimability(
                c,
                current_profile=PROFILE,
                now_ms=NOW,
                registry=base.REGISTRY,
            )
            assert visibility.claimable == 0
            assert visibility.held == 1
            assert claim_jobs(
                c,
                current_profile=PROFILE,
                worker_id="w",
                run_id=f"r-{idx}",
                run_max_job_id=100,
                lease_seconds=30,
                now_ms=NOW,
                limit=5,
                authorization_enforcement=True,
                registry=base.REGISTRY,
            ) == []
            next_run = finalize_consumer_run_exit(
                c,
                current_profile=PROFILE,
                baseline_ext_seq=0,
                finish_ms=NOW,
                queue_status="held",
                capped=False,
            )
            assert next_run == NOW + 60_000
            state = c.execute(
                "SELECT next_run_at FROM consumer_state WHERE id=1"
            ).fetchone()
            assert int(state["next_run_at"]) == next_run
            assert job_snapshot(c, overdue.arxiv_id) == before_overdue
            assert job_snapshot(c, future.arxiv_id) == before_future

            # At the future approved retry time the job becomes claimable.
            later = report_queue_claimability(
                c,
                current_profile=PROFILE,
                now_ms=NOW + 60_000,
                registry=base.REGISTRY,
            )
            assert later.claimable == 1

            # External schedule changed: preserve the earlier external deadline.
            with write_tx(c):
                c.execute(
                    "UPDATE consumer_state SET external_schedule_seq=7, "
                    "next_run_at=?, updated_at=? WHERE id=1",
                    (NOW + 30_000, NOW + 1),
                )
            external_next = finalize_consumer_run_exit(
                c,
                current_profile=PROFILE,
                baseline_ext_seq=0,
                finish_ms=NOW,
                queue_status="held",
                capped=False,
            )
            assert external_next == NOW + 30_000
            assert job_snapshot(c, overdue.arxiv_id) == before_overdue
            assert job_snapshot(c, future.arxiv_id) == before_future

            # Active cooldown still wins over held retry handling.
            with write_tx(c):
                c.execute(
                    "UPDATE consumer_state SET external_schedule_seq=0, "
                    "next_run_at=NULL, rate_limit_until=?, updated_at=? WHERE id=1",
                    (NOW + 300_000, NOW + 2),
                )
            cooldown_next = finalize_consumer_run_exit(
                c,
                current_profile=PROFILE,
                baseline_ext_seq=0,
                finish_ms=NOW,
                queue_status="held",
                capped=False,
            )
            assert cooldown_next == NOW + 300_000
        finally:
            c.close()

    # Held-only overdue rows of either status get the configured held delay.
    for idx, status in enumerate(("RETRY_WAIT", "DEFERRED_QUOTA"), start=1):
        c, _, _ = base.open_store(tmp_path, f"overdue_only_{idx}")
        try:
            due = base.seed_paper(c, f"2611.3000{idx}", fetch_token=1)
            add_job(
                c,
                due.arxiv_id,
                status=status,
                next_retry_at=NOW - 1,
                attempt_count=1,
                created_at=10,
            )
            before = job_snapshot(c, due.arxiv_id)
            next_run = finalize_consumer_run_exit(
                c,
                current_profile=PROFILE,
                baseline_ext_seq=0,
                finish_ms=NOW,
                queue_status="held",
                capped=False,
            )
            assert next_run == NOW + 3_600_000
            assert job_snapshot(c, due.arxiv_id) == before
        finally:
            c.close()

@pytest.mark.parametrize("overrides", base.CONTRADICTORY_ENVELOPE_OVERRIDES)
def test_parameterized_contradictory_envelopes_hold_pre_existing_members(
    tmp_path: Path, overrides: dict
) -> None:
    c, _, _ = base.open_store(tmp_path, "param_envelope_claim")
    try:
        seeded = base.seed_paper(
            c,
            "2605.36001",
            payload_overrides=overrides,
        )
        auth = base.authorization_for(
            seeded,
            batch_id="batch-param-claim",
            report_id="report-param-claim",
        )
        persist_authorization_batch(
            c,
            batch_id="batch-param-claim",
            report_id="report-param-claim",
            registry_snapshot_id=base.REGISTRY.snapshot_id,
            identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
            eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            authorizations=[auth],
            now_ms=NOW,
        )
        add_job(c, seeded.arxiv_id, created_at=10)
        before = job_snapshot(c, seeded.arxiv_id)
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, seeded.arxiv_id) == before
        held = report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        assert held.claimable == 0
        assert held.held == 1
        assert held.held_reasons == {"resolution_evidence_unavailable": 1}
    finally:
        c.close()


@pytest.mark.parametrize("status", ["RETRY_WAIT", "DEFERRED_QUOTA"])
@pytest.mark.parametrize(
    "cooldown_s,held_s,expected_s",
    [
        (None, None, 3600),
        (3600, 1800, 1800),
        (1800, 3600, 3600),
        (7200, 900, 900),
        (900, 7200, 7200),
    ],
)
def test_uncapped_held_due_retry_uses_exact_held_delay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    cooldown_s: int | None,
    held_s: int | None,
    expected_s: int,
) -> None:
    if cooldown_s is None:
        monkeypatch.delenv("QUOTA_COOLDOWN", raising=False)
    else:
        monkeypatch.setenv("QUOTA_COOLDOWN", str(cooldown_s))
    if held_s is None:
        monkeypatch.delenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", raising=False)
    else:
        monkeypatch.setenv("AUTHORIZATION_HELD_BACKOFF_SECONDS", str(held_s))
    c, _, _ = base.open_store(
        tmp_path, f"held_exact_{status}_{cooldown_s}_{held_s}"
    )
    try:
        due = base.seed_paper(c, "2605.37001", fetch_token=1)
        add_job(
            c,
            due.arxiv_id,
            status=status,
            next_retry_at=NOW - 1,
            attempt_count=1,
            created_at=10,
        )
        before = job_snapshot(c, due.arxiv_id)
        visibility = report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        assert visibility.claimable == 0
        assert visibility.held == 1
        next_run = finalize_consumer_run_exit(
            c,
            current_profile=PROFILE,
            baseline_ext_seq=0,
            finish_ms=NOW,
            queue_status="held",
            capped=False,
        )
        assert next_run == NOW + expected_s * 1000
        persisted = c.execute(
            "SELECT next_run_at FROM consumer_state WHERE id=1"
        ).fetchone()[0]
        assert int(persisted) == next_run
        assert job_snapshot(c, due.arxiv_id) == before
    finally:
        c.close()

@pytest.mark.parametrize("case", ["unnormalized_alias", "empty_linked_kept_primary"])
def test_doi_representation_contradictions_hold_pre_existing_members(
    tmp_path: Path, case: str
) -> None:
    c, _, _ = base.open_store(tmp_path, f"doi_rep_claim_{case}")
    try:
        forged = base.seed_doi_representation_case(
            c, case, "2605.40001", fetch_token=1
        )
        auth = base.authorization_for(
            forged,
            batch_id=f"batch-doi-claim-{case}",
            report_id=f"report-doi-claim-{case}",
        )
        persist_authorization_batch(
            c,
            batch_id=f"batch-doi-claim-{case}",
            report_id=f"report-doi-claim-{case}",
            registry_snapshot_id=base.REGISTRY.snapshot_id,
            identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
            eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            authorizations=[auth],
            now_ms=NOW,
        )
        add_job(c, forged.arxiv_id, created_at=10, attempt_count=2)
        before = job_snapshot(c, forged.arxiv_id)
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW,
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        ) == []
        assert job_snapshot(c, forged.arxiv_id) == before
        held = report_queue_claimability(
            c,
            current_profile=PROFILE,
            now_ms=NOW,
            registry=base.REGISTRY,
        )
        assert held.claimable == 0
        assert held.held == 1
        assert held.held_reasons == {"resolution_evidence_unavailable": 1}
    finally:
        c.close()
