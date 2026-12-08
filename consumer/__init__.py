"""SQLite-backed analysis job consumer queue, configuration, and lease heartbeat."""

from __future__ import annotations

from consumer.config import (
    ConsumerConfig,
    ConsumerConfigError,
    load_consumer_config,
)
from consumer.heartbeat import LeaseHeartbeat, renew_job_leases, spawn_session_process
from consumer.queue import (
    ClaimedJob,
    CompleteResult,
    StartupState,
    claim_jobs,
    complete_job,
    fail_job,
    init_consumer_run,
    prepare_consumer_startup,
    record_consumer_attempts,
    recover_deferred_quota,
    recover_expired_leases,
    recover_pending_account_outcomes,
    supersede_obsolete_versions,
    supersede_stale_profiles,
)

__all__ = [
    "ClaimedJob",
    "CompleteResult",
    "ConsumerConfig",
    "ConsumerConfigError",
    "LeaseHeartbeat",
    "StartupState",
    "claim_jobs",
    "complete_job",
    "fail_job",
    "init_consumer_run",
    "load_consumer_config",
    "prepare_consumer_startup",
    "record_consumer_attempts",
    "recover_deferred_quota",
    "recover_expired_leases",
    "recover_pending_account_outcomes",
    "renew_job_leases",
    "spawn_session_process",
    "supersede_obsolete_versions",
    "supersede_stale_profiles",
]
