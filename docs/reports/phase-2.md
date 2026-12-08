# Phase 2 Verification Report — Consumer Queue & Lease Heartbeat

## Architecture & Implementation
- **Package**: `consumer/__init__.py`, `consumer/config.py`, `consumer/queue.py`, `consumer/heartbeat.py`.
- **Configuration Guards (`consumer/config.py`, `storage/config.py`)**: Enforces `validate_lease_config()` inequalities (`LEASE_HEARTBEAT_SECONDS * 3 < JOB_LEASE_SECONDS`, `HEARTBEAT_SAFETY_MARGIN_SECONDS >= 2 * LEASE_HEARTBEAT_SECONDS`, `JOB_LEASE_SECONDS - HEARTBEAT_SAFETY_MARGIN_SECONDS > LEASE_HEARTBEAT_SECONDS`), validates positive `HEARTBEAT_BUSY_RETRY_SECONDS`, optional strictly-positive `MAX_PAPERS_PER_TRIGGER` (`""`/unset -> `None`), and startup `get_analysis_profile()` verification.
- **Queue State Machine & Recovery Ordering (`consumer/queue.py`)**:
  - `prepare_consumer_startup()` executes strictly in order: `recover_pending_account_outcomes` → `supersede_stale_profiles` → `supersede_obsolete_versions` → `recover_expired_leases` (handling `(lease_until IS NULL OR lease_until < now_ms)` across obsolete version, stale profile, and current profile/version) → `recover_deferred_quota` → `init_consumer_run` (`run_id`, `run_max_job_id`, clearing expired `rate_limit_until` without incrementing `external_schedule_seq`).
  - `claim_jobs()` atomically claims only current-profile jobs matching `version = papers.latest_version`, `job_id <= run_max_job_id`, and `last_attempt_run_id <> run_id`, incrementing `attempt_count` and `lease_token` via `RETURNING *`.
  - `complete_job()` and `fail_job()` enforce `(status='PROCESSING', worker_id, lease_token, lease_until >= now_ms)` and unified obsolete-version fencing (transitioning obsolete `version < papers.latest_version` jobs cleanly to `SUPERSEDED` without publishing or mutating newer versions). Valid completions commit `SUCCEEDED`, `analysis_results`, monotonic `publisher_dirty_dates`, and single-`attempt_id` `llm_attempts` completion in one `BEGIN IMMEDIATE`.
- **Independent-Connection Lease Heartbeat (`consumer/heartbeat.py`)**:
  - `LeaseHeartbeat` and `renew_job_leases()` open a dedicated `isolation_level=None` SQLite connection with 5s timeout, clamp both `PRAGMA busy_timeout` and external sleep `busy_retry_seconds` to remaining headroom before `old_lease_until - safety_margin_ms`, re-sample wall clock `lock_now_ms` immediately after `BEGIN IMMEDIATE` acquires the write lock (rolling back immediately without touching `analysis_jobs` if `lock_now_ms >= safety_deadline_ms`), update rows using explicit parameterized `(job_id, lease_token)` CTE matching `RETURNING job_id` counts, and immediately terminate & reap registered CLI subprocess process groups (`os.killpg` + `wait`) on safety timeout or partial `RETURNING` mismatch.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher producer consumer deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no tests/test_consumer_queue.py
# Exit code: 0 — 5 passed
```

### Automated Test Coverage (`tests/test_consumer_queue.py`)
1. `test_consumer_config_validation_guards`: Verifies default and short fault-injection lease timings pass, while invalid inequalities (`margin=60`, `lease=600`, `heartbeat=900`, `lease - margin <= heartbeat`), invalid `MAX_PAPERS_PER_TRIGGER` (`0`, `-1`, `"abc"`), and mismatched `ANALYSIS_PROFILE` are rejected cleanly.
2. `test_startup_recovery_order_null_leases_and_profile_version_isolation`: Verifies `(lease_until IS NULL OR lease_until < now_ms)` recovery across obsolete versions, stale profiles, and current jobs (`RETRY_WAIT` vs `FAILED`), valid active stale-profile preservation, account journal `quota_exhausted` recovery prior to lease expiry, pending obsolete `v1` superseding, `run_max_job_id` ceiling, and single-run `last_attempt_run_id` duplicate-claim exclusion.
3. `test_complete_and_fail_job_fencing_and_obsolete_version_superseding`: Verifies stale `lease_token`, wrong `worker_id`, expired `lease_until` rejection across `complete_job()` and `fail_job()`, assertion rejection of batch/account error classes in `fail_job()`, unified obsolete-version `SUPERSEDED` transition (without writing results/dirty dates), and single-`attempt_id` completion atomicity.
4. `test_heartbeat_mixed_tokens_sqlite_busy_survival_and_safety_loss`: Verifies mixed `lease_token` (`1`, `2`, `3`) renewal across a `1.8s` `SQLITE_BUSY` write-lock hold without killing the running subprocess, post-`BEGIN IMMEDIATE` `lock_now_ms >= safety_deadline_ms` rollback + process-group kill, and partial `RETURNING` (`2 of 3`) fencing failure + process-group kill.
5. `test_startup_sequence_exact_order_and_wallclock_busy_timeout`: Verifies exact startup function ordering (`recover_pending_account_outcomes` → `supersede_stale_profiles` → `supersede_obsolete_versions` → `recover_expired_leases` → `recover_deferred_quota` → `init_consumer_run`) and real wall-clock `SQLITE_BUSY` safety-window exhaustion killing & reaping the subprocess group.
