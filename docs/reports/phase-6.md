# Phase 6 Verification Report — Account Session Lifecycle & Unified Consumer Scheduler

## Architecture & Implementation
- **Shared Account-Lock Session & Confined Subdir Anchors (`ai/llm.py`, `consumer/queue.py`, `consumer/consumer.py`, `storage/locks.py`)**:
  - `CodexAccountSession` (`codex_session()`) holds `codex-account.lock`, gates unrestricted pending account recovery (`recover_pending_account_outcomes_in_tx(..., expired_only=False)`), checks `quota_resume_at` / `rate_limit_until`, enforces at most one `run()` invocation per lock acquisition with non-empty committed open `attempt_ids`, and isolates optional artifact writes / `attach_attempt_response_path()` failures so connectivity observations and streak resets still commit (`B22`).
  - Removed direct unguarded fallback execution from `consumer/consumer.py` (`_make_default_codex_runner`) and removed `ai.llm.generate()`.
  - `storage/locks.py` anchors confined private subdirectories (`llm_responses/`, `pre_launch_aborts/`) via `open_confined_private_subdir()` (`os.lstat` + `os.O_DIRECTORY | os.O_NOFOLLOW`), refusing symlinked subdir roots before any `chmod`, write, read, list, or unlink (`B29`).
  - `recover_pending_account_outcomes()` / `recover_pending_account_outcomes_in_tx()` require `is_lock_held("codex-account")` (`LockOrderError` otherwise) when `expired_only=False`, while `prepare_consumer_startup()` acquires `codex-account.lock` non-blockingly and falls back to `expired_only=True` under contention.
  - Monotonic `batch_call_seq:*` allocation happens at pre-call attempt commit for both Consumer (`record_consumer_attempts()`) and Review (`record_review_attempt()`), and `recover_pending_account_outcomes_in_tx()` replays persisted `suspected_quota` dispositions untouched (`B27`).
- **Unified Non-Nested Systemd Scheduler & Exit Schedule Merge (`consumer/scheduler.py`, `consumer/queue.py`, `consumer/config.py`, `consumer/consumer.py`)**:
  - `init_consumer_run()` captures `StartupState.baseline_ext_seq` (`consumer_state.external_schedule_seq`) once at run start and never refreshes it across mid-run self-writes or `codex-account.lock` re-acquisitions.
  - `finalize_consumer_run_exit()` merges exit `next_run_at` atomically under `BEGIN IMMEDIATE` comparing `consumer_state.external_schedule_seq` against `baseline_ext_seq`, preserving `finalize_account_error()` schedules, advancing idle or capped queues without active cooldown to `now + QUOTA_COOLDOWN` (or earlier `RETRY_WAIT`/`DEFERRED_QUOTA` `next_retry_at`), preserving `MAX` confirmed quota cooldowns while keeping `rate_limited` / `suspected_quota` short cooldowns intact, and ensuring a due `next_run_at <= now_ms` never pulls a `+60s` probe/backoff into immediate restart.
  - `ConsumerConfig` enforces optional `CONSUMER_MAX_RUNTIME_SECONDS` (`0` or unset/empty disables; negative/non-integer fails); `run_consumer_once()` checks the runtime budget at outer batch boundaries and before each split sub-batch, releasing uncalled claimed split siblings uncharged.
  - `python -m consumer.scheduler reconcile` (`reconcile_consumer_schedule()` / `schedule_consumer_from_state()`) executes strictly outside business locks under `consumer-scheduler.lock`, re-reads `next_run_at` in lock, skips active/activating/reloading `arxiv-consumer.service`, triggers `--no-block` start on `delta_ms == 0`, parses both integer microseconds and systemd timespan strings for `NextElapseUSecMonotonic` within `±2s` tolerance, stops/resets obsolete timers before creating replacements via `systemd-run --timer-property=AccuracySec=1s`, and warns without DB rollback on failure.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q ai consumer publisher storage scripts
# Exit code: 0

.venv/bin/pytest -v --show-capture=no tests/test_scheduler.py
# Exit code: 0 — 6 passed
```

### Automated Test Coverage (`tests/test_scheduler.py`)
1. `test_ac6_external_schedule_seq_interleave_across_lock_reacquire`: Executes exact Batch 1 → external `api_review` `60s` schedule (`external_schedule_seq` `5 -> 6`) → Consumer self-write → Batch 2 `codex-account.lock` re-acquisition → normal exit, confirming the external `60s` `next_run_at` survives and `reconcile_consumer_schedule()` schedules `59000ms` accurately.
2. `test_ac6_empty_queue_with_and_without_cooldown`: Confirms empty queue without cooldown schedules `now + QUOTA_COOLDOWN` (`18_600s`), while active cooldown keeps `next_run_at >= quota_resume_at`.
3. `test_ac6_reconcile_states_tolerance_noblock_and_failure`: Verifies `noop_none`, `ActiveState` (`active`, `activating`, `reloading`) skip, `±2s` `NextElapseUSecMonotonic` skip (both integer microseconds and systemd timespan strings) vs timer stop/reset + `systemd-run --timer-property=AccuracySec=1s`, `--no-block` immediate start at `delta_ms == 0`, warning without DB rollback on `systemd-run` failure, and CLI exit `0`.
4. `test_ac6_ten_concurrent_reconcile_runs`: Spawns 10 synchronized barrier threads calling `reconcile_consumer_schedule()`, verifying strict `consumer-scheduler.lock` serialization (`max_active == 1`, `programmed == 1`).
5. `test_ac6_max_runtime_seconds_outer_and_split_boundaries`: Validates `CONSUMER_MAX_RUNTIME_SECONDS` config bounds (`0` disabled, negative/non-int error), outer-loop termination leaving remaining `PENDING` paper at `attempt_count=0` with `5h10m` baseline (no `delta=0` spin), and split-subbatch termination releasing the uncalled right split uncharged.
6. `test_due_trigger_probes_cooldown_preservation_and_short_retry`: Verifies due `next_run_at <= now_ms` still schedules `+60s` on `suspected_quota` / `network_pre_send`, early triggers during `suspected_quota` / `rate_limited` preserve short cooldowns, normal exit picks earlier `RETRY_WAIT` `next_retry_at`, and `MAX_PAPERS_PER_TRIGGER=1` advances to `5h10m` without spinning on `PENDING` jobs.
