# Phase 3 Verification Report — Strict Codex Driver, Marker Protocol & Profile Backfill

## Architecture & Implementation
- **Strict Codex CLI Driver (`ai/llm.py`)**:
  - Enforces `LLM_PROVIDER=codex`, absolute resolved `CODEX_CLI_PATH` and `CODEX_HOME`, `CODEX_MODEL=gpt-6-luna`, `CODEX_REASONING_EFFORT=max`, bounded `1 <= LLM_CALL_TIMEOUT <= 1800` (enforced at both config load and `run_codex_exec`), and a custom zero-retry OpenAI provider profile (`openai_no_retry`, forbidding built-in `openai`/`oss`/`azure`) validated inside `$CODEX_HOME/config.toml` (`wire_api="responses"`, `request_max_retries=0`, `stream_max_retries=0`, `requires_openai_auth=true` or `env_key`) and pinned on every invocation via `-c`.
  - Spawns Codex exclusively via `consumer.heartbeat.spawn_session_process()` (`start_new_session=True`), checks pre-send OpenAI credential presence (`auth.json` or `OPENAI_API_KEY`) when `requires_openai_auth=true`, registers/unregisters with `LeaseHeartbeat`, kills and reaps the session process group on `TimeoutExpired` (respecting `heartbeat_lost`), closes subprocess pipes in `finally`, refuses `-o` output text on any `rc != 0`, and classifies `--json` stdout event streams into structured `CodexError` without free-form stderr scraping.
  - **Legacy Cron & Pre-Cutover API Compatibility (`ai/llm_legacy.py`)**: Restored baseline `ai/llm_legacy.py` adapter (`provider`, `model_for`, `generate`, `generate_or_none`, `stats`, `describe`) and pointed `ai/local_enhance.py`, `ai/trend_tagger.py` (working with `PYTHONPATH` unset), and pre-cutover `deploy/api/server.py` at `llm_legacy` so the existing daily pipeline and Review endpoint remain intact until cutover.
  - **Upstream CLI Gate Note (`task1`, `B21`)**: Both `codex-cli 0.174.0` (`npm latest`) and `0.176.0-alpha.42` drop JSON `error.code` and `Retry-After` headers across 429 fixtures (see [phase-0.md](phase-0.md)). Accordingly, live `Retry-After` recovery from `codex-cli` output remains blocked pending a compatible CLI artifact, while headerless 429 uses the plan's exponential `900s`-floor fallback in isolated checks.
- **Startup Snapshot, Prompt, Profile Versioning & Strict 12+1 Marker Parser (`storage/config.py`, `consumer/config.py`, `ai/llm.py`)**:
  - `capture_profile_snapshot()` reads `research_focus.txt` once at startup and pins immutable `(analysis_profile, focus_text, focus_hash, prompt_version)` into `ConsumerConfig` so focus edits during startup or between batches never mix profiles or `input_hash` values within a trigger.
  - `compute_analysis_input_hash()` hashes canonical JSON of `{prompt_version, research_focus_hash, summary, title}` (no categories, no client text).
  - `build_analysis_prompt()` builds English marker-only prompts from SQLite `title` and `summary` plus normalized focus text.
  - `parse_analysis_markers()` enforces exact `@@ITEM 0..N-1@@` alignment, `@@DECISION@@` (`INCLUDE|EXCLUDE|UNCERTAIN`), integer `@@RELEVANCE@@` (`0..10`), and all 12 non-empty payload markers (`TLDR`, `MOTIVATION`, `METHOD`, `RESULT`, `CONCLUSION`, `RELEVANCE`, `TOPICS`, `CORE_PROBLEM`, `APPROACH`, `PERFORMANCE`, `ENGINEERING_VALUE`, `RELEVANCE_REASON`), verifying round-trip through `publisher.publisher.format_jsonl_record()`.
- **Explicit Profile Backfill (`producer/enqueue_profile_backfill.py`)**:
  - Runs preflight via `copy_sqlite_snapshot_verified()` before acquiring `producer.lock` (never `publish.lock`, never `initialize_database()`), failing cleanly on missing/cold or unmigrated/baseline DBs without creating `store.sqlite3` or lock files.
  - Executes `--dry-run` against a read-only temp snapshot under `producer.lock` (zero live writes), paginates `--batch-size` (default `200`) keyset transactions, inserts `PENDING` for unanalyzed `latest_version` rows, resets `FAILED`/`SUPERSEDED` jobs lacking results, and raises `BackfillPartialFailureError` (exit `2` with committed counts and `failed_batch`) on mid-run failure.
- **Consumer CLI Runner & Durable Cooldowns (`consumer/consumer.py`, `consumer/queue.py`)**:
  - Validates strict Codex config before claiming (even on an empty queue), wires `_make_default_codex_runner()` into `run_consumer_once()` and `main()`, routes account-level errors through `persist_attempt_outcome()` + `finalize_account_error()` (`compute_schedule_after_outcome()`, `rate_limit_until` 900s-floor exponential fallback, `quota_resume_at` 5h10m cooldown, `auth` -> `PENDING` + exit `3`), and cleans up omitted jobs and runner exceptions.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher producer consumer ai deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v tests/test_llm_and_backfill.py
# Exit code: 0 — 11 passed in 12.97s
```

### Automated Test Coverage (`tests/test_llm_and_backfill.py`)
1. `test_codex_config_validation_and_startup_profile`: Rejects `LLM_PROVIDER=claude`, missing/bare/non-executable `CODEX_CLI_PATH`, relative/missing `CODEX_HOME`, `CODEX_MODEL != gpt-6-luna`, `CODEX_REASONING_EFFORT != max`, `LLM_CALL_TIMEOUT` outside `1..1800`, built-in `CODEX_MODEL_PROVIDER=openai`, non-zero provider retries in `config.toml`, and mismatched `ANALYSIS_PROFILE` overrides.
2. `test_prompt_canonical_hash_and_strict_marker_parser`: Verifies category-free prompt & canonical input hash, multi-item 12+1 marker parsing + Publisher JSONL round-trip, and marker parser negatives.
3. `test_run_codex_exec_zero_retries_no_rc_nonzero_text_and_structured_errors`: Verifies pinned `-c` custom-provider args, `CODEX_HOME`, session isolation (`getpgid(pid) == pid`), exact single invocation on failure, rejection of `-o` text on `rc != 0`, `--json` error classifications, timeout `> 1800` rejection, pre-send missing-credential 0-launch guard, and `TimeoutExpired` session-group termination.
4. `test_profile_backfill_dry_run_date_range_reset_and_lock_isolation`: Verifies zero-write `--dry-run`, inclusive date filtering, `FAILED`/`SUPERSEDED` resets, idempotent repeats, CLI exit `0`/`2` checks, and concurrent execution while `publish.lock` is held.
5. `test_observe_arxiv_ids_writes_sidecars_and_detects_category_gain`: Verifies `scripts/observe_arxiv_ids.py` writes raw Atom XML + JSON sidecars and detects newly gained categories.
6. `test_consumer_main_end_to_end_via_fake_codex_cli_and_error_guards`: Exercises `python -m consumer.consumer --once` end-to-end against a fake CLI (`SUCCEEDED`, `llm_attempts='success'`, `analysis_results`, `publisher_dirty_dates`), `auth` rollback + exit `3`, and omitted-job `RETRY_WAIT` cleanup.
7. `test_real_codex_cli_loopback_zero_retries_and_missing_credentials`: Exercises real `codex 0.174.0` through `run_codex_exec()` against a counting loopback server (`1` POST on `503`, `1` POST on `429`, `1` POST on broken SSE stream, `0` POSTs on missing `env_key` and missing `auth.json`/`OPENAI_API_KEY`).
8. `test_backfill_cold_baseline_dry_run_partial_failure_and_1000_papers`: Verifies cold/baseline `--dry-run` creates zero files and exits `2`, mid-run batch-3 trigger fault reports `400` committed inserts across `2` batches with `failed_batch=3`, and `1,000`-paper backfill dry-run/enqueue/repeat passes.
9. `test_b18_durable_cooldowns_429_quota_and_second_trigger_zero_claims`: Verifies `429` sets `RETRY_WAIT`, `attempt_count=0`, `>=900s` `rate_limit_until`, `quota_resume_at IS NULL`, and blocks a second trigger with `0` claims/`0` CLI calls; verifies `quota_exhausted` sets `DEFERRED_QUOTA` and `5h10m` `quota_resume_at` with `0` claims/`0` CLI calls on re-trigger.
10. `test_b19_focus_edit_during_startup_and_between_batches_uses_snapshot`: Verifies editing `research_focus.txt` during startup recovery and between Batch 1 and Batch 2 commits both jobs under the startup snapshot's profile/hash, while a subsequent invocation picks up the new profile.
11. `test_b20_legacy_cron_scripts_and_api_review_adapter`: Verifies `ai/local_enhance.py --help` and `ai/trend_tagger.py --help` with `PYTHONPATH` unset plus `deploy/api/server.py` `ask()` and `ai/llm_legacy.py` (`generate`/`generate_or_none`) against stub `claude` and `codex` executables.
