# Phase 3 Verification Report — Strict Codex Driver, Marker Protocol & Profile Backfill

## Architecture & Implementation
- **Strict Codex CLI Driver (`ai/llm.py`)**:
  - Enforces `LLM_PROVIDER=codex`, explicitly pinned executable `CODEX_CLI_PATH`, existing `CODEX_HOME` directory, `CODEX_MODEL=gpt-6-luna`, `CODEX_REASONING_EFFORT=max`, and `LLM_CALL_TIMEOUT=1800` with zero internal retries and zero `claude` fallback.
  - Spawns Codex exclusively via `consumer.heartbeat.spawn_session_process()` (`start_new_session=True`), registers/unregisters with `LeaseHeartbeat`, kills and reaps the session process group on `TimeoutExpired`, refuses to accept `-o` output text on any `rc != 0`, and classifies `--json` stdout event streams into structured `CodexError` (`auth`, `rate_limited`, `quota_exhausted`, `service_unavailable`, `network_pre_send`, `batch_context_limit`/`paper_context_limit`, `batch_output_limit`/`paper_output_limit`, `timeout`, `unknown`) without free-form stderr scraping.
  - **Upstream CLI Gate Note (`task1`)**: `codex-cli 0.174.0` (`npm latest: 0.174.0`) drops JSON `error.code` and `Retry-After` headers across 429 fixtures (see [phase-0.md](phase-0.md)). Accordingly, live `Retry-After` recovery from `codex-cli` output remains blocked pending a compatible CLI artifact and target service-user verification (`task9` live 10-paper gate follows).
- **Prompt, Profile Versioning & Strict 12+1 Marker Parser (`ai/llm.py`)**:
  - `validate_startup_profile_and_focus()` validates `ANALYSIS_PROFILE` against `BASE_ANALYSIS_PROFILE__p{PROMPT_VERSION}__f{RESEARCH_FOCUS_HASH[:32]}` and loads normalized `research_focus.txt`.
  - `compute_analysis_input_hash()` hashes canonical JSON of `{prompt_version, research_focus_hash, summary, title}` (no categories, no client text).
  - `build_analysis_prompt()` builds English marker-only prompts from SQLite `title` and `summary` plus normalized focus text.
  - `parse_analysis_markers()` enforces exact `@@ITEM 0..N-1@@` alignment, `@@DECISION@@` (`INCLUDE|EXCLUDE|UNCERTAIN`), integer `@@RELEVANCE@@` (`0..10`), and all 12 non-empty payload markers (`TLDR`, `MOTIVATION`, `METHOD`, `RESULT`, `CONCLUSION`, `RELEVANCE`, `TOPICS`, `CORE_PROBLEM`, `APPROACH`, `PERFORMANCE`, `ENGINEERING_VALUE`, `RELEVANCE_REASON`), verifying round-trip through `publisher.publisher.format_jsonl_record()`.
- **Explicit Profile Backfill (`producer/enqueue_profile_backfill.py`)**:
  - Acquires ONLY `producer.lock` (never `publish.lock`), validates `ANALYSIS_PROFILE` and inclusive `--from-date`/`--to-date`, supports `--dry-run` (zero writes) and `--batch-size` (default `200` keyset-paginated transactions), inserts `PENDING` for unanalyzed `latest_version` rows, resets `FAILED`/`SUPERSEDED` jobs lacking `analysis_results`, and skips existing results or active/succeeded jobs.
- **Consumer CLI Runner Wiring (`consumer/consumer.py`)**:
  - Wires `_make_default_codex_runner()` into `run_consumer_once()` and `main()` (`--once`), handling `JobSuccessOutput`, `JobFailureOutput`, account-level rollback (`auth` -> `PENDING` + exit `3`), omitted-job recovery (`fail_job`), and non-account runner exception cleanup.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher producer consumer ai deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no
# Exit code: 0 — 53 passed in 164.88s (6 in tests/test_llm_and_backfill.py)
```

### Automated Test Coverage (`tests/test_llm_and_backfill.py`)
1. `test_codex_config_validation_and_startup_profile`: Rejects `LLM_PROVIDER=claude`, missing/non-executable `CODEX_CLI_PATH`, missing `CODEX_HOME`, `CODEX_REASONING_EFFORT != max`, `LLM_CALL_TIMEOUT <= 0`, and mismatched `ANALYSIS_PROFILE` overrides.
2. `test_prompt_canonical_hash_and_strict_marker_parser`: Verifies category-free prompt & canonical input hash, multi-item 12+1 marker parsing + Publisher JSONL round-trip, and rejections for missing markers, duplicate items, 4/5 items, out-of-range/float relevance, invalid decision, empty `@@PERFORMANCE@@`, and unknown markers.
3. `test_run_codex_exec_zero_retries_no_rc_nonzero_text_and_structured_errors`: Uses a pinned executable fake `codex` CLI to verify explicit `CODEX_HOME`, session isolation (`getpgid(pid) == pid`), exact single invocation on failure (zero retries), rejection of `-o` text on `rc != 0`, `--json` error classifications (`503`, `429`, `401`, missing-credential pre-send, `insufficient_quota`, `context_length_exceeded`), and `TimeoutExpired` session-group termination.
4. `test_profile_backfill_dry_run_date_range_reset_and_lock_isolation`: Verifies zero-write `--dry-run`, inclusive date filtering, `FAILED`/`SUPERSEDED` resets, idempotent repeats, CLI exit `0`/`2` checks, and concurrent execution while `publish.lock` is held in another thread.
5. `test_observe_arxiv_ids_writes_sidecars_and_detects_category_gain`: Verifies `scripts/observe_arxiv_ids.py` writes raw Atom XML + JSON sidecars and detects newly gained categories across consecutive observations.
6. `test_consumer_main_end_to_end_via_fake_codex_cli_and_error_guards`: Exercises `python -m consumer.consumer --once` end-to-end against a fake CLI (`SUCCEEDED`, `llm_attempts='success'`, `analysis_results`, `publisher_dirty_dates`), `auth` rollback + exit `3`, and omitted-job `RETRY_WAIT` cleanup.
