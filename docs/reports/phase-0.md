# Phase 0 Verification Report

## Environment & Baseline Probes
- **Baseline Git Tag**: `refactor-baseline-022dc34` -> commit `022dc344c8b4acc8e3e383ef82611451a14ef817` (annotated tag)
- **Python**: `3.12.3` (`.venv/bin/python`)
- **SQLite**: `3.45.1` (`UPDATE ... RETURNING` and `json_each` verified)
- **Codex CLI**:
  - Installed version: `codex-cli 0.174.0` (`codex login status` -> `Logged in using ChatGPT`), `~/.codex/config.toml` configured with `model = "gpt-6-luna"`, `model_reasoning_effort = "max"`.
  - Agent-sandbox probe (default `~/.codex`):
    ```bash
    OUT=$(mktemp); codex exec -m gpt-6-luna -c 'model_reasoning_effort="max"' -s read-only --skip-git-repo-check --ephemeral --color never --json -o "$OUT" "Reply with exactly: OK"
    # Exit code: 1 (Permission denied os error 13 on /home/ubuntu/.codex/tmp/arg0-linux/)
    ```
  - Runnable loopback HTTP 429 & missing-credential fixture (`codex-cli 0.174.0`, isolated temp `CODEX_HOME`, `wire_api = "responses"`, `env_key = "CODEX_FIXTURE_TOKEN"`, `request_max_retries = 0`, `stream_max_retries = 0`, loopback proxy vars cleared):
    ```python
    .venv/bin/python - <<'PY'
    import json, os, subprocess, tempfile, threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    for label, hdr in [
        ("retry_after_int", {"Retry-After": "86400"}),
        ("retry_after_http_date", {"Retry-After": "Wed, 09 Dec 2026 12:00:00 GMT"}),
        ("retry_after_absent", {}),
        ("missing_cred", None),
    ]:
        posts = [0]
        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                posts[0] += 1
                body = json.dumps({"error": {"message": "fixture diagnostic", "code": "fixture429_unique"}}).encode()
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                for k, v in (hdr or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)
            def log_message(self, *a):
                pass
        srv = HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        with tempfile.TemporaryDirectory(prefix="codex-probe-") as td:
            os.chmod(td, 0o700)
            open(os.path.join(td, "config.toml"), "w").write(
                'model = "gpt-6-luna"\nmodel_reasoning_effort = "max"\nmodel_provider = "fixture_local"\n\n'
                '[model_providers.fixture_local]\nname = "Fixture Local"\n'
                f'base_url = "http://127.0.0.1:{srv.server_port}/v1"\n'
                'wire_api = "responses"\nenv_key = "CODEX_FIXTURE_TOKEN"\n'
                'request_max_retries = 0\nstream_max_retries = 0\n'
            )
            env = os.environ.copy()
            for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
                env.pop(k, None)
            env["NO_PROXY"] = "127.0.0.1,localhost"
            env["CODEX_HOME"] = td
            if hdr is None:
                env.pop("CODEX_FIXTURE_TOKEN", None)
            else:
                env["CODEX_FIXTURE_TOKEN"] = "fixture-dummy-key"
            proc = subprocess.run(
                ["codex", "exec", "--skip-git-repo-check", "--ephemeral", "--json", "--sandbox", "read-only", "Reply with PONG"],
                env=env, capture_output=True, text=True, timeout=30,
            )
        srv.shutdown(); srv.server_close()
        combined = proc.stdout + proc.stderr
        print(json.dumps({
            "case": label, "posts": posts[0], "rc": proc.returncode,
            "has_429": "429" in combined, "has_code": "fixture429_unique" in combined,
            "has_retry_int": "86400" in combined, "has_retry_date": "09 Dec 2026" in combined,
            "stdout_head": proc.stdout.strip().splitlines()[:6],
        }))
    PY
    ```
    Observed output from the fixture run:
    ```json
    {"case": "retry_after_int", "posts": 1, "rc": 1, "has_429": true, "has_code": false, "has_retry_int": false, "has_retry_date": false, "stdout_head": ["{\"type\":\"thread.started\",\"thread_id\":\"01a25591-308c-73b3-84f6-85f92439876c\"}", "{\"type\":\"turn.started\"}", "{\"type\":\"error\",\"message\":\"exceeded retry limit, last status: 429 Too Many Requests\"}", "{\"type\":\"turn.failed\",\"error\":{\"message\":\"exceeded retry limit, last status: 429 Too Many Requests\"}}"]}
    {"case": "retry_after_http_date", "posts": 1, "rc": 1, "has_429": true, "has_code": false, "has_retry_int": false, "has_retry_date": false, "...": "same stripped 429 error/turn.failed event"}
    {"case": "retry_after_absent", "posts": 1, "rc": 1, "has_429": true, "has_code": false, "has_retry_int": false, "has_retry_date": false, "...": "same stripped 429 error/turn.failed event"}
    {"case": "missing_cred", "posts": 0, "rc": 1, "has_429": false, "has_code": false, "has_retry_int": false, "has_retry_date": false, "stdout_head": ["{\"type\":\"thread.started\",\"thread_id\":\"01a25591-3fec-7a33-b004-4f06fad9a302\"}", "{\"type\":\"turn.started\"}", "{\"type\":\"error\",\"message\":\"Missing environment variable: `CODEX_FIXTURE_TOKEN`.\"}", "{\"type\":\"turn.failed\",\"error\":{\"message\":\"Missing environment variable: `CODEX_FIXTURE_TOKEN`.\"}}"]}
    ```
  - Host & blocker status (`task1` / `task8` / `task13`):
    - Round 0 host probe (reviewer) confirmed `codex exec --ephemeral --json --sandbox read-only -m gpt-6-luna -c 'model_reasoning_effort="max"'` returned `PONG` + `turn.completed` (exit `0`).
    - On installed `codex-cli 0.174.0`, 429 JSON error codes (`fixture429_unique`) and both `Retry-After` formats are stripped from stdout/stderr. Before accepting `task8`/`task13`, a compatible CLI artifact whose structured output surfaces status, error code, and `Retry-After` presence/value (with agreed fallback cooldown when upstream headers are genuinely absent) must be pinned and both this fixture and a real Luna/Max call must be re-verified under the systemd service user (`open`).
- **Live arXiv API Probe**:
  - Probe command executed via `.venv/bin/python`:
    ```python
    client = arxiv.Client(page_size=5, delay_seconds=3.0, num_retries=2)
    # 1) cat:cs.LG AND submittedDate:[202612010000 TO 202612032359]
    #    -> returned 2612.06649v1 (published 2026-12-03T23:52:41+00:00, updated 2026-12-03T23:52:41+00:00)
    # 2) cat:cs.LG AND lastUpdatedDate:[202612010000 TO 202612032359]
    #    -> returned 2612.02058v2 (published 2026-12-01T15:37:03+00:00, updated 2026-12-07T17:58:43+00:00)
    # 3) cat:cs.LG (sortBy=LastUpdatedDate, sortOrder=Descending)
    #    -> returned 2612.11716v1, 2612.11710v1 in descending updated order
    ```
  - Additional Reviewer arXiv probe findings (from Round 0 & Round 1 Reviews):
    - `cat:cs.AI AND lastUpdatedDate:[202612010000 TO 202612032359]` also returned out-of-range `2612.02058v2` (`updated` `2026-12-07T17:58:43Z`).
    - Descending `LastUpdatedDate` pagination at offsets `0` and `5` returned distinct 5-entry pages including cross-listed papers (`2610.37647v2` with primary `cs.LG`).
    - Minute-bound boundary test: `[202612032335 TO 202612032335]` returned `0` results, whereas `[202612032335 TO 202612032336]` returned entries at `23:35:16Z` and `23:35:55Z`.
  - Conclusion: Observed `lastUpdatedDate:[...]` range-filter results are unreliable because entries whose `updated` timestamp lies outside the requested window were returned (leaving server-side semantics unverified). Phase 1 Producer (`task5`) selects the **planned fallback branch**: windowed `submittedDate` queries (with non-empty minute spans & 60s overlap) plus an unfiltered `sortBy=LastUpdatedDate` descending scan stopping strictly `< target_lower_bound`.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no
# Exit code: 0 — 23 passed in 6.57s

git diff --check
# Exit code: 0

grep -rnE "AC-[0-9]+|Milestone|Phase [0-9]" storage/ publisher/ deploy/api/store.py deploy/api/server.py scripts/migrate_jsonl_to_db.py tests/ || echo "CLEAN"
# Output: CLEAN
```

### Summary of Verified Behaviors & Fixture Matrix
1. **Database Initialization, Nested Permissions & Migration (`storage/migrate.py`, `storage/db.py`, `storage/locks.py`)**:
   - `conn()` enforces SQLite `>= 3.35`, sets `busy_timeout=15000`, `foreign_keys=ON`, `cache_size=-16000`, `mmap_size=0`, `temp_store=1` (FILE), executes zero DDL/migration, and rejects uninitialized DBs (`DatabaseNotInitializedError`).
   - `ensure_private_dir_tree()` creates missing directory components from the nearest existing ancestor with `0o700` before descending, preserving pre-existing `0o750` ancestors while setting exact `0o700` on `$ARXIV_STORE_DIR` and `0o600` (with `try/finally` fd close around `os.fchmod`) on `store.sqlite3`, `-wal`/`-shm`, and lockfiles (`schema_migration.lock`, `publish.lock`) even under `umask 0o777` across two non-root startups and nested explicit `--db-path`. `verify_store_permissions()` rejects non-exact directory (`!= 0o700`) or file (`!= 0o600`) modes.
   - Isolated migration fixtures verified under `pytest` (`tmp_path` stores):
     - **Fresh DB** (`var/store.sqlite3`): `CREATE` across all target tables, WAL enabled, invalid `analysis_jobs.status` and NULL `llm_attempts.batch_id` rejected (`IntegrityError`).
     - **Tagged baseline `022dc34`** (`baseline_var/store.sqlite3` seeded via `git show refactor-baseline-022dc34:deploy/api/store.py`): `marks` & `reviews` `REBUILD`, queue tables `CREATE`, `marks` FKs removed (`[]`), `vN` IDs normalized & deduplicated (`marks_merged`, `reviews_merged`), `LEGACY_REC` normalized in `recommend` & `sections`, identical schema vs reference DB.
     - **Older handwritten schema** (`old.sqlite3`): `papers`, `analysis_jobs`, `llm_attempts`, `reviews` `REBUILD`; `papers_backfilled`, `source_backfilled`, `batch_id_backfilled`, `reviews` merge, and IDs preserved.
     - **Partial queue schema** (`var/store.sqlite3`): `sqlite_sequence` high-water marks preserved (`analysis_jobs` `seq=120` with `MAX(job_id)=100` -> next `121`; `llm_attempts` `seq=550` with `MAX(attempt_id)=501` -> next `551`), orphan `job_id=9999` preserved (`before == after == 1`), and suffixed `review_inflight` composite keys (`2401.00002v1`, `2401.00002v2`) retained with distinct `request_id` UUIDs.
     - **Drifted & case-variant displaced indexes**: `idx_papers_date` moved to `marks`, `IDX_PAPERS_DATE` moved to `extra_tbl`, `idx_marks_user_time` sort order `ASC` -> all repaired via `ALTER` with case-insensitive global drop + quoted identifiers (`_validate_target_schema == []`).
     - **Negative / rollback faults**: Orphan `paper_versions` row (`'9999.99999'`) triggers `MigrationError: PRAGMA foreign_key_check failed` and full rollback (`target_schema_version` stays `'0'`, dropped `idx_papers_date` remains absent, same migration connection confirms `PRAGMA foreign_keys == 1` prior to `close()`); disagreeing `(id=10, attempt_id=11)`, NULL/duplicate `attempt_id`s, nullable interior `analysis_jobs.job_id` `(1, NULL, 10)`, duplicate `job_id`s, and type-mismatched text `llm_attempts.job_id='100'` all abort with exact source `rowid` diagnostics leaving original rows & `schema_meta` untouched.
2. **API Startup & Store Fixes (`deploy/api/server.py`, `deploy/api/store.py`)**:
   - `deploy/api/server.py` calls `store.initialize_database()` once at startup (forwarding explicit `store_dir`) while keeping request-time `store.conn()` DDL-free; verified via `--users`, `--import-reviews`, and HTTP `/api/health` + `/api/marks` against fresh and tagged-baseline (`022dc34`) DBs.
   - Fixed `import_reviews_json` missing `lang` argument, normalized `vN`-suffixed IDs to base IDs across `mark_put`/`mark_delete`/`review_put`/`review_get`/`review_all`, and verified orphan mark deletion succeeds without `papers` FKs.
3. **Legacy Import, Snapshot Helper & Minimal Publisher (`storage/legacy_import.py`, `storage/jsonl.py`, `storage/db.py`, `publisher/publisher.py`)**:
   - Shared `storage/jsonl.py` streams LF-delimited bytes with strict per-line UTF-8 decoding (reporting file, line number, and extractable `id` on UTF-8 errors), preserves non-JSON whitespace so leading `U+0085` fails just like `js/app.js` / `js/statistic.js`, enforces `\A...\Z` pattern anchors (no trailing-newline bypass), rejects `NaN`/`Infinity`, invalid calendar dates (`2026-02-30`), and signed 64-bit out-of-range integers (`1 << 63`), while allowing absent `AI` with empty core defaults.
   - `_stage_input_files` streams validated rows in order into disk-backed SQLite `staged_rows` and tracks distinct IDs in `seen_ids`; `_apply_staged_rows_to_connection` then applies `staged_rows` sequentially (`ORDER BY seq ASC`) inside one write transaction where duplicate skipping and `(arxiv_id, version)` content-hash conflict detection occur. `staged_rows.relevance` carries no `REAL` affinity coercion so signed 64-bit integer `9007199254740993`, float `8.75`, and `NULL` store and rebuild losslessly. `report.warnings` is bounded (`MAX_REPORT_WARNINGS = 50` + `warnings_suppressed`).
   - `copy_sqlite_snapshot_verified()` rejects destination paths aliasing the source DB parent (`ValueError`), handles vanished `-wal`/`-shm` (`FileNotFoundError`) on last-close checkpoints when source generation changed (`main_copy_calls == 2`), succeeds on cold and orphan-WAL copies, cleans partial temp files and fails cleanly on repeated instability (`max_attempts`), and `import_legacy_jsonl(..., dry_run=True)` requires an initialized DB and opens only the temp snapshot copy (zero writes to `$ARXIV_STORE_DIR`).
   - Preserves original `AI` keys under `payload_json.AI` and ordered `categories` (`categories[0] == primary_category`) across 1,050 legacy `version=0` (`content_source='legacy_inferred'`) rows on full round-trip.
   - `rebuild_all_from_db()` pre-validates `assets/file-list.txt` and all planned public report destinations (rejecting directories/non-regular paths before any replacement), uses `publish.lock` on `resolved_store_dir`, stages exclusively (`O_CREAT|O_EXCL`), replaces in JSONL → manifest → prune → conditional dirty/marker cleanup order, preserves valid `*_AI_enhanced_Chinese.jsonl` entries, ignores impossible calendar filenames (`2026-02-30`), and preserves all existing public bytes, manifest, dirty dates, and `publisher_rebuild_pending` on any validation failure.
   - **Open Real-Data Gate (`DEC-2` / `task4`)**: Sanitized production `store.sqlite3`, `data/*.jsonl`, and `assets/file-list.txt` are absent from the repository; shadow migration, live Retention cases, and live Producer timer verification remain open until `DEC-2` artifacts are provisioned.
