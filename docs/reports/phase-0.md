# Phase 0 Verification Report

## Environment & Baseline Probes
- **Baseline Git Tag**: `refactor-baseline-022dc34` -> commit `022dc344c8b4acc8e3e383ef82611451a14ef817` (annotated tag)
- **Python**: `3.12.3` (`.venv/bin/python`)
- **SQLite**: `3.45.1` (`UPDATE ... RETURNING` and `json_each` verified)
- **Codex CLI**:
  - Installed version: `codex-cli 0.174.0` (`codex login status` -> `Logged in using ChatGPT`), `~/.codex/config.toml` configured with `model = "gpt-6-luna"`, `model_reasoning_effort = "max"`.
  - Agent-sandbox probe:
    ```bash
    OUT=$(mktemp); codex exec -m gpt-6-luna -c 'model_reasoning_effort="max"' -s read-only --skip-git-repo-check --ephemeral --color never --json -o "$OUT" "Reply with exactly: OK"
    # Exit code: 1 (Permission denied os error 13 on /home/ubuntu/.codex/tmp/arg0-linux/)
    ```
  - Reviewer host-side / local-endpoint probe findings (from Round 0 & Round 1 Reviews):
    - Isolated `codex exec --ephemeral --json --sandbox read-only -m gpt-6-luna -c 'model_reasoning_effort="max"'` returned `PONG`, `turn.completed`, exit `0`.
    - Local Responses endpoint fixture (`codex-cli 0.174.0`, isolated `CODEX_HOME`, zero retries): missing credential exited `1` with zero HTTP `POST` requests (`missing bearer or basic authentication`); HTTP `429` fixtures (`Retry-After: 86400`, HTTP-date `Retry-After`, and absent `Retry-After`) sent 1 `POST` and exited `1` (`error`, `turn.failed`), stripping both error code and `Retry-After` from stdout/stderr.
    - Blocker status for consumer/CLI execution (`task8`/`task13`): requires a Codex CLI build or sanctioned output stream exposing HTTP status/error code/`Retry-After` (or an agreed fallback) plus verification under the live systemd service user environment.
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
    - `cat:cs.AI AND lastUpdatedDate:[202612010000 TO 202612032359]` similarly returned `2612.02058v2` (`updated` `2026-12-07T17:58:43Z`).
    - Descending `LastUpdatedDate` pagination at offsets `0` and `5` returned distinct 5-entry pages including cross-listed papers (`2610.37647v2` with primary `cs.LG`).
    - Minute-bound boundary test: `[202612032335 TO 202612032335]` returned `0` results, whereas `[202612032335 TO 202612032336]` returned entries at `23:35:16Z` and `23:35:55Z`.
  - Conclusion: arXiv's `lastUpdatedDate:[...]` range filter filters by submission date rather than update date (`updated` fell outside `[2026-12-01, 2026-12-03]`). Phase 1 Producer (`task5`) selects the **fallback branch**: windowed `submittedDate` queries (with non-empty minute spans & overlap) plus an unfiltered `sortBy=LastUpdatedDate` descending scan stopping strictly `< target_lower_bound`.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no
# Exit code: 0 — 22 passed in 6.22s

git diff --check
# Exit code: 0

grep -rnE "AC-[0-9]+|Milestone|Phase [0-9]" storage/ publisher/ deploy/api/store.py deploy/api/server.py scripts/migrate_jsonl_to_db.py tests/ || echo "CLEAN"
# Output: CLEAN
```

### Summary of Verified Behaviors
1. **Database Initialization, Permissions & Migration (`storage/migrate.py`, `storage/db.py`, `storage/locks.py`)**:
   - `conn()` enforces SQLite `>= 3.35`, sets `busy_timeout=15000`, `foreign_keys=ON`, `cache_size=-16000`, `mmap_size=0`, `temp_store=1` (FILE), executes zero DDL/migration, and rejects uninitialized DBs (`DatabaseNotInitializedError`).
   - `initialize_database()` acquires `schema_migration.lock` under `resolved_store_dir` (`os.fchmod(fd, 0o600)` works even under `umask 0o777`), enforces `0o700` on `$ARXIV_STORE_DIR` (without rewriting unrelated `--db-path` parent directory modes) and `0o600` on `store.sqlite3` (and `-wal`/`-shm` sidecars) under `umask 022`, and `verify_store_permissions()` rejects any non-exact mode (`!= 0o700` dir / `!= 0o600` files).
   - Migration detects `CREATE`/`ALTER`/`REBUILD`, drops displaced or drifted indexes globally before table changes, inspects full normalized index SQL (`WHERE` predicates, sort order, column changes) so index-only drift resolves via `ALTER` (including on `marks`/`reviews`), validates existing table SQL prefix before allowing `ALTER`, backfills `review_inflight.request_id` with distinct UUIDs + `UNIQUE(request_id)` while preserving raw `(user, arxiv_id, mode, lang)` keys without collapsing `vN` suffixes, rejects NULL/non-int/disagreeing/duplicate `llm_attempts.(id, attempt_id)` pairs with source `rowid`s, preserves `job_id`/`attempt_id` identity, `(attempt_id, job_id)` associations, and `sqlite_sequence` high-water marks in both `analysis_jobs` and `llm_attempts`, migrates genuine tagged-baseline (`022dc34`) backup DBs identically to fresh target DBs, removes `marks` FKs, normalizes `marks.id`/`reviews.id` to base IDs, applies `LEGACY_REC` on both `reviews.recommend` and `reviews.sections`, runs structural + `PRAGMA foreign_key_check` + `PRAGMA integrity_check` before `COMMIT`, and rolls back cleanly with `PRAGMA foreign_keys=ON` restored on real FK failures.
2. **API Startup & Store Fixes (`deploy/api/server.py`, `deploy/api/store.py`)**:
   - `deploy/api/server.py` calls `store.initialize_database()` once at startup (forwarding explicit `store_dir`) before `_cli()` dispatch or HTTP server bind while keeping request-time `store.conn()` DDL-free; verified via `--users`, `--import-reviews`, and HTTP `/api/health` + `/api/marks` against both fresh and tagged-baseline (`022dc34`) DBs.
   - Fixed `import_reviews_json` missing `lang` argument, normalized `vN`-suffixed IDs to base IDs across `mark_put`/`mark_delete`/`review_put`/`review_get`/`review_all`, and verified orphan mark deletion succeeds without `papers` FKs.
3. **Legacy Import & Minimal Publisher (`storage/legacy_import.py`, `storage/jsonl.py`, `publisher/publisher.py`)**:
   - Unified strict UTF-8 streaming validation (`storage/jsonl.py`, shared by importer and Publisher) using `\A...\Z` pattern anchors (no trailing-newline bypass), rejecting `NaN`/`Infinity`, invalid calendar dates (e.g. `2026-02-30`), and missing publishable fields while allowing absent `AI` with empty core defaults.
   - `import_legacy_jsonl` requires an initialized DB even on `--dry-run`, copies DB + `-wal` + `-shm` via `copy_sqlite_snapshot_verified` (retrying on concurrent checkpoint/stat drift, zero writes to `$ARXIV_STORE_DIR` on dry-run), stages deduplicated rows in disk-backed SQLite without re-reading public files, and bounds `report.warnings` (`MAX_REPORT_WARNINGS = 50` + `warnings_suppressed`).
   - Preserves original `AI` object verbatim under `payload_json.AI` (alongside flat representation compatibility), preserves exact numeric `relevance_score` (including floats such as `8.75`), checks `(arxiv_id, version)` `content_hash` before modifying `papers` or inserting `analysis_results` (skipping conflicting rows completely with file/line/id/version diagnostics), imports 1,050 legacy rows at `version=0` (`content_source='legacy_inferred'`), and verifies all 1,050 rows round-trip identically via `rebuild_all_from_db()` including ordered `categories` (`categories[0] == primary_category`).
   - `rebuild_all_from_db()` validates all existing calendar-valid managed English JSONL files fail-closed under `publish.lock` on `resolved_store_dir`, stages `.tmp-file-list.txt` before the first public rename, validates Chinese manifest UTF-8 and valid dates via `is_valid_date_str` (`\A...\Z`), preserves valid `*_AI_enhanced_Chinese.jsonl` manifest entries, and ignores impossible calendar filenames (e.g. `2026-02-30_AI_enhanced_English.jsonl`).
   - Real production backup shadow migration remains queued on `DEC-2` (no production `store.sqlite3` or `data/*.jsonl` exists in git checkout).
