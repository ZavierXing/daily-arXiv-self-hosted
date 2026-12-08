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
  - Reviewer host-side / local-endpoint probe findings (from Round 0 Review M3):
    - Isolated `codex exec --ephemeral --json --sandbox read-only -m gpt-6-luna -c 'model_reasoning_effort="max"'` returned `PONG`, `turn.completed`, exit `0`.
    - Local Responses endpoint fixture with HTTP 429 + `Retry-After` emitted `error` and `turn.failed` (exit `1`), stripping the HTTP error body/code and `Retry-After` header from stdout/stderr. Therefore, before accepting `task8`/`task13`, a Codex CLI build or wrapper contract that surfaces sanitized HTTP status, error code, and `Retry-After` metadata (or confirmed upstream behavior + fallback) must be verified.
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
  - Conclusion: arXiv's `lastUpdatedDate:[...]` range filter filters by submission date rather than update date (`updated` fell outside `[2026-12-01, 2026-12-03]`). Phase 1 Producer (`task5`) selects the **fallback branch**: windowed `submittedDate` queries (with minute-bound coverage & 60s overlap) plus an unfiltered `sortBy=lastUpdatedDate` descending scan stopping strictly `< target_lower_bound`.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v
# Exit code: 0 — 20 passed in 5.18s

git diff --check
# Exit code: 0
```

### Summary of Verified Behaviors
1. **Database Initialization, Permissions & Migration (`storage/migrate.py`, `storage/db.py`, `storage/locks.py`)**:
   - `conn()` enforces SQLite `>= 3.35`, sets `busy_timeout=15000`, `foreign_keys=ON`, `cache_size=-16000`, `mmap_size=0`, `temp_store=1` (FILE), executes zero DDL/migration, and rejects uninitialized DBs (`DatabaseNotInitializedError`).
   - `initialize_database()` acquires `schema_migration.lock`, enforces `0o700` on `$ARXIV_STORE_DIR` and `0o600` on `store.sqlite3` (and `-wal`/`-shm` sidecars) under `umask 022`, and `verify_store_permissions()` rejects loose permissions (`0o755`/`0o644`).
   - Migration detects `CREATE`/`ALTER`/`REBUILD`, inspects full normalized index SQL (`WHERE` predicates, sort order, column changes) to recreate drifted indexes, validates existing table SQL prefix before allowing `ALTER`, backfills `review_inflight.request_id` with distinct UUIDs + `UNIQUE(request_id)`, preserves `job_id`/`attempt_id` identity and `sqlite_sequence` high-water marks in both `analysis_jobs` and `llm_attempts`, reports conflicting `(id, attempt_id)` pairs, migrates genuine tagged-baseline (`022dc34`) backup DBs identically to fresh target DBs, removes `marks` FKs, normalizes `marks.id`/`reviews.id` to base IDs, applies `LEGACY_REC` on both `reviews.recommend` and `reviews.sections`, runs structural + `PRAGMA foreign_key_check` + `PRAGMA integrity_check` before `COMMIT`, and rolls back cleanly with `PRAGMA foreign_keys=ON` restored on real FK failures.
2. **API Startup & Store Fixes (`deploy/api/server.py`, `deploy/api/store.py`)**:
   - `deploy/api/server.py` calls `store.initialize_database()` once at startup before `_cli()` dispatch or HTTP server bind while keeping request-time `store.conn()` DDL-free; verified via `--users`, `--import-reviews`, and HTTP `/api/health` + `/api/marks` against both fresh and tagged-baseline (`022dc34`) DBs.
   - Fixed `import_reviews_json` missing `lang` argument, normalized `vN`-suffixed IDs to base IDs across `mark_put`/`mark_delete`/`review_put`/`review_get`/`review_all`, and verified orphan mark deletion succeeds without `papers` FKs.
3. **Legacy Import & Minimal Publisher (`storage/legacy_import.py`, `publisher/publisher.py`)**:
   - Unified streaming validation (`--dry-run` and real import) using disk-backed staging (`O(1)` Python RAM, zero writes to `$ARXIV_STORE_DIR` on dry-run), rejecting malformed JSON, invalid calendar dates (e.g. `2026-02-30`), and missing publishable fields before touching the store.
   - Preserves original `AI` object verbatim under `payload_json.AI` (alongside flat representation compatibility), preserves exact numeric `relevance_score` (including floats such as `8.75`), checks `(arxiv_id, version)` `content_hash` before modifying `papers` or inserting `analysis_results` (skipping conflicting rows completely with file/line/id/version diagnostics), imports 1,050 legacy rows at `version=0` (`content_source='legacy_inferred'`), and verifies all 1,050 rows round-trip identically via `rebuild_all_from_db()` including ordered `categories` (`categories[0] == primary_category`).
   - `rebuild_all_from_db()` validates all existing calendar-valid managed English JSONL files fail-closed under `publish.lock` before replacing or pruning any public file, manifest, dirty row, or rebuild marker; impossible calendar filenames (e.g. `2026-02-30_AI_enhanced_English.jsonl`) are not pruned; valid `*_AI_enhanced_Chinese.jsonl` manifest entries are preserved.
   - Real production backup shadow migration remains queued on `DEC-2` (no production `store.sqlite3` or `data/*.jsonl` exists in git checkout).
