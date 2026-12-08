# Phase 0 Verification Report

## Environment & Baseline Probes
- **Baseline Git Tag**: `refactor-baseline-022dc34` -> commit `022dc344c8b4acc8e3e383ef82611451a14ef817` (annotated tag)
- **Python**: `3.12.3` (`.venv/bin/python`)
- **SQLite**: `3.45.1` (`UPDATE ... RETURNING` and `json_each` verified)
- **Codex CLI**: `codex-cli 0.174.0` (`Logged in using ChatGPT`), `~/.codex/config.toml` configured with `model = "gpt-6-luna"`, `model_reasoning_effort = "max"`. Note: executing `codex exec` from inside the restricted agent sandbox hit `Permission denied (os error 13)` on `/home/ubuntu/.codex/tmp/arg0-linux/`; direct host execution outside the restricted sandbox is required for live Codex calls (see Phase 3 / Phase 8).
- **Live arXiv API Probe**:
  - `submittedDate:[202612010000 TO 202612032359]` returned papers submitted inside the exact UTC range (`2026-12-03T23:52:41+00:00`, `2026-12-03T23:40:05+00:00`).
  - `lastUpdatedDate:[202612010000 TO 202612032359]` returned papers with `updated=2026-12-07T17:58:43+00:00` and `published=2026-12-01` — proving arXiv's `lastUpdatedDate` range query filters by submission date rather than update date. Phase 1 Producer must therefore use the **fallback branch** (`submittedDate` windowed queries + `sortBy=lastUpdatedDate` descending scan down to `< target_lower_bound`).

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v
# Exit code: 0 — 13 passed in 1.14s
```

### Summary of Verified Behaviors
1. **Database Initialization & Migration (`storage/migrate.py`, `storage/db.py`, `storage/locks.py`)**:
   - `conn()` enforces SQLite `>= 3.35`, sets `busy_timeout=15000`, `foreign_keys=ON`, `cache_size=-16000`, `mmap_size=0`, `temp_store=1` (FILE), executes zero DDL/migration, and rejects uninitialized DBs (`DatabaseNotInitializedError`).
   - `initialize_database()` acquires `schema_migration.lock`, detects `CREATE`/`ALTER`/`REBUILD` per table, preserves `job_id`/`attempt_id` identity and `sqlite_sequence` high-water marks (`seq >= 120` preserved when surviving `MAX(job_id) == 100`), removes `marks` FKs, normalizes `marks.id`/`reviews.id` to base IDs, applies `LEGACY_REC` on both `reviews.recommend` and `reviews.sections`, runs structural + `PRAGMA foreign_key_check` + `PRAGMA integrity_check` before `COMMIT`, and rolls back cleanly with `PRAGMA foreign_keys=ON` restored on failure.
2. **API Store Fixes (`deploy/api/store.py`)**:
   - Fixed `import_reviews_json` missing `lang` argument, normalized `vN`-suffixed IDs to base IDs across `mark_put`/`mark_delete`/`review_put`/`review_get`/`review_all`, and verified orphan mark deletion succeeds without `papers` FKs.
3. **Legacy Import & Minimal Publisher (`storage/legacy_import.py`, `publisher/publisher.py`)**:
   - Imported 1,050 legacy JSONL rows under `legacy_import_v1` at `version=0` (`content_source='legacy_inferred'`), rebuilt all 1,050 rows via `rebuild_all_from_db()` with exact field round-trip (`AI`, `relevance_score`, `relevance_reason`, `topic`, `deep`, `trend_tags`, `categories[0] == primary_category`), verified `assets/file-list.txt` retains valid `*_AI_enhanced_Chinese.jsonl` entries, and verified `v0` (`legacy_inferred`) snapshot isolation from API-confirmed `v1` (`arxiv_api`).
   - Real production backup shadow migration remains queued on `DEC-2` (no production `store.sqlite3` or `data/*.jsonl` exists in git checkout).
