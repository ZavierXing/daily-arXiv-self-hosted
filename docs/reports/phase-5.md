# Phase 5 Verification Report — Incremental Dirty-Date Publisher & Frontend Compatibility

## Architecture & Implementation
- **Package**: `publisher/__init__.py`, `publisher/publisher.py` (`python -m publisher.publisher --drain-dirty` / `--rebuild-all`), `storage/config.py` (`prepend_publish_legacy_profile()`, `get_publish_legacy_profiles()`).
- **Indexed Date-Pushdown SQL (`build_appendix_c_sql`)**:
  - `drain_dirty_from_db()` captures `observed_dirty = [(paper_date, updated_at), ...]` inside a single SQLite read transaction (`read_tx`) and runs the Appendix C selection query with `WHERE p.paper_date = :paper_date` inside the `candidates` CTE (`JOIN papers p` via `idx_papers_date`), before `ROW_NUMBER()` ranking and `paper_versions` join.
- **Whole-Date Atomic In-Place Replacement & Crash Recovery (`--drain-dirty`)**:
  - Pre-validates public destinations (`_ensure_valid_public_destination`), manifest UTF-8, and all existing managed English JSONL files (`validate_existing_managed_jsonl`) fail-closed before mutating files or clearing dirty rows.
  - Checks `schema_meta['publisher_rebuild_pending']`: when set, routes `--drain-dirty` cleanly through `rebuild_all_from_db()` under the active `publish.lock`, clearing `publisher_rebuild_pending` and `publisher_rebuild_pending_dates` ONLY after JSONLs, `assets/file-list.txt`, and unreferenced file pruning succeed.
  - Streams temp files (`data/.tmp-<date>-<hex>.jsonl`), stages `assets/.tmp-file-list-<hex>.txt` (combining preserved valid Chinese manifest entries, unaffected managed English entries, and non-empty rebuilt dirty dates), fsyncs & replaces dirty English files in place, replaces `assets/file-list.txt` atomically, unlinks empty affected dirty English files (preserving untouched non-dirty dates), and deletes ONLY `WHERE paper_date=? AND updated_at=?` for observed pairs so concurrent mid-publish `complete_job()` increments survive.
- **Profile Switching & Snapshot Pairing**:
  - `prepend_publish_legacy_profile()` prepends and deduplicates historical profiles ahead of `legacy_import_v1`.
  - Current-profile `EXCLUDE` hides legacy `INCLUDE` via `is_current DESC`; un-suffixed legacy `v0` snapshots stay paired with `paper_versions(v0)` until API `v1` finishes under `current_profile`.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher producer consumer ai deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no tests/test_publisher.py
# Exit code: 0 — 3 passed
```

### Automated Test Coverage (`tests/test_publisher.py`)
1. `test_publisher_dirty_drain_pushdown_profile_precedence_and_v0_v1_pairing`: Verifies `EXPLAIN QUERY PLAN` uses `idx_papers_date` in `candidates`, `prepend_publish_legacy_profile()` ordering & validation, `v0`→`v1` snapshot pairing, `p2 > p1 > legacy_import_v1` precedence, current `EXCLUDE` empty-date pruning, and untouched English + Chinese file preservation.
2. `test_publisher_concurrent_dirty_revision_corrupt_abort_and_rebuild_pending`: Verifies mid-publish concurrent `publisher_dirty_dates` increment survival, corrupt managed JSONL fail-closed abort, `publisher_rebuild_pending` `SIGKILL` preservation before manifest swap, and next CLI `--drain-dirty` full repair & flag cleanup.
3. `test_publisher_frontend_three_parsers_and_100_paper_drain`: Exercises end-to-end `run_consumer_once()` (`complete_job()`) -> `python -m publisher.publisher --drain-dirty` across 100 papers spanning 4 dates, verifying all 3 frontend parser contracts (`app.js`, `statistic.js`, `marked-page.js`) and missing-`primary_category` fallback.
