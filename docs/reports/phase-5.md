# Phase 5 Verification Report — Incremental Dirty-Date Publisher & Frontend Compatibility

## Architecture & Implementation
- **Package**: `publisher/__init__.py`, `publisher/publisher.py` (`python -m publisher.publisher --drain-dirty` / `--rebuild-all`), `storage/config.py` (`prepend_publish_legacy_profile()`, `get_publish_legacy_profiles()`).
- **Indexed Date-Pushdown SQL & Consumer Integration (`build_appendix_c_sql`, `consumer/consumer.py`)**:
  - `drain_dirty_from_db()` first checks `schema_meta['publisher_rebuild_pending']` and `publisher_dirty_dates` inside `read_tx`: when empty and no rebuild marker is pending, it returns immediately without walking managed files. When dirty dates exist, it validates managed files fail-closed before staging and runs Appendix C with `WHERE p.paper_date = :paper_date` inside `candidates` (`idx_papers_date`). `run_consumer_once()` calls `drain_dirty_from_db()` after committed batch outputs and on exit outside `codex-account.lock`.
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
# Exit code: 0 — 4 passed
```

### Automated Test Coverage (`tests/test_publisher.py`)
1. `test_publisher_dirty_drain_pushdown_profile_precedence_and_v0_v1_pairing`: Verifies `EXPLAIN QUERY PLAN` uses `idx_papers_date` in `candidates`, `prepend_publish_legacy_profile()` ordering & validation, `v0`→`v1` snapshot pairing, `p2 > p1 > legacy_import_v1` precedence, current `EXCLUDE` empty-date pruning, and untouched English + Chinese file preservation.
2. `test_publisher_concurrent_dirty_revision_corrupt_abort_and_rebuild_pending`: Verifies mid-publish concurrent `publisher_dirty_dates` increment survival, corrupt managed JSONL fail-closed abort, `publisher_rebuild_pending` `SIGKILL` preservation before manifest swap, and next CLI `--drain-dirty` full repair & flag cleanup.
3. `test_publisher_frontend_three_parsers_and_100_paper_drain`: Exercises end-to-end `run_consumer_once()` automatic dirty drain (`complete_job()` -> `drain_dirty_from_db()`) across 100 papers spanning 4 dates (confirming `--drain-dirty` finds 0 remaining dirty dates), verifying all 3 frontend parser contracts (`app.js`, `statistic.js`, `marked-page.js`) and missing-`primary_category` fallback.
4. `test_publisher_empty_queue_fast_path_and_consumer_split_quota_exit_drain`: Verifies empty dirty queue + absent rebuild marker skips managed JSONL file walks, fail-closed validation runs before publish and leaves `publisher_dirty_dates` durable on failure, and split `2->1+1` with child-1 success + child-2 `quota_exhausted` automatically publishes child 1 from Consumer's exit path outside `codex-account.lock`.
