# Phase 1 Verification Report — Producer (`producer.producer`)

## Architecture & Strategy Selection
- **Package**: `producer/__init__.py`, `producer/producer.py` (`python -m producer.producer --once` / `--backfill-category <cat> --days <N>`).
- **arXiv Client & Bounds**: Uses `arxiv>=2.1.3` with one client instance, `page_size=200`, `delay_seconds >= 3.0` (`MIN_ARXIV_DELAY_SECONDS = 3.0`), `CATEGORY_INITIAL_LOOKBACK_DAYS=3`, `PRODUCER_OVERLAP_DAYS=3`, `MAX_RESULTS_PER_WINDOW=5000`, `WINDOW_OVERLAP_SECONDS=60`, `MAX_WINDOW_SPLIT_DEPTH=8`, and `STAGING_TTL_HOURS=24`.
- **Update Strategy Selection**: Defaults to `sort_fallback` (`submittedDate` minute-rounded windows with recursive cap splitting + unfiltered `sortBy=lastUpdatedDate` descending scan stopping only on `< target_lower_bound` or `< 5000` EOF without time-splitting), while also implementing and testing the primary `range` (`lastUpdatedDate` window) strategy.
- **Staging & Atomic Commit**: Holds `producer.lock` end-to-end (short `200`-row `staging_papers` transactions + 24h stale cleanup excluding active `run_id`), then acquires `publish.lock` for one `BEGIN IMMEDIATE` merging `papers` (monotonic `latest_version`, cross-list category union), `paper_versions` (`arxiv_api`, preserving `legacy_inferred` `v0` rows and rejecting confirmed `content_hash` mismatches), `analysis_jobs` (`PENDING` on `latest_version`, superseding lower-version unstarted jobs), `producer_state` watermarks, and monotonic `publisher_dirty_dates` on existing-paper visible metadata changes. Fails closed with exit code `2` and preserves all watermarks & staging rows on cap exhaustion or interrupted pagination.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher producer deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no tests/test_producer.py
# Executed within full 30-test run -> 5 passed in tests/test_producer.py

# Isolated live arXiv API probe (temporary store, categories=['cs.NI'], backfill_days=1):
.venv/bin/python - <<'PY'
import json, tempfile
from pathlib import Path
from producer.producer import run_producer
from storage.db import conn

with tempfile.TemporaryDirectory(prefix="prod-live-") as td:
    root = Path(td)
    store_dir = root / "var"
    db_path = store_dir / "store.sqlite3"
    rep = run_producer(db_path=db_path, store_dir=store_dir, categories=["cs.NI"], backfill_days=1)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        cnt = c.execute("SELECT COUNT(*) FROM papers").fetchone()[0]
        vers = c.execute("SELECT COUNT(*), MIN(version), MAX(version) FROM paper_versions").fetchone()
        jobs = c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='PENDING'").fetchone()[0]
    finally:
        c.close()
    print(json.dumps({
        "run_id": rep.run_id, "papers_inserted": rep.papers_inserted,
        "versions_inserted": rep.versions_inserted, "jobs_enqueued": rep.jobs_enqueued,
        "windows_queried": rep.windows_queried, "db_papers": cnt,
        "db_versions": list(vers), "db_pending_jobs": jobs,
    }))
PY
# Output:
# {"run_id": "prod-1796733582618-116e479d", "papers_inserted": 4, "versions_inserted": 4, "jobs_enqueued": 4, "windows_queried": 2, "db_papers": 4, "db_versions": [4, 1, 5], "db_pending_jobs": 4}
```

### Synthetic Fixture Coverage (`tests/test_producer.py`)
1. `test_producer_8000_backlog_split_dedup_overlap_and_crosslist_union`: Verifies recursive splitting (`MAX_RESULTS_PER_WINDOW` / `WINDOW_OVERLAP_SECONDS`), cross-listed category union across `cs.LG` & `cs.AI`, bounded 200-row staging, `staging_papers` cleanup on commit, and atomic watermark advancement across all 8,000 papers.
2. `test_producer_range_and_fallback_update_discovery_with_dirty_dates`: Exercises both `range` (`v1 -> v2` version bump, superseding `v1` pending job, enqueuing `v2`, marking `publisher_dirty_dates`) and `sort_fallback` (category-only cross-list update at same hash marking `publisher_dirty_dates` without touching versions).
3. `test_producer_fallback_fail_closed_cap_boundaries_and_staging_ttl_cleanup`: Verifies `sort_fallback` does not time-split and fails closed (`CoverageError` + watermark preserved) on `count == MAX_RESULTS_PER_WINDOW` with `oldest == target_lower_bound` or `oldest > target_lower_bound`, on `UnexpectedEmptyPageError` mid-stream, and on saturated unshrinkable windows, while purging `>24h` staging rows and preserving `<24h` / active crash staging.
4. `test_producer_v0_legacy_to_v1_reconciliation_and_v1_conflict_rejection`: Verifies `legacy_inferred` `v0` remains paired with `legacy_import_v1` while confirmed API `v1` inserts alongside `v0`, supersedes `v0` pending jobs, enqueues `v1`, and rejects subsequent confirmed `v1` `content_hash` mismatches with warnings.
5. `test_producer_minute_bounds_lookback_and_cli_fail_closed`: Verifies sub-minute bound rounding (`23:35:16`..`23:35:55` -> `202612032335 TO 202612032336`), 3-day initial/overlap lookback, 30-day backfill range, and CLI exit code `2` on invalid arguments.
