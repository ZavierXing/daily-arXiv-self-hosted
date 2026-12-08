# Phase 1 Verification Report — Producer (`producer.producer`)

## Architecture & Key Fixes Verified
- **Package**: `producer/__init__.py`, `producer/producer.py` (`python -m producer.producer --once` / `--backfill-category <cat> --days <N>`).
- **arXiv Client & HTTP/Atom/OpenSearch Validation**: Uses `arxiv>=2.1.3` with one client instance, `page_size=200`, `delay_seconds >= 3.0` (`MIN_ARXIV_DELAY_SECONDS = 3.0`), `CATEGORY_INITIAL_LOOKBACK_DAYS=3`, `PRODUCER_OVERLAP_DAYS=3`, `MAX_RESULTS_PER_WINDOW=5000`, `WINDOW_OVERLAP_SECONDS=60`, `MAX_WINDOW_SPLIT_DEPTH=8`, and `STAGING_TTL_HOURS=24`. `_iter_validated_pages()` uses `client._format_url` + `client._parse_feed`, rejects `feed.bozo`, validates non-negative integer OpenSearch metadata (`totalResults`, `startIndex == offset`, `itemsPerPage == page_size`), rejects empty pages on `totalResults > 0` and short/mismatched page entry counts, parses entries strictly via `arxiv.Result._from_feed_entry()`, rejects duplicate `(arxiv_id, version)` replays within a query, enforces submitted/updated window membership and descending `sort_fallback` timestamps, and triggers recursive minute-bucket splitting immediately when `total_results >= max_results_per_window`.
- **Window Splitting & Backfill Bounds**: `_round_window_to_utc_minutes()` aligns sub-minute bounds cleanly and splits adjacent 2-minute intervals (`[12:00, 12:02]`) into `[12:00, 12:01]` and `[12:01, 12:02]`, failing closed cleanly on single-minute saturation or `depth >= max_window_split_depth`. `--backfill-category <cat> --days <N>` computes `min(now - N days, watermark - overlap_days)` when `producer_state` exists so short backfills cover prior outage gaps before advancing the watermark.
- **Staging & O(1) Streaming Commit**: Holds `producer.lock` end-to-end (short `200`-row `staging_papers` transactions with active-`run_id`-excluding 24h TTL purge; detects and rejects intra-batch and cross-observation `content_hash` mismatches before staging writes, while unioning categories and selecting `primary_category` by `(arxiv_updated_at DESC, source_fetched_at DESC)` when hashes agree), then acquires `publish.lock` for one `BEGIN IMMEDIATE` streaming ordered `staging_papers` rows via `fetchone()` one `arxiv_id` group at a time using SQLite `TEMP TABLE _run_dirty_dates`. Existing-paper visible metadata predicates include version-only bumps (`final_latest_ver > old_latest`), category/URL updates, title/summary/author changes, and same-millisecond monotonic dirty timestamp increments; existing `legacy_inferred` `v0` rows remain preserved while API `v1` inserts alongside `v0` and rejects confirmed `content_hash` mismatches without overwriting. Fails closed with exit code `2` and preserves all watermarks & staging rows on cap exhaustion or interrupted pagination.

## Validation Commands & Outcomes

```bash
.venv/bin/python -m compileall -q storage publisher producer deploy/api scripts tests
# Exit code: 0

.venv/bin/pytest -v --show-capture=no tests/test_producer.py
# Exit code: 0 — 7 passed in 44.96s

.venv/bin/pytest -v --show-capture=no
# Exit code: 0 — 32 passed in 53.04s
```

### Live arXiv API Probes (Isolated Temp Stores, `categories=["cs.NI"]`)

1. **Default 3-day range ingest (`update_strategy="range"`, `now_utc=2026-12-08T12:59:52Z`, bounds `["202612051259", "202612081300"]`)**:
   - Observed report (`run_id="prod-1796734792131-28993b8a"`): `staged_rows=46`, `papers_inserted=23`, `versions_inserted=23`, `jobs_enqueued=23`, `dirty_dates_marked=0`, `windows_queried=2`, `pages_fetched=2` (`19` primary `v1`, `4` cross-listed `v1`).
   - Sample live records: `2612.11430v1` (`primary="cs.NI"`, `categories=["cs.NI"]`, `paper_date="2026-12-07"`, `arxiv_published_at=1796661211000`), cross-list `2612.11668v1` (`primary="cs.RO"`, `categories=["cs.RO", "cs.ET", "cs.NI"]`, `paper_date="2026-12-07"`), cross-list `2612.10434v1` (`primary="cs.DC"`, `categories=["cs.DC", "cs.LG", "cs.MA", "cs.NI", "cs.RO"]`, `paper_date="2026-12-07"`).

2. **7-day range backfill + seeded `sort_fallback` transition capture (`backfill_days=7`, bounds `["202612011301", "202612081302"]`)**:
   - Initial `range` capture (`run_id="prod-1796734894431-45cb44e7"`): `papers_inserted=70`, `versions_inserted=70`, `jobs_enqueued=70`, `windows_queried=2`, `pages_fetched=2` (`3` `v2+` papers, `23` cross-lists), including live `2612.06221v2` (`primary="cs.NI"`, `categories=["cs.NI"]`, `paper_date="2026-12-03"`, `arxiv_published_at=1796322517000`, `arxiv_updated_at=1796402424000`).
   - Live `sort_fallback` transition DB (`run_id="prod-1796734894431-18bce736"`) pre-seeded with `2612.06221v1` (`status='SUCCEEDED'`, `categories=["cs.NI"]`) and `2612.11668v1` (`categories=["cs.RO"]`):
     - **Before**: `papers=2`, `versions=2`, `dirty_dates=0`.
     - **After**: `papers=91` (`89` newly inserted), `versions=92` (`90` inserted), `jobs_enqueued=91`, `2612.06221` advanced `latest_version: 1 -> 2` with jobs `[(1, 'SUCCEEDED'), (2, 'PENDING')]`, `2612.11668` expanded `categories_json: ["cs.RO"] -> ["cs.RO", "cs.ET", "cs.NI"]`, and `dirty_dates_marked=2` (`["2026-12-03", "2026-12-07"]`).

### Automated Test Coverage (`tests/test_producer.py`)
1. `test_b7_atom_http200_incomplete_and_valid_feeds_via_cli_and_client`: Verifies real CLI `--once` against a loopback HTTP `HTTPServer` serving HTTP 200 Atom `totalResults=3` with empty `<entry>` list exits `2` without advancing watermarks, plus malformed entry missing `<id>`, page-2 replay duplicate, page-2 short count (`50` vs `200`) leaving page-1 `200`-row staging rows committed (`201` on `cs.LG`, `200` on `cs.AI`) while aborting `papers`/watermarks, and out-of-range record rejection via real `arxiv.Client` XML parsing.
2. `test_b8_short_backfill_covers_outage_gap_before_advancing_watermark`: Simulates 10-day outage followed by `--backfill-category cs.LG --days 3`, confirming `submittedDate` and `sort_fallback` scan down to `watermark - overlap_days` before advancing the watermark.
3. `test_b9_repeated_staging_observations_conflict_and_category_union`: Verifies same-batch and repeated staging hash conflicts raise `ProducerError` without overwriting earlier observations, whereas matching-hash observations union categories (`["cs.LG", "cs.AI"]`) and prefer newest `arxiv_updated_at` `primary_category`.
4. `test_m4_minute_bucket_splitting_and_production_5000_cap_8000_backlog`: Verifies UTC minute-bucket rounding/splitting across `[12:00, 12:02]` (2-minute interval splitting cleanly into adjacent `[12:00, 12:01]` & `[12:01, 12:02]`), single-minute saturation failure at `depth=0`, depth-8 saturation failure, 8,000-paper primary range ingestion across split windows under production `5000` cap, and final transaction failure rollback of papers, versions, jobs, and watermarks.
5. `test_m4_bounded_streaming_merge_tracemalloc_and_version_dirty_predicates`: Verifies `tracemalloc` peak memory during streaming `_apply_staged_ingest()` on 4,000 x 1 KiB rows stays under 1.5 MB (`peak_4k < 1_500_000`), version-only bump marks dirty dates, idempotent repeat marks 0 dirty dates, and same-millisecond metadata updates monotonically increment `publisher_dirty_dates.updated_at`.
6. `test_m5_v0_to_v1_reconciliation_10day_outage_and_conflict_rejection`: Verifies legacy `v0` snapshot isolation in `rebuild_all_from_db()` while API `v1` is `PENDING`, `v0 -> v1` job superseding, and confirmed `v1` `content_hash` conflict rejection.
7. `test_m5_sort_fallback_5000_cap_equality_and_plus1s_cli_exit2`: Verifies real CLI `--once --update-strategy sort_fallback` at production `5000` cap with `oldest_updated == target_lower_bound` and `oldest_updated == target_lower_bound + 1s` fails closed with exit `2`, `5000` staging rows retained, `0` papers committed, and original watermark preserved.
