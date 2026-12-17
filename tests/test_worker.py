"""Offline tests for the resumable quality worker (task5b)."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from publisher.selection import resolve_selection_context, select_displayed_records
from quality.eligibility import FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
    GITHUB_SOURCE,
    PROVIDER_RATE_LIMITED,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.projection import project_date_evidence
from quality.storage import (
    allocate_fetch_token,
    get_provider_state,
    list_arxiv_metadata_observations,
    list_citation_observations,
    record_arxiv_metadata_observation,
    project_paper_evidence,
    record_citation_observation,
    record_provider_failure,
    record_repository_observation,
)
from quality.targets import create_target_set, load_target_set
from quality.worker import (
    DEFAULT_BUDGET_RETRY_MS,
    DEFAULT_RETRY_DELAY_MS,
    MAX_WORK_ITEMS,
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_BUDGET_STOPPED,
    WORK_OUTCOME_DECLARATION_MISSING,
    WORK_OUTCOME_FAILED,
    WORK_OUTCOME_PROVIDER_PAUSED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_SUBJECT_MISSING,
    WORK_OUTCOME_TERMINAL,
    WORK_STATUS_LEASED,
    WORK_STATUS_PENDING,
    WORK_STATUS_RETRY_WAIT,
    WORK_STATUS_TERMINAL,
    WorkerError,
    WorkerFetchResult,
    WorkerSettlement,
    WorkerStateError,
    create_successor_worker_run,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import TARGET_SCHEMA_VERSION, dumps_json_strict

NOW = 1_765_200_000_000


def _seed_versioned_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    paper_date: str = "2026-12-01",
    version: int = 1,
    content_source: str = "arxiv_api",
    categories: list[str] | None = None,
    now_ms: int = NOW,
) -> None:
    cats = categories or ["cs.LG"]
    primary = cats[0]
    with write_tx(c):
        c.execute(
            "INSERT INTO papers (arxiv_id, paper_date, arxiv_published_at, "
            "arxiv_updated_at, first_seen_at, latest_version_first_seen_at, "
            "latest_version, categories_json, primary_category, abs_url, "
            "pdf_url, created_at, updated_at) VALUES (:arxiv_id, :paper_date, "
            ":now_ms, :now_ms, :now_ms, :now_ms, :version, :cats, :primary, "
            ":abs_url, :pdf_url, :now_ms, :now_ms) "
            "ON CONFLICT(arxiv_id) DO UPDATE SET "
            "latest_version = MAX(papers.latest_version, excluded.latest_version), "
            "updated_at = excluded.updated_at",
            {
                "arxiv_id": arxiv_id,
                "paper_date": paper_date,
                "now_ms": now_ms,
                "version": version,
                "cats": dumps_json_strict(cats),
                "primary": primary,
                "abs_url": f"https://arxiv.org/abs/{arxiv_id}",
                "pdf_url": f"https://arxiv.org/pdf/{arxiv_id}",
            },
        )
        c.execute(
            "INSERT INTO paper_versions (arxiv_id, version, content_source, "
            "title, summary, authors_json, content_hash, arxiv_published_at, "
            "arxiv_updated_at, first_seen_at) VALUES (:arxiv_id, :version, "
            ":content_source, :title, :summary, :authors, :hash, :now_ms, "
            ":now_ms, :now_ms)",
            {
                "arxiv_id": arxiv_id,
                "version": version,
                "content_source": content_source,
                "title": f"Title for {arxiv_id} v{version}",
                "summary": f"Summary for {arxiv_id} v{version}",
                "authors": dumps_json_strict(["Alice", "Bob"]),
                "hash": f"hash_{arxiv_id}_v{version}",
                "now_ms": now_ms,
            },
        )


def _add_analysis(
    c: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    profile: str = "prof_curr",
    decision: str = "INCLUDE",
    relevance: int = 8,
    now_ms: int = NOW,
) -> None:
    with write_tx(c):
        c.execute(
            "INSERT INTO analysis_results (arxiv_id, version, analysis_profile, "
            "input_hash, prompt_version, decision, relevance, payload_json, "
            "created_at, updated_at) VALUES (:arxiv_id, :version, :profile, "
            ":input_hash, 'v1', :decision, :relevance, :payload, :now_ms, :now_ms)",
            {
                "arxiv_id": arxiv_id,
                "version": version,
                "profile": profile,
                "input_hash": f"ih_{arxiv_id}_{version}_{profile}",
                "decision": decision,
                "relevance": relevance,
                "payload": dumps_json_strict(
                    {
                        "tldr": "t",
                        "motivation": "m",
                        "method": "me",
                        "result": "r",
                        "conclusion": "c",
                    }
                ),
                "now_ms": now_ms,
            },
        )


def _init_store(isolated_env: dict[str, Path]) -> sqlite3.Connection:
    initialize_database(
        db_path=isolated_env["db_path"],
        store_dir=isolated_env["store_dir"],
    )
    return conn(
        db_path=isolated_env["db_path"],
        store_dir=isolated_env["store_dir"],
    )


def _context() -> Any:
    return resolve_selection_context(
        current_profile="prof_curr",
        legacy_profiles=[LEGACY_IMPORT_PROFILE],
        decisions=("INCLUDE", "UNCERTAIN"),
        excluded_categories=(),
    )


_CORE_TABLES = (
    "papers",
    "paper_versions",
    "analysis_results",
    "analysis_jobs",
    "producer_state",
    "marks",
    "reviews",
)


def _core_snapshot(c: sqlite3.Connection) -> dict[str, list[tuple[Any, ...]]]:
    return {
        table: [
            tuple(row)
            for row in c.execute(f'SELECT * FROM "{table}"').fetchall()
        ]
        for table in _CORE_TABLES
    }


def test_worker_run_creation_orders_sources_and_persists_stable_state(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        # Displayed v1 paper gets citation + arxiv + repository work.
        _seed_versioned_paper(c, "2612.91001", version=1, now_ms=NOW)
        _add_analysis(c, "2612.91001", 1, relevance=10, now_ms=NOW + 1)
        # Displayed synthetic v0 receives paper-scoped citation work only.
        _seed_versioned_paper(
            c,
            "2612.91002",
            version=0,
            content_source="legacy_inferred",
            now_ms=NOW + 2,
        )
        _add_analysis(
            c,
            "2612.91002",
            0,
            profile=LEGACY_IMPORT_PROFILE,
            relevance=5,
            now_ms=NOW + 2,
        )
        create_target_set(c, context)
        state = initialize_worker_run(
            c,
            run_id="run1",
            now_ms=NOW + 10,
            lease_ms=2000,
            retry_delay_ms=3000,
            budget_retry_ms=4000,
            budgets={
                SEMANTIC_SCHOLAR_SOURCE: 2,
                ARXIV_SOURCE: 3,
                GITHUB_SOURCE: 4,
            },
        )
        assert state.target_mode == "displayed"
        assert state.target_count == 2
        assert state.work_count == 4
        assert state.lease_ms == 2000
        assert state.retry_delay_ms == 3000
        assert state.budget_retry_ms == 4000
        assert state.next_lease_token == 0
        assert {k: v.limit for k, v in state.budgets.items()} == {
            SEMANTIC_SCHOLAR_SOURCE: 2,
            ARXIV_SOURCE: 3,
            GITHUB_SOURCE: 4,
        }
        assert [item.position for item in state.items] == [0, 1, 2, 3]
        assert [item.source for item in state.items] == [
            SOURCE_CITATION,
            SOURCE_ARXIV,
            SOURCE_REPOSITORY,
            SOURCE_CITATION,
        ]
        assert [item.provider for item in state.items] == [
            SEMANTIC_SCHOLAR_SOURCE,
            ARXIV_SOURCE,
            GITHUB_SOURCE,
            SEMANTIC_SCHOLAR_SOURCE,
        ]
        by_pos = {item.position: item for item in state.items}
        assert by_pos[0].target_position == 0
        assert by_pos[1].target_version == 1
        assert by_pos[2].depends_on == "0:arxiv"
        assert by_pos[3].target_position == 1
        assert by_pos[3].target_version is None
        assert by_pos[3].displayed_version == 0
        assert by_pos[3].target_reason == "no_arxiv_version"
        assert all(item.status == WORK_STATUS_PENDING for item in state.items)
        assert state.status_counts() == {
            "leased": 0,
            "pending": 4,
            "retry_wait": 0,
            "terminal": 0,
        }
        assert state.outcome_counts() == {}

        again = initialize_worker_run(
            c,
            run_id="run1",
            now_ms=NOW + 999,
            lease_ms=2000,
            retry_delay_ms=3000,
            budget_retry_ms=4000,
            budgets={
                SEMANTIC_SCHOLAR_SOURCE: 2,
                ARXIV_SOURCE: 3,
                GITHUB_SOURCE: 4,
            },
        )
        assert again.created_at_ms == NOW + 10
        assert again.items == state.items
        with pytest.raises(WorkerError):
            initialize_worker_run(
                c,
                run_id="run1",
                now_ms=NOW + 1000,
                budgets={SEMANTIC_SCHOLAR_SOURCE: 9},
            )
        assert inspect_worker_run(c, "run1") == state
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == TARGET_SCHEMA_VERSION == "5"
        schema_objects = [
            tuple(row)
            for row in c.execute(
                "SELECT type, name FROM sqlite_master ORDER BY type, name"
            ).fetchall()
        ]
        assert all(
            not (name.startswith("quality_worker"))
            for _type, name in schema_objects
        )
    finally:
        c.close()


def test_citation_worker_commits_evidence_and_outcome_atomically_and_restarts_skip(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.91101"
        _seed_versioned_paper(c, aid, now_ms=NOW)
        # No analysis row -> explicit paper target is retained but undisplayed.
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="cite",
            now_ms=NOW + 10,
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )
        core_before = _core_snapshot(c)
        calls: list[str] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.work_id)
            assert ctx.item.source == SOURCE_CITATION
            assert ctx.item.provider == SEMANTIC_SCHOLAR_SOURCE
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=ctx.item.arxiv_id,
                    citation_count=0,
                    returned_arxiv_id=ctx.item.arxiv_id,
                    now_ms=NOW + 20,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 20, outcome="accepted_count", citation_count=0, returned_arxiv_id=ctx.item.arxiv_id),),
                fetch_token=token,
                received_at_ms=NOW + 20,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="cite",
            owner_id="owner-1",
            now_ms=NOW + 20,
            max_claims=1,
        )
        assert result.claimed_count == 1
        assert result.settled_count == 1
        assert result.discarded_count == 0
        assert calls == ["0:citation"]
        item = result.state.items[0]
        assert item.status == WORK_STATUS_TERMINAL
        assert item.last_outcome == WORK_OUTCOME_ACCEPTED
        assert item.attempt_count == 1
        assert item.lease_owner is None and item.lease_token is None
        assert item.completed_at_ms == NOW + 20
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert result.state.outcome_counts() == {WORK_OUTCOME_ACCEPTED: 1}
        obs = list_citation_observations(c, aid)
        assert len(obs) == 1 and obs[0].citation_count == 0
        assert obs[0].fetch_token == item.send_tokens[-1]
        assert _core_snapshot(c) == core_before

        # Restart/reinvoke skips terminal work and never sends again.
        second = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="cite",
            owner_id="owner-2",
            now_ms=NOW + 100,
            max_claims=1,
        )
        assert second.claimed_count == 0
        assert second.settled_count == 0
        assert calls == ["0:citation"]
        assert inspect_worker_run(c, "cite").items[0].status == WORK_STATUS_TERMINAL
    finally:
        c.close()

    reopened = conn(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    try:
        persisted = inspect_worker_run(reopened, "cite")
        assert persisted.items[0].last_outcome == WORK_OUTCOME_ACCEPTED
        assert persisted.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert len(list_citation_observations(reopened, "2612.91101")) == 1
    finally:
        reopened.close()


def test_commit_failure_rolls_back_evidence_then_retries(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        import quality.worker_settlement as worker_module
        original_record = worker_module.record_citation_observation
        failure_count = {"n": 0}

        def flaky_record(*args: Any, **kwargs: Any) -> Any:
            failure_count["n"] += 1
            if failure_count["n"] == 1:
                raise RuntimeError("simulated settle failure")
            return original_record(*args, **kwargs)

        monkeypatch.setattr(
            worker_module, "record_citation_observation", flaky_record
        )
        context = _context()
        aid = "2612.91102"
        _seed_versioned_paper(c, aid, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="rollback",
            now_ms=clock_box[0],
            lease_ms=1000,
            retry_delay_ms=500,
        )
        attempts: list[int] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            attempts.append(clock_box[0])
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            if len(attempts) == 1:
                def commit(conn: sqlite3.Connection) -> Any:
                    record_citation_observation(
                        conn,
                        arxiv_id=aid,
                        citation_count=7,
                        returned_arxiv_id=aid,
                        now_ms=clock_box[0],
                        fetch_token=token,
                    )
                    raise RuntimeError("simulated settle failure")
            else:
                def commit(conn: sqlite3.Connection) -> Any:
                    return record_citation_observation(
                        conn,
                        arxiv_id=aid,
                        citation_count=7,
                        returned_arxiv_id=aid,
                        now_ms=clock_box[0],
                        fetch_token=token,
                    )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=7, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="rollback",
            owner_id="owner-1",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert first.settled_count == 1
        item = first.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_FAILED
        assert item.error_class == "commit_failed"
        assert item.next_retry_at == clock_box[0] + 500
        assert list_citation_observations(c, aid) == []
        # Failed evidence transaction rolled back the allocated fetch token state.
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1

        # Retry after the explicit retry time commits evidence and outcome together.
        clock_box[0] = item.next_retry_at
        second = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="rollback",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert second.settled_count == 1
        final = second.state.items[0]
        assert final.status == WORK_STATUS_TERMINAL
        assert final.last_outcome == WORK_OUTCOME_ACCEPTED
        assert final.attempt_count == 2
        assert [o.citation_count for o in list_citation_observations(c, aid)] == [7]
    finally:
        c.close()


def test_provider_pauses_and_failed_work_release_without_blocking_other_sources(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_a = "2612.91201"
        aid_b = "2612.91202"
        _seed_versioned_paper(c, aid_a, now_ms=NOW)
        _seed_versioned_paper(c, aid_b, now_ms=NOW + 1)
        create_target_set(c, context, targets=[aid_a, aid_b])
        clock_box = [NOW + 10]
        policy = FreshnessPolicy(
            transient_retry_ms=2000,
            rate_limit_pause_ms=5000,
            auth_pause_ms=60000,
        )
        initialize_worker_run(
            c,
            run_id="pause",
            now_ms=clock_box[0],
            lease_ms=1000,
            retry_delay_ms=1000,
        )
        calls: list[str] = []

        def never_called(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.arxiv_id)
            raise AssertionError("handler must not run during provider pause")

        record_provider_failure(
            c,
            provider=SEMANTIC_SCHOLAR_SOURCE,
            outcome=PROVIDER_RATE_LIMITED,
            now_ms=NOW + 10,
            retry_after_ms=5000,
            policy=policy,
        )
        paused = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: never_called},
            run_id="pause",
            owner_id="owner-1",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
            policy=policy,
        )
        assert paused.claimed_count == 0
        assert calls == []
        for item in paused.state.items:
            assert item.status == WORK_STATUS_RETRY_WAIT
            assert item.last_outcome == WORK_OUTCOME_PROVIDER_PAUSED
            assert item.next_retry_at == NOW + 10 + 5000
        assert paused.state.outcome_counts() == {WORK_OUTCOME_PROVIDER_PAUSED: 2}
        assert paused.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0

        # Advance beyond provider pause; A fails, B still settles in same pass.
        clock_box[0] = NOW + 10 + 5000
        fail_once = {"done": False}

        def handler(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.arxiv_id)
            assert ctx.consume_send() is True
            if ctx.item.arxiv_id == aid_a and not fail_once["done"]:
                fail_once["done"] = True
                raise RuntimeError("sensitive raw exception text")
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=ctx.item.arxiv_id,
                    citation_count=1,
                    returned_arxiv_id=ctx.item.arxiv_id,
                    now_ms=clock_box[0],
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_TERMINAL,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=1, returned_arxiv_id=ctx.item.arxiv_id),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        mixed = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="pause",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
            policy=policy,
        )
        assert mixed.claimed_count == 2
        assert mixed.settled_count == 2
        by_id = {item.arxiv_id: item for item in mixed.state.items}
        failed = by_id[aid_a]
        succeeded = by_id[aid_b]
        assert failed.status == WORK_STATUS_RETRY_WAIT
        assert failed.last_outcome == WORK_OUTCOME_FAILED
        assert failed.error_class == "handler_error"
        assert failed.next_retry_at == clock_box[0] + 1000
        assert succeeded.status == WORK_STATUS_TERMINAL
        assert succeeded.last_outcome == WORK_OUTCOME_TERMINAL
        assert succeeded.attempt_count == 1
        assert calls.count(aid_b) == 1
        assert [o.citation_count for o in list_citation_observations(c, aid_b)] == [1]
        assert list_citation_observations(c, aid_a) == []
        raw_state = "\n".join(
            str(row[0])
            for row in c.execute(
                "SELECT value FROM schema_meta WHERE key LIKE 'quality_worker_v1:%'"
            ).fetchall()
        )
        assert "sensitive raw exception text" not in raw_state

        # Failed item becomes eligible at its explicit retry time and succeeds.
        clock_box[0] = failed.next_retry_at
        retried = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="pause",
            owner_id="owner-3",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
            policy=policy,
        )
        assert retried.claimed_count == 1
        final_a = next(
            item for item in retried.state.items if item.arxiv_id == aid_a
        )
        assert final_a.status == WORK_STATUS_TERMINAL
        assert final_a.last_outcome == WORK_OUTCOME_TERMINAL
        assert final_a.attempt_count == 2
        assert [o.citation_count for o in list_citation_observations(c, aid_a)] == [1]
    finally:
        c.close()


def test_handler_reported_provider_pause_records_shared_provider_wait(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.91210"
        _seed_versioned_paper(c, aid, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock_box = [NOW + 10]
        policy = FreshnessPolicy(rate_limit_pause_ms=5000)
        initialize_worker_run(
            c,
            run_id="handler_pause",
            now_ms=clock_box[0],
            lease_ms=1000,
        )
        calls = {"n": 0}

        def handler(ctx: Any) -> WorkerFetchResult:
            calls["n"] += 1
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                provider_outcome=PROVIDER_RATE_LIMITED,
                retry_after_ms=3000,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock_box[0],
                        outcome=PROVIDER_RATE_LIMITED,
                        retry_after_ms=3000,
                    ),
                ),
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="handler_pause",
            owner_id="owner-1",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
            policy=policy,
        )
        assert calls["n"] == 1
        item = first.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_PROVIDER_PAUSED
        assert item.next_retry_at == clock_box[0] + 3000
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None
        assert state.paused_until == clock_box[0] + 3000

        # Before the pause ends the item is not claimable despite retry time.
        wait_item = first.state.items[0]
        clock_box[0] = wait_item.next_retry_at or 0
        second = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="handler_pause",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
            policy=policy,
        )
        # At exact paused_until boundary the provider wait has expired.
        assert second.claimed_count == 1
        assert calls["n"] == 2
    finally:
        c.close()


def test_durable_per_run_provider_budgets_charge_each_send_and_stop_work(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_a = "2612.91301"
        aid_b = "2612.91302"
        _seed_versioned_paper(c, aid_a, now_ms=NOW)
        _seed_versioned_paper(c, aid_b, now_ms=NOW + 1)
        create_target_set(c, context, targets=[aid_a, aid_b])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="budget",
            now_ms=clock_box[0],
            lease_ms=1000,
            retry_delay_ms=1000,
            budget_retry_ms=5000,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 2},
        )
        calls: list[str] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.arxiv_id)
            # Two actual sends (including a redirect/hop) for the first item.
            assert ctx.consume_send() is True
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            aid = ctx.item.arxiv_id

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=0,
                    returned_arxiv_id=aid,
                    now_ms=clock_box[0],
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=0, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="budget",
            owner_id="owner-1",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
        )
        assert calls == [aid_a]
        assert result.claimed_count == 1
        assert result.settled_count == 1
        by_id = {item.arxiv_id: item for item in result.state.items}
        assert by_id[aid_a].status == WORK_STATUS_TERMINAL
        assert by_id[aid_a].last_outcome == WORK_OUTCOME_ACCEPTED
        assert by_id[aid_b].status == WORK_STATUS_RETRY_WAIT
        assert by_id[aid_b].last_outcome == WORK_OUTCOME_BUDGET_STOPPED
        assert by_id[aid_b].next_retry_at == clock_box[0] + 5000
        budget = result.state.budgets[SEMANTIC_SCHOLAR_SOURCE]
        assert (budget.limit, budget.used) == (2, 2)
        # Durable counter survives reopen and prevents a second run send.
        reopened = conn(
            db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
        )
        try:
            durable = inspect_worker_run(reopened, "budget")
            assert durable.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 2
        finally:
            reopened.close()
        # At the recorded retry time, an explicit successor run gets fresh counters
        # while carrying terminal outcomes and the frozen target list forward.
        clock_box[0] = by_id[aid_b].next_retry_at or 0
        successor_state = create_successor_worker_run(
            c,
            previous_run_id="budget",
            run_id="budget2",
            now_ms=clock_box[0],
            lease_ms=1000,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        successor_by_id = {
            item.arxiv_id: item for item in successor_state.items
        }
        assert successor_state.previous_run_id == "budget"
        assert successor_by_id[aid_a].status == WORK_STATUS_TERMINAL
        assert successor_by_id[aid_a].last_outcome == WORK_OUTCOME_ACCEPTED
        assert successor_by_id[aid_b].status == WORK_STATUS_RETRY_WAIT
        assert successor_by_id[aid_b].last_outcome == WORK_OUTCOME_BUDGET_STOPPED
        assert successor_by_id[aid_b].next_retry_at == clock_box[0]
        assert successor_state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert successor_state.target_set == result.state.target_set
        fresh_calls: list[str] = []

        def successor_handler(ctx: Any) -> WorkerFetchResult:
            fresh_calls.append(ctx.item.arxiv_id)
            if not ctx.consume_send():
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_BUDGET_STOPPED,
                    retry_after_ms=777,
                )
            token = ctx.fetch_token
            assert token is not None
            aid = ctx.item.arxiv_id

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=2,
                    returned_arxiv_id=aid,
                    now_ms=clock_box[0],
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=2, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        fresh = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: successor_handler},
            run_id="budget2",
            owner_id="owner-3",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
        )
        # The previously completed paper is carried as terminal and is not resent.
        assert fresh_calls == [aid_b]
        assert fresh.claimed_count == 1
        assert fresh.settled_count == 1
        fresh_by_id = {item.arxiv_id: item for item in fresh.state.items}
        assert fresh_by_id[aid_a].status == WORK_STATUS_TERMINAL
        assert fresh_by_id[aid_a].attempt_count == 1
        assert fresh_by_id[aid_b].status == WORK_STATUS_TERMINAL
        assert fresh_by_id[aid_b].last_outcome == WORK_OUTCOME_ACCEPTED
        assert fresh.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert [o.citation_count for o in list_citation_observations(c, aid_a)] == [0]
        assert [o.citation_count for o in list_citation_observations(c, aid_b)] == [2]
    finally:
        c.close()


def test_arxiv_precedes_repository_and_declaration_removal_prevents_commit(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.91401"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW + 1)
        # Explicit stored version target has citation + version work.
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="deps",
            now_ms=clock_box[0],
            lease_ms=1000,
            retry_delay_ms=1000,
        )
        repo_calls = {"n": 0}
        repo_commit_called = {"n": 0}
        arxiv_fail_once = {"done": False}

        def citation_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        def arxiv_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.item.source == SOURCE_ARXIV
            assert ctx.consume_send() is True
            if not arxiv_fail_once["done"]:
                arxiv_fail_once["done"] = True
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_RETRYABLE,
                    retry_after_ms=500,
                    error_class="transient",
                )
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_arxiv_metadata_observation(
                    conn,
                    arxiv_id=aid,
                    version=1,
                    now_ms=clock_box[0],
                    comments="Code: https://github.com/Org/Worker",
                    returned_id=f"{aid}v1",
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="observed", returned_arxiv_id=f"{aid}v1", comments="Code: https://github.com/Org/Worker"),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        def repository_handler(ctx: Any) -> WorkerFetchResult:
            repo_calls["n"] += 1
            assert ctx.item.source == SOURCE_REPOSITORY
            assert ctx.item.depends_on == "0:arxiv"
            assert ctx.item.bindings
            assert ctx.consume_send() is True
            # Remove the declaration through an independent connection while
            # repository work is in flight.
            other = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                other_token = allocate_fetch_token(other, clock_box[0] + 1)
                removed = record_arxiv_metadata_observation(
                    other,
                    arxiv_id=aid,
                    version=1,
                    now_ms=clock_box[0],
                    comments="No repository link now",
                    returned_id=f"{aid}v1",
                    fetch_token=other_token,
                )
                assert removed.accepted is True
            finally:
                other.close()

            def commit(conn: sqlite3.Connection) -> Any:
                repo_commit_called["n"] += 1
                return None

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(),
            )

        handlers = {
            SOURCE_CITATION: citation_handler,
            SOURCE_ARXIV: arxiv_handler,
            SOURCE_REPOSITORY: repository_handler,
        }
        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="deps",
            owner_id="owner-1",
            clock_ms=lambda: clock_box[0],
            max_claims=3,
        )
        # Citation completed, arxiv became retry_wait, repository stayed blocked.
        assert first.claimed_count == 2
        by_source = {item.source: item for item in first.state.items}
        assert by_source[SOURCE_CITATION].status == WORK_STATUS_TERMINAL
        assert by_source[SOURCE_ARXIV].status == WORK_STATUS_RETRY_WAIT
        assert by_source[SOURCE_ARXIV].last_outcome == WORK_OUTCOME_RETRYABLE
        assert by_source[SOURCE_REPOSITORY].status == WORK_STATUS_PENDING
        assert repo_calls["n"] == 0

        # Advance to arxiv retry; arxiv completes, then repository claims and
        # loses its captured binding before settlement.
        clock_box[0] = by_source[SOURCE_ARXIV].next_retry_at or 0
        second = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="deps",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=3,
        )
        assert second.claimed_count == 2
        final_by_source = {item.source: item for item in second.state.items}
        assert final_by_source[SOURCE_ARXIV].status == WORK_STATUS_TERMINAL
        assert final_by_source[SOURCE_ARXIV].last_outcome == WORK_OUTCOME_ACCEPTED
        repo_item = final_by_source[SOURCE_REPOSITORY]
        assert repo_item.status == WORK_STATUS_TERMINAL
        assert repo_item.last_outcome == WORK_OUTCOME_DECLARATION_MISSING
        assert repo_calls["n"] == 1
        assert repo_commit_called["n"] == 0
    finally:
        c.close()


def test_competing_workers_single_lease_and_expired_lease_recovery_discards_stale_settle(
    isolated_env: dict[str, Path],
) -> None:
    c1 = _init_store(isolated_env)
    c2 = conn(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    try:
        context = _context()
        aid = "2612.91501"
        _seed_versioned_paper(c1, aid, now_ms=NOW)
        create_target_set(c1, context, targets=[aid])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c1,
            run_id="leases",
            now_ms=clock_box[0],
            lease_ms=100,
            retry_delay_ms=1000,
        )
        claimed_first = isolated_env["root"] / "w1_claimed"
        release_first = isolated_env["root"] / "w1_release"
        worker1_commit_called = {"n": 0}

        def handler1(ctx: Any) -> WorkerFetchResult:
            claimed_first.write_text("claimed", encoding="utf-8")
            deadline_wait = time.monotonic() + 3.0
            while not release_first.exists():
                assert time.monotonic() < deadline_wait
                time.sleep(0.005)
            if not ctx.consume_send():
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_FAILED,
                    error_class="lease_lost",
                )
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                worker1_commit_called["n"] += 1
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=7,
                    returned_arxiv_id=aid,
                    now_ms=NOW + 15,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 15, outcome="accepted_count", citation_count=7, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=NOW + 15,
            )

        result_box: dict[str, Any] = {}

        def run_worker1() -> None:
            thread_conn = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                result_box["r1"] = run_quality_worker(
                    thread_conn,
                    store_dir=isolated_env["store_dir"],
                    handlers={SOURCE_CITATION: handler1},
                    run_id="leases",
                    owner_id="owner-1",
                    clock_ms=lambda: clock_box[0],
                    max_claims=1,
                )
            finally:
                thread_conn.close()

        thread = threading.Thread(target=run_worker1)
        thread.start()
        wait_deadline = time.monotonic() + 2.0
        while not claimed_first.exists():
            assert time.monotonic() < wait_deadline
            time.sleep(0.005)
        leased = inspect_worker_run(c2, "leases").items[0]
        assert leased.status == WORK_STATUS_LEASED
        assert leased.lease_owner == "owner-1"
        assert leased.attempt_count == 1

        # Before lease expiry another worker cannot claim the same item.
        second_calls = {"n": 0}

        def handler2(ctx: Any) -> WorkerFetchResult:
            second_calls["n"] += 1
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=42,
                    returned_arxiv_id=aid,
                    now_ms=clock_box[0],
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=42, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        blocked = run_quality_worker(
            c2,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler2},
            run_id="leases",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert blocked.claimed_count == 0
        assert second_calls["n"] == 0
        assert inspect_worker_run(c2, "leases").items[0].lease_owner == "owner-1"

        # After expiry worker2 recovers the lease with a new token and settles.
        clock_box[0] = NOW + 10 + 101
        recovered = run_quality_worker(
            c2,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler2},
            run_id="leases",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert recovered.claimed_count == 1
        assert recovered.settled_count == 1
        current = recovered.state.items[0]
        assert current.status == WORK_STATUS_TERMINAL
        assert current.last_outcome == WORK_OUTCOME_ACCEPTED
        assert current.attempt_count == 2
        assert current.lease_owner is None
        assert [o.citation_count for o in list_citation_observations(c2, aid)] == [42]

        # The stale first worker can no longer settle or commit evidence.
        release_first.write_text("release", encoding="utf-8")
        thread.join(timeout=3.0)
        assert not thread.is_alive()
        r1 = result_box["r1"]
        assert r1.discarded_count == 1
        assert r1.settled_count == 0
        assert worker1_commit_called["n"] == 0
        assert [o.citation_count for o in list_citation_observations(c2, aid)] == [42]
        final = inspect_worker_run(c2, "leases").items[0]
        assert final.status == WORK_STATUS_TERMINAL
        assert final.last_outcome == WORK_OUTCOME_ACCEPTED
    finally:
        c1.close()
        c2.close()


def test_interrupted_lease_is_recovered_on_restart(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.91510"
        _seed_versioned_paper(c, aid, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="crash",
            now_ms=clock_box[0],
            lease_ms=50,
            retry_delay_ms=1000,
        )

        def crash_handler(ctx: Any) -> WorkerFetchResult:
            raise SystemExit("interrupted worker")

        with pytest.raises(SystemExit):
            run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: crash_handler},
                run_id="crash",
                owner_id="owner-1",
                clock_ms=lambda: clock_box[0],
                max_claims=1,
            )
        leased = inspect_worker_run(c, "crash").items[0]
        assert leased.status == WORK_STATUS_LEASED
        assert leased.lease_owner == "owner-1"
        assert leased.attempt_count == 1

        clock_box[0] = NOW + 10 + 51

        def success_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=5,
                    returned_arxiv_id=aid,
                    now_ms=clock_box[0],
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=5, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock_box[0],
            )

        recovered = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: success_handler},
            run_id="crash",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert recovered.claimed_count == 1
        assert recovered.settled_count == 1
        item = recovered.state.items[0]
        assert item.status == WORK_STATUS_TERMINAL
        assert item.last_outcome == WORK_OUTCOME_ACCEPTED
        assert item.attempt_count == 2
        assert [o.citation_count for o in list_citation_observations(c, aid)] == [5]
    finally:
        c.close()


def test_claim_and_settlement_revalidate_subject_and_retention_deletion(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_a = "2612.91601"
        aid_b = "2612.91602"
        _seed_versioned_paper(c, aid_a, now_ms=NOW)
        _seed_versioned_paper(c, aid_b, now_ms=NOW + 1)
        create_target_set(c, context, targets=[aid_a, aid_b])
        initialize_worker_run(
            c,
            run_id="retention",
            now_ms=NOW + 10,
            lease_ms=1000,
        )
        # Delete A before claim; delete B while its handler is running.
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id=?", (aid_a,))
            c.execute("DELETE FROM papers WHERE arxiv_id=?", (aid_a,))
        calls: list[str] = []
        commit_calls = {"n": 0}

        def handler(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.arxiv_id)
            assert ctx.item.arxiv_id == aid_b
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            other = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                with write_tx(other):
                    other.execute(
                        "DELETE FROM paper_versions WHERE arxiv_id=?", (aid_b,)
                    )
                    other.execute("DELETE FROM papers WHERE arxiv_id=?", (aid_b,))
            finally:
                other.close()

            def commit(conn: sqlite3.Connection) -> Any:
                commit_calls["n"] += 1
                return record_citation_observation(
                    conn,
                    arxiv_id=aid_b,
                    citation_count=3,
                    returned_arxiv_id=aid_b,
                    now_ms=NOW + 20,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 20, outcome="accepted_count", citation_count=3, returned_arxiv_id=aid_b),),
                fetch_token=token,
                received_at_ms=NOW + 20,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="retention",
            owner_id="owner-1",
            now_ms=NOW + 10,
            max_claims=2,
        )
        # A was marked terminal at claim; B was claimed and then rejected at settle.
        assert calls == [aid_b]
        assert result.claimed_count == 1
        assert result.settled_count == 1
        commit_calls["n"] == 0
        assert commit_calls["n"] == 0
        by_id = {item.arxiv_id: item for item in result.state.items}
        for aid in (aid_a, aid_b):
            assert by_id[aid].status == WORK_STATUS_TERMINAL
            assert by_id[aid].last_outcome == WORK_OUTCOME_SUBJECT_MISSING
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id IN (?,?)", (aid_a, aid_b)
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM paper_versions WHERE arxiv_id IN (?,?)",
            (aid_a, aid_b),
        ).fetchone()[0] == 0
        assert list_citation_observations(c, aid_a) == []
        assert list_citation_observations(c, aid_b) == []
    finally:
        c.close()


def test_integrated_worker_fixture_preserves_selection_v0_exclusions_latest_version_and_locale_files(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        old_id = "2612.91701"
        excluded_id = "2612.91702"
        v0_id = "2612.91703"
        # Older displayed version v1 exists while retained latest v2 has different evidence.
        _seed_versioned_paper(c, old_id, version=1, now_ms=NOW)
        _seed_versioned_paper(c, old_id, version=2, now_ms=NOW + 1)
        _add_analysis(c, old_id, 1, relevance=10, now_ms=NOW + 2)
        v2_token = allocate_fetch_token(c, NOW + 3)
        v2_obs = record_arxiv_metadata_observation(
            c,
            arxiv_id=old_id,
            version=2,
            now_ms=NOW + 3,
            comments="Code: https://github.com/Org/LatestOnly",
            returned_id=f"{old_id}v2",
            fetch_token=v2_token,
        )
        assert v2_obs.accepted is True
        # Excluded paper must not become a target or change.
        _seed_versioned_paper(c, excluded_id, version=1, now_ms=NOW + 4)
        _add_analysis(
            c,
            excluded_id,
            1,
            decision="EXCLUDE",
            relevance=99,
            now_ms=NOW + 4,
        )
        # Displayed synthetic v0 gets citations only.
        _seed_versioned_paper(
            c,
            v0_id,
            version=0,
            content_source="legacy_inferred",
            now_ms=NOW + 5,
        )
        _add_analysis(
            c,
            v0_id,
            0,
            profile=LEGACY_IMPORT_PROFILE,
            relevance=5,
            now_ms=NOW + 5,
        )
        create_target_set(
            c,
            context,
            targets=[old_id, v0_id, "2612.91799", f"{old_id}@9"],
        )
        selection_before = select_displayed_records(c, context)
        assert [r["arxiv_id"] for r in selection_before] == [old_id, v0_id]
        assert [r["version"] for r in selection_before] == [1, 0]
        core_before = _core_snapshot(c)
        schema_before = [
            tuple(row)
            for row in c.execute(
                "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
            ).fetchall()
        ]
        en_path = isolated_env["data_dir"] / "2026-12-01_AI_enhanced_English.jsonl"
        zh_path = isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl"
        en_bytes = b'{"id":"2612.91701","title":"Preserved"}\n'
        zh_bytes = b'{"id":"2612.91701","title":"\xe4\xbf\x9d\xe7\x95\x99"}\n'
        en_path.write_bytes(en_bytes)
        zh_path.write_bytes(zh_bytes)

        initialize_worker_run(
            c,
            run_id="fixture",
            now_ms=NOW + 10,
            lease_ms=1000,
        )
        repo_calls = {"n": 0}

        def citation_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            count = 10 if ctx.item.arxiv_id == old_id else 0
            aid = ctx.item.arxiv_id

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=count,
                    returned_arxiv_id=aid,
                    now_ms=NOW + 10,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 10, outcome="accepted_count", citation_count=count, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        def arxiv_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.item.arxiv_id == old_id
            assert ctx.item.target_version == 1
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_arxiv_metadata_observation(
                    conn,
                    arxiv_id=old_id,
                    version=1,
                    now_ms=NOW + 10,
                    comments=(
                        "Accepted at MLSys 2026. "
                        "Code: https://github.com/Org/DisplayedOld"
                    ),
                    returned_id=f"{old_id}v1",
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="observed",
                        returned_arxiv_id=f"{old_id}v1",
                        comments=(
                            "Accepted at MLSys 2026. "
                            "Code: https://github.com/Org/DisplayedOld"
                        ),
                    ),
                ),
            )

        def repository_handler(ctx: Any) -> WorkerFetchResult:
            repo_calls["n"] += 1
            assert ctx.item.arxiv_id == old_id
            assert ctx.item.target_version == 1
            assert ctx.item.bindings
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            association_id, repo_key = ctx.item.bindings[0]

            def commit(conn: sqlite3.Connection) -> Any:
                return record_repository_observation(
                    conn,
                    repo_key=repo_key,
                    now_ms=NOW + 10,
                    archived=False,
                    stars=11,
                    forks=2,
                    pushed_at="2026-12-01T12:00:00Z",
                    fetch_token=token,
                    association_id=association_id,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 10, outcome="accessible", returned_repo=repo_key, stars=11, forks=2, pushed_at="2026-12-01T12:00:00Z"),),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: citation_handler,
                SOURCE_ARXIV: arxiv_handler,
                SOURCE_REPOSITORY: repository_handler,
            },
            run_id="fixture",
            owner_id="fixture-owner",
            now_ms=NOW + 10,
            max_claims=10,
        )
        assert result.claimed_count == 4
        assert result.settled_count == 4
        assert repo_calls["n"] == 1
        assert result.state.target_counts() == {
            "displayed": 2,
            "missing_paper": 1,
            "missing_version": 1,
        }
        source_counts = result.state.source_counts()
        assert source_counts[SOURCE_CITATION]["total"] == 2
        assert source_counts[SOURCE_ARXIV]["total"] == 1
        assert source_counts[SOURCE_REPOSITORY]["total"] == 1
        assert source_counts[SOURCE_CITATION]["outcomes"] == {
            WORK_OUTCOME_ACCEPTED: 2
        }
        assert all(item.status == WORK_STATUS_TERMINAL for item in result.state.items)
        assert all(
            item.last_outcome == WORK_OUTCOME_ACCEPTED
            for item in result.state.items
        )
        # v0 target has no arxiv or repository work at all.
        assert not any(
            item.target_position == 1
            and item.source in (SOURCE_ARXIV, SOURCE_REPOSITORY)
            for item in result.state.items
        )

        assert [
            (o.citation_count) for o in list_citation_observations(c, old_id)
        ] == [10]
        assert [
            (o.citation_count) for o in list_citation_observations(c, v0_id)
        ] == [0]
        assert list_citation_observations(c, excluded_id) == []
        old_obs = list_arxiv_metadata_observations(c, old_id, 1)
        assert [o.comments for o in old_obs] == [
            "Accepted at MLSys 2026. Code: https://github.com/Org/DisplayedOld"
        ]
        latest_obs = list_arxiv_metadata_observations(c, old_id, 2)
        assert [o.comments for o in latest_obs] == [
            "Code: https://github.com/Org/LatestOnly"
        ]
        assert list_arxiv_metadata_observations(c, v0_id, 0) == []
        assert list_arxiv_metadata_observations(c, excluded_id, 1) == []
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=2 AND ended_at IS NULL""",
            (old_id,),
        ).fetchone()[0] == 1
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/displayedold'
                 AND ended_at IS NULL""",
            (old_id,),
        ).fetchone()[0] == 1
        projected = project_paper_evidence(
            c, arxiv_id=old_id, version=1, now_ms=NOW + 50
        )
        assert projected["repositories"][0]["current"] is True
        assert projected["repositories"][0]["repo_key"] == "org/displayedold"
        assert projected["repositories"][0]["stars"] == 11
        assert projected["repositories"][0]["forks"] == 2
        assert projected["repositories"][0]["archived"] is False
        date_evidence = project_date_evidence(
            c,
            "2026-12-01",
            selection_context=context,
            preserved_files={"English": en_path, "Chinese": zh_path},
            now_ms=NOW + 55,
        )
        assert date_evidence["citations"][old_id]["count"] == 10
        assert date_evidence["citations"][v0_id]["count"] == 0
        assert date_evidence["members"][old_id]["locales"]["English"][
            "displayed_version"
        ] == 1
        assert date_evidence["versions"][f"{old_id}@1"]["repositories"][0][
            "stars"
        ] == 11
        assert date_evidence["members"][old_id]["locales"]["Chinese"][
            "version_unavailable_reason"
        ] == "no_explicit_version"
        assert date_evidence["members"][v0_id]["locales"]["English"][
            "displayed_version"
        ] == 0
        assert en_path.read_bytes() == en_bytes
        assert zh_path.read_bytes() == zh_bytes

        assert _core_snapshot(c) == core_before
        dirty = c.execute(
            "SELECT paper_date FROM publisher_dirty_dates ORDER BY paper_date"
        ).fetchall()
        assert [str(row["paper_date"]) for row in dirty] == ["2026-12-01"]
        assert select_displayed_records(c, context) == selection_before
        assert en_path.read_bytes() == en_bytes
        assert zh_path.read_bytes() == zh_bytes
        assert [
            tuple(row)
            for row in c.execute(
                "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
            ).fetchall()
        ] == schema_before
        assert load_target_set(c) is not None
    finally:
        c.close()


def test_worker_validation_corrupt_state_and_invalid_result_fail_closed(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        # Missing persisted target set.
        with pytest.raises(WorkerError):
            initialize_worker_run(c, run_id="missing", now_ms=NOW)
        aid = "2612.91801"
        _seed_versioned_paper(c, aid, now_ms=NOW)
        create_target_set(c, context, targets=[aid])

        bad_runs = [
            {"run_id": "bad id"},
            {"run_id": "x" * 129},
            {"run_id": "ok", "budgets": {"unknown": 1}},
            {"run_id": "ok", "budgets": {SEMANTIC_SCHOLAR_SOURCE: -1}},
            {"run_id": "ok", "budgets": {SEMANTIC_SCHOLAR_SOURCE: True}},
            {"run_id": "ok", "lease_ms": 0},
            {"run_id": "ok", "retry_delay_ms": 0},
            {"run_id": "ok", "budget_retry_ms": 0},
            {"run_id": "ok", "now_ms": -1},
            {"run_id": "ok", "now_ms": NOW, "clock_ms": lambda: NOW},
        ]
        for kwargs in bad_runs:
            with pytest.raises(WorkerError):
                initialize_worker_run(c, **kwargs)

        state = initialize_worker_run(
            c, run_id="valid", now_ms=NOW + 1, lease_ms=100, retry_delay_ms=500
        )
        assert state.work_count == 1
        for kwargs in (
            {"handlers": []},
            {"handlers": {"bogus": lambda ctx: None}},
            {"handlers": {SOURCE_CITATION: "not-callable"}},
            {"handlers": {SOURCE_CITATION: lambda ctx: None}, "max_claims": 0},
            {"handlers": {SOURCE_CITATION: lambda ctx: None}, "max_claims": True},
            {"handlers": {SOURCE_CITATION: lambda ctx: None}, "max_claims": MAX_WORK_ITEMS + 1},
            {"handlers": {SOURCE_CITATION: lambda ctx: None}, "owner_id": ""},
            {"handlers": {SOURCE_CITATION: lambda ctx: None}, "owner_id": "bad\x01id"},
        ):
            params = {
                "store_dir": isolated_env["store_dir"],
                "run_id": "valid",
                "owner_id": "owner",
                "now_ms": NOW + 2,
            }
            params.update(kwargs)
            with pytest.raises(WorkerError):
                run_quality_worker(c, **params)
        with pytest.raises(WorkerError):
            with write_tx(c):
                run_quality_worker(
                    c,
                    store_dir=isolated_env["store_dir"],
                    handlers={SOURCE_CITATION: lambda ctx: None},
                    run_id="valid",
                    now_ms=NOW + 2,
                )

        # Invalid handler result is isolated as a retryable failed work outcome.
        initialized_bad = initialize_worker_run(
            c,
            run_id="badresult",
            now_ms=NOW + 1,
            lease_ms=100,
            retry_delay_ms=500,
        )
        assert initialized_bad.work_count == 1
        invalid_result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: lambda ctx: WorkerFetchResult(
                    outcome="not_a_real_outcome"
                )
            },
            run_id="badresult",
            owner_id="owner",
            now_ms=NOW + 2,
            max_claims=1,
        )
        invalid_item = invalid_result.state.items[0]
        assert invalid_item.status == WORK_STATUS_RETRY_WAIT
        assert invalid_item.last_outcome == WORK_OUTCOME_FAILED
        assert invalid_item.error_class == "invalid_result"
        assert invalid_item.next_retry_at == NOW + 2 + 500

        # Corrupt persisted work/meta state fails closed with WorkerStateError.
        work_key = (
            "quality_worker_v1:run:valid:work:000000"
        )
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key=?", (work_key,)
        ).fetchone()
        raw = json.loads(row["value"])
        raw["status"] = ["terminal"]
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (json.dumps(raw), work_key),
            )
        with pytest.raises(WorkerStateError):
            inspect_worker_run(c, "valid")
    finally:
        c.close()
