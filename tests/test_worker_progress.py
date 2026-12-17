"""Round 11 worker target-binding, send-fencing, progress, and source fixtures."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
    GITHUB_SOURCE,
    PROVIDER_RATE_LIMITED,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    allocate_fetch_token,
    list_arxiv_metadata_observations,
    list_citation_observations,
    list_repository_observations,
    project_paper_evidence,
    record_arxiv_metadata_observation,
    record_citation_attempt,
    record_citation_observation,
    record_provider_failure,
    record_repository_observation,
)
from quality.targets import create_target_set, load_target_set
from quality.worker import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_BUDGET_STOPPED,
    WORK_OUTCOME_DECLARATION_MISSING,
    WORK_OUTCOME_FAILED,
    WORK_OUTCOME_FRESH,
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
from storage.db import conn, write_tx
from tests.test_worker import (
    NOW,
    _add_analysis,
    _context,
    _core_snapshot,
    _init_store,
    _seed_versioned_paper,
)


def _mutation_row_key(run_id: str, position: int) -> str:
    return f"quality_worker_v1:run:{run_id}:work:{position:06d}"


def _row_json(c: sqlite3.Connection, key: str) -> dict[str, Any]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (key,)
    ).fetchone()
    assert row is not None
    return json.loads(row["value"])


def test_worker_frozen_target_snapshot_rejects_field_mutations_and_survives_global_replacement(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.92001"
        other_id = "2612.92002"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        _seed_versioned_paper(c, aid, version=2, now_ms=NOW + 1)
        _seed_versioned_paper(c, other_id, version=1, now_ms=NOW + 2)
        create_target_set(c, context, targets=[f"{aid}@1"])
        state = initialize_worker_run(
            c, run_id="frozen", now_ms=NOW + 10, lease_ms=1000
        )
        assert state.target_set.mode == "explicit"
        assert state.target_set.targets[0].arxiv_id == aid
        assert state.target_set.targets[0].requested_version == 1
        citation_key = _mutation_row_key("frozen", 0)
        arxiv_key = _mutation_row_key("frozen", 1)
        citation_original = _row_json(c, citation_key)
        arxiv_original = _row_json(c, arxiv_key)

        # Single-field identity mutation on the citation work row.
        mutated = dict(citation_original)
        mutated["arxiv_id"] = other_id
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (json.dumps(mutated), citation_key),
            )
        with pytest.raises(WorkerStateError):
            inspect_worker_run(c, "frozen")
        calls: list[str] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.arxiv_id)
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        with pytest.raises(WorkerStateError):
            run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id="frozen",
                owner_id="owner",
                now_ms=NOW + 10,
            )
        assert calls == []
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (json.dumps(citation_original), citation_key),
            )

        # Conflicting version mutation on the arXiv work row.
        mutated_version = dict(arxiv_original)
        mutated_version["target_version"] = 2
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (json.dumps(mutated_version), arxiv_key),
            )
        with pytest.raises(WorkerStateError):
            inspect_worker_run(c, "frozen")
        with pytest.raises(WorkerStateError):
            run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id="frozen",
                owner_id="owner",
                now_ms=NOW + 10,
            )
        assert calls == []
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (json.dumps(arxiv_original), arxiv_key),
            )

        # Replacing the global target set must not rewrite the frozen run.
        create_target_set(c, context, targets=[other_id])
        frozen = inspect_worker_run(c, "frozen")
        assert [t.arxiv_id for t in frozen.target_set.targets] == [aid]
        assert [i.arxiv_id for i in frozen.items] == [aid, aid, aid]
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="frozen",
            owner_id="owner",
            now_ms=NOW + 10,
            max_claims=1,
        )
        assert calls == [aid]
        assert result.state.items[0].arxiv_id == aid
        assert result.state.items[0].status == WORK_STATUS_TERMINAL
        assert result.state.items[0].last_outcome == WORK_OUTCOME_TERMINAL
    finally:
        c.close()


def test_worker_send_admission_rechecks_provider_pause_deletion_and_lease_expiry(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        clock_box = [NOW + 10]
        policy = FreshnessPolicy(rate_limit_pause_ms=5000)

        # Provider pause after a first admitted send rejects the next send.
        aid_pause = "2612.92101"
        _seed_versioned_paper(c, aid_pause, now_ms=NOW)
        create_target_set(c, context, targets=[aid_pause])
        initialize_worker_run(
            c, run_id="pause_guard", now_ms=clock_box[0], lease_ms=1000
        )

        def pause_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            other = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                record_provider_failure(
                    other,
                    provider=SEMANTIC_SCHOLAR_SOURCE,
                    outcome=PROVIDER_RATE_LIMITED,
                    now_ms=clock_box[0],
                    retry_after_ms=5000,
                    policy=policy,
                )
            finally:
                other.close()
            assert ctx.consume_send() is False
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        paused = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: pause_handler},
            run_id="pause_guard",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
            policy=policy,
        )
        assert paused.state.items[0].status == WORK_STATUS_TERMINAL
        assert (
            paused.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        )
        with write_tx(c):
            c.execute("DELETE FROM quality_provider_state")

        # Deletion after a first send rejects the next send and settlement
        # becomes subject_missing with only one charged send.
        aid_deleted = "2612.92102"
        _seed_versioned_paper(c, aid_deleted, now_ms=NOW)
        create_target_set(c, context, targets=[aid_deleted])
        initialize_worker_run(
            c, run_id="delete_guard", now_ms=clock_box[0], lease_ms=1000
        )

        def delete_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            other = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                with write_tx(other):
                    other.execute(
                        "DELETE FROM paper_versions WHERE arxiv_id=?",
                        (aid_deleted,),
                    )
                    other.execute(
                        "DELETE FROM papers WHERE arxiv_id=?", (aid_deleted,)
                    )
            finally:
                other.close()
            assert ctx.consume_send() is False
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        deleted = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: delete_handler},
            run_id="delete_guard",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert deleted.state.items[0].status == WORK_STATUS_TERMINAL
        assert deleted.state.items[0].last_outcome == WORK_OUTCOME_SUBJECT_MISSING
        assert deleted.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1

        # Lease expiry after a first send rejects the next send, discards
        # settlement, and charges only the first send.
        aid_expire = "2612.92103"
        _seed_versioned_paper(c, aid_expire, now_ms=NOW)
        create_target_set(c, context, targets=[aid_expire])
        initialize_worker_run(
            c, run_id="expire_guard", now_ms=clock_box[0], lease_ms=50
        )

        def expire_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            clock_box[0] += 100
            assert ctx.consume_send() is False
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        expired = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: expire_handler},
            run_id="expire_guard",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert expired.discarded_count == 1
        assert expired.state.items[0].status == WORK_STATUS_LEASED
        assert expired.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        c.close()


def test_worker_global_fetch_tokens_fence_out_of_order_runs_and_require_matching_commit(
    isolated_env: dict[str, Path],
) -> None:
    c1 = _init_store(isolated_env)
    c2 = conn(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    try:
        context = _context()
        aid = "2612.92201"
        _seed_versioned_paper(c1, aid, now_ms=NOW)
        create_target_set(c1, context, targets=[aid])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c1,
            run_id="older",
            now_ms=clock_box[0],
            lease_ms=10_000,
        )
        admitted = isolated_env["root"] / "older_admitted"
        release = isolated_env["root"] / "older_release"
        old_token_file = isolated_env["root"] / "older_token"

        def old_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            old_token_file.write_text(str(token), encoding="utf-8")
            admitted.write_text("admitted", encoding="utf-8")
            deadline_wait = time.monotonic() + 3.0
            while not release.exists():
                assert time.monotonic() < deadline_wait
                time.sleep(0.005)

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=1,
                    returned_arxiv_id=aid,
                    now_ms=NOW + 30,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 10, outcome="accepted_count", citation_count=1, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        old_result: dict[str, Any] = {}

        def run_old() -> None:
            thread_conn = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                old_result["r"] = run_quality_worker(
                    thread_conn,
                    store_dir=isolated_env["store_dir"],
                    handlers={SOURCE_CITATION: old_handler},
                    run_id="older",
                    owner_id="old-owner",
                    clock_ms=lambda: clock_box[0],
                    max_claims=1,
                )
            finally:
                thread_conn.close()

        thread = threading.Thread(target=run_old)
        thread.start()
        wait_deadline = time.monotonic() + 2.0
        while not admitted.exists():
            assert time.monotonic() < wait_deadline
            time.sleep(0.005)
        old_token = int(old_token_file.read_text(encoding="utf-8"))

        clock_box[0] = NOW + 20
        initialize_worker_run(
            c2,
            run_id="newer",
            now_ms=clock_box[0],
            lease_ms=10_000,
        )
        new_tokens: list[int] = []

        def new_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            new_tokens.append(token)
            assert token > old_token

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=2,
                    returned_arxiv_id=aid,
                    now_ms=NOW + 20,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 20, outcome="accepted_count", citation_count=2, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=NOW + 20,
            )

        newer = run_quality_worker(
            c2,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: new_handler},
            run_id="newer",
            owner_id="new-owner",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        assert newer.settled_count == 1
        assert [
            o.citation_count for o in list_citation_observations(c2, aid)
        ] == [2]

        release.write_text("release", encoding="utf-8")
        thread.join(timeout=3.0)
        assert not thread.is_alive()
        old_worker = old_result["r"]
        assert old_worker.settled_count == 1
        old_item = old_worker.state.items[0]
        assert old_item.status == WORK_STATUS_RETRY_WAIT
        assert old_item.last_outcome == WORK_OUTCOME_FAILED
        assert old_item.error_class == "commit_rejected"
        assert [
            o.citation_count for o in list_citation_observations(c2, aid)
        ] == [2]

        # Accepted outcome without a commit callback never finishes accepted.
        aid_missing = "2612.92202"
        _seed_versioned_paper(c1, aid_missing, now_ms=NOW)
        create_target_set(c1, context, targets=[aid_missing])
        initialize_worker_run(
            c1, run_id="missing_commit", now_ms=clock_box[0], lease_ms=1000
        )

        def missing_commit_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        missing = run_quality_worker(
            c1,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: missing_commit_handler},
            run_id="missing_commit",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        missing_item = missing.state.items[0]
        assert missing_item.status == WORK_STATUS_RETRY_WAIT
        assert missing_item.last_outcome == WORK_OUTCOME_FAILED
        assert missing_item.error_class == "commit_missing"
        assert list_citation_observations(c1, aid_missing) == []

        # A commit that writes evidence under a different token is rolled back.
        aid_mismatch = "2612.92203"
        _seed_versioned_paper(c1, aid_mismatch, now_ms=NOW)
        create_target_set(c1, context, targets=[aid_mismatch])
        initialize_worker_run(
            c1, run_id="mismatch_commit", now_ms=clock_box[0], lease_ms=1000
        )

        def mismatch_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            other = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                other_token = allocate_fetch_token(other, clock_box[0] + 5)
            finally:
                other.close()
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=other_token,
                        received_at_ms=NOW + 20,
                        outcome="accepted_count",
                        citation_count=9,
                        returned_arxiv_id=aid_mismatch,
                    ),
                ),
            )

        mismatch = run_quality_worker(
            c1,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: mismatch_handler},
            run_id="mismatch_commit",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=1,
        )
        mismatch_item = mismatch.state.items[0]
        assert mismatch_item.status == WORK_STATUS_RETRY_WAIT
        assert mismatch_item.last_outcome == WORK_OUTCOME_FAILED
        assert mismatch_item.error_class == "commit_token_mismatch"
        assert list_citation_observations(c1, aid_mismatch) == []
    finally:
        c1.close()
        c2.close()


def test_worker_fresh_observation_and_active_not_indexed_lifetime_skip_sends(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_fresh = "2612.92301"
        aid_negative = "2612.92302"
        _seed_versioned_paper(c, aid_fresh, now_ms=NOW)
        _seed_versioned_paper(c, aid_negative, now_ms=NOW + 1)
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000,
            not_indexed_ttl_ms=DAY_MS,
        )
        token = allocate_fetch_token(c, NOW)
        fresh_obs = record_citation_observation(
            c,
            arxiv_id=aid_fresh,
            citation_count=4,
            returned_arxiv_id=aid_fresh,
            now_ms=NOW,
            fetch_token=token,
        )
        assert fresh_obs.accepted is True
        negative = record_citation_attempt(
            c,
            arxiv_id=aid_negative,
            outcome="not_indexed",
            now_ms=NOW,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            next_retry_at=NOW + DAY_MS,
            no_record_until=NOW + DAY_MS,
            policy=policy,
        )
        assert negative.accepted is True
        create_target_set(c, context, targets=[aid_fresh, aid_negative])
        clock_box = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="cache",
            now_ms=clock_box[0],
            lease_ms=1000,
            retry_delay_ms=500,
        )
        calls: list[str] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            calls.append(ctx.item.arxiv_id)
            assert ctx.item.arxiv_id == aid_negative
            assert ctx.consume_send() is True
            token_now = ctx.fetch_token
            assert token_now is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid_negative,
                    citation_count=3,
                    returned_arxiv_id=aid_negative,
                    now_ms=clock_box[0],
                    fetch_token=token_now,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token_now, received_at_ms=clock_box[0], outcome="accepted_count", citation_count=3, returned_arxiv_id=aid_negative),),
                fetch_token=token_now,
                received_at_ms=clock_box[0],
            )

        skipped = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="cache",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
            policy=policy,
        )
        assert skipped.claimed_count == 0
        assert calls == []
        by_id = {item.arxiv_id: item for item in skipped.state.items}
        assert by_id[aid_fresh].status == WORK_STATUS_TERMINAL
        assert by_id[aid_fresh].last_outcome == WORK_OUTCOME_FRESH
        assert by_id[aid_negative].status == WORK_STATUS_RETRY_WAIT
        assert by_id[aid_negative].last_outcome == WORK_OUTCOME_RETRYABLE
        assert by_id[aid_negative].next_retry_at == NOW + DAY_MS
        assert by_id[aid_negative].error_class == "not_indexed"
        assert skipped.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0

        clock_box[0] = NOW + DAY_MS
        advanced = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="cache",
            owner_id="owner",
            clock_ms=lambda: clock_box[0],
            max_claims=2,
            policy=policy,
        )
        assert calls == [aid_negative]
        assert advanced.claimed_count == 1
        assert advanced.settled_count == 1
        by_id = {item.arxiv_id: item for item in advanced.state.items}
        assert by_id[aid_fresh].last_outcome == WORK_OUTCOME_FRESH
        assert by_id[aid_negative].status == WORK_STATUS_TERMINAL
        assert by_id[aid_negative].last_outcome == WORK_OUTCOME_ACCEPTED
        assert advanced.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert [
            o.citation_count for o in list_citation_observations(c, aid_fresh)
        ] == [4]
        assert [
            o.citation_count for o in list_citation_observations(c, aid_negative)
        ] == [3]
    finally:
        c.close()


def test_successor_run_fences_active_leases_and_is_idempotent(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.92401"
        _seed_versioned_paper(c, aid, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c, run_id="active_prev", now_ms=NOW + 10, lease_ms=1000
        )
        claimed = isolated_env["root"] / "successor_claimed"
        release = isolated_env["root"] / "successor_release"

        def blocking_handler(ctx: Any) -> WorkerFetchResult:
            claimed.write_text("claimed", encoding="utf-8")
            deadline_wait = time.monotonic() + 3.0
            while not release.exists():
                assert time.monotonic() < deadline_wait
                time.sleep(0.005)
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        result_box: dict[str, Any] = {}

        def run_worker() -> None:
            thread_conn = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                result_box["r"] = run_quality_worker(
                    thread_conn,
                    store_dir=isolated_env["store_dir"],
                    handlers={SOURCE_CITATION: blocking_handler},
                    run_id="active_prev",
                    owner_id="owner",
                    now_ms=NOW + 10,
                    max_claims=1,
                )
            finally:
                thread_conn.close()

        thread = threading.Thread(target=run_worker)
        thread.start()
        wait_deadline = time.monotonic() + 2.0
        while not claimed.exists():
            assert time.monotonic() < wait_deadline
            time.sleep(0.005)
        with pytest.raises(WorkerError):
            create_successor_worker_run(
                c,
                previous_run_id="active_prev",
                run_id="active_next",
                now_ms=NOW + 10,
            )
        release.write_text("release", encoding="utf-8")
        thread.join(timeout=3.0)
        assert not thread.is_alive()
        assert result_box["r"].state.items[0].status == WORK_STATUS_TERMINAL

        successor = create_successor_worker_run(
            c,
            previous_run_id="active_prev",
            run_id="active_next",
            now_ms=NOW + 20,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 7},
        )
        assert successor.previous_run_id == "active_prev"
        assert successor.target_set == inspect_worker_run(
            c, "active_prev"
        ).target_set
        assert successor.items[0].status == WORK_STATUS_TERMINAL
        assert successor.items[0].last_outcome == WORK_OUTCOME_TERMINAL
        assert successor.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert successor.budgets[SEMANTIC_SCHOLAR_SOURCE].limit == 7
        repeated = create_successor_worker_run(
            c,
            previous_run_id="active_prev",
            run_id="active_next",
            now_ms=NOW + 30,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 7},
        )
        assert repeated.created_at_ms == successor.created_at_ms
        no_calls: list[str] = []

        def never(ctx: Any) -> WorkerFetchResult:
            no_calls.append(ctx.item.work_id)
            raise AssertionError("terminal carried work must not run")

        idle = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: never},
            run_id="active_next",
            owner_id="owner2",
            now_ms=NOW + 30,
            max_claims=1,
        )
        assert idle.claimed_count == 0
        assert no_calls == []
    finally:
        c.close()


def test_repository_runs_with_existing_verified_declaration_when_arxiv_is_paused_and_keeps_partial_bindings(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.92501"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        stale_ms = NOW - 40 * DAY_MS
        token0 = allocate_fetch_token(c, stale_ms)
        observation = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            now_ms=stale_ms,
            comments=(
                "Code: https://github.com/Org/One "
                "and https://github.com/Org/Two"
            ),
            returned_id=f"{aid}v1",
            fetch_token=token0,
        )
        assert observation.accepted is True
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 2
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock_box = [NOW + 10]
        policy = FreshnessPolicy(rate_limit_pause_ms=60_000)
        initialize_worker_run(
            c,
            run_id="repo_ready",
            now_ms=clock_box[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )
        record_provider_failure(
            c,
            provider=ARXIV_SOURCE,
            outcome=PROVIDER_RATE_LIMITED,
            now_ms=clock_box[0],
            retry_after_ms=60_000,
            policy=policy,
        )
        arxiv_calls: list[str] = []
        repo_calls = {"n": 0}

        def citation_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        def arxiv_handler(ctx: Any) -> WorkerFetchResult:
            arxiv_calls.append(ctx.item.work_id)
            raise AssertionError("paused arxiv work must not send")

        def repository_handler(ctx: Any) -> WorkerFetchResult:
            repo_calls["n"] += 1
            assert ctx.item.source == SOURCE_REPOSITORY
            completed = set(ctx.item.completed_bindings)
            todo = [
                binding
                for binding in ctx.item.bindings
                if binding not in completed
            ]
            assert todo
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            association_id, repo_key = todo[0]

            def commit(conn: sqlite3.Connection) -> Any:
                return record_repository_observation(
                    conn,
                    repo_key=repo_key,
                    now_ms=clock_box[0],
                    archived=False,
                    stars=5,
                    forks=1,
                    pushed_at="2026-12-01T12:00:00Z",
                    fetch_token=token,
                    association_id=association_id,
                )

            settlement = WorkerSettlement(
                fetch_token=token,
                received_at_ms=clock_box[0],
                outcome="accessible",
                returned_repo=repo_key,
                stars=5,
                forks=1,
                pushed_at="2026-12-01T12:00:00Z",
            )
            if len(completed) == 0:
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_RETRYABLE,
                    settlements=(settlement,),
                    retry_after_ms=500,
                    error_class="partial_bindings",
                    completed_bindings=(todo[0],),
                )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(settlement,),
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
            run_id="repo_ready",
            owner_id="owner-1",
            clock_ms=lambda: clock_box[0],
            max_claims=3,
            policy=policy,
        )
        assert arxiv_calls == []
        by_source = {item.source: item for item in first.state.items}
        assert by_source[SOURCE_ARXIV].status == WORK_STATUS_RETRY_WAIT
        assert by_source[SOURCE_ARXIV].last_outcome == WORK_OUTCOME_PROVIDER_PAUSED
        repo_item = by_source[SOURCE_REPOSITORY]
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.last_outcome == WORK_OUTCOME_RETRYABLE
        assert len(repo_item.completed_bindings) == 1
        assert repo_calls["n"] == 1
        repo_obs = list_repository_observations(c, "org/one") + list_repository_observations(c, "org/two")
        assert len(repo_obs) == 1

        clock_box[0] = repo_item.next_retry_at or 0
        second = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="repo_ready",
            owner_id="owner-2",
            clock_ms=lambda: clock_box[0],
            max_claims=3,
            policy=policy,
        )
        assert arxiv_calls == []
        final_by_source = {item.source: item for item in second.state.items}
        assert final_by_source[SOURCE_ARXIV].last_outcome == WORK_OUTCOME_PROVIDER_PAUSED
        final_repo = final_by_source[SOURCE_REPOSITORY]
        assert final_repo.status == WORK_STATUS_TERMINAL
        assert final_repo.last_outcome == WORK_OUTCOME_ACCEPTED
        assert len(final_repo.completed_bindings) == 2
        assert repo_calls["n"] == 2
        assert len(list_repository_observations(c, "org/one")) == 1
        assert len(list_repository_observations(c, "org/two")) == 1
    finally:
        c.close()


def test_worker_reports_missing_target_dispositions_and_source_counts(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.92601"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(
            c,
            context,
            targets=[f"{aid}@1", "2612.99998", f"{aid}@9"],
        )
        state = initialize_worker_run(
            c,
            run_id="missing_fixture",
            now_ms=NOW + 10,
            lease_ms=1000,
        )
        assert state.target_counts() == {
            "missing_paper": 1,
            "missing_version": 1,
            "stored_not_displayed": 1,
        }
        counts = state.source_counts()
        assert counts[SOURCE_CITATION]["total"] == 1
        assert counts[SOURCE_ARXIV]["total"] == 1
        assert counts[SOURCE_REPOSITORY]["total"] == 1
        assert counts[SOURCE_CITATION]["statuses"][WORK_STATUS_PENDING] == 1
        assert [item.source for item in state.items] == [
            SOURCE_CITATION,
            SOURCE_ARXIV,
            SOURCE_REPOSITORY,
        ]

        def citation_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_citation_observation(
                    conn,
                    arxiv_id=aid,
                    citation_count=0,
                    returned_arxiv_id=aid,
                    now_ms=NOW + 10,
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 10, outcome="accepted_count", citation_count=0, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        def arxiv_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: sqlite3.Connection) -> Any:
                return record_arxiv_metadata_observation(
                    conn,
                    arxiv_id=aid,
                    version=1,
                    now_ms=NOW + 10,
                    comments="No repository link",
                    returned_id=f"{aid}v1",
                    fetch_token=token,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 10, outcome="observed", returned_arxiv_id=f"{aid}v1", comments="No repository link"),),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        def repository_handler(ctx: Any) -> WorkerFetchResult:
            raise AssertionError("missing declaration should not invoke handler")

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: citation_handler,
                SOURCE_ARXIV: arxiv_handler,
                SOURCE_REPOSITORY: repository_handler,
            },
            run_id="missing_fixture",
            owner_id="owner",
            now_ms=NOW + 10,
            max_claims=3,
        )
        assert result.claimed_count == 2
        assert result.state.target_counts() == {
            "missing_paper": 1,
            "missing_version": 1,
            "stored_not_displayed": 1,
        }
        final_counts = result.state.source_counts()
        assert final_counts[SOURCE_CITATION]["outcomes"] == {
            WORK_OUTCOME_ACCEPTED: 1
        }
        assert final_counts[SOURCE_ARXIV]["outcomes"] == {
            WORK_OUTCOME_ACCEPTED: 1
        }
        assert final_counts[SOURCE_REPOSITORY]["outcomes"] == {
            WORK_OUTCOME_DECLARATION_MISSING: 1
        }
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_TERMINAL
        assert repo_item.last_outcome == WORK_OUTCOME_DECLARATION_MISSING
        assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 1
        assert c.execute("SELECT COUNT(*) FROM paper_versions").fetchone()[0] == 1
    finally:
        c.close()
