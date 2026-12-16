"""Round 12 regressions for worker settlement, dispatch fencing, successors, and readiness."""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

import quality.worker as worker_module
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
    CommitResult,
    GITHUB_SOURCE,
    REPOSITORY_INACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    allocate_fetch_token,
    list_citation_observations,
    list_repository_observations,
    record_citation_observation,
    record_repository_attempt,
    record_repository_observation,
)
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_BUDGET_STOPPED,
    WORK_OUTCOME_FAILED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_TERMINAL,
    WORK_STATUS_LEASED,
    WORK_STATUS_RETRY_WAIT,
    WORK_STATUS_TERMINAL,
    WorkerError,
    WorkerFetchResult,
    WorkerSettlement,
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
    _init_store,
    _seed_versioned_paper,
)

DATE = "2026-12-01"


def _cite_observation(
    c: Any,
    aid: str,
    count: int,
    token: int,
    now_ms: int,
):
    return record_citation_observation(
        c,
        arxiv_id=aid,
        citation_count=count,
        returned_arxiv_id=aid,
        now_ms=now_ms,
        fetch_token=token,
    )


def _repo_bindings(c: Any, aid: str, version: int = 1) -> list[tuple[int, str]]:
    rows = c.execute(
        """SELECT association_id, repo_key
           FROM quality_repository_associations
           WHERE arxiv_id=? AND version=? AND ended_at IS NULL
           ORDER BY association_id ASC""",
        (aid, version),
    ).fetchall()
    return [(int(row["association_id"]), str(row["repo_key"])) for row in rows]


def _seed_repo_work(c: Any, aid: str, now_ms: int) -> list[tuple[int, str]]:
    from quality.storage import record_arxiv_metadata_observation

    _seed_versioned_paper(c, aid, version=1, now_ms=now_ms)
    token = allocate_fetch_token(c, now_ms)
    observed = record_arxiv_metadata_observation(
        c,
        arxiv_id=aid,
        version=1,
        now_ms=now_ms,
        comments=(
            "Code: https://github.com/Org/One "
            "and https://github.com/Org/Two"
        ),
        returned_id=f"{aid}v1",
        fetch_token=token,
    )
    assert observed.accepted is True
    return _repo_bindings(c, aid)


def _terminal_handlers() -> dict[str, Any]:
    def citation(ctx: Any) -> WorkerFetchResult:
        return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

    def arxiv(ctx: Any) -> WorkerFetchResult:
        return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

    return {SOURCE_CITATION: citation, SOURCE_ARXIV: arxiv}


def test_task5b_wrong_target_retry_rolls_back_and_keeps_token_unchanged(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_a = "2612.18001"
        aid_b = "2612.18002"
        _seed_versioned_paper(c, aid_a, version=1, now_ms=NOW)
        _seed_versioned_paper(c, aid_b, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid_a])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="wrong_retry",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )
        token_box: dict[str, int] = {}

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            token_box["token"] = token

            def commit(conn: Any) -> Any:
                return _cite_observation(conn, aid_b, 9, token, clock[0])

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accepted_count", citation_count=9, returned_arxiv_id=aid_b),),
                fetch_token=token,
                received_at_ms=clock[0],
                retry_after_ms=250,
                error_class="wrong_target",
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="wrong_retry",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        item = result.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_FAILED
        assert item.error_class == "commit_mismatch"
        assert list_citation_observations(c, aid_b) == []
        assert list_citation_observations(c, aid_a) == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        # The validly charged grant remains charged; no wrong-target evidence exists.
        assert token_box["token"] >= 1
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
    finally:
        c.close()


@pytest.mark.parametrize(
    ("variant", "expected_error"),
    [
        ("missing_commit", "commit_missing"),
        ("receipt_before_admission", "commit_receipt_mismatch"),
        ("receipt_after_lease", "commit_receipt_mismatch"),
        ("rejected_commit", "commit_rejected"),
    ],
)
def test_task5b_receipt_and_accepted_commit_validation(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    variant: str,
    expected_error: str,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18010"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        lease_ms = 50 if variant == "receipt_after_lease" else 1000
        initialize_worker_run(
            c,
            run_id=f"receipt_{variant}",
            now_ms=clock[0],
            lease_ms=lease_ms,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )
        if variant == "rejected_commit":
            def rejecting_record(*args: Any, **kwargs: Any) -> Any:
                return CommitResult(
                    accepted=False,
                    outcome="stale_ignored",
                    stale=True,
                    publication_token=0,
                )

            import quality.worker_settlement as settlement_module

            monkeypatch.setattr(
                settlement_module, "record_citation_observation", rejecting_record
            )

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            if variant == "missing_commit":
                return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)
            receipt = clock[0]
            if variant == "receipt_before_admission":
                receipt = clock[0] - 1
            elif variant == "receipt_after_lease":
                receipt = clock[0] + 60
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=receipt,
                        outcome="accepted_count",
                        citation_count=4,
                        returned_arxiv_id=aid,
                    ),
                ),
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id=f"receipt_{variant}",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        item = result.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_FAILED
        assert item.error_class == expected_error
        assert list_citation_observations(c, aid) == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        c.close()

def test_task5b_partial_completion_without_write_is_rejected(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18020"
        bindings = _seed_repo_work(c, aid, NOW)
        assert len(bindings) == 2
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="partial_no_write",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.item.source == SOURCE_REPOSITORY
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                commit=None,
                fetch_token=token,
                received_at_ms=clock[0],
                retry_after_ms=500,
                error_class="partial_bindings",
                completed_bindings=(ctx.item.bindings[0],),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="partial_no_write",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.last_outcome == WORK_OUTCOME_FAILED
        assert repo_item.error_class == "commit_mismatch"
        assert repo_item.completed_bindings == ()
        assert list_repository_observations(c, "org/one") == []
        assert list_repository_observations(c, "org/two") == []
    finally:
        c.close()


def test_task5b_single_token_accepted_multi_repo_is_rejected(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18030"
        bindings = _seed_repo_work(c, aid, NOW)
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="single_token_repo",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            association_id, repo_key = ctx.item.bindings[0]

            def commit(conn: Any) -> Any:
                return record_repository_observation(
                    conn,
                    repo_key=repo_key,
                    now_ms=clock[0],
                    archived=False,
                    stars=3,
                    forks=1,
                    fetch_token=token,
                    association_id=association_id,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accessible", returned_repo=repo_key, stars=3, forks=1),),
                fetch_token=token,
                received_at_ms=clock[0],
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="single_token_repo",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.last_outcome == WORK_OUTCOME_FAILED
        assert repo_item.error_class == "commit_mismatch"
        assert repo_item.completed_bindings == ()
        for _assoc, repo_key in bindings:
            assert list_repository_observations(c, repo_key) == []
    finally:
        c.close()


def test_task5b_two_repository_tokens_commit_distinct_bindings(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18040"
        bindings = _seed_repo_work(c, aid, NOW)
        assert len(bindings) == 2
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="two_tokens_repo",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )
        tokens: list[int] = []

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            first_token = ctx.fetch_token
            first_grant = ctx.current_grant
            assert first_token is not None and first_grant is not None
            first_binding = (first_grant.association_id, first_grant.repo_key)
            assert ctx.consume_send() is True
            second_token = ctx.fetch_token
            second_grant = ctx.current_grant
            assert second_token is not None and second_grant is not None
            second_binding = (second_grant.association_id, second_grant.repo_key)
            assert first_token != second_token
            assert first_binding != second_binding
            tokens.extend([first_token, second_token])

            def commit(conn: Any) -> Any:
                first = record_repository_observation(
                    conn,
                    repo_key=first_binding[1],
                    now_ms=clock[0],
                    archived=False,
                    stars=3,
                    forks=1,
                    fetch_token=first_token,
                    association_id=first_binding[0],
                )
                assert first.accepted is True
                second = record_repository_observation(
                    conn,
                    repo_key=second_binding[1],
                    now_ms=clock[0],
                    archived=False,
                    stars=4,
                    forks=2,
                    fetch_token=second_token,
                    association_id=second_binding[0],
                )
                return second

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=first_token,
                        received_at_ms=clock[0],
                        outcome="accessible",
                        returned_repo=first_binding[1],
                        stars=3,
                        forks=1,
                    ),
                    WorkerSettlement(
                        fetch_token=second_token,
                        received_at_ms=clock[0],
                        outcome="accessible",
                        returned_repo=second_binding[1],
                        stars=4,
                        forks=2,
                    ),
                ),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="two_tokens_repo",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_TERMINAL
        assert repo_item.last_outcome == WORK_OUTCOME_ACCEPTED
        assert len(repo_item.completed_bindings) == 2
        assert len(tokens) == 2 and len(set(tokens)) == 2
        assert len(list_repository_observations(c, "org/one")) == 1
        assert len(list_repository_observations(c, "org/two")) == 1
    finally:
        c.close()


def test_task5b_commit_crossing_lease_revokes_before_dispatch_and_recovers(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18050"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="commit_cross",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_write_tx = worker_module.write_tx
        crossed = {"done": False, "tx_count": 0}

        @contextmanager
        def crossing_write_tx(conn_arg: Any, **kwargs: Any):
            with original_write_tx(conn_arg, **kwargs) as tx_conn:
                yield tx_conn
            crossed["tx_count"] += 1
            # First write_tx is the claim; second is the send admission COMMIT.
            if not crossed["done"] and crossed["tx_count"] == 2:
                crossed["done"] = True
                clock[0] += 51

        monkeypatch.setattr(worker_module, "write_tx", crossing_write_tx)
        send_calls = {"n": 0}

        def crossing_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is False
            assert ctx.fetch_token is None
            send_calls["n"] += 1
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_FAILED,
                error_class="lease_expired",
                retry_after_ms=100,
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: crossing_handler},
            run_id="commit_cross",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert crossed["done"] is True
        assert send_calls["n"] == 1
        assert first.claimed_count == 1
        assert first.discarded_count == 1
        assert first.settled_count == 0
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "commit_cross").items[0]
        assert item.status == WORK_STATUS_LEASED
        assert item.send_tokens == ()
        assert item.send_grants == ()
        assert list_citation_observations(c, aid) == []
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0

        # Expire the lease and recover; only the recovered send consumes budget.
        monkeypatch.setattr(worker_module, "write_tx", original_write_tx)
        clock[0] = NOW + 10 + 60
        recovered_calls = {"n": 0}

        def recovered_handler(ctx: Any) -> WorkerFetchResult:
            recovered_calls["n"] += 1
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: Any) -> Any:
                return _cite_observation(conn, aid, 6, token, clock[0])

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accepted_count", citation_count=6, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock[0],
            )

        recovered = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: recovered_handler},
            run_id="commit_cross",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert recovered_calls["n"] == 1
        assert recovered.settled_count == 1
        assert recovered.state.items[0].status == WORK_STATUS_TERMINAL
        assert recovered.state.items[0].last_outcome == WORK_OUTCOME_ACCEPTED
        assert recovered.state.items[0].attempt_count == 2
        assert recovered.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert [obs.citation_count for obs in list_citation_observations(c, aid)] == [6]
    finally:
        c.close()


def test_task5b_slow_inflight_response_is_discarded_and_recoverable(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18060"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="slow_response",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 2},
        )
        commit_called = {"n": 0}

        def slow_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            clock[0] += 60

            def commit(conn: Any) -> Any:
                commit_called["n"] += 1
                return _cite_observation(conn, aid, 9, token, NOW + 10)

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=NOW + 10, outcome="accepted_count", citation_count=9, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: slow_handler},
            run_id="slow_response",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert commit_called["n"] == 0
        assert first.discarded_count == 1
        assert first.settled_count == 0
        assert list_citation_observations(c, aid) == []
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        # Still leased until expiry recovery claims it.
        assert inspect_worker_run(c, "slow_response").items[0].status == WORK_STATUS_LEASED

        clock[0] = NOW + 10 + 60

        def recovery_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: Any) -> Any:
                return _cite_observation(conn, aid, 2, token, clock[0])

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accepted_count", citation_count=2, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock[0],
            )

        recovered = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: recovery_handler},
            run_id="slow_response",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert recovered.settled_count == 1
        assert recovered.state.items[0].last_outcome == WORK_OUTCOME_ACCEPTED
        assert recovered.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 2
        assert [obs.citation_count for obs in list_citation_observations(c, aid)] == [2]
    finally:
        c.close()


def test_task5b_competing_successors_retire_predecessor_and_forward_work(
    isolated_env: dict[str, Path],
) -> None:
    c1 = _init_store(isolated_env)
    c2 = conn(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    try:
        context = _context()
        aid_a = "2612.18070"
        aid_b = "2612.18071"
        _seed_versioned_paper(c1, aid_a, version=1, now_ms=NOW)
        _seed_versioned_paper(c1, aid_b, version=1, now_ms=NOW)
        create_target_set(c1, context, targets=[aid_a, aid_b])
        clock = [NOW + 10]
        initialize_worker_run(
            c1,
            run_id="predecessor",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budget_retry_ms=5000,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        first_calls: list[str] = []

        def first_handler(ctx: Any) -> WorkerFetchResult:
            aid = ctx.item.arxiv_id
            first_calls.append(aid)
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: Any) -> Any:
                return _cite_observation(conn, aid, 3, token, clock[0])

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accepted_count", citation_count=3, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock[0],
            )

        first = run_quality_worker(
            c1,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: first_handler},
            run_id="predecessor",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        by_aid = {item.arxiv_id: item for item in first.state.items}
        assert first_calls == [aid_a]
        assert by_aid[aid_a].status == WORK_STATUS_TERMINAL
        assert by_aid[aid_a].last_outcome == WORK_OUTCOME_ACCEPTED
        assert by_aid[aid_b].status == WORK_STATUS_RETRY_WAIT
        assert by_aid[aid_b].last_outcome == WORK_OUTCOME_BUDGET_STOPPED
        retry_at = by_aid[aid_b].next_retry_at
        assert retry_at is not None

        # Competing handoffs from independent connections: only one wins even concurrently.
        results: dict[str, Any] = {}
        errors: list[Exception] = []
        barrier = threading.Barrier(2)

        def handoff(name: str) -> None:
            thread_conn = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                barrier.wait(timeout=2.0)
                results[name] = create_successor_worker_run(
                    thread_conn,
                    previous_run_id="predecessor",
                    run_id=name,
                    now_ms=retry_at,
                )
            except Exception as exc:  # pragma: no cover - asserted below
                errors.append(exc)
            finally:
                thread_conn.close()

        threads = [
            threading.Thread(target=handoff, args=("successor_a",)),
            threading.Thread(target=handoff, args=("successor_b",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5.0)
            assert not thread.is_alive()
        assert len(results) == 1
        assert len(errors) == 1
        assert isinstance(errors[0], WorkerError)
        winner = next(iter(results))
        loser = "successor_b" if winner == "successor_a" else "successor_a"
        winner_state = results[winner]
        assert winner_state.previous_run_id == "predecessor"

        # Same successor id is idempotent; competing id is rejected.
        repeated = create_successor_worker_run(
            c1,
            previous_run_id="predecessor",
            run_id=winner,
            now_ms=retry_at + 1,
        )
        assert repeated.created_at_ms == winner_state.created_at_ms
        with pytest.raises(WorkerError):
            create_successor_worker_run(
                c2,
                previous_run_id="predecessor",
                run_id=loser,
                now_ms=retry_at + 1,
            )
        retired = inspect_worker_run(c2, "predecessor")
        assert retired.retired is True
        assert retired.successor_run_id == winner
        meta_keys = [
            str(row["key"])
            for row in c2.execute(
                "SELECT key FROM schema_meta WHERE key LIKE 'quality_worker_v1:run:%'"
            ).fetchall()
        ]
        assert any(f":run:{winner}:" in key for key in meta_keys)
        assert not any(f":run:{loser}:" in key for key in meta_keys)

        # Retired predecessor cannot claim or charge even once retry time arrives.
        retired_calls: list[str] = []

        def retired_handler(ctx: Any) -> WorkerFetchResult:
            retired_calls.append(ctx.item.work_id)
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        clock[0] = retry_at
        stale_run = run_quality_worker(
            c2,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: retired_handler},
            run_id="predecessor",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=2,
        )
        assert stale_run.claimed_count == 0
        assert retired_calls == []
        assert stale_run.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1

        # Successor carries terminal work and timing and sends only for the outstanding target.
        successor_calls: list[str] = []

        def successor_handler(ctx: Any) -> WorkerFetchResult:
            aid = ctx.item.arxiv_id
            successor_calls.append(aid)
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None

            def commit(conn: Any) -> Any:
                return _cite_observation(conn, aid, 8, token, clock[0])

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accepted_count", citation_count=8, returned_arxiv_id=aid),),
                fetch_token=token,
                received_at_ms=clock[0],
            )

        successor_run = run_quality_worker(
            c1,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: successor_handler},
            run_id=winner,
            owner_id="owner-3",
            clock_ms=lambda: clock[0],
            max_claims=2,
        )
        assert successor_calls == [aid_b]
        successor_by_aid = {
            item.arxiv_id: item for item in successor_run.state.items
        }
        assert successor_by_aid[aid_a].status == WORK_STATUS_TERMINAL
        assert successor_by_aid[aid_b].status == WORK_STATUS_TERMINAL
        assert successor_by_aid[aid_b].last_outcome == WORK_OUTCOME_ACCEPTED
        assert successor_run.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert [obs.citation_count for obs in list_citation_observations(c1, aid_a)] == [3]
        assert [obs.citation_count for obs in list_citation_observations(c1, aid_b)] == [8]
    finally:
        c1.close()
        c2.close()


def test_task5b_repository_readiness_per_binding_backoff_and_due_sends(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18080"
        bindings = _seed_repo_work(c, aid, NOW)
        bindings_by_repo = {repo: assoc for assoc, repo in bindings}
        assert set(bindings_by_repo) == {"org/one", "org/two"}
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10 * DAY_MS,
            repository_freshness_ms=10 * DAY_MS,
            transient_retry_ms=1000,
        )
        # Fresh public observations for both repositories first.
        for offset, repo_key in enumerate(("org/one", "org/two"), start=1):
            obs = record_repository_observation(
                c,
                repo_key=repo_key,
                now_ms=NOW + offset,
                archived=False,
                stars=10 + offset,
                forks=1,
                fetch_token=allocate_fetch_token(c, NOW + offset),
                association_id=bindings_by_repo[repo_key],
                policy=policy,
            )
            assert obs.accepted is True
        # Definitive inaccessible results with future due retries override old success.
        due_one = NOW + 500
        due_two = NOW + 100
        for offset, (repo_key, due) in enumerate(
            (("org/one", due_one), ("org/two", due_two)), start=3
        ):
            decl = c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND version=1 AND repo_key=?
                   ORDER BY declaration_id DESC LIMIT 1""",
                (aid, repo_key),
            ).fetchone()[0]
            attempt = record_repository_attempt(
                c,
                repo_key=repo_key,
                outcome=REPOSITORY_INACCESSIBLE,
                now_ms=NOW + offset,
                error_class="private_or_missing",
                next_retry_at=due,
                fetch_token=allocate_fetch_token(c, NOW + offset),
                declaration_id=int(decl),
                association_id=bindings_by_repo[repo_key],
                policy=policy,
            )
            assert attempt.accepted is True

        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="repo_readiness",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=100,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )
        sent: list[tuple[Any, ...]] = []

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            grant = ctx.current_grant
            token = ctx.fetch_token
            assert grant is not None and token is not None
            binding = (grant.association_id, grant.repo_key)
            sent.append(binding)

            def commit(conn: Any) -> Any:
                return record_repository_observation(
                    conn,
                    repo_key=grant.repo_key,
                    now_ms=clock[0],
                    archived=False,
                    stars=11,
                    forks=1,
                    fetch_token=token,
                    association_id=grant.association_id,
                    policy=policy,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accessible", returned_repo=grant.repo_key, stars=11, forks=1),),
                fetch_token=token,
                received_at_ms=clock[0],
                retry_after_ms=0,
                error_class="partial_bindings",
                completed_bindings=(binding,),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        # Before any retry is due, repository work must remain in backoff (not terminal fresh).
        before = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="repo_readiness",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
            policy=policy,
        )
        repo_item = next(
            item for item in before.state.items if item.source == SOURCE_REPOSITORY
        )
        assert sent == []
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.next_retry_at == due_two
        assert repo_item.last_outcome == WORK_OUTCOME_RETRYABLE

        # At the earlier due time only the due binding is sent while the other stays backed off.
        clock[0] = due_two
        at_due = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="repo_readiness",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        repo_item = next(
            item for item in at_due.state.items if item.source == SOURCE_REPOSITORY
        )
        assert sent == [(bindings_by_repo["org/two"], "org/two")]
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.completed_bindings == (
            (bindings_by_repo["org/two"], "org/two"),
        )
        assert repo_item.next_retry_at == due_one

        # Before due_one the remaining binding stays waiting; at due_one it is sent.
        clock[0] = due_one - 1
        waiting = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="repo_readiness",
            owner_id="owner-3",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        assert sent == [(bindings_by_repo["org/two"], "org/two")]
        assert waiting.claimed_count == 0
        waiting_item = next(
            item for item in waiting.state.items if item.source == SOURCE_REPOSITORY
        )
        assert waiting_item.status == WORK_STATUS_RETRY_WAIT
        assert waiting_item.next_retry_at == due_one

        clock[0] = due_one
        final = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="repo_readiness",
            owner_id="owner-4",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        final_item = next(
            item for item in final.state.items if item.source == SOURCE_REPOSITORY
        )
        assert sent == [
            (bindings_by_repo["org/two"], "org/two"),
            (bindings_by_repo["org/one"], "org/one"),
        ]
        assert final_item.status == WORK_STATUS_RETRY_WAIT
        assert set(final_item.completed_bindings) == set(bindings)
    finally:
        c.close()


def test_task5b_repository_readiness_recovered_and_fresh_controls(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18090"
        bindings = _seed_repo_work(c, aid, NOW)
        by_repo = {repo: assoc for assoc, repo in bindings}
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10 * DAY_MS,
            repository_freshness_ms=10 * DAY_MS,
            transient_retry_ms=1000,
        )
        # Store old successes and then one accessible recovery for org/one.
        for offset, repo_key in enumerate(("org/one", "org/two"), start=1):
            assert record_repository_observation(
                c,
                repo_key=repo_key,
                now_ms=NOW + offset,
                archived=False,
                stars=1,
                forks=1,
                fetch_token=allocate_fetch_token(c, NOW + offset),
                association_id=by_repo[repo_key],
                policy=policy,
            ).accepted
        decl = c.execute(
            """SELECT declaration_id FROM quality_repository_declarations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/one'
               ORDER BY declaration_id DESC LIMIT 1""",
            (aid,),
        ).fetchone()[0]
        assert record_repository_attempt(
            c,
            repo_key="org/one",
            outcome=REPOSITORY_INACCESSIBLE,
            now_ms=NOW + 3,
            error_class="private_or_missing",
            next_retry_at=NOW + 100,
            fetch_token=allocate_fetch_token(c, NOW + 3),
            declaration_id=int(decl),
            association_id=by_repo["org/one"],
            policy=policy,
        ).accepted
        # Recovery observation for org/one clears definitive blocked state.
        assert record_repository_observation(
            c,
            repo_key="org/one",
            now_ms=NOW + 10,
            archived=False,
            stars=9,
            forks=2,
            fetch_token=allocate_fetch_token(c, NOW + 10),
            association_id=by_repo["org/one"],
            policy=policy,
        ).accepted

        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 20]
        initialize_worker_run(
            c,
            run_id="repo_fresh",
            now_ms=clock[0],
            lease_ms=1000,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )
        calls = {"n": 0}

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            calls["n"] += 1
            raise AssertionError("fresh accessible evidence must not send")

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="repo_fresh",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
            policy=policy,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert calls["n"] == 0
        assert repo_item.status == WORK_STATUS_TERMINAL
        assert repo_item.last_outcome in ("fresh", "terminal")
    finally:
        c.close()


def test_task5b_ready_repository_binding_sends_while_other_backs_off(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18100"
        bindings = _seed_repo_work(c, aid, NOW)
        by_repo = {repo: assoc for assoc, repo in bindings}
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10 * DAY_MS,
            repository_freshness_ms=10 * DAY_MS,
            transient_retry_ms=1000,
        )
        decl = c.execute(
            """SELECT declaration_id FROM quality_repository_declarations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/one'
               ORDER BY declaration_id DESC LIMIT 1""",
            (aid,),
        ).fetchone()[0]
        due = NOW + 1000
        assert record_repository_attempt(
            c,
            repo_key="org/one",
            outcome=REPOSITORY_INACCESSIBLE,
            now_ms=NOW + 1,
            error_class="private_or_missing",
            next_retry_at=due,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            declaration_id=int(decl),
            association_id=by_repo["org/one"],
            policy=policy,
        ).accepted
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="ready_while_waiting",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=100,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )
        sent: list[tuple[int, str]] = []

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            grant = ctx.current_grant
            token = ctx.fetch_token
            assert grant is not None and token is not None
            binding = (grant.association_id, grant.repo_key)
            sent.append(binding)

            def commit(conn: Any) -> Any:
                return record_repository_observation(
                    conn,
                    repo_key=grant.repo_key,
                    now_ms=clock[0],
                    archived=False,
                    stars=7,
                    forks=1,
                    fetch_token=token,
                    association_id=grant.association_id,
                    policy=policy,
                )

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                settlements=(WorkerSettlement(fetch_token=token, received_at_ms=clock[0], outcome="accessible", returned_repo=grant.repo_key, stars=7, forks=1),),
                fetch_token=token,
                received_at_ms=clock[0],
                retry_after_ms=0,
                error_class="partial_bindings",
                completed_bindings=(binding,),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="ready_while_waiting",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
            policy=policy,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert sent == [(by_repo["org/two"], "org/two")]
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.completed_bindings == (
            (by_repo["org/two"], "org/two"),
        )
        assert repo_item.next_retry_at == due
    finally:
        c.close()


def test_task5b_completed_binding_rejects_non_definitive_attempt_write(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.18110"
        bindings = _seed_repo_work(c, aid, NOW)
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="nondefinitive_complete",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            grant = ctx.current_grant
            token = ctx.fetch_token
            assert grant is not None and token is not None
            association_id, repo_key = grant.association_id, grant.repo_key
            assert association_id is not None and repo_key is not None

            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome="timeout",
                        error_class="timeout",
                        next_retry_at=clock[0] + 500,
                    ),
                ),
                retry_after_ms=500,
                error_class="partial_bindings",
                completed_bindings=((association_id, repo_key),),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="nondefinitive_complete",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.error_class == "commit_mismatch"
        assert repo_item.completed_bindings == ()
        for _assoc, repo_key in bindings:
            assert list_repository_observations(c, repo_key) == []
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE outcome='timeout'"
            ).fetchone()[0]
            == 0
        )
    finally:
        c.close()
