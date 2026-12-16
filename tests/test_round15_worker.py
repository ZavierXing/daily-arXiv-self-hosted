"""Round 15 final send boundary and supervised handler deadline regressions."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

import quality.worker as worker_module
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.models import PROVIDER_RATE_LIMITED, SEMANTIC_SCHOLAR_SOURCE
from quality.storage import (
    allocate_fetch_token,
    get_provider_state,
    list_citation_observations,
    record_provider_failure,
)
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_CITATION,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_TERMINAL,
    WORK_STATUS_LEASED,
    WORK_STATUS_TERMINAL,
    WorkerFetchResult,
    WorkerSettlement,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from storage.db import conn
from tests.test_worker import (
    NOW,
    _context,
    _init_store,
    _seed_versioned_paper,
)


def test_task5b_start_commit_clock_expiry_refunds_and_zero_sends(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.25201"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="start_clock",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_started = worker_module._mark_worker_send_started

        def started_then_expire(*args: Any, **kwargs: Any) -> Any:
            started = original_started(*args, **kwargs)
            clock[0] += 51
            return started

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_started", started_then_expire
        )
        sends: list[int] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            if ctx.consume_send() is True:
                sends.append(1)
                return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="lease_expired",
                retry_after_ms=100,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="start_clock",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert sends == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "start_clock").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
        assert item.status == WORK_STATUS_LEASED
    finally:
        c.close()


def test_task5b_pause_after_start_commit_refunds_and_recovery_waits(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.25211"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="start_pause",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_started = worker_module._mark_worker_send_started
        injected = {"done": False}

        def started_then_pause(*args: Any, **kwargs: Any) -> Any:
            started = original_started(*args, **kwargs)
            if not injected["done"]:
                injected["done"] = True
                other = conn(
                    db_path=isolated_env["db_path"],
                    store_dir=isolated_env["store_dir"],
                )
                try:
                    record_provider_failure(
                        other,
                        provider=SEMANTIC_SCHOLAR_SOURCE,
                        outcome=PROVIDER_RATE_LIMITED,
                        now_ms=clock[0],
                        fetch_token=allocate_fetch_token(other, clock[0]),
                        retry_after_ms=5000,
                        policy=FreshnessPolicy(rate_limit_pause_ms=5000),
                    )
                finally:
                    other.close()
            return started

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_started", started_then_pause
        )
        sends: list[int] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            if ctx.consume_send() is True:
                sends.append(1)
                return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="paused",
                retry_after_ms=100,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="start_pause",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert sends == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "start_pause").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.paused_until == clock[0] + 5000

        # Recovery from a second connection honors the persisted pause.
        monkeypatch.setattr(
            worker_module, "_mark_worker_send_started", original_started
        )
        clock[0] = item.next_retry_at or (NOW + 200)
        recovered = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="start_pause",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert recovered.claimed_count == 0
        assert sends == []
        paused_item = inspect_worker_run(c, "start_pause").items[0]
        assert paused_item.status == "retry_wait"
        assert paused_item.last_outcome == "provider_paused"
        assert paused_item.next_retry_at == NOW + 5010
    finally:
        c.close()


def test_task5b_blocked_handler_io_is_cancelled_not_left_running(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.25221"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="cancel_io",
            now_ms=start_ms,
            lease_ms=35,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        state = {"entered": False, "finished": False, "first_remaining": None}

        def blocked_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            state["entered"] = True
            state["first_remaining"] = ctx.remaining_dispatch_ms()
            time.sleep(0.3)
            state["finished"] = True
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        started = time.monotonic()
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: blocked_handler},
            run_id="cancel_io",
            owner_id="owner-1",
            max_claims=1,
        )
        elapsed = time.monotonic() - started
        assert state["entered"] is True
        assert state["finished"] is False
        assert elapsed < 0.15
        assert state["first_remaining"] is not None and state["first_remaining"] > 0
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert result.discarded_count == 1
        assert list_citation_observations(c, aid) == []
        item = inspect_worker_run(c, "cancel_io").items[0]
        assert item.status == WORK_STATUS_LEASED
        assert len(item.send_grants) == 1
        assert item.send_grants[0].started_at_ms is not None
        time.sleep(0.05)
        assert state["finished"] is False
    finally:
        c.close()


def test_task5b_fixed_monotonic_deadline_for_sender_with_fake_clock(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.25231"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="fixed_deadline",
            now_ms=clock[0],
            lease_ms=80,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        remaining: list[int] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            remaining.append(ctx.remaining_dispatch_ms())
            time.sleep(0.025)
            remaining.append(ctx.remaining_dispatch_ms())
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="fixed_deadline",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert result.state.items[0].status == WORK_STATUS_TERMINAL, (
            result.state.items[0],
            remaining,
        )
        assert len(remaining) == 2
        assert remaining[1] < remaining[0]
    finally:
        c.close()
