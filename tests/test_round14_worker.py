"""Round 14 worker settlement provenance and dispatch deadline regressions."""

from __future__ import annotations

import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

import quality.worker as worker_module
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
    GITHUB_SOURCE,
    PROVIDER_RATE_LIMITED,
    REPOSITORY_ACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    allocate_fetch_token,
    get_provider_state,
    list_citation_observations,
    list_repository_observations,
    record_provider_failure,
)
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_FAILED,
    WORK_OUTCOME_NO_RECORD,
    WORK_OUTCOME_PROVIDER_PAUSED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_TERMINAL,
    WORK_STATUS_LEASED,
    WORK_STATUS_RETRY_WAIT,
    WORK_STATUS_TERMINAL,
    WorkerFetchResult,
    WorkerSettlement,
    create_successor_worker_run,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from storage.db import conn
from tests.test_worker import (
    NOW,
    _add_analysis,
    _context,
    _init_store,
    _seed_versioned_paper,
)


def _citation_settlement(
    aid: str,
    token: int,
    receipt: int,
    *,
    count: int = 3,
    returned: str | None = None,
) -> WorkerSettlement:
    return WorkerSettlement(
        fetch_token=token,
        received_at_ms=receipt,
        outcome="accepted_count",
        citation_count=count,
        returned_arxiv_id=aid if returned is None else returned,
    )


def test_task5b_settlement_requires_provider_identity_and_receipt_window(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24001"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])

        def run_case(run_id: str, handler: Any, *, lease_ms: int = 1000) -> Any:
            initialize_worker_run(
                c,
                run_id=run_id,
                now_ms=NOW + 10,
                lease_ms=lease_ms,
                retry_delay_ms=500,
                budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
            )
            return run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id=run_id,
                owner_id="owner-1",
                clock_ms=lambda: clock[0],
                max_claims=1,
            )

        # Missing returned identity cannot become a verified zero with the request ID.
        clock = [NOW + 10]
        missing_id = run_case(
            "missing_returned",
            lambda ctx: (
                ctx.consume_send()
                and WorkerFetchResult(
                    outcome=WORK_OUTCOME_ACCEPTED,
                    settlements=(
                        _citation_settlement(
                            aid,
                            int(ctx.fetch_token or 0),
                            clock[0],
                            count=0,
                            returned="",
                        ),
                    ),
                )
            ),
        )
        item = missing_id.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.error_class == "commit_mismatch"
        assert list_citation_observations(c, aid) == []
        assert c.execute("SELECT COUNT(*) FROM quality_citation_attempts").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
        assert missing_id.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1

        # A genuine zero with exact returned base is accepted.
        clock = [NOW + 10]

        def valid_zero(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    _citation_settlement(aid, token, clock[0], count=0),
                ),
            )

        zero = run_case("valid_zero", valid_zero)
        assert zero.state.items[0].status == WORK_STATUS_TERMINAL
        assert zero.state.items[0].last_outcome == WORK_OUTCOME_ACCEPTED
        observations = list_citation_observations(c, aid)
        assert len(observations) == 1 and observations[0].citation_count == 0

        # arXiv must carry the exact returned version for its granted subject.
        aid_arxiv = "2612.24002"
        other = "2612.24003"
        _seed_versioned_paper(c, aid_arxiv, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[f"{aid_arxiv}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="arxiv_mismatch",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={
                SEMANTIC_SCHOLAR_SOURCE: 5,
                ARXIV_SOURCE: 5,
                GITHUB_SOURCE: 5,
            },
        )

        def citation_terminal(ctx: Any) -> WorkerFetchResult:
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        def arxiv_wrong(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome="observed",
                        returned_arxiv_id=f"{other}v1",
                        comments="Code: https://github.com/Org/Wrong",
                    ),
                ),
            )

        bad_arxiv = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: citation_terminal,
                SOURCE_ARXIV: arxiv_wrong,
            },
            run_id="arxiv_mismatch",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=2,
        )
        arxiv_item = next(
            item for item in bad_arxiv.state.items if item.source == SOURCE_ARXIV
        )
        assert arxiv_item.status == WORK_STATUS_RETRY_WAIT
        assert arxiv_item.error_class == "commit_mismatch"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id=?",
            (aid_arxiv,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations WHERE arxiv_id=?",
            (aid_arxiv,),
        ).fetchone()[0] == 0

        # Valid exact-version observation commits.
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="arxiv_valid",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={
                SEMANTIC_SCHOLAR_SOURCE: 5,
                ARXIV_SOURCE: 5,
                GITHUB_SOURCE: 5,
            },
        )

        def arxiv_ok(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome="observed",
                        returned_arxiv_id=f"{aid_arxiv}v1",
                        comments="No repository link",
                    ),
                ),
            )

        ok_arxiv = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: citation_terminal,
                SOURCE_ARXIV: arxiv_ok,
            },
            run_id="arxiv_valid",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=2,
        )
        ok_item = next(
            item for item in ok_arxiv.state.items if item.source == SOURCE_ARXIV
        )
        assert ok_item.status == WORK_STATUS_TERMINAL
        assert ok_item.last_outcome == WORK_OUTCOME_ACCEPTED
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id=? AND version=1",
            (aid_arxiv,),
        ).fetchone()[0] == 1

        # Receipt timestamp before the recorded dispatch/start time is rejected.
        aid_receipt = "2612.24004"
        _seed_versioned_paper(c, aid_receipt, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid_receipt])
        clock = [NOW + 10]
        original_started = worker_module._mark_worker_send_started

        def delayed_start(*args: Any, **kwargs: Any) -> Any:
            clock[0] = NOW + 30
            return original_started(*args, **kwargs)

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_started", delayed_start
        )

        def receipt_before_dispatch(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    _citation_settlement(
                        ctx.item.arxiv_id, token, NOW + 20, count=4
                    ),
                ),
            )

        before_dispatch = run_case("receipt_before_dispatch", receipt_before_dispatch)
        monkeypatch.setattr(
            worker_module, "_mark_worker_send_started", original_started
        )
        item = before_dispatch.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.error_class == "commit_receipt_mismatch"
        assert list_citation_observations(c, aid_receipt) == []

        # No-record terminal requires its matching persisted attempt receipt.
        clock = [NOW + 10]

        def unreceipted_no_record(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            return WorkerFetchResult(outcome=WORK_OUTCOME_NO_RECORD)

        no_receipt = run_case("no_record_unreceipted", unreceipted_no_record)
        item = no_receipt.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.error_class == "commit_missing"
        assert c.execute(
            """SELECT COUNT(*) FROM quality_citation_attempts
               WHERE arxiv_id=? AND last_outcome='not_indexed'""",
            (aid_receipt,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_attempts WHERE arxiv_id=?",
            (aid_receipt,),
        ).fetchone()[0] == 0

        clock = [NOW + 10]

        def valid_no_record(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_NO_RECORD,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome="not_indexed",
                        error_class="not_indexed",
                    ),
                ),
            )

        no_record = run_case("no_record_valid", valid_no_record)
        item = no_record.state.items[0]
        assert item.status == WORK_STATUS_TERMINAL
        assert item.last_outcome == WORK_OUTCOME_NO_RECORD
        attempt = c.execute(
            """SELECT last_outcome, last_fetch_token FROM quality_citation_attempts
               WHERE arxiv_id=?""",
            (aid_receipt,),
        ).fetchone()
        assert attempt is not None
        assert attempt["last_outcome"] == "not_indexed"
        assert int(attempt["last_fetch_token"]) == item.send_tokens[-1]
    finally:
        c.close()


def test_task5b_provider_pause_and_local_wait_are_distinct(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24010"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        policy = FreshnessPolicy(rate_limit_pause_ms=5000)
        initialize_worker_run(
            c,
            run_id="pause_rules",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )

        def local_wait(ctx: Any) -> WorkerFetchResult:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="local_wait",
                retry_after_ms=250,
            )

        local = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: local_wait},
            run_id="pause_rules",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        item = local.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_RETRYABLE
        assert item.error_class == "local_wait"
        assert item.next_retry_at == clock[0] + 250
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None

        clock[0] = item.next_retry_at or 0
        initialize_worker_run(
            c,
            run_id="pause_mismatch",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )

        def mismatched_pause(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                provider_outcome=PROVIDER_RATE_LIMITED,
                retry_after_ms=3000,
                settlements=(
                    _citation_settlement(aid, token, clock[0], count=1),
                ),
            )

        mismatch = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: mismatched_pause},
            run_id="pause_mismatch",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        item = mismatch.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.error_class == "commit_mismatch"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert list_citation_observations(c, aid) == []

        clock[0] = NOW + 300
        initialize_worker_run(
            c,
            run_id="pause_valid",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )

        def valid_pause(ctx: Any) -> WorkerFetchResult:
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
                        received_at_ms=clock[0],
                        outcome=PROVIDER_RATE_LIMITED,
                        error_class="rate_limited",
                        retry_after_ms=3000,
                    ),
                ),
            )

        paused = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: valid_pause},
            run_id="pause_valid",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        item = paused.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_PROVIDER_PAUSED
        assert item.next_retry_at == clock[0] + 3000
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.paused_until == clock[0] + 3000
    finally:
        c.close()


def test_task5b_repository_identity_rolls_back_mismatched_association(
    isolated_env: dict[str, Path],
) -> None:
    from tests.test_round12_worker import _seed_repo_work

    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24020"
        bindings = _seed_repo_work(c, aid, NOW)
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="repo_identity",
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
            wrong = "org/one" if grant.repo_key == "org/two" else "org/two"
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome=REPOSITORY_ACCESSIBLE,
                        returned_repo=wrong,
                        archived=False,
                        stars=1,
                    ),
                ),
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: lambda ctx: WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL),
                SOURCE_ARXIV: lambda ctx: WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL),
                SOURCE_REPOSITORY: repo_handler,
            },
            run_id="repo_identity",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert repo_item.error_class == "commit_mismatch"
        for _assoc, repo_key in bindings:
            assert list_repository_observations(c, repo_key) == []
        assert repo_item.completed_bindings == ()
    finally:
        c.close()


def test_task5b_post_dispatch_commit_deadline_and_concurrent_pause_refund(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24030"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="dispatch_boundary",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_write_tx = worker_module.write_tx
        crossed = {"done": False, "tx": 0}

        @contextmanager
        def crossing_tx(conn_arg: Any, **kwargs: Any):
            with original_write_tx(conn_arg, **kwargs) as tx_conn:
                yield tx_conn
            crossed["tx"] += 1
            # claim, admission, dispatch -> advance after dispatch commit.
            if not crossed["done"] and crossed["tx"] == 3:
                crossed["done"] = True
                clock[0] += 51

        monkeypatch.setattr(worker_module, "write_tx", crossing_tx)
        seen: dict[str, Any] = {}

        def boundary_handler(ctx: Any) -> WorkerFetchResult:
            seen["sent"] = ctx.consume_send()
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="lease_expired",
                retry_after_ms=100,
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: boundary_handler},
            run_id="dispatch_boundary",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        monkeypatch.setattr(worker_module, "write_tx", original_write_tx)
        assert crossed["done"] is True
        assert seen["sent"] is False
        assert first.discarded_count == 1
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "dispatch_boundary").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()

        # A concurrent pause recorded between admission and dispatch revokes the send.
        clock[0] = NOW + 200
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="concurrent_pause",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_dispatch = worker_module._mark_worker_send_dispatched

        def inject_pause(*args: Any, **kwargs: Any) -> Any:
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
            return original_dispatch(*args, **kwargs)

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_dispatched", inject_pause
        )
        paused_seen: dict[str, Any] = {}

        def pause_handler(ctx: Any) -> WorkerFetchResult:
            paused_seen["sent"] = ctx.consume_send()
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="paused",
                retry_after_ms=100,
            )

        paused = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: pause_handler},
            run_id="concurrent_pause",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        monkeypatch.setattr(
            worker_module, "_mark_worker_send_dispatched", original_dispatch
        )
        assert paused_seen["sent"] is False
        assert paused.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "concurrent_pause").items[0]
        assert item.send_grants == ()
        assert item.send_tokens == ()
        provider_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert provider_state is not None
        assert provider_state.paused_until == clock[0] + 5000
    finally:
        c.close()


def test_task5b_blocked_revocation_refunds_via_successor_and_recovery(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24040"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="blocked_cleanup",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_dispatch = worker_module._mark_worker_send_dispatched
        original_revoke = worker_module._revoke_worker_send
        revoked = {"called": False, "blocked": False}

        def dispatch_then_expire(*args: Any, **kwargs: Any) -> Any:
            result = original_dispatch(*args, **kwargs)
            clock[0] += 60
            return result

        def blocked_revoke(*args: Any, **kwargs: Any) -> bool:
            revoked["called"] = True
            if revoked["blocked"]:
                return False
            return original_revoke(*args, **kwargs)

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_dispatched", dispatch_then_expire
        )
        monkeypatch.setattr(worker_module, "_revoke_worker_send", blocked_revoke)
        revoked["blocked"] = True

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is False
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="lease_expired",
                retry_after_ms=100,
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="blocked_cleanup",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert revoked["called"] is True
        assert first.discarded_count == 1
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        item = inspect_worker_run(c, "blocked_cleanup").items[0]
        assert item.status == WORK_STATUS_LEASED
        assert len(item.send_grants) == 1
        assert item.send_grants[0].dispatched_at_ms is not None
        assert item.send_grants[0].started_at_ms is None

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_dispatched", original_dispatch
        )
        monkeypatch.setattr(worker_module, "_revoke_worker_send", original_revoke)
        clock[0] = NOW + 10 + 70
        recovered = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: lambda ctx: WorkerFetchResult(
                    outcome=WORK_OUTCOME_TERMINAL
                )
            },
            run_id="blocked_cleanup",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert recovered.settled_count == 1
        assert recovered.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert recovered.state.items[0].status == WORK_STATUS_TERMINAL
        assert recovered.state.items[0].send_grants == ()
    finally:
        c.close()


def test_task5b_successor_refunds_dispatched_unstarted_reservation(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24045"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="successor_refund",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_dispatch = worker_module._mark_worker_send_dispatched

        def dispatch_then_expire(*args: Any, **kwargs: Any) -> Any:
            result = original_dispatch(*args, **kwargs)
            clock[0] += 60
            return result

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_dispatched", dispatch_then_expire
        )
        monkeypatch.setattr(
            worker_module, "_revoke_worker_send", lambda *a, **kw: False
        )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: lambda ctx: (
                    ctx.consume_send()
                    and WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)
                    or WorkerFetchResult(outcome=WORK_OUTCOME_RETRYABLE)
                )
            },
            run_id="successor_refund",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        clock[0] = NOW + 10 + 70
        successor = create_successor_worker_run(
            c,
            previous_run_id="successor_refund",
            run_id="successor_refund_next",
            now_ms=clock[0],
        )
        previous = inspect_worker_run(c, "successor_refund")
        assert previous.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert previous.items[0].send_grants == ()
        assert successor.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
    finally:
        c.close()


def test_task5b_blocked_handler_io_is_abandoned_at_lease_deadline(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.24050"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="blocked_io",
            now_ms=start_ms,
            lease_ms=35,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        entered = {"done": False}

        def blocked_io(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            entered["done"] = True
            time.sleep(0.25)
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    _citation_settlement(
                        aid,
                        int(ctx.fetch_token or 0),
                        int(time.time() * 1000),
                        count=1,
                    ),
                ),
            )

        started = time.monotonic()
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: blocked_io},
            run_id="blocked_io",
            owner_id="owner-1",
            max_claims=1,
        )
        elapsed = time.monotonic() - started
        assert entered["done"] is True
        assert elapsed < 0.18
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert result.discarded_count == 1
        assert list_citation_observations(c, aid) == []
        item = inspect_worker_run(c, "blocked_io").items[0]
        assert item.status == WORK_STATUS_LEASED
        assert len(item.send_grants) == 1
        assert item.send_grants[0].started_at_ms is not None
    finally:
        c.close()
