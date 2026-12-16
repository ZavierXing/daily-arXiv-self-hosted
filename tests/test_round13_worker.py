"""Round 13 worker ownership, lease-bound admission, and per-send readiness tests."""

from __future__ import annotations

import time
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
    REPOSITORY_INACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    allocate_fetch_token,
    get_provider_state,
    list_citation_observations,
    list_repository_observations,
    record_repository_attempt,
    record_repository_observation,
)
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_NO_RECORD,
    WORK_OUTCOME_PROVIDER_PAUSED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_TERMINAL,
    WORK_STATUS_LEASED,
    WORK_STATUS_RETRY_WAIT,
    WORK_STATUS_TERMINAL,
    WorkerFetchResult,
    WorkerSettlement,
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
from tests.test_round12_worker import _repo_bindings, _seed_repo_work, _terminal_handlers


def _citation_settlement(
    aid: str, token: int, receipt: int, count: int = 3
) -> WorkerSettlement:
    return WorkerSettlement(
        fetch_token=token,
        received_at_ms=receipt,
        outcome="accepted_count",
        citation_count=count,
        returned_arxiv_id=aid,
    )


def test_task5b_typed_settlement_matching_a_and_ungranted_b_rolls_back(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_a = "2612.21001"
        aid_b = "2612.21002"
        _seed_versioned_paper(c, aid_a, version=1, now_ms=NOW)
        _seed_versioned_paper(c, aid_b, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid_a])
        initialize_worker_run(
            c,
            run_id="typed_rollback",
            now_ms=NOW + 10,
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )
        token_box: dict[str, int] = {}

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token_a = ctx.fetch_token
            assert token_a is not None
            other = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            try:
                token_b = allocate_fetch_token(other, NOW + 10)
            finally:
                other.close()
            token_box.update(a=token_a, b=token_b)
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    _citation_settlement(aid_a, token_a, NOW + 10, 2),
                    _citation_settlement(aid_b, token_b, NOW + 10, 9),
                ),
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="typed_rollback",
            owner_id="owner-1",
            now_ms=NOW + 10,
            max_claims=1,
        )
        item = result.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == "failed"
        assert item.error_class == "commit_token_mismatch"
        assert list_citation_observations(c, aid_a) == []
        assert list_citation_observations(c, aid_b) == []
        assert c.execute("SELECT COUNT(*) FROM quality_citation_attempts").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM quality_provider_attempts").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE 'quality_freshness_event_v1:%'"
        ).fetchone()[0] == 0
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        c.close()


def test_task5b_typed_settlement_rejects_missing_and_mismatched_receipts(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.21010"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        for variant, expected in (
            ("missing", "commit_missing"),
            ("receipt_mismatch", "commit_receipt_mismatch"),
            ("token_mismatch", "commit_token_mismatch"),
        ):
            run_id = f"receipt_{variant}"
            initialize_worker_run(
                c,
                run_id=run_id,
                now_ms=NOW + 10,
                lease_ms=1000,
                retry_delay_ms=500,
                budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
            )

            def handler(ctx: Any, current_variant: str = variant) -> WorkerFetchResult:
                assert ctx.consume_send() is True
                token = ctx.fetch_token
                assert token is not None
                if current_variant == "missing":
                    return WorkerFetchResult(
                        outcome=WORK_OUTCOME_ACCEPTED,
                        settlements=(),
                    )
                receipt = NOW + 10
                settlement_token = token
                if current_variant == "receipt_mismatch":
                    receipt = NOW + 10 + 1000
                else:
                    other = conn(
                        db_path=isolated_env["db_path"],
                        store_dir=isolated_env["store_dir"],
                    )
                    try:
                        settlement_token = allocate_fetch_token(other, NOW + 10)
                    finally:
                        other.close()
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_ACCEPTED,
                    settlements=(
                        _citation_settlement(aid, settlement_token, receipt, 4),
                    ),
                )

            result = run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id=run_id,
                owner_id="owner-1",
                now_ms=NOW + 10,
                max_claims=1,
            )
            item = result.state.items[0]
            assert item.status == WORK_STATUS_RETRY_WAIT
            assert item.error_class == expected
            assert list_citation_observations(c, aid) == []
    finally:
        c.close()


def test_task5b_typed_settlement_provider_pause_receipt(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_pause = "2612.21020"
        _seed_versioned_paper(c, aid_pause, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid_pause])
        policy = FreshnessPolicy(rate_limit_pause_ms=5000)
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="typed_pause",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )

        def handler(ctx: Any) -> WorkerFetchResult:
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
                        retry_after_ms=3000,
                    ),
                ),
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="typed_pause",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        item = first.state.items[0]
        assert item.status == WORK_STATUS_RETRY_WAIT
        assert item.last_outcome == WORK_OUTCOME_PROVIDER_PAUSED
        assert item.next_retry_at == clock[0] + 3000
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.paused_until == clock[0] + 3000
    finally:
        c.close()


def test_task5b_typed_settlement_no_record_attempt_receipt(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid_nr = "2612.21021"
        _seed_versioned_paper(c, aid_nr, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid_nr])
        policy = FreshnessPolicy(not_indexed_ttl_ms=DAY_MS)
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="typed_no_record",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )

        def handler(ctx: Any) -> WorkerFetchResult:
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

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="typed_no_record",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        item = result.state.items[0]
        assert item.status == WORK_STATUS_TERMINAL
        assert item.last_outcome == WORK_OUTCOME_NO_RECORD
        row = c.execute(
            """SELECT last_outcome, no_record_until FROM quality_citation_attempts
               WHERE arxiv_id=?""",
            (aid_nr,),
        ).fetchone()
        assert row is not None
        assert row["last_outcome"] == "not_indexed"
        assert int(row["no_record_until"]) == clock[0] + DAY_MS
    finally:
        c.close()

def test_task5b_admission_is_bounded_by_lease_under_held_writer(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.21030"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="held_writer",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        observed: dict[str, Any] = {}

        def handler(ctx: Any) -> WorkerFetchResult:
            writer = conn(
                db_path=isolated_env["db_path"],
                store_dir=isolated_env["store_dir"],
            )
            writer.execute("BEGIN IMMEDIATE")
            writer.execute(
                "UPDATE papers SET updated_at=updated_at WHERE arxiv_id=?", (aid,)
            )
            try:
                started = time.monotonic()
                sent = ctx.consume_send()
                observed["elapsed"] = time.monotonic() - started
                observed["sent"] = sent
            finally:
                writer.execute("ROLLBACK")
                writer.close()
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                retry_after_ms=100,
                error_class="blocked",
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="held_writer",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert observed["sent"] is False
        assert observed["elapsed"] < 0.35
        item = inspect_worker_run(c, "held_writer").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert list_citation_observations(c, aid) == []
    finally:
        c.close()


def test_task5b_expired_undispatched_reservation_is_refunded_on_recovery(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.21040"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="refund_recovery",
            now_ms=clock[0],
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )

        def blocked_mark(*args: Any, **kwargs: Any) -> Any:
            return None

        def blocked_revoke(*args: Any, **kwargs: Any) -> bool:
            return False

        monkeypatch.setattr(
            worker_module, "_mark_worker_send_dispatched", blocked_mark
        )
        monkeypatch.setattr(worker_module, "_revoke_worker_send", blocked_revoke)

        def first_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is False
            clock[0] += 60
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_TERMINAL,
            )

        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: first_handler},
            run_id="refund_recovery",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert first.discarded_count == 1
        assert first.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        leased = inspect_worker_run(c, "refund_recovery").items[0]
        assert leased.status == WORK_STATUS_LEASED
        assert len(leased.send_grants) == 1
        assert leased.send_grants[0].dispatched_at_ms is None

        monkeypatch.undo()
        clock[0] = NOW + 10 + 60

        def recovered_handler(ctx: Any) -> WorkerFetchResult:
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        recovered = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: recovered_handler},
            run_id="refund_recovery",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert recovered.settled_count == 1
        assert recovered.state.items[0].status == WORK_STATUS_TERMINAL
        assert recovered.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
    finally:
        c.close()


def test_task5b_mixed_readiness_second_send_rejected_then_recovers(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.21050"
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
            run_id="mixed_readiness",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=100,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )
        first_grants: list[WorkerSettlement] = []

        def first_repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            first_grant = ctx.current_grant
            token = ctx.fetch_token
            assert first_grant is not None and token is not None
            assert (first_grant.association_id, first_grant.repo_key) == (
                by_repo["org/two"],
                "org/two",
            )
            assert ctx.consume_send() is False
            assert ctx.consume_send(binding=bindings[0]) is False
            first_grants.append(
                WorkerSettlement(
                    fetch_token=token,
                    received_at_ms=clock[0],
                    outcome=REPOSITORY_ACCESSIBLE,
                    returned_repo="org/two",
                    archived=False,
                    stars=2,
                )
            )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                retry_after_ms=0,
                settlements=tuple(first_grants),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = first_repo_handler
        first = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="mixed_readiness",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
            policy=policy,
        )
        repo_item = next(
            item for item in first.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_RETRY_WAIT
        assert first.state.budgets[GITHUB_SOURCE].used == 1
        assert len(list_repository_observations(c, "org/two")) == 1
        assert list_repository_observations(c, "org/one") == []
        assert repo_item.next_retry_at == due

        clock[0] = due
        recovered_tokens: list[WorkerSettlement] = []

        def recovered_repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send(binding=bindings[0]) is True
            grant = ctx.current_grant
            token = ctx.fetch_token
            assert grant is not None and token is not None
            assert (grant.association_id, grant.repo_key) == (
                by_repo["org/one"],
                "org/one",
            )
            recovered_tokens.append(
                WorkerSettlement(
                    fetch_token=token,
                    received_at_ms=clock[0],
                    outcome=REPOSITORY_ACCESSIBLE,
                    returned_repo="org/one",
                    archived=False,
                    stars=5,
                )
            )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=tuple(recovered_tokens),
            )

        handlers[SOURCE_REPOSITORY] = recovered_repo_handler
        second = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="mixed_readiness",
            owner_id="owner-2",
            clock_ms=lambda: clock[0],
            max_claims=1,
            policy=policy,
        )
        final_repo = next(
            item for item in second.state.items if item.source == SOURCE_REPOSITORY
        )
        assert final_repo.status == WORK_STATUS_TERMINAL
        assert final_repo.last_outcome == WORK_OUTCOME_ACCEPTED
        assert len(list_repository_observations(c, "org/one")) == 1
        assert len(list_repository_observations(c, "org/two")) == 1
    finally:
        c.close()


def test_task5b_redirect_hop_reuses_explicit_association_binding(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.21060"
        bindings = _seed_repo_work(c, aid, NOW)
        by_repo = {repo: assoc for assoc, repo in bindings}
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="hop_binding",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=100,
            budgets={GITHUB_SOURCE: 5, SEMANTIC_SCHOLAR_SOURCE: 5, ARXIV_SOURCE: 5},
        )

        def repo_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            first = ctx.current_grant
            assert first is not None
            binding = (first.association_id, first.repo_key)
            assert (
                ctx.consume_send(
                    association_id=binding[0], repo_key=binding[1]
                )
                is True
            )
            second = ctx.current_grant
            hop_token = ctx.fetch_token
            assert second is not None and hop_token is not None
            assert (second.association_id, second.repo_key) == binding
            assert ctx.consume_send() is True
            third = ctx.current_grant
            other_token = ctx.fetch_token
            assert third is not None and other_token is not None
            other_binding = (third.association_id, third.repo_key)
            assert other_binding != binding
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=hop_token,
                        received_at_ms=clock[0],
                        outcome=REPOSITORY_ACCESSIBLE,
                        returned_repo=binding[1],
                        archived=False,
                        stars=6,
                    ),
                    WorkerSettlement(
                        fetch_token=other_token,
                        received_at_ms=clock[0],
                        outcome=REPOSITORY_ACCESSIBLE,
                        returned_repo=other_binding[1],
                        archived=False,
                        stars=7,
                    ),
                ),
            )

        handlers = _terminal_handlers()
        handlers[SOURCE_REPOSITORY] = repo_handler
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers=handlers,
            run_id="hop_binding",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=3,
        )
        repo_item = next(
            item for item in result.state.items if item.source == SOURCE_REPOSITORY
        )
        assert repo_item.status == WORK_STATUS_TERMINAL
        assert repo_item.last_outcome == WORK_OUTCOME_ACCEPTED
        assert result.state.budgets[GITHUB_SOURCE].used == 3
    finally:
        c.close()


def test_task5b_operation_deadline_bounds_send_admission(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.21070"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="operation_deadline",
            now_ms=NOW + 10,
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 2},
        )
        seen: dict[str, Any] = {}

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.remaining_dispatch_ms() > 0
            seen["sent"] = ctx.consume_send(
                operation_deadline_mono=time.monotonic() - 0.001
            )
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="operation_deadline",
            owner_id="owner-1",
            now_ms=NOW + 10,
            max_claims=1,
        )
        assert seen["sent"] is False
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert list_citation_observations(c, aid) == []
    finally:
        c.close()
