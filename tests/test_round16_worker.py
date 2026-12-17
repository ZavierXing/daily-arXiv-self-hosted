"""Round 16 worker final-admission, reaping, and supervised sender regressions."""

from __future__ import annotations

import os
import socket
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import acquisition.transport as transport_module
import quality.worker as worker_module
from acquisition.transport import HttpRequest, https_transport
from quality.models import SEMANTIC_SCHOLAR_SOURCE
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_CITATION,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_RETRYABLE,
    WORK_STATUS_LEASED,
    WORK_STATUS_TERMINAL,
    WorkerFetchResult,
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


def test_task5b_delayed_final_admission_reads_fresh_deadline_and_refunds(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.26101"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="delayed_final",
            now_ms=clock[0],
            lease_ms=80,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_allowed = worker_module._dispatch_grant_allowed
        delayed = {"done": False}

        def delayed_allowed(*args: Any, **kwargs: Any) -> bool:
            result = original_allowed(*args, **kwargs)
            grant = kwargs.get("grant")
            if (
                grant is not None
                and getattr(grant, "started_at_ms", None) is not None
                and not delayed["done"]
            ):
                delayed["done"] = True
                time.sleep(0.09)
            return result

        monkeypatch.setattr(
            worker_module, "_dispatch_grant_allowed", delayed_allowed
        )
        sends: list[int] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            if ctx.consume_send() is True:
                sends.append(1)
                return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="deadline_expired",
                retry_after_ms=100,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="delayed_final",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert delayed["done"] is True
        assert sends == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert result.claimed_count == 1
        item = inspect_worker_run(c, "delayed_final").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_caller_thread_blocked_handler_is_reaped(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.26111"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="caller_thread",
            now_ms=start_ms,
            lease_ms=500,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        entered_file = isolated_env["root"] / "caller_entered"
        finished_file = isolated_env["root"] / "caller_finished"
        pid_file = isolated_env["root"] / "caller_handler_pid"
        result_box: dict[str, Any] = {}

        def blocked_handler(ctx: Any) -> WorkerFetchResult:
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
            entered_file.write_text("entered", encoding="utf-8")
            assert ctx.consume_send() is True
            time.sleep(0.8)
            finished_file.write_text("finished", encoding="utf-8")
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        def runner() -> None:
            try:
                result_box["result"] = run_quality_worker(
                    c,
                    store_dir=isolated_env["store_dir"],
                    handlers={SOURCE_CITATION: blocked_handler},
                    run_id="caller_thread",
                    owner_id="owner-1",
                    max_claims=1,
                )
            except BaseException as exc:
                result_box["error"] = exc

        started = time.monotonic()
        outer = threading.Thread(target=runner)
        outer.start()
        entry_deadline = time.monotonic() + 0.45
        while not entered_file.is_file() and time.monotonic() < entry_deadline:
            time.sleep(0.005)
        assert entered_file.is_file()
        outer.join(timeout=5.0)
        elapsed = time.monotonic() - started
        assert not outer.is_alive()
        assert "error" not in result_box, result_box.get("error")
        assert not finished_file.exists()
        assert elapsed < 1.0
        handler_pid = int(pid_file.read_text(encoding="utf-8"))
        with pytest.raises(ProcessLookupError):
            os.kill(handler_pid, 0)
        result = result_box["result"]
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert result.discarded_count == 1
    finally:
        c.close()


def _blocking_server() -> tuple[socket.socket, int, list[socket.socket], threading.Event]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = int(listener.getsockname()[1])
    accepted: list[socket.socket] = []
    release = threading.Event()

    def serve() -> None:
        try:
            conn, _ = listener.accept()
            accepted.append(conn)
            release.wait(timeout=5.0)
            try:
                conn.close()
            except OSError:
                pass
        except OSError:
            pass
        finally:
            try:
                listener.close()
            except OSError:
                pass

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return listener, port, accepted, release


def test_task5b_supervised_sender_terminates_and_reaps_blocked_transport(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.26121"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="blocked_transport",
            now_ms=start_ms,
            lease_ms=120,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        pid_file = isolated_env["root"] / "sender_pid.txt"
        _, port, accepted, release = _blocking_server()
        sender_state = {"invoked": False}

        def blocking_sender() -> Any:
            sender_state["invoked"] = True
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
            request = HttpRequest(
                method="GET",
                scheme="http",
                host="127.0.0.1",
                port=port,
                path="/blocked",
            )
            return https_transport(
                request,
                5000,
                allowed_host="127.0.0.1",
                allowed_port=port,
                allowed_scheme="http",
                deadline_mono=ctx_deadline[0],
            )

        ctx_deadline: list[float] = [0.0]

        def handler(ctx: Any) -> WorkerFetchResult:
            ctx_deadline[0] = ctx.dispatch_deadline_mono
            result = ctx.run_sender(blocking_sender)
            assert result is None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="transport_timeout",
                retry_after_ms=100,
            )

        started = time.monotonic()
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="blocked_transport",
            owner_id="owner-1",
            max_claims=1,
        )
        elapsed = time.monotonic() - started
        release.set()
        assert pid_file.exists()
        assert elapsed < 0.4
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert result.discarded_count == 1
        if pid_file.exists():
            pid = int(pid_file.read_text(encoding="utf-8"))
            with pytest.raises(ProcessLookupError):
                os.kill(pid, 0)
    finally:
        c.close()


def test_task5b_pause_after_final_read_is_refused_before_sender_launch(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from quality.eligibility import FreshnessPolicy
    from quality.models import (
        PROVIDER_RATE_LIMITED,
        SEMANTIC_SCHOLAR_SOURCE as SS_SOURCE,
    )
    from quality.storage import (
        allocate_fetch_token,
        record_provider_failure,
    )

    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.26141"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="final_pause",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        original_allowed = worker_module._dispatch_grant_allowed
        injected = {"done": False}

        def pause_after_read(*args: Any, **kwargs: Any) -> bool:
            result = original_allowed(*args, **kwargs)
            grant = kwargs.get("grant")
            if (
                result
                and grant is not None
                and getattr(grant, "started_at_ms", None) is not None
                and not injected["done"]
            ):
                injected["done"] = True
                other = conn(
                    db_path=isolated_env["db_path"],
                    store_dir=isolated_env["store_dir"],
                )
                try:
                    record_provider_failure(
                        other,
                        provider=SS_SOURCE,
                        outcome=PROVIDER_RATE_LIMITED,
                        now_ms=clock[0],
                        fetch_token=allocate_fetch_token(other, clock[0]),
                        retry_after_ms=5000,
                        policy=FreshnessPolicy(rate_limit_pause_ms=5000),
                    )
                finally:
                    other.close()
            return result

        monkeypatch.setattr(
            worker_module, "_dispatch_grant_allowed", pause_after_read
        )
        invoked: list[int] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            sender_result = ctx.run_sender(lambda: invoked.append(1))
            if sender_result is None:
                return WorkerFetchResult(
                    outcome=WORK_OUTCOME_RETRYABLE,
                    error_class="paused",
                    retry_after_ms=100,
                )
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="final_pause",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=1,
        )
        assert injected["done"] is True
        assert invoked == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "final_pause").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_sender_launch_failure_refunds_unstarted_grant(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import quality.worker_sender as sender_module

    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.26151"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="launch_failure",
            now_ms=NOW + 10,
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        invoked: list[int] = []

        def fail_fork() -> int:
            raise OSError("fork unavailable")

        monkeypatch.setattr(sender_module.os, "fork", fail_fork)

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(lambda: invoked.append(1)) is None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="network_error",
                retry_after_ms=100,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="launch_failure",
            owner_id="owner-1",
            clock_ms=lambda: NOW + 10,
            max_claims=1,
        )
        assert invoked == []
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "launch_failure").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_caller_thread_direct_blocked_transport_is_reaped(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.26131"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="caller_transport",
            now_ms=start_ms,
            lease_ms=120,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        _, port, accepted, release = _blocking_server()
        original_fork = transport_module.os.fork

        entered_file = isolated_env["root"] / "transport_entered"
        handler_pid_file = isolated_env["root"] / "transport_handler_pid"
        transport_pid_file = isolated_env["root"] / "transport_child_pid"

        def recording_fork() -> int:
            pid = original_fork()
            if pid != 0:
                with transport_pid_file.open("a", encoding="utf-8") as handle:
                    handle.write(f"{pid}\n")
            return pid

        monkeypatch.setattr(transport_module.os, "fork", recording_fork)
        result_box: dict[str, Any] = {}

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            handler_pid_file.write_text(str(os.getpid()), encoding="utf-8")
            entered_file.write_text("entered", encoding="utf-8")
            request = HttpRequest(
                method="GET",
                scheme="http",
                host="127.0.0.1",
                port=port,
                path="/blocked",
            )
            https_transport(
                request,
                5000,
                allowed_host="127.0.0.1",
                allowed_port=port,
                allowed_scheme="http",
            )
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        def runner() -> None:
            try:
                result_box["result"] = run_quality_worker(
                    c,
                    store_dir=isolated_env["store_dir"],
                    handlers={SOURCE_CITATION: handler},
                    run_id="caller_transport",
                    owner_id="owner-1",
                    max_claims=1,
                )
            except BaseException as exc:
                result_box["error"] = exc

        started = time.monotonic()
        outer = threading.Thread(target=runner)
        outer.start()
        outer.join(timeout=5.0)
        elapsed = time.monotonic() - started
        release.set()
        assert not outer.is_alive()
        assert "error" not in result_box, result_box.get("error")
        assert entered_file.is_file()
        assert elapsed < 0.45
        handler_pid = int(handler_pid_file.read_text(encoding="utf-8"))
        transport_pids = [
            int(line)
            for line in transport_pid_file.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        assert transport_pids
        for pid in [handler_pid, *transport_pids]:
            deadline = time.monotonic() + 0.5
            while True:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                assert time.monotonic() < deadline, f"child {pid} still alive"
                time.sleep(0.01)
    finally:
        c.close()
