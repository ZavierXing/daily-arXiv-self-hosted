"""Round 17 sender launch, transport deadline, and killable handler regressions."""

from __future__ import annotations

import os
import socket
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import acquisition.transport as transport_module
import quality.worker_handler as handler_module
import quality.worker_sender as sender_module
import quality.worker as worker_module
from acquisition.transport import HttpRequest, https_transport
from quality.eligibility import FreshnessPolicy
from quality.models import (
    PROVIDER_RATE_LIMITED,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import allocate_fetch_token, record_provider_failure
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_CITATION,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_RETRYABLE,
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


def _silent_server() -> tuple[socket.socket, int, list[socket.socket]]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)
    port = int(listener.getsockname()[1])
    accepted: list[socket.socket] = []

    def serve() -> None:
        for _ in range(4):
            try:
                client, _ = listener.accept()
                accepted.append(client)
            except OSError:
                return

    threading.Thread(target=serve, daemon=True).start()
    return listener, port, accepted


def test_task5b_transport_honors_earlier_request_timeout_and_zero_timeout_no_fork(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listener, port, accepted = _silent_server()
    try:
        request = HttpRequest(
            method="GET",
            scheme="http",
            host="127.0.0.1",
            port=port,
            path="/slow",
        )
        started = time.monotonic()
        response = https_transport(
            request,
            30,
            allowed_host="127.0.0.1",
            allowed_port=port,
            allowed_scheme="http",
            deadline_mono=time.monotonic() + 0.40,
        )
        elapsed_short = time.monotonic() - started
        assert response.error_class == "timeout"
        assert elapsed_short < 0.25, elapsed_short

        started = time.monotonic()
        response = https_transport(
            request,
            400,
            allowed_host="127.0.0.1",
            allowed_port=port,
            allowed_scheme="http",
            deadline_mono=time.monotonic() + 0.08,
        )
        elapsed_deadline = time.monotonic() - started
        assert response.error_class == "timeout"
        assert 0.03 <= elapsed_deadline < 0.25, elapsed_deadline

        def forbidden_fork() -> int:
            raise AssertionError("zero timeout must return before fork")

        monkeypatch.setattr(transport_module.os, "fork", forbidden_fork)
        zero = https_transport(
            request,
            0,
            allowed_host="127.0.0.1",
            allowed_port=port,
            allowed_scheme="http",
            deadline_mono=time.monotonic() + 1.0,
        )
        assert zero.error_class == "timeout"
        negative = https_transport(
            request,
            -5,
            allowed_host="127.0.0.1",
            allowed_port=port,
            allowed_scheme="http",
            deadline_mono=time.monotonic() + 1.0,
        )
        assert negative.error_class == "timeout"
    finally:
        for client in accepted:
            try:
                client.close()
            except OSError:
                pass
        listener.close()


def test_task5b_sender_launch_waits_for_parent_start_and_refunds_expired(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.27001"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="delayed_launch",
            now_ms=NOW + 10,
            lease_ms=80,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        marker = isolated_env["root"] / "delayed_sender_marker"
        original_fork = sender_module.os.fork

        def delayed_fork() -> int:
            time.sleep(0.06)
            pid = original_fork()
            if pid != 0:
                time.sleep(0.12)
            return pid

        monkeypatch.setattr(sender_module.os, "fork", delayed_fork)

        def handler(ctx: Any) -> WorkerFetchResult:
            if ctx.run_sender(lambda: marker.write_text("invoked")) is not None:
                return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="launch_expired",
                retry_after_ms=100,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="delayed_launch",
            owner_id="owner-1",
            clock_ms=lambda: NOW + 10,
            max_claims=1,
        )
        assert not marker.exists()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "delayed_launch").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_sender_launch_refuses_pause_during_child_startup(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.27011"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="startup_pause",
            now_ms=NOW + 10,
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        marker = isolated_env["root"] / "startup_sender_marker"
        original_fork = sender_module.os.fork
        injected = {"done": False}

        def fork_then_pause() -> int:
            pid = original_fork()
            if pid != 0 and not injected["done"]:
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
                        now_ms=NOW + 10,
                        fetch_token=allocate_fetch_token(other, NOW + 10),
                        retry_after_ms=5000,
                        policy=FreshnessPolicy(rate_limit_pause_ms=5000),
                    )
                finally:
                    other.close()
            return pid

        monkeypatch.setattr(sender_module.os, "fork", fork_then_pause)

        def handler(ctx: Any) -> WorkerFetchResult:
            if ctx.run_sender(lambda: marker.write_text("invoked")) is not None:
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
            run_id="startup_pause",
            owner_id="owner-1",
            clock_ms=lambda: NOW + 10,
            max_claims=1,
        )
        assert injected["done"] is True
        assert not marker.exists()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "startup_pause").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_sender_callback_receives_fixed_deadline(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.27021"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="deadline_arg",
            now_ms=NOW + 10,
            lease_ms=500,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        marker = isolated_env["root"] / "sender_deadline"

        def handler(ctx: Any) -> WorkerFetchResult:
            expected = ctx.dispatch_deadline_mono

            def sender(deadline: float) -> str:
                marker.write_text(str(deadline), encoding="utf-8")
                return "ok"

            assert ctx.run_sender(sender) == "ok"
            assert abs(float(marker.read_text(encoding="utf-8")) - expected) < 2.0
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="fixture",
                retry_after_ms=100,
            )

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="deadline_arg",
            owner_id="owner-1",
            clock_ms=lambda: NOW + 10,
            max_claims=1,
        )
        assert marker.is_file()
        assert result.settled_count == 1
    finally:
        c.close()


def _socketpair_handler(
    marker: Path, pid_file: Path, finished: Path, sock: socket.socket
) -> Any:
    def handler(ctx: Any) -> WorkerFetchResult:
        assert ctx.consume_send() is True
        pid_file.write_text(str(os.getpid()), encoding="utf-8")
        marker.write_text("entered", encoding="utf-8")
        sock.recv(16)
        finished.write_text("finished", encoding="utf-8")
        return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

    return handler


def test_task5b_caller_thread_handler_blocked_in_socket_recv_is_killed(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    peer = None
    local = None
    try:
        context = _context()
        aid = "2612.27031"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="socket_handler",
            now_ms=start_ms,
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        local, peer = socket.socketpair()
        marker = isolated_env["root"] / "socket_marker"
        pid_file = isolated_env["root"] / "socket_pid"
        finished = isolated_env["root"] / "socket_finished"
        result_box: dict[str, Any] = {}

        def runner() -> None:
            result_box["result"] = run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={
                    SOURCE_CITATION: _socketpair_handler(
                        marker, pid_file, finished, local
                    )
                },
                run_id="socket_handler",
                owner_id="owner-1",
                max_claims=1,
            )

        started = time.monotonic()
        outer = threading.Thread(target=runner)
        outer.start()
        outer.join(timeout=5.0)
        elapsed = time.monotonic() - started
        assert not outer.is_alive()
        assert elapsed < 0.3
        assert marker.is_file()
        assert not finished.exists()
        handler_pid = int(pid_file.read_text(encoding="utf-8"))
        with pytest.raises(ProcessLookupError):
            os.kill(handler_pid, 0)
        assert result_box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        if local is not None:
            local.close()
        if peer is not None:
            peer.close()
        c.close()


def test_task5b_main_thread_handler_blocked_in_socket_recv_is_interrupted(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    peer = None
    local = None
    try:
        context = _context()
        aid = "2612.27041"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="main_socket",
            now_ms=start_ms,
            lease_ms=50,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        local, peer = socket.socketpair()
        marker = isolated_env["root"] / "main_socket_marker"
        pid_file = isolated_env["root"] / "main_socket_pid"
        finished = isolated_env["root"] / "main_socket_finished"
        started = time.monotonic()
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: _socketpair_handler(
                    marker, pid_file, finished, local
                )
            },
            run_id="main_socket",
            owner_id="owner-1",
            max_claims=1,
        )
        elapsed = time.monotonic() - started
        assert elapsed < 0.3
        assert marker.is_file()
        assert not finished.exists()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        if local is not None:
            local.close()
        if peer is not None:
            peer.close()
        c.close()


def test_task5b_nonmain_handler_timeout_during_launch_reaps_child(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.27051"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        start_ms = int(time.time() * 1000)
        initialize_worker_run(
            c,
            run_id="handler_launch",
            now_ms=start_ms,
            lease_ms=30,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        marker = isolated_env["root"] / "handler_launch_marker"
        pid_file = isolated_env["root"] / "handler_launch_pid"
        original_fork = handler_module.os.fork

        def delayed_fork() -> int:
            time.sleep(0.06)
            pid = original_fork()
            if pid != 0:
                pid_file.write_text(str(pid), encoding="utf-8")
                time.sleep(0.06)
            return pid

        monkeypatch.setattr(handler_module.os, "fork", delayed_fork)

        def handler(ctx: Any) -> WorkerFetchResult:
            marker.write_text("invoked", encoding="utf-8")
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        result_box: dict[str, Any] = {}

        def runner() -> None:
            result_box["result"] = run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id="handler_launch",
                owner_id="owner-1",
                max_claims=1,
            )

        outer = threading.Thread(target=runner)
        outer.start()
        outer.join(timeout=5.0)
        assert not outer.is_alive()
        assert not marker.exists()
        child_pid = int(pid_file.read_text(encoding="utf-8"))
        deadline = time.monotonic() + 0.5
        while True:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                break
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert result_box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
    finally:
        c.close()


def test_task5b_nonmain_handler_run_sender_uses_parent_admission(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.27061"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid])
        initialize_worker_run(
            c,
            run_id="proxy_sender",
            now_ms=NOW + 10,
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 1},
        )
        marker = isolated_env["root"] / "proxy_sender_marker"
        result_box: dict[str, Any] = {}

        def handler(ctx: Any) -> WorkerFetchResult:
            result = ctx.run_sender(
                lambda deadline: (
                    marker.write_text(str(deadline), encoding="utf-8"),
                    "ok",
                )[1]
            )
            assert result == "ok"
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="fixture",
                retry_after_ms=100,
            )

        def runner() -> None:
            result_box["result"] = run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id="proxy_sender",
                owner_id="owner-1",
                clock_ms=lambda: NOW + 10,
                max_claims=1,
            )

        outer = threading.Thread(target=runner)
        outer.start()
        outer.join(timeout=5.0)
        assert not outer.is_alive()
        assert marker.is_file()
        assert result_box["result"].settled_count == 1
        assert result_box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        c.close()
