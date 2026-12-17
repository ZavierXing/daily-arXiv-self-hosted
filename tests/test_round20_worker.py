"""Round 20 task5b exceptional cleanup failure propagation tests."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import quality.worker_handler as handler_module
import quality.worker_sender as sender_module
from quality.models import SEMANTIC_SCHOLAR_SOURCE
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_CITATION,
    WORK_OUTCOME_RETRYABLE,
    WorkerFetchResult,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from quality.worker_sender import (
    SenderCleanupError,
    run_supervised_sender,
)
from storage.db import conn
from tests.test_worker import NOW, _context, _init_store, _seed_versioned_paper


def _retry_result() -> WorkerFetchResult:
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class="fixture",
        retry_after_ms=100,
    )


def _assert_pid_gone(pid: int, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        assert time.monotonic() < deadline, f"process {pid} still alive"
        time.sleep(0.01)


def _assert_group_gone(pgid: int, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return
        assert time.monotonic() < deadline, f"process group {pgid} still alive"
        time.sleep(0.01)


def _reopen_inspection(env: dict[str, Path], run_id: str) -> Any:
    reopened = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        return inspect_worker_run(reopened, run_id)
    finally:
        reopened.close()


def _seed_worker(
    c: Any, run_id: str, aid: str, *, lease_ms: int
) -> None:
    _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
    create_target_set(c, _context(), targets=[aid])
    initialize_worker_run(
        c,
        run_id=run_id,
        now_ms=int(time.time() * 1000),
        lease_ms=lease_ms,
        retry_delay_ms=500,
        budgets={SEMANTIC_SCHOLAR_SOURCE: 4},
    )


def _thread_worker(
    c: Any,
    env: dict[str, Path],
    run_id: str,
    aid: str,
    handler: Any,
    *,
    lease_ms: int,
) -> tuple[threading.Thread, dict[str, Any]]:
    _seed_worker(c, run_id, aid, lease_ms=lease_ms)
    box: dict[str, Any] = {}

    def runner() -> None:
        try:
            box["result"] = run_quality_worker(
                c,
                store_dir=env["store_dir"],
                handlers={SOURCE_CITATION: handler},
                run_id=run_id,
                owner_id="owner-1",
                max_claims=1,
            )
        except BaseException as exc:
            box["error"] = exc

    thread = threading.Thread(target=runner)
    thread.start()
    return thread, box


def _failed_terminate(module: Any, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    original = module.terminate_process_group
    calls: list[int] = []

    def wrapped(pid: int, **kwargs: Any) -> bool:
        calls.append(pid)
        original(pid, **kwargs)
        return False

    monkeypatch.setattr(module, "terminate_process_group", wrapped)
    return calls


def test_task5b_sender_timeout_and_eof_propagate_single_cleanup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _failed_terminate(sender_module, monkeypatch)

    started = time.monotonic()
    with pytest.raises(SenderCleanupError, match="cleanup failed") as info:
        run_supervised_sender(
            lambda deadline_mono: time.sleep(0.5),
            deadline_mono=time.monotonic() + 0.04,
        )
    assert info.value.started is True
    assert time.monotonic() - started < 0.35
    assert len(calls) == 1
    _assert_pid_gone(calls[0])
    _assert_group_gone(calls[0])

    calls.clear()

    def exiting_child(deadline_mono: float) -> None:
        os._exit(7)

    with pytest.raises(SenderCleanupError, match="cleanup failed") as info2:
        run_supervised_sender(
            exiting_child, deadline_mono=time.monotonic() + 1.0
        )
    assert info2.value.started is True
    assert len(calls) == 1
    _assert_pid_gone(calls[0])
    _assert_group_gone(calls[0])


def test_task5b_sender_launch_error_propagates_cleanup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _failed_terminate(sender_module, monkeypatch)
    original_prepare = sender_module.prepare_sender_call

    def failing_prepare(sender: Any) -> Any:
        if os.getpid() != parent_pid:
            raise RuntimeError("simulated child preparation crash")
        return original_prepare(sender)

    parent_pid = os.getpid()
    monkeypatch.setattr(sender_module, "prepare_sender_call", failing_prepare)
    with pytest.raises(SenderCleanupError, match="cleanup failed") as info:
        run_supervised_sender(lambda: "never", deadline_mono=time.monotonic() + 1.0)
    assert info.value.started is False
    assert len(calls) == 1
    _assert_pid_gone(calls[0])
    _assert_group_gone(calls[0])


def test_task5b_handler_timeout_eof_launch_propagate_cleanup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _failed_terminate(handler_module, monkeypatch)

    class DummyContext:
        run_id = "run"
        owner_id = "owner"
        lease_token = 1
        now_ms = 0
        store_dir = "."
        item = None
        _policy = None

    def sleepy(ctx: Any) -> WorkerFetchResult:
        time.sleep(0.5)
        return _retry_result()

    with pytest.raises(RuntimeError, match="cleanup failed"):
        handler_module.run_handler_in_child(
            DummyContext(), sleepy, deadline_mono=time.monotonic() + 0.04
        )
    assert len(calls) == 1
    _assert_pid_gone(calls[0])
    _assert_group_gone(calls[0])

    calls.clear()
    with pytest.raises(RuntimeError, match="cleanup failed"):
        handler_module.run_handler_in_child(
            DummyContext(),
            lambda ctx: os._exit(7),
            deadline_mono=time.monotonic() + 1.0,
        )
    assert len(calls) == 1
    _assert_pid_gone(calls[0])
    _assert_group_gone(calls[0])

    calls.clear()
    original_setsid = handler_module.os.setsid

    def failing_setsid() -> int:
        if os.getpid() != parent_pid:
            raise OSError("simulated setsid failure")
        return original_setsid()

    parent_pid = os.getpid()
    monkeypatch.setattr(handler_module.os, "setsid", failing_setsid)
    with pytest.raises(RuntimeError, match="cleanup failed"):
        handler_module.run_handler_in_child(
            DummyContext(),
            lambda ctx: _retry_result(),
            deadline_mono=time.monotonic() + 1.0,
        )
    assert len(calls) == 1
    _assert_pid_gone(calls[0])
    _assert_group_gone(calls[0])


def test_task5b_proxy_prestart_cleanup_failure_refunds_and_reports(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        marker = isolated_env["root"] / "prestart_cleanup_marker"
        original_process = handler_module.run_prepared_sender_in_process

        def paused(prepared: Any, *, deadline_mono: float, on_start: Any = None):
            time.sleep(0.4)
            return original_process(
                prepared, deadline_mono=deadline_mono, on_start=on_start
            )

        monkeypatch.setattr(
            handler_module, "run_prepared_sender_in_process", paused
        )
        calls = _failed_terminate(handler_module, monkeypatch)

        def handler(ctx: Any) -> WorkerFetchResult:
            ctx.run_sender(lambda: marker.write_text("invoked", encoding="utf-8"))
            return _retry_result()

        thread, box = _thread_worker(
            c,
            isolated_env,
            "cleanup_prestart",
            "2612.42001",
            handler,
            lease_ms=70,
        )
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert isinstance(box.get("error"), RuntimeError)
        assert "cleanup failed" in str(box["error"])
        assert not marker.exists()
        assert len(calls) == 1
        _assert_pid_gone(calls[0])
        _assert_group_gone(calls[0])
        state = _reopen_inspection(isolated_env, "cleanup_prestart")
        assert state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert state.items[0].send_tokens == ()
        assert state.items[0].send_grants == ()
    finally:
        c.close()


def test_task5b_proxy_started_cleanup_failure_keeps_charge_and_reports(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        marker = isolated_env["root"] / "started_cleanup_marker"

        def slow_sender(deadline_mono: float) -> str:
            marker.write_text(str(deadline_mono), encoding="utf-8")
            time.sleep(0.5)
            return "late"

        def handler(ctx: Any) -> WorkerFetchResult:
            ctx.run_sender(slow_sender)
            return _retry_result()

        calls = _failed_terminate(handler_module, monkeypatch)
        thread, box = _thread_worker(
            c,
            isolated_env,
            "cleanup_started",
            "2612.42002",
            handler,
            lease_ms=80,
        )
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert marker.is_file()
        assert isinstance(box.get("error"), RuntimeError)
        assert "cleanup failed" in str(box["error"])
        assert len(calls) == 1
        _assert_pid_gone(calls[0])
        _assert_group_gone(calls[0])
        state = _reopen_inspection(isolated_env, "cleanup_started")
        assert state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        item = state.items[0]
        assert len(item.send_tokens) == 1
        assert len(item.send_grants) == 1
    finally:
        c.close()


def test_task5b_sender_and_handler_response_error_propagate_cleanup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sender_calls = _failed_terminate(sender_module, monkeypatch)

    def failing_sender(deadline_mono: float) -> None:
        raise ValueError("sender failed")

    with pytest.raises(SenderCleanupError, match="cleanup failed") as info:
        run_supervised_sender(
            failing_sender, deadline_mono=time.monotonic() + 1.0
        )
    assert info.value.started is True
    assert len(sender_calls) == 1
    _assert_pid_gone(sender_calls[0])
    _assert_group_gone(sender_calls[0])

    handler_calls = _failed_terminate(handler_module, monkeypatch)

    class DummyContext:
        run_id = "run"
        owner_id = "owner"
        lease_token = 1
        now_ms = 0
        store_dir = "."
        item = None
        _policy = None

    def failing_handler(ctx: Any) -> WorkerFetchResult:
        raise ValueError("handler failed")

    with pytest.raises(RuntimeError, match="cleanup failed"):
        handler_module.run_handler_in_child(
            DummyContext(),
            failing_handler,
            deadline_mono=time.monotonic() + 1.0,
        )
    assert len(handler_calls) == 1
    _assert_pid_gone(handler_calls[0])
    _assert_group_gone(handler_calls[0])
