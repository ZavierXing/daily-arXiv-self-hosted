"""Round 19 task5b proxy accounting, callback binding, and group cleanup tests."""

from __future__ import annotations

import os
import socket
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
    SenderSignatureError,
    prepare_sender_call,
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


def _seed_worker(
    c: Any,
    run_id: str,
    aid: str,
    *,
    lease_ms: int,
    clock_ms: Any = None,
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


def _reopen_inspection(env: dict[str, Path], run_id: str) -> Any:
    reopened = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        return inspect_worker_run(reopened, run_id)
    finally:
        reopened.close()


def _assert_group_gone(pgid: int, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return
        assert time.monotonic() < deadline, f"process group {pgid} still alive"
        time.sleep(0.01)


def _assert_pid_gone(pid: int, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        assert time.monotonic() < deadline, f"process {pid} still alive"
        time.sleep(0.01)


def test_task5b_proxy_prestart_timeout_refunds_and_clears_after_reopen(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        marker = isolated_env["root"] / "unstarted_marker"
        aid = "2612.41001"
        original = handler_module.run_prepared_sender_in_process

        def paused(prepared: Any, *, deadline_mono: float, on_start: Any = None):
            time.sleep(0.45)
            return original(
                prepared, deadline_mono=deadline_mono, on_start=on_start
            )

        monkeypatch.setattr(
            handler_module, "run_prepared_sender_in_process", paused
        )

        def handler(ctx: Any) -> WorkerFetchResult:
            ctx.run_sender(lambda: marker.write_text("invoked", encoding="utf-8"))
            return _retry_result()

        started = time.monotonic()
        thread, box = _thread_worker(
            c,
            isolated_env,
            "proxy_prestart",
            aid,
            handler,
            lease_ms=180,
        )
        thread.join(timeout=2)
        elapsed = time.monotonic() - started
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert elapsed < 0.4, elapsed
        assert not marker.exists()
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        state = _reopen_inspection(isolated_env, "proxy_prestart")
        assert state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = state.items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_proxy_started_timeout_remains_charged_after_reopen(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        marker = isolated_env["root"] / "started_marker"
        aid = "2612.41002"

        def slow_sender(deadline_mono: float) -> str:
            marker.write_text(str(deadline_mono), encoding="utf-8")
            time.sleep(0.5)
            return "late"

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(slow_sender) is None
            return _retry_result()

        started = time.monotonic()
        thread, box = _thread_worker(
            c,
            isolated_env,
            "proxy_started",
            aid,
            handler,
            lease_ms=70,
        )
        thread.join(timeout=2)
        elapsed = time.monotonic() - started
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert elapsed < 0.4, elapsed
        assert marker.is_file()
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        state = _reopen_inspection(isolated_env, "proxy_started")
        assert state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        item = state.items[0]
        assert len(item.send_tokens) == 1
        assert len(item.send_grants) == 1
        assert item.send_grants[0].started_at_ms is not None
    finally:
        c.close()


def test_task5b_named_deadlines_bind_by_keyword_and_defaults_survive() -> None:
    deadline = 9182.25

    def named(url: str = "expected", deadline_mono: float | None = None) -> Any:
        return url, deadline_mono

    def preceded(a: int = 7, deadline: float | None = None) -> Any:
        return a, deadline

    def positional_only(deadline_mono: float | None = None, /) -> Any:
        return deadline_mono

    def positional_default(
        first: int = 3, deadline_mono: float | None = None, /
    ) -> Any:
        return first, deadline_mono

    def variadic(*args: Any) -> Any:
        return args

    def variadic_default(first: int = 5, *args: Any) -> Any:
        return first, args

    assert prepare_sender_call(named).invoke(deadline) == ("expected", deadline)
    assert prepare_sender_call(preceded).invoke(deadline) == (7, deadline)
    assert prepare_sender_call(positional_only).invoke(deadline) == deadline
    assert prepare_sender_call(positional_default).invoke(deadline) == (3, deadline)
    assert prepare_sender_call(variadic).invoke(deadline) == (deadline,)
    assert prepare_sender_call(variadic_default).invoke(deadline) == (
        5,
        (deadline,),
    )

    supervised_deadline = time.monotonic() + 5.0
    result = run_supervised_sender(named, deadline_mono=supervised_deadline)
    assert result == ("expected", supervised_deadline)

    for ambiguous in (
        lambda deadline: deadline,
    ):
        assert prepare_sender_call(ambiguous).invoke(deadline) == deadline

    def two_deadlines(deadline: Any = None, deadline_mono: Any = None) -> Any:
        return deadline, deadline_mono

    def conflicting(url: str, deadline_mono: Any = None) -> Any:
        return url, deadline_mono

    def required_keyword(*, other: Any, deadline_mono: Any = None) -> Any:
        return other, deadline_mono

    for bad in (two_deadlines, conflicting, required_keyword):
        with pytest.raises(SenderSignatureError):
            prepare_sender_call(bad)


def _fork_socket_descendant(
    listener_path: Path,
    leader_file: Path,
    grand_file: Path,
) -> None:
    leader_file.write_text(str(os.getpid()), encoding="utf-8")
    child = os.fork()
    if child == 0:
        try:
            grand_file.write_text(str(os.getpid()), encoding="utf-8")
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(str(listener_path))
            time.sleep(5.0)
            sock.close()
        finally:
            os._exit(0)
    deadline = time.monotonic() + 2.0
    while not grand_file.exists() and time.monotonic() < deadline:
        time.sleep(0.005)


def _socket_listener(path: Path) -> socket.socket:
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(path))
    listener.listen(4)
    listener.settimeout(2.0)
    return listener


def test_task5b_successful_leader_kills_process_group_descendants_both_modes(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        # Direct supervised sender.
        listener_path = isolated_env["root"] / "sender_sock"
        listener = _socket_listener(listener_path)
        leader_file = isolated_env["root"] / "sender_leader_pid"
        grand_file = isolated_env["root"] / "sender_grand_pid"

        def sender() -> str:
            _fork_socket_descendant(listener_path, leader_file, grand_file)
            return "ok"

        result = run_supervised_sender(
            sender, deadline_mono=time.monotonic() + 2.0
        )
        assert result == "ok"
        peer, _ = listener.accept()
        try:
            peer.settimeout(1.0)
            assert peer.recv(1) == b""
        finally:
            peer.close()
            listener.close()
        assert leader_file.is_file() and grand_file.is_file()
        _assert_pid_gone(int(grand_file.read_text(encoding="utf-8")))
        _assert_group_gone(int(leader_file.read_text(encoding="utf-8")))

        # Handler proxy path through the worker.
        listener_path = isolated_env["root"] / "handler_sock"
        listener = _socket_listener(listener_path)
        leader_file = isolated_env["root"] / "handler_leader_pid"
        grand_file = isolated_env["root"] / "handler_grand_pid"
        aid = "2612.41003"

        def handler_sender() -> str:
            _fork_socket_descendant(listener_path, leader_file, grand_file)
            return "ok"

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(handler_sender) == "ok"
            return _retry_result()

        thread, box = _thread_worker(
            c,
            isolated_env,
            "proxy_group_cleanup",
            aid,
            handler,
            lease_ms=2000,
        )
        thread.join(timeout=4)
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        peer, _ = listener.accept()
        try:
            peer.settimeout(1.0)
            assert peer.recv(1) == b""
        finally:
            peer.close()
            listener.close()
        assert leader_file.is_file() and grand_file.is_file()
        _assert_pid_gone(int(grand_file.read_text(encoding="utf-8")))
        _assert_group_gone(int(leader_file.read_text(encoding="utf-8")))
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        c.close()


def test_task5b_cleanup_failure_propagates_in_both_supervisors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_sender_reap = sender_module._reap_after_result

    def sender_failed_cleanup(pid: int, timeout: float = 0.05) -> bool:
        original_sender_reap(pid, timeout)
        return False

    monkeypatch.setattr(sender_module, "_reap_after_result", sender_failed_cleanup)
    with pytest.raises(RuntimeError, match="cleanup failed"):
        run_supervised_sender(
            lambda: "ok", deadline_mono=time.monotonic() + 1.0
        )

    original_handler_reap = handler_module._reap_after_result

    def handler_failed_cleanup(pid: int, timeout: float = 0.05) -> bool:
        original_handler_reap(pid, timeout)
        return False

    monkeypatch.setattr(handler_module, "_reap_after_result", handler_failed_cleanup)

    class DummyContext:
        run_id = "run"
        owner_id = "owner"
        lease_token = 1
        now_ms = 0
        store_dir = "."
        item = None
        _policy = None

    with pytest.raises(RuntimeError, match="cleanup failed"):
        handler_module.run_handler_in_child(
            DummyContext(),
            lambda ctx: WorkerFetchResult(outcome=WORK_OUTCOME_RETRYABLE),
            deadline_mono=time.monotonic() + 1.0,
        )
