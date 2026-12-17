"""Round 18 sender/handler lifecycle, descriptor, and callback preparation tests."""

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
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_RETRYABLE,
    WorkerFetchResult,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from quality.worker_sender import (
    SenderLaunchError,
    SenderNotStartedError,
    SenderSignatureError,
    prepare_sender_call,
    run_supervised_sender,
)
from tests.test_round17_worker import _silent_server
from tests.test_worker import (
    NOW,
    _context,
    _init_store,
    _seed_versioned_paper,
)


def _retry_result(error_class: str = "fixture") -> WorkerFetchResult:
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class=error_class,
        retry_after_ms=100,
    )


def _worker_run(
    c: Any,
    isolated_env: dict[str, Path],
    handler: Any,
    run_id: str,
    *,
    lease_ms: int = 1000,
    clock_ms: Any = None,
    started: bool = True,
) -> Any:
    aid = f"2612.31{started and '0' or '1'}{abs(hash(run_id)) % 1000:03d}"[:12]
    # Keep IDs stable/valid and bounded to arXiv-like identifiers.
    aid = "2612." + str(31000 + abs(hash(run_id)) % 5000)
    context = _context()
    _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
    create_target_set(c, context, targets=[aid])
    start_ms = int(time.time() * 1000)
    initialize_worker_run(
        c,
        run_id=run_id,
        now_ms=clock_ms() if clock_ms else (NOW + 10 if lease_ms == 1000 else start_ms),
        lease_ms=lease_ms,
        retry_delay_ms=500,
        budgets={SEMANTIC_SCHOLAR_SOURCE: 4},
    )
    kwargs: dict[str, Any] = {}
    if clock_ms is not None:
        kwargs["clock_ms"] = clock_ms
    return run_quality_worker(
        c,
        store_dir=isolated_env["store_dir"],
        handlers={SOURCE_CITATION: handler},
        run_id=run_id,
        owner_id="owner-1",
        max_claims=1,
        **kwargs,
    )


def _thread_worker(
    c: Any,
    isolated_env: dict[str, Path],
    handler: Any,
    run_id: str,
    *,
    lease_ms: int = 1000,
) -> tuple[threading.Thread, dict[str, Any]]:
    aid = "2612." + str(32000 + abs(hash(run_id)) % 5000)
    context = _context()
    _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
    create_target_set(c, context, targets=[aid])
    start_ms = int(time.time() * 1000)
    initialize_worker_run(
        c,
        run_id=run_id,
        now_ms=start_ms,
        lease_ms=lease_ms,
        retry_delay_ms=500,
        budgets={SEMANTIC_SCHOLAR_SOURCE: 4},
    )
    box: dict[str, Any] = {}

    def runner() -> None:
        try:
            box["result"] = run_quality_worker(
                c,
                store_dir=isolated_env["store_dir"],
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


def _assert_pid_gone(pid: int) -> None:
    deadline = time.monotonic() + 1.0
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        assert time.monotonic() < deadline, f"process {pid} still alive"
        time.sleep(0.01)


def test_task5b_child_blocked_before_setsid_is_killed_and_refunded(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        pid_file = isolated_env["root"] / "sender_setsid_pid"
        marker = isolated_env["root"] / "sender_setsid_marker"
        original_setsid = os.setsid

        def stuck_setsid() -> int:
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
            time.sleep(0.35)
            return original_setsid()

        monkeypatch.setattr(sender_module.os, "setsid", stuck_setsid)

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(lambda: marker.write_text("invoked")) is None
            return _retry_result("launch_timeout")

        started = time.monotonic()
        result = _worker_run(
            c,
            isolated_env,
            handler,
            "setsid_sender",
            lease_ms=60,
        )
        elapsed = time.monotonic() - started
        assert elapsed < 0.3, elapsed
        assert not marker.exists()
        assert pid_file.is_file()
        _assert_pid_gone(int(pid_file.read_text(encoding="utf-8")))
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "setsid_sender").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()
    finally:
        c.close()


def test_task5b_handler_child_blocked_before_setsid_is_killed(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        pid_file = isolated_env["root"] / "handler_setsid_pid"
        marker = isolated_env["root"] / "handler_setsid_marker"
        original_setsid = os.setsid

        def stuck_setsid() -> int:
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
            time.sleep(0.35)
            return original_setsid()

        monkeypatch.setattr(handler_module.os, "setsid", stuck_setsid)

        def handler(ctx: Any) -> WorkerFetchResult:
            marker.write_text("invoked", encoding="utf-8")
            return WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED)

        started = time.monotonic()
        thread, box = _thread_worker(
            c, isolated_env, handler, "setsid_handler", lease_ms=60
        )
        thread.join(timeout=2)
        elapsed = time.monotonic() - started
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert elapsed < 0.3, elapsed
        assert not marker.exists()
        assert pid_file.is_file()
        _assert_pid_gone(int(pid_file.read_text(encoding="utf-8")))
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
    finally:
        c.close()


def _stuck_exit_wrapper(
    isolated_env: dict[str, Path], name: str
) -> tuple[Any, Path, int]:
    original_exit = os._exit
    parent_pid = os.getpid()
    pid_file = isolated_env["root"] / name

    def stuck_exit(code: int) -> None:
        if os.getpid() != parent_pid:
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
            time.sleep(5.0)
        original_exit(code)

    return stuck_exit, pid_file, parent_pid


def test_task5b_sender_child_hanging_after_result_is_bounded_and_reaped(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    local = peer = None
    try:
        stuck_exit, pid_file, _parent = _stuck_exit_wrapper(
            isolated_env, "sender_after_result_pid"
        )
        monkeypatch.setattr(sender_module.os, "_exit", stuck_exit)
        local, peer = socket.socketpair()

        def handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(lambda: "result-ok") == "result-ok"
            return _retry_result("result")

        started = time.monotonic()
        result = _worker_run(
            c,
            isolated_env,
            handler,
            "sender_after_result",
            lease_ms=1000,
            clock_ms=lambda: NOW + 10,
        )
        elapsed = time.monotonic() - started
        assert elapsed < 0.4, elapsed
        assert pid_file.is_file()
        _assert_pid_gone(int(pid_file.read_text(encoding="utf-8")))
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        assert result.settled_count == 1
    finally:
        if local is not None:
            local.close()
        if peer is not None:
            peer.close()
        c.close()


def test_task5b_handler_child_hanging_after_result_is_bounded_and_reaped(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    local = peer = None
    try:
        stuck_exit, pid_file, _parent = _stuck_exit_wrapper(
            isolated_env, "handler_after_result_pid"
        )
        monkeypatch.setattr(handler_module.os, "_exit", stuck_exit)
        local, peer = socket.socketpair()

        def handler(ctx: Any) -> WorkerFetchResult:
            return _retry_result("handler_result")

        started = time.monotonic()
        thread, box = _thread_worker(
            c, isolated_env, handler, "handler_after_result", lease_ms=1000
        )
        thread.join(timeout=2)
        elapsed = time.monotonic() - started
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert elapsed < 0.4, elapsed
        assert pid_file.is_file()
        _assert_pid_gone(int(pid_file.read_text(encoding="utf-8")))
        assert box["result"].settled_count == 1
    finally:
        if local is not None:
            local.close()
        if peer is not None:
            peer.close()
        c.close()


def test_task5b_supervisor_descriptor_ownership_on_success_and_refusal() -> None:
    opened: list[tuple[int, int]] = []

    def authorize_success() -> bool:
        r, w = os.pipe()
        opened.append((r, w))
        return True

    result = run_supervised_sender(
        lambda: "ok",
        deadline_mono=time.monotonic() + 1.0,
        authorize=authorize_success,
    )
    assert result == "ok"
    r, w = opened[-1]
    os.fstat(r)
    os.fstat(w)
    os.close(r)
    os.close(w)

    def authorize_refuse() -> bool:
        r, w = os.pipe()
        opened.append((r, w))
        return False

    with pytest.raises(SenderNotStartedError):
        run_supervised_sender(
            lambda: "never",
            deadline_mono=time.monotonic() + 1.0,
            authorize=authorize_refuse,
        )
    r, w = opened[-1]
    os.fstat(r)
    os.fstat(w)
    os.close(r)
    os.close(w)


def test_task5b_descriptor_leaks_on_repeated_pipe_allocation_failures(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_pipe = os.pipe
    fd_before = len(os.listdir("/proc/self/fd"))

    calls = {"n": 0}

    def fail_second_pipe() -> tuple[int, int]:
        calls["n"] += 1
        if calls["n"] % 2 == 0:
            raise OSError("second pipe allocation failed")
        return original_pipe()

    monkeypatch.setattr(sender_module.os, "pipe", fail_second_pipe)
    for _ in range(25):
        with pytest.raises(SenderLaunchError):
            run_supervised_sender(
                lambda: "never", deadline_mono=time.monotonic() + 1.0
            )
    assert len(os.listdir("/proc/self/fd")) == fd_before

    calls["n"] = 0

    def fail_second_pipe_handler() -> tuple[int, int]:
        calls["n"] += 1
        if calls["n"] % 2 == 0:
            raise OSError("second handler pipe allocation failed")
        return original_pipe()

    monkeypatch.setattr(handler_module.os, "pipe", fail_second_pipe_handler)
    for _ in range(25):
        result = handler_module.run_handler_in_child(
            _context(),
            lambda ctx: WorkerFetchResult(outcome=WORK_OUTCOME_ACCEPTED),
            deadline_mono=time.monotonic() + 1.0,
        )
        assert result.outcome == "failed"
    assert len(os.listdir("/proc/self/fd")) == fd_before


def test_task5b_prepare_sender_call_preserves_defaults_and_deadlines() -> None:
    deadline = 1234.5

    def required(deadline_mono: float) -> float:
        return deadline_mono

    def optional(deadline_mono: float = 1.0) -> float:
        return deadline_mono

    def keyword_only(*, deadline_mono: float) -> float:
        return deadline_mono

    def variadic(*args: Any) -> tuple[Any, ...]:
        return args

    def mixed(first: float, second: float = 9.0) -> tuple[float, float]:
        return first, second

    def defaults(url: str = "expected", other: str = "keep") -> tuple[str, str]:
        return url, other

    def kwargs_variadic(**kwargs: Any) -> Any:
        return kwargs.get("deadline_mono")

    assert prepare_sender_call(required).invoke(deadline) == deadline
    assert prepare_sender_call(optional).invoke(deadline) == deadline
    assert prepare_sender_call(keyword_only).invoke(deadline) == deadline
    assert prepare_sender_call(variadic).invoke(deadline) == (deadline,)
    assert prepare_sender_call(mixed).invoke(deadline) == (deadline, 9.0)
    assert prepare_sender_call(defaults).invoke(deadline) == ("expected", "keep")
    assert prepare_sender_call(kwargs_variadic).invoke(deadline) == deadline
    for bad in (lambda a, b: a, lambda *, required_value: required_value):
        with pytest.raises(SenderSignatureError):
            prepare_sender_call(bad)


def test_task5b_default_captured_callback_and_deadline_propagation_both_modes(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        main_default = isolated_env["root"] / "main_default"
        main_deadline = isolated_env["root"] / "main_deadline"
        proxy_default = isolated_env["root"] / "proxy_default"
        proxy_deadline = isolated_env["root"] / "proxy_deadline"

        def main_handler(ctx: Any) -> WorkerFetchResult:
            expected = ctx.dispatch_deadline_mono

            def default_sender(url: str = "expected") -> str:
                main_default.write_text(url, encoding="utf-8")
                return url

            def deadline_sender(deadline_mono: float) -> str:
                main_deadline.write_text(str(deadline_mono), encoding="utf-8")
                return "deadline"

            assert ctx.run_sender(default_sender) == "expected"
            assert ctx.run_sender(deadline_sender) == "deadline"
            assert abs(float(main_deadline.read_text(encoding="utf-8")) - expected) < 2.0
            return _retry_result("callbacks")

        result = _worker_run(
            c,
            isolated_env,
            main_handler,
            "callbacks_main",
            lease_ms=1000,
            clock_ms=lambda: NOW + 10,
        )
        assert main_default.read_text(encoding="utf-8") == "expected"
        assert main_deadline.is_file()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 2

        def proxy_handler(ctx: Any) -> WorkerFetchResult:
            expected = ctx.dispatch_deadline_mono

            def default_sender(url: str = "expected") -> str:
                proxy_default.write_text(url, encoding="utf-8")
                return url

            def deadline_sender(*, deadline_mono: float) -> str:
                proxy_deadline.write_text(str(deadline_mono), encoding="utf-8")
                return "deadline"

            assert ctx.run_sender(default_sender) == "expected"
            assert ctx.run_sender(deadline_sender) == "deadline"
            assert abs(float(proxy_deadline.read_text(encoding="utf-8")) - expected) < 2.0
            return _retry_result("callbacks")

        thread, box = _thread_worker(
            c, isolated_env, proxy_handler, "callbacks_proxy", lease_ms=1000
        )
        thread.join(timeout=3)
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert proxy_default.read_text(encoding="utf-8") == "expected"
        assert proxy_deadline.is_file()
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 2
    finally:
        c.close()


def test_task5b_incompatible_signature_rejected_before_charging_both_modes(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        marker = isolated_env["root"] / "incompatible_marker"

        def main_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(lambda a, b: marker.write_text("bad")) is None
            assert ctx.run_sender(lambda *, value: marker.write_text("bad")) is None
            return _retry_result("incompatible")

        result = _worker_run(
            c,
            isolated_env,
            main_handler,
            "incompatible_main",
            lease_ms=1000,
            clock_ms=lambda: NOW + 10,
        )
        assert not marker.exists()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        item = inspect_worker_run(c, "incompatible_main").items[0]
        assert item.send_tokens == ()
        assert item.send_grants == ()

        calls = {"authorize": 0}

        def authorize_should_not_run() -> bool:
            calls["authorize"] += 1
            return True

        with pytest.raises(SenderSignatureError):
            run_supervised_sender(
                lambda a, b: None,
                deadline_mono=time.monotonic() + 1.0,
                authorize=authorize_should_not_run,
            )
        assert calls["authorize"] == 0

        def proxy_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(lambda a, b: marker.write_text("bad")) is None
            return _retry_result("incompatible")

        thread, box = _thread_worker(
            c, isolated_env, proxy_handler, "incompatible_proxy", lease_ms=1000
        )
        thread.join(timeout=3)
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert not marker.exists()
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
    finally:
        c.close()


def test_task5b_delayed_callback_preparation_times_out_before_charge_both_modes(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        marker = isolated_env["root"] / "prepare_marker"
        pid_file = isolated_env["root"] / "prepare_pid"
        original_signature = sender_module.inspect.signature

        def slow_signature(callback: Any) -> Any:
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
            time.sleep(0.3)
            return original_signature(callback)

        monkeypatch.setattr(sender_module.inspect, "signature", slow_signature)

        def main_handler(ctx: Any) -> WorkerFetchResult:
            deadline = time.monotonic() + 0.06
            result = ctx.run_sender(
                lambda: marker.write_text("invoked"),
                operation_deadline_mono=deadline,
            )
            assert result is None
            return _retry_result("prepare_timeout")

        started = time.monotonic()
        result = _worker_run(
            c,
            isolated_env,
            main_handler,
            "prepare_timeout_main",
            lease_ms=1000,
            clock_ms=lambda: NOW + 10,
        )
        elapsed = time.monotonic() - started
        assert elapsed < 0.3, elapsed
        assert not marker.exists()
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        _assert_pid_gone(int(pid_file.read_text(encoding="utf-8")))

        pid_file.unlink()

        def proxy_handler(ctx: Any) -> WorkerFetchResult:
            ctx.run_sender(lambda: marker.write_text("invoked"))
            return _retry_result("prepare_timeout")

        started = time.monotonic()
        thread, box = _thread_worker(
            c, isolated_env, proxy_handler, "prepare_timeout_proxy", lease_ms=60
        )
        thread.join(timeout=2)
        elapsed = time.monotonic() - started
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert elapsed < 0.3, elapsed
        assert not marker.exists()
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        _assert_pid_gone(int(pid_file.read_text(encoding="utf-8")))
    finally:
        c.close()


def test_task5b_actual_sender_timeout_charges_started_in_both_modes(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        main_marker = isolated_env["root"] / "timeout_main_marker"
        main_pid = isolated_env["root"] / "timeout_main_pid"

        def main_sender(deadline_mono: float) -> None:
            main_pid.write_text(str(os.getpid()), encoding="utf-8")
            main_marker.write_text(str(deadline_mono), encoding="utf-8")
            time.sleep(0.5)

        def main_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.run_sender(main_sender) is None
            return _retry_result("sender_timeout")

        started = time.monotonic()
        result = _worker_run(
            c, isolated_env, main_handler, "timeout_sender_main", lease_ms=70
        )
        elapsed = time.monotonic() - started
        assert elapsed < 0.3, elapsed
        assert main_marker.is_file()
        _assert_pid_gone(int(main_pid.read_text(encoding="utf-8")))
        assert result.state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1

        proxy_marker = isolated_env["root"] / "timeout_proxy_marker"
        proxy_pid = isolated_env["root"] / "timeout_proxy_pid"

        def proxy_sender(deadline_mono: float) -> None:
            proxy_pid.write_text(str(os.getpid()), encoding="utf-8")
            proxy_marker.write_text(str(deadline_mono), encoding="utf-8")
            time.sleep(0.5)

        def proxy_handler(ctx: Any) -> WorkerFetchResult:
            ctx.run_sender(proxy_sender)
            return _retry_result("sender_timeout")

        started = time.monotonic()
        thread, box = _thread_worker(
            c, isolated_env, proxy_handler, "timeout_sender_proxy", lease_ms=70
        )
        thread.join(timeout=2)
        elapsed = time.monotonic() - started
        assert not thread.is_alive()
        assert "error" not in box, box.get("error")
        assert elapsed < 0.3, elapsed
        assert proxy_marker.is_file()
        _assert_pid_gone(int(proxy_pid.read_text(encoding="utf-8")))
        assert box["result"].state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
    finally:
        c.close()
