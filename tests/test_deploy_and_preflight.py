"""Deployment, preflight, unit/proxy, concurrency, and frontend-rendering contract tests."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from typing import Any

import pytest

from storage.config import get_analysis_profile
from storage.db import conn as db_conn, write_tx
from storage.migrate import initialize_database

REPO_ROOT = Path(__file__).resolve().parent.parent
SYSTEMD_DIR = REPO_ROOT / "deploy" / "systemd"
WRAPPERS = {
    "producer": ("producer-wrapper.sh", ["-m", "producer.producer"]),
    "consumer": ("consumer-wrapper.sh", ["-m", "consumer.consumer", "--once"]),
    "publisher": ("publisher-wrapper.sh", ["-m", "publisher.publisher"]),
    "retention": ("retention-wrapper.sh", ["-m", "retention.retention"]),
}


def _make_codex_fixture(tmp_path: Path) -> tuple[Path, Path]:
    codex_home = tmp_path / "codex_home"
    codex_home.mkdir()
    (codex_home / "config.toml").write_text(
        'model = "gpt-6-luna"\n'
        'model_reasoning_effort = "max"\n'
        'model_provider = "openai_no_retry"\n\n'
        '[model_providers.openai_no_retry]\n'
        'name = "OpenAI Zero Retry"\n'
        'wire_api = "responses"\n'
        'request_max_retries = 0\n'
        'stream_max_retries = 0\n'
        'requires_openai_auth = true\n',
        encoding="utf-8",
    )
    (codex_home / "auth.json").write_text('{"tokens":{"access_token":"tok"}}', encoding="utf-8")
    cli = tmp_path / "codex"
    cli.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    cli.chmod(0o755)
    return cli, codex_home


def _write_env(
    path: Path,
    store: Path,
    cli: Path,
    codex_home: Path,
    *,
    bind: str = "127.0.0.1",
    extra: dict[str, str] | None = None,
) -> Path:
    values = {
        "ARXIV_STORE_DIR": str(store),
        "REVIEW_BIND": bind,
        "REVIEW_PORT": "8801",
        "CODEX_CLI_PATH": str(cli),
        "CODEX_HOME": str(codex_home),
    }
    if extra:
        values.update(extra)
    path.write_text("\n".join(f"{k}={v}" for k, v in values.items()) + "\n", encoding="utf-8")
    return path


def _run_check_env(
    env_file: Path,
    *,
    extra_env: dict[str, str] | None = None,
    path_prefix: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {
        "PATH": (f"{path_prefix}:" if path_prefix else "")
        + "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "LANG": "C.UTF-8",
    }
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "check-env.sh"), "--llm"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )


def _stat_shim(tmp_path: Path) -> Path:
    shim_dir = tmp_path / "shim"
    shim_dir.mkdir()
    shim = shim_dir / "stat"
    shim.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "-f" ] && [ "$2" = "-c" ] && [ "$3" = "%T" ]; then\n'
        '  case "$4" in\n'
        "    *fuse_store*) echo fuse.sshfs; exit 0 ;;\n"
        "    *nfs_store*) echo nfs4; exit 0 ;;\n"
        "  esac\n"
        "fi\n"
        'exec /usr/bin/stat "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)
    return shim_dir


def _parse_unit(path: Path) -> dict[str, dict[str, str]]:
    data: dict[str, dict[str, str]] = {}
    section: str | None = None
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            section = line[1:-1]
            data.setdefault(section, {})
            continue
        if section is None or "=" not in line:
            continue
        key, value = line.split("=", 1)
        data[section][key.strip()] = value.strip()
    return data


def _effective_unit_lines(path: Path) -> list[str]:
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


# ---------------------------------------------------------------------------
# Preflight
# ---------------------------------------------------------------------------


def test_preflight_accepts_valid_config(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    result = _run_check_env(env_file)
    assert result.returncode == 0, result.stderr
    assert "Preflight OK" in result.stdout


def test_preflight_accepts_opencode_harness_without_codex_home(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli = tmp_path / "opencode"
    cli.write_text("#!/bin/sh\necho opencode 1.0.0\n", encoding="utf-8")
    cli.chmod(0o755)
    env_file = _write_env(
        tmp_path / "env",
        store,
        cli,
        tmp_path / "unused_codex_home",
        extra={
            "LLM_HARNESS": "opencode",
            "LLM_MODEL": "opencode-go/deepseek-v4.1-flash",
            "LLM_EFFORT": "max",
            "OPENCODE_CLI_PATH": str(cli),
        },
    )
    result = _run_check_env(env_file)
    assert result.returncode == 0, result.stderr
    assert "Preflight OK" in result.stdout


def test_preflight_rejects_unknown_llm_harness(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(
        tmp_path / "env",
        store,
        cli,
        home,
        extra={"LLM_HARNESS": "claude"},
    )
    result = _run_check_env(env_file)
    assert result.returncode != 0
    assert "LLM_HARNESS" in result.stderr


def test_preflight_rejects_store_path_with_surrounding_whitespace(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = tmp_path / "env"
    env_file.write_text(
        f'ARXIV_STORE_DIR="{store} "\n'
        "REVIEW_BIND=127.0.0.1\n"
        "REVIEW_PORT=8801\n"
        f"CODEX_CLI_PATH={cli}\n"
        f"CODEX_HOME={home}\n",
        encoding="utf-8",
    )
    result = _run_check_env(env_file)
    assert result.returncode != 0
    assert "leading or trailing whitespace" in result.stderr


def test_preflight_rejects_launcher_that_cannot_run(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    cli.write_text("#!/bin/sh\nexit 127\n", encoding="utf-8")
    cli.chmod(0o755)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    result = _run_check_env(env_file)
    assert result.returncode != 0
    assert "failed to run --version" in result.stderr


def test_runbook_preflight_probes_service_manager_path(tmp_path: Path) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    block = next(
        candidate
        for candidate in blocks
        if "SERVICE_PATH=" in candidate and "--create-store" in candidate
    )

    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    shim_dir = tmp_path / "shim"
    shim_dir.mkdir()
    cli, home = _make_codex_fixture(tmp_path)
    script = "#!/bin/sh\ncase \"$PATH\" in\n" f"  {shim_dir}*) exec node --version ;;\n" "  *) echo service-node-unavailable >&2; exit 1 ;;\nesac\n"
    cli.write_text(script, encoding="utf-8")
    cli.chmod(0o755)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    node = shim_dir / "node"
    node.write_text("#!/bin/sh\necho v20.0.0\n", encoding="utf-8")
    node.chmod(0o755)
    systemctl = shim_dir / "systemctl"
    systemctl.write_text(
        """#!/bin/sh
if [ "$1" = "--user" ] && [ "$2" = "show-environment" ]; then
  echo "PATH=/usr/bin:/bin"
  exit 0
fi
exit 1
""",
        encoding="utf-8",
    )
    systemctl.chmod(0o755)
    env = {
        "PATH": f"{shim_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "LANG": "C.UTF-8",
    }
    result = subprocess.run(
        ["bash", "-c", block],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "failed to run --version" in result.stderr


def test_preflight_command_assignment_does_not_replace_executable(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(
        tmp_path / "env",
        store,
        cli,
        home,
        extra={
            "COMMAND": "/bin/false",
            "CLI_PATH": "/bin/false",
            "PY_BIN": "/bin/false",
        },
    )
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "LANG": "C.UTF-8",
    }
    result = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            sys.executable,
            "-c",
            "print('supplied-command-ran')",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "supplied-command-ran"


def test_preflight_command_mode_uses_validated_file_environment(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "ARXIV_STORE_DIR": str(tmp_path / "stale-parent-store"),
    }
    result = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            sys.executable,
            "-c",
            "import os; print(os.environ['ARXIV_STORE_DIR'])",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(store.resolve())

    override_store = tmp_path / "override_store"
    override_store.mkdir(mode=0o700)
    result = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            "--set",
            f"ARXIV_STORE_DIR={override_store}",
            sys.executable,
            "-c",
            "import os; print(os.environ['ARXIV_STORE_DIR'])",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(override_store.resolve())

    result = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            "--set",
            "PATH=/tmp/unvalidated-bin",
            sys.executable,
            "-c",
            "print('should not run')",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0

    sentinel = tmp_path / "command-ran"
    bad_file = tmp_path / "bad_env"
    bad_file.write_text('REVIEW_BIND="127.0.0.1\n', encoding="utf-8")
    bad_env = dict(env, ENV_FILE=str(bad_file))
    result = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            sys.executable,
            "-c",
            f"open({str(sentinel)!r}, 'w').write('ran')",
        ],
        cwd=str(REPO_ROOT),
        env=bad_env,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert not sentinel.exists()


def test_documented_fresh_checkout_startup_uses_nondefault_store_and_port(
    tmp_path: Path,
) -> None:
    checkout = tmp_path / "checkout"
    ignore = shutil.ignore_patterns(
        ".git",
        ".venv",
        ".hmz",
        ".pytest_cache",
        "__pycache__",
        "*.pyc",
        "var",
        "data",
        "assets",
        "logs",
    )
    shutil.copytree(REPO_ROOT, checkout, ignore=ignore)
    (checkout / ".venv").symlink_to(
        (REPO_ROOT / ".venv").resolve(), target_is_directory=True
    )

    store = tmp_path / "configured_store"
    port = _free_port()
    cli, home = _make_codex_fixture(tmp_path)
    _write_env(
        checkout / ".env.local",
        store,
        cli,
        home,
        extra={"REVIEW_PORT": str(port)},
    )
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
    }
    check_env = ["bash", str(checkout / "scripts" / "check-env.sh")]

    preflight = subprocess.run(
        [*check_env, "--create-store"],
        cwd=str(checkout),
        env=env,
        capture_output=True,
        text=True,
    )
    assert preflight.returncode == 0, preflight.stderr
    assert store.is_dir()
    assert (store.stat().st_mode & 0o777) == 0o700

    migrate = subprocess.run(
        [
            *check_env,
            str(checkout / ".venv" / "bin" / "python"),
            "-m",
            "storage.migrate",
        ],
        cwd=str(checkout),
        env=env,
        capture_output=True,
        text=True,
    )
    assert migrate.returncode == 0, migrate.stderr
    assert (store / "store.sqlite3").is_file()
    assert not (checkout / "var" / "store.sqlite3").exists()

    api = subprocess.Popen(
        [
            *check_env,
            str(checkout / ".venv" / "bin" / "python"),
            "deploy/api/server.py",
        ],
        cwd=str(checkout),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        _wait_http(port)
        status, body = _http(port, "GET", "/api/marks")
        assert status == 200
        assert body == {"marks": []}
    finally:
        api.terminate()
        try:
            api.wait(timeout=10)
        except subprocess.TimeoutExpired:
            api.kill()
            api.wait(timeout=5)

    c = sqlite3.connect(store / "store.sqlite3")
    try:
        assert c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='marks'"
        ).fetchone() is not None
    finally:
        c.close()


@pytest.mark.parametrize(
    "line",
    [
        "not an assignment",
        'REVIEW_BIND="127.0.0.1',
        "CATEGORIES=$(touch /tmp/pwned)",
        "CATEGORIES=cs.LG;rm -rf /",
        "PATH=/tmp/unvalidated-bin",
        "LD_PRELOAD=/tmp/unvalidated.so",
        "REVIEW_PORT=99999",
    ],
)
def test_preflight_rejects_malformed_or_unsafe_lines(tmp_path: Path, line: str) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(
        tmp_path / "env",
        store,
        cli,
        home,
        extra={"BAD_LINE": "placeholder"},
    )
    env_file.write_text(
        env_file.read_text(encoding="utf-8").replace("BAD_LINE=placeholder", line) + "\n",
        encoding="utf-8",
    )
    result = _run_check_env(env_file)
    assert result.returncode != 0


def test_preflight_rejects_loose_store_and_db_permissions(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o755)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    assert _run_check_env(env_file).returncode != 0
    store.chmod(0o700)
    (store / "store.sqlite3").write_bytes(b"")
    (store / "store.sqlite3").chmod(0o644)
    assert _run_check_env(env_file).returncode != 0


def test_preflight_rejects_broken_db_symlink_and_bad_codex_paths(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    (store / "store.sqlite3").symlink_to(tmp_path / "missing.sqlite3")
    env_file = _write_env(tmp_path / "env", store, cli, home)
    assert _run_check_env(env_file).returncode != 0

    (store / "store.sqlite3").unlink()
    bad_cli_env = _write_env(
        tmp_path / "env_bad_cli",
        store,
        tmp_path / "missing_codex",
        home,
    )
    assert _run_check_env(bad_cli_env).returncode != 0
    bad_home_env = _write_env(
        tmp_path / "env_bad_home",
        store,
        cli,
        tmp_path / "missing_home",
    )
    assert _run_check_env(bad_home_env).returncode != 0


@pytest.mark.parametrize("bind", ["0.0.0.0", "::", "::ffff:0.0.0.0", ""])
def test_preflight_rejects_wildcard_and_mapped_wildcard_binds(
    tmp_path: Path, bind: str
) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(tmp_path / "env", store, cli, home, bind=bind)
    assert _run_check_env(env_file).returncode != 0


@pytest.mark.parametrize("marker", ["fuse_store", "nfs_store"])
def test_preflight_rejects_network_filesystems(tmp_path: Path, marker: str) -> None:
    store = tmp_path / f"{marker}_dir"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    result = _run_check_env(env_file, path_prefix=_stat_shim(tmp_path))
    assert result.returncode != 0


def test_wrappers_forward_exact_arguments(tmp_path: Path) -> None:
    fake_root = tmp_path / "repo"
    (fake_root / "scripts").mkdir(parents=True)
    (fake_root / ".venv" / "bin").mkdir(parents=True)
    (fake_root / ".venv" / "bin" / "activate").write_text(
        f'export PATH="{fake_root / "fakebin"}:$PATH"\n', encoding="utf-8"
    )
    fakebin = fake_root / "fakebin"
    fakebin.mkdir()
    log = tmp_path / "python_args.json"
    fake_python = fakebin / "python"
    fake_python.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        f"open({str(log)!r}, 'w').write(json.dumps(sys.argv[1:]))\n",
        encoding="utf-8",
    )
    fake_python.chmod(0o755)
    env = os.environ.copy()
    env["HOME"] = str(tmp_path)
    for name, (wrapper_name, expected) in WRAPPERS.items():
        source = REPO_ROOT / "scripts" / wrapper_name
        target = fake_root / "scripts" / wrapper_name
        shutil.copy2(source, target)
        target.chmod(0o755)
        extra = ["--flag", "value"] if name != "consumer" else ["--flag", "value"]
        result = subprocess.run(
            [str(target), *extra],
            cwd=str(fake_root),
            env=env,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        assert json.loads(log.read_text(encoding="utf-8")) == expected + extra


# ---------------------------------------------------------------------------
# Unit, proxy, compose, and docs invariants
# ---------------------------------------------------------------------------


def test_systemd_unit_invariants() -> None:
    producer_service = _parse_unit(SYSTEMD_DIR / "arxiv-producer.service")
    assert producer_service["Service"]["ExecStart"].endswith("scripts/producer-wrapper.sh")
    assert producer_service["Service"]["CPUWeight"] == "50"
    assert producer_service["Service"]["Nice"] == "10"
    assert producer_service["Service"]["TimeoutStartSec"] == "2h"
    producer_timer = _parse_unit(SYSTEMD_DIR / "arxiv-producer.timer")
    assert producer_timer["Timer"]["OnCalendar"] == "*-*-* 16:00:00 UTC"
    assert producer_timer["Timer"]["Persistent"] == "true"
    assert producer_timer["Timer"]["Unit"] == "arxiv-producer.service"

    consumer_service = _parse_unit(SYSTEMD_DIR / "arxiv-consumer.service")
    assert consumer_service["Service"]["TimeoutStartSec"] == "infinity"
    assert consumer_service["Service"]["ExecStart"].endswith("scripts/consumer-wrapper.sh")
    consumer_timer = _parse_unit(SYSTEMD_DIR / "arxiv-consumer.timer")
    assert consumer_timer["Timer"]["OnActiveSec"] == "1min"
    assert consumer_timer["Timer"]["OnUnitInactiveSec"] == "5h10min"
    assert consumer_timer["Timer"]["Unit"] == "arxiv-consumer.service"
    assert "Persistent" not in consumer_timer["Timer"]

    boot_service = _parse_unit(SYSTEMD_DIR / "arxiv-consumer-boot.service")
    assert boot_service["Service"]["ExecStart"].endswith(
        "-m consumer.scheduler reconcile"
    )
    boot_timer = _parse_unit(SYSTEMD_DIR / "arxiv-consumer-boot.timer")
    assert boot_timer["Timer"]["OnStartupSec"] == "1min"
    assert boot_timer["Timer"]["Unit"] == "arxiv-consumer-boot.service"
    assert "Persistent" not in boot_timer["Timer"]

    scheduler_service = _parse_unit(SYSTEMD_DIR / "arxiv-consumer-scheduler.service")
    assert scheduler_service["Service"]["ExecStartPre"].endswith(
        "scripts/check-env.sh"
    )
    assert scheduler_service["Service"]["ExecStart"].endswith(
        "-m consumer.scheduler reconcile"
    )
    scheduler_timer = _parse_unit(SYSTEMD_DIR / "arxiv-consumer-scheduler.timer")
    assert scheduler_timer["Timer"]["OnActiveSec"] == "60s"
    assert scheduler_timer["Timer"]["OnUnitActiveSec"] == "60s"
    assert scheduler_timer["Timer"]["Unit"] == "arxiv-consumer-scheduler.service"
    assert "Persistent" not in scheduler_timer["Timer"]

    publisher_service = _parse_unit(SYSTEMD_DIR / "arxiv-publisher.service")
    assert publisher_service["Service"]["ExecStart"].endswith(
        "scripts/publisher-wrapper.sh --drain-dirty"
    )
    assert publisher_service["Service"]["TimeoutStartSec"] == "30min"
    publisher_timer = _parse_unit(SYSTEMD_DIR / "arxiv-publisher.timer")
    assert publisher_timer["Timer"]["OnCalendar"] == "*:0/5"
    assert publisher_timer["Timer"]["Persistent"] == "true"
    assert publisher_timer["Timer"]["Unit"] == "arxiv-publisher.service"

    retention_service = _parse_unit(SYSTEMD_DIR / "arxiv-retention.service")
    assert retention_service["Service"]["TimeoutStartSec"] == "6h"
    assert retention_service["Service"]["CPUWeight"] == "50"
    assert retention_service["Service"]["Nice"] == "10"
    retention_timer = _parse_unit(SYSTEMD_DIR / "arxiv-retention.timer")
    assert retention_timer["Timer"]["OnCalendar"] == "*-*-* 03:40:00"
    assert retention_timer["Timer"]["Persistent"] == "true"
    assert retention_timer["Timer"]["Unit"] == "arxiv-retention.service"

    for api_path in (
        REPO_ROOT / "deploy" / "api" / "arxiv-api.service",
        SYSTEMD_DIR / "arxiv-api.service",
    ):
        api_unit = _parse_unit(api_path)
        assert api_unit["Service"]["ExecStartPre"].endswith("scripts/check-env.sh --llm")
        assert api_unit["Service"]["ExecStart"].endswith("deploy/api/server.py")

    slice_unit = _parse_unit(SYSTEMD_DIR / "daily-arxiv.slice")
    assert slice_unit["Slice"]["MemoryAccounting"] == "yes"
    assert slice_unit["Slice"]["CPUAccounting"] == "yes"
    assert "MemoryHigh" not in slice_unit["Slice"]
    assert "MemoryMax" not in slice_unit["Slice"]

    for path in SYSTEMD_DIR.iterdir():
        text = path.read_text(encoding="utf-8")
        assert "network-online.target" not in text
        assert "REVIEW_MAX_CONCURRENT" not in text
        assert "claude" not in text.lower()

    service_units = sorted(SYSTEMD_DIR.glob("*.service"))
    assert service_units, "expected deploy/systemd service units"
    for service in service_units:
        parsed = _parse_unit(service)
        assert parsed["Service"].get("Slice") == "daily-arxiv.slice"
        assert "EnvironmentFile" in parsed["Service"]
        assert re.search(r"scripts/check-env\.sh(?: --(?:llm|collector))?$", parsed["Service"].get("ExecStartPre", ""))


def test_host_native_caddy_config_matches_container_guards() -> None:
    text = (REPO_ROOT / "deploy" / "Caddyfile.host").read_text(encoding="utf-8")
    assert "basic_auth" in text
    assert "bind 127.0.0.1" in text
    assert "reverse_proxy @api" in text
    assert "header_up X-Auth-User {http.auth.user.id}" in text
    assert "response_header_timeout 1860s" in text
    public = (REPO_ROOT / "deploy" / "Caddyfile.public").read_text(encoding="utf-8")
    assert "reverse_proxy 127.0.0.1:8088" in public
    for marker in (
        ".env.local",
        "/.git/*",
        "/.hmz/*",
        "/.opencode/*",
        "/var/*",
        "/deploy/*",
        "/tests/*",
        "/logs/*",
    ):
        assert marker in text, marker

    unit = _parse_unit(SYSTEMD_DIR / "arxiv-web.service")
    assert unit["Service"]["ExecStart"].endswith(
        "Caddyfile.host --adapter caddyfile"
    )
    assert "deploy/caddy.env" in unit["Service"]["EnvironmentFile"]
    assert unit["Service"]["ExecStartPre"].endswith("scripts/check-env.sh")


def test_frontend_uses_model_content_tags() -> None:
    app = (REPO_ROOT / "js" / "app.js").read_text(encoding="utf-8")
    assert "content_tags" in app
    assert "I18n.contentTag" in app
    i18n = (REPO_ROOT / "js" / "i18n.js").read_text(encoding="utf-8")
    assert "contentTag" in i18n
    for tag in ("TRAINING", "INFERENCE", "RL", "KERNEL", "AGENT"):
        assert tag in i18n


def test_api_units_are_effectively_equivalent() -> None:
    api_a = _effective_unit_lines(REPO_ROOT / "deploy" / "api" / "arxiv-api.service")
    api_b = _effective_unit_lines(SYSTEMD_DIR / "arxiv-api.service")
    assert api_a == api_b
    required = [
        "Slice=daily-arxiv.slice",
        "EnvironmentFile=-%h/daily-arXiv-self-hosted/.env.local",
        "ExecStartPre=%h/daily-arXiv-self-hosted/scripts/check-env.sh --llm",
        "ExecStart=%h/daily-arXiv-self-hosted/.venv/bin/python %h/daily-arXiv-self-hosted/deploy/api/server.py",
        "Restart=on-failure",
        "RestartSec=5",
    ]
    for directive in required:
        assert directive in api_a, directive


def test_proxy_timeouts_and_deny_paths() -> None:
    text = (REPO_ROOT / "deploy" / "web.conf.template").read_text(encoding="utf-8")

    def block(header: str) -> str:
        match = re.search(re.escape(header) + r"\s*\{(.*?)\n\s*\}", text, re.S)
        assert match, header
        return match.group(1)

    for header in (
        "location ^~ /logs/",
        "location ~* \\.log$",
        "location ^~ /tests/",
        "location ^~ /var/",
        "location ^~ /deploy/",
        "location ~* \\.(sqlite3|sqlite|db)$",
    ):
        assert "deny all;" in block(header), header

    api_block = block("location /api/")
    read = re.search(r"proxy_read_timeout\s+(\d+)s", api_block)
    send = re.search(r"proxy_send_timeout\s+(\d+)s", api_block)
    assert read and int(read.group(1)) >= 1860
    assert send and int(send.group(1)) >= 1860

    read_timeouts = [int(v) for v in re.findall(r"proxy_read_timeout\s+(\d+)s", text)]
    send_timeouts = [int(v) for v in re.findall(r"proxy_send_timeout\s+(\d+)s", text)]
    assert read_timeouts and min(read_timeouts) >= 1860
    assert send_timeouts and min(send_timeouts) >= 1860

    manifest_block = block("location = /assets/file-list.txt")
    assert "alias /srv/published-assets/file-list.txt;" in manifest_block
    assert "/usr/share/nginx/html/published-assets" not in manifest_block


def test_compose_port_substitution_uses_review_port() -> None:
    text = (REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8")
    assert re.search(r"^services:\s*$", text, re.M)
    web_block = re.search(
        r"^  web:\s*$(.*?)(?=^  [A-Za-z0-9_-]+:\s*$|\Z)", text, re.M | re.S
    )
    assert web_block, "web service must exist"
    match = re.search(
        r"^\s+API_UPSTREAM:\s*(.*?)\s*$", web_block.group(1), re.M
    )
    assert match, "web service must set API_UPSTREAM"
    raw_value = match.group(1).strip()
    if len(raw_value) >= 2 and raw_value[0] == raw_value[-1] and raw_value[0] in "\"'":
        raw_value = raw_value[1:-1]
    assert "${REVIEW_PORT" in raw_value
    assert "${API_UPSTREAM" in raw_value

    def resolve(value: str, env: dict[str, str]) -> str:
        pattern = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^{}]*))?\}")

        def repl(match: re.Match[str]) -> str:
            name = match.group(1)
            default = match.group(2) if match.group(2) is not None else ""
            return env.get(name, default)

        previous = None
        while previous != value:
            previous = value
            value = pattern.sub(repl, value)
        return value

    resolved = resolve(raw_value, {"REVIEW_PORT": "9999"})
    assert resolved == "172.17.0.1:9999"
    resolved_override = resolve(
        raw_value,
        {"REVIEW_PORT": "9999", "API_UPSTREAM": "10.1.2.3:1234"},
    )
    assert resolved_override == "10.1.2.3:1234"

    volumes = web_block.group(1)
    assert "${DATA_DIR:-../data}:/usr/share/nginx/html/data:ro" in volumes
    assert "${ASSETS_DIR:-../assets}:/srv/published-assets:ro" in volumes
    assert "/usr/share/nginx/html/published-assets" not in volumes
    assert "${ASSETS_DIR:-../assets}/file-list.txt" not in volumes
    assert "${ASSETS_DIR:-../assets}:/usr/share/nginx/html/assets:ro" not in volumes


def test_runbook_cutover_fails_fast_and_uses_configured_paths(
    tmp_path: Path,
) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    assert text.count("set -euo pipefail") >= 5
    assert "--source-data-dir" in text and "--source-assets-dir" in text
    assert 'flock -n "$LIVE_STORE/$lock.lock"' in text
    cron_pattern = r"(^|/)run-local\.sh|scripts/cron-wrapper\.sh"
    assert f"pgrep -f '{cron_pattern}'" in text
    assert ". ./.env.local" not in text
    assert "is-active --quiet" not in text
    assert 'systemctl --user show "$unit" -p LoadState --value' in text
    assert 'systemctl --user show "$unit" -p ActiveState --value' in text
    assert "systemctl --user list-jobs --no-legend" in text
    assert "systemctl --user list-timers --no-legend 'arxiv-*'" in text
    assert (
        "systemctl --user list-units --all --plain --no-legend "
        "'arxiv-retention-resume*'" in text
    )
    assert "export DATA_DIR ASSETS_DIR" in text
    assert "SERVICE_PATH=" in text
    assert "systemctl --user show-environment" in text
    assert "RUN_ID=" in text
    assert "assert row[0] == 'ok'" in text
    assert "(expected ok)" in text
    assert (
        "docker compose --env-file .env.local -f deploy/docker-compose.yml up -d --force-recreate web"
        in text
    )
    assert "arxiv-consumer-*.timer" not in text
    assert not re.search(r'^\s*"\$CODEX_CLI_PATH"\s+--version\s*$', text, re.M)
    assert "load_llm_config().cli_path" in text
    assert "./scripts/check-env.sh --llm --create-store .venv/bin/python -c" in text
    timer_start = text.index("timer_units=(")
    service_start = text.index("service_units=(")
    timer_loop = 'for unit in "${timer_units[@]}"; do'
    service_loop = 'for unit in "${service_units[@]}"; do'
    first_timer_loop = text.index(timer_loop)
    first_service_loop = text.index(service_loop)
    second_timer_loop = text.index(timer_loop, first_timer_loop + 1)
    assert timer_start < service_start
    assert first_timer_loop < first_service_loop < second_timer_loop
    timer_block = text[timer_start:service_start]
    service_block = text[service_start:first_timer_loop]
    for timer in (
        "arxiv-producer.timer",
        "arxiv-consumer.timer",
        "arxiv-consumer-boot.timer",
        "arxiv-consumer-scheduler.timer",
        "arxiv-consumer-resume.timer",
        "arxiv-publisher.timer",
        "arxiv-retention.timer",
        "arxiv-retention-resume.timer",
    ):
        assert timer in timer_block
        assert timer not in service_block
    for service in (
        "arxiv-api.service",
        "arxiv-producer.service",
        "arxiv-consumer.service",
        "arxiv-consumer-boot.service",
        "arxiv-consumer-scheduler.service",
        "arxiv-consumer-resume.service",
        "arxiv-publisher.service",
        "arxiv-retention.service",
        "arxiv-retention-resume.service",
    ):
        assert service in service_block
        assert service not in timer_block

    run_local = subprocess.Popen(
        ["/bin/bash", "-c", "exec -a ./run-local.sh sleep 30"]
    )
    try:
        deadline = time.monotonic() + 5
        found = False
        while time.monotonic() < deadline:
            pgrep = subprocess.run(
                ["pgrep", "-f", cron_pattern],
                capture_output=True,
                text=True,
            )
            if str(run_local.pid) in pgrep.stdout.split():
                found = True
                break
            time.sleep(0.02)
        assert found, "runbook cron gate did not match a real ./run-local.sh command line"
    finally:
        run_local.terminate()
        run_local.wait(timeout=5)
    self_hosted = (REPO_ROOT / "SELF-HOSTED.md").read_text(encoding="utf-8")
    assert "cd deploy && docker compose" not in self_hosted
    assert "docker compose --env-file .env.local -f deploy/docker-compose.yml" in self_hosted

    _, codex_home = _make_codex_fixture(tmp_path)
    version_cli = tmp_path / "codex-version"
    version_cli.write_text("#!/bin/sh\necho 'codex-cli 9.9.9'\n", encoding="utf-8")
    version_cli.chmod(0o755)
    store = tmp_path / "runbook_store"
    env_file = _write_env(tmp_path / "runbook_env", store, version_cli, codex_home)
    clean_env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "LANG": "C.UTF-8",
    }
    version = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            "--create-store",
            str(REPO_ROOT / ".venv" / "bin" / "python"),
            "-c",
            (
                "import subprocess\n"
                "from ai.llm import load_llm_config\n"
                "print(subprocess.check_output("
                "[load_llm_config().cli_path, '--version'], text=True).strip())\n"
            ),
        ],
        cwd=str(REPO_ROOT),
        env=clean_env,
        capture_output=True,
        text=True,
    )
    assert version.returncode == 0, version.stderr
    assert "codex-cli 9.9.9" in version.stdout
    assert (store.stat().st_mode & 0o777) == 0o700


def test_runbook_cron_removal_is_scoped_to_deployment(tmp_path: Path) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    block = next(
        candidate
        for candidate in blocks
        if "DEPLOY_ROOT=" in candidate and "timer_units=(" in candidate
    )
    cron_code = block[: block.index("timer_units=(")]

    state_file = tmp_path / "crontab.txt"
    state_file.write_text(
        "\n".join(
            (
                "* * * * * /other/project/scripts/cron-wrapper.sh",
                f"* * * * * {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * {REPO_ROOT}/run-local.sh",
                f'* * * * * cd "{REPO_ROOT}" && ./run-local.sh',
                f'* * * * * cd "$HOME/{REPO_ROOT.name}" && ./run-local.sh',
                f'* * * * * cd "$HOME"/{REPO_ROOT.name} && ./run-local.sh',
                f'* * * * * cd "$HOME" && ./{REPO_ROOT.name}/run-local.sh',
                f'* * * * * cd "$HOME" && {REPO_ROOT.name}/scripts/cron-wrapper.sh',
                f"* * * * * (cd {REPO_ROOT}); ./run-local.sh",
                f"* * * * * (cd {REPO_ROOT} && ./run-local.sh)",
                f"* * * * * if true; then cd {REPO_ROOT} && ./run-local.sh; fi",
                f"* * * * * if cd {REPO_ROOT} && ./run-local.sh; then /usr/bin/true; fi",
                f"* * * * * if true; then /usr/bin/echo {REPO_ROOT}/run-local.sh; fi",
                f"* * * * * flock -n /tmp/arxiv.lock {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * flock -w 5 /tmp/arxiv.lock {REPO_ROOT}/run-local.sh",
                f"* * * * * flock -n /tmp/arxiv.lock /usr/bin/echo {REPO_ROOT}/run-local.sh",
                f'* * * * * cd -- "$HOME/{REPO_ROOT.name}" && ./run-local.sh',
                f"* * * * * cd -- {REPO_ROOT} && ./scripts/cron-wrapper.sh",
                f"* * * * * ${{HOME}}/{REPO_ROOT.name}/scripts/cron-wrapper.sh",
                f"* * * * * $HOME/{REPO_ROOT.name}/run-local.sh",
                f"* * * * * ~/{REPO_ROOT.name}/run-local.sh",
                f"* * * * * /archive{REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * cd {REPO_ROOT} && /other/project/scripts/cron-wrapper.sh",
                f"* * * * * /usr/bin/backup /data # nightly; {REPO_ROOT}/run-local.sh",
                f"* * * * * /usr/bin/true # ; {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * /usr/bin/echo {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * /other/tool --target {REPO_ROOT}/run-local.sh",
                f"* * * * * bash -c 'echo hi' {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * timeout 300 {REPO_ROOT}/run-local.sh",
                f"* * * * * timeout -s KILL 300 {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * timeout 300 bash -c 'cd {REPO_ROOT} && ./run-local.sh'",
                f"* * * * * timeout 300 /usr/bin/echo {REPO_ROOT}/run-local.sh",
                f"* * * * * echo \"foo\" \"&&\" {REPO_ROOT}/scripts/cron-wrapper.sh",
                f"* * * * * bash -c 'echo \"foo\" \"&&\" {REPO_ROOT}/scripts/cron-wrapper.sh'",
                f"* * * * * cd {REPO_ROOT} && ./scripts/cron-wrapper.sh",
                f"* * * * * cd {REPO_ROOT} && bash -c './scripts/cron-wrapper.sh'",
                f"* * * * * cd {REPO_ROOT} && bash -c './run-local.sh'",
                f"* * * * * sh -c 'cd {REPO_ROOT} && ./run-local.sh'",
                "* * * * * /usr/bin/true",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    shim_dir = tmp_path / "shim"
    shim_dir.mkdir()
    crontab = shim_dir / "crontab"
    crontab.write_text(
        """#!/bin/sh
STATE_FILE="${STATE_FILE:?}"
if [ "$1" = "-l" ]; then
  [ -f "$STATE_FILE" ] || exit 1
  cat "$STATE_FILE"
  exit 0
fi
cp "$1" "$STATE_FILE"
""",
        encoding="utf-8",
    )
    crontab.chmod(0o755)
    env = {
        "PATH": f"{shim_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(REPO_ROOT.parent),
        "STATE_FILE": str(state_file),
        "LANG": "C.UTF-8",
    }
    result = subprocess.run(
        ["bash", "-c", cron_code],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    remaining = state_file.read_text(encoding="utf-8")
    lines = remaining.splitlines()
    assert any("/other/project/scripts/cron-wrapper.sh" in line for line in lines)
    assert any(
        f"/archive{REPO_ROOT}/scripts/cron-wrapper.sh" in line for line in lines
    )
    assert any(
        f"* * * * * cd {REPO_ROOT} && /other/project/scripts/cron-wrapper.sh"
        in line
        for line in lines
    )
    assert any(
        f"* * * * * /usr/bin/echo {REPO_ROOT}/scripts/cron-wrapper.sh" in line
        for line in lines
    )
    assert any(
        f"* * * * * /other/tool --target {REPO_ROOT}/run-local.sh" in line
        for line in lines
    )
    assert any(
        f"* * * * * bash -c 'echo hi' {REPO_ROOT}/scripts/cron-wrapper.sh"
        in line
        for line in lines
    )
    assert any(
        f"* * * * * timeout 300 /usr/bin/echo {REPO_ROOT}/run-local.sh"
        in line
        for line in lines
    )
    assert any(
        f"* * * * * (cd {REPO_ROOT}); ./run-local.sh" in line
        for line in lines
    )
    assert any(
        f"* * * * * if true; then /usr/bin/echo {REPO_ROOT}/run-local.sh; fi"
        in line
        for line in lines
    )
    assert any(
        f"* * * * * flock -n /tmp/arxiv.lock /usr/bin/echo {REPO_ROOT}/run-local.sh"
        in line
        for line in lines
    )
    assert any(
        f"* * * * * /usr/bin/backup /data # nightly; {REPO_ROOT}/run-local.sh"
        in line
        for line in lines
    )
    assert any(
        f"* * * * * /usr/bin/true # ; {REPO_ROOT}/scripts/cron-wrapper.sh"
        in line
        for line in lines
    )
    assert any(
        f'* * * * * echo "foo" "&&" {REPO_ROOT}/scripts/cron-wrapper.sh'
        in line
        for line in lines
    )
    assert any(
        f"""* * * * * bash -c 'echo "foo" "&&" {REPO_ROOT}/scripts/cron-wrapper.sh'"""
        in line
        for line in lines
    )
    assert any("/usr/bin/true" in line for line in lines)
    assert not any(
        f"* * * * * {REPO_ROOT}/scripts/cron-wrapper.sh" in line
        for line in lines
    )
    assert not any(
        f"* * * * * {REPO_ROOT}/run-local.sh" in line for line in lines
    )
    assert not any(f'cd "{REPO_ROOT}"' in line for line in lines)
    assert not any(
        f'cd "$HOME/{REPO_ROOT.name}"' in line for line in lines
    )
    assert not any(
        f'cd "$HOME"/{REPO_ROOT.name}' in line for line in lines
    )
    assert not any(
        f'* * * * * cd "$HOME" && ./{REPO_ROOT.name}/run-local.sh' in line
        for line in lines
    )
    assert not any(
        f'* * * * * cd "$HOME" && {REPO_ROOT.name}/scripts/cron-wrapper.sh'
        in line
        for line in lines
    )
    assert not any(
        f"* * * * * (cd {REPO_ROOT} && ./run-local.sh)" in line
        for line in lines
    )
    assert not any(
        f"* * * * * if true; then cd {REPO_ROOT} && ./run-local.sh; fi"
        in line
        for line in lines
    )
    assert not any(
        f"* * * * * if cd {REPO_ROOT} && ./run-local.sh; then /usr/bin/true; fi"
        in line
        for line in lines
    )
    assert not any(
        f"* * * * * flock -n /tmp/arxiv.lock {REPO_ROOT}/scripts/cron-wrapper.sh"
        in line
        for line in lines
    )
    assert not any(
        f"* * * * * flock -w 5 /tmp/arxiv.lock {REPO_ROOT}/run-local.sh"
        in line
        for line in lines
    )
    assert not any(
        f'* * * * * cd -- "$HOME/{REPO_ROOT.name}" && ./run-local.sh' in line
        for line in lines
    )
    assert not any(
        f"* * * * * cd -- {REPO_ROOT} && ./scripts/cron-wrapper.sh" in line
        for line in lines
    )
    assert not any(
        f"* * * * * timeout 300 {REPO_ROOT}/run-local.sh" in line
        for line in lines
    )
    assert not any(
        f"* * * * * timeout -s KILL 300 {REPO_ROOT}/scripts/cron-wrapper.sh"
        in line
        for line in lines
    )
    assert not any(
        f"* * * * * timeout 300 bash -c 'cd {REPO_ROOT} && ./run-local.sh'"
        in line
        for line in lines
    )
    assert not any(
        f"${{HOME}}/{REPO_ROOT.name}/scripts/cron-wrapper.sh" in line
        for line in lines
    )
    assert not any(
        f"* * * * * $HOME/{REPO_ROOT.name}/run-local.sh" in line
        for line in lines
    )
    assert not any(
        f"* * * * * ~/{REPO_ROOT.name}/run-local.sh" in line for line in lines
    )
    assert not any(
        f"* * * * * cd {REPO_ROOT} && ./scripts/cron-wrapper.sh" in line
        for line in lines
    )
    assert not any(
        f"* * * * * cd {REPO_ROOT} && bash -c './scripts/cron-wrapper.sh'" in line
        for line in lines
    )
    assert not any(
        f"* * * * * cd {REPO_ROOT} && bash -c './run-local.sh'" in line
        for line in lines
    )
    assert not any(
        f"* * * * * sh -c 'cd {REPO_ROOT} && ./run-local.sh'" in line
        for line in lines
    )


def test_runbook_fenced_blocks_keep_content_indentation() -> None:
    lines = (
        REPO_ROOT / "docs" / "rollout-runbook.md"
    ).read_text(encoding="utf-8").splitlines()
    in_fence = False
    fence_indent = 0
    fence_start = 0
    for lineno, line in enumerate(lines, start=1):
        stripped = line.lstrip(" ")
        indent = len(line) - len(stripped)
        if stripped.startswith("```"):
            if in_fence:
                in_fence = False
            else:
                in_fence = True
                fence_indent = indent
                fence_start = lineno
            continue
        if in_fence and line.strip():
            assert indent >= fence_indent, (
                f"runbook line {lineno} leaves the fence opened at line "
                f"{fence_start}: {line!r}"
            )
    assert not in_fence, "runbook has an unterminated fenced block"


def test_guides_document_separate_review_timeout() -> None:
    for name in ("GUIDE.md", "GUIDE.zh-CN.md"):
        text = (REPO_ROOT / "docs" / name).read_text(encoding="utf-8")
        assert "REVIEW_LLM_TIMEOUT" in text, name
        assert "LLM_CALL_TIMEOUT" in text, name
        assert "REVIEW_LLM_TIMEOUT` | `1800" in text, name


def test_runbook_cron_read_failure_preserves_existing_crontab(
    tmp_path: Path,
) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    block = next(
        candidate
        for candidate in blocks
        if "DEPLOY_ROOT=" in candidate and "timer_units=(" in candidate
    )
    cron_code = block[: block.index("timer_units=(")]

    state_file = tmp_path / "crontab.txt"
    original = "* * * * * /unrelated/job.sh\n"
    state_file.write_text(original, encoding="utf-8")
    shim_dir = tmp_path / "shim"
    shim_dir.mkdir()
    crontab = shim_dir / "crontab"
    crontab.write_text(
        """#!/bin/sh
STATE_FILE="${STATE_FILE:?}"
CRON_MODE="${CRON_MODE:-ok}"
if [ "$1" = "-l" ]; then
  case "$CRON_MODE" in
    fail) echo "crontab: cannot read spool" >&2; exit 1 ;;
    empty) echo "no crontab for test" >&2; exit 1 ;;
    *) cat "$STATE_FILE"; exit 0 ;;
  esac
fi
cp "$1" "$STATE_FILE"
""",
        encoding="utf-8",
    )
    crontab.chmod(0o755)
    base_env = {
        "PATH": f"{shim_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(REPO_ROOT.parent),
        "STATE_FILE": str(state_file),
        "LANG": "C.UTF-8",
    }
    failed = subprocess.run(
        ["bash", "-c", cron_code],
        cwd=str(REPO_ROOT),
        env={**base_env, "CRON_MODE": "fail"},
        capture_output=True,
        text=True,
    )
    assert failed.returncode != 0
    assert state_file.read_text(encoding="utf-8") == original

    empty = subprocess.run(
        ["bash", "-c", cron_code],
        cwd=str(REPO_ROOT),
        env={**base_env, "CRON_MODE": "empty"},
        capture_output=True,
        text=True,
    )
    assert empty.returncode == 0, empty.stderr
    assert state_file.read_text(encoding="utf-8") == ""


def test_runbook_proxy_deny_check_fails_on_unexpected_status(
    tmp_path: Path,
) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    block = next(block for block in blocks if "for p in /logs/" in block)

    shim_dir = tmp_path / "shim"
    shim_dir.mkdir()
    curl = shim_dir / "curl"
    curl.write_text(
        """#!/bin/sh
STATE_FILE="${STATE_FILE:?}"
read -r first rest < "$STATE_FILE"
printf '%s\\n' "$rest" > "$STATE_FILE"
printf '%s\\n' "$first"
""",
        encoding="utf-8",
    )
    curl.chmod(0o755)
    state_file = tmp_path / "codes.txt"
    env = {
        "PATH": f"{shim_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "STATE_FILE": str(state_file),
        "LANG": "C.UTF-8",
    }

    state_file.write_text(
        "403 404 403 404 403 404\n", encoding="utf-8"
    )
    ok = subprocess.run(
        ["bash", "-c", block],
        env=env,
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0, ok.stderr

    state_file.write_text(
        "200 404 404 404 404 404\n", encoding="utf-8"
    )
    failed = subprocess.run(
        ["bash", "-c", block],
        env=env,
        capture_output=True,
        text=True,
    )
    assert failed.returncode != 0
    assert "ERROR: /logs/ returned HTTP 200" in failed.stderr


def test_runbook_quiesce_rechecks_rearmed_resume_timers(tmp_path: Path) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    block = next(block for block in blocks if "timer_units=(" in block)
    quiesce = "set -euo pipefail\n" + block[block.index("timer_units=(") :]
    script = tmp_path / "quiesce.sh"
    script.write_text(quiesce, encoding="utf-8")

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    shim_dir = tmp_path / "shim"
    shim_dir.mkdir()
    systemctl = shim_dir / "systemctl"
    systemctl.write_text(
        """#!/usr/bin/env python3
import os
import sys
from pathlib import Path

args = [arg for arg in sys.argv[1:] if arg != "--user"]
state_dir = Path(os.environ["STATE_DIR"])
if not args:
    sys.exit(2)
cmd = args[0]
fail_enum = os.environ.get("FAIL_ENUM", "")
if cmd in ("list-units", "list-timers", "list-jobs") and cmd == fail_enum:
    print("enumeration failed", file=sys.stderr)
    sys.exit(1)


def state_path(unit: str) -> Path:
    return state_dir / f"{unit}.state"


def read_state(unit: str) -> str:
    path = state_path(unit)
    return path.read_text(encoding="utf-8").strip() if path.is_file() else "inactive"


if cmd == "show":
    unit = None
    prop = None
    idx = 1
    while idx < len(args):
        arg = args[idx]
        if arg == "-p":
            prop = args[idx + 1]
            idx += 2
            continue
        if arg.startswith("--property="):
            prop = arg.split("=", 1)[1]
        elif arg != "--value":
            unit = arg
        idx += 1
    if prop == "Version":
        print("Version=255")
        sys.exit(0)
    if unit is None:
        sys.exit(2)
    if prop == "LoadState":
        if unit.endswith("-resume.timer") or unit.endswith("-resume.service"):
            print("loaded" if state_path(unit).is_file() else "not-found")
        else:
            print("loaded")
        sys.exit(0)
    if prop == "ActiveState":
        print(read_state(unit))
        sys.exit(0)
    sys.exit(2)
if cmd == "stop":
    unit = args[1]
    state_path(unit).write_text("inactive", encoding="utf-8")
    if unit == "arxiv-consumer-scheduler.service":
        state_path("arxiv-consumer-resume.timer").write_text("active", encoding="utf-8")
    elif unit == "arxiv-retention.service":
        state_path("arxiv-retention-resume.timer").write_text("active", encoding="utf-8")
    sys.exit(0)
if cmd == "list-units":
    sys.exit(0)
if cmd == "list-jobs":
    sys.exit(0)
if cmd == "list-timers":
    for path in sorted(state_dir.glob("*.timer.state")):
        if path.read_text(encoding="utf-8").strip() == "active":
            print(path.name[: -len(".state")])
    sys.exit(0)
if cmd in ("reset-failed", "daemon-reload", "start"):
    sys.exit(0)
sys.exit(2)
""",
        encoding="utf-8",
    )
    systemctl.chmod(0o755)
    env = {
        "PATH": f"{shim_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "STATE_DIR": str(state_dir),
        "LANG": "C.UTF-8",
    }
    result = subprocess.run(
        ["bash", str(script)],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    for timer in (
        "arxiv-consumer-resume.timer",
        "arxiv-retention-resume.timer",
    ):
        state = state_dir / f"{timer}.state"
        assert not state.is_file() or state.read_text(encoding="utf-8").strip() != "active"

    for fail_cmd in ("list-units", "list-timers", "list-jobs"):
        failed = subprocess.run(
            ["bash", str(script)],
            env={**env, "FAIL_ENUM": fail_cmd},
            capture_output=True,
            text=True,
        )
        assert failed.returncode != 0, fail_cmd
        assert "ERROR:" in failed.stderr, fail_cmd


def test_runbook_retention_check_requires_ok_status(tmp_path: Path) -> None:
    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    block = next(block for block in blocks if "retention-wrapper.sh --live" in block)
    match = re.search(r"<<'PY'\n(.*?)\nPY", block, re.S)
    assert match, "retention audit check heredoc missing"
    script = tmp_path / "check_retention_run.py"
    script.write_text(match.group(1), encoding="utf-8")

    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    c = db_conn(db_path=db_path, store_dir=store)
    try:
        with write_tx(c):
            for run_id, status in (("ret-ok", "ok"), ("ret-skip", "skipped")):
                c.execute(
                    """INSERT INTO retention_runs (
                           run_id, started_at, finished_at, cutoff_date,
                           deleted_papers, rebuilt_files, status, error
                       ) VALUES (?,?,?,?,?,?,?,?)""",
                    (run_id, 1, 2, "2025-01-01", 0, 0, status, None),
                )
    finally:
        c.close()

    env = {
        **os.environ,
        "ARXIV_STORE_DIR": str(store),
        "PYTHONPATH": str(REPO_ROOT),
    }
    ok = subprocess.run(
        [sys.executable, str(script), "ret-ok"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0, ok.stderr

    skipped = subprocess.run(
        [sys.executable, str(script), "ret-skip"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert skipped.returncode != 0
    assert "expected ok" in skipped.stderr


def test_removed_provider_tokens_across_templates_and_docs() -> None:
    roots = [
        REPO_ROOT / ".env.local.example",
        REPO_ROOT / "README.md",
        REPO_ROOT / "README.zh-CN.md",
        REPO_ROOT / "SELF-HOSTED.md",
        *sorted((REPO_ROOT / "docs").rglob("*.md")),
        *sorted((REPO_ROOT / "deploy").rglob("*")),
    ]
    forbidden = (
        "REVIEW_MAX_CONCURRENT",
        "LLM_PROVIDER=claude",
        "CLAUDE_MODEL",
        "CLAUDE_BIN",
        "Claude Code",
    )
    for path in roots:
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for token in forbidden:
            assert token not in text, f"{token} still present in {path}"


# ---------------------------------------------------------------------------
# Real backfill + API concurrency and Node rendering parity
# ---------------------------------------------------------------------------


def _seed_paper(c: sqlite3.Connection, arxiv_id: str, *, profile: str) -> None:
    now_ms = int(time.time() * 1000)
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                arxiv_id,
                "2026-12-08",
                now_ms,
                now_ms,
                now_ms,
                now_ms,
                1,
                '["cs.LG"]',
                "cs.LG",
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                now_ms,
                now_ms,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (
                arxiv_id,
                1,
                f"Title for {arxiv_id}",
                f"Summary for {arxiv_id}",
                '["Author A"]',
                f"hash_{arxiv_id}",
                "arxiv_api",
                now_ms,
                now_ms,
                now_ms,
            ),
        )


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _http(port: int, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30.0)
    try:
        headers = {"X-Auth-User": "alice"}
        payload = None
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        return resp.status, json.loads(resp.read().decode("utf-8"))
    finally:
        conn.close()


def _wait_http(port: int, path: str = "/api/health", timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            code, _ = _http(port, "GET", path)
            if code == 200:
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise TimeoutError(f"API did not become ready on port {port}")


def _systemd_shim(tmp_path: Path) -> Path:
    shim = tmp_path / "sd_shim"
    shim.mkdir()
    for name in ("systemctl", "systemd-run", "loginctl"):
        path = shim / name
        path.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        path.chmod(0o755)
    return shim


def _write_review_cli(tmp_path: Path) -> tuple[Path, Path]:
    cli, home = _make_codex_fixture(tmp_path)
    cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "out = args[args.index('-o') + 1]\n"
        "_ = sys.stdin.read()\n"
        "Path(out).write_text('''@@VENUE_INDEX@@\n3\n@@SUMMARY@@\nGood.\n"
        "@@STRENGTHS@@\n- A\n@@WEAKNESSES@@\n- B\n@@DETAILED@@\n- C\n"
        "@@QUESTIONS@@\n- D\n@@RATING@@\n8\n@@RECOMMEND@@\naccept\n"
        "@@CONFIDENCE@@\n4''', encoding='utf-8')\n"
        "print(json.dumps({'type': 'turn.completed'}))\n",
        encoding="utf-8",
    )
    cli.chmod(0o755)
    return cli, home


def test_backfill_and_api_concurrency_with_node_mark_rendering(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    profile = get_analysis_profile(isolated_env["focus_file"])

    c = db_conn(db_path=db_path, store_dir=store_dir)
    try:
        for aid in ("2612.21001", "2612.21002", "2612.21003"):
            _seed_paper(c, aid, profile=profile)
        _seed_paper(c, "2612.20001", profile=profile)
        _seed_paper(c, "2612.20002", profile=profile)
    finally:
        c.close()

    sd_shim = _systemd_shim(tmp_path)
    ready = tmp_path / "backfill_ready"
    release = tmp_path / "backfill_release"
    backfill_script = f"""
import json, sys, time
from contextlib import contextmanager
from pathlib import Path
sys.path.insert(0, {str(REPO_ROOT)!r})
import producer.enqueue_profile_backfill as eb

_real_lock = eb.file_lock

@contextmanager
def _parked(name, **kwargs):
    with _real_lock(name, **kwargs):
        Path({str(ready)!r}).write_text('1')
        while not Path({str(release)!r}).exists():
            time.sleep(0.01)
        yield

eb.file_lock = _parked
rep = eb.enqueue_profile_backfill()
print(json.dumps(rep.__dict__))
"""
    env_base = os.environ.copy()
    env_base.update(
        {
            "PATH": f"{sd_shim}:{env_base.get('PATH', '')}",
            "ARXIV_STORE_DIR": str(store_dir),
            "DATA_DIR": str(data_dir),
            "ASSETS_DIR": str(assets_dir),
            "RESEARCH_FOCUS_PATH": str(isolated_env["focus_file"]),
        }
    )
    backfill = subprocess.Popen(
        [sys.executable, "-c", backfill_script],
        cwd=str(REPO_ROOT),
        env=env_base,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 20
        while not ready.exists() and time.monotonic() < deadline:
            if backfill.poll() is not None:
                raise AssertionError(backfill.stderr.read() if backfill.stderr else "backfill exited")
            time.sleep(0.02)
        assert ready.exists()

        cli, codex_home = _write_review_cli(tmp_path)
        port = _free_port()
        api_env = env_base.copy()
        api_env.update(
            {
                "REVIEW_BIND": "127.0.0.1",
                "REVIEW_PORT": str(port),
                "LLM_PROVIDER": "codex",
                "CODEX_CLI_PATH": str(cli),
                "CODEX_HOME": str(codex_home),
                "CODEX_MODEL": "gpt-6-luna",
                "CODEX_REASONING_EFFORT": "max",
            }
        )
        api = subprocess.Popen(
            [sys.executable, str(REPO_ROOT / "deploy" / "api" / "server.py")],
            cwd=str(REPO_ROOT),
            env=api_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            _wait_http(port)
            code, _ = _http(
                port,
                "PUT",
                "/api/marks/2612.20001",
                {
                    "title": "Concurrent Mark",
                    "url": "https://arxiv.org/abs/2612.20001",
                    "date": "2026-12-08",
                    "categories": ["cs.LG"],
                    "relevance_score": 9,
                    "topic": "ML Systems",
                },
            )
            assert code == 200
            code, review = _http(
                port,
                "POST",
                "/api/review",
                {"id": "2612.20001", "mode": "deep", "lang": "en"},
            )
            assert code == 200
            assert review["id"] == "2612.20001"

            code, marks = _http(port, "GET", "/api/marks")
            assert code == 200
            assert marks["marks"][0]["id"] == "2612.20001"
        finally:
            api.terminate()
            api.wait(timeout=10)

        release.write_text("1")
        out, err = backfill.communicate(timeout=60)
        assert backfill.returncode == 0, err
        report = json.loads(out)
        assert report["inserted"] >= 3
    finally:
        release.write_text("1")
        if backfill.poll() is None:
            backfill.terminate()
            backfill.wait(timeout=10)

    c2 = db_conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c2.execute("SELECT 1 FROM marks WHERE id='2612.20001'").fetchone() is not None
        assert c2.execute("SELECT 1 FROM reviews WHERE id='2612.20001'").fetchone() is not None
        pending = c2.execute(
            "SELECT COUNT(*) FROM analysis_jobs WHERE status='PENDING' AND arxiv_id LIKE '2612.21%'"
        ).fetchone()[0]
        assert pending == 3
    finally:
        c2.close()

    node = shutil.which("node")
    assert node, "node is required for the marks renderer parity test"
    api_marks = marks["marks"]
    harness = tmp_path / "render.js"
    harness.write_text(
        """
const fs = require('fs');
const vm = require('vm');
const apiData = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const elements = {};
function el(id) {
  if (!elements[id]) elements[id] = {
    innerHTML: '', textContent: '', className: '', children: [],
    appendChild() {}, addEventListener() {}, setAttribute() {},
    querySelectorAll() { return []; }
  };
  return elements[id];
}
global.window = global;
global.document = {
  getElementById: el,
  createElement() { return { innerHTML: '', textContent: '', className: '', appendChild() {}, addEventListener() {} }; },
};
global.I18n = { t: (key, vars) => key + (vars && vars.score != null ? ' ' + vars.score : '') };
global.Router = { current: 'marked' };
global.alert = () => {};
global.fetch = async () => ({ ok: true, json: async () => apiData });
vm.runInThisContext(fs.readFileSync(process.argv[3], 'utf8'));
vm.runInThisContext(fs.readFileSync(process.argv[4], 'utf8'));
(async () => {
  await MarkedView.init();
  process.stdout.write(JSON.stringify({ html: el('markedList').innerHTML }));
})();
""",
        encoding="utf-8",
    )
    marks_json = tmp_path / "marks.json"
    marks_json.write_text(json.dumps({"marks": api_marks}), encoding="utf-8")
    out = subprocess.check_output(
        [
            node,
            str(harness),
            str(marks_json),
            str(REPO_ROOT / "js" / "marks.js"),
            str(REPO_ROOT / "js" / "marked-page.js"),
        ],
        cwd=str(REPO_ROOT),
        text=True,
    )
    html = json.loads(out)["html"]
    rendered = api_marks[0]
    assert rendered["id"] in html
    assert rendered["title"] in html
    assert rendered["url"] in html
    assert "cs.LG" in html
    assert "rel-high" in html
    assert "review.rec.accept" in html
    assert "8/10" in html


def test_shadow_resolves_implicit_published_version_from_backup_db(
    tmp_path: Path,
) -> None:
    import importlib.util

    from storage.jsonl import validate_and_parse_historical_line

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_version_resolution",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    record_obj = {
        "id": "2512.20001",
        "title": "Version Two",
        "summary": "Version two abstract",
        "authors": ["Author A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2512.20001",
        "pdf": "https://arxiv.org/pdf/2512.20001",
        "date": "2025-12-01",
        "AI": {
            "tldr": "v2",
            "motivation": "",
            "method": "",
            "result": "",
            "conclusion": "",
        },
        "relevance_score": 8,
        "topic": "ML",
    }
    jsonl_path = data_dir / "2025-12-01_AI_enhanced_English.jsonl"
    line = json.dumps(record_obj, ensure_ascii=False)
    jsonl_path.write_text(line + "\n", encoding="utf-8")
    parsed, _ = validate_and_parse_historical_line(
        line, jsonl_path, 1, file_date="2025-12-01"
    )

    source = sqlite3.connect(":memory:")
    try:
        source.execute("CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT)")
        source.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, content_hash TEXT)"
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?)",
            ("2512.20001", 0, "old-version-hash"),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?)",
            ("2512.20001", 2, parsed["content_hash"]),
        )
        source.commit()
        by_id, versions = module._backup_english_projection(source, data_dir)
    finally:
        source.close()

    assert ("2512.20001", 2) in versions
    assert ("2512.20001", 0) not in versions

    target = sqlite3.connect(":memory:")
    target.row_factory = sqlite3.Row
    try:
        target.execute(
            "CREATE TABLE papers (arxiv_id TEXT, categories_json TEXT, "
            "primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        target.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT)"
        )
        target.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, payload_json TEXT)"
        )
        target.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?)",
            (
                parsed["base_id"],
                parsed["cats_json"],
                parsed["primary_cat"],
                parsed["abs_url"],
                parsed["pdf_url"],
            ),
        )
        target.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?)",
            (
                parsed["base_id"],
                2,
                parsed["title"],
                parsed["summary"],
                parsed["authors_json"],
            ),
        )
        target.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?)",
            (
                parsed["base_id"],
                2,
                "current_profile",
                "UNCERTAIN",
                parsed["relevance"],
                parsed["payload_json"],
            ),
        )
        target.commit()
        assert (
            module._verify_backup_english_content(target, by_id, versions) == 1
        )
        target.execute(
            "UPDATE analysis_results SET decision = 'EXCLUDE' WHERE arxiv_id = ?",
            (parsed["base_id"],),
        )
        target.commit()
        with pytest.raises(
            module.ShadowVerificationError,
            match="published analysis content missing",
        ):
            module._verify_backup_english_content(target, by_id, versions)
        target.execute(
            "DELETE FROM analysis_results WHERE arxiv_id = ?",
            (parsed["base_id"],),
        )
        target.commit()
        with pytest.raises(
            module.ShadowVerificationError,
            match="published analysis content missing",
        ):
            module._verify_backup_english_content(target, by_id, versions)
    finally:
        target.close()


def test_shadow_resolves_published_version_when_duplicate_hashes(
    tmp_path: Path,
) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_published_version",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from storage.jsonl import validate_and_parse_historical_line

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    payload = {
        "id": "2512.20002",
        "title": "Duplicate Hash",
        "summary": "Same metadata on both versions",
        "authors": ["Author A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2512.20002",
        "pdf": "https://arxiv.org/pdf/2512.20002",
        "date": "2025-12-01",
        "AI": {
            "tldr": "v1",
            "motivation": "",
            "method": "",
            "result": "",
            "conclusion": "",
        },
        "relevance_score": 8,
        "topic": "ML",
    }
    line = json.dumps(payload, ensure_ascii=False)
    jsonl_path = data_dir / "2025-12-01_AI_enhanced_English.jsonl"
    jsonl_path.write_text(line + "\n", encoding="utf-8")
    parsed, _ = validate_and_parse_historical_line(
        line, jsonl_path, 1, file_date="2025-12-01"
    )

    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    try:
        source.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        source.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT, content_hash TEXT)"
        )
        source.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        source.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                parsed["base_id"],
                "2025-12-01",
                parsed["cats_json"],
                parsed["primary_cat"],
                parsed["abs_url"],
                parsed["pdf_url"],
            ),
        )
        for version in (1, 2):
            source.execute(
                "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
                (
                    parsed["base_id"],
                    version,
                    parsed["title"],
                    parsed["summary"],
                    parsed["authors_json"],
                    parsed["content_hash"],
                ),
            )
        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                parsed["base_id"],
                1,
                "legacy_import_v1",
                parsed["decision"],
                parsed["relevance"],
                parsed["payload_json"],
                1,
            ),
        )
        source.commit()

        by_id, versions = module._backup_english_projection(source, data_dir)
        assert (parsed["base_id"], 1) in versions
        assert (parsed["base_id"], 2) not in versions

        target = sqlite3.connect(":memory:")
        target.row_factory = sqlite3.Row
        try:
            target.execute(
                "CREATE TABLE papers (arxiv_id TEXT, categories_json TEXT, "
                "primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
            )
            target.execute(
                "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
                "title TEXT, summary TEXT, authors_json TEXT)"
            )
            target.execute(
                "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
                "analysis_profile TEXT, decision TEXT, relevance REAL, "
                "payload_json TEXT)"
            )
            target.execute(
                "INSERT INTO papers VALUES (?,?,?,?,?)",
                (
                    parsed["base_id"],
                    parsed["cats_json"],
                    parsed["primary_cat"],
                    parsed["abs_url"],
                    parsed["pdf_url"],
                ),
            )
            target.execute(
                "INSERT INTO paper_versions VALUES (?,?,?,?,?)",
                (
                    parsed["base_id"],
                    1,
                    parsed["title"],
                    parsed["summary"],
                    parsed["authors_json"],
                ),
            )
            target.execute(
                "INSERT INTO analysis_results VALUES (?,?,?,?,?,?)",
                (
                    parsed["base_id"],
                    1,
                    "legacy_import_v1",
                    parsed["decision"],
                    parsed["relevance"],
                    parsed["payload_json"],
                ),
            )
            target.commit()
            assert module._verify_backup_english_content(target, by_id, versions) == 1
        finally:
            target.close()

        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                parsed["base_id"],
                2,
                module.get_analysis_profile(),
                "INCLUDE",
                parsed["relevance"],
                parsed["payload_json"],
                2,
            ),
        )
        source.commit()
        _, versions_current = module._backup_english_projection(source, data_dir)
        assert (parsed["base_id"], 2) in versions_current
        assert (parsed["base_id"], 1) not in versions_current
    finally:
        source.close()


def test_shadow_rejects_changed_selected_analysis(
    tmp_path: Path,
) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_selected_analysis",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from storage.jsonl import validate_and_parse_historical_line

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    payload = {
        "id": "2512.20003",
        "title": "Selected Analysis",
        "summary": "Backup summary",
        "authors": ["Author A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2512.20003",
        "pdf": "https://arxiv.org/pdf/2512.20003",
        "date": "2025-12-01",
        "AI": {
            "tldr": "backup tldr",
            "motivation": "",
            "method": "",
            "result": "",
            "conclusion": "",
        },
        "relevance_score": 8,
        "topic": "ML",
    }
    line = json.dumps(payload, ensure_ascii=False)
    jsonl_path = data_dir / "2025-12-01_AI_enhanced_English.jsonl"
    jsonl_path.write_text(line + "\n", encoding="utf-8")
    parsed, _ = validate_and_parse_historical_line(
        line, jsonl_path, 1, file_date="2025-12-01"
    )

    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    try:
        source.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        source.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT, content_hash TEXT)"
        )
        source.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        source.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                parsed["base_id"],
                "2025-12-01",
                parsed["cats_json"],
                parsed["primary_cat"],
                parsed["abs_url"],
                parsed["pdf_url"],
            ),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
            (
                parsed["base_id"],
                1,
                parsed["title"],
                parsed["summary"],
                parsed["authors_json"],
                parsed["content_hash"],
            ),
        )
        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                parsed["base_id"],
                1,
                "legacy_import_v1",
                parsed["decision"],
                parsed["relevance"],
                parsed["payload_json"],
                1,
            ),
        )
        source.commit()
        by_id, versions = module._backup_english_projection(source, data_dir)
    finally:
        source.close()

    target = sqlite3.connect(":memory:")
    target.row_factory = sqlite3.Row
    try:
        target.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        target.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT)"
        )
        target.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        target.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                parsed["base_id"],
                "2025-12-01",
                parsed["cats_json"],
                parsed["primary_cat"],
                parsed["abs_url"],
                parsed["pdf_url"],
            ),
        )
        target.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?)",
            (
                parsed["base_id"],
                1,
                parsed["title"],
                parsed["summary"],
                parsed["authors_json"],
            ),
        )
        target.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                parsed["base_id"],
                1,
                "legacy_import_v1",
                parsed["decision"],
                parsed["relevance"],
                parsed["payload_json"],
                1,
            ),
        )
        target.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                parsed["base_id"],
                1,
                module.get_analysis_profile(),
                "INCLUDE",
                parsed["relevance"],
                parsed["payload_json"],
                2,
            ),
        )
        target.commit()
        assert module._verify_backup_english_content(
            target, by_id, versions
        ) == 1

        changed_payload = json.loads(parsed["payload_json"])
        changed_payload["AI"]["tldr"] = "changed tldr"
        target.execute(
            """UPDATE analysis_results SET payload_json = ?
               WHERE arxiv_id = ? AND version = 1 AND analysis_profile = ?""",
            (
                json.dumps(changed_payload, ensure_ascii=False),
                parsed["base_id"],
                module.get_analysis_profile(),
            ),
        )
        target.commit()
        with pytest.raises(
            module.ShadowVerificationError,
            match="published target analysis changed from backup",
        ):
            module._verify_backup_english_content(target, by_id, versions)
    finally:
        target.close()


def test_shadow_publication_eligibility_uses_winning_decision(
    tmp_path: Path,
) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_winner_decision",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from storage.jsonl import validate_and_parse_historical_line

    data_dir = tmp_path / "data"
    data_dir.mkdir()

    def _payload(record_id: str, title: str, summary: str, tldr: str) -> dict:
        return {
            "id": record_id,
            "title": title,
            "summary": summary,
            "authors": ["Author A"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "abs": "https://arxiv.org/abs/2512.20004",
            "pdf": "https://arxiv.org/pdf/2512.20004",
            "date": "2025-12-01",
            "AI": {
                "tldr": tldr,
                "motivation": "",
                "method": "",
                "result": "",
                "conclusion": "",
            },
            "relevance_score": 8,
            "topic": "ML",
        }

    v1_line = json.dumps(_payload("2512.20004", "v1", "v1 summary", "v1"))
    v2_payload = _payload("2512.20004v2", "v2", "v2 summary", "v2")
    v2_payload["decision"] = "EXCLUDE"
    v2_line = json.dumps(v2_payload)
    jsonl_path = data_dir / "2025-12-01_AI_enhanced_English.jsonl"
    jsonl_path.write_text(v1_line + "\n" + v2_line + "\n", encoding="utf-8")
    v1_record, _ = validate_and_parse_historical_line(
        v1_line, jsonl_path, 1, file_date="2025-12-01"
    )
    v2_record, _ = validate_and_parse_historical_line(
        v2_line, jsonl_path, 2, file_date="2025-12-01"
    )

    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    try:
        source.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        source.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT, content_hash TEXT)"
        )
        source.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        source.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                "2025-12-01",
                v1_record["cats_json"],
                v1_record["primary_cat"],
                v1_record["abs_url"],
                v1_record["pdf_url"],
            ),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                1,
                v1_record["title"],
                v1_record["summary"],
                v1_record["authors_json"],
                v1_record["content_hash"],
            ),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                2,
                v2_record["title"],
                v2_record["summary"],
                v2_record["authors_json"],
                v2_record["content_hash"],
            ),
        )
        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                1,
                "legacy_import_v1",
                "INCLUDE",
                v1_record["relevance"],
                v1_record["payload_json"],
                1,
            ),
        )
        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                2,
                module.get_analysis_profile(),
                "EXCLUDE",
                v2_record["relevance"],
                v2_record["payload_json"],
                2,
            ),
        )
        source.commit()
        by_id, _ = module._backup_english_projection(source, data_dir)
    finally:
        source.close()

    assert by_id[v1_record["base_id"]]["publication_decision"] == "EXCLUDE"

    target = sqlite3.connect(":memory:")
    try:
        target.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        target.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT)"
        )
        target.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        target.commit()
        target_data = tmp_path / "target_data"
        target_data.mkdir()
        target_assets = tmp_path / "target_assets"
        target_assets.mkdir()
        (target_assets / "file-list.txt").write_text("", encoding="utf-8")
        module._verify_public_projection(
            target,
            data_dir=target_data,
            assets_dir=target_assets,
            backup_english=by_id,
        )

        published = sqlite3.connect(":memory:")
        published.row_factory = sqlite3.Row
        try:
            published.execute(
                "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
                "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
            )
            published.execute(
                "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
                "title TEXT, summary TEXT, authors_json TEXT)"
            )
            published.execute(
                "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
                "analysis_profile TEXT, decision TEXT, relevance REAL, "
                "payload_json TEXT, updated_at INTEGER)"
            )
            published.execute(
                "INSERT INTO papers VALUES (?,?,?,?,?,?)",
                (
                    v1_record["base_id"],
                    "2025-12-01",
                    v1_record["cats_json"],
                    v1_record["primary_cat"],
                    v1_record["abs_url"],
                    v1_record["pdf_url"],
                ),
            )
            published.execute(
                "INSERT INTO paper_versions VALUES (?,?,?,?,?)",
                (
                    v1_record["base_id"],
                    1,
                    v1_record["title"],
                    v1_record["summary"],
                    v1_record["authors_json"],
                ),
            )
            published.execute(
                "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
                (
                    v1_record["base_id"],
                    1,
                    "legacy_import_v1",
                    "INCLUDE",
                    v1_record["relevance"],
                    v1_record["payload_json"],
                    1,
                ),
            )
            published.commit()
            with pytest.raises(
                module.ShadowVerificationError,
                match="backup excluded papers present",
            ):
                module._verify_public_projection(
                    published,
                    data_dir=target_data,
                    assets_dir=target_assets,
                    backup_english=by_id,
                )
        finally:
            published.close()
    finally:
        target.close()


def test_shadow_publication_eligibility_falls_back_to_highest_version(
    tmp_path: Path,
) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_legacy_winner",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from storage.jsonl import validate_and_parse_historical_line

    data_dir = tmp_path / "data"
    data_dir.mkdir()

    def _payload(record_id: str, title: str, decision: str | None = None) -> dict:
        payload = {
            "id": record_id,
            "title": title,
            "summary": f"{title} summary",
            "authors": ["Author A"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "abs": "https://arxiv.org/abs/2512.20005",
            "pdf": "https://arxiv.org/pdf/2512.20005",
            "date": "2025-12-01",
            "AI": {
                "tldr": title,
                "motivation": "",
                "method": "",
                "result": "",
                "conclusion": "",
            },
            "relevance_score": 8,
            "topic": "ML",
        }
        if decision is not None:
            payload["decision"] = decision
        return payload

    v1_line = json.dumps(_payload("2512.20005", "v1", "INCLUDE"))
    v2_line = json.dumps(_payload("2512.20005v2", "v2", "EXCLUDE"))
    jsonl_path = data_dir / "2025-12-01_AI_enhanced_English.jsonl"
    jsonl_path.write_text(v1_line + "\n" + v2_line + "\n", encoding="utf-8")
    v1_record, _ = validate_and_parse_historical_line(
        v1_line, jsonl_path, 1, file_date="2025-12-01"
    )
    v2_record, _ = validate_and_parse_historical_line(
        v2_line, jsonl_path, 2, file_date="2025-12-01"
    )

    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    try:
        source.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        source.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT, content_hash TEXT)"
        )
        source.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                "2025-12-01",
                v1_record["cats_json"],
                v1_record["primary_cat"],
                v1_record["abs_url"],
                v1_record["pdf_url"],
            ),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                1,
                v1_record["title"],
                v1_record["summary"],
                v1_record["authors_json"],
                v1_record["content_hash"],
            ),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
            (
                v1_record["base_id"],
                2,
                v2_record["title"],
                v2_record["summary"],
                v2_record["authors_json"],
                v2_record["content_hash"],
            ),
        )
        source.commit()
        by_id, _ = module._backup_english_projection(source, data_dir)
    finally:
        source.close()

    assert by_id[v1_record["base_id"]]["publication_decision"] == "EXCLUDE"

    target = sqlite3.connect(":memory:")
    try:
        target.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        target.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT)"
        )
        target.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        target.commit()
        target_data = tmp_path / "target_data"
        target_data.mkdir()
        target_assets = tmp_path / "target_assets"
        target_assets.mkdir()
        (target_assets / "file-list.txt").write_text("", encoding="utf-8")
        module._verify_public_projection(
            target,
            data_dir=target_data,
            assets_dir=target_assets,
            backup_english=by_id,
        )
    finally:
        target.close()


def test_shadow_uses_backup_selected_analysis_when_publication_behind_sqlite(
    tmp_path: Path,
) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_backup_selected",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from storage.jsonl import validate_and_parse_historical_line

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    base_payload = {
        "id": "2512.20006",
        "title": "Behind SQLite",
        "summary": "Backup summary",
        "authors": ["Author A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2512.20006",
        "pdf": "https://arxiv.org/pdf/2512.20006",
        "date": "2025-12-01",
        "AI": {
            "tldr": "old tldr",
            "motivation": "",
            "method": "",
            "result": "",
            "conclusion": "",
        },
        "relevance_score": 8,
        "topic": "ML",
    }
    old_line = json.dumps(base_payload, ensure_ascii=False)
    jsonl_path = data_dir / "2025-12-01_AI_enhanced_English.jsonl"
    jsonl_path.write_text(old_line + "\n", encoding="utf-8")
    old_record, _ = validate_and_parse_historical_line(
        old_line, jsonl_path, 1, file_date="2025-12-01"
    )
    new_payload = json.loads(old_record["payload_json"])
    new_payload["AI"]["tldr"] = "new tldr"
    new_payload_json = json.dumps(new_payload, ensure_ascii=False)

    def _source_schema(c: sqlite3.Connection) -> None:
        c.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        c.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT, content_hash TEXT)"
        )
        c.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )

    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    try:
        _source_schema(source)
        source.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                old_record["base_id"],
                "2025-12-01",
                '["cs.AI"]',
                "cs.AI",
                old_record["abs_url"],
                old_record["pdf_url"],
            ),
        )
        source.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?,?)",
            (
                old_record["base_id"],
                1,
                old_record["title"],
                old_record["summary"],
                old_record["authors_json"],
                old_record["content_hash"],
            ),
        )
        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                old_record["base_id"],
                1,
                "legacy_import_v1",
                "INCLUDE",
                old_record["relevance"],
                old_record["payload_json"],
                1,
            ),
        )
        source.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                old_record["base_id"],
                1,
                module.get_analysis_profile(),
                "INCLUDE",
                old_record["relevance"],
                new_payload_json,
                2,
            ),
        )
        source.commit()
        by_id, versions = module._backup_english_projection(source, data_dir)
    finally:
        source.close()

    assert by_id[old_record["base_id"]]["selected_publication"] is not None

    target = sqlite3.connect(":memory:")
    target.row_factory = sqlite3.Row
    try:
        target.execute(
            "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
            "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)"
        )
        target.execute(
            "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
            "title TEXT, summary TEXT, authors_json TEXT)"
        )
        target.execute(
            "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
            "analysis_profile TEXT, decision TEXT, relevance REAL, "
            "payload_json TEXT, updated_at INTEGER)"
        )
        target.execute(
            "INSERT INTO papers VALUES (?,?,?,?,?,?)",
            (
                old_record["base_id"],
                "2025-12-01",
                '["cs.AI"]',
                "cs.AI",
                old_record["abs_url"],
                old_record["pdf_url"],
            ),
        )
        target.execute(
            "INSERT INTO paper_versions VALUES (?,?,?,?,?)",
            (
                old_record["base_id"],
                1,
                old_record["title"],
                old_record["summary"],
                old_record["authors_json"],
            ),
        )
        target.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                old_record["base_id"],
                1,
                "legacy_import_v1",
                "INCLUDE",
                old_record["relevance"],
                old_record["payload_json"],
                1,
            ),
        )
        target.execute(
            "INSERT INTO analysis_results VALUES (?,?,?,?,?,?,?)",
            (
                old_record["base_id"],
                1,
                module.get_analysis_profile(),
                "INCLUDE",
                old_record["relevance"],
                new_payload_json,
                2,
            ),
        )
        target.commit()
        assert module._verify_backup_english_content(target, by_id, versions) == 1
    finally:
        target.close()


def test_shadow_sqlite_content_rejects_changed_unpublished_title() -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_sqlite_content",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    schema = (
        "CREATE TABLE papers (arxiv_id TEXT, paper_date TEXT, "
        "categories_json TEXT, primary_category TEXT, abs_url TEXT, pdf_url TEXT)",
        "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER, "
        "title TEXT, summary TEXT, authors_json TEXT)",
    )
    source = sqlite3.connect(":memory:")
    source.row_factory = sqlite3.Row
    target = sqlite3.connect(":memory:")
    target.row_factory = sqlite3.Row
    try:
        for c in (source, target):
            for statement in schema:
                c.execute(statement)
            c.execute(
                "INSERT INTO papers VALUES (?,?,?,?,?,?)",
                (
                    "2512.20007",
                    "2025-12-01",
                    '["cs.LG"]',
                    "cs.LG",
                    "https://arxiv.org/abs/2512.20007",
                    "https://arxiv.org/pdf/2512.20007",
                ),
            )
            c.execute(
                "INSERT INTO paper_versions VALUES (?,?,?,?,?)",
                (
                    "2512.20007",
                    1,
                    "Awaiting Publish",
                    "First summary",
                    '["Author A"]',
                ),
            )
            c.commit()
        assert module._verify_backup_sqlite_content(source, target) == 2
        target.execute(
            "UPDATE paper_versions SET title = 'Changed' WHERE arxiv_id = ?",
            ("2512.20007",),
        )
        target.commit()
        with pytest.raises(
            module.ShadowVerificationError, match="backup paper title changed"
        ):
            module._verify_backup_sqlite_content(source, target)
    finally:
        source.close()
        target.close()


def test_shadow_inventory_rejects_removed_unpublished_paper_and_job(
    tmp_path: Path,
) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "shadow_verify_inventory",
        REPO_ROOT / "scripts" / "verify_shadow_migration.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    source = sqlite3.connect(":memory:")
    target = sqlite3.connect(":memory:")
    try:
        for conn in (source, target):
            conn.execute("CREATE TABLE papers (arxiv_id TEXT)")
            conn.execute(
                "CREATE TABLE paper_versions (arxiv_id TEXT, version INTEGER)"
            )
            conn.execute(
                "CREATE TABLE analysis_jobs (arxiv_id TEXT, version INTEGER, "
                "analysis_profile TEXT)"
            )
            conn.execute(
                "CREATE TABLE analysis_results (arxiv_id TEXT, version INTEGER, "
                "analysis_profile TEXT, decision TEXT)"
            )
        source.execute("INSERT INTO papers VALUES ('2512.30001')")
        source.execute(
            "INSERT INTO paper_versions VALUES ('2512.30001', 1)"
        )
        source.execute(
            "INSERT INTO analysis_jobs VALUES ('2512.30001', 1, 'profile')"
        )
        source.execute(
            "INSERT INTO analysis_results VALUES ('2512.30001', 1, 'profile', 'EXCLUDE')"
        )
        source.commit()
        with pytest.raises(
            module.ShadowVerificationError, match="missing source key"
        ):
            module._verify_sqlite_inventory(source, target)
        target.execute("INSERT INTO papers VALUES ('2512.30001')")
        target.execute(
            "INSERT INTO paper_versions VALUES ('2512.30001', 1)"
        )
        target.execute(
            "INSERT INTO analysis_jobs VALUES ('2512.30001', 1, 'profile')"
        )
        target.commit()
        with pytest.raises(
            module.ShadowVerificationError, match="analysis_results"
        ):
            module._verify_sqlite_inventory(source, target)
    finally:
        source.close()
        target.close()


def test_runbook_legacy_shadow_migration_preserves_baseline_state(
    tmp_path: Path,
) -> None:
    baseline_commit = "022dc344c8b4acc8e3e383ef82611451a14ef817"
    baseline_repo = tmp_path / "baseline_repo"
    baseline_repo.mkdir()
    archive = subprocess.check_output(["git", "archive", baseline_commit], cwd=str(REPO_ROOT))
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as tf:
        tf.extractall(baseline_repo, filter="data")

    src_store = tmp_path / "src_var"
    src_data = tmp_path / "src_data"
    src_assets = tmp_path / "src_assets"
    src_store.mkdir()
    src_data.mkdir()
    src_assets.mkdir()
    seed = """
import os, sqlite3, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from deploy.api import store
store.mark_put("alice", "2512.10001v2", {
    "title": "Legacy Keep", "url": "https://arxiv.org/abs/2512.10001v2",
    "date": "2025-12-01", "categories": ["cs.LG"], "relevance_score": 8, "topic": "ML",
})
store.mark_put("alice", "2512.10001", {
    "title": "Duplicate Mark Should Lose", "url": "https://arxiv.org/abs/2512.10001",
    "date": "2025-12-01", "categories": ["cs.LG"], "relevance_score": 5, "topic": "ML",
})
store.review_put("alice", "2512.10001v2", "quick", "en", {
    "venue": "ICML", "model": "codex", "title": "Legacy Keep", "elapsed": 3.0,
    "sections": {"summary": "Legacy review", "rating": 7, "recommend": "接收", "confidence": 4},
})
store.review_put("alice", "2512.10001", "quick", "en", {
    "venue": "ICML", "model": "codex", "title": "Legacy Keep", "elapsed": 4.0,
    "sections": {"summary": "Newer duplicate review", "rating": 8, "recommend": "accept", "confidence": 5},
})
c = sqlite3.connect(Path(os.environ["ARXIV_STORE_DIR"]) / "store.sqlite3")
c.execute("UPDATE marks SET marked_at=1000 WHERE user='alice' AND id='2512.10001v2'")
c.execute("UPDATE marks SET marked_at=2000 WHERE user='alice' AND id='2512.10001'")
c.execute("UPDATE reviews SET created_at=1000 WHERE user='alice' AND id='2512.10001v2'")
c.execute("UPDATE reviews SET created_at=2000 WHERE user='alice' AND id='2512.10001'")
c.commit()
c.close()
"""
    env_seed = os.environ.copy()
    env_seed["ARXIV_STORE_DIR"] = str(src_store)
    subprocess.run(
        [sys.executable, "-c", seed, str(baseline_repo)],
        env=env_seed,
        check=True,
    )
    jsonl = src_data / "2025-12-01_AI_enhanced_English.jsonl"
    jsonl.write_text(
        json.dumps(
            {
                "id": "2512.10001",
                "title": "Legacy Keep",
                "abs": "https://arxiv.org/abs/2512.10001",
                "pdf": "https://arxiv.org/pdf/2512.10001",
                "date": "2025-12-01",
                "categories": ["cs.LG"],
                "AI": {"tldr": "Legacy tldr", "motivation": "", "method": "", "result": "", "conclusion": ""},
                "relevance_score": 8,
                "topic": "ML",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    chinese = src_data / "2025-12-01_AI_enhanced_Chinese.jsonl"
    chinese.write_text('{"id": "2512.10001", "title": "Legacy Keep"}\n', encoding="utf-8")
    (src_assets / "file-list.txt").write_text(
        "data/" + jsonl.name + "\n" + "data/" + chinese.name + "\n",
        encoding="utf-8",
    )

    backup = tmp_path / "backup"
    (backup / "data").mkdir(parents=True)
    (backup / "assets").mkdir()
    subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sqlite3, sys; from pathlib import Path; "
                "s=sqlite3.connect(Path(sys.argv[1]).as_uri()+'?mode=ro', uri=True); "
                "d=sqlite3.connect(sys.argv[2]); "
                "d.__enter__(); s.backup(d); d.commit(); s.close(); d.close()"
            ),
            str(src_store / "store.sqlite3"),
            str(backup / "store.sqlite3"),
        ],
        check=True,
    )
    (backup / "store.sqlite3").chmod(0o600)
    shutil.copy2(jsonl, backup / "data" / jsonl.name)
    shutil.copy2(chinese, backup / "data" / chinese.name)
    shutil.copy2(src_assets / "file-list.txt", backup / "assets" / "file-list.txt")

    stage = tmp_path / "stage"
    (stage / "var").mkdir(parents=True)
    (stage / "var").chmod(0o700)
    (stage / "data").mkdir()
    (stage / "assets").mkdir()
    shutil.copy2(backup / "store.sqlite3", stage / "var" / "store.sqlite3")
    (stage / "var" / "store.sqlite3").chmod(0o600)
    shutil.copy2(backup / "data" / jsonl.name, stage / "data" / jsonl.name)
    shutil.copy2(backup / "data" / chinese.name, stage / "data" / chinese.name)
    shutil.copy2(backup / "assets" / "file-list.txt", stage / "assets" / "file-list.txt")

    cli, codex_home = _make_codex_fixture(tmp_path)
    env_file = _write_env(
        tmp_path / "shadow_env",
        stage / "var",
        cli,
        codex_home,
        extra={"DATA_DIR": str(stage / "data"), "ASSETS_DIR": str(stage / "assets")},
    )
    env_stage = os.environ.copy()
    env_stage["ENV_FILE"] = str(env_file)
    check_env = ["bash", str(REPO_ROOT / "scripts" / "check-env.sh")]

    migrate = subprocess.run(
        [
            *check_env,
            sys.executable,
            "-m",
            "storage.migrate",
            "--store-dir",
            str(stage / "var"),
        ],
        cwd=str(REPO_ROOT),
        env=env_stage,
        capture_output=True,
        text=True,
    )
    assert migrate.returncode == 0, migrate.stderr
    for dry in (True, False):
        cmd = [
            *check_env,
            sys.executable,
            str(REPO_ROOT / "scripts" / "migrate_jsonl_to_db.py"),
        ]
        if dry:
            cmd.append("--dry-run")
        result = subprocess.run(
            cmd,
            cwd=str(REPO_ROOT),
            env=env_stage,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
    publish = subprocess.run(
        [*check_env, sys.executable, "-m", "publisher.publisher", "--rebuild-all"],
        cwd=str(REPO_ROOT),
        env=env_stage,
        capture_output=True,
        text=True,
    )
    assert publish.returncode == 0, publish.stderr

    def run_verifier(
        target_db: Path,
        data_dir: Path | None = None,
        assets_dir: Path | None = None,
        *,
        source_db: Path | None = None,
        source_data_dir: Path | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                *check_env,
                sys.executable,
                str(REPO_ROOT / "scripts" / "verify_shadow_migration.py"),
                "--source-db",
                str(source_db if source_db is not None else backup / "store.sqlite3"),
                "--target-db",
                str(target_db),
                "--data-dir",
                str(data_dir if data_dir is not None else stage / "data"),
                "--assets-dir",
                str(assets_dir if assets_dir is not None else stage / "assets"),
                "--source-data-dir",
                str(
                    source_data_dir
                    if source_data_dir is not None
                    else backup / "data"
                ),
                "--source-assets-dir",
                str(backup / "assets"),
            ],
            cwd=str(REPO_ROOT),
            env=env_stage,
            capture_output=True,
            text=True,
        )

    verify = run_verifier(stage / "var" / "store.sqlite3")
    assert verify.returncode == 0, verify.stderr
    report = json.loads(verify.stdout)
    assert report["marks_merged"] == 1
    assert report["reviews_merged"] == 1

    relative = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "verify_shadow_migration.py"),
            "--source-db",
            "backup/store.sqlite3",
            "--target-db",
            "stage/var/store.sqlite3",
            "--data-dir",
            "stage/data",
            "--assets-dir",
            "stage/assets",
            "--source-data-dir",
            "backup/data",
            "--source-assets-dir",
            "backup/assets",
        ],
        cwd=str(tmp_path),
        env=env_stage,
        capture_output=True,
        text=True,
    )
    assert relative.returncode == 0, relative.stderr

    from storage.jsonl import validate_and_parse_historical_line

    multi_backup_data = tmp_path / "multi_backup_data"
    shutil.copytree(backup / "data", multi_backup_data)
    v2_payload = {
        "id": "2512.10001v2",
        "title": "Legacy Keep v2",
        "summary": "Abstract v2",
        "authors": ["Author A"],
        "categories": ["cs.AI"],
        "primary_category": "cs.AI",
        "abs": "https://arxiv.org/abs/2512.10001",
        "pdf": "https://arxiv.org/pdf/2512.10001",
        "date": "2025-12-01",
        "AI": {
            "tldr": "Legacy v2 tldr",
            "motivation": "",
            "method": "",
            "result": "",
            "conclusion": "",
        },
        "relevance_score": 9,
        "topic": "ML v2",
    }
    v2_line = json.dumps(v2_payload, ensure_ascii=False)
    with (multi_backup_data / jsonl.name).open("a", encoding="utf-8") as fh:
        fh.write(v2_line + "\n")
    v2_record, _ = validate_and_parse_historical_line(
        v2_line,
        multi_backup_data / jsonl.name,
        2,
        file_date="2025-12-01",
    )

    exclude_payload = {
        "id": "2512.10002",
        "title": "Excluded Paper",
        "summary": "Excluded abstract",
        "authors": ["Author B"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2512.10002",
        "pdf": "https://arxiv.org/pdf/2512.10002",
        "date": "2025-12-01",
        "AI": {
            "tldr": "Excluded tldr",
            "motivation": "",
            "method": "",
            "result": "",
            "conclusion": "",
        },
        "relevance_score": 1,
        "topic": "ML",
        "decision": "EXCLUDE",
    }
    exclude_line = json.dumps(exclude_payload, ensure_ascii=False)
    with (multi_backup_data / jsonl.name).open("a", encoding="utf-8") as fh:
        fh.write(exclude_line + "\n")
    exclude_record, _ = validate_and_parse_historical_line(
        exclude_line,
        multi_backup_data / jsonl.name,
        3,
        file_date="2025-12-01",
    )

    multi_db = tmp_path / "multi.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", multi_db)
    mc = sqlite3.connect(multi_db)
    mc.execute(
        """INSERT INTO paper_versions (
               arxiv_id, version, title, summary, authors_json, content_hash,
               content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
           )
           SELECT arxiv_id, 2, ?, ?, ?, ?, content_source,
                  arxiv_published_at, arxiv_updated_at, first_seen_at
           FROM paper_versions WHERE arxiv_id = '2512.10001' AND version = 0""",
        (
            v2_record["title"],
            v2_record["summary"],
            v2_record["authors_json"],
            "hash_v2",
        ),
    )
    mc.execute(
        """INSERT INTO analysis_results (
               arxiv_id, version, analysis_profile, input_hash, prompt_version,
               decision, relevance, payload_json, created_at, updated_at
           )
           SELECT arxiv_id, 2, analysis_profile, ?, prompt_version,
                  ?, ?, ?, created_at, updated_at
           FROM analysis_results
           WHERE arxiv_id = '2512.10001' AND version = 0""",
        (
            "in_v2",
            v2_record["decision"],
            v2_record["relevance"],
            v2_record["payload_json"],
        ),
    )
    mc.execute(
        "UPDATE papers SET latest_version = 2 WHERE arxiv_id = '2512.10001'"
    )
    mc.execute(
        """INSERT INTO papers (
               arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
               first_seen_at, latest_version_first_seen_at, latest_version,
               categories_json, primary_category, abs_url, pdf_url,
               created_at, updated_at
           ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            exclude_record["base_id"],
            "2025-12-01",
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
            0,
            exclude_record["cats_json"],
            exclude_record["primary_cat"],
            exclude_record["abs_url"],
            exclude_record["pdf_url"],
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
        ),
    )
    mc.execute(
        """INSERT INTO paper_versions (
               arxiv_id, version, title, summary, authors_json, content_hash,
               content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
           ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            exclude_record["base_id"],
            0,
            exclude_record["title"],
            exclude_record["summary"],
            exclude_record["authors_json"],
            exclude_record["content_hash"],
            "legacy_inferred",
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
        ),
    )
    mc.execute(
        """INSERT INTO analysis_results (
               arxiv_id, version, analysis_profile, input_hash, prompt_version,
               decision, relevance, payload_json, created_at, updated_at
           ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            exclude_record["base_id"],
            0,
            "legacy_import_v1",
            "in_exclude",
            "v1",
            exclude_record["decision"],
            exclude_record["relevance"],
            exclude_record["payload_json"],
            exclude_record["ts_ms"],
            exclude_record["ts_ms"],
        ),
    )
    mc.commit()
    mc.close()

    multi_data = tmp_path / "multi_data"
    shutil.copytree(stage / "data", multi_data)
    multi_assets = tmp_path / "multi_assets"
    shutil.copytree(stage / "assets", multi_assets)
    multi_publish = subprocess.run(
        [
            *check_env,
            sys.executable,
            "-m",
            "publisher.publisher",
            "--rebuild-all",
            "--db-path",
            str(multi_db),
            "--data-dir",
            str(multi_data),
            "--assets-dir",
            str(multi_assets),
        ],
        cwd=str(REPO_ROOT),
        env=env_stage,
        capture_output=True,
        text=True,
    )
    assert multi_publish.returncode == 0, multi_publish.stderr
    multi_verify = run_verifier(
        multi_db,
        multi_data,
        multi_assets,
        source_data_dir=multi_backup_data,
    )
    assert multi_verify.returncode == 0, multi_verify.stderr

    pointer_db = tmp_path / "pointer.sqlite3"
    shutil.copy2(multi_db, pointer_db)
    pc = sqlite3.connect(pointer_db)
    pc.execute(
        "UPDATE papers SET latest_version = 1 WHERE arxiv_id = '2512.10001'"
    )
    pc.commit()
    pc.close()
    pointer = run_verifier(
        pointer_db,
        multi_data,
        multi_assets,
        source_data_dir=multi_backup_data,
    )
    assert pointer.returncode != 0
    assert "latest-version pointer mismatch" in pointer.stderr

    missing_v2_db = tmp_path / "missing_v2.sqlite3"
    shutil.copy2(multi_db, missing_v2_db)
    mc2 = sqlite3.connect(missing_v2_db)
    mc2.execute(
        "DELETE FROM analysis_results WHERE arxiv_id = '2512.10001' AND version = 2"
    )
    mc2.execute(
        "DELETE FROM paper_versions WHERE arxiv_id = '2512.10001' AND version = 2"
    )
    mc2.commit()
    mc2.close()
    missing_v2_data = tmp_path / "missing_v2_data"
    shutil.copytree(multi_data, missing_v2_data)
    missing_v2_assets = tmp_path / "missing_v2_assets"
    shutil.copytree(multi_assets, missing_v2_assets)
    missing_publish = subprocess.run(
        [
            *check_env,
            sys.executable,
            "-m",
            "publisher.publisher",
            "--rebuild-all",
            "--db-path",
            str(missing_v2_db),
            "--data-dir",
            str(missing_v2_data),
            "--assets-dir",
            str(missing_v2_assets),
        ],
        cwd=str(REPO_ROOT),
        env=env_stage,
        capture_output=True,
        text=True,
    )
    assert missing_publish.returncode == 0, missing_publish.stderr
    missing_v2 = run_verifier(
        missing_v2_db,
        missing_v2_data,
        missing_v2_assets,
        source_data_dir=multi_backup_data,
    )
    assert missing_v2.returncode != 0
    assert "backup English paper version missing" in missing_v2.stderr

    dropped_db = tmp_path / "dropped.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", dropped_db)
    dc = sqlite3.connect(dropped_db)
    dc.execute("DELETE FROM analysis_results WHERE arxiv_id='2512.10001'")
    dc.execute("DELETE FROM paper_versions WHERE arxiv_id='2512.10001'")
    dc.execute("DELETE FROM papers WHERE arxiv_id='2512.10001'")
    dc.commit()
    dc.close()
    dropped_data = tmp_path / "dropped_data"
    shutil.copytree(stage / "data", dropped_data)
    (dropped_data / jsonl.name).unlink()
    dropped_assets = tmp_path / "dropped_assets"
    shutil.copytree(stage / "assets", dropped_assets)
    (dropped_assets / "file-list.txt").write_text(
        chinese.name + "\n", encoding="utf-8"
    )
    dropped = run_verifier(dropped_db, dropped_data, dropped_assets)
    assert dropped.returncode != 0
    assert "backup English paper IDs missing" in dropped.stderr

    c = sqlite3.connect(stage / "var" / "store.sqlite3")
    marks = {(r[0], r[1]) for r in c.execute("SELECT user, id FROM marks")}
    reviews = {(r[0], r[1], r[2], r[3]) for r in c.execute("SELECT user, id, mode, lang FROM reviews")}
    mark_title = c.execute("SELECT title FROM marks WHERE id='2512.10001'").fetchone()[0]
    review_row = c.execute(
        "SELECT recommend, sections FROM reviews WHERE id='2512.10001'"
    ).fetchone()
    c.close()
    assert ("alice", "2512.10001") in marks
    assert ("alice", "2512.10001", "quick", "en") in reviews
    assert mark_title == "Legacy Keep"
    assert review_row[0] == "accept"
    assert json.loads(review_row[1])["summary"] == "Newer duplicate review"
    assert (stage / "data" / jsonl.name).is_file()
    assert (stage / "data" / chinese.name).is_file()
    manifest = (stage / "assets" / "file-list.txt").read_text(encoding="utf-8").splitlines()
    assert jsonl.name in manifest and chinese.name in manifest
    assert "2512.10001" in (stage / "data" / jsonl.name).read_text(encoding="utf-8")

    tampered_db = tmp_path / "tampered.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", tampered_db)
    tc = sqlite3.connect(tampered_db)
    tc.execute(
        "INSERT INTO marks (user, id, marked_at) VALUES ('bob', '2512.99999', 1)"
    )
    tc.commit()
    tc.close()
    tampered = run_verifier(tampered_db)
    assert tampered.returncode != 0
    assert "unexpected key" in tampered.stderr

    legacy_db = tmp_path / "legacy_review.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", legacy_db)
    tc = sqlite3.connect(legacy_db)
    tc.execute("UPDATE reviews SET recommend='接收' WHERE id='2512.10001'")
    tc.commit()
    tc.close()
    legacy = run_verifier(legacy_db)
    assert legacy.returncode != 0
    assert "payload mismatch" in legacy.stderr

    empty_lang_db = tmp_path / "empty_lang.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", empty_lang_db)
    tc = sqlite3.connect(empty_lang_db)
    tc.execute("UPDATE reviews SET lang='' WHERE id='2512.10001'")
    tc.commit()
    tc.close()
    empty_lang = run_verifier(empty_lang_db)
    assert empty_lang.returncode != 0
    assert "missing key" in empty_lang.stderr or "unexpected key" in empty_lang.stderr

    tampered_data = tmp_path / "tampered_data"
    shutil.copytree(stage / "data", tampered_data)
    (tampered_data / chinese.name).write_text(
        '{"id": "2512.10001", "title": "Tampered"}\n', encoding="utf-8"
    )
    changed_preserved = run_verifier(stage / "var" / "store.sqlite3", tampered_data)
    assert changed_preserved.returncode != 0
    assert "preserved file content changed" in changed_preserved.stderr

    extra_manifest = tmp_path / "extra_manifest"
    shutil.copytree(stage / "assets", extra_manifest)
    extra_name = "2025-12-01_AI_enhanced_Chinese_extra.jsonl"
    with (extra_manifest / "file-list.txt").open("a", encoding="utf-8") as fh:
        fh.write(extra_name + "\n")
    (tampered_data / extra_name).write_text("{}\n", encoding="utf-8")
    extra_preserved = run_verifier(
        stage / "var" / "store.sqlite3", tampered_data, extra_manifest
    )
    assert extra_preserved.returncode != 0
    assert "gained unpreserved entries" in extra_preserved.stderr

    stripped_data = tmp_path / "stripped_data"
    shutil.copytree(stage / "data", stripped_data)
    (stripped_data / jsonl.name).write_text(
        json.dumps({"id": "2512.10001"}) + "\n", encoding="utf-8"
    )
    stripped = run_verifier(stage / "var" / "store.sqlite3", stripped_data)
    assert stripped.returncode != 0
    assert "JSONL record mismatch" in stripped.stderr

    unicode_data = tmp_path / "unicode_data"
    shutil.copytree(stage / "data", unicode_data)
    unicode_backup_data = tmp_path / "unicode_backup_data"
    shutil.copytree(backup / "data", unicode_backup_data)
    unicode_source_db = tmp_path / "unicode_source.sqlite3"
    shutil.copy2(backup / "store.sqlite3", unicode_source_db)
    unicode_db = tmp_path / "unicode.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", unicode_db)
    unicode_title = "Legacy\u2028Keep"
    uc = sqlite3.connect(unicode_db)
    uc.execute(
        "UPDATE paper_versions SET title=? WHERE arxiv_id='2512.10001'",
        (unicode_title,),
    )
    uc.commit()
    uc.close()
    for data_root in (unicode_data, unicode_backup_data):
        records = [
            json.loads(line)
            for line in (data_root / jsonl.name).read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        records[0]["title"] = unicode_title
        (data_root / jsonl.name).write_text(
            "".join(
                json.dumps(record, ensure_ascii=False) + "\n" for record in records
            ),
            encoding="utf-8",
        )
    unicode_ok = run_verifier(
        unicode_db,
        unicode_data,
        source_db=unicode_source_db,
        source_data_dir=unicode_backup_data,
    )
    assert unicode_ok.returncode == 0, unicode_ok.stderr

    blanked_db = tmp_path / "blanked.sqlite3"
    shutil.copy2(stage / "var" / "store.sqlite3", blanked_db)
    bc = sqlite3.connect(blanked_db)
    bc.execute(
        "UPDATE paper_versions SET title='', summary='' WHERE arxiv_id='2512.10001'"
    )
    bc.commit()
    bc.close()
    blanked_data = tmp_path / "blanked_data"
    shutil.copytree(stage / "data", blanked_data)
    blanked_records = [
        json.loads(line)
        for line in (blanked_data / jsonl.name).read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    blanked_records[0]["title"] = ""
    blanked_records[0]["summary"] = ""
    (blanked_data / jsonl.name).write_text(
        "".join(
            json.dumps(record, ensure_ascii=False) + "\n" for record in blanked_records
        ),
        encoding="utf-8",
    )
    blanked = run_verifier(blanked_db, blanked_data)
    assert blanked.returncode != 0
    assert (
        "backup English title changed" in blanked.stderr
        or "published analysis content missing" in blanked.stderr
    )


# ---------------------------------------------------------------------------
# AC-5 cleanups
# ---------------------------------------------------------------------------


def test_runpy_warnings_eliminated() -> None:
    for module in ("storage.migrate", "publisher.publisher"):
        result = subprocess.run(
            [sys.executable, "-W", "error", "-m", module, "--help"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        assert "RuntimeWarning" not in result.stderr


def test_backfill_hash_uri_cli_and_source_unchanged(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    store = tmp_path / "hash_store"
    store.mkdir(mode=0o700)
    db_path = store / "papers#2026.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    c = db_conn(db_path=db_path, store_dir=store)
    try:
        _seed_paper(c, "2612.22001", profile=get_analysis_profile(isolated_env["focus_file"]))
    finally:
        c.close()

    def snapshot() -> dict[str, tuple[int, int, str]]:
        result = {}
        for p in sorted(store.iterdir()):
            if p.is_file() and not p.name.endswith(".lock"):
                result[p.name] = (p.stat().st_size, p.stat().st_mtime_ns, hashlib.sha256(p.read_bytes()).hexdigest())
        return result

    before = snapshot()
    env = os.environ.copy()
    env.update(
        {
            "ARXIV_STORE_DIR": str(store),
            "DATA_DIR": str(isolated_env["data_dir"]),
            "ASSETS_DIR": str(isolated_env["assets_dir"]),
            "RESEARCH_FOCUS_PATH": str(isolated_env["focus_file"]),
        }
    )
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "producer.enqueue_profile_backfill",
            "--current-profile",
            "--dry-run",
            "--db-path",
            str(db_path),
            "--store-dir",
            str(store),
            "--focus-path",
            str(isolated_env["focus_file"]),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["would_insert"] >= 1
    assert snapshot() == before
