"""Round 21 split preflight, unit command sequences, cache headers, and docs."""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import shlex
import shutil
import socket
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

from tests.test_deploy_and_preflight import (
    REPO_ROOT,
    SYSTEMD_DIR,
    _make_codex_fixture,
    _parse_unit,
    _write_env,
)


def _unit_pre_command(name: str, root: Path = REPO_ROOT) -> list[str]:
    path = SYSTEMD_DIR / name if (SYSTEMD_DIR / name).is_file() else REPO_ROOT / "deploy" / "api" / name
    parsed = _parse_unit(path)
    command = parsed["Service"]["ExecStartPre"]
    command = command.replace("%h/daily-arXiv-self-hosted", str(root))
    return shlex.split(command)


def _base_env(env_file: Path) -> dict[str, str]:
    return {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "LANG": "C.UTF-8",
    }


def _recording_cli(tmp_path: Path, marker: Path) -> Path:
    cli = tmp_path / "record-cli"
    cli.write_text(
        "#!/bin/sh\n"
        f"touch {shlex.quote(str(marker))}\n"
        "echo 'codex-cli 9.9.9'\n",
        encoding="utf-8",
    )
    cli.chmod(0o755)
    return cli


def test_actual_unit_preflight_modes_split_core_collector_and_llm(
    tmp_path: Path,
) -> None:
    expected_modes = {
        "arxiv-producer.service": "--llm",
        "arxiv-consumer.service": "--llm",
        "arxiv-api.service": "--llm",
        "arxiv-quality-collector.service": "--collector",
        "arxiv-publisher.service": None,
        "arxiv-retention.service": None,
        "arxiv-consumer-scheduler.service": None,
        "arxiv-consumer-boot.service": None,
        "arxiv-web.service": None,
    }
    for unit, mode in expected_modes.items():
        command = _unit_pre_command(unit)
        assert command[0].endswith("scripts/check-env.sh"), unit
        assert (command[1] if len(command) > 1 else None) == mode, unit
    api_command = _unit_pre_command("arxiv-api.service", root=REPO_ROOT)
    deploy_api = _parse_unit(REPO_ROOT / "deploy" / "api" / "arxiv-api.service")
    assert deploy_api["Service"]["ExecStartPre"].endswith("scripts/check-env.sh --llm")
    assert api_command == _unit_pre_command("arxiv-api.service")

    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, codex_home = _make_codex_fixture(tmp_path)
    # Replace the factory CLI with a recording stub.
    marker = tmp_path / "cli-called"
    cli = _recording_cli(tmp_path, marker)
    env_file = _write_env(tmp_path / "env", store, cli, codex_home)
    env_file.write_text(
        env_file.read_text(encoding="utf-8")
        + "QUALITY_COLLECTOR_ENABLED=maybe\n",
        encoding="utf-8",
    )
    env = _base_env(env_file)
    # Core units remain independent of malformed optional collector settings.
    for unit in (
        "arxiv-producer.service",
        "arxiv-consumer.service",
        "arxiv-api.service",
        "arxiv-publisher.service",
        "arxiv-retention.service",
        "arxiv-consumer-scheduler.service",
        "arxiv-consumer-boot.service",
        "arxiv-web.service",
    ):
        marker.unlink(missing_ok=True)
        result = subprocess.run(
            _unit_pre_command(unit),
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, unit + ": " + result.stderr
        # Only LLM units invoke the configured CLI version probe.
        if unit in ("arxiv-producer.service", "arxiv-consumer.service", "arxiv-api.service"):
            assert marker.exists(), unit + " did not run CLI version probe"
        else:
            assert not marker.exists(), unit + " unexpectedly ran LLM CLI"
    # Collector unit rejects the malformed collector setting without touching LLM CLI.
    marker.unlink(missing_ok=True)
    collector_bad = subprocess.run(
        _unit_pre_command("arxiv-quality-collector.service"),
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert collector_bad.returncode != 0
    assert "quality collector configuration validation failed" in collector_bad.stderr
    assert not marker.exists()

    # Valid collector config + missing LLM credentials: collector preflight
    # succeeds without invoking CLI; LLM unit preflight fails visibly.
    missing_auth_home = tmp_path / "codex-no-auth"
    missing_auth_home.mkdir()
    shutil.copy(codex_home / "config.toml", missing_auth_home / "config.toml")
    collector_env = _write_env(
        tmp_path / "collector-env",
        store,
        cli,
        missing_auth_home,
        extra={
            "QUALITY_COLLECTOR_ENABLED": "1",
            "SEMANTIC_SCHOLAR_API_KEY": "ss-secret",
            "GITHUB_TOKEN": "gh-secret",
            "QUALITY_COLLECTOR_CITATION_BUDGET": "7",
        },
    )
    cenv = _base_env(collector_env)
    marker.unlink(missing_ok=True)
    collector_ok = subprocess.run(
        _unit_pre_command("arxiv-quality-collector.service"),
        cwd=str(REPO_ROOT),
        env=cenv,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert collector_ok.returncode == 0, collector_ok.stderr
    assert not marker.exists(), "collector preflight invoked LLM CLI"
    # Prove collector preflight did not even import LLM config.
    no_llm_import = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "check-env.sh"),
            "--collector",
            str(REPO_ROOT / ".venv" / "bin" / "python"),
            "-c",
            (
                "from quality.collector import CollectorConfig\n"
                "CollectorConfig.from_env()\n"
                "import sys\n"
                "assert not any(m == 'ai' or m.startswith('ai.') for m in sys.modules)"
            ),
        ],
        cwd=str(REPO_ROOT),
        env=cenv,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert no_llm_import.returncode == 0, no_llm_import.stderr
    llm_bad = subprocess.run(
        _unit_pre_command("arxiv-producer.service"),
        cwd=str(REPO_ROOT),
        env=cenv,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert llm_bad.returncode != 0
    assert "Missing Codex credentials" in llm_bad.stderr or "LLM harness config/auth validation failed" in llm_bad.stderr
    assert marker.exists()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_actual_caddy_cache_headers_for_digest_objects_and_manifest(
    tmp_path: Path,
) -> None:
    caddy = shutil.which("caddy")
    if not caddy:
        pytest.skip("caddy binary is not installed")
    root = tmp_path / "public"
    (root / "assets").mkdir(parents=True)
    (root / "data" / "objects").mkdir(parents=True)
    object_bytes = b"immutable object"
    digest = hashlib.sha256(object_bytes).hexdigest()
    (root / "data" / "objects" / digest).write_bytes(object_bytes)
    (root / "data" / "2026-12-01_AI_enhanced_English.jsonl").write_bytes(b"summary\n")
    (root / "assets" / "file-list.txt").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "dates": {
                    "2026-12-01": {
                        "summaries": {
                            "English": {
                                "digest": digest,
                                "provenance": "db_published",
                            }
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    port = _free_port()
    source = (REPO_ROOT / "deploy" / "Caddyfile.host").read_text(encoding="utf-8")
    config = source.replace(":8088", f":{port}")
    caddyfile = tmp_path / "Caddyfile.host"
    caddyfile.write_text(config, encoding="utf-8")
    password_hash = subprocess.run(
        [caddy, "hash-password", "--plaintext", "test-pass"],
        capture_output=True,
        text=True,
        timeout=20,
        check=True,
    ).stdout.strip()
    env = dict(os.environ)
    env.update(
        {
            "ARXIV_ROOT": str(root),
            "ARXIV_BASIC_AUTH_HASH": password_hash,
            "XDG_DATA_HOME": str(tmp_path / "xdg-data"),
            "XDG_CONFIG_HOME": str(tmp_path / "xdg-config"),
            "HOME": str(tmp_path / "home"),
        }
    )
    (tmp_path / "home").mkdir()
    (tmp_path / "xdg-data").mkdir()
    (tmp_path / "xdg-config").mkdir()
    proc = subprocess.Popen(
        [caddy, "run", "--config", str(caddyfile), "--adapter", "caddyfile"],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        auth = "Basic " + base64.b64encode(b"zavier:test-pass").decode("ascii")
        deadline = time.monotonic() + 5
        while True:
            try:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                conn.request("GET", "/assets/file-list.txt", headers={"Authorization": auth})
                resp = conn.getresponse()
                resp.read()
                conn.close()
                break
            except OSError:
                assert time.monotonic() < deadline, "caddy did not start"
                time.sleep(0.05)

        def headers(path: str) -> dict[str, str]:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            conn.request("GET", path, headers={"Authorization": auth})
            resp = conn.getresponse()
            resp.read()
            out = {k.lower(): v for k, v in resp.getheaders()}
            conn.close()
            return out

        obj = headers(f"/data/objects/{digest}")
        assert "immutable" in obj.get("cache-control", "").lower()
        assert "max-age=31536000" in obj.get("cache-control", "")
        mutable = headers("/data/2026-12-01_AI_enhanced_English.jsonl")
        assert mutable.get("cache-control") == "no-cache"
        manifest = headers("/assets/file-list.txt")
        assert manifest.get("cache-control") == "no-cache"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def test_verbatim_env_example_passes_collector_preflight(tmp_path: Path) -> None:
    env_file = tmp_path / ".env.local"
    shutil.copyfile(REPO_ROOT / ".env.local.example", env_file)
    store = tmp_path / "var"
    store.mkdir(mode=0o700)
    store.chmod(0o700)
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
            "--collector",
            "--set",
            f"ARXIV_STORE_DIR={store}",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_nginx_template_and_round21_docs_example_controls() -> None:
    nginx = (REPO_ROOT / "deploy" / "web.conf.template").read_text(encoding="utf-8")
    assert "location ^~ /data/objects/" in nginx
    assert 'add_header Cache-Control "public, max-age=31536000, immutable";' in nginx
    data_block = nginx[nginx.index("location /data/") : nginx.index("location ^~ /data/objects/")]
    assert 'add_header Cache-Control "no-cache";' in data_block
    manifest_block = nginx[
        nginx.index("location = /assets/file-list.txt") :
        nginx.index("location / {\n")
    ]
    assert 'add_header Cache-Control "no-cache";' in manifest_block
    example = (REPO_ROOT / ".env.local.example").read_text(encoding="utf-8")
    for key in (
        "QUALITY_COLLECTOR_ENABLED=0",
        "QUALITY_COLLECTOR_RUN_ID=",
        "QUALITY_COLLECTOR_LEASE_MS=",
        "QUALITY_COLLECTOR_RETRY_DELAY_MS=",
        "QUALITY_COLLECTOR_BUDGET_RETRY_MS=",
        "QUALITY_COLLECTOR_MAX_CLAIMS=",
        "QUALITY_COLLECTOR_CITATION_BUDGET=",
        "QUALITY_COLLECTOR_ARXIV_BUDGET=",
        "QUALITY_COLLECTOR_REPOSITORY_BUDGET=",
        "SEMANTIC_SCHOLAR_API_KEY=",
        "GITHUB_TOKEN=",
        "SEMANTIC_SCHOLAR_TIMEOUT_MS=",
        "GITHUB_TIMEOUT_MS=",
        "GITHUB_TOTAL_TIMEOUT_MS=",
        "ARXIV_ATTEMPT_SPACING_MS=",
        "ARXIV_ATTEMPT_TIMEOUT_MS=",
        "ARXIV_ATTEMPT_BACKFILL_WAIT_MS=",
        "QUALITY_CLEANUP_RUN_TTL_MS=",
        "QUALITY_CLEANUP_MAX_RUNS=",
        "QUALITY_CLEANUP_MAX_CACHE_ROWS=",
        "QUALITY_COLLECTOR_EXPIRY_SWEEP_LIMIT=",
        "QUALITY_COLLECTOR_MAX_EXPIRY_BATCHES=",
    ):
        assert key in example, key
    runbook = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    assert "./scripts/check-env.sh --collector" in runbook
    assert "./scripts/check-env.sh --llm --create-store" in runbook
    assert "scripts/evidence-backup.sh backup" in runbook
    assert "scripts/evidence-backup.sh restore" in runbook
    assert "arxiv-quality-collector.timer" in runbook
    assert "arxiv-quality-collector.service" in runbook
    assert "reader-first pilot coverage" in runbook
    assert "Pre-swap failure" in runbook and "Post-swap failure" in runbook
    assert "publish.lock" in runbook
    assert "detect_active_manifest" in runbook

def test_rollout_runbook_resolves_backup_paths_and_probes_authenticated_object() -> None:
    import re

    text = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    backup_block = next(
        block for block in blocks if "scripts/evidence-backup.sh backup" in block
    )
    restore_block = next(
        block for block in blocks if "scripts/evidence-backup.sh restore" in block
    )
    for block in (backup_block, restore_block):
        assert '--store-dir "$(./scripts/check-env.sh' not in block
        assert '--data-dir "$(./scripts/check-env.sh' not in block
        assert '--assets-dir "$(./scripts/check-env.sh' not in block
        assert 'STORE_DIR="$(./scripts/check-env.sh' in block
        assert 'DATA_DIR="$(./scripts/check-env.sh' in block
        assert 'ASSETS_DIR="$(./scripts/check-env.sh' in block
        assert 'test -n "$STORE_DIR"' in block
        assert 'test -n "$DATA_DIR"' in block
        assert 'test -n "$ASSETS_DIR"' in block
        assert '--store-dir "$STORE_DIR"' in block
        assert '--data-dir "$DATA_DIR"' in block
        assert '--assets-dir "$ASSETS_DIR"' in block
    cache_block = next(
        block
        for block in blocks
        if "cache-control" in block and "/data/objects/$DIGEST" in block
    )
    assert "header-probe" not in cache_block
    assert 'MANIFEST="$ASSETS_DIR/file-list.txt"' in cache_block
    assert 'test -f "$MANIFEST"' in cache_block
    assert 'test -f "$DATA_DIR/objects/$DIGEST"' in cache_block
    assert '--user "$WEB_AUTH"' in cache_block
    assert '"$WEB_URL/data/objects/$DIGEST"' in cache_block
