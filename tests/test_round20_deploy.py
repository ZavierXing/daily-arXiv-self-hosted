"""Round 20 task10b deployment cache, preflight, and fixture portability tests."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

from quality.collector import CollectorConfig
from tests.test_deploy_and_preflight import _make_codex_fixture, _write_env

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_digest_objects_are_immutable_and_manifest_revalidates_both_servers() -> None:
    caddy = (REPO_ROOT / "deploy" / "Caddyfile.host").read_text(encoding="utf-8")
    assert "@objects path /data/objects/*" in caddy
    assert "public, max-age=31536000, immutable" in caddy
    assert "header @data Cache-Control no-cache" in caddy
    assert "header @filelist Cache-Control no-cache" in caddy
    assert "not path /data/objects/*" in caddy
    assert caddy.index("header @objects Cache-Control") < caddy.index(
        "header @data Cache-Control no-cache"
    )
    nginx = (REPO_ROOT / "deploy" / "web.conf.template").read_text(encoding="utf-8")
    objects = re.search(r"location \^~ /data/objects/ \{(.*?)\n\s*\}", nginx, re.S)
    assert objects and "public, max-age=31536000, immutable" in objects.group(1)
    data = re.search(r"location /data/ \{(.*?)\n\s*\}", nginx, re.S)
    assert data and 'Cache-Control "no-cache"' in data.group(1)
    manifest = re.search(
        r"location = /assets/file-list\.txt \{(.*?)\n\s*\}", nginx, re.S
    )
    assert manifest and 'Cache-Control "no-cache"' in manifest.group(1)
    assert "no-store" not in caddy


def test_preflight_validates_collector_configuration_and_credentials() -> None:
    config = CollectorConfig.from_env({})
    assert config.enabled is False
    home = REPO_ROOT / "deploy" / "systemd" / "arxiv-quality-collector.service"
    timer = REPO_ROOT / "deploy" / "systemd" / "arxiv-quality-collector.timer"
    assert home.is_file() and timer.is_file()
    service = home.read_text(encoding="utf-8")
    assert "Slice=daily-arxiv.slice" in service
    assert "EnvironmentFile=" in service
    assert "scripts/check-env.sh" in service
    assert "quality-collector-wrapper.sh --once" in service
    assert "OnCalendar=*:0/30" in timer.read_text(encoding="utf-8")
    check_env = (REPO_ROOT / "scripts" / "check-env.sh").read_text(encoding="utf-8")
    assert "quality.collector import CollectorConfig" in check_env
    wrapper = REPO_ROOT / "scripts" / "quality-collector-wrapper.sh"
    assert wrapper.is_file() and os.access(wrapper, os.X_OK)
    proc = subprocess.run(
        ["bash", str(wrapper)],
        cwd=str(REPO_ROOT),
        env={"PATH": "/usr/bin:/bin", "HOME": str(Path.home())},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0 and '"enabled": false' in proc.stdout


def test_released_v1_ddl_fixture_is_checked_in_and_runbook_documents_rollback() -> None:
    fixture = REPO_ROOT / "tests" / "fixtures" / "released_v1_schema.py"
    assert fixture.is_file()
    text = fixture.read_text(encoding="utf-8")
    assert 'TARGET_SCHEMA_VERSION = "1"' in text and "TARGET_TABLES" in text
    shared = (REPO_ROOT / "tests" / "_quality_evidence_shared.py").read_text(
        encoding="utf-8"
    )
    assert 'git", "show", "23d8bcf' not in shared
    assert "fixtures" in shared and "released_v1_schema.py" in shared
    runbook = (REPO_ROOT / "docs" / "rollout-runbook.md").read_text(encoding="utf-8")
    assert "6. Quality Evidence Digest Rollout, Backup and Rollback" in runbook
    assert "--cutover-digest" in runbook
    assert "scripts/evidence-backup.sh backup" in runbook
    assert "scripts/evidence-backup.sh restore" in runbook
    assert "detect_active_manifest" in runbook
    assert "Pre-swap failure" in runbook and "Post-swap failure" in runbook
    assert "arxiv-quality-collector.timer" in runbook
    assert "QUALITY_COLLECTOR_ENABLED=1" in runbook
    assert "pilot coverage" in runbook.lower()


def test_preflight_rejects_malformed_collector_env_before_service_start(
    tmp_path: Path,
) -> None:
    store = tmp_path / "store"
    store.mkdir(mode=0o700)
    cli, home = _make_codex_fixture(tmp_path)
    env_file = _write_env(tmp_path / "env", store, cli, home)
    env_file.write_text(
        env_file.read_text(encoding="utf-8")
        + "QUALITY_COLLECTOR_ENABLED=maybe\n",
        encoding="utf-8",
    )
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "ENV_FILE": str(env_file),
        "LANG": "C.UTF-8",
    }
    shared = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "check-env.sh")],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert shared.returncode == 0, shared.stderr
    llm = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "check-env.sh"), "--llm"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert llm.returncode == 0, llm.stderr
    collector = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "check-env.sh"), "--collector"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert collector.returncode != 0
    assert "quality collector configuration validation failed" in collector.stderr
