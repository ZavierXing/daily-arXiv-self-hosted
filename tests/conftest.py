"""Shared fixtures for storage, store, legacy import, and publisher tests."""

from __future__ import annotations

import os
from pathlib import Path

import pytest


@pytest.fixture(scope="session", autouse=True)
def isolate_systemd_commands(tmp_path_factory: pytest.TempPathFactory):
    """Inherit a fail-closed systemd shim for the whole suite and its child processes."""
    shim_dir = tmp_path_factory.mktemp("systemd-shim")
    for name in ("systemctl", "systemd-run", "loginctl"):
        path = shim_dir / name
        path.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        path.chmod(0o755)
    original_path = os.environ.get("PATH", "")
    os.environ["PATH"] = f"{shim_dir}:{original_path}"
    try:
        yield
    finally:
        os.environ["PATH"] = original_path


@pytest.fixture
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    store_dir = tmp_path / "var"
    data_dir = tmp_path / "data"
    assets_dir = tmp_path / "assets"
    store_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    assets_dir.mkdir(parents=True, exist_ok=True)

    focus_file = tmp_path / "research_focus.txt"
    focus_file.write_text("Systems for ML, compilers, and fault-tolerant distributed training.\n", encoding="utf-8")

    monkeypatch.setenv("ARXIV_STORE_DIR", str(store_dir))
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("ASSETS_DIR", str(assets_dir))
    monkeypatch.setenv("RESEARCH_FOCUS_PATH", str(focus_file))
    monkeypatch.delenv("ANALYSIS_PROFILE", raising=False)
    monkeypatch.delenv("PUBLISH_PROFILE", raising=False)
    monkeypatch.delenv("PUBLISH_LEGACY_PROFILES", raising=False)

    return {
        "root": tmp_path,
        "store_dir": store_dir,
        "db_path": store_dir / "store.sqlite3",
        "data_dir": data_dir,
        "assets_dir": assets_dir,
        "focus_file": focus_file,
    }
