"""Shared fixtures for storage, store, legacy import, and publisher tests."""

from __future__ import annotations

import os
from pathlib import Path

import pytest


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
