"""Round 20 task9a/task9b real-page browser regression tests."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_round20_real_page_evidence_and_reload_cases() -> None:
    node = shutil.which("node")
    assert node, "node is required for Round 20 browser tests"
    proc = subprocess.run(
        [
            node,
            str(REPO_ROOT / "tests" / "fixtures" / "round20_browser_cases.js"),
            str(REPO_ROOT),
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    assert "round20 browser cases ok" in proc.stdout
