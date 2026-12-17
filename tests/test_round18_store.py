"""Round 18 task9a browser store and real-page harness tests."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_task9a_store_and_pages_harness() -> None:
    node = shutil.which("node")
    assert node, "node is required for task9a browser store tests"
    proc = subprocess.run(
        [
            node,
            str(REPO_ROOT / "tests" / "fixtures" / "round18_store_harness.js"),
            str(REPO_ROOT),
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    assert "store and pages ok" in proc.stdout
