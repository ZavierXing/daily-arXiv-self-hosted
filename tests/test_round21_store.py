"""Round 21 strict bilingual evidence claim matrix browser tests."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_round21_exact_emitted_evidence_matrix_in_both_locales() -> None:
    node = shutil.which("node")
    assert node, "node is required for Round 21 browser tests"
    proc = subprocess.run(
        [
            node,
            str(REPO_ROOT / "tests" / "fixtures" / "round21_browser_cases.js"),
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "round21 browser cases ok" in proc.stdout
