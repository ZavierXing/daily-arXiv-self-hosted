"""Focused regressions for Round 44 code-review findings."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_frontend_curated as ft
import test_publisher_curated as pc
import publisher.curated as curated_module
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata

REPO_ROOT = Path(__file__).resolve().parent.parent


def _legacy_kwargs(env: dict[str, Path], now_ms: int) -> dict[str, Any]:
    return {
        "db_path": env["db_path"],
        "store_dir": env["store"],
        "data_dir": env["data"],
        "assets_dir": env["assets"],
        "current_profile": pc.PROFILE,
        "legacy_profiles": [],
        "now_ms": now_ms,
        "curated_only": False,
    }


def _stored_fingerprints(env: dict[str, Path]) -> dict[str, str]:
    c = pc._open(env)
    try:
        row = c.execute(
            "SELECT value FROM schema_meta "
            "WHERE key='quality_manifest_selection_fingerprint_v1'"
        ).fetchone()
        if row is None:
            return {}
        return dict(json.loads(str(row["value"]))["dates"])
    finally:
        c.close()


def test_legacy_rebuild_persists_fingerprints_and_decision_change_drains(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PUBLISH_DECISIONS", "INCLUDE")
    env = pc._new_env(tmp_path, "legacy_fingerprint_rebuild")
    date = "2026-12-10"
    c = pc._open(env)
    try:
        pc._seed_paper(c, "2605.78001", paper_date=date)
    finally:
        c.close()
    rebuild_all_from_db(**_legacy_kwargs(env, pc.NOW))
    assert _stored_fingerprints(env).get(date)

    drain_env = pc._copy_env(
        env, tmp_path / "legacy_fingerprint_rebuild" / "drain"
    )
    full_env = pc._copy_env(
        env, tmp_path / "legacy_fingerprint_rebuild" / "full"
    )
    missing_env = pc._copy_env(
        env, tmp_path / "legacy_fingerprint_rebuild" / "missing"
    )
    c = pc._open(missing_env)
    try:
        with pc.write_tx(c):
            c.execute(
                "DELETE FROM schema_meta "
                "WHERE key='quality_manifest_selection_fingerprint_v1'"
            )
    finally:
        c.close()
    assert _stored_fingerprints(missing_env) == {}

    monkeypatch.setenv("PUBLISH_DECISIONS", "UNCERTAIN")
    drain_dirty_from_db(**_legacy_kwargs(drain_env, pc.NOW + 1))
    rebuild_all_from_db(**_legacy_kwargs(full_env, pc.NOW + 1))
    assert pc._outputs(drain_env) == pc._outputs(full_env)
    assert not (
        drain_env["data"] / f"{date}_AI_enhanced_English.jsonl"
    ).exists()
    assert not (drain_env["data"] / f"{date}_AI_enhanced_English.jsonl").exists()
    assert _stored_fingerprints(drain_env).get(date)

    drain_dirty_from_db(**_legacy_kwargs(missing_env, pc.NOW + 1))
    assert pc._outputs(missing_env) == pc._outputs(full_env)


def test_auxiliary_and_never_negated_venue_statements_rejected() -> None:
    table = load_venue_table()

    def metadata(comments: str | None) -> Any:
        return SimpleNamespace(
            identity_provenance="verified_exact",
            source="arxiv",
            observed_at=1000,
            comments=comments,
            journal_ref=None,
            doi="10.1000/example",
        )

    for text in (
        "has not been accepted at ICML 2025",
        "has never been accepted at ICML 2025",
        "never accepted at NeurIPS 2025",
    ):
        assert venue_evidence_from_metadata(metadata(text), table) == (), text
    accepted = venue_evidence_from_metadata(
        metadata("Accepted at ICML 2025"), table
    )
    assert [(item.venue_id, item.year) for item in accepted] == [("ICML", 2025)]


def test_frontend_rejects_identity_component_without_matching_evidence(
    tmp_path: Path,
) -> None:
    node = shutil.which("node")
    assert node, "node is required for curated frontend tests"
    scenario = ft._scenario_payload(tmp_path)
    lines = [
        json.loads(line)
        for line in scenario["publisher_dates"]["2026-12-11"].splitlines()
        if line.strip()
    ]
    base = next(record for record in lines if record["id"] == "2605.90001")
    forged = json.loads(json.dumps(base))
    forged["identity_resolution"]["matched_authors"] = []
    forged["identity_resolution"]["matched_projects"] = []
    forged["identity_resolution"]["endorsements"] = ["verified_university"]
    forged["registry_matches"]["authors"] = []
    forged["registry_matches"]["projects"] = []
    record_path = tmp_path / "forged_identity_component.json"
    record_path.write_text(json.dumps(forged), encoding="utf-8")
    script = """
const fs = require('fs');
global.window = global;
require(process.argv[1]);
const record = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const parsed = global.Curated.parseJsonl(
  JSON.stringify(record) + '\\n', '2026-12-11', {}
);
if (parsed.length !== 0 || parsed.rejected !== 1) process.exit(2);
"""
    proc = subprocess.run(
        [
            node,
            "-e",
            script,
            str(REPO_ROOT / "js" / "curated.js"),
            str(record_path),
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_clean_curated_drain_evaluates_each_eligible_row_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "clean_drain_eval_once")
    c = pc._open(env)
    try:
        for index in range(3):
            pc._seed_paper(
                c,
                f"2605.7810{index}",
                paper_date="2026-12-10",
                fetch_token=index + 1,
            )
    finally:
        c.close()
    kwargs = pc._run_kwargs(env, curated_start_date="2026-12-01")
    rebuild_all_from_db(**kwargs)
    baseline = pc._outputs(env)
    calls = {"count": 0}
    original = curated_module._evaluate_curated_row

    def counted(*args: Any, **kwargs: Any):
        calls["count"] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(curated_module, "_evaluate_curated_row", counted)
    rep = drain_dirty_from_db(
        **pc._run_kwargs(
            env, now_ms=pc.NOW + 1, curated_start_date="2026-12-01"
        )
    )
    assert rep.dates_written == []
    assert pc._outputs(env) == baseline
    assert calls["count"] == 3
