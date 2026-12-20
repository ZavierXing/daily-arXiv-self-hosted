"""Focused regressions for Round 41 code-review findings."""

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
import test_quality_snapshot as qs
from deploy.api import store
from publisher.curated import load_curated_repository_evidence
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from quality.registry import load_registry_bundle
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata
from quality.storage import record_repository_attempt
from storage.db import write_tx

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


def test_inaccessible_attempt_supersedes_accessible_repository_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    registry = load_registry_bundle(pc.REGISTRY_PATH)
    env = pc._new_env(tmp_path, "repo_inaccessible_attempt")
    c = pc._open(env)
    try:
        seeded = pc._seed_paper(c, "2605.75001")
        pc._add_repo_evidence(
            c,
            seeded,
            repo_key="dao-ailab/flash-attention",
            observed_at=1000,
            linked_at=1000,
            started_at=1000,
            fetch_token=101,
        )
        declaration = c.execute(
            "SELECT declaration_id FROM quality_repository_declarations "
            "WHERE arxiv_id=? AND version=1",
            (seeded.arxiv_id,),
        ).fetchone()
        assert declaration is not None
        attempt = record_repository_attempt(
            c,
            repo_key="dao-ailab/flash-attention",
            outcome="inaccessible",
            now_ms=1500,
            fetch_token=102,
            declaration_id=int(declaration["declaration_id"]),
            error_class="not_found",
        )
        assert attempt.accepted is True
        before = load_curated_repository_evidence(
            c,
            arxiv_id=seeded.arxiv_id,
            version=1,
            registry=registry,
            as_of_ms=1200,
        )
        assert [
            (item.project_id, item.state)
            for item in before
            if item.verified
        ] == [("flash-attention", "accessible")]
        after = load_curated_repository_evidence(
            c,
            arxiv_id=seeded.arxiv_id,
            version=1,
            registry=registry,
            as_of_ms=pc.NOW,
        )
        assert [
            (item.project_id, item.state)
            for item in after
            if item.verified
        ] == [("flash-attention", "inaccessible")]
    finally:
        c.close()

    rebuild_all_from_db(**_run_kwargs(env))
    record = pc._curated_records(env)[0]
    code = record["quality_components"]["code_reproducibility"]
    assert (code["state"], code["value"], code["contribution"]) == (
        "known",
        0.0,
        0.0,
    )


def _run_kwargs(env: dict[str, Path]) -> dict[str, Any]:
    return pc._run_kwargs(env, curated_start_date="2026-12-01")


def test_snapshot_inaccessible_attempt_supersedes_accessible_at_cutoff(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = qs.build_snapshot_fixture(tmp_path)
    variant = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "repo_inaccessible_attempt_snapshot",
        """
        INSERT INTO quality_repository_attempt_events (
            repo_key, outcome, error_class, attempted_at, next_retry_at,
            definitive_outcome, definitive_reason, definitive_attempted_at,
            definitive_fetch_token, definitive_revision, fetch_token, revision
        ) VALUES (
            'dao-ailab/flash-attention', 'inaccessible', 'not_found', 1300,
            NULL, 'inaccessible', 'not_found', 1300, 2, 2, 2, 2
        );
        """,
    )

    def code_component(run: Any) -> dict[str, Any]:
        record = next(
            item
            for item in run.curated_records
            if item["arxiv_id"] == "2605.50001"
        )
        return record["quality_components"]["code_reproducibility"]

    before_attempt = qs._run_snapshot(
        tmp_path,
        variant,
        output_name="inaccessible-before",
        cutoff_ms=1299,
    )
    before_code = code_component(before_attempt)
    assert (before_code["state"], before_code["value"], before_code["contribution"]) == (
        "known",
        1.0,
        10.0,
    )
    at_attempt = qs._run_snapshot(
        tmp_path,
        variant,
        output_name="inaccessible-at",
        cutoff_ms=1300,
    )
    at_code = code_component(at_attempt)
    assert (at_code["state"], at_code["value"], at_code["contribution"]) == (
        "known",
        0.0,
        0.0,
    )


def test_disabling_curated_mode_dirty_drain_matches_full_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "curated_disable")
    c = pc._open(env)
    try:
        pc._seed_paper(c, "2605.75101", paper_date="2026-12-10")
        pc._seed_paper(
            c,
            "2605.75102",
            paper_date="2026-12-10",
            author="Unknown Author",
            author_id="A9999",
            eligible=False,
            fetch_token=2,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env))
    assert [
        record["id"] for record in pc._curated_records(env, "2026-12-10")
    ] == ["2605.75101"]

    drain_env = pc._copy_env(env, tmp_path / "curated_disable" / "drain")
    full_env = pc._copy_env(env, tmp_path / "curated_disable" / "full")
    drain_dirty_from_db(**_legacy_kwargs(drain_env, pc.NOW + 1))
    rebuild_all_from_db(
        db_path=full_env["db_path"],
        store_dir=full_env["store"],
        data_dir=full_env["data"],
        assets_dir=full_env["assets"],
        current_profile=pc.PROFILE,
        legacy_profiles=[],
        now_ms=pc.NOW + 1,
        curated_only=False,
    )
    assert pc._outputs(drain_env) == pc._outputs(full_env)
    records = pc._curated_records(drain_env, "2026-12-10")
    assert sorted(record["id"] for record in records) == [
        "2605.75101",
        "2605.75102",
    ]
    assert all("curated" not in record for record in records)
    second = drain_dirty_from_db(**_legacy_kwargs(drain_env, pc.NOW + 2))
    assert second.dates_written == []
    assert pc._outputs(drain_env) == pc._outputs(full_env)


def test_frontend_rejects_contradictory_identity_fields(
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
    record_path = tmp_path / "record.json"
    record_path.write_text(json.dumps(base), encoding="utf-8")
    script = """
const fs = require('fs');
global.window = global;
require(process.argv[1]);
const record = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const Curated = global.Curated;
const mutations = [['title_match', 'mismatch'], ['confidence', 'unverified']];
for (const [field, value] of mutations) {
  const bad = JSON.parse(JSON.stringify(record));
  bad.identity_resolution[field] = value;
  const parsed = Curated.parseJsonl(JSON.stringify(bad) + '\\n', '2026-12-11', {});
  if (parsed.length !== 0 || parsed.rejected !== 1) process.exit(2);
}
const good = Curated.parseJsonl(JSON.stringify(record) + '\\n', '2026-12-11', {});
if (good.length !== 1 || good.rejected !== 0) process.exit(3);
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


def test_negated_and_conditional_venue_statements_are_rejected() -> None:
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
        "Not yet accepted at ICML 2025",
        "Not published in ICML 2025",
        "Conditionally accepted at NeurIPS 2025",
        "Accepted conditionally at ICML 2025",
        "Accepted at ICML 2025 subject to acceptance",
        "Expected to appear in ICML 2025",
    ):
        assert venue_evidence_from_metadata(metadata(text), table) == (), text
    accepted = venue_evidence_from_metadata(
        metadata("Accepted at ICML 2025"), table
    )
    assert [(item.venue_id, item.year) for item in accepted] == [("ICML", 2025)]


def test_duplicate_import_does_not_attach_metadata_to_legacy_mark(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = isolated_env["db_path"]
    monkeypatch.setattr(store, "DB_PATH", str(db_path))
    monkeypatch.setenv("ARXIV_STORE_DIR", str(isolated_env["store_dir"]))
    store.initialize_database()
    existing_pid = "2605.75151"
    new_pid = "2605.75152"
    store.mark_put(
        "alice",
        existing_pid,
        {
            "title": "Existing legacy mark",
            "url": f"https://arxiv.org/abs/{existing_pid}",
            "date": "2026-12-10",
            "categories": ["cs.LG"],
            "relevance_score": 7,
            "topic": "sys",
        },
    )
    curated = {
        "url": f"https://arxiv.org/abs/{existing_pid}",
        "date": "2026-12-01",
        "categories": ["cs.LG"],
        "relevance_score": 9,
        "topic": "sys",
        "recordKind": "curated",
        "curated": True,
        "quality_rank": 1,
        "quality_score": 88.5,
        "quality_coverage": 0.65,
        "quality_rule_version": "v1",
        "quality_tags": ["verified_author"],
        "marked_at": 100,
    }
    incoming = {
        existing_pid: dict(curated, title="Imported older title"),
        new_pid: dict(
            curated,
            title="Imported new mark",
            url=f"https://arxiv.org/abs/{new_pid}",
            marked_at=200,
        ),
    }
    path = tmp_path / "marks.json"
    path.write_text(json.dumps(incoming), encoding="utf-8")
    assert store.import_marks_json(str(path), "alice") == 2

    marks = {item["id"]: item for item in store.mark_list("alice")}
    existing = marks[existing_pid]
    assert existing["title"] == "Existing legacy mark"
    assert "quality_rank" not in existing
    assert "quality_score" not in existing
    assert "curated" not in existing
    imported_new = marks[new_pid]
    assert imported_new["title"] == "Imported new mark"
    assert imported_new["quality_rank"] == 1
    assert imported_new["quality_score"] == 88.5
