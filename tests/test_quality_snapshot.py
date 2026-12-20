"""Offline v6 snapshot report and authorization manifest tests."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any

import pytest

import test_authorization_manifest as auth_base
from quality.authorization import apply_authorization_manifest
from quality.identity import pre_analysis_eligible
from quality.identity_storage import IdentityStorageError
from quality.registry import load_registry_bundle
from quality.screening import ScreeningInputError, screen_snapshot

REPO_ROOT = Path(__file__).resolve().parent.parent
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
REGISTRY = load_registry_bundle(REGISTRY_PATH)
START_DATE = "2026-12-10"
END_DATE = "2026-12-11"
PROFILE = "current"
CUTOFF_MS = 2000


def _add_job(
    c: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    profile: str,
    status: str,
) -> None:
    with auth_base.write_tx(c):
        c.execute(
            """INSERT INTO analysis_jobs (
                   arxiv_id, version, analysis_profile, status, created_at
               ) VALUES (?, ?, ?, ?, 1000)""",
            (arxiv_id, version, profile, status),
        )


def _add_result(
    c: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    profile: str,
    decision: str,
    relevance: int,
    updated_at: int,
) -> None:
    with auth_base.write_tx(c):
        c.execute(
            """INSERT INTO analysis_results (
                   arxiv_id, version, analysis_profile, input_hash,
                   prompt_version, decision, relevance, payload_json,
                   created_at, updated_at
               ) VALUES (?, ?, ?, 'ih', 'pv', ?, ?, '{}', ?, ?)""",
            (arxiv_id, version, profile, decision, relevance, updated_at, updated_at),
        )


def _seed_repository_evidence(
    c: sqlite3.Connection, seeded: auth_base.SeededPaper
) -> None:
    with auth_base.write_tx(c):
        c.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key,
                   declared_url, declared_at, declaration_provenance
               ) VALUES (?, ?, ?, 'dao-ailab/flash-attention',
                         'https://github.com/Dao-AILab/flash-attention',
                         1100, 'verified_exact')""",
            (seeded.observation_id, seeded.arxiv_id, seeded.version),
        )
        cur = c.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url,
                   started_at, started_observation_id, started_revision,
                   declaration_provenance
               ) VALUES (?, ?, 'dao-ailab/flash-attention',
                         'https://github.com/Dao-AILab/flash-attention',
                         1100, ?, 1, 'verified_exact')""",
            (seeded.arxiv_id, seeded.version, seeded.observation_id),
        )
        association_id = int(cur.lastrowid)
        cur_obs = c.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks,
                   pushed_at, observed_at, source, source_version,
                   fetch_token, revision, fact_provenance
               ) VALUES ('dao-ailab/flash-attention',
                         'https://github.com/Dao-AILab/flash-attention',
                         0, 10, 2, NULL, 1200, 'github', 'v1', 1, 1,
                         'verified_exact')"""
        )
        observation_id = int(cur_obs.lastrowid)
        c.execute(
            """INSERT INTO quality_repository_association_observations (
                   association_id, observation_id, linked_at
               ) VALUES (?, ?, 1200)""",
            (association_id, observation_id),
        )


def build_snapshot_fixture(tmp_path: Path) -> tuple[Path, dict[str, auth_base.SeededPaper]]:
    c, db_path, store = auth_base.open_store(tmp_path, "snapshot_build")
    try:
        p1 = auth_base.seed_paper(c, "2605.50001", fetch_token=1)
        with auth_base.write_tx(c):
            c.execute(
                "UPDATE papers SET categories_json=? WHERE arxiv_id=?",
                ('["cs.LG","cs.LG","cs.AI"]', p1.arxiv_id),
            )
        p2v1 = auth_base.seed_paper(
            c, "2605.50002", version=1, latest_version=1, fetch_token=1
        )
        p2v2 = auth_base.seed_paper(
            c,
            "2605.50002",
            version=2,
            latest_version=2,
            title="Efficient Kernels v2",
            fetch_token=2,
        )
        with auth_base.write_tx(c):
            c.execute(
                "UPDATE papers SET latest_version=2 WHERE arxiv_id=?",
                ("2605.50002",),
            )
        p3 = auth_base.seed_paper(c, "2605.50003", fetch_token=3)
        unverified = pre_analysis_eligible(p3.metadata, REGISTRY, [])
        auth_base.add_newer_resolution(
            c,
            p3,
            observed_at=1500,
            evidence_fingerprint="sha256:" + "9" * 64,
            eligibility=unverified,
        )
        p4 = auth_base.seed_paper(
            c,
            "2605.50004",
            fetch_token=4,
            author="Wei-Ming Chen",
            author_id="A1002",
            eligible=False,
        )
        p5 = auth_base.seed_paper(
            c,
            "2605.50005",
            fetch_token=5,
            author="Unknown Author",
            author_id="A9999",
            eligible=False,
        )
        p6 = auth_base.seed_paper(c, "2605.50006", fetch_token=6)
        with auth_base.write_tx(c):
            c.execute(
                "UPDATE papers SET paper_date='2026-12-09' WHERE arxiv_id=?",
                (p6.arxiv_id,),
            )
        _seed_repository_evidence(c, p1)

        _add_job(c, p1.arxiv_id, 1, PROFILE, "PENDING")
        _add_job(c, p1.arxiv_id, 1, "legacy", "SUCCEEDED")
        _add_job(c, p2v1.arxiv_id, 1, "legacy", "SUPERSEDED")
        _add_job(c, p2v2.arxiv_id, 2, PROFILE, "PROCESSING")
        _add_job(c, p2v2.arxiv_id, 2, "other", "RETRY_WAIT")
        _add_job(c, p3.arxiv_id, 1, PROFILE, "FAILED")
        _add_job(c, p4.arxiv_id, 1, PROFILE, "DEFERRED_QUOTA")
        _add_job(c, p6.arxiv_id, 1, PROFILE, "PENDING")

        _add_result(c, p1.arxiv_id, 1, PROFILE, "INCLUDE", 9, 200)
        _add_result(c, p2v1.arxiv_id, 1, "legacy", "INCLUDE", 7, 190)
        _add_result(c, p2v2.arxiv_id, 2, PROFILE, "INCLUDE", 8, 210)
        _add_result(c, p6.arxiv_id, 1, PROFILE, "INCLUDE", 9, 220)
    finally:
        c.close()

    snapshot_dir = tmp_path / "snapshot"
    snapshot_dir.mkdir()
    snapshot_path = snapshot_dir / "snapshot.sqlite3"
    source = sqlite3.connect(str(db_path))
    target = sqlite3.connect(str(snapshot_path))
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    return snapshot_path, {
        "p1": p1,
        "p2v1": p2v1,
        "p2v2": p2v2,
        "p3": p3,
        "p4": p4,
        "p5": p5,
        "p6": p6,
    }


def _run_snapshot(
    tmp_path: Path,
    snapshot_path: Path,
    *,
    output_name: str = "out",
    **overrides: Any,
):
    kwargs = {
        "start_date": START_DATE,
        "end_date": END_DATE,
        "profile": PROFILE,
        "cutoff_ms": CUTOFF_MS,
        "output_dir": tmp_path / output_name,
    }
    kwargs.update(overrides)
    return screen_snapshot(snapshot_path, REGISTRY_PATH, **kwargs)


def test_snapshot_report_reconciles_counts_evidence_and_manifest(tmp_path: Path) -> None:
    snapshot_path, seeds = build_snapshot_fixture(tmp_path)
    before = snapshot_path.read_bytes()
    run = _run_snapshot(tmp_path, snapshot_path)
    after = snapshot_path.read_bytes()
    assert before == after
    assert run.report_path.read_bytes() == (
        json.dumps(
            run.report,
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    report = run.report
    assert report["schema_version"] == 1
    assert report["source"]["snapshot_schema_version"] == 6
    assert report["source"]["source_kind"] == "offline_sqlite_snapshot"
    assert report["source"]["snapshot_id"] == (
        "sha256:" + hashlib.sha256(before).hexdigest()
    )
    assert report["source"]["date_interval"] == {
        "start": START_DATE,
        "end": END_DATE,
        "half_open": True,
    }
    assert report["source"]["profile"] == PROFILE
    assert report["source"]["cutoff_ms"] == CUTOFF_MS
    assert report["source"]["registry_snapshot_id"] == REGISTRY.snapshot_id
    assert report["source"]["identity_rule_version"] == "v1"
    assert report["source"]["eligibility_rule_version"] == "v1"
    assert report["source"]["quality_rule_version"] == "v1"

    counts = report["counts"]
    assert counts["papers"] == 5
    assert counts["versions"] == 6
    assert counts["recalled_versions"] == 5
    assert counts["pre_analysis_eligible_versions"] == 3
    assert counts["manifest_entries"] == 3
    assert counts["analyzed_papers"] == 2
    assert counts["curated_records"] == 2
    assert sum(counts["final_outcome_counts"].values()) == 6
    assert counts["final_outcome_counts"] == {
        "pre_analysis_eligible": 3,
        "identity_conflict": 0,
        "identity_unverified": 3,
        "pre_analysis_ineligible": 0,
    }
    assert sum(counts["lookup_status_counts"].values()) == 6
    assert counts["lookup_status_counts"] == {
        "found": 4,
        "not_found": 2,
        "unresolved": 0,
    }
    assert counts["job_status_counts"] == {
        "PENDING": 1,
        "PROCESSING": 1,
        "SUCCEEDED": 1,
        "RETRY_WAIT": 1,
        "DEFERRED_QUOTA": 1,
        "FAILED": 1,
        "SUPERSEDED": 1,
    }
    assert report["reconciliation"]["papers"]["distinct_papers"] == 5
    assert report["reconciliation"]["papers"]["versions"] == 6
    assert report["reconciliation"]["papers"]["categories"]["cs.LG"] == 5
    assert report["reconciliation"]["papers"]["categories"]["cs.AI"] == 1
    assert report["reconciliation"]["jobs"]["total"] == 7
    assert report["reconciliation"]["jobs"]["latest_version_jobs"] == 6
    assert len(report["reconciliation"]["jobs"]["identities"]) == 7
    assert report["reconciliation"]["results"]["total"] == 3
    assert report["reconciliation"]["evidence"][
        "repository_declarations_scoped"
    ] == 1
    assert report["reconciliation"]["evidence"][
        "repository_observations_scoped"
    ] == 1
    validation = report["reconciliation"]["validation"]
    assert validation["consistent"] is True
    assert validation["snapshot_unmodified"] is True
    assert validation["final_outcomes_total"] == 6
    assert validation["lookup_total"] == 6
    assert validation["manifest_entries"] == 3

    by_id = {paper["arxiv_id"]: paper for paper in report["papers"]}
    assert list(by_id) == [
        "2605.50001",
        "2605.50002",
        "2605.50003",
        "2605.50004",
        "2605.50005",
    ]
    assert by_id["2605.50001"]["categories"] == ["cs.LG", "cs.AI"]
    assert len(by_id["2605.50002"]["versions"]) == 2
    assert by_id["2605.50002"]["latest_version"] == 2
    p1_version = by_id["2605.50001"]["versions"][0]
    assert p1_version["final_outcome"] == "pre_analysis_eligible"
    assert p1_version["manifest_member"] is True
    assert len(p1_version["repository_declarations"]) == 1
    assert len(p1_version["repository_observations"]) == 1
    assert p1_version["repository_declarations"][0]["repo_key"] == (
        "dao-ailab/flash-attention"
    )
    # Later negative refresh supersedes earlier verified resolution.
    p3_version = by_id["2605.50003"]["versions"][0]
    assert p3_version["final_outcome"] == "identity_unverified"
    assert p3_version["manifest_member"] is False
    # Ambiguous name remains a recall candidate; unknown name is an observed non-candidate.
    p4_version = by_id["2605.50004"]["versions"][0]
    assert p4_version["recall"]["is_candidate"] is True
    assert any(
        "ambiguous" in reason for reason in p4_version["recall"]["reasons"]
    )
    p5_version = by_id["2605.50005"]["versions"][0]
    assert p5_version["recall"]["is_candidate"] is False
    assert p5_version["lookup"]["status"] == "not_found"
    sample = report["non_candidate_sample"]
    assert sample["available"] is True
    assert sample["recall_estimate_available"] is True
    assert sample["requested"] == 20
    assert sample["observed_non_candidates"] == 1
    assert sample["sampled"] == 1
    assert sample["shortfall"] == 19
    assert sample["sample"] == [
        {
            "arxiv_id": "2605.50005",
            "version": 1,
            "paper_date": "2026-12-10",
            "lookup_status": "not_found",
            "final_outcome": "identity_unverified",
            "identity_status": "identity_unverified",
        }
    ]
    assert report["evidence_availability"]["denominator_versions"] == 6
    assert report["evidence_availability"]["versions_with_verified_metadata"] == 6
    assert report["evidence_availability"]["versions_with_resolution"] == 6
    assert report["evidence_availability"]["lookup_unresolved"] == 0

    manifest = json.loads(run.manifest_path.read_text(encoding="utf-8"))
    assert [entry["arxiv_id"] for entry in manifest["entries"]] == [
        "2605.50001",
        "2605.50002",
        "2605.50002",
    ]
    assert [entry["version"] for entry in manifest["entries"]] == [1, 1, 2]
    assert {entry["analysis_profile"] for entry in manifest["entries"]} == {PROFILE}
    for entry in manifest["entries"]:
        assert entry["registry_snapshot_id"] == REGISTRY.snapshot_id
        assert entry["metadata_observation_fingerprint"].startswith("sha256:")
        assert entry["resolution_fingerprint"].startswith("sha256:")
    assert [
        record["arxiv_id"] for record in run.curated_records
    ] == ["2605.50001", "2605.50002"]
    assert [record["quality_rank"] for record in run.curated_records] == [1, 2]
    assert sorted(path.name for path in (tmp_path / "out").iterdir()) == [
        "curated.jsonl",
        "manifest.json",
        "report.json",
    ]


def test_snapshot_reruns_byte_identical_and_manifest_applies_to_copy(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)
    before_snapshot = snapshot_path.read_bytes()
    before_registry = {
        path.name: path.read_bytes() for path in REGISTRY_PATH.iterdir() if path.is_file()
    }
    first = _run_snapshot(tmp_path, snapshot_path, output_name="r1")
    second = _run_snapshot(tmp_path, snapshot_path, output_name="r2")
    for name in ("report.json", "manifest.json", "curated.jsonl"):
        assert (tmp_path / "r1" / name).read_bytes() == (
            tmp_path / "r2" / name
        ).read_bytes()
    assert first.report == second.report
    assert snapshot_path.read_bytes() == before_snapshot
    for name, content in before_registry.items():
        assert (REGISTRY_PATH / name).read_bytes() == content

    copy_path = tmp_path / "disposable_copy.sqlite3"
    shutil.copy2(snapshot_path, copy_path)
    connection = sqlite3.connect(str(copy_path), isolation_level=None)
    connection.row_factory = sqlite3.Row
    try:
        result = apply_authorization_manifest(
            connection,
            first.manifest_path,
            now_ms=CUTOFF_MS,
            registry=REGISTRY,
        )
        assert result == {"members_inserted": 3, "members_total": 3}
        members = connection.execute(
            """SELECT arxiv_id, version FROM quality_authorization_members
               ORDER BY arxiv_id, version"""
        ).fetchall()
        assert [(row["arxiv_id"], row["version"]) for row in members] == [
            ("2605.50001", 1),
            ("2605.50002", 1),
            ("2605.50002", 2),
        ]
        replay = apply_authorization_manifest(
            connection,
            first.manifest_path,
            now_ms=CUTOFF_MS + 1,
            registry=REGISTRY,
        )
        assert replay == {"members_inserted": 0, "members_total": 3}
    finally:
        connection.close()


def test_snapshot_rejects_missing_unsupported_malformed_and_inconsistent_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing = tmp_path / "missing.sqlite3"
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(tmp_path, missing, output_name="missing-out")
    assert exc_info.value.code == "missing_snapshot"
    assert not (tmp_path / "missing-out").exists()

    snapshot_path, _ = build_snapshot_fixture(tmp_path)

    def copy_variant(name: str, sql: str) -> Path:
        variant = tmp_path / f"{name}.sqlite3"
        shutil.copy2(snapshot_path, variant)
        raw = sqlite3.connect(str(variant))
        try:
            raw.executescript(sql)
            raw.commit()
        finally:
            raw.close()
        return variant

    unsupported = copy_variant(
        "unsupported", "UPDATE schema_meta SET value='5' WHERE key='target_schema_version';"
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(tmp_path, unsupported, output_name="unsupported-out")
    assert exc_info.value.code == "unsupported_snapshot_schema"
    assert not (tmp_path / "unsupported-out").exists()

    malformed = copy_variant(
        "malformed",
        """UPDATE paper_versions SET authors_json='{bad json'
           WHERE arxiv_id='2605.50005' AND version=1;""",
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(tmp_path, malformed, output_name="malformed-out")
    assert exc_info.value.code == "malformed_snapshot_metadata"
    assert not (tmp_path / "malformed-out").exists()

    inconsistent = copy_variant(
        "inconsistent",
        """UPDATE papers SET latest_version=99
           WHERE arxiv_id='2605.50005';""",
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(tmp_path, inconsistent, output_name="inconsistent-out")
    assert exc_info.value.code == "inconsistent_snapshot"
    assert not (tmp_path / "inconsistent-out").exists()

    orphan_job = copy_variant(
        "orphan_job",
        """INSERT INTO analysis_jobs (
               arxiv_id, version, analysis_profile, status, created_at
           ) VALUES ('2605.50005', 9, 'current', 'PENDING', 1000);""",
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(tmp_path, orphan_job, output_name="orphan-out")
    assert exc_info.value.code == "inconsistent_snapshot"
    assert not (tmp_path / "orphan-out").exists()

    empty_cache = copy_variant(
        "empty_cache",
        """DELETE FROM quality_authorization_members;
           DELETE FROM quality_authorization_batches;
           DELETE FROM quality_identity_resolutions;
           DELETE FROM quality_identity_observations;""",
    )
    empty_run = _run_snapshot(tmp_path, empty_cache, output_name="empty-out")
    assert empty_run.manifest["entries"] == []
    assert empty_run.report["counts"]["pre_analysis_eligible_versions"] == 0
    assert empty_run.report["counts"]["lookup_status_counts"] == {
        "found": 0,
        "not_found": 0,
        "unresolved": 6,
    }
    assert empty_run.report["non_candidate_sample"]["available"] is False
    assert (
        empty_run.report["non_candidate_sample"]["recall_estimate_available"]
        is False
    )
    assert (
        empty_run.report["non_candidate_sample"]["reason"]
        == "no_observed_evidence"
    )
    assert empty_run.report["non_candidate_sample"]["shortfall"] == 20

    # Stale positive: removing evidence for an otherwise eligible row must exclude it.
    stale_positive = copy_variant(
        "stale_positive",
        """DELETE FROM quality_identity_observations
           WHERE arxiv_id='2605.50001';""",
    )
    stale_run = _run_snapshot(tmp_path, stale_positive, output_name="stale-out")
    assert [entry["arxiv_id"] for entry in stale_run.manifest["entries"]] == [
        "2605.50002",
        "2605.50002",
    ]
    stale_paper = next(
        paper
        for paper in stale_run.report["papers"]
        if paper["arxiv_id"] == "2605.50001"
    )
    version = stale_paper["versions"][0]
    assert version["manifest_member"] is False
    assert version["eligibility"]["pre_analysis_eligible"] is False
    assert "resolution_evidence_unavailable" in version["eligibility"]["reasons"]


def test_snapshot_cli_runs_under_preimport_isolation_guards(tmp_path: Path) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)
    before = snapshot_path.read_bytes()
    production_store = tmp_path / "production-store"
    cli_out = tmp_path / "cli-out"
    guard = """
import builtins
import socket
import sys
import urllib.request
def forbidden(*args, **kwargs):
    raise AssertionError("external, production, queue or LLM access is forbidden")
socket.create_connection = forbidden
urllib.request.urlopen = forbidden
original_import = builtins.__import__
def guarded_import(name, *args, **kwargs):
    blocked = (
        name == "ai" or name.startswith("ai.")
        or name == "consumer" or name.startswith("consumer.")
        or name == "publisher" or name.startswith("publisher.")
        or name == "storage.db" or name == "storage.config"
        or name == "quality.collector"
    )
    if blocked:
        forbidden()
    return original_import(name, *args, **kwargs)
builtins.__import__ = guarded_import
import quality.screening as screening
raise SystemExit(screening.main(sys.argv[1:]))
"""
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPO_ROOT),
        "ARXIV_STORE_DIR": str(production_store),
    }
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            guard,
            "--snapshot",
            str(snapshot_path),
            "--registry",
            str(REGISTRY_PATH),
            "--start-date",
            START_DATE,
            "--end-date",
            END_DATE,
            "--profile",
            PROFILE,
            "--cutoff-ms",
            str(CUTOFF_MS),
            "--output-dir",
            str(cli_out),
            "--non-candidate-sample-size",
            "3",
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert snapshot_path.read_bytes() == before
    assert not production_store.exists()
    assert sorted(path.name for path in cli_out.iterdir()) == [
        "curated.jsonl",
        "manifest.json",
        "report.json",
    ]
    report = json.loads((cli_out / "report.json").read_text(encoding="utf-8"))
    assert report["non_candidate_sample"]["requested"] == 3
    assert report["non_candidate_sample"]["shortfall"] == 2
    assert report["non_candidate_sample"]["sampled"] == 1
    # Fixture CLI still works and still rejects a default store access.
    fixture_out = tmp_path / "fixture-out"
    completed_fixture = subprocess.run(
        [
            sys.executable,
            "-c",
            guard,
            "--fixture",
            str(REPO_ROOT / "tests" / "fixtures" / "screening_v1" / "fixture.json"),
            "--registry",
            str(REGISTRY_PATH),
            "--start-date",
            "2026-12-10",
            "--end-date",
            "2026-12-11",
            "--profile",
            "current",
            "--cutoff-ms",
            "1000",
            "--output-dir",
            str(fixture_out),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed_fixture.returncode == 0, completed_fixture.stderr
    assert not production_store.exists()
