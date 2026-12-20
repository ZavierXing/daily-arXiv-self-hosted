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


def _copy_variant(tmp_path: Path, snapshot_path: Path, name: str, sql: str) -> Path:
    variant = tmp_path / f"{name}.sqlite3"
    shutil.copy2(snapshot_path, variant)
    raw = sqlite3.connect(str(variant))
    try:
        raw.executescript(sql)
        raw.commit()
    finally:
        raw.close()
    return variant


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
        "incomplete": 0,
        "mismatched": 0,
        "unavailable": 0,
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
    assert sample["recall_estimate_available"] is False
    assert sample["requested"] == 20
    assert sample["non_candidate_versions"] == 1
    assert sample["observed_non_candidates"] == 1
    assert sample["unretrieved_non_candidates"] == 1
    assert sample["unresolved_non_candidates"] == 0
    assert sample["sampled"] == 1
    assert sample["retrieved_sampled"] == 0
    assert sample["labeled_sampled"] == 0
    assert sample["shortfall"] == 19
    assert sample["reason"] == "insufficient_observed_non_candidates"
    assert sample["sample"] == [
        {
            "arxiv_id": "2605.50005",
            "version": 1,
            "paper_date": "2026-12-10",
            "lookup_status": "not_found",
            "outcome_status": "not_found",
            "evidence_status": "not_found",
            "retrieved_evidence": False,
            "sufficient_label": False,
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
        "incomplete": 0,
        "mismatched": 0,
        "unavailable": 0,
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

def test_snapshot_rejects_pending_wal_and_accepts_standalone_backup(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)
    writer = sqlite3.connect(str(snapshot_path))
    try:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute(
            "DELETE FROM quality_identity_observations WHERE arxiv_id='2605.50001'"
        )
        writer.commit()
        wal_path = Path(str(snapshot_path) + "-wal")
        assert wal_path.exists() and wal_path.stat().st_size > 0
        main_before = snapshot_path.read_bytes()
        wal_before = wal_path.read_bytes()
        with pytest.raises(ScreeningInputError) as exc_info:
            _run_snapshot(tmp_path, snapshot_path, output_name="wal-out")
        assert exc_info.value.code == "snapshot_not_self_contained"
        assert "standalone SQLite backup" in str(exc_info.value)
        assert not (tmp_path / "wal-out").exists()
        assert snapshot_path.read_bytes() == main_before
        assert wal_path.read_bytes() == wal_before

        backup_path = tmp_path / "standalone_backup.sqlite3"
        target = sqlite3.connect(str(backup_path))
        try:
            writer.backup(target)
        finally:
            target.close()
    finally:
        writer.close()
    backup_run = _run_snapshot(tmp_path, backup_path, output_name="backup-out")
    assert [entry["arxiv_id"] for entry in backup_run.manifest["entries"]] == [
        "2605.50002",
        "2605.50002",
    ]
    assert backup_run.report["reconciliation"]["validation"]["consistent"] is True
    backup_sidecar = Path(str(backup_path) + "-wal")
    assert not backup_sidecar.exists() or backup_sidecar.stat().st_size == 0

    # A pending recovery journal sidecar is likewise rejected untouched.
    journal_db = tmp_path / "pending_journal.sqlite3"
    shutil.copy2(snapshot_path, journal_db)
    journal_sidecar = Path(str(journal_db) + "-journal")
    journal_sidecar.write_bytes(b"pending recovery journal")
    journal_before = journal_db.read_bytes()
    sidecar_before = journal_sidecar.read_bytes()
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(tmp_path, journal_db, output_name="journal-out")
    assert exc_info.value.code == "snapshot_not_self_contained"
    assert "standalone SQLite backup" in str(exc_info.value)
    assert not (tmp_path / "journal-out").exists()
    assert journal_db.read_bytes() == journal_before
    assert journal_sidecar.read_bytes() == sidecar_before


def test_snapshot_unresolved_partial_and_attempt_reconciliation(
    tmp_path: Path,
) -> None:
    from storage.schema import dumps_json_strict

    snapshot_path, _ = build_snapshot_fixture(tmp_path)

    # Resolution rows alone do not count as observed evidence or samples.
    observations_deleted = _copy_variant(
        tmp_path,
        snapshot_path,
        "obs_deleted",
        "DELETE FROM quality_identity_observations;",
    )
    deleted_run = _run_snapshot(tmp_path, observations_deleted, output_name="obs-del-out")
    assert deleted_run.manifest["entries"] == []
    assert deleted_run.report["counts"]["lookup_status_counts"] == {
        "found": 0,
        "not_found": 0,
        "incomplete": 0,
        "mismatched": 0,
        "unavailable": 0,
        "unresolved": 6,
    }
    assert deleted_run.report["evidence_availability"][
        "versions_with_resolution"
    ] == 6
    assert deleted_run.report["evidence_availability"][
        "versions_with_identity_evidence"
    ] == 0
    sample = deleted_run.report["non_candidate_sample"]
    assert sample["available"] is False
    assert sample["recall_estimate_available"] is False
    assert sample["non_candidate_versions"] == 1
    assert sample["observed_non_candidates"] == 0
    assert sample["unretrieved_non_candidates"] == 0
    assert sample["unresolved_non_candidates"] == 1
    assert sample["sampled"] == 0
    assert sample["retrieved_sampled"] == 0
    assert sample["reason"] == "no_observed_evidence"
    for paper in deleted_run.report["papers"]:
        for version in paper["versions"]:
            assert version["eligibility"]["resolution_id"] is not None
            assert version["lookup"]["status"] == "unresolved"
            assert version["lookup"]["attempted"] is False

    # Empty partial response is incomplete (zero Works), not found.
    partial_payload = {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_observation_fingerprint": (
            auth_base.qi.metadata_observation_fingerprint(
                _p5_metadata(snapshot_path)
            )
        ),
        "metadata_observation_id": _p5_observation_id(snapshot_path),
        "metadata_doi": None,
        "requested_arxiv_id": "2605.50005",
        "requested_version": 1,
        "requested_doi": auth_base.canonical_arxiv_doi("2605.50005"),
        "outcome_status": "partial",
        "outcome_reason": "incomplete_results",
        "observations": [],
    }
    # metadata_observation_id points at the metadata observation, not the identity row.
    partial_payload["metadata_observation_id"] = _p5_metadata_observation_id(
        snapshot_path
    )
    p5_fp = base_metadata_fp_for(snapshot_path)
    partial_payload["metadata_observation_fingerprint"] = p5_fp
    partial_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "partial_incomplete",
        "DROP TRIGGER trg_q_identity_obs_immutable; "
        "UPDATE quality_identity_observations SET normalized_payload_json = "
        "'" + dumps_json_strict(partial_payload).replace("'", "''") + "' "
        "WHERE arxiv_id='2605.50005';",
    )
    partial_run = _run_snapshot(tmp_path, partial_variant, output_name="partial-out")
    p5_version = next(
        paper for paper in partial_run.report["papers"] if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert p5_version["lookup"]["status"] == "incomplete"
    assert p5_version["lookup"]["outcome_status"] == "partial"
    assert p5_version["lookup"]["works"] == 0
    assert p5_version["lookup"]["attempted"] is True
    assert p5_version["manifest_member"] is False
    assert p5_version["eligibility"]["resolution_id"] is not None
    assert partial_run.report["counts"]["lookup_status_counts"] == {
        "found": 4,
        "not_found": 1,
        "incomplete": 1,
        "mismatched": 0,
        "unavailable": 0,
        "unresolved": 0,
    }
    assert partial_run.report["non_candidate_sample"]["denominator_versions"] == 6
    partial_sample = partial_run.report["non_candidate_sample"]
    assert partial_sample["observed_non_candidates"] == 1
    assert partial_sample["unretrieved_non_candidates"] == 1
    assert partial_sample["sampled"] == 1
    assert partial_sample["retrieved_sampled"] == 0
    assert partial_sample["labeled_sampled"] == 0
    assert partial_sample["shortfall"] == 19
    assert partial_sample["sample"][0]["retrieved_evidence"] is False
    assert partial_sample["sample"][0]["sufficient_label"] is False
    assert partial_sample["recall_estimate_available"] is False
    small_partial = _run_snapshot(
        tmp_path,
        partial_variant,
        output_name="partial-small-out",
        non_candidate_sample_size=1,
    )
    assert small_partial.report["non_candidate_sample"]["shortfall"] == 0
    assert (
        small_partial.report["non_candidate_sample"]["recall_estimate_available"]
        is False
    )
    assert (
        small_partial.report["non_candidate_sample"]["reason"]
        == "insufficient_retrieved_evidence"
    )

    # Failed attempt without a response remains visible and provider tokens reconcile.
    attempt_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "attempts",
        """DELETE FROM quality_identity_observations WHERE arxiv_id='2605.50005';
           INSERT INTO quality_identity_provider_state (
               provider, health, revision, updated_at
           ) VALUES ('openalex', 'ok', 0, 1000);
           INSERT INTO quality_identity_provider_attempts (
               provider, fetch_token, outcome, error_class, received_at, revision
           ) VALUES ('openalex', 777, 'timeout', 'timeout', 1200, 777),
                    ('openalex', 888, 'server_error', 'server_error', 1200, 888);
           INSERT INTO quality_identity_candidate_attempts (
               provider, arxiv_id, version, metadata_observation_fingerprint,
               attempts, last_fetch_token, last_outcome, last_error_class,
               last_attempt_at, retry_at, terminal, updated_at
           ) SELECT 'openalex', '2605.50005', 1,
                    metadata_observation_fingerprint, 1, 777, 'timeout',
                    'timeout', 1200, 1300, 1, 1200
             FROM quality_identity_resolutions
             WHERE arxiv_id='2605.50005';""",
    )
    attempt_run = _run_snapshot(tmp_path, attempt_variant, output_name="attempt-out")
    p5_attempt = next(
        paper for paper in attempt_run.report["papers"] if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert p5_attempt["lookup"]["status"] == "unresolved"
    assert p5_attempt["lookup"]["attempted"] is True
    assert p5_attempt["lookup"]["attempt_records"] == 2
    sources = [entry["source"] for entry in p5_attempt["attempts"]]
    assert sources == ["candidate_attempt", "provider_attempt"]
    assert p5_attempt["attempts"][0]["attribution"] == "unmapped_token"
    assert p5_attempt["attempts"][0]["last_outcome"] == "timeout"
    assert p5_attempt["attempts"][1]["fetch_token"] == 777
    attempts = attempt_run.report["reconciliation"]["attempts"]
    assert attempts["candidate_attempt_rows"] == 1
    assert attempts["candidate_attempts_total"] == 1
    assert attempts["candidate_outcomes"] == {"timeout": 1}
    assert attempts["failed_attempts_without_observation"] == 1
    assert attempts["failed_provider_attempts_without_observation"] == 1
    assert attempts["provider_attempts_total_as_of_cutoff"] == 2
    assert attempts["provider_attempts_scoped"] == 2
    assert attempts["provider_attempts_out_of_interval"] == 0
    assert (
        attempts["provider_attempts_scoped"]
        == attempts["provider_attempts_attributed"]
        + attempts["provider_attempts_unattributed"]
    )
    assert (
        attempts["provider_attempts_total_as_of_cutoff"]
        == attempts["provider_attempts_scoped"]
        + attempts["provider_attempts_out_of_interval"]
    )
    assert attempts["provider_attempts_attributed"] == 1
    assert attempts["provider_attempts_unattributed"] == 1
    assert attempts["unattributed_provider_tokens"] == [888]
    assert attempts["unattributed_provider_attempts"] == [
        {
            "provider": "openalex",
            "fetch_token": 888,
            "outcome": "server_error",
            "received_at": 1200,
            "reason": "no_matching_attempt_context",
        }
    ]
    assert attempt_run.report["counts"]["lookup_status_counts"][
        "unresolved"
    ] == 1
    assert [entry["arxiv_id"] for entry in attempt_run.manifest["entries"]] == [
        "2605.50001",
        "2605.50002",
        "2605.50002",
    ]

    # No-attempt control stays distinct from failed attempts.
    no_attempt_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "no_attempt",
        """DELETE FROM quality_identity_observations WHERE arxiv_id='2605.50005';
           DELETE FROM quality_identity_resolutions WHERE arxiv_id='2605.50005';""",
    )
    no_attempt = _run_snapshot(
        tmp_path, no_attempt_variant, output_name="no-attempt-out"
    )
    p5_none = next(
        paper for paper in no_attempt.report["papers"] if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert p5_none["lookup"]["attempted"] is False
    assert p5_none["attempts"] == []
    assert no_attempt.report["reconciliation"]["attempts"][
        "candidate_attempt_rows"
    ] == 0

    # A newer negative observation refresh supersedes the verified resolution.
    p1_metadata = _paper_metadata(snapshot_path, "2605.50001", 1)
    p1_refresh_payload = {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_observation_fingerprint": (
            auth_base.qi.metadata_observation_fingerprint(p1_metadata)
        ),
        "metadata_observation_id": p1_metadata.observation_id,
        "metadata_doi": p1_metadata.doi,
        "requested_arxiv_id": "2605.50001",
        "requested_version": 1,
        "requested_doi": auth_base.canonical_arxiv_doi("2605.50001"),
        "outcome_status": "not_found",
        "outcome_reason": "not_found",
        "observations": [],
    }
    refresh_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "refresh",
        "INSERT INTO quality_identity_observations ("
        "arxiv_id, version, provider, fetch_token, observed_at, source, "
        "source_version, identity_provenance, normalized_payload_json"
        ") SELECT arxiv_id, version, provider, 50, 1500, source, "
        "source_version, identity_provenance, '"
        + dumps_json_strict(p1_refresh_payload).replace("'", "''")
        + "' FROM quality_identity_observations "
        "WHERE arxiv_id='2605.50001';",
    )
    refresh_run = _run_snapshot(tmp_path, refresh_variant, output_name="refresh-out")
    refreshed = next(
        paper for paper in refresh_run.report["papers"] if paper["arxiv_id"] == "2605.50001"
    )["versions"][0]
    assert refreshed["lookup"]["status"] == "not_found"
    assert refreshed["lookup"]["outcome_status"] == "not_found"
    assert refreshed["lookup"]["works"] == 0
    assert refreshed["lookup"]["attempted"] is True
    assert refreshed["eligibility"]["pre_analysis_eligible"] is False
    assert refreshed["eligibility"]["resolution_id"] is not None
    assert "resolution_evidence_mismatch" in refreshed["eligibility"]["reasons"]
    assert [entry["arxiv_id"] for entry in refresh_run.manifest["entries"]] == [
        "2605.50002",
        "2605.50002",
    ]

    # An unavailable observation stays distinct and never contributes evidence.
    unavailable_payload = dict(partial_payload)
    unavailable_payload["metadata_observation_fingerprint"] = "sha256:" + "0" * 64
    unavailable_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "unavailable_obs",
        "DROP TRIGGER trg_q_identity_obs_immutable; "
        "UPDATE quality_identity_observations SET normalized_payload_json='"
        + dumps_json_strict(unavailable_payload).replace("'", "''")
        + "' WHERE arxiv_id='2605.50005';",
    )
    unavailable_run = _run_snapshot(
        tmp_path, unavailable_variant, output_name="unavailable-out"
    )
    unavailable_version = next(
        paper
        for paper in unavailable_run.report["papers"]
        if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert unavailable_version["lookup"]["status"] == "unavailable"
    assert (
        unavailable_version["lookup"]["unavailable_reason"]
        == "observation_metadata_mismatch"
    )
    assert unavailable_version["lookup"]["attempted"] is True
    assert unavailable_version["manifest_member"] is False
    assert (
        unavailable_run.report["evidence_availability"][
            "versions_with_identity_evidence"
        ]
        == 5
    )
    assert unavailable_run.report["non_candidate_sample"]["sampled"] == 0
    assert unavailable_run.report["non_candidate_sample"]["non_candidate_versions"] == 1
    assert unavailable_run.report["non_candidate_sample"]["unresolved_non_candidates"] == 1
    assert (
        unavailable_run.report["non_candidate_sample"]["recall_estimate_available"]
        is False
    )
    assert [entry["arxiv_id"] for entry in unavailable_run.manifest["entries"]] == [
        "2605.50001",
        "2605.50002",
        "2605.50002",
    ]

    # A contradictory outcome envelope is rejected before any output is created.
    contradictory_payload = dict(partial_payload)
    contradictory_payload["outcome_status"] = "found"
    contradictory_payload["outcome_reason"] = "exact_match"
    contradictory_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "contradictory_payload",
        "DROP TRIGGER trg_q_identity_obs_immutable; "
        "UPDATE quality_identity_observations SET normalized_payload_json='"
        + dumps_json_strict(contradictory_payload).replace("'", "''")
        + "' WHERE arxiv_id='2605.50005';",
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(
            tmp_path,
            contradictory_variant,
            output_name="contradictory-payload-out",
        )
    assert exc_info.value.code == "malformed_snapshot_identity_observation"
    assert not (tmp_path / "contradictory-payload-out").exists()

    # Malformed payload is rejected before any output is created.
    malformed_payload_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "malformed_payload",
        "DROP TRIGGER trg_q_identity_obs_immutable; "
        "UPDATE quality_identity_observations SET normalized_payload_json='{bad' "
        "WHERE arxiv_id='2605.50005';",
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run_snapshot(
            tmp_path, malformed_payload_variant, output_name="malformed-payload-out"
        )
    assert exc_info.value.code == "malformed_snapshot_identity_observation"
    assert not (tmp_path / "malformed-payload-out").exists()


def _paper_metadata(snapshot_path: Path, arxiv_id: str, version: int) -> Any:
    from quality.authorization import load_current_verified_metadata
    from storage.db import conn

    c = conn(db_path=snapshot_path)
    try:
        metadata = load_current_verified_metadata(c, arxiv_id, version)
        assert metadata is not None
        return metadata
    finally:
        c.close()


def _p5_metadata(snapshot_path: Path) -> Any:
    return _paper_metadata(snapshot_path, "2605.50005", 1)


def _p5_observation_id(snapshot_path: Path) -> int:
    return _p5_metadata_observation_id(snapshot_path)


def _p5_metadata_observation_id(snapshot_path: Path) -> int:
    return int(_p5_metadata(snapshot_path).observation_id)


def base_metadata_fp_for(snapshot_path: Path) -> str:
    from quality.identity import metadata_observation_fingerprint

    return metadata_observation_fingerprint(_p5_metadata(snapshot_path))


def test_snapshot_cutoff_binds_repository_evidence_and_scoring_identity(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)

    def curated_by_id(run: Any) -> dict[str, dict[str, Any]]:
        return {record["arxiv_id"]: record for record in run.curated_records}

    early = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut1050", cutoff_ms=1050
    )
    before = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut1099", cutoff_ms=1099
    )
    at_declare = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut1100", cutoff_ms=1100
    )
    before_link = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut1199", cutoff_ms=1199
    )
    at_link = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut1200", cutoff_ms=1200
    )
    two_thousand = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut2000", cutoff_ms=2000
    )
    three_thousand = _run_snapshot(
        tmp_path, snapshot_path, output_name="cut3000", cutoff_ms=3000
    )
    def p1(run: Any) -> dict[str, Any]:
        return next(
            paper for paper in run.report["papers"] if paper["arxiv_id"] == "2605.50001"
        )["versions"][0]

    assert p1(early)["repository_declarations"] == []
    assert p1(early)["repository_observations"] == []
    assert p1(before)["repository_declarations"] == []
    assert p1(before)["repository_observations"] == []
    assert len(p1(at_declare)["repository_declarations"]) == 1
    assert p1(at_declare)["repository_observations"] == []
    assert len(p1(before_link)["repository_declarations"]) == 1
    assert p1(before_link)["repository_observations"] == []
    assert len(p1(at_link)["repository_declarations"]) == 1
    assert len(p1(at_link)["repository_observations"]) == 1

    for tag, run, cutoff in (
        ("1050", early, 1050),
        ("1099", before, 1099),
        ("1100", at_declare, 1100),
        ("1199", before_link, 1199),
        ("1200", at_link, 1200),
        ("2000", two_thousand, 2000),
        ("3000", three_thousand, 3000),
    ):
        record = curated_by_id(run)["2605.50001"]
        assert record["evidence_cutoff_ms"] == cutoff, tag
        assert record["identity"]["evidence_cutoff_ms"] == cutoff, tag
        assert record["identity"]["resolution_fingerprint"] == p1(run)["eligibility"][
            "resolution_fingerprint"
        ], tag
        assert p1(run)["eligibility"]["persisted_resolution_fingerprint"].startswith(
            "sha256:"
        ), tag
        assert (
            record["identity"]["resolution_fingerprint"]
            != p1(run)["eligibility"]["persisted_resolution_fingerprint"]
        ), tag

    codes = {
        tag: curated_by_id(run)["2605.50001"]["quality_components"]["code_reproducibility"]
        for tag, run in (
            ("1050", early),
            ("1099", before),
            ("1100", at_declare),
            ("1200", at_link),
            ("2000", two_thousand),
            ("3000", three_thousand),
        )
    }
    assert codes["1050"]["state"] == "unknown"
    assert codes["1099"]["state"] == "unknown"
    assert codes["1100"]["state"] != "unknown"
    assert codes["1100"]["contribution"] < codes["1200"]["contribution"]
    assert codes["2000"] == codes["3000"]

    fp_2000 = curated_by_id(two_thousand)["2605.50001"]["input_fingerprint"]
    fp_3000 = curated_by_id(three_thousand)["2605.50001"]["input_fingerprint"]
    assert fp_2000 != fp_3000
    assert p1(two_thousand)["eligibility"]["resolution_fingerprint"] != p1(
        three_thousand
    )["eligibility"]["resolution_fingerprint"]
    assert p1(two_thousand)["eligibility"][
        "persisted_resolution_fingerprint"
    ] == p1(three_thousand)["eligibility"]["persisted_resolution_fingerprint"]

    for run, cutoff in ((two_thousand, 2000), (three_thousand, 3000)):
        copy_path = tmp_path / f"copy_{cutoff}.sqlite3"
        shutil.copy2(snapshot_path, copy_path)
        connection = sqlite3.connect(str(copy_path), isolation_level=None)
        connection.row_factory = sqlite3.Row
        try:
            result = apply_authorization_manifest(
                connection,
                run.manifest_path,
                now_ms=cutoff,
                registry=REGISTRY,
            )
            assert result == {"members_inserted": 3, "members_total": 3}
        finally:
            connection.close()


def _lookup_payload(
    snapshot_path: Path,
    arxiv_id: str,
    version: int,
    *,
    outcome_status: str,
    outcome_reason: str | None,
    observations: list[dict[str, Any]],
) -> dict[str, Any]:
    metadata = _paper_metadata(snapshot_path, arxiv_id, version)
    return {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_observation_fingerprint": (
            auth_base.qi.metadata_observation_fingerprint(metadata)
        ),
        "metadata_observation_id": metadata.observation_id,
        "metadata_doi": metadata.doi,
        "requested_arxiv_id": arxiv_id,
        "requested_version": version,
        "requested_doi": auth_base.canonical_arxiv_doi(arxiv_id),
        "outcome_status": outcome_status,
        "outcome_reason": outcome_reason,
        "observations": observations,
    }


def _replace_observation_payload_sql(
    payload: dict[str, Any], arxiv_id: str
) -> str:
    from storage.schema import dumps_json_strict

    encoded = dumps_json_strict(payload).replace("'", "''")
    return (
        "DROP TRIGGER trg_q_identity_obs_immutable; "
        f"UPDATE quality_identity_observations SET normalized_payload_json='{encoded}' "
        f"WHERE arxiv_id='{arxiv_id}';"
    )


def test_snapshot_sample_requires_retrieved_evidence_and_review_labels(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)
    one = _run_snapshot(
        tmp_path, snapshot_path, output_name="sample-one",
        non_candidate_sample_size=1,
    )
    sample = one.report["non_candidate_sample"]
    assert sample["requested"] == 1
    assert sample["non_candidate_versions"] == 1
    assert sample["observed_non_candidates"] == 1
    assert sample["unretrieved_non_candidates"] == 1
    assert sample["unresolved_non_candidates"] == 0
    assert sample["sampled"] == 1
    assert sample["retrieved_sampled"] == 0
    assert sample["labeled_sampled"] == 0
    assert sample["shortfall"] == 0
    assert sample["recall_estimate_available"] is False
    assert sample["reason"] == "insufficient_retrieved_evidence"
    assert sample["sample"][0]["retrieved_evidence"] is False
    assert sample["sample"][0]["sufficient_label"] is False

    metadata = _paper_metadata(snapshot_path, "2605.50005", 1)
    doi = auth_base.canonical_arxiv_doi("2605.50005")
    work = {
        "provider": "openalex",
        "work_id": "W50005",
        "arxiv_id": "2605.50005",
        "version": 1,
        "title": metadata.title,
        "authors": [
            {
                "name": metadata.authors[0],
                "author_id": "A9999",
                "collective": False,
                "institutions": [
                    {"openalex_id": "I1003", "name": "Princeton University"}
                ],
                "raw_affiliations": ["Princeton University"],
            }
        ],
        "linked_dois": [doi],
        "doi": doi,
        "authors_truncated": False,
    }
    found_payload = _lookup_payload(
        snapshot_path,
        "2605.50005",
        1,
        outcome_status="found",
        outcome_reason=None,
        observations=[work],
    )
    found_variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "noncandidate_found",
        _replace_observation_payload_sql(found_payload, "2605.50005"),
    )
    retrieved = _run_snapshot(
        tmp_path,
        found_variant,
        output_name="sample-found",
        non_candidate_sample_size=1,
    )
    p5 = next(
        paper
        for paper in retrieved.report["papers"]
        if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert p5["lookup"]["status"] == "found"
    assert p5["lookup"]["outcome_status"] == "found"
    assert p5["lookup"]["works"] == 1
    found_sample = retrieved.report["non_candidate_sample"]
    assert found_sample["non_candidate_versions"] == 1
    assert found_sample["observed_non_candidates"] == 1
    assert found_sample["unretrieved_non_candidates"] == 0
    assert found_sample["unresolved_non_candidates"] == 0
    assert found_sample["sampled"] == 1
    assert found_sample["retrieved_sampled"] == 1
    assert found_sample["labeled_sampled"] == 0
    assert found_sample["recall_estimate_available"] is False
    assert found_sample["reason"] == "review_labels_required"
    assert found_sample["sample"][0]["retrieved_evidence"] is True
    assert found_sample["sample"][0]["sufficient_label"] is False


def test_snapshot_future_null_timestamp_candidate_attempt_is_as_of_cutoff(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)
    variant = _copy_variant(
        tmp_path,
        snapshot_path,
        "future_candidate_attempt",
        """INSERT INTO quality_identity_candidate_attempts (
               provider, arxiv_id, version, metadata_observation_fingerprint,
               attempts, last_fetch_token, last_outcome, last_error_class,
               last_attempt_at, retry_at, terminal, updated_at
           ) SELECT 'openalex', '2605.50005', 1,
                    metadata_observation_fingerprint, 1, NULL,
                    'invalid_identifier', 'invalid_identifier', NULL, NULL,
                    1, 999999
              FROM quality_identity_resolutions
             WHERE arxiv_id='2605.50005';""",
    )
    at_cutoff = _run_snapshot(
        tmp_path, variant, output_name="future-out-2000", cutoff_ms=2000
    )
    attempts = at_cutoff.report["reconciliation"]["attempts"]
    assert attempts["candidate_attempt_rows"] == 0
    assert attempts["candidate_attempts_total"] == 0
    assert attempts["pre_request_attempts_without_token"] == 0
    p5 = next(
        paper
        for paper in at_cutoff.report["papers"]
        if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert p5["lookup"]["attempt_records"] == 0
    assert p5["attempts"] == []

    later = _run_snapshot(
        tmp_path, variant, output_name="future-out-999999", cutoff_ms=999999
    )
    later_attempts = later.report["reconciliation"]["attempts"]
    assert later_attempts["candidate_attempt_rows"] == 1
    assert later_attempts["candidate_attempts_total"] == 1
    assert later_attempts["candidate_outcomes"] == {"invalid_identifier": 1}
    assert later_attempts["pre_request_attempts_without_token"] == 1
    p5_later = next(
        paper
        for paper in later.report["papers"]
        if paper["arxiv_id"] == "2605.50005"
    )["versions"][0]
    assert p5_later["lookup"]["attempted"] is True
    assert p5_later["attempts"] == [
        {
            "source": "candidate_attempt",
            "provider": "openalex",
            "metadata_observation_fingerprint": p5_later["eligibility"][
                "metadata_observation_fingerprint"
            ],
            "attempts": 1,
            "last_fetch_token": None,
            "last_outcome": "invalid_identifier",
            "last_error_class": "invalid_identifier",
            "last_attempt_at": None,
            "retry_at": None,
            "terminal": True,
            "updated_at": 999999,
            "mapped_observation_id": None,
            "attribution": "no_provider_token",
        }
    ]


def test_snapshot_symlink_to_pending_wal_is_rejected(tmp_path: Path) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)
    real_dir = tmp_path / "wal_real"
    real_dir.mkdir()
    real_db = real_dir / "real.sqlite3"
    shutil.copy2(snapshot_path, real_db)
    writer = sqlite3.connect(str(real_db))
    try:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute(
            "DELETE FROM quality_identity_observations WHERE arxiv_id='2605.50001'"
        )
        writer.commit()
        wal_path = Path(str(real_db) + "-wal")
        assert wal_path.exists() and wal_path.stat().st_size > 0
        link_path = tmp_path / "link.sqlite3"
        link_path.symlink_to(real_db)
        main_before = real_db.read_bytes()
        wal_before = wal_path.read_bytes()
        with pytest.raises(ScreeningInputError) as exc_info:
            _run_snapshot(tmp_path, link_path, output_name="symlink-wal-out")
        assert exc_info.value.code == "snapshot_not_self_contained"
        assert "standalone SQLite backup" in str(exc_info.value)
        assert not (tmp_path / "symlink-wal-out").exists()
        assert real_db.read_bytes() == main_before
        assert wal_path.read_bytes() == wal_before
    finally:
        writer.close()


def test_snapshot_worker_backup_scopes_attempts_and_out_of_interval(
    tmp_path: Path,
) -> None:
    import test_identity_worker as worker_base
    from quality.identity_worker import run_identity_worker

    c, db_path, _ = auth_base.open_store(tmp_path, "worker_snapshot_store")
    try:
        for arxiv_id in (
            "2605.60001",
            "2605.60002",
            "2605.60003",
            "2605.60004",
        ):
            worker_base._seed_metadata(c, arxiv_id)
        with auth_base.write_tx(c):
            c.execute(
                "UPDATE papers SET paper_date='2026-12-09' WHERE arxiv_id='2605.60004'"
            )
        config = worker_base._config(max_candidate_attempts=2, max_requests=20)

        def run_once(now: int, *responses: Any) -> Any:
            transport = worker_base._QueueTransport(*responses)
            return run_identity_worker(
                c,
                REGISTRY_PATH,
                transport=transport,
                config=config,
                clock=lambda: now,
                monotonic=lambda: 0.0,
                disk_free_bytes=lambda: 1 << 30,
            )

        first = run_once(
            1500,
            worker_base._ok_response(arxiv_id="2605.60001"),
            worker_base._ok_response(arxiv_id="2605.60002", works=[]),
            TimeoutError("slow"),
        )
        assert first.requests_sent == 3
        second = run_once(3000, TimeoutError("slow"))
        assert second.requests_sent == 1
        third = run_once(
            6000, worker_base._ok_response(arxiv_id="2605.60004")
        )
        assert third.requests_sent == 1
        assert [
            (item.arxiv_id, item.outcome, item.fetch_token)
            for item in third.outcomes
            if item.fetch_token
        ] == [
            ("2605.60003", "candidate_terminal", 4),
            ("2605.60004", "found", 5),
        ]
    finally:
        c.close()
    snapshot_path = tmp_path / "worker_snapshot.sqlite3"
    source = sqlite3.connect(str(db_path))
    target = sqlite3.connect(str(snapshot_path))
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    run = _run_snapshot(
        tmp_path, snapshot_path, output_name="worker-snap-out", cutoff_ms=10000
    )
    attempts = run.report["reconciliation"]["attempts"]
    assert attempts["provider_attempts_total_as_of_cutoff"] == 5
    assert attempts["provider_attempts_scoped"] == 4
    assert attempts["provider_attempts_out_of_interval"] == 1
    assert attempts["provider_attempts_attributed"] == 3
    assert attempts["provider_attempts_unattributed"] == 1
    assert (
        attempts["provider_attempts_scoped"]
        == attempts["provider_attempts_attributed"]
        + attempts["provider_attempts_unattributed"]
    )
    assert (
        attempts["provider_attempts_total_as_of_cutoff"]
        == attempts["provider_attempts_scoped"]
        + attempts["provider_attempts_out_of_interval"]
    )
    assert attempts["unattributed_provider_tokens"] == [3]
    assert attempts["unattributed_provider_attempts"] == [
        {
            "provider": "openalex",
            "fetch_token": 3,
            "outcome": "timeout",
            "received_at": 1500,
            "reason": "no_matching_attempt_context",
        }
    ]
    assert attempts["candidate_attempt_rows"] == 1
    assert attempts["candidate_attempts_total"] == 2
    assert attempts["failed_provider_attempts_without_observation"] == 1
    by_id = {paper["arxiv_id"]: paper for paper in run.report["papers"]}
    assert list(by_id) == ["2605.60001", "2605.60002", "2605.60003"]
    p3_attempts = by_id["2605.60003"]["versions"][0]["attempts"]
    assert [item["source"] for item in p3_attempts] == [
        "candidate_attempt",
        "provider_attempt",
    ]
    assert p3_attempts[0]["last_fetch_token"] == 4
    assert p3_attempts[1]["fetch_token"] == 4
    assert p3_attempts[1]["mapped_observation_id"] is None
    assert [entry["arxiv_id"] for entry in run.manifest["entries"]] == [
        "2605.60001"
    ]


def test_snapshot_repository_provenance_ended_association_and_time_boundaries(
    tmp_path: Path,
) -> None:
    snapshot_path, _ = build_snapshot_fixture(tmp_path)

    def p1_code(run: Any) -> dict[str, Any]:
        record = next(
            item for item in run.curated_records if item["arxiv_id"] == "2605.50001"
        )
        return record["quality_components"]["code_reproducibility"]

    def p1_version(run: Any) -> dict[str, Any]:
        paper = next(
            paper
            for paper in run.report["papers"]
            if paper["arxiv_id"] == "2605.50001"
        )
        return paper["versions"][0]

    legacy = _copy_variant(
        tmp_path,
        snapshot_path,
        "repo_legacy_provenance",
        """UPDATE quality_repository_declarations
              SET declaration_provenance='legacy_unverified'
            WHERE arxiv_id='2605.50001';
           UPDATE quality_repository_associations
              SET declaration_provenance='legacy_unverified'
            WHERE arxiv_id='2605.50001';""",
    )
    legacy_run = _run_snapshot(tmp_path, legacy, output_name="repo-legacy-out")
    legacy_code = p1_code(legacy_run)
    assert legacy_code["state"] == "unknown"
    assert legacy_code["contribution"] == 0.0
    legacy_version = p1_version(legacy_run)
    assert legacy_version["repository_declarations"][0][
        "declaration_provenance"
    ] == "legacy_unverified"
    assert legacy_version["repository_observations"][0][
        "declaration_provenance"
    ] == "legacy_unverified"

    metadata_legacy = _copy_variant(
        tmp_path,
        snapshot_path,
        "repo_metadata_legacy",
        """INSERT INTO quality_arxiv_metadata_observations (
               arxiv_id, version, comments, journal_ref, doi, observed_at,
               source, source_version, fetch_token, revision,
               identity_provenance
           ) SELECT arxiv_id, version, comments, journal_ref, doi, observed_at,
                    source, source_version, 0, revision, 'legacy_unverified'
              FROM quality_arxiv_metadata_observations
             WHERE arxiv_id='2605.50001' AND fetch_token=1;
           UPDATE quality_repository_declarations
              SET observation_id=(
                  SELECT observation_id
                    FROM quality_arxiv_metadata_observations
                   WHERE arxiv_id='2605.50001' AND fetch_token=0
              )
            WHERE arxiv_id='2605.50001';
           UPDATE quality_repository_associations
              SET started_observation_id=(
                  SELECT observation_id
                    FROM quality_arxiv_metadata_observations
                   WHERE arxiv_id='2605.50001' AND fetch_token=0
              )
            WHERE arxiv_id='2605.50001';""",
    )
    metadata_legacy_run = _run_snapshot(
        tmp_path, metadata_legacy, output_name="repo-meta-legacy-out"
    )
    assert p1_code(metadata_legacy_run)["contribution"] == 0.0
    meta_version = p1_version(metadata_legacy_run)
    assert meta_version["repository_declarations"][0][
        "metadata_identity_provenance"
    ] == "legacy_unverified"

    ended = _copy_variant(
        tmp_path,
        snapshot_path,
        "repo_ended_association",
        """UPDATE quality_repository_associations
              SET ended_at=1500
            WHERE arxiv_id='2605.50001';""",
    )
    before_end = _run_snapshot(
        tmp_path, ended, output_name="repo-before-end", cutoff_ms=1400
    )
    before_code = p1_code(before_end)
    assert before_code["state"] == "known"
    assert before_code["contribution"] == 10.0
    at_end = _run_snapshot(
        tmp_path, ended, output_name="repo-at-end", cutoff_ms=1500
    )
    assert p1_version(at_end)["repository_observations"] == []
    at_code = p1_code(at_end)
    assert at_code["state"] == "unknown"
    assert at_code["contribution"] == 0.0
    after_end = _run_snapshot(
        tmp_path, ended, output_name="repo-after-end", cutoff_ms=1600
    )
    assert p1_version(after_end)["repository_observations"] == []
    assert p1_code(after_end)["state"] == "unknown"
    assert p1_code(after_end)["contribution"] == 0.0

    link_boundary = _copy_variant(
        tmp_path,
        snapshot_path,
        "repo_observed_linked",
        """UPDATE quality_repository_observations
              SET observed_at=1150
            WHERE repo_key='dao-ailab/flash-attention';
           UPDATE quality_repository_association_observations
              SET linked_at=1250
            WHERE association_id IN (
                SELECT association_id FROM quality_repository_associations
                 WHERE arxiv_id='2605.50001'
            );""",
    )
    before_link = _run_snapshot(
        tmp_path, link_boundary, output_name="repo-before-link",
        cutoff_ms=1249,
    )
    assert p1_version(before_link)["repository_observations"] == []
    assert p1_code(before_link)["contribution"] == 2.5
    at_link = _run_snapshot(
        tmp_path, link_boundary, output_name="repo-at-link",
        cutoff_ms=1250,
    )
    assert len(p1_version(at_link)["repository_observations"]) == 1
    assert p1_code(at_link)["contribution"] == 10.0

    observed_after = _copy_variant(
        tmp_path,
        snapshot_path,
        "repo_observed_after",
        """UPDATE quality_repository_observations
              SET observed_at=1300
            WHERE repo_key='dao-ailab/flash-attention';
           UPDATE quality_repository_association_observations
              SET linked_at=1250
            WHERE association_id IN (
                SELECT association_id FROM quality_repository_associations
                 WHERE arxiv_id='2605.50001'
            );""",
    )
    before_observation = _run_snapshot(
        tmp_path, observed_after, output_name="repo-before-observed",
        cutoff_ms=1299,
    )
    assert p1_version(before_observation)["repository_observations"] == []
    assert p1_code(before_observation)["contribution"] == 2.5
    at_observation = _run_snapshot(
        tmp_path, observed_after, output_name="repo-at-observed",
        cutoff_ms=1300,
    )
    assert len(p1_version(at_observation)["repository_observations"]) == 1
    assert p1_code(at_observation)["contribution"] == 10.0

    non_arxiv_metadata = _copy_variant(
        tmp_path,
        snapshot_path,
        "repo_non_arxiv_metadata",
        """INSERT INTO quality_arxiv_metadata_observations (
               arxiv_id, version, comments, journal_ref, doi, observed_at,
               source, source_version, fetch_token, revision,
               identity_provenance
           ) SELECT arxiv_id, version, comments, journal_ref, doi, observed_at,
                    'other', source_version, 2, revision, 'verified_exact'
              FROM quality_arxiv_metadata_observations
             WHERE arxiv_id='2605.50001' AND fetch_token=1;""",
    )
    arxiv_source_run = _run_snapshot(
        tmp_path, non_arxiv_metadata, output_name="repo-arxiv-source-out"
    )
    selected_metadata = p1_version(arxiv_source_run)["metadata_observation"]
    assert selected_metadata["source"] == "arxiv"
    assert selected_metadata["fetch_token"] == 1
    assert p1_code(arxiv_source_run)["state"] == "known"
    assert [entry["arxiv_id"] for entry in arxiv_source_run.manifest["entries"]] == [
        "2605.50001",
        "2605.50002",
        "2605.50002",
    ]
