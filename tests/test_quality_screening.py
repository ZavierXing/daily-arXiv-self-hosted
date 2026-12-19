from __future__ import annotations

import copy
import json
import os
import socket
import subprocess
import sys
import urllib.request
from pathlib import Path

import pytest

from quality.registry import load_registry_bundle
from quality.screening import (
    REPORT_SCHEMA_VERSION,
    MANIFEST_SCHEMA_VERSION,
    ScreeningInputError,
    main,
    screen_fixture,
)
from quality.scoring import load_venue_table

REPO_ROOT = Path(__file__).resolve().parent.parent
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "screening_v1" / "fixture.json"
EXPECTED_PATH = REPO_ROOT / "tests" / "fixtures" / "screening_v1" / "expected.json"
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
START_DATE = "2026-12-10"
END_DATE = "2026-12-11"
PROFILE = "current"
CUTOFF_MS = 1000


def _run(tmp_path: Path, *, fixture: Path = FIXTURE_PATH, output_name: str = "out", **overrides):
    output_dir = tmp_path / output_name
    arguments = {
        "start_date": START_DATE,
        "end_date": END_DATE,
        "profile": PROFILE,
        "cutoff_ms": CUTOFF_MS,
        "output_dir": output_dir,
    }
    arguments.update(overrides)
    run = screen_fixture(
        fixture,
        REGISTRY_PATH,
        **arguments,
    )
    return run, output_dir


def _mutated_fixture(tmp_path: Path, name: str, mutate) -> Path:
    raw = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    mutate(raw)
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps(raw, ensure_ascii=False, sort_keys=True), encoding="utf-8")
    return path


def _paper(raw: dict, arxiv_id: str) -> dict:
    return next(item for item in raw["papers"] if item["arxiv_id"] == arxiv_id)


def test_screening_slice_report_manifest_and_curated_jsonl(tmp_path: Path) -> None:
    run, output_dir = _run(tmp_path)
    expected = json.loads(EXPECTED_PATH.read_text(encoding="utf-8"))
    report = json.loads(run.report_path.read_text(encoding="utf-8"))
    manifest = json.loads(run.manifest_path.read_text(encoding="utf-8"))

    assert report["schema_version"] == REPORT_SCHEMA_VERSION
    assert manifest["schema_version"] == MANIFEST_SCHEMA_VERSION
    source = report["source"]
    assert source["snapshot_id"] == expected["snapshot_id"]
    assert source["date_interval"] == expected["date_interval"]
    assert source["profile"] == PROFILE
    assert source["legacy_profiles"] == []
    assert source["cutoff_ms"] == CUTOFF_MS
    registry = load_registry_bundle(REGISTRY_PATH)
    assert source["registry_snapshot_id"] == registry.snapshot_id
    assert source["registry_schema_version"] == 1
    assert source["identity_rule_version"] == "v1"
    assert source["eligibility_rule_version"] == "v1"
    assert source["quality_rule_version"] == "v1"
    venue_table = load_venue_table()
    assert source["venue_table_version"] == venue_table.table_version == "v1"
    assert source["venue_table_digest"] == venue_table.digest
    assert source["fixture_digest"].startswith("sha256:")
    assert source["fixture_digest"] == run.report["source"]["fixture_digest"]

    assert report["counts"] == expected["counts"]
    assert report["counts"]["versions"] == 8
    assert report["counts"]["manifest_entries"] == 4
    assert report["counts"]["curated_records"] == 3
    assert sum(report["counts"]["final_outcome_counts"].values()) == 8
    assert sum(report["counts"]["lookup_status_counts"].values()) == 8
    assert sum(report["counts"]["recall_signal_counts"].values()) > report["counts"]["recalled_versions"]
    assert [paper["arxiv_id"] for paper in report["papers"]] == sorted(expected["cases"])

    by_id = {paper["arxiv_id"]: paper for paper in report["papers"]}
    for arxiv_id, expected_case in expected["cases"].items():
        paper = by_id[arxiv_id]
        assert paper["paper_date"] == "2026-12-10"
        assert len(paper["versions"]) == 1
        version = paper["versions"][0]
        pub = paper["publication"]
        assert version["version"] == 1
        assert version["final_outcome"] == expected_case["final_outcome"]
        assert version["recall"]["reasons"] == expected_case["recall_reasons"]
        assert version["rejection_reasons"] == expected_case["rejection_reasons"]
        assert version["identity"]["identity_status"] == expected_case["identity_status"]
        assert version["identity"]["conflicts"] == expected_case["identity_conflicts"]
        assert version["manifest_member"] is expected_case["manifest_member"]
        assert pub["curated"] is expected_case["curated"]
        assert pub["reasons"] == expected_case["publication_reasons"]
        if expected_case["winner"] is None:
            assert pub["winner"] is None
        else:
            winner = pub["winner"]
            for key, value in expected_case["winner"].items():
                assert winner[key] == value
        if expected_case["quality"] is None:
            assert pub["quality"] is None
            assert pub["quality_rank"] is None
        else:
            quality = pub["quality"]
            for key in ("quality_score", "quality_coverage", "quality_tags"):
                assert quality[key] == expected_case["quality"][key]
            assert pub["quality_rank"] == expected_case["quality"]["quality_rank"]
            assert quality["quality_rule_version"] == "v1"
            assert quality["registry_snapshot_id"] == registry.snapshot_id
            assert quality["evidence_cutoff_ms"] == CUTOFF_MS
            assert quality["input_fingerprint"].startswith("sha256:")
            assert len(quality["quality_components"]) == 7
            assert quality["quality_components"]["engineering_innovation"]["state"] == "unknown"
            assert quality["quality_components"]["experiment_credibility"]["state"] == "unknown"

    conflict_version = by_id["2605.10008"]["versions"][0]
    assert "affiliation_conflict" in conflict_version["rejection_reasons"]
    assert "affiliation_conflict" in conflict_version["identity"]["conflicts"]
    lookup_miss = by_id["2605.10007"]["versions"][0]["lookup"]
    assert lookup_miss["status"] == "not_found"
    assert lookup_miss["works"] == 0

    entries = manifest["entries"]
    assert [entry["arxiv_id"] for entry in entries] == expected["manifest_ids"]
    assert [entry["arxiv_id"] for entry in entries] == [
        "2605.10001",
        "2605.10003",
        "2605.10004",
        "2605.10005",
    ]
    assert manifest["manifest_id"].startswith("manifest-v1-")
    assert manifest["batch_id"] == report["batch_id"]
    assert manifest["report_id"] == report["report_id"]
    assert manifest["source"] == source
    for entry in entries:
        paper = by_id[entry["arxiv_id"]]
        version = paper["versions"][0]
        assert entry["batch_id"] == manifest["batch_id"]
        assert entry["report_id"] == manifest["report_id"]
        assert entry["version"] == 1
        assert entry["analysis_profile"] == PROFILE
        assert entry["state"] == "active"
        assert entry["expires_at_ms"] is None
        assert entry["identity_rule_version"] == "v1"
        assert entry["eligibility_rule_version"] == "v1"
        assert entry["registry_snapshot_id"] == registry.snapshot_id
        assert entry["resolution_fingerprint"] == version["eligibility"]["resolution_fingerprint"]
        assert entry["metadata_observation_fingerprint"] == version["eligibility"]["metadata_observation_fingerprint"]
        assert "decision" not in entry
        assert "relevance" not in entry
    assert any(entry["arxiv_id"] == "2605.10001" for entry in entries)
    unanalyzed = by_id["2605.10001"]
    assert unanalyzed["publication"]["winner"] is None
    assert unanalyzed["versions"][0]["manifest_member"] is True

    curated_lines = [
        json.loads(line)
        for line in run.curated_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [record["arxiv_id"] for record in curated_lines] == expected["curated_ids_by_rank"]
    assert [record["arxiv_id"] for record in curated_lines] == [
        "2605.10004",
        "2605.10005",
        "2605.10003",
    ]
    for rank, record in enumerate(curated_lines, start=1):
        assert record["quality_rank"] == rank
        assert record["curated"] is True
        assert record["schema_version"] == 1
        assert record["report_id"] == report["report_id"]
        assert record["batch_id"] == report["batch_id"]
        assert record["registry_snapshot_id"] == registry.snapshot_id
        assert record["evidence_cutoff_ms"] == CUTOFF_MS
        assert record["quality_rule_version"] == "v1"
        assert record["decision"] == "INCLUDE"
        assert isinstance(record["authors"], list)
        manifest_match = next(entry for entry in entries if entry["arxiv_id"] == record["arxiv_id"])
        assert record["identity"]["resolution_fingerprint"] == manifest_match["resolution_fingerprint"]
        assert record["identity"]["metadata_observation_fingerprint"] == manifest_match["metadata_observation_fingerprint"]

    assert sorted(path.name for path in output_dir.iterdir()) == [
        "curated.jsonl",
        "manifest.json",
        "report.json",
    ]


def test_cli_rerun_is_byte_identical_and_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden(*args, **kwargs):
        raise AssertionError("external or production access is forbidden")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    import storage.db

    monkeypatch.setattr(storage.db, "conn", forbidden)
    monkeypatch.setattr(storage.db, "write_tx", forbidden)
    production_store = tmp_path / "production-store"
    monkeypatch.setenv("ARXIV_STORE_DIR", str(production_store))

    import consumer.queue

    monkeypatch.setattr(consumer.queue, "claim_jobs", forbidden)
    original_write_text = Path.write_text
    written_paths: list[Path] = []

    def guarded_write_text(self, *args, **kwargs):
        written_paths.append(self.resolve())
        return original_write_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", guarded_write_text)
    first, first_dir = _run(tmp_path, output_name="first")
    second, second_dir = _run(tmp_path, output_name="second")
    for filename in ("report.json", "manifest.json", "curated.jsonl"):
        assert (first_dir / filename).read_bytes() == (second_dir / filename).read_bytes()
    assert first.report == second.report
    assert not production_store.exists()
    assert written_paths
    for written in written_paths:
        assert written.is_relative_to(first_dir.resolve()) or written.is_relative_to(
            second_dir.resolve()
        )
    monkeypatch.setattr(Path, "write_text", original_write_text)
    assert FIXTURE_PATH.read_bytes() == FIXTURE_PATH.read_bytes()

    cli_dir = tmp_path / "cli"
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPO_ROOT),
        "ARXIV_STORE_DIR": str(production_store),
    }
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "quality.screening",
            "--fixture",
            str(FIXTURE_PATH),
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
            str(cli_dir),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    for filename in ("report.json", "manifest.json", "curated.jsonl"):
        assert (cli_dir / filename).read_bytes() == (first_dir / filename).read_bytes()
    assert not production_store.exists()
    assert sorted(path.name for path in cli_dir.iterdir()) == [
        "curated.jsonl",
        "manifest.json",
        "report.json",
    ]


def test_half_open_interval_and_rejected_winner_no_fallback(tmp_path: Path) -> None:
    def interval_mutation(raw: dict) -> None:
        _paper(raw, "2605.10003")["paper_date"] = "2026-12-09"
        _paper(raw, "2605.10005")["paper_date"] = END_DATE

    interval_fixture = _mutated_fixture(tmp_path, "interval", interval_mutation)
    interval_run, _ = _run(tmp_path, fixture=interval_fixture, output_name="interval-out")
    ids = [paper["arxiv_id"] for paper in interval_run.report["papers"]]
    assert "2605.10003" not in ids
    assert "2605.10005" not in ids
    assert len(ids) == 6
    assert interval_run.report["counts"]["papers"] == 6
    assert interval_run.report["counts"]["versions"] == 6
    assert [entry["arxiv_id"] for entry in interval_run.manifest["entries"]] == [
        "2605.10001",
        "2605.10004",
    ]
    assert [record["arxiv_id"] for record in interval_run.curated_records] == [
        "2605.10004"
    ]

    def rejected_winner_mutation(raw: dict) -> None:
        paper = _paper(raw, "2605.10004")
        paper["versions"][0]["analysis_results"] = [
            {
                "analysis_profile": "current",
                "updated_at": 10,
                "revision": 1,
                "decision": "EXCLUDE",
                "relevance": 9,
            },
            {
                "analysis_profile": "legacy",
                "updated_at": 20,
                "revision": 2,
                "decision": "INCLUDE",
                "relevance": 9,
            },
        ]

    rejected_fixture = _mutated_fixture(tmp_path, "rejected", rejected_winner_mutation)
    rejected_run, _ = _run(
        tmp_path,
        fixture=rejected_fixture,
        output_name="rejected-out",
        legacy_profiles=("legacy",),
    )
    paper = next(
        item for item in rejected_run.report["papers"] if item["arxiv_id"] == "2605.10004"
    )
    publication = paper["publication"]
    assert publication["winner"]["analysis_profile"] == "current"
    assert publication["winner"]["decision"] == "EXCLUDE"
    assert publication["winner"]["version"] == 1
    assert publication["curated"] is False
    assert publication["quality"] is None
    assert publication["quality_rank"] is None
    assert "decision_not_include" in publication["reasons"]
    assert "decision_not_configured" in publication["reasons"]
    assert "decision_not_fallback" not in publication["reasons"]
    assert [record["arxiv_id"] for record in rejected_run.curated_records] == [
        "2605.10005",
        "2605.10003",
    ]
    assert any(
        entry["arxiv_id"] == "2605.10004"
        for entry in rejected_run.manifest["entries"]
    )


@pytest.mark.parametrize(
    ("name", "mutate", "expected_code"),
    [
        (
            "unsupported",
            lambda raw: raw.__setitem__("schema_version", 2),
            "unsupported_fixture_schema",
        ),
        (
            "missing_lookup",
            lambda raw: _paper(raw, "2605.10001")["versions"][0].pop("lookup"),
            "missing_field",
        ),
        (
            "empty_found",
            lambda raw: _paper(raw, "2605.10001")["versions"][0]["lookup"].__setitem__(
                "works", []
            ),
            "invalid_lookup",
        ),
        (
            "wrong_envelope",
            lambda raw: _paper(raw, "2605.10001")["versions"][0]["lookup"]["works"][0].__setitem__(
                "version", 2
            ),
            "invalid_work_observation",
        ),
        (
            "unknown_project",
            lambda raw: _paper(raw, "2605.10004")["versions"][0]["repositories"][0].__setitem__(
                "project_id", "missing-project"
            ),
            "invalid_repository_evidence",
        ),
        (
            "bad_decision",
            lambda raw: _paper(raw, "2605.10003")["versions"][0]["analysis_results"][0].__setitem__(
                "decision", "MAYBE"
            ),
            "invalid_analysis_result",
        ),
        (
            "duplicate_paper",
            lambda raw: raw["papers"].append(copy.deepcopy(raw["papers"][0])),
            "duplicate_paper",
        ),
        (
            "unhashable_lookup_status",
            lambda raw: _paper(raw, "2605.10001")["versions"][0]["lookup"].__setitem__(
                "status", []
            ),
            "invalid_lookup",
        ),
        (
            "unhashable_decision",
            lambda raw: _paper(raw, "2605.10003")["versions"][0]["analysis_results"][0].__setitem__(
                "decision", {}
            ),
            "invalid_analysis_result",
        ),
        (
            "bad_content_hash_format",
            lambda raw: _paper(raw, "2605.10001")["versions"][0]["metadata"].__setitem__(
                "content_hash", "not-a-sha256"
            ),
            "invalid_metadata",
        ),
        (
            "mismatched_content_hash",
            lambda raw: _paper(raw, "2605.10001")["versions"][0]["metadata"].__setitem__(
                "content_hash", "0" * 64
            ),
            "invalid_metadata",
        ),
    ],
)
def test_invalid_fixture_inputs_fail_closed_without_writing(
    tmp_path: Path, name: str, mutate, expected_code: str
) -> None:
    fixture = _mutated_fixture(tmp_path, name, mutate)
    out = tmp_path / f"out-{name}"
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(tmp_path, fixture=fixture, output_name=f"out-{name}")
    assert exc_info.value.code == expected_code
    assert not out.exists()


def test_invalid_json_arguments_registry_and_output_fail_closed(
    tmp_path: Path,
) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text(
        '{"schema_version": 1, "schema_version": 1, "snapshot_id": "x", "papers": []}',
        encoding="utf-8",
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(tmp_path, fixture=duplicate, output_name="dup-out")
    assert exc_info.value.code == "invalid_json"

    malformed = tmp_path / "malformed.json"
    malformed.write_text("{not json", encoding="utf-8")
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(tmp_path, fixture=malformed, output_name="malformed-out")
    assert exc_info.value.code == "invalid_json"

    missing = tmp_path / "missing.json"
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(tmp_path, fixture=missing, output_name="missing-out")
    assert exc_info.value.code == "missing_file"

    with pytest.raises(ScreeningInputError) as exc_info:
        screen_fixture(
            FIXTURE_PATH,
            tmp_path / "missing-registry",
            start_date=START_DATE,
            end_date=END_DATE,
            profile=PROFILE,
            cutoff_ms=CUTOFF_MS,
            output_dir=tmp_path / "bad-reg-out",
        )
    assert exc_info.value.code == "invalid_registry"

    for overrides, code in (
        ({"start_date": END_DATE, "end_date": START_DATE}, "invalid_date_interval"),
        ({"start_date": "2026-02-30"}, "invalid_date_interval"),
        ({"profile": "  "}, "invalid_profile"),
        ({"cutoff_ms": True}, "invalid_cutoff"),
        ({"legacy_profiles": ("current",)}, "invalid_profile"),
        ({"report_id": ""}, "invalid_report_id"),
        ({"batch_id": "  "}, "invalid_batch_id"),
    ):
        with pytest.raises(ScreeningInputError) as exc_info:
            _run(tmp_path, output_name=f"bad-{code}", **overrides)
        assert exc_info.value.code == code
        assert not (tmp_path / f"bad-{code}").exists()

    existing_file = tmp_path / "existing-output"
    existing_file.write_text("keep", encoding="utf-8")
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(tmp_path, output_name="existing-output")
    assert exc_info.value.code == "invalid_output_dir"
    assert existing_file.read_text(encoding="utf-8") == "keep"

    invalid_fixture = _mutated_fixture(
        tmp_path, "cli-invalid", lambda raw: raw.__setitem__("schema_version", 2)
    )
    cli_out = tmp_path / "cli-invalid-out"
    rc = main(
        [
            "--fixture",
            str(invalid_fixture),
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
        ]
    )
    assert rc == 2
    assert not cli_out.exists()


def test_quality_package_lazy_exports_screening() -> None:
    import quality

    assert quality.screen_fixture is screen_fixture
    assert quality.ScreeningRun.__module__ == "quality.screening"
