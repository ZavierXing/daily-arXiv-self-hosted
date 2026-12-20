from __future__ import annotations

import copy
import json
import os
import shutil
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


def _run_cli_plain(
    tmp_path: Path,
    output_dir: Path,
    *,
    fixture: Path = FIXTURE_PATH,
    registry: Path = REGISTRY_PATH,
    cutoff_ms: int = CUTOFF_MS,
    legacy_profiles: tuple[str, ...] = (),
):
    command = [
        sys.executable,
        "-m",
        "quality.screening",
        "--fixture",
        str(fixture),
        "--registry",
        str(registry),
        "--start-date",
        START_DATE,
        "--end-date",
        END_DATE,
        "--profile",
        PROFILE,
        "--cutoff-ms",
        str(cutoff_ms),
        "--output-dir",
        str(output_dir),
    ]
    for profile in legacy_profiles:
        command.extend(["--legacy-profile", profile])
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPO_ROOT),
        "ARXIV_STORE_DIR": str(tmp_path / "production-store"),
    }
    return subprocess.run(
        command,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _directory_snapshot(directory: Path) -> list[tuple[str, str, object]]:
    snapshot: list[tuple[str, str, object]] = []
    for path in sorted(directory.iterdir()):
        if path.is_symlink():
            snapshot.append((path.name, "symlink", os.readlink(path)))
        elif path.is_dir():
            snapshot.append((path.name, "dir", None))
        else:
            snapshot.append((path.name, "file", path.read_bytes()))
    return snapshot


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
    input_before = {FIXTURE_PATH: FIXTURE_PATH.read_bytes()}
    for filename in (
        "manifest.json",
        "authors.json",
        "organizations.json",
        "labs.json",
        "projects.json",
    ):
        path = REGISTRY_PATH / filename
        input_before[path] = path.read_bytes()
    original_replace = os.replace
    replaced_paths: list[Path] = []

    def guarded_replace(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        if dst_dir_fd is not None:
            base = Path(os.readlink(f"/proc/self/fd/{dst_dir_fd}"))
            replaced_paths.append((base / dst).resolve())
        return original_replace(
            src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd
        )

    monkeypatch.setattr(os, "replace", guarded_replace)
    first, first_dir = _run(tmp_path, output_name="first")
    second, second_dir = _run(tmp_path, output_name="second")
    rerun, _ = _run(tmp_path, output_name="first")
    for filename in ("report.json", "manifest.json", "curated.jsonl"):
        assert (first_dir / filename).read_bytes() == (second_dir / filename).read_bytes()
        assert (first_dir / filename).read_bytes() == (rerun.report_path.parent / filename).read_bytes()
    assert first.report == second.report
    assert not production_store.exists()
    assert replaced_paths
    for written in replaced_paths:
        assert written.is_relative_to(first_dir.resolve()) or written.is_relative_to(
            second_dir.resolve()
        )
    for path, content in input_before.items():
        assert path.read_bytes() == content

    cli_dir = tmp_path / "cli"
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPO_ROOT),
        "ARXIV_STORE_DIR": str(production_store),
    }
    subprocess_guard = """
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
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            subprocess_guard,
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
    for path, content in input_before.items():
        assert path.read_bytes() == content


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


def test_work_provider_identifier_validation_and_conflict_preserved(
    tmp_path: Path,
) -> None:
    def conflicting_duplicate(raw: dict, *, provider: str | None = None, work_id: str | None = None) -> None:
        version = _paper(raw, "2605.10003")["versions"][0]
        duplicate = copy.deepcopy(version["lookup"]["works"][0])
        duplicate["title"] = "Wrong"
        duplicate["work_id"] = "W99999"
        duplicate["observation_id"] = 88888
        duplicate["fetch_token"] = 88888
        if provider is not None:
            duplicate["provider"] = provider
        if work_id is not None:
            duplicate["work_id"] = work_id
        version["lookup"]["works"].append(duplicate)

    valid_conflict_fixture = _mutated_fixture(
        tmp_path, "multi-work-conflict", conflicting_duplicate
    )
    conflict_run, _ = _run(
        tmp_path,
        fixture=valid_conflict_fixture,
        output_name="multi-work-out",
    )
    paper = next(
        item for item in conflict_run.report["papers"] if item["arxiv_id"] == "2605.10003"
    )
    version = paper["versions"][0]
    assert version["final_outcome"] == "identity_conflict"
    assert "multiple_works_conflict" in version["identity"]["conflicts"]
    assert "title_mismatch" in version["identity"]["conflicts"]
    assert "2605.10003" not in [
        entry["arxiv_id"] for entry in conflict_run.manifest["entries"]
    ]
    assert "2605.10003" not in [
        record["arxiv_id"] for record in conflict_run.curated_records
    ]

    spaced_provider_fixture = _mutated_fixture(
        tmp_path,
        "spaced-provider",
        lambda raw: conflicting_duplicate(raw, provider="openalex "),
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=spaced_provider_fixture,
            output_name="spaced-provider-out",
        )
    assert exc_info.value.code == "invalid_work_observation"
    assert not (tmp_path / "spaced-provider-out").exists()

    unknown_provider_fixture = _mutated_fixture(
        tmp_path,
        "unknown-provider",
        lambda raw: _paper(raw, "2605.10003")["versions"][0]["lookup"]["works"][0].__setitem__(
            "provider", "github"
        ),
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=unknown_provider_fixture,
            output_name="unknown-provider-out",
        )
    assert exc_info.value.code == "invalid_work_observation"

    def unknown_secondary_provider(raw: dict) -> None:
        version = _paper(raw, "2605.10003")["versions"][0]
        extra = copy.deepcopy(version["lookup"]["works"][0])
        extra["provider"] = "github"
        extra["work_id"] = "W99998"
        extra["observation_id"] = 88889
        extra["fetch_token"] = 88889
        extra["title"] = "Wrong secondary"
        version["lookup"]["works"].append(extra)

    unknown_secondary_fixture = _mutated_fixture(
        tmp_path, "unknown-secondary-provider", unknown_secondary_provider
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=unknown_secondary_fixture,
            output_name="unknown-secondary-provider-out",
        )
    assert exc_info.value.code == "invalid_work_observation"

    invalid_id_fixture = _mutated_fixture(
        tmp_path,
        "invalid-work-id",
        lambda raw: _paper(raw, "2605.10003")["versions"][0]["lookup"]["works"][0].__setitem__(
            "work_id", "bogus"
        ),
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=invalid_id_fixture,
            output_name="invalid-work-id-out",
        )
    assert exc_info.value.code == "invalid_work_observation"

    partial_fixture = _mutated_fixture(
        tmp_path,
        "partial-authors",
        lambda raw: _paper(raw, "2605.10003")["versions"][0]["lookup"]["works"][0].__setitem__(
            "authors_truncated", True
        ),
    )
    partial_run, _ = _run(tmp_path, fixture=partial_fixture, output_name="partial-out")
    partial_paper = next(
        item for item in partial_run.report["papers"] if item["arxiv_id"] == "2605.10003"
    )
    partial_version = partial_paper["versions"][0]
    assert partial_version["final_outcome"] == "identity_unverified"
    assert "work_authors_truncated" in partial_version["rejection_reasons"]
    assert partial_version["manifest_member"] is False


def test_lookup_cutoff_and_observation_identity_reuse(tmp_path: Path) -> None:
    baseline, baseline_dir = _run(tmp_path, output_name="baseline")
    baseline_bytes = {
        path.name: path.read_bytes() for path in baseline_dir.iterdir()
    }

    def future_found(raw: dict) -> None:
        _paper(raw, "2605.10003")["versions"][0]["lookup"]["observed_at"] = 1001

    future_found_fixture = _mutated_fixture(tmp_path, "future-found", future_found)
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=future_found_fixture,
            output_name="baseline",
        )
    assert exc_info.value.code == "lookup_after_cutoff"
    assert {
        path.name: path.read_bytes() for path in baseline_dir.iterdir()
    } == baseline_bytes

    def future_miss(raw: dict) -> None:
        _paper(raw, "2605.10007")["versions"][0]["lookup"]["observed_at"] = 1001

    future_miss_fixture = _mutated_fixture(tmp_path, "future-miss", future_miss)
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=future_miss_fixture,
            output_name="future-miss-out",
        )
    assert exc_info.value.code == "lookup_after_cutoff"
    assert not (tmp_path / "future-miss-out").exists()

    def exact_cutoff(raw: dict) -> None:
        version = _paper(raw, "2605.10003")["versions"][0]
        version["lookup"]["observed_at"] = 1000
        version["lookup"]["works"][0]["observed_at"] = 1000

    exact_fixture = _mutated_fixture(tmp_path, "exact-cutoff", exact_cutoff)
    exact_run, _ = _run(tmp_path, fixture=exact_fixture, output_name="exact-out")
    exact_paper = next(
        item for item in exact_run.report["papers"] if item["arxiv_id"] == "2605.10003"
    )
    assert exact_paper["versions"][0]["final_outcome"] == "pre_analysis_eligible"
    assert any(
        record["arxiv_id"] == "2605.10003"
        for record in exact_run.curated_records
    )

    def nested_future(raw: dict) -> None:
        version = _paper(raw, "2605.10003")["versions"][0]
        version["lookup"]["observed_at"] = 1000
        version["lookup"]["works"][0]["observed_at"] = 1001

    nested_future_fixture = _mutated_fixture(
        tmp_path, "nested-future", nested_future
    )
    nested_run, _ = _run(
        tmp_path, fixture=nested_future_fixture, output_name="nested-out"
    )
    nested_paper = next(
        item for item in nested_run.report["papers"] if item["arxiv_id"] == "2605.10003"
    )
    nested_version = nested_paper["versions"][0]
    assert nested_version["final_outcome"] == "identity_unverified"
    assert "work_observation_after_cutoff" in nested_version["rejection_reasons"]
    assert nested_version["manifest_member"] is False
    assert nested_paper["publication"]["curated"] is False

    def duplicate_metadata_id(raw: dict) -> None:
        _paper(raw, "2605.10002")["versions"][0]["metadata"]["observation_id"] = 1001

    duplicate_metadata_fixture = _mutated_fixture(
        tmp_path, "duplicate-metadata-id", duplicate_metadata_id
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=duplicate_metadata_fixture,
            output_name="baseline",
        )
    assert exc_info.value.code == "duplicate_observation_id"
    assert {
        path.name: path.read_bytes() for path in baseline_dir.iterdir()
    } == baseline_bytes

    def duplicate_lookup_id(raw: dict) -> None:
        _paper(raw, "2605.10002")["versions"][0]["lookup"]["observation_id"] = 2001

    duplicate_lookup_fixture = _mutated_fixture(
        tmp_path, "duplicate-lookup-id", duplicate_lookup_id
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=duplicate_lookup_fixture,
            output_name="duplicate-lookup-out",
        )
    assert exc_info.value.code == "duplicate_observation_id"

    def duplicate_work_id(raw: dict) -> None:
        _paper(raw, "2605.10002")["versions"][0]["lookup"]["works"][0][
            "observation_id"
        ] = 3001

    duplicate_work_fixture = _mutated_fixture(
        tmp_path, "duplicate-work-id", duplicate_work_id
    )
    with pytest.raises(ScreeningInputError) as exc_info:
        _run(
            tmp_path,
            fixture=duplicate_work_fixture,
            output_name="duplicate-work-out",
        )
    assert exc_info.value.code == "duplicate_observation_id"

    def separate_namespace(raw: dict) -> None:
        version = _paper(raw, "2605.10002")["versions"][0]
        version["lookup"]["observation_id"] = 1001
        version["lookup"]["works"][0]["observation_id"] = 2001

    namespace_fixture = _mutated_fixture(tmp_path, "namespace", separate_namespace)
    namespace_run, _ = _run(
        tmp_path, fixture=namespace_fixture, output_name="namespace-out"
    )
    namespace_paper = next(
        item for item in namespace_run.report["papers"] if item["arxiv_id"] == "2605.10002"
    )
    assert namespace_paper["versions"][0]["lookup"]["observation_id"] == 1001
    assert namespace_paper["versions"][0]["identity"]["work_id"] == "W10002"

    def work_metadata_namespace(raw: dict) -> None:
        _paper(raw, "2605.10002")["versions"][0]["lookup"]["works"][0][
            "observation_id"
        ] = 1001

    work_metadata_fixture = _mutated_fixture(
        tmp_path, "work-metadata-namespace", work_metadata_namespace
    )
    work_metadata_run, _ = _run(
        tmp_path,
        fixture=work_metadata_fixture,
        output_name="work-metadata-namespace-out",
    )
    assert work_metadata_run.report["counts"]["papers"] == 8

    def metadata_source_namespace(raw: dict) -> None:
        metadata = _paper(raw, "2605.10002")["versions"][0]["metadata"]
        metadata["source"] = "github"
        metadata["observation_id"] = 1001

    metadata_source_fixture = _mutated_fixture(
        tmp_path, "metadata-source-namespace", metadata_source_namespace
    )
    metadata_source_run, _ = _run(
        tmp_path,
        fixture=metadata_source_fixture,
        output_name="metadata-source-namespace-out",
    )
    source_paper = next(
        item
        for item in metadata_source_run.report["papers"]
        if item["arxiv_id"] == "2605.10002"
    )
    assert source_paper["versions"][0]["final_outcome"] == "identity_unverified"
    assert "metadata_source_not_arxiv" in source_paper["versions"][0]["rejection_reasons"]

    def cross_provider_namespace(raw: dict) -> None:
        version = _paper(raw, "2605.10003")["versions"][0]
        supplemental = copy.deepcopy(version["lookup"]["works"][0])
        supplemental["provider"] = "semantic_scholar"
        supplemental["work_id"] = "S2WORK1"
        supplemental["observation_id"] = 3003
        supplemental["fetch_token"] = 3003
        version["lookup"]["works"].append(supplemental)

    cross_provider_fixture = _mutated_fixture(
        tmp_path, "cross-provider-namespace", cross_provider_namespace
    )
    cross_provider_run, _ = _run(
        tmp_path,
        fixture=cross_provider_fixture,
        output_name="cross-provider-namespace-out",
    )
    cross_paper = next(
        item
        for item in cross_provider_run.report["papers"]
        if item["arxiv_id"] == "2605.10003"
    )
    assert (
        cross_paper["versions"][0]["identity"]["supplemental_status"]
        == "consistent"
    )

    def identical_work_reuse(raw: dict) -> None:
        version = _paper(raw, "2605.10003")["versions"][0]
        version["lookup"]["works"].append(
            copy.deepcopy(version["lookup"]["works"][0])
        )

    identical_fixture = _mutated_fixture(
        tmp_path, "identical-work-reuse", identical_work_reuse
    )
    identical_run, _ = _run(
        tmp_path, fixture=identical_fixture, output_name="identical-work-reuse-out"
    )
    identical_paper = next(
        item
        for item in identical_run.report["papers"]
        if item["arxiv_id"] == "2605.10003"
    )
    assert identical_paper["versions"][0]["final_outcome"] == "pre_analysis_eligible"


@pytest.mark.parametrize("mode", ["api", "cli"])
@pytest.mark.parametrize(
    "case",
    ["symlink_manifest", "hardlink_curated", "directory_curated", "registry_collision"],
)
def test_invalid_output_destinations_fail_closed(
    tmp_path: Path, case: str, mode: str
) -> None:
    root = tmp_path / f"{case}-{mode}"
    root.mkdir()
    out = root / "out"
    sentinel = root / "sentinel"
    sentinel.write_bytes(b"sentinel-bytes")
    baseline, _ = _run(tmp_path, output_name=str(out.relative_to(tmp_path)))
    assert baseline.report["counts"]["curated_records"] == 3
    (out / "report.json").write_bytes(b"prior-report")
    (out / "manifest.json").write_bytes(b"prior-manifest")
    (out / "curated.jsonl").write_bytes(b"prior-curated")

    registry_path = REGISTRY_PATH
    if case == "symlink_manifest":
        (out / "manifest.json").unlink()
        os.symlink(sentinel, out / "manifest.json")
    elif case == "hardlink_curated":
        (out / "curated.jsonl").unlink()
        os.link(sentinel, out / "curated.jsonl")
    elif case == "directory_curated":
        (out / "curated.jsonl").unlink()
        (out / "curated.jsonl").mkdir()
    else:
        registry_copy = root / "registry-copy"
        shutil.copytree(REGISTRY_PATH, registry_copy)
        (registry_copy / "report.json").write_bytes(b"prior-report")
        (registry_copy / "curated.jsonl").write_bytes(b"prior-curated")
        registry_path = registry_copy
        out = registry_copy

    before = _directory_snapshot(out)
    sentinel_before = sentinel.read_bytes()
    if mode == "api":
        with pytest.raises(ScreeningInputError) as exc_info:
            screen_fixture(
                FIXTURE_PATH,
                registry_path,
                start_date=START_DATE,
                end_date=END_DATE,
                profile=PROFILE,
                cutoff_ms=CUTOFF_MS,
                output_dir=out,
            )
        assert exc_info.value.code == "invalid_output_destination"
    else:
        completed = _run_cli_plain(
            tmp_path, out, registry=registry_path
        )
        assert completed.returncode == 2
        assert "invalid_output_destination" in completed.stderr
    assert _directory_snapshot(out) == before
    assert sentinel.read_bytes() == sentinel_before
    assert not any(".stage." in entry[0] for entry in before)
    if case == "symlink_manifest":
        assert (out / "manifest.json").is_symlink()
    elif case == "hardlink_curated":
        assert (out / "curated.jsonl").stat().st_nlink == 2
    elif case == "directory_curated":
        assert (out / "curated.jsonl").is_dir()
    else:
        assert load_registry_bundle(out).snapshot_id == load_registry_bundle(REGISTRY_PATH).snapshot_id
        assert (out / "report.json").read_bytes() == b"prior-report"
        assert (out / "curated.jsonl").read_bytes() == b"prior-curated"


def test_two_version_cli_rejected_newer_winner_then_older_evidence(
    tmp_path: Path,
) -> None:
    def add_newer_version(raw: dict) -> None:
        paper = _paper(raw, "2605.10004")
        older = copy.deepcopy(paper["versions"][0])
        newer = copy.deepcopy(older)
        newer["version"] = 2
        newer["metadata"]["title"] = "Institution Only v2"
        newer["metadata"].pop("content_hash", None)
        newer["metadata"]["observation_id"] = 1104
        newer["metadata"]["fetch_token"] = 1104
        newer["lookup"] = {
            "provider": "openalex",
            "status": "not_found",
            "observation_id": 2104,
            "observed_at": 900,
            "works": [],
        }
        newer["analysis_results"] = [
            {
                "analysis_profile": "current",
                "updated_at": 60,
                "revision": 2,
                "decision": "INCLUDE",
                "relevance": 9,
            }
        ]
        newer["repositories"] = []
        newer["venues"] = []
        paper["versions"].append(newer)

    newer_fixture = _mutated_fixture(tmp_path, "two-version", add_newer_version)
    first_dir = tmp_path / "two-version-newer-out"
    first = _run_cli_plain(tmp_path, first_dir, fixture=newer_fixture)
    assert first.returncode == 0, first.stderr
    first_report = json.loads((first_dir / "report.json").read_text(encoding="utf-8"))
    first_manifest = json.loads(
        (first_dir / "manifest.json").read_text(encoding="utf-8")
    )
    first_curated = [
        json.loads(line)
        for line in (first_dir / "curated.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    paper = next(
        item for item in first_report["papers"] if item["arxiv_id"] == "2605.10004"
    )
    assert len(paper["versions"]) == 2
    assert paper["publication"]["winner"]["version"] == 2
    assert paper["publication"]["curated"] is False
    assert "work_not_found" in paper["publication"]["reasons"]
    assert "2605.10004" not in [record["arxiv_id"] for record in first_curated]
    assert [record["arxiv_id"] for record in first_curated] == [
        "2605.10005",
        "2605.10003",
    ]
    manifest_10004 = [
        entry for entry in first_manifest["entries"] if entry["arxiv_id"] == "2605.10004"
    ]
    assert len(manifest_10004) == 1
    assert manifest_10004[0]["version"] == 1

    def remove_newer_analysis(raw: dict) -> None:
        add_newer_version(raw)
        _paper(raw, "2605.10004")["versions"][1]["analysis_results"] = []

    older_fixture = _mutated_fixture(tmp_path, "older-winner", remove_newer_analysis)
    second_dir = tmp_path / "two-version-older-out"
    second = _run_cli_plain(tmp_path, second_dir, fixture=older_fixture)
    assert second.returncode == 0, second.stderr
    second_report = json.loads((second_dir / "report.json").read_text(encoding="utf-8"))
    second_curated = [
        json.loads(line)
        for line in (second_dir / "curated.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    paper = next(
        item for item in second_report["papers"] if item["arxiv_id"] == "2605.10004"
    )
    assert paper["publication"]["winner"]["version"] == 1
    assert paper["publication"]["winner"]["analysis_revision"] == 2
    assert paper["publication"]["curated"] is True
    assert paper["publication"]["quality"]["quality_score"] == 45.5
    record = next(
        item for item in second_curated if item["arxiv_id"] == "2605.10004"
    )
    assert record["version"] == 1
    assert record["analysis_revision"] == 2
    assert record["quality_score"] == 45.5
    assert [item["arxiv_id"] for item in second_curated] == [
        "2605.10004",
        "2605.10005",
        "2605.10003",
    ]


def test_staging_files_are_cleaned_on_replace_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_dir = tmp_path / "stage-failure-out"
    original_replace = os.replace
    calls = {"count": 0}

    def failing_replace(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        calls["count"] += 1
        if calls["count"] == 2:
            raise OSError("simulated replace failure")
        return original_replace(
            src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd
        )

    monkeypatch.setattr(os, "replace", failing_replace)
    with pytest.raises(ScreeningInputError) as exc_info:
        screen_fixture(
            FIXTURE_PATH,
            REGISTRY_PATH,
            start_date=START_DATE,
            end_date=END_DATE,
            profile=PROFILE,
            cutoff_ms=CUTOFF_MS,
            output_dir=output_dir,
        )
    assert exc_info.value.code == "output_failed"
    assert list(output_dir.iterdir()) == []


def test_replace_failure_restores_prior_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_dir = tmp_path / "rollback-out"
    baseline, _ = _run(tmp_path, output_name="rollback-out")
    assert baseline.report["counts"]["curated_records"] == 3
    prior = {
        "report.json": b"prior-report",
        "manifest.json": b"prior-manifest",
        "curated.jsonl": b"prior-curated",
    }
    for name, content in prior.items():
        (output_dir / name).write_bytes(content)
    original_replace = os.replace
    calls = {"count": 0}

    def failing_replace(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        calls["count"] += 1
        if calls["count"] == 2:
            raise OSError("simulated replace failure")
        return original_replace(
            src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd
        )

    monkeypatch.setattr(os, "replace", failing_replace)
    with pytest.raises(ScreeningInputError) as exc_info:
        screen_fixture(
            FIXTURE_PATH,
            REGISTRY_PATH,
            start_date=START_DATE,
            end_date=END_DATE,
            profile=PROFILE,
            cutoff_ms=CUTOFF_MS,
            output_dir=output_dir,
        )
    assert exc_info.value.code == "output_failed"
    for name, content in prior.items():
        assert (output_dir / name).read_bytes() == content
    assert not any(".stage." in path.name for path in output_dir.iterdir())
    assert not any(".backup." in path.name for path in output_dir.iterdir())


def test_input_protection_stat_failure_prevents_registry_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quality.screening as screening_module

    registry_dir = tmp_path / "registry"
    shutil.copytree(REGISTRY_PATH, registry_dir)
    before = _directory_snapshot(registry_dir)
    manifest_path = registry_dir / "manifest.json"
    original_stat = os.stat
    original_load_fixture = screening_module.load_screening_fixture
    armed = {"value": False}

    def wrapped_load_fixture(*args, **kwargs):
        loaded = original_load_fixture(*args, **kwargs)
        armed["value"] = True
        return loaded

    def failing_stat(path, *args, **kwargs):
        if (
            armed["value"]
            and isinstance(path, (str, os.PathLike))
            and Path(path) == manifest_path
        ):
            raise OSError("simulated manifest stat failure")
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(
        screening_module, "load_screening_fixture", wrapped_load_fixture
    )
    monkeypatch.setattr(screening_module.os, "stat", failing_stat)
    with pytest.raises(ScreeningInputError) as exc_info:
        screen_fixture(
            FIXTURE_PATH,
            registry_dir,
            start_date=START_DATE,
            end_date=END_DATE,
            profile=PROFILE,
            cutoff_ms=CUTOFF_MS,
            output_dir=registry_dir,
        )
    armed["value"] = False
    error = exc_info.value
    assert error.code == "input_protection_failed"
    assert isinstance(error.__cause__, OSError)
    assert "simulated manifest stat failure" in str(error.__cause__)
    assert _directory_snapshot(registry_dir) == before
    assert load_registry_bundle(registry_dir).snapshot_id


def test_input_protection_fixture_stat_failure_creates_no_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quality.screening as screening_module

    fixture_copy = tmp_path / "fixture.json"
    shutil.copy2(FIXTURE_PATH, fixture_copy)
    fixture_before = fixture_copy.read_bytes()
    registry_before = _directory_snapshot(REGISTRY_PATH)
    output_dir = tmp_path / "stat-failure-out"
    original_stat = os.stat
    original_load_fixture = screening_module.load_screening_fixture
    armed = {"value": False}

    def wrapped_load_fixture(*args, **kwargs):
        loaded = original_load_fixture(*args, **kwargs)
        armed["value"] = True
        return loaded

    def failing_stat(path, *args, **kwargs):
        if (
            armed["value"]
            and isinstance(path, (str, os.PathLike))
            and Path(path) == fixture_copy
        ):
            raise OSError("simulated fixture stat failure")
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(
        screening_module, "load_screening_fixture", wrapped_load_fixture
    )
    monkeypatch.setattr(screening_module.os, "stat", failing_stat)
    with pytest.raises(ScreeningInputError) as exc_info:
        screen_fixture(
            fixture_copy,
            REGISTRY_PATH,
            start_date=START_DATE,
            end_date=END_DATE,
            profile=PROFILE,
            cutoff_ms=CUTOFF_MS,
            output_dir=output_dir,
        )
    armed["value"] = False
    error = exc_info.value
    assert error.code == "input_protection_failed"
    assert isinstance(error.__cause__, OSError)
    assert "simulated fixture stat failure" in str(error.__cause__)
    assert fixture_copy.read_bytes() == fixture_before
    assert not output_dir.exists()
    assert _directory_snapshot(REGISTRY_PATH) == registry_before
    assert load_registry_bundle(REGISTRY_PATH).snapshot_id


def test_incomplete_rollback_retains_recovery_backup_and_reports_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_dir = tmp_path / "incomplete-rollback-out"
    output_dir.mkdir()
    prior = {
        "report.json": b"prior-report-bytes",
        "manifest.json": b"prior-manifest-bytes",
        "curated.jsonl": b"prior-curated-bytes",
    }
    for name, content in prior.items():
        (output_dir / name).write_bytes(content)
    original_replace = os.replace

    def failing_replace(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        if str(dst) == "manifest.json" or ".backup." in str(src):
            raise OSError("simulated commit or restore failure")
        return original_replace(
            src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd
        )

    monkeypatch.setattr(os, "replace", failing_replace)
    with pytest.raises(ScreeningInputError) as exc_info:
        screen_fixture(
            FIXTURE_PATH,
            REGISTRY_PATH,
            start_date=START_DATE,
            end_date=END_DATE,
            profile=PROFILE,
            cutoff_ms=CUTOFF_MS,
            output_dir=output_dir,
        )
    error = exc_info.value
    assert error.code == "incomplete_rollback"
    assert "report.json" in str(error)
    assert "manifest.json" in str(error)
    backup_paths = [
        path for path in output_dir.iterdir() if ".backup." in path.name
    ]
    assert len(backup_paths) == 1
    backup = backup_paths[0]
    assert backup.name in str(error)
    assert backup.read_bytes() == prior["report.json"]
    assert (output_dir / "report.json").read_bytes() != prior["report.json"]
    assert (output_dir / "manifest.json").read_bytes() == prior["manifest.json"]
    assert (output_dir / "curated.jsonl").read_bytes() == prior["curated.jsonl"]
    assert not any(".stage." in path.name for path in output_dir.iterdir())
    assert isinstance(error.__cause__, ScreeningInputError)
    assert error.__cause__.code == "output_failed"
    assert isinstance(error.__cause__.__cause__, OSError)


def test_quality_package_lazy_exports_screening() -> None:
    import quality

    assert quality.screen_fixture is screen_fixture
    assert quality.ScreeningRun.__module__ == "quality.screening"
