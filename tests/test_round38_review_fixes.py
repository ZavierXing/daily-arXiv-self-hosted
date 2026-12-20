"""Focused regressions for Round 38 code-review findings."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_publisher_curated as pc
import test_semantic_scholar_enricher as s2
import test_identity_worker as wb
from acquisition.transport import HttpResponse
from deploy.api import store
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from quality.authorization import validate_authorization_current
from quality.identity import metadata_observation_fingerprint
from quality.identity_models import AnalysisAuthorization
from quality.identity_worker import run_identity_worker
from quality.registry import load_registry_bundle
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata
from quality.semantic_scholar import (
    S2_STATUS_REDIRECT,
    S2_STATUS_VERIFIED,
    semantic_scholar_identity_lookup_path,
)
from quality.semantic_scholar_worker import (
    SemanticScholarWorkerConfig,
    main as semantic_scholar_main,
)
from storage.db import write_tx
from storage.migrate import initialize_database


def _run_oa(
    c: Any,
    transport: Any,
    *,
    registry_path: str | Path = wb.REGISTRY_PATH,
    clock: Any = None,
    disk_free_bytes: Any = None,
    **overrides: Any,
):
    return run_identity_worker(
        c,
        registry_path,
        transport=transport,
        config=wb._config(**overrides),
        clock=clock if clock is not None else (lambda: wb.NOW),
        monotonic=lambda: 0.0,
        disk_free_bytes=(
            disk_free_bytes if disk_free_bytes is not None else (lambda: 10**12)
        ),
    )


def _run_s2(
    c: Any,
    transport: Any,
    *,
    registry_path: str | Path = s2.REGISTRY_PATH,
    candidates: Any = None,
    clock: Any = None,
    monotonic: Any = None,
    free_bytes: Any = None,
    **overrides: Any,
):
    return s2.run_semantic_scholar_worker(
        c,
        registry_path,
        candidates=[(wb.ARXIV_ID, 1)] if candidates is None else candidates,
        config=s2._s2_config(**overrides),
        transport=transport,
        clock=clock if clock is not None else (lambda: s2.NOW + 10),
        monotonic=monotonic if monotonic is not None else (lambda: 0.0),
        free_bytes_fn=free_bytes if free_bytes is not None else (lambda: 10**12),
    )


def test_registry_rollback_establishes_new_current_resolution(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "registry_rollback")
    try:
        registry_b = pc._registry_with_project_repo(
            tmp_path, "NewOrg/Repo", "https://github.com/NewOrg/Repo"
        )
        registry_a = load_registry_bundle(wb.REGISTRY_PATH)
        first = _run_oa(c, wb._QueueTransport(wb._ok_response()))
        assert first.status == "completed"
        first_resolution = first.outcomes[0].resolution_id
        assert first_resolution is not None

        second = _run_oa(
            c,
            wb._QueueTransport(),
            registry_path=registry_b,
        )
        assert second.outcomes[0].outcome == "cached_observation"
        second_resolution = second.outcomes[0].resolution_id
        assert second_resolution is not None
        assert second_resolution != first_resolution

        third = _run_oa(c, wb._QueueTransport(), registry_path=wb.REGISTRY_PATH)
        assert third.status == "completed"
        third_outcome = third.outcomes[0]
        assert third_outcome.outcome != "cached_resolution"
        latest = c.execute(
            "SELECT resolution_id, registry_snapshot_id, pre_analysis_eligible "
            "FROM quality_identity_resolutions ORDER BY resolution_id DESC LIMIT 1"
        ).fetchone()
        assert latest is not None
        assert int(latest["resolution_id"]) == third_outcome.resolution_id
        assert int(latest["resolution_id"]) > int(second_resolution)
        assert latest["registry_snapshot_id"] == registry_a.snapshot_id
        assert int(latest["pre_analysis_eligible"]) == 1
        row = c.execute(
            "SELECT * FROM quality_identity_resolutions "
            "ORDER BY resolution_id DESC LIMIT 1"
        ).fetchone()
        assert row is not None
        auth = AnalysisAuthorization(
            batch_id="batch-rollback",
            report_id="report-rollback",
            arxiv_id=wb.ARXIV_ID,
            version=1,
            analysis_profile="current",
            resolution_fingerprint=str(row["resolution_fingerprint"]),
            metadata_observation_fingerprint=str(
                row["metadata_observation_fingerprint"]
            ),
            registry_snapshot_id=str(row["registry_snapshot_id"]),
            identity_rule_version=str(row["identity_rule_version"]),
            eligibility_rule_version=str(row["eligibility_rule_version"]),
            state="active",
            expires_at_ms=None,
        )
        assert validate_authorization_current(
            c,
            auth,
            now_ms=wb.NOW + 10,
            registry=registry_a,
        ) == (True, None)
    finally:
        c.close()


def test_venue_evidence_rejects_rejected_and_submitted_context() -> None:
    table = load_venue_table()

    def metadata(**kwargs: Any) -> Any:
        values = {
            "identity_provenance": "verified_exact",
            "source": "arxiv",
            "observed_at": 1000,
            "comments": None,
            "journal_ref": None,
            "doi": "10.1000/example",
        }
        values.update(kwargs)
        return SimpleNamespace(**values)

    for text in (
        "Rejected from ICML 2025",
        "Submitted to NeurIPS 2025",
        "Under review at ICLR 2025",
        "Not accepted at NeurIPS 2025",
        "Withdrawn from OSDI 2025",
        "Submission to EUROSYS 2025",
    ):
        assert venue_evidence_from_metadata(
            metadata(comments=text), table
        ) == ()
        assert venue_evidence_from_metadata(
            metadata(journal_ref=text), table
        ) == ()

    accepted = venue_evidence_from_metadata(
        metadata(comments="Accepted at NeurIPS 2025"), table
    )
    assert [(item.venue_id, item.year, item.basis, item.verified) for item in accepted] == [
        ("NeurIPS", 2025, "comments", True)
    ]
    to_appear = venue_evidence_from_metadata(
        metadata(comments="To appear in ICML 2025"), table
    )
    assert [item.venue_id for item in to_appear] == ["ICML"]
    journal = venue_evidence_from_metadata(
        metadata(journal_ref="NeurIPS 2025"), table
    )
    assert [(item.venue_id, item.basis) for item in journal] == [
        ("NeurIPS", "journal_ref")
    ]
    mixed = venue_evidence_from_metadata(
        metadata(comments="Accepted at NeurIPS 2025; Submitted to ICML 2025"), table
    )
    assert [item.venue_id for item in mixed] == ["NeurIPS"]
    assert venue_evidence_from_metadata(
        metadata(comments="NeurIPS 2025"), table
    ) == ()


def test_s2_candidates_beyond_first_batch_are_reachable(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "s2_batch_progress", seed=False)
    try:
        first_id = wb.ARXIV_ID
        second_id = "2605.12346"
        wb._seed_metadata(
            c,
            first_id,
            1,
            title=wb.TITLE,
            authors=("Tri Dao",),
            fetch_token=1,
            revision=1,
            observed_at=1000,
        )
        wb._seed_metadata(
            c,
            second_id,
            1,
            title=wb.TITLE,
            authors=("Tri Dao",),
            fetch_token=2,
            revision=2,
            observed_at=1000,
        )
        first_transport = wb._QueueTransport(
            s2._s2_response(s2._s2_payload(first_id))
        )
        first = _run_s2(
            c,
            first_transport,
            candidates=[(first_id, 1), (second_id, 1)],
            batch_size=1,
            min_interval_ms=0,
        )
        assert (first.status, first.claims, first.requests_sent) == (
            "completed",
            1,
            1,
        )
        assert len(first_transport.calls) == 1
        assert [item.arxiv_id for item in first.outcomes] == [first_id]
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations "
                "WHERE provider='semantic_scholar' AND arxiv_id=?",
                (first_id,),
            ).fetchone()[0]
            == 1
        )
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations "
                "WHERE provider='semantic_scholar' AND arxiv_id=?",
                (second_id,),
            ).fetchone()[0]
            == 0
        )

        second_transport = wb._QueueTransport(
            s2._s2_response(s2._s2_payload(second_id))
        )
        second = _run_s2(
            c,
            second_transport,
            candidates=[(first_id, 1), (second_id, 1)],
            batch_size=1,
            min_interval_ms=0,
        )
        assert (second.status, second.claims, second.requests_sent) == (
            "completed",
            1,
            1,
        )
        assert len(second_transport.calls) == 1
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations "
                "WHERE provider='semantic_scholar' AND arxiv_id=?",
                (second_id,),
            ).fetchone()[0]
            == 1
        )
    finally:
        c.close()


def test_cached_writes_respect_disk_and_elapsed_ceilings_both_workers(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "oa_cached_ceiling")
    try:
        registry_b = pc._registry_with_project_repo(
            tmp_path, "NewOrg/Repo", "https://github.com/NewOrg/Repo"
        )
        first = _run_oa(c, wb._QueueTransport(wb._ok_response()))
        assert first.status == "completed"
        resolutions_before = c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions"
        ).fetchone()[0]
        disk_stopped = _run_oa(
            c,
            wb._QueueTransport(),
            registry_path=registry_b,
            min_free_bytes=100,
            disk_free_bytes=lambda: 0,
        )
        assert (disk_stopped.status, disk_stopped.stopped_reason) == (
            "partial",
            "disk_ceiling",
        )
        assert disk_stopped.resolutions_written == 0
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions"
            ).fetchone()[0]
            == resolutions_before
        )
        elapsed_stopped = _run_oa(
            c,
            wb._QueueTransport(),
            registry_path=registry_b,
            max_elapsed_ms=0,
        )
        assert (elapsed_stopped.status, elapsed_stopped.stopped_reason) == (
            "partial",
            "elapsed_ceiling",
        )
        assert elapsed_stopped.resolutions_written == 0
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions"
            ).fetchone()[0]
            == resolutions_before
        )
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "s2_cached_ceiling")
    try:
        _seed = wb._run_worker(c, wb._QueueTransport(wb._ok_response()))
        assert _seed.status == "completed"
        (tmp_path / "s2reg").mkdir()
        registry_b = pc._registry_with_project_repo(
            tmp_path / "s2reg", "NewOrg/Repo", "https://github.com/NewOrg/Repo"
        )
        first_s2 = _run_s2(
            c,
            wb._QueueTransport(s2._s2_response(s2._s2_payload())),
        )
        assert first_s2.status == "completed"
        resolutions_before = c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions"
        ).fetchone()[0]
        disk_stopped = _run_s2(
            c,
            wb._QueueTransport(),
            registry_path=registry_b,
            min_free_bytes=100,
            free_bytes=lambda: 0,
        )
        assert (disk_stopped.status, disk_stopped.stopped_reason) == (
            "partial",
            "disk_ceiling",
        )
        assert disk_stopped.resolutions_written == 0
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions"
            ).fetchone()[0]
            == resolutions_before
        )
        elapsed_stopped = _run_s2(
            c,
            wb._QueueTransport(),
            registry_path=registry_b,
            max_elapsed_ms=0,
        )
        assert (elapsed_stopped.status, elapsed_stopped.stopped_reason) == (
            "partial",
            "elapsed_ceiling",
        )
        assert elapsed_stopped.resolutions_written == 0
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions"
            ).fetchone()[0]
            == resolutions_before
        )
    finally:
        c.close()


def test_s2_redirect_hops_respect_min_interval(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "s2_redirect_interval")
    try:
        requested = semantic_scholar_identity_lookup_path(wb.ARXIV_ID, 1)
        path, query = requested.split("?", 1)
        equivalent_location = (
            f"https://{s2.SEMANTIC_SCHOLAR_API_HOST}{path}?"
            f"{query.replace(',', '%2C')}"
        )
        clock = {"now": s2.NOW + 10}
        transport = wb._QueueTransport(
            s2._s2_response(
                status=302,
                headers={"Location": equivalent_location},
                body=b"",
            ),
            s2._s2_response(s2._s2_payload()),
        )
        result = _run_s2(
            c,
            transport,
            clock=lambda: clock["now"],
            min_interval_ms=3000,
        )
        assert len(transport.calls) == 1
        assert result.requests_sent == 1
        assert result.status == "partial"
        assert result.stopped_reason == "ceiling_exceeded"
        assert result.outcomes[0].outcome == "ceiling_exceeded"
    finally:
        c.close()


def test_curated_backward_publication_bounds_future_repository_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "backward_cutoff")
    c = pc._open(env)
    try:
        seeded = pc._seed_paper(c, "2605.70061")
        pc._add_repo_evidence(
            c,
            seeded,
            observed_at=pc.NOW + 50,
            linked_at=pc.NOW + 50,
            started_at=1000,
            fetch_token=201,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, now_ms=pc.NOW + 100))
    assert (
        pc._curated_records(env)[0]["quality_components"][
            "code_reproducibility"
        ]["contribution"]
        == 10.0
    )
    rebuild_all_from_db(**_run_kwargs(env, now_ms=pc.NOW))
    record = pc._curated_records(env)[0]
    assert record["evidence_cutoff_ms"] <= pc.NOW
    code = record["quality_components"]["code_reproducibility"]
    assert code["contribution"] != 10.0
    assert code["state"] == "inferred"
    assert code["contribution"] == 2.5
    before = pc._outputs(env)
    rep = drain_dirty_from_db(**_run_kwargs(env, now_ms=pc.NOW))
    assert rep.dates_written == []
    assert pc._outputs(env) == before


def test_s2_cli_master_disable_overrides_enabled_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        SemanticScholarWorkerConfig.from_env(
            {"IDENTITY_ENRICHER_ENABLED": "0"}, enabled=True
        ).enabled
        is False
    )
    assert (
        SemanticScholarWorkerConfig.from_env(
            {
                "SEMANTIC_SCHOLAR_ENRICHER_ENABLED": "1",
                "IDENTITY_ENRICHER_ENABLED": "false",
            },
            enabled=True,
        ).enabled
        is False
    )
    assert (
        SemanticScholarWorkerConfig.from_env(
            {"IDENTITY_ENRICHER_ENABLED": "1"}, enabled=True
        ).enabled
        is True
    )
    monkeypatch.setenv("IDENTITY_ENRICHER_ENABLED", "0")
    store_dir = tmp_path / "cli_master_disabled"
    rc = semantic_scholar_main(
        [
            "--once",
            "--enabled",
            "--registry",
            str(s2.REGISTRY_PATH),
            "--candidate",
            wb.ARXIV_ID,
            "--store-dir",
            str(store_dir),
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["enabled"] is False
    assert payload["status"] == "disabled"
    assert not store_dir.exists()


def test_rekey_user_transfers_metadata_only_with_moved_mark(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    monkeypatch.setattr(store, "DB_PATH", str(db_path))
    monkeypatch.setenv("ARXIV_STORE_DIR", str(isolated_env["store_dir"]))
    store.initialize_database()
    curated = {
        "title": "Curated",
        "categories": ["cs.LG"],
        "recordKind": "curated",
        "curated": True,
        "quality_rank": 1,
        "quality_score": 80.0,
        "quality_coverage": 0.5,
        "quality_rule_version": "v1",
        "quality_tags": ["verified_author"],
    }
    store.mark_put("src", "2605.70071", curated)
    store.mark_put(
        "dst",
        "2605.70071",
        {"title": "Legacy", "categories": ["cs.LG"]},
    )
    moved_marks, moved_reviews = store.rekey_user("src", "dst")
    assert (moved_marks, moved_reviews) == (0, 0)
    listed = store.mark_list("dst")
    assert len(listed) == 1
    assert listed[0]["title"] == "Legacy"
    assert "curated" not in listed[0]
    assert "quality_score" not in listed[0]
    c = store.conn()
    try:
        assert c.execute(
            "SELECT COUNT(*) FROM mark_metadata WHERE user='dst'"
        ).fetchone()[0] == 0
    finally:
        c.close()

    store.mark_put("src", "2605.70072", curated)
    moved_marks, _ = store.rekey_user("src", "dst")
    assert moved_marks == 1
    listed = {item["id"]: item for item in store.mark_list("dst")}
    assert listed["2605.70072"]["curated"] is True
    assert listed["2605.70072"]["quality_rank"] == 1
    assert listed["2605.70071"].get("curated") is None


def _run_kwargs(env: Any, **overrides: Any) -> dict[str, Any]:
    values = {
        "db_path": env["db_path"],
        "store_dir": env["store"],
        "data_dir": env["data"],
        "assets_dir": env["assets"],
        "current_profile": pc.PROFILE,
        "legacy_profiles": [],
        "now_ms": pc.NOW,
        "curated_only": True,
        "registry_path": pc.REGISTRY_PATH,
        "curated_start_date": "2026-12-01",
    }
    values.update(overrides)
    return values
