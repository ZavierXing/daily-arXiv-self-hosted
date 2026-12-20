"""Focused regressions for Round 37 code-review findings."""

from __future__ import annotations

import http.client
import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

import pytest

import test_authorization_manifest as auth_base
import test_identity_worker as wb
import test_publisher_curated as pc
import test_quality_snapshot as qs
from acquisition.transport import HttpResponse
from deploy.api import server as api_server
from deploy.api import store
from publisher.curated import (
    load_curated_repository_evidence,
    unboosted_relevance,
)
from publisher.publisher import (
    drain_dirty_from_db,
    rebuild_all_from_db,
)
from quality.identity import metadata_observation_fingerprint
from quality.identity_storage import record_identity_candidate_failure
from quality.identity_worker import run_identity_worker
from quality.registry import load_registry_bundle
from storage.db import conn, write_tx
from storage.legacy_import import import_legacy_jsonl
from storage.migrate import initialize_database


def test_openalex_worker_uses_live_receipt_clock_and_earliest_backoff(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "live_receipt_clock")
    try:
        clock_state = {"now": 1000}
        transport = wb._QueueTransport(
            HttpResponse(status=429, headers={"Retry-After": "10"}, body=b"")
        )

        def advance_clock(_request: Any) -> None:
            clock_state["now"] = 5000

        transport.before_call = advance_clock
        first = run_identity_worker(
            c,
            wb.REGISTRY_PATH,
            transport=transport,
            config=wb._config(base_backoff_ms=1000, max_backoff_ms=4000),
            clock=lambda: clock_state["now"],
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert first.wait_until_ms == 15_000
        state = c.execute(
            "SELECT health, paused_until, retry_at FROM quality_identity_provider_state "
            "WHERE provider='openalex'"
        ).fetchone()
        assert state is not None
        assert (state["health"], state["paused_until"], state["retry_at"]) == (
            "paused",
            15_000,
            15_000,
        )
        clock_state["now"] = 14_999
        paused_transport = wb._QueueTransport()
        paused = run_identity_worker(
            c,
            wb.REGISTRY_PATH,
            transport=paused_transport,
            config=wb._config(base_backoff_ms=1000, max_backoff_ms=11000),
            clock=lambda: clock_state["now"],
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert paused.status == "waiting"
        assert paused.stopped_reason == "provider_wait"
        assert paused.wait_until_ms == 15_000
        assert paused_transport.calls == []
        clock_state["now"] = 15_000
        resumed_transport = wb._QueueTransport(wb._ok_response())
        resumed = run_identity_worker(
            c,
            wb.REGISTRY_PATH,
            transport=resumed_transport,
            config=wb._config(base_backoff_ms=1000, max_backoff_ms=11000),
            clock=lambda: clock_state["now"],
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert resumed.status == "completed"
        assert len(resumed_transport.calls) == 1
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "earliest_candidate_backoff", seed=False)
    try:
        from quality.authorization import load_current_verified_metadata

        for index, aid in enumerate((wb.ARXIV_ID, "2605.12346")):
            wb._seed_metadata(
                c,
                aid,
                1,
                title=wb.TITLE,
                authors=("Tri Dao",),
                fetch_token=index + 1,
                revision=index + 1,
                observed_at=1000,
            )
            metadata = load_current_verified_metadata(c, aid, 1)
            assert metadata is not None
            record_identity_candidate_failure(
                c,
                "openalex",
                aid,
                1,
                metadata_observation_fingerprint(metadata),
                fetch_token=None,
                outcome="timeout",
                error_class="timeout",
                now_ms=1000,
                terminal=False,
                retry_at=6000 if index == 0 else 10_000,
            )
        result = run_identity_worker(
            c,
            wb.REGISTRY_PATH,
            transport=wb._QueueTransport(),
            config=wb._config(),
            clock=lambda: 2000,
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert result.status == "waiting"
        assert result.stopped_reason == "candidate_backoff"
        assert result.wait_until_ms == 6000
        assert [item.outcome for item in result.outcomes] == [
            "candidate_backoff",
            "candidate_backoff",
        ]
    finally:
        c.close()


def test_curated_and_snapshot_select_latest_repository_observation_and_cutoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    registry = load_registry_bundle(pc.REGISTRY_PATH)

    env = pc._new_env(tmp_path, "latest_repo_publisher")
    c = pc._open(env)
    try:
        seeded = pc._seed_paper(c, "2605.70021")
        pc._add_repo_evidence(
            c,
            seeded,
            observed_at=1000,
            linked_at=1000,
            started_at=1000,
            fetch_token=101,
        )
        with write_tx(c):
            association = c.execute(
                "SELECT association_id FROM quality_repository_associations "
                "WHERE arxiv_id=? AND version=1",
                (seeded.arxiv_id,),
            ).fetchone()
            assert association is not None
            cur = c.execute(
                """INSERT INTO quality_repository_observations (
                       repo_key, canonical_url, archived, stars, forks, pushed_at,
                       observed_at, source, source_version, fetch_token, revision,
                       fact_provenance
                   ) VALUES ('Dao-AILab/flash-attention',
                             'https://github.com/Dao-AILab/flash-attention',
                             1, 10, 2, NULL, 2000, 'github', 'v1', 102, 1,
                             'verified_exact')"""
            )
            c.execute(
                """INSERT INTO quality_repository_association_observations (
                       association_id, observation_id, linked_at
                   ) VALUES (?, ?, 2000)""",
                (int(association["association_id"]), int(cur.lastrowid)),
            )
        evidence = load_curated_repository_evidence(
            c,
            arxiv_id=seeded.arxiv_id,
            version=1,
            registry=registry,
            as_of_ms=pc.NOW,
        )
        verified = [item for item in evidence if item.verified]
        assert [(item.project_id, item.state) for item in verified] == [
            ("flash-attention", "archived")
        ]
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env))
    record = pc._curated_records(env)[0]
    code = record["quality_components"]["code_reproducibility"]
    assert (code["state"], code["value"], code["contribution"]) == (
        "known",
        0.25,
        2.5,
    )

    snapshot_path, _ = qs.build_snapshot_fixture(tmp_path)
    latest = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "latest_repo_snapshot",
        """
        INSERT INTO quality_repository_observations (
            repo_key, canonical_url, archived, stars, forks, pushed_at,
            observed_at, source, source_version, fetch_token, revision,
            fact_provenance
        ) VALUES ('dao-ailab/flash-attention',
                  'https://github.com/Dao-AILab/flash-attention',
                  1, 10, 2, NULL, 1300, 'github', 'v1', 2, 1,
                  'verified_exact');
        INSERT INTO quality_repository_association_observations (
            association_id, observation_id, linked_at
        )
        SELECT a.association_id, o.observation_id, 1300
          FROM quality_repository_associations a,
               quality_repository_observations o
         WHERE a.arxiv_id='2605.50001'
           AND o.repo_key='dao-ailab/flash-attention'
           AND o.fetch_token=2;
        """,
    )
    latest_run = qs._run_snapshot(
        tmp_path, latest, output_name="latest-repo-out"
    )
    latest_record = next(
        item
        for item in latest_run.curated_records
        if item["arxiv_id"] == "2605.50001"
    )
    latest_code = latest_record["quality_components"]["code_reproducibility"]
    assert (latest_code["state"], latest_code["value"], latest_code["contribution"]) == (
        "known",
        0.25,
        2.5,
    )

    future_metadata = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "future_repo_metadata",
        """
        INSERT INTO quality_arxiv_metadata_observations (
            arxiv_id, version, comments, journal_ref, doi, observed_at,
            source, source_version, fetch_token, revision,
            identity_provenance
        )
        SELECT arxiv_id, version, comments, journal_ref, doi, 5000,
               source, source_version, 99, revision, 'verified_exact'
          FROM quality_arxiv_metadata_observations
         WHERE arxiv_id='2605.50001' AND fetch_token=1;
        UPDATE quality_repository_associations
           SET started_observation_id=(
               SELECT observation_id FROM quality_arxiv_metadata_observations
                WHERE arxiv_id='2605.50001' AND fetch_token=99
           )
         WHERE arxiv_id='2605.50001';
        UPDATE quality_repository_declarations
           SET observation_id=(
               SELECT observation_id FROM quality_arxiv_metadata_observations
                WHERE arxiv_id='2605.50001' AND fetch_token=99
           )
         WHERE arxiv_id='2605.50001';
        """,
    )
    future_run = qs._run_snapshot(
        tmp_path, future_metadata, output_name="future-repo-out"
    )
    future_record = next(
        item
        for item in future_run.curated_records
        if item["arxiv_id"] == "2605.50001"
    )
    future_code = future_record["quality_components"]["code_reproducibility"]
    assert future_code["state"] == "unknown"
    assert future_code["contribution"] == 0.0


def test_venue_evidence_reaches_publisher_and_snapshot_from_verified_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "venue_publisher")
    c = pc._open(env)
    try:
        comments_paper = pc._seed_paper(
            c,
            "2605.70011",
            comments="Accepted at NeurIPS 2025",
            relevance=8,
        )
        journal = auth_base.seed_paper(
            c,
            "2605.70012",
            version=1,
            journal_ref="ICML 2025",
            observed_at=1000,
            fetch_token=12,
            revision=12,
        )
        with write_tx(c):
            c.execute(
                "UPDATE papers SET paper_date=? WHERE arxiv_id=?",
                (pc.CURATED_DATE, journal.arxiv_id),
            )
        pc._add_analysis(
            c,
            journal.arxiv_id,
            version=1,
            decision="INCLUDE",
            relevance=8,
            updated_at=1000,
        )
        doi_only = auth_base.seed_paper(
            c,
            "2605.70013",
            version=1,
            doi="10.48550/arXiv.2605.70013",
            observed_at=1000,
            fetch_token=13,
            revision=13,
        )
        with write_tx(c):
            c.execute(
                "UPDATE papers SET paper_date=? WHERE arxiv_id=?",
                (pc.CURATED_DATE, doi_only.arxiv_id),
            )
        pc._add_analysis(
            c,
            doi_only.arxiv_id,
            version=1,
            decision="INCLUDE",
            relevance=8,
            updated_at=1000,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env))
    records = {record["id"]: record for record in pc._curated_records(env)}
    comments_venue = records[comments_paper.arxiv_id]["quality_components"]["venue"]
    assert (
        comments_venue["state"],
        comments_venue["value"],
        comments_venue["contribution"],
        comments_venue["matched"],
    ) == ("known", 1.0, 5.0, ["NeurIPS"])
    assert "verified_venue" in records[comments_paper.arxiv_id]["quality_tags"]
    journal_venue = records[journal.arxiv_id]["quality_components"]["venue"]
    assert (journal_venue["state"], journal_venue["value"], journal_venue["matched"]) == (
        "known",
        1.0,
        ["ICML"],
    )
    doi_venue = records[doi_only.arxiv_id]["quality_components"]["venue"]
    assert (doi_venue["state"], doi_venue["contribution"]) == ("unknown", 0.0)

    venue_snapshot, _ = _make_curated_snapshot(
        tmp_path,
        "venue_snapshot",
        [
            (
                "2605.70014",
                {"comments": "Accepted at NeurIPS 2025"},
            ),
            (
                "2605.70015",
                {"doi": "10.48550/arXiv.2605.70015"},
            ),
        ],
    )
    venue_run = qs._run_snapshot(
        tmp_path, venue_snapshot, output_name="venue-snapshot-out"
    )
    snapshot_records = {record["arxiv_id"]: record for record in venue_run.curated_records}
    snapshot_venue = snapshot_records["2605.70014"]["quality_components"]["venue"]
    assert (snapshot_venue["state"], snapshot_venue["contribution"]) == (
        "known",
        5.0,
    )
    snapshot_doi_venue = snapshot_records["2605.70015"]["quality_components"]["venue"]
    assert (
        snapshot_doi_venue["state"],
        snapshot_doi_venue["contribution"],
    ) == ("unknown", 0.0)


def test_curated_clean_drain_keeps_pinned_cutoff_and_new_evidence_invalidates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "pinned_drain")
    c = pc._open(env)
    try:
        seeded = pc._seed_paper(c, "2605.70031")
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env))
    baseline = pc._outputs(env)
    first_cutoff = pc._curated_records(env)[0]["evidence_cutoff_ms"]
    assert first_cutoff == pc.NOW
    clean = drain_dirty_from_db(**_run_kwargs(env, now_ms=pc.NOW + 1))
    assert clean.dates_written == []
    assert clean.evidence_written == []
    assert clean.files_deleted == []
    assert pc._outputs(env) == baseline
    assert pc._curated_records(env)[0]["evidence_cutoff_ms"] == first_cutoff

    c = pc._open(env)
    try:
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
    changed = drain_dirty_from_db(**_run_kwargs(env, now_ms=pc.NOW + 100))
    assert changed.dates_written == [pc.CURATED_DATE]
    assert pc._outputs(env) != baseline
    record = pc._curated_records(env)[0]
    assert record["evidence_cutoff_ms"] == pc.NOW + 50
    assert record["quality_components"]["code_reproducibility"]["contribution"] == 10.0
    after_change = pc._outputs(env)
    second_clean = drain_dirty_from_db(**_run_kwargs(env, now_ms=pc.NOW + 101))
    assert second_clean.dates_written == []
    assert pc._outputs(env) == after_change


def test_legacy_import_preserves_base_relevance_for_curation_and_screening(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "legacy_base")
    arxiv_id = "2605.70041"
    c = pc._open(env)
    try:
        pc._seed_paper(c, arxiv_id, add_analysis=False)
    finally:
        c.close()
    legacy = {
        "id": f"{arxiv_id}v1",
        "title": f"Title {arxiv_id} v1",
        "summary": f"Summary {arxiv_id} v1.",
        "authors": ["Tri Dao"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": f"https://arxiv.org/abs/{arxiv_id}",
        "pdf": f"https://arxiv.org/pdf/{arxiv_id}",
        "AI": {
            "tldr": "t",
            "motivation": "m",
            "method": "me",
            "result": "r",
            "conclusion": "c",
        },
        "relevance_score": 8,
        "base_relevance_score": 6,
        "trusted_relevance_boost": 2,
        "trusted_author_matches": ["Tri Dao"],
        "trusted_institution_matches": ["Princeton University"],
        "relevance_reason": "fits",
        "topic": "sys",
        "deep": False,
        "trend_tags": [],
    }
    (env["data"] / f"{pc.CURATED_DATE}_AI_enhanced_English.jsonl").write_text(
        json.dumps(legacy, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    imported = import_legacy_jsonl(
        data_dir=env["data"], db_path=env["db_path"], store_dir=env["store"]
    )
    assert imported.results_inserted == 1
    c = pc._open(env)
    try:
        row = c.execute(
            "SELECT * FROM analysis_results WHERE arxiv_id=? AND version=1",
            (arxiv_id,),
        ).fetchone()
        assert row is not None
        assert row["relevance"] == 6
        payload = json.loads(row["payload_json"])
        assert payload["base_relevance_score"] == 6
        assert payload["trusted_relevance_boost"] == 2
        assert unboosted_relevance(row, payload) == 6
    finally:
        c.close()
    rebuild_all_from_db(
        **_run_kwargs(
            env,
            legacy_profiles=["legacy_import_v1"],
            curated_start_date="2026-12-01",
        )
    )
    record = pc._curated_records(env)[0]
    assert record["id"] == arxiv_id
    assert record["relevance_score"] == 6
    relevance = record["quality_components"]["relevance"]
    assert (relevance["value"], relevance["contribution"]) == (0.6, 15.0)

    snapshot_path, _ = qs.build_snapshot_fixture(tmp_path)
    legacy_snapshot = qs._copy_variant(
        tmp_path,
        snapshot_path,
        "legacy_base_snapshot",
        """UPDATE analysis_results
              SET relevance=8, payload_json='{"base_relevance_score":6}'
            WHERE arxiv_id='2605.50001' AND analysis_profile='current';""",
    )
    run = qs._run_snapshot(tmp_path, legacy_snapshot, output_name="legacy-base-out")
    report_paper = next(
        item for item in run.report["papers"] if item["arxiv_id"] == "2605.50001"
    )
    assert report_paper["versions"][0]["analysis_results"][0]["relevance"] == 6
    curated = next(
        item for item in run.curated_records if item["arxiv_id"] == "2605.50001"
    )
    assert curated["quality_components"]["relevance"]["value"] == 0.6


def test_curated_mark_metadata_api_round_trip(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    monkeypatch.setattr(store, "DB_PATH", str(db_path))
    monkeypatch.setenv("ARXIV_STORE_DIR", str(isolated_env["store_dir"]))
    store.initialize_database()
    c = store.conn()
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url,
                       created_at, updated_at
                   ) VALUES ('2605.70051', '2026-12-10', 1000, 1000, 1000, 1000, 1,
                             '["cs.LG"]', 'cs.LG',
                             'https://arxiv.org/abs/2605.70051',
                             'https://arxiv.org/pdf/2605.70051', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash,
                       content_source, arxiv_published_at, arxiv_updated_at,
                       first_seen_at
                   ) VALUES ('2605.70051', 1, 'Curated Mark', 'Summary',
                             '["Tri Dao"]', 'h51', 'arxiv_api', 1000, 1000, 1000)"""
            )
    finally:
        c.close()

    srv = api_server.create_http_server("127.0.0.1", 0)
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        def request(method: str, path: str, body: dict[str, Any] | None = None):
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            try:
                headers = {"X-Auth-User": "alice"}
                payload = None
                if body is not None:
                    payload = json.dumps(body).encode("utf-8")
                    headers["Content-Type"] = "application/json"
                client.request(method, path, body=payload, headers=headers)
                resp = client.getresponse()
                return resp.status, json.loads(resp.read().decode("utf-8"))
            finally:
                client.close()

        curated_meta = {
            "title": "Curated Mark",
            "url": "https://arxiv.org/abs/2605.70051",
            "date": "2026-12-10",
            "categories": ["cs.LG"],
            "relevance_score": 8,
            "topic": "sys",
            "recordKind": "curated",
            "curated": True,
            "quality_rank": 1,
            "quality_score": 78.5,
            "quality_coverage": 0.55,
            "quality_rule_version": "v1",
            "quality_tags": ["verified_author", "verified_repo"],
        }
        code, put_body = request("PUT", "/api/marks/2605.70051", curated_meta)
        assert code == 200 and put_body["marked"] is True
        code, listed = request("GET", "/api/marks")
        assert code == 200
        mark = listed["marks"][0]
        assert mark["id"] == "2605.70051"
        assert mark["curated"] is True
        assert mark["recordKind"] == "curated"
        assert mark["quality_rank"] == 1
        assert mark["quality_score"] == 78.5
        assert mark["quality_coverage"] == 0.55
        assert mark["quality_rule_version"] == "v1"
        assert mark["quality_tags"] == ["verified_author", "verified_repo"]

        forged = dict(curated_meta)
        forged["quality_score"] = 999
        code, _ = request("PUT", "/api/marks/2605.70051", forged)
        assert code == 200
        code, listed = request("GET", "/api/marks")
        mark = listed["marks"][0]
        assert "curated" not in mark
        assert "quality_score" not in mark
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=2)


def _make_curated_snapshot(
    tmp_path: Path,
    name: str,
    papers: list[tuple[str, dict[str, Any]]],
) -> tuple[Path, None]:
    c, db_path, _store_dir = auth_base.open_store(tmp_path, name)
    try:
        for arxiv_id, kwargs in papers:
            seeded = auth_base.seed_paper(
                c,
                arxiv_id,
                version=1,
                observed_at=1000,
                fetch_token=1,
                revision=1,
                **kwargs,
            )
            assert seeded.arxiv_id == arxiv_id
            with write_tx(c):
                c.execute(
                    """INSERT INTO analysis_results (
                           arxiv_id, version, analysis_profile, input_hash,
                           prompt_version, decision, relevance, payload_json,
                           created_at, updated_at
                       ) VALUES (?, 1, 'current', 'ih', 'pv', 'INCLUDE', 8,
                                 '{}', 1500, 1500)""",
                    (arxiv_id,),
                )
    finally:
        c.close()
    snapshot_dir = tmp_path / f"{name}_snapshot"
    snapshot_dir.mkdir()
    snapshot_path = snapshot_dir / "snapshot.sqlite3"
    source = sqlite3.connect(str(db_path))
    target = sqlite3.connect(str(snapshot_path))
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    return snapshot_path, None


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
