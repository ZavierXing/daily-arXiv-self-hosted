"""Round 17 combined worker-to-publication fixture through CLI/cutover paths."""

from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher import plaintext_manifest as plaintext_manifest_module
from publisher.cutover import cutover_to_digest
from publisher.delivery import (
    UNREFERENCED_OBJECTS_KEY,
    DeliveryError,
    prune_unreferenced_objects,
    read_object_bytes,
    referenced_digests,
)
from publisher.manifest import parse_digest_manifest
from publisher.publisher import (
    drain_dirty_from_db,
    rebuild_all_from_db,
)
from quality.models import SEMANTIC_SCHOLAR_SOURCE
from quality.publication_state import load_evidence_dirty_tokens
from quality.storage import (
    allocate_fetch_token,
    list_arxiv_metadata_observations,
    list_citation_observations,
    record_arxiv_metadata_observation,
)
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_STATUS_TERMINAL,
    WorkerFetchResult,
    WorkerSettlement,
    initialize_worker_run,
    run_quality_worker,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from tests.test_round13_publication import _policy
from tests.test_worker import (
    NOW,
    _add_analysis,
    _context,
    _init_store,
    _seed_versioned_paper,
)


def _tracked(c: Any) -> dict[str, int]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (UNREFERENCED_OBJECTS_KEY,)
    ).fetchone()
    if row is None:
        return {}
    return {
        str(k): int(v) for k, v in json.loads(str(row["value"]))["objects"].items()
    }


def _rows_bytes(data_dir: Path, digest: str) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for line in read_object_bytes(data_dir, digest)
        .decode("utf-8")
        .splitlines()
        if line.strip()
    ]


def test_combined_collection_to_publication_fixture(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    c = _init_store(isolated_env)
    try:
        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        store_dir = isolated_env["store_dir"]
        db_path = isolated_env["db_path"]
        policy = _policy()
        old_id = "2612.30001"
        v0_id = "2612.30002"
        excluded_id = "2612.30003"
        missing_id = "2612.30099"

        # Displayed older v1 while a retained v2 exists; synthetic v0; missing.
        _seed_versioned_paper(c, old_id, version=1, now_ms=NOW)
        _seed_versioned_paper(c, old_id, version=2, now_ms=NOW + 1)
        _add_analysis(c, old_id, 1, relevance=10, now_ms=NOW + 2)
        v2_token = allocate_fetch_token(c, NOW + 3)
        assert record_arxiv_metadata_observation(
            c,
            arxiv_id=old_id,
            version=2,
            now_ms=NOW + 3,
            comments="Code: https://github.com/Org/LatestOnly",
            returned_id=f"{old_id}v2",
            fetch_token=v2_token,
            policy=policy,
        ).accepted
        _seed_versioned_paper(c, excluded_id, version=1, now_ms=NOW + 4)
        _add_analysis(
            c,
            excluded_id,
            1,
            decision="EXCLUDE",
            relevance=99,
            now_ms=NOW + 4,
        )
        _seed_versioned_paper(
            c,
            v0_id,
            version=0,
            content_source="legacy_inferred",
            now_ms=NOW + 5,
        )
        _add_analysis(
            c,
            v0_id,
            0,
            profile=LEGACY_IMPORT_PROFILE,
            relevance=5,
            now_ms=NOW + 5,
        )

        # Both locales in the published date: DB English + preserved Chinese.
        zh_name = "2026-12-01_AI_enhanced_Chinese.jsonl"
        zh_bytes = (
            json.dumps(
                {
                    "id": old_id,
                    "title": "保留",
                    "summary": "中文快照",
                },
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh_name).write_bytes(zh_bytes)
        plaintext_manifest_module.update_plaintext_manifest(
            assets_dir / "file-list.txt",
            store_dir=store_dir,
            payload=f"{zh_name}\n".encode("utf-8"),
        )

        # Bootstrap legacy membership then publish displayed v1 + preserved Chinese.
        clean_bootstrap = drain_dirty_from_db(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 6,
            policy=policy,
        )
        assert clean_bootstrap.dates_written in ([], ["2026-12-01"])
        rebuild_all_from_db(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 7,
            policy=policy,
        )
        initial_manifest_lines = set(
            (assets_dir / "file-list.txt").read_text(encoding="utf-8").splitlines()
        )
        assert zh_name in initial_manifest_lines
        assert "2026-12-01_AI_enhanced_English.jsonl" in initial_manifest_lines
        initial_english = [
            json.loads(line)
            for line in (data_dir / "2026-12-01_AI_enhanced_English.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        assert [(row["id"], row["version"]) for row in initial_english] == [
            (old_id, 1),
            (v0_id, 0),
        ]

        create_target_set(
            c,
            _context(),
            targets=[old_id, v0_id, missing_id, f"{old_id}@9"],
        )
        selection_before = initial_english
        initialize_worker_run(
            c,
            run_id="combined_fixture",
            now_ms=NOW + 10,
            lease_ms=1000,
        )
        repo_calls = {"n": 0}

        def citation_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            count = 7 if ctx.item.arxiv_id == old_id else 0
            aid = ctx.item.arxiv_id
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="accepted_count",
                        citation_count=count,
                        returned_arxiv_id=aid,
                    ),
                ),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        def arxiv_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.item.arxiv_id == old_id
            assert ctx.item.target_version == 1
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            comments = (
                "Accepted at MLSys 2026. "
                "Code: https://github.com/Org/DisplayedOld"
            )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="observed",
                        returned_arxiv_id=f"{old_id}v1",
                        comments=comments,
                    ),
                ),
            )

        def repository_handler(ctx: Any) -> WorkerFetchResult:
            repo_calls["n"] += 1
            assert ctx.item.arxiv_id == old_id
            assert ctx.item.target_version == 1
            assert ctx.item.bindings
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            association_id, repo_key = ctx.item.bindings[0]
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="accessible",
                        returned_repo=repo_key,
                        stars=11,
                        forks=2,
                        pushed_at="2026-12-01T12:00:00Z",
                    ),
                ),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        worker = run_quality_worker(
            c,
            store_dir=store_dir,
            handlers={
                SOURCE_CITATION: citation_handler,
                SOURCE_ARXIV: arxiv_handler,
                SOURCE_REPOSITORY: repository_handler,
            },
            run_id="combined_fixture",
            owner_id="fixture-owner",
            now_ms=NOW + 10,
            max_claims=10,
            policy=policy,
        )
        assert worker.claimed_count == 4
        assert worker.settled_count == 4
        assert repo_calls["n"] == 1
        assert worker.state.target_counts() == {
            "displayed": 2,
            "missing_paper": 1,
            "missing_version": 1,
        }
        counts = worker.state.source_counts()
        assert counts[SOURCE_CITATION]["total"] == 2
        assert counts[SOURCE_ARXIV]["total"] == 1
        assert counts[SOURCE_REPOSITORY]["total"] == 1
        assert all(item.status == WORK_STATUS_TERMINAL for item in worker.state.items)
        assert [
            obs.citation_count for obs in list_citation_observations(c, old_id)
        ] == [7]
        assert [
            obs.citation_count for obs in list_citation_observations(c, v0_id)
        ] == [0]
        assert [
            obs.comments for obs in list_arxiv_metadata_observations(c, old_id, 1)
        ] == [
            "Accepted at MLSys 2026. Code: https://github.com/Org/DisplayedOld"
        ]

        # Publish worker evidence to plaintext, then request pending rebuild + v2.
        first_drain = drain_dirty_from_db(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 20,
            policy=policy,
        )
        assert first_drain.dates_written == ["2026-12-01"]
        _add_analysis(c, old_id, 2, relevance=10, now_ms=NOW + 200)
        with write_tx(c):
            c.execute(
                """INSERT INTO schema_meta(key, value)
                   VALUES ('publisher_rebuild_pending', '1')
                   ON CONFLICT(key) DO UPDATE SET value='1'"""
            )
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at,
                                      publisher_dirty_dates.updated_at+1)""",
                ("2026-12-01", NOW + 250),
            )
        tokens_before = {
            row["paper_date"]: int(row["updated_at"])
            for row in c.execute(
                "SELECT paper_date, updated_at FROM publisher_dirty_dates"
            ).fetchall()
        }
        assert tokens_before["2026-12-01"] >= NOW + 250

        # Interrupt the first object install before swap, then retry cutover.
        original_install = publisher_module.install_object
        install_calls = {"n": 0}

        def failing_install(target_data_dir: Any, payload: bytes) -> str:
            install_calls["n"] += 1
            if install_calls["n"] == 1:
                raise OSError("injected pre-swap install failure")
            return original_install(target_data_dir, payload)

        monkeypatch.setattr(
            publisher_module, "install_object", failing_install
        )
        with pytest.raises(OSError, match="injected pre-swap install failure"):
            cutover_to_digest(
                c,
                store_dir=store_dir,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 300,
                policy=policy,
            )
        monkeypatch.setattr(publisher_module, "install_object", original_install)
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is not None

        # Race a second connection's exact v2 acceptance during retry render.
        original_render = publisher_module.render_date_publication
        raced = {"done": False}
        race_armed = {"armed": True}

        def racing_render(*args: Any, **kwargs: Any) -> Any:
            rendered = original_render(*args, **kwargs)
            if race_armed["armed"] and not raced["done"]:
                raced["done"] = True
                other = conn(db_path=db_path, store_dir=store_dir)
                try:
                    accepted = record_arxiv_metadata_observation(
                        other,
                        arxiv_id=old_id,
                        version=2,
                        now_ms=NOW + 400,
                        journal_ref="MLSys 2026",
                        comments="Code: https://github.com/Org/Target",
                        returned_id=f"{old_id}v2",
                        fetch_token=allocate_fetch_token(other, NOW + 400),
                        policy=policy,
                    )
                    assert accepted.accepted is True
                finally:
                    other.close()
            return rendered

        monkeypatch.setattr(
            publisher_module, "render_date_publication", racing_render
        )
        monkeypatch.setattr(
            publisher_module.time, "time", lambda: (NOW + 350) / 1000
        )
        capsys.readouterr()
        assert publisher_module.main(
            [
                "--cutover-digest",
                "--db-path",
                str(db_path),
                "--store-dir",
                str(store_dir),
                "--data-dir",
                str(data_dir),
                "--assets-dir",
                str(assets_dir),
            ]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["dates_written"] == ["2026-12-01"]
        monkeypatch.setattr(
            publisher_module, "render_date_publication", original_render
        )
        assert raced["done"] is True
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is None
        assert [
            (str(row["paper_date"]), int(row["updated_at"]))
            for row in c.execute(
                "SELECT paper_date, updated_at FROM publisher_dirty_dates"
            ).fetchall()
        ] == [("2026-12-01", NOW + 400)]

        first_manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        first_manifest = parse_digest_manifest(first_manifest_bytes)
        assert set(first_manifest["dates"]) == {"2026-12-01"}
        first_entry = first_manifest["dates"]["2026-12-01"]
        assert first_entry["summaries"]["Chinese"]["digest"] == hashlib.sha256(
            zh_bytes
        ).hexdigest()
        assert first_entry["summaries"]["Chinese"]["provenance"] == "preserved_snapshot"
        assert first_entry["summaries"]["English"]["provenance"] == "db_published"
        first_rows = _rows_bytes(
            data_dir, first_entry["summaries"]["English"]["digest"]
        )
        assert [(row["id"], row["version"]) for row in first_rows] == [
            (old_id, 2),
            (v0_id, 0),
        ]
        first_evidence = json.loads(
            read_object_bytes(data_dir, first_entry["evidence_digest"])
        )
        assert first_evidence["members"][old_id]["locales"]["English"][
            "displayed_version"
        ] == 2
        assert (
            first_evidence["members"][old_id]["locales"]["Chinese"]["source"]
            == "preserved_snapshot"
        )
        assert (
            first_evidence["members"][old_id]["locales"]["Chinese"][
                "version_unavailable_reason"
            ]
            == "no_explicit_version"
        )
        assert first_evidence["members"][v0_id]["locales"]["English"][
            "displayed_version"
        ] == 0
        assert first_evidence["citations"][old_id]["count"] == 7
        assert first_evidence["citations"][v0_id]["count"] == 0
        old_digests = referenced_digests(first_manifest)
        old_objects = {
            digest: read_object_bytes(data_dir, digest) for digest in old_digests
        }

        # Next drain exposes the raced v2 acceptance and replaces public objects.
        monkeypatch.setattr(
            publisher_module.time, "time", lambda: (NOW + 500) / 1000
        )
        capsys.readouterr()
        assert publisher_module.main(
            [
                "--drain-dirty",
                "--db-path",
                str(db_path),
                "--store-dir",
                str(store_dir),
                "--data-dir",
                str(data_dir),
                "--assets-dir",
                str(assets_dir),
            ]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["dates_written"] == ["2026-12-01"]
        final_manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        final_manifest = parse_digest_manifest(final_manifest_bytes)
        final_entry = final_manifest["dates"]["2026-12-01"]
        assert final_entry["summaries"]["Chinese"]["digest"] == hashlib.sha256(
            zh_bytes
        ).hexdigest()
        assert final_entry["summaries"]["Chinese"]["provenance"] == "preserved_snapshot"
        final_rows = _rows_bytes(
            data_dir, final_entry["summaries"]["English"]["digest"]
        )
        assert [(row["id"], row["version"]) for row in final_rows] == [
            (old_id, 2),
            (v0_id, 0),
        ]
        final_evidence = json.loads(
            read_object_bytes(data_dir, final_entry["evidence_digest"])
        )
        current_publication = final_evidence["versions"][f"{old_id}@2"][
            "recorded_publication"
        ]
        assert current_publication["current"] is True
        assert current_publication["journal_ref"] == "MLSys 2026"
        assert final_evidence["citations"][old_id]["count"] == 7
        assert final_evidence["members"][v0_id]["locales"]["English"][
            "displayed_version"
        ] == 0
        assert not any(
            row["id"] == excluded_id for row in final_rows
        )
        assert [
            (str(row["paper_date"]), int(row["updated_at"]))
            for row in c.execute(
                "SELECT paper_date, updated_at FROM publisher_dirty_dates"
            ).fetchall()
        ] == []
        assert load_evidence_dirty_tokens(c) == {}

        # Old-reader grace: old manifest objects resolve until grace, then prune.
        retired = old_digests - referenced_digests(final_manifest)
        assert retired
        tracked = _tracked(c)
        assert retired <= set(tracked)
        for digest in old_digests:
            assert read_object_bytes(data_dir, digest) == old_objects[digest]
        retirement = min(tracked[digest] for digest in retired)
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=assets_dir / "file-list.txt",
            now_ms=retirement + 99,
            grace_ms=100,
        ) == []
        for digest in old_digests:
            assert read_object_bytes(data_dir, digest) == old_objects[digest]
        pruned = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=assets_dir / "file-list.txt",
            now_ms=retirement + 100,
            grace_ms=100,
        )
        assert retired <= set(pruned)
        for digest in retired:
            with pytest.raises(DeliveryError):
                read_object_bytes(data_dir, digest)
        for digest in referenced_digests(final_manifest):
            read_object_bytes(data_dir, digest)

        # Following drain is empty and leaves the manifest and tokens unchanged.
        changes_before = c.total_changes
        monkeypatch.setattr(
            publisher_module.time, "time", lambda: (NOW + 600) / 1000
        )
        capsys.readouterr()
        assert publisher_module.main(
            [
                "--drain-dirty",
                "--db-path",
                str(db_path),
                "--store-dir",
                str(store_dir),
                "--data-dir",
                str(data_dir),
                "--assets-dir",
                str(assets_dir),
            ]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["dates_written"] == []
        assert (assets_dir / "file-list.txt").read_bytes() == final_manifest_bytes
        assert c.total_changes == changes_before
        assert [(row["id"], row["version"]) for row in first_rows] == [
            (old_id, 2),
            (v0_id, 0),
        ]
    finally:
        c.close()
