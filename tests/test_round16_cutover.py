"""Round 16 cutover guarded-snapshot, complete-input, and pending-rebuild regressions."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.cutover import cutover_to_digest
from publisher.delivery import read_object_bytes
from publisher.manifest import parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.storage import (
    allocate_fetch_token,
    record_arxiv_metadata_observation,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from storage.schema import dumps_json_strict
from tests.test_round12_publication import (
    DATE,
    DATE2,
    DATE3,
    NOW,
    _add_analysis,
    _dirty_rows,
    _init_store,
    _seed_version,
    _write_manifest,
)
from tests.test_round13_publication import _policy


def _insert_v2_analysis_in_tx(
    c: Any, arxiv_id: str, version: int, *, now_ms: int
) -> None:
    payload = {
        "tldr": "v2 tldr",
        "motivation": "m",
        "method": "me",
        "result": "r",
        "conclusion": "c",
        "topic": "systems",
        "relevance_reason": "reason",
        "deep": False,
        "trend_tags": [],
        "content_tags": ["SWITCHED"],
    }
    c.execute(
        """INSERT INTO analysis_results (
               arxiv_id, version, analysis_profile, input_hash, prompt_version,
               decision, relevance, payload_json, created_at, updated_at
           ) VALUES (?,?,?,?, 'v1', 'INCLUDE', 10, ?, ?, ?)""",
        (
            arxiv_id,
            version,
            "prof_curr",
            f"ih_round16_{arxiv_id}_{version}",
            dumps_json_strict(payload),
            now_ms,
            now_ms,
        ),
    )


def test_task8b_cutover_cli_snapshot_survives_concurrent_v2_observation(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.26201"
        policy = _policy()
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _seed_version(c, aid, version=2, paper_date=DATE, now_ms=NOW + 1)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        with write_tx(c):
            _insert_v2_analysis_in_tx(c, aid, 2, now_ms=NOW + 200)
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, NOW + 300),
            )
        original_render = publisher_module.render_date_publication
        raced = {"done": False}

        def racing_render(*args: Any, **kwargs: Any) -> Any:
            rendered = original_render(*args, **kwargs)
            if not raced["done"]:
                raced["done"] = True
                other = conn(
                    db_path=isolated_env["db_path"],
                    store_dir=isolated_env["store_dir"],
                )
                try:
                    result = record_arxiv_metadata_observation(
                        other,
                        arxiv_id=aid,
                        version=2,
                        now_ms=NOW + 400,
                        journal_ref="MLSys 2026",
                        comments="Code: https://github.com/Org/Target",
                        returned_id=f"{aid}v2",
                        fetch_token=allocate_fetch_token(other, NOW + 400),
                        policy=policy,
                    )
                    assert result.accepted is True
                finally:
                    other.close()
            return rendered

        monkeypatch.setattr(
            publisher_module, "render_date_publication", racing_render
        )
        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        rc = publisher_module.main(
            [
                "--cutover-digest",
                "--db-path",
                str(isolated_env["db_path"]),
                "--store-dir",
                str(isolated_env["store_dir"]),
                "--data-dir",
                str(data_dir),
                "--assets-dir",
                str(assets_dir),
            ]
        )
        assert rc == 0
        assert raced["done"] is True
        assert _dirty_rows(c) == [(DATE, NOW + 400)]
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE}
        first_bytes = read_object_bytes(
            data_dir, manifest["dates"][DATE]["summaries"]["English"]["digest"]
        )
        first_rows = [
            json.loads(line)
            for line in first_bytes.decode("utf-8").splitlines()
            if line.strip()
        ]
        assert len(first_rows) == 1
        assert first_rows[0]["version"] == 2
        assert (
            first_rows[0]["evidence"]["versions"][f"{aid}@2"][
                "recorded_publication"
            ]["current"]
            is False
        )

        next_drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 500,
            policy=policy,
        )
        assert next_drain.dates_written == [DATE]
        assert _dirty_rows(c) == []
        final_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        final_rows = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir,
                final_manifest["dates"][DATE]["summaries"]["English"]["digest"],
            )
            .decode("utf-8")
            .splitlines()
            if line.strip()
        ]
        version_evidence = final_rows[0]["evidence"]["versions"][f"{aid}@2"]
        assert version_evidence["recorded_publication"]["current"] is True
        assert (
            version_evidence["recorded_publication"]["journal_ref"]
            == "MLSys 2026"
        )
    finally:
        c.close()


def test_task8b_cutover_rejects_missing_listed_managed_locale(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        missing = f"{DATE}_AI_enhanced_Chinese.jsonl"
        _write_manifest(assets_dir, [missing])
        original = (assets_dir / "file-list.txt").read_bytes()
        with pytest.raises(publisher_module.PublisherError, match="missing manifest summary"):
            cutover_to_digest(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 100,
                policy=_policy(),
            )
        assert (assets_dir / "file-list.txt").read_bytes() == original
        assert not (assets_dir / "file-list.txt").read_text(
            encoding="utf-8"
        ).lstrip().startswith("{")
    finally:
        c.close()


def test_task8b_cutover_pending_rebuild_materializes_all_selected_dates(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        aid1 = "2612.26211"
        aid2 = "2612.26212"
        _seed_version(c, aid1, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=NOW)
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        # A full-rebuild marker covers a second selected date absent from the old
        # manifest and with no dirty-date row.
        _seed_version(c, aid2, version=1, paper_date=DATE2, now_ms=NOW + 150)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=NOW + 150)
        with write_tx(c):
            c.execute(
                """INSERT INTO schema_meta(key, value)
                   VALUES ('publisher_rebuild_pending', '1')
                   ON CONFLICT(key) DO UPDATE SET value='1'"""
            )
        cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE, DATE2}
        rows2 = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir, manifest["dates"][DATE2]["summaries"]["English"]["digest"]
            )
            .decode("utf-8")
            .splitlines()
            if line.strip()
        ]
        assert [row["id"] for row in rows2] == [aid2]
        assert _dirty_rows(c) == []
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is None
        noop = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert noop.dates_written == []
    finally:
        c.close()


def test_task8b_cutover_recovers_interrupted_retention_rebuild(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as retention_module

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        keep_id = "2612.26221"
        remove_id = "2501.26222"
        old_date = "2025-01-01"
        _seed_version(c, keep_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, keep_id, 1, relevance=9, now_ms=NOW)
        _seed_version(c, remove_id, version=1, paper_date=old_date, now_ms=1_735_689_600_000)
        _add_analysis(c, remove_id, 1, relevance=9, now_ms=1_735_689_600_000)
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)""",
                (old_date, NOW + 50),
            )
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        # Interrupt retention after its DB commit so pending rebuild + dirty token remain.
        def fail_rebuild(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("simulated post-commit rebuild failure")

        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        monkeypatch.setattr(retention_module, "rebuild_all_from_db", fail_rebuild)
        rc, report = retention_module.run_retention(
            dry_run=False,
            store_dir=isolated_env["store_dir"],
            db_path=isolated_env["db_path"],
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            run_cmd=lambda cmd, **kwargs: __import__("subprocess").CompletedProcess(
                cmd, 0, stdout="", stderr=""
            ),
            now_ms_fn=lambda: NOW + 300,
        )
        assert rc == 1 and report["status"] == "failed"
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is not None
        monkeypatch.setattr(
            retention_module,
            "rebuild_all_from_db",
            __import__("publisher.publisher", fromlist=["rebuild_all_from_db"]).rebuild_all_from_db,
        )
        cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE}
        assert old_date not in manifest["dates"]
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is None
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id=?", (remove_id,)
        ).fetchone()[0] == 0
    finally:
        c.close()

def test_task8b_retention_rebuild_commit_before_cutover_is_captured(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as retention_module

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        keep_id = "2612.26241"
        remove_id = "2501.26242"
        old_date = "2025-01-02"
        _seed_version(c, keep_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, keep_id, 1, relevance=9, now_ms=NOW)
        _seed_version(
            c, remove_id, version=1, paper_date=old_date, now_ms=1_735_689_600_000
        )
        _add_analysis(c, remove_id, 1, relevance=9, now_ms=1_735_689_600_000)
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)""",
                (old_date, NOW + 50),
            )
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        assert old_date in {
            line.strip().split("_", 1)[0]
            for line in (assets_dir / "file-list.txt").read_text(
                encoding="utf-8"
            ).splitlines()
        }
        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        rc, report = retention_module.run_retention(
            dry_run=False,
            store_dir=isolated_env["store_dir"],
            db_path=isolated_env["db_path"],
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            run_cmd=lambda cmd, **kwargs: __import__(
                "subprocess"
            ).CompletedProcess(cmd, 0, stdout="", stderr=""),
            now_ms_fn=lambda: NOW + 300,
        )
        assert rc == 0, report
        assert report["status"] == "ok"
        assert old_date not in (assets_dir / "file-list.txt").read_text(
            encoding="utf-8"
        )
        cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE}
        assert old_date not in manifest["dates"]
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id=?", (remove_id,)
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is None
    finally:
        c.close()



def test_task8b_pending_rebuild_matches_full_legacy_cleanup(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        aid = "2612.26231"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        stale_name = f"{DATE3}_AI_enhanced_English.jsonl"
        stale_bytes = (
            json.dumps(
                {
                    "id": "2612.26232v1",
                    "version": 1,
                    "title": "Stale legacy",
                    "summary": "stale",
                    "authors": ["A"],
                    "categories": ["cs.LG"],
                    "primary_category": "cs.LG",
                }
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / stale_name).write_bytes(stale_bytes)
        zh_name = f"{DATE2}_AI_enhanced_Chinese.jsonl"
        zh_bytes = (
            json.dumps(
                {
                    "id": "2612.26233v1",
                    "title": "保留",
                    "summary": "中文",
                },
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh_name).write_bytes(zh_bytes)
        _write_manifest(assets_dir, [stale_name, zh_name])
        with write_tx(c):
            c.execute(
                """INSERT INTO schema_meta(key, value)
                   VALUES ('publisher_rebuild_pending', '1')
                   ON CONFLICT(key) DO UPDATE SET value='1'"""
            )
        cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE, DATE2}
        assert DATE3 not in manifest["dates"]
        assert manifest["dates"][DATE2]["summaries"]["Chinese"] == {
            "digest": hashlib.sha256(zh_bytes).hexdigest(),
            "provenance": "preserved_snapshot",
        }
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone() is None
    finally:
        c.close()
