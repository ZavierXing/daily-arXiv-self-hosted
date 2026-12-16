"""Round 15 task8b coordinated legacy-to-digest cutover regressions."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.cutover import cutover_to_digest
from publisher.delivery import (
    UNREFERENCED_OBJECTS_KEY,
    digest_manifest_bytes,
    install_object,
    object_path,
    parse_digest_manifest as _unused_parse,
    read_object_bytes,
    referenced_digests,
    verify_manifest_objects,
)
from publisher.manifest import parse_digest_manifest
from publisher.publisher import (
    drain_dirty_from_db,
    rebuild_all_from_db,
)
from publisher.render import evidence_filename_for_date
from quality.publication_state import load_evidence_dirty_tokens
from quality.storage import record_citation_observation
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import write_tx
from storage.locks import file_lock
from tests.test_round12_publication import (
    DATE,
    DATE2,
    DATE3,
    NOW,
    _add_analysis,
    _bump_fetch,
    _dirty_rows,
    _init_store,
    _read_manifest,
    _read_summary,
    _seed_version,
    _write_manifest,
)
from tests.test_round13_publication import _policy


def _zh_snapshot_row(arxiv_id: str) -> bytes:
    row = {
        "id": f"{arxiv_id}v1",
        "title": "保留中文摘要",
        "summary": "中文摘要",
    }
    return (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")


def _seed_legacy_publication(
    c: Any,
    *,
    data_dir: Path,
    assets_dir: Path,
    policy: Any,
    removed_id: str = "2612.25401",
    keep_id: str = "2612.25402",
    zh_id: str = "2612.25499",
) -> dict[str, Any]:
    _seed_version(c, removed_id, version=1, paper_date=DATE2, now_ms=NOW)
    _add_analysis(c, removed_id, 1, relevance=7, now_ms=NOW)
    _seed_version(c, keep_id, version=1, paper_date=DATE3, now_ms=NOW + 1)
    _add_analysis(c, keep_id, 1, relevance=9, now_ms=NOW + 1)
    assert record_citation_observation(
        c,
        arxiv_id=keep_id,
        citation_count=6,
        returned_arxiv_id=keep_id,
        now_ms=NOW + 10,
        fetch_token=_bump_fetch(c, NOW + 10),
        policy=policy,
    ).accepted
    zh_name = f"{DATE3}_AI_enhanced_Chinese.jsonl"
    zh_bytes = _zh_snapshot_row(zh_id)
    (data_dir / zh_name).write_bytes(zh_bytes)
    _write_manifest(assets_dir, [zh_name])
    rebuild_all_from_db(
        c,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile="prof_curr",
        legacy_profiles=[LEGACY_IMPORT_PROFILE],
        now_ms=NOW + 100,
        policy=policy,
    )
    en_removed = f"{DATE2}_AI_enhanced_English.jsonl"
    en_keep = f"{DATE3}_AI_enhanced_English.jsonl"
    assert (data_dir / en_removed).is_file()
    assert (data_dir / en_keep).is_file()
    assert _read_manifest(assets_dir) == sorted([zh_name, en_removed, en_keep])
    return {
        "removed_id": removed_id,
        "keep_id": keep_id,
        "zh_id": zh_id,
        "zh_name": zh_name,
        "zh_bytes": zh_bytes,
        "en_removed": en_removed,
        "en_keep": en_keep,
        "en_keep_bytes": (data_dir / en_keep).read_bytes(),
        "evidence_keep_bytes": (
            data_dir / evidence_filename_for_date(DATE3)
        ).read_bytes(),
    }


def _seed_new_and_remove_before_cutover(c: Any, fixture: dict[str, Any]) -> str:
    new_id = "2612.25403"
    _seed_version(c, new_id, version=1, paper_date=DATE, now_ms=NOW + 200)
    _add_analysis(c, new_id, 1, relevance=10, now_ms=NOW + 200)
    with write_tx(c):
        c.execute(
            """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
               VALUES (?, ?)
               ON CONFLICT(paper_date) DO UPDATE SET
                   updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
            (DATE, NOW + 500),
        )
        removed_id = fixture["removed_id"]
        c.execute("DELETE FROM analysis_results WHERE arxiv_id=?", (removed_id,))
        c.execute("DELETE FROM paper_versions WHERE arxiv_id=?", (removed_id,))
        c.execute("DELETE FROM papers WHERE arxiv_id=?", (removed_id,))
        c.execute(
            """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
               VALUES (?, ?)
               ON CONFLICT(paper_date) DO UPDATE SET
                   updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
            (DATE2, NOW + 501),
        )
    return new_id


def _tracked_objects(c: Any) -> dict[str, int]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (UNREFERENCED_OBJECTS_KEY,)
    ).fetchone()
    if row is None:
        return {}
    return {
        str(k): int(v)
        for k, v in json.loads(str(row["value"]))["objects"].items()
    }


def test_task8b_cutover_carries_untouched_locales_renders_dirty_and_is_idempotent(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        fixture = _seed_legacy_publication(
            c, data_dir=data_dir, assets_dir=assets_dir, policy=policy
        )
        legacy_manifest = (assets_dir / "file-list.txt").read_bytes()

        # Clean legacy drain writes nothing and never switches format.
        clean = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        assert clean.dates_written == []
        assert (assets_dir / "file-list.txt").read_bytes() == legacy_manifest

        new_id = _seed_new_and_remove_before_cutover(c, fixture)
        assert [date for date, _ in _dirty_rows(c)] == [DATE, DATE2]
        cutover_as_of = NOW + 1100
        report = cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=cutover_as_of,
            policy=policy,
        )
        manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        manifest = parse_digest_manifest(manifest_bytes)
        assert set(manifest["dates"]) == {DATE, DATE3}
        assert DATE2 not in manifest["dates"]
        assert sorted(report.dates_written) == [DATE, DATE3]
        verify_manifest_objects(data_dir, manifest)

        new_entry = manifest["dates"][DATE]
        assert new_entry["summaries"]["English"]["provenance"] == "db_published"
        new_rows = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir, new_entry["summaries"]["English"]["digest"]
            )
            .decode("utf-8")
            .splitlines()
        ]
        assert [row["id"] for row in new_rows] == [new_id]
        assert "evidence_digest" in new_entry

        keep_entry = manifest["dates"][DATE3]
        assert keep_entry["summaries"]["English"] == {
            "digest": hashlib.sha256(fixture["en_keep_bytes"]).hexdigest(),
            "provenance": "db_published",
        }
        assert keep_entry["summaries"]["Chinese"] == {
            "digest": hashlib.sha256(fixture["zh_bytes"]).hexdigest(),
            "provenance": "preserved_snapshot",
        }
        assert keep_entry["evidence_digest"] == hashlib.sha256(
            fixture["evidence_keep_bytes"]
        ).hexdigest()
        assert (
            read_object_bytes(
                data_dir, keep_entry["summaries"]["Chinese"]["digest"]
            )
            == fixture["zh_bytes"]
        )
        assert (
            read_object_bytes(data_dir, keep_entry["evidence_digest"])
            == fixture["evidence_keep_bytes"]
        )
        assert _dirty_rows(c) == []
        assert load_evidence_dirty_tokens(c) == {}

        # Empty drain after cutover changes nothing, including manifest bytes.
        after = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=cutover_as_of + 100,
            policy=policy,
        )
        assert after.dates_written == []
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes

        # A second explicit cutover is an idempotent no-op on the active digest root.
        repeat = cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=cutover_as_of + 200,
            policy=policy,
        )
        assert repeat.dates_written == []
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes
    finally:
        c.close()


def test_task8b_cutover_carries_untouched_chinese_only_date(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        zh_name = f"{DATE2}_AI_enhanced_Chinese.jsonl"
        zh_bytes = _zh_snapshot_row("2612.25412")
        (data_dir / zh_name).write_bytes(zh_bytes)
        _write_manifest(assets_dir, [zh_name])
        policy = _policy()
        cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE2}
        entry = manifest["dates"][DATE2]
        assert set(entry["summaries"]) == {"Chinese"}
        assert entry["summaries"]["Chinese"] == {
            "digest": hashlib.sha256(zh_bytes).hexdigest(),
            "provenance": "preserved_snapshot",
        }
        assert read_object_bytes(
            data_dir, entry["summaries"]["Chinese"]["digest"]
        ) == zh_bytes
        verify_manifest_objects(data_dir, manifest)
        from quality.publication_state import load_fanout_membership

        membership, _has_state = load_fanout_membership(c)
        assert membership[DATE2]["papers"]["2612.25412"] == {
            "displayed_versions": [],
            "preserved_versions": [1],
        }
    finally:
        c.close()


def test_task8b_cutover_cli_switches_format(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        aid = "2612.25411"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        en_name = f"{DATE}_AI_enhanced_English.jsonl"
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        assert _read_manifest(assets_dir) == [en_name]
    finally:
        c.close()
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
    manifest = parse_digest_manifest(
        (assets_dir / "file-list.txt").read_bytes()
    )
    assert set(manifest["dates"]) == {DATE}
    verify_manifest_objects(data_dir, manifest)


def test_task8b_cutover_failure_before_swap_preserves_legacy_dirty_and_tracks_staged_objects(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        fixture = _seed_legacy_publication(
            c, data_dir=data_dir, assets_dir=assets_dir, policy=policy
        )
        new_id = _seed_new_and_remove_before_cutover(c, fixture)
        legacy_manifest = (assets_dir / "file-list.txt").read_bytes()
        dirty_before = _dirty_rows(c)
        original_replace = publisher_module._atomic_replace_text

        def fail_before_swap(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("interrupted before manifest swap")

        monkeypatch.setattr(
            publisher_module, "_atomic_replace_text", fail_before_swap
        )
        with pytest.raises(RuntimeError, match="interrupted before manifest swap"):
            cutover_to_digest(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 1200,
                policy=policy,
            )
        monkeypatch.setattr(
            publisher_module, "_atomic_replace_text", original_replace
        )
        assert (assets_dir / "file-list.txt").read_bytes() == legacy_manifest
        assert _dirty_rows(c) == dirty_before
        assert load_evidence_dirty_tokens(c) == {}
        assert (data_dir / fixture["en_keep"]).read_bytes() == fixture["en_keep_bytes"]
        tracked = _tracked_objects(c)
        objects_dir = data_dir / "objects"
        present = {p.name for p in objects_dir.iterdir() if p.is_file()}
        assert present
        assert present <= set(tracked)
        assert all(ts >= NOW + 1200 for ts in tracked.values())

        # Retry from the unchanged legacy root consumes the captured dirty work once.
        retry = cutover_to_digest(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 1300,
            policy=policy,
        )
        manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(manifest["dates"]) == {DATE, DATE3}
        assert sorted(retry.dates_written) == [DATE, DATE3]
        assert _dirty_rows(c) == []
        verify_manifest_objects(data_dir, manifest)
        new_rows = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir, manifest["dates"][DATE]["summaries"]["English"]["digest"]
            )
            .decode("utf-8")
            .splitlines()
        ]
        assert [row["id"] for row in new_rows] == [new_id]
        assert not (set(_tracked_objects(c)) & referenced_digests(manifest))
    finally:
        c.close()


def test_task8b_cutover_failure_after_swap_keeps_complete_digest_and_dirty_replay(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        fixture = _seed_legacy_publication(
            c, data_dir=data_dir, assets_dir=assets_dir, policy=policy
        )
        new_id = _seed_new_and_remove_before_cutover(c, fixture)
        dirty_before = _dirty_rows(c)
        original_clear = publisher_module._clear_observed_dirty_tokens

        def fail_after_swap(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("interrupted after manifest swap")

        monkeypatch.setattr(
            publisher_module, "_clear_observed_dirty_tokens", fail_after_swap
        )
        with pytest.raises(RuntimeError, match="interrupted after manifest swap"):
            cutover_to_digest(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 1400,
                policy=policy,
            )
        monkeypatch.setattr(
            publisher_module, "_clear_observed_dirty_tokens", original_clear
        )
        manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        manifest = parse_digest_manifest(manifest_bytes)
        assert set(manifest["dates"]) == {DATE, DATE3}
        verify_manifest_objects(data_dir, manifest)
        assert _dirty_rows(c) == dirty_before
        rows = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir, manifest["dates"][DATE]["summaries"]["English"]["digest"]
            )
            .decode("utf-8")
            .splitlines()
        ]
        assert [row["id"] for row in rows] == [new_id]

        # Dirty work replays safely through the now-active digest manifest.
        replay = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 1500,
            policy=policy,
        )
        assert replay.dates_written == [DATE, DATE2]
        assert _dirty_rows(c) == []
        final_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert set(final_manifest["dates"]) == {DATE, DATE3}
        verify_manifest_objects(data_dir, final_manifest)
        final_rows = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir,
                final_manifest["dates"][DATE]["summaries"]["English"]["digest"],
            )
            .decode("utf-8")
            .splitlines()
        ]
        assert [row["id"] for row in final_rows] == [new_id]
    finally:
        c.close()


def test_task8b_waiting_drain_and_retention_operate_on_digest_after_swap(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as retention_module

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        fixture = _seed_legacy_publication(
            c, data_dir=data_dir, assets_dir=assets_dir, policy=policy
        )
        # A change committed before cutover acquisition is drained into legacy plaintext first.
        new_id = _seed_new_and_remove_before_cutover(c, fixture)
        legacy_drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert legacy_drain.dates_written == [DATE]
        assert fixture["en_removed"] in legacy_drain.files_deleted
        assert _read_manifest(assets_dir) == sorted(
            [
                fixture["zh_name"],
                fixture["en_keep"],
                f"{DATE}_AI_enhanced_English.jsonl",
            ]
        )
        assert not (assets_dir / "file-list.txt").read_text(
            encoding="utf-8"
        ).lstrip().startswith("{")

        # Prepare a new date token that arrives while cutover holds the lock.
        late_id = "2612.25404"
        _seed_version(c, late_id, version=1, paper_date=DATE3, now_ms=NOW + 450)
        _add_analysis(c, late_id, 1, relevance=8, now_ms=NOW + 450)
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE3, NOW + 460),
            )
        # Also seed an expired paper for retention waiting through the swap.
        profile = "prof_curr"
        old_date = "2025-01-01"
        old_ms = 1_735_689_600_000
        expired_id = "2501.00991"
        _seed_version(
            c, expired_id, version=1, paper_date=old_date, now_ms=old_ms
        )
        _add_analysis(c, expired_id, 1, relevance=9, now_ms=old_ms)
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (old_date, NOW + 469),
            )
        # Publish the expired paper on plaintext before cutover so retention has work.
        expiring = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 470,
            policy=policy,
        )
        assert sorted(expiring.dates_written) == sorted([DATE3, old_date])
        # Remove the late dirty token so cutover snapshot is fixed, then inject it again
        # while cutover is paused just before manifest replacement.
        with write_tx(c):
            c.execute("DELETE FROM publisher_dirty_dates WHERE paper_date=?", (DATE3,))
            c.execute(
                "DELETE FROM schema_meta WHERE key=?",
                ("quality_evidence_dirty_v1:" + DATE3,),
            )

        entered = threading.Event()
        release = threading.Event()
        original_write_temp = publisher_module._write_temp_bytes

        def paused_temp(*args: Any, **kwargs: Any) -> Any:
            result = original_write_temp(*args, **kwargs)
            if not entered.is_set():
                entered.set()
                assert release.wait(timeout=10)
            return result

        monkeypatch.setattr(publisher_module, "_write_temp_bytes", paused_temp)
        cutover_result: dict[str, Any] = {}

        def run_cutover() -> None:
            try:
                cutover_result["report"] = cutover_to_digest(
                    c,
                    data_dir=data_dir,
                    assets_dir=assets_dir,
                    current_profile="prof_curr",
                    legacy_profiles=[LEGACY_IMPORT_PROFILE],
                    now_ms=NOW + 2000,
                    policy=policy,
                )
            except BaseException as exc:
                cutover_result["error"] = exc

        cutover_thread = threading.Thread(target=run_cutover)
        cutover_thread.start()
        assert entered.wait(timeout=5)

        # Inject a new dirty token after the cutover snapshot, then start waiting drain.
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)""",
                (DATE3, NOW + 2100),
            )
        drain_box: dict[str, Any] = {}

        def run_drain() -> None:
            try:
                drain_box["report"] = drain_dirty_from_db(
                    c,
                    data_dir=data_dir,
                    assets_dir=assets_dir,
                    current_profile="prof_curr",
                    legacy_profiles=[LEGACY_IMPORT_PROFILE],
                    now_ms=NOW + 2200,
                    policy=policy,
                )
            except BaseException as exc:
                drain_box["error"] = exc

        drain_thread = threading.Thread(target=run_drain)
        drain_thread.start()

        # Start live retention; it must wait for publish.lock, then resolve digest active.
        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        ret_box: dict[str, Any] = {}
        fake_run = lambda cmd, **kwargs: subprocess.CompletedProcess(
            cmd, 0, stdout="", stderr=""
        )

        def run_retention() -> None:
            ret_box["result"] = retention_module.run_retention(
                dry_run=False,
                store_dir=isolated_env["store_dir"],
                db_path=isolated_env["db_path"],
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile=profile,
                object_grace_ms=100,
                run_cmd=fake_run,
                now_ms_fn=lambda: NOW + 2300,
            )

        ret_thread = threading.Thread(target=run_retention)
        ret_thread.start()
        time.sleep(0.1)
        assert drain_thread.is_alive()
        assert ret_thread.is_alive()
        assert cutover_thread.is_alive()

        release.set()
        monkeypatch.setattr(publisher_module, "_write_temp_bytes", original_write_temp)
        cutover_thread.join(timeout=10)
        assert not cutover_thread.is_alive()
        assert "error" not in cutover_result, cutover_result.get("error")
        drain_thread.join(timeout=10)
        assert not drain_thread.is_alive()
        ret_thread.join(timeout=15)
        assert not ret_thread.is_alive()
        assert "error" not in drain_box, drain_box.get("error")
        rc, ret_report = ret_box["result"]
        assert rc == 0, ret_report
        assert ret_report["status"] == "ok"
        assert ret_report["deleted_papers"] >= 1

        # Cutover and later drain/retention all operated on the digest manifest.
        final_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        verify_manifest_objects(data_dir, final_manifest)
        assert old_date not in final_manifest["dates"]
        assert DATE in final_manifest["dates"]
        assert DATE3 in final_manifest["dates"]
        rows = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir,
                final_manifest["dates"][DATE3]["summaries"]["English"]["digest"],
            )
            .decode("utf-8")
            .splitlines()
        ]
        assert {row["id"] for row in rows} == {fixture["keep_id"], late_id}
        assert "report" in drain_box and DATE3 in drain_box["report"].dates_written
        assert _dirty_rows(c) == []
    finally:
        c.close()
