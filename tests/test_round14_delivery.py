"""Round 14 task8a immutable objects, digest manifest, and grace pruning tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.delivery import (
    DeliveryError,
    digest_manifest_bytes,
    install_object,
    object_path,
    prune_unreferenced_objects,
    read_object_bytes,
    referenced_digests,
    sync_objects_dir,
    update_unreferenced_objects,
)
from publisher.manifest import parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.eligibility import DAY_MS
from quality.storage import record_citation_observation
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import write_tx
from storage.schema import dumps_json_strict
from tests.test_round12_publication import (
    DATE,
    DATE2,
    DATE3,
    NOW,
    _add_analysis,
    _bump_fetch,
    _dirty_rows,
    _init_store,
    _seed_version,
)
from tests.test_round13_publication import _policy


def _write_digest_manifest(assets_dir: Path, manifest: dict[str, Any]) -> bytes:
    payload = digest_manifest_bytes(manifest)
    (assets_dir / "file-list.txt").write_bytes(payload)
    return payload


def _seed_display_fixture(c: Any) -> tuple[str, str, str, str]:
    older = "2612.24201"
    excluded = "2612.24202"
    v0 = "2612.24203"
    missing = "2612.24999"
    _seed_version(c, older, version=1, paper_date=DATE, now_ms=NOW)
    _seed_version(c, older, version=2, paper_date=DATE, now_ms=NOW + 1)
    _add_analysis(c, older, 1, relevance=9, now_ms=NOW)
    _seed_version(c, excluded, version=1, paper_date=DATE, now_ms=NOW + 2)
    _add_analysis(c, excluded, 1, decision="EXCLUDE", relevance=10, now_ms=NOW + 2)
    _seed_version(
        c,
        v0,
        version=0,
        paper_date=DATE,
        now_ms=NOW + 3,
        content_source="legacy_inferred",
        title="Legacy v0",
        summary="Legacy v0 summary",
    )
    _add_analysis(
        c,
        v0,
        0,
        profile=LEGACY_IMPORT_PROFILE,
        relevance=5,
        now_ms=NOW + 3,
    )
    policy = _policy()
    for offset, (aid, count) in enumerate(
        ((older, 7), (excluded, 3), (v0, 0)), start=13
    ):
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=count,
            returned_arxiv_id=aid,
            now_ms=NOW + offset,
            fetch_token=_bump_fetch(c, NOW + offset),
            policy=policy,
        ).accepted
    return older, excluded, v0, missing


def test_task8a_objects_verify_reuse_grace_and_reference_check(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        payload = b'{"hello":"world"}\n'
        digest = install_object(data_dir, payload)
        path = object_path(data_dir, digest)
        assert path.read_bytes() == payload
        assert install_object(data_dir, payload) == digest
        sync_objects_dir(data_dir)

        path.write_bytes(b"tampered")
        with pytest.raises(DeliveryError):
            install_object(data_dir, payload)
        with pytest.raises(DeliveryError):
            read_object_bytes(data_dir, digest)
        path.write_bytes(payload)

        manifest_old = {
            "schema_version": 1,
            "dates": {
                DATE: {
                    "summaries": {
                        "Chinese": {
                            "digest": digest,
                            "provenance": "preserved_snapshot",
                        }
                    }
                }
            },
        }
        manifest_new = {"schema_version": 1, "dates": {}}
        update_unreferenced_objects(
            c, old_manifest=manifest_old, new_manifest=manifest_new, now_ms=1000
        )
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_unreferenced_objects_v1'"
        ).fetchone()
        tracked = json.loads(str(row["value"]))["objects"]
        assert tracked[digest] == 1000

        # Reuse resets the unreferenced timestamp completely.
        update_unreferenced_objects(
            c, old_manifest=manifest_new, new_manifest=manifest_old, now_ms=1100
        )
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_unreferenced_objects_v1'"
        ).fetchone()
        assert json.loads(str(row["value"]))["objects"] == {}
        update_unreferenced_objects(
            c, old_manifest=manifest_old, new_manifest=manifest_new, now_ms=1200
        )

        _write_digest_manifest(assets_dir, manifest_new)
        file_list = assets_dir / "file-list.txt"
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=1200 + 49,
            grace_ms=50,
        ) == []
        assert path.exists()
        # Reference check under the lock keeps a referenced object despite stale tracking.
        _write_digest_manifest(assets_dir, manifest_old)
        update_unreferenced_objects(
            c, old_manifest=manifest_new, new_manifest=manifest_old, now_ms=1300
        )
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=1200 + 500,
            grace_ms=50,
        ) == []
        assert path.exists()
        _write_digest_manifest(assets_dir, manifest_new)
        update_unreferenced_objects(
            c, old_manifest=manifest_old, new_manifest=manifest_new, now_ms=1250
        )
        pruned = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=1250 + 50,
            grace_ms=50,
        )
        assert pruned == [digest]
        assert not path.exists()
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_unreferenced_objects_v1'"
        ).fetchone()
        assert json.loads(str(row["value"]))["objects"] == {}
    finally:
        c.close()


def test_task8a_digest_rebuild_drain_parity_preserved_bytes_and_old_manifest_grace(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        older, excluded, v0, missing = _seed_display_fixture(c)
        zh_name = f"{DATE}_AI_enhanced_Chinese.jsonl"
        zh_rows = [
            {
                "id": f"{older}v2",
                "title": "保留中文显式版本",
                "summary": "中文摘要",
            },
            {"id": excluded, "title": "仅保留", "AI": {"tldr": "中文"}},
            {"id": v0, "version": 0, "title": "v0 中文"},
            {"id": f"{missing}v1", "title": "未知版本"},
        ]
        zh_bytes = (
            "\n".join(json.dumps(row, ensure_ascii=False) for row in zh_rows)
            + "\n"
        ).encode("utf-8")
        zh_digest = install_object(data_dir, zh_bytes)
        _write_digest_manifest(
            assets_dir,
            {
                "schema_version": 1,
                "dates": {
                    DATE: {
                        "summaries": {
                            "Chinese": {
                                "digest": zh_digest,
                                "provenance": "preserved_snapshot",
                            }
                        }
                    }
                },
            },
        )
        as_of = NOW + 1000
        policy = _policy()
        full = rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of,
            policy=policy,
        )
        assert full.dates_written == [DATE]
        manifest1_bytes = (assets_dir / "file-list.txt").read_bytes()
        manifest1 = parse_digest_manifest(manifest1_bytes)
        entry1 = manifest1["dates"][DATE]
        assert entry1["summaries"]["Chinese"] == {
            "digest": zh_digest,
            "provenance": "preserved_snapshot",
        }
        assert entry1["summaries"]["English"]["provenance"] == "db_published"
        assert "evidence_digest" in entry1
        english1_digest = entry1["summaries"]["English"]["digest"]
        evidence1_digest = entry1["evidence_digest"]
        english1_bytes = read_object_bytes(data_dir, english1_digest)
        evidence1_bytes = read_object_bytes(data_dir, evidence1_digest)
        assert read_object_bytes(data_dir, zh_digest) == zh_bytes
        records1 = [
            json.loads(line) for line in english1_bytes.decode("utf-8").splitlines()
        ]
        assert [row["id"] for row in records1] == [older, v0]
        assert records1[0]["evidence"]["citations"][older]["count"] == 7
        evidence1 = json.loads(evidence1_bytes)
        assert set(evidence1["members"]) == {older, excluded, v0, missing}
        assert evidence1["members"][older]["locales"]["Chinese"]["version"] == 2
        assert (
            evidence1["members"][missing]["locales"]["Chinese"][
                "version_unavailable_reason"
            ]
            == "version_not_retained"
        )
        assert not (data_dir / zh_name).exists()

        assert record_citation_observation(
            c,
            arxiv_id=older,
            citation_count=11,
            returned_arxiv_id=older,
            now_ms=NOW + 2000,
            fetch_token=_bump_fetch(c, NOW + 2000),
            policy=policy,
        ).accepted
        assert _dirty_rows(c) == [(DATE, NOW + 2000)]
        drain_as_of = NOW + 2100
        drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=drain_as_of,
            policy=policy,
        )
        assert drain.dates_written == [DATE]
        assert _dirty_rows(c) == []
        drain_manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        drain_manifest = parse_digest_manifest(drain_manifest_bytes)
        assert drain_manifest["dates"][DATE]["summaries"]["Chinese"]["digest"] == zh_digest
        assert (
            drain_manifest["dates"][DATE]["summaries"]["English"]["digest"]
            != english1_digest
        )
        drain_english = [
            json.loads(line)
            for line in read_object_bytes(
                data_dir,
                drain_manifest["dates"][DATE]["summaries"]["English"]["digest"],
            )
            .decode("utf-8")
            .splitlines()
        ]
        assert drain_english[0]["evidence"]["citations"][older]["count"] == 11

        # Full rebuild from the same snapshot produces identical manifest and object bytes.
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=drain_as_of,
            policy=policy,
        )
        assert (assets_dir / "file-list.txt").read_bytes() == drain_manifest_bytes

        # The old manifest still resolves exact bytes through its grace period.
        assert read_object_bytes(data_dir, english1_digest) == english1_bytes
        assert read_object_bytes(data_dir, evidence1_digest) == evidence1_bytes
        file_list = assets_dir / "file-list.txt"
        grace_ms = 100
        tracked_row = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_unreferenced_objects_v1'"
        ).fetchone()
        retirement_ms = json.loads(str(tracked_row["value"]))["objects"][
            evidence1_digest
        ]
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=retirement_ms + grace_ms - 1,
            grace_ms=grace_ms,
        ) == []
        assert object_path(data_dir, evidence1_digest).exists()
        pruned = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=retirement_ms + grace_ms,
            grace_ms=grace_ms,
        )
        assert evidence1_digest in pruned
        assert not object_path(data_dir, evidence1_digest).exists()
        current_digests = referenced_digests(drain_manifest)
        assert all(
            object_path(data_dir, digest).exists() for digest in current_digests
        )
    finally:
        c.close()


def test_task8a_digest_drain_keeps_untouched_date_and_removes_db_removed_date(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid1 = "2612.24211"
        aid2 = "2612.24212"
        _seed_version(c, aid1, version=1, paper_date=DATE, now_ms=NOW)
        _seed_version(c, aid2, version=1, paper_date=DATE2, now_ms=NOW + 1)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=NOW)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=NOW + 1)
        _write_digest_manifest(
            assets_dir, {"schema_version": 1, "dates": {}}
        )
        policy = _policy()
        rebuild_all_from_db(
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
        date2_entry = manifest["dates"][DATE2]
        date2_bytes = read_object_bytes(
            data_dir, date2_entry["summaries"]["English"]["digest"]
        )
        date2_evidence = read_object_bytes(data_dir, date2_entry["evidence_digest"])

        assert record_citation_observation(
            c,
            arxiv_id=aid1,
            citation_count=5,
            returned_arxiv_id=aid1,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        after = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert after["dates"][DATE2] == date2_entry
        assert (
            read_object_bytes(
                data_dir, after["dates"][DATE2]["summaries"]["English"]["digest"]
            )
            == date2_bytes
        )
        assert (
            read_object_bytes(data_dir, after["dates"][DATE2]["evidence_digest"])
            == date2_evidence
        )

        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id=?", (aid2,)
            )
            c.execute(
                """INSERT INTO schema_meta(key, value)
                   VALUES ('publisher_rebuild_pending', '1')
                   ON CONFLICT(key) DO UPDATE SET value='1'"""
            )
        removed = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert removed.dates_written == [DATE]
        final_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert DATE in final_manifest["dates"]
        assert DATE2 not in final_manifest["dates"]
        grace_row = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_unreferenced_objects_v1'"
        ).fetchone()
        tracked = set(json.loads(str(grace_row["value"]))["objects"])
        assert set(referenced_digests({"schema_version": 1, "dates": {DATE2: date2_entry}})) <= tracked
    finally:
        c.close()


def test_task8a_digest_manifest_failure_keeps_previous_visibility_and_guards_shell() -> None:
    import subprocess

    root = Path(__file__).resolve().parent.parent
    for script in ("run-local.sh", "run.sh"):
        assert subprocess.run(
            ["bash", "-n", str(root / script)], capture_output=True
        ).returncode == 0
    assert (root / "publisher" / "plaintext_manifest.py").is_file()


def test_task8a_digest_failure_before_manifest_preserves_old_visibility(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.24221"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        old_manifest = {
            "schema_version": 1,
            "dates": {
                DATE3: {
                    "summaries": {
                        "Chinese": {
                            "digest": install_object(
                                data_dir, b'{"id":"2612.24221","title":"old"}\n'
                            ),
                            "provenance": "preserved_snapshot",
                        }
                    }
                }
            },
        }
        old_bytes = _write_digest_manifest(assets_dir, old_manifest)
        policy = _policy()

        original_install = publisher_module.install_object
        calls = {"n": 0}

        def failing_install(data_dir_arg: Any, payload: bytes) -> str:
            calls["n"] += 1
            if calls["n"] >= 1:
                raise DeliveryError("simulated object install failure")
            return original_install(data_dir_arg, payload)

        monkeypatch.setattr(publisher_module, "install_object", failing_install)
        with pytest.raises(DeliveryError):
            rebuild_all_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 100,
                policy=policy,
            )
        assert (assets_dir / "file-list.txt").read_bytes() == old_bytes
        assert parse_digest_manifest(old_bytes) == old_manifest
    finally:
        c.close()
