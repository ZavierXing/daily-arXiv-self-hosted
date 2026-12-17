"""Round 15 immutable reference, grace, retention, and writer-fence regressions."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher import plaintext_manifest as plaintext_manifest_module
from publisher.delivery import (
    DeliveryError,
    UNREFERENCED_OBJECTS_KEY,
    digest_manifest_bytes,
    install_object,
    object_path,
    prune_unreferenced_objects,
    read_object_bytes,
    referenced_digests,
)
from publisher.manifest import parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from quality.models import MAX_MANIFEST_JSON_BYTES
from quality.storage import record_citation_observation
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import write_tx
from storage.locks import file_lock
from tests.test_round12_publication import (
    DATE,
    DATE2,
    NOW,
    _add_analysis,
    _bump_fetch,
    _dirty_rows,
    _init_store,
    _seed_version,
)
from tests.test_round13_publication import _policy
from tests.test_round14_delivery import (
    _seed_display_fixture,
    _write_digest_manifest,
)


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


def test_task8a_verifies_complete_carried_references_and_bounds_manifest_read(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid1 = "2612.25301"
        aid2 = "2612.25302"
        _seed_version(c, aid1, version=1, paper_date=DATE, now_ms=NOW)
        _seed_version(c, aid2, version=1, paper_date=DATE2, now_ms=NOW + 1)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=NOW)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=NOW + 1)
        policy = _policy()
        _write_digest_manifest(assets_dir, {"schema_version": 1, "dates": {}})
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        manifest = parse_digest_manifest(manifest_bytes)
        carried_digest = manifest["dates"][DATE2]["evidence_digest"]
        carried_bytes = read_object_bytes(data_dir, carried_digest)
        assert record_citation_observation(
            c,
            arxiv_id=aid1,
            citation_count=4,
            returned_arxiv_id=aid1,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        assert _dirty_rows(c) == [(DATE, NOW + 200)]

        # Missing carried evidence fails before manifest replacement and preserves dirty work.
        object_path(data_dir, carried_digest).unlink()
        with pytest.raises(DeliveryError):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 300,
                policy=policy,
            )
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes
        assert [row[0] for row in _dirty_rows(c)] == [DATE]

        # Mismatched carried evidence bytes are also rejected.
        object_path(data_dir, carried_digest).write_bytes(b"tampered")
        with pytest.raises(DeliveryError):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 310,
                policy=policy,
            )
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes
        assert [row[0] for row in _dirty_rows(c)] == [DATE]

        object_path(data_dir, carried_digest).write_bytes(carried_bytes)
        repaired = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 320,
            policy=policy,
        )
        assert repaired.dates_written == [DATE]
        assert _dirty_rows(c) == []

        # Oversized manifest is rejected from metadata before decoding.
        huge = assets_dir / "file-list.txt"
        with huge.open("wb") as handle:
            handle.write(b"{")
            handle.seek(MAX_MANIFEST_JSON_BYTES + 64)
            handle.write(b"}")
        with pytest.raises(publisher_module.PublisherError, match="wire size"):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 330,
                policy=policy,
            )
    finally:
        c.close()


def test_task8a_grace_uses_commit_time_recovers_swaps_and_tracks_failed_staging(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.25311"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        policy = _policy()
        _write_digest_manifest(assets_dir, {"schema_version": 1, "dates": {}})
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        old_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        old_digests = referenced_digests(old_manifest)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        original_render = publisher_module.render_date_publication

        def slow_render(*args: Any, **kwargs: Any) -> Any:
            time.sleep(0.15)
            return original_render(*args, **kwargs)

        monkeypatch.setattr(
            publisher_module, "render_date_publication", slow_render
        )
        drain_as_of = NOW + 300
        drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=drain_as_of,
            policy=policy,
        )
        monkeypatch.setattr(
            publisher_module, "render_date_publication", original_render
        )
        tracked = _tracked_objects(c)
        assert old_digests <= set(tracked)
        retirement_ms = min(tracked[d] for d in old_digests)
        assert retirement_ms >= drain_as_of + 140
        file_list = assets_dir / "file-list.txt"
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=drain_as_of + 101,
            grace_ms=100,
        ) == []

        # Interruption after the manifest swap keeps complete digest visibility and
        # durable retirement tracking; retry republishes dirty work safely.
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=6,
            returned_arxiv_id=aid,
            now_ms=NOW + 500,
            fetch_token=_bump_fetch(c, NOW + 500),
            policy=policy,
        ).accepted
        manifest_before_swap_failure = (assets_dir / "file-list.txt").read_bytes()
        old_swapped_manifest = parse_digest_manifest(
            manifest_before_swap_failure
        )
        swapped_old_digests = referenced_digests(old_swapped_manifest)
        original_promote = publisher_module.promote_staged_membership

        def fail_after_swap(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("interrupted after manifest swap")

        monkeypatch.setattr(
            publisher_module, "promote_staged_membership", fail_after_swap
        )
        with pytest.raises(RuntimeError, match="interrupted after manifest swap"):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 600,
                policy=policy,
            )
        monkeypatch.setattr(
            publisher_module, "promote_staged_membership", original_promote
        )
        after_swap_bytes = (assets_dir / "file-list.txt").read_bytes()
        assert after_swap_bytes != manifest_before_swap_failure
        new_manifest = parse_digest_manifest(after_swap_bytes)
        for digest in referenced_digests(new_manifest):
            assert object_path(data_dir, digest).exists()
        tracked_after = _tracked_objects(c)
        assert swapped_old_digests <= set(tracked_after)
        assert _dirty_rows(c) == [(DATE, NOW + 500)]

        retry = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 700,
            policy=policy,
        )
        assert retry.dates_written == [DATE]
        assert _dirty_rows(c) == []
        final_tracked = _tracked_objects(c)
        max_retire = max(final_tracked.values())
        pruned = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=max_retire + 100,
            grace_ms=100,
        )
        assert swapped_old_digests.issubset(set(pruned))

        # Pre-swap failure tracks staged objects for the same grace lifecycle.
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=7,
            returned_arxiv_id=aid,
            now_ms=NOW + 800,
            fetch_token=_bump_fetch(c, NOW + 800),
            policy=policy,
        ).accepted
        manifest_before_pre = (assets_dir / "file-list.txt").read_bytes()
        original_replace = publisher_module._atomic_replace_text

        def fail_replace(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("interrupted before swap")

        monkeypatch.setattr(publisher_module, "_atomic_replace_text", fail_replace)
        with pytest.raises(RuntimeError, match="interrupted before swap"):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 900,
                policy=policy,
            )
        monkeypatch.setattr(
            publisher_module, "_atomic_replace_text", original_replace
        )
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_before_pre
        assert _dirty_rows(c) == [(DATE, NOW + 800)]
        active = parse_digest_manifest(manifest_before_pre)
        active_refs = referenced_digests(active)
        tracked_pre = _tracked_objects(c)
        staged_only = set(tracked_pre) - active_refs
        assert staged_only
        for digest in active_refs:
            assert object_path(data_dir, digest).exists()
        for digest in staged_only:
            assert object_path(data_dir, digest).exists()
        staged_retire = min(tracked_pre[d] for d in staged_only)
        pruned_staged = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=staged_retire + 100,
            grace_ms=100,
        )
        assert staged_only.issubset(set(pruned_staged))
        for digest in active_refs:
            assert object_path(data_dir, digest).exists()
    finally:
        c.close()


def test_task8a_digest_reuse_resets_retirement_and_live_retention_prunes(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as retention_module

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.25321"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        policy = _policy()
        _write_digest_manifest(assets_dir, {"schema_version": 1, "dates": {}})
        as_of = NOW + 100
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of,
            policy=policy,
        )
        original_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        original_digests = referenced_digests(original_manifest)
        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id=?", (aid,)
            )
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of + 50,
            policy=policy,
        )
        tracked_removed = _tracked_objects(c)
        assert original_digests <= set(tracked_removed)
        old_retirement = min(tracked_removed[d] for d in original_digests)

        # Reusing the exact old summary/evidence bytes clears tracked retirement.
        with write_tx(c):
            _add_analysis_in_tx(c, aid, 1, relevance=9, now_ms=NOW)
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of,
            policy=policy,
        )
        reused_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert reused_manifest == original_manifest
        tracked_after_reuse = _tracked_objects(c)
        assert not (original_digests & set(tracked_after_reuse))

        # Removing it again starts a fresh retirement timestamp.
        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id=?", (aid,)
            )
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of + 500,
            policy=policy,
        )
        tracked_again = _tracked_objects(c)
        assert original_digests <= set(tracked_again)
        new_retirement = min(tracked_again[d] for d in original_digests)
        assert new_retirement > old_retirement
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=assets_dir / "file-list.txt",
            now_ms=new_retirement - 1,
            grace_ms=100,
        ) == []

        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        rc, report = retention_module.run_retention(
            dry_run=False,
            object_grace_ms=100,
            run_cmd=lambda *args, **kwargs: __import__(
                "subprocess"
            ).CompletedProcess(args[0], 0, stdout="", stderr=""),
            now_ms_fn=lambda: new_retirement + 100,
        )
        assert rc == 0 and report["status"] == "ok"
        for digest in original_digests:
            assert not object_path(data_dir, digest).exists()
    finally:
        c.close()


def _add_analysis_in_tx(
    c: Any, arxiv_id: str, version: int, *, relevance: int, now_ms: int
) -> None:
    from storage.schema import dumps_json_strict

    payload = {
        "tldr": f"tldr {arxiv_id} v{version}",
        "motivation": "m",
        "method": "me",
        "result": "r",
        "conclusion": "c",
        "topic": "systems",
        "relevance_reason": "reason",
        "deep": False,
        "trend_tags": ["distributed"],
        "content_tags": [],
    }
    c.execute(
        """INSERT INTO analysis_results (
               arxiv_id, version, analysis_profile, input_hash, prompt_version,
               decision, relevance, payload_json, created_at, updated_at
           ) VALUES (?,?,?,?, 'v1', ?,?,?,?,?)""",
        (
            arxiv_id,
            version,
            "prof_curr",
            f"ih_reuse_{arxiv_id}_{version}",
            "INCLUDE",
            relevance,
            dumps_json_strict(payload),
            now_ms,
            now_ms,
        ),
    )


def test_task8a_retention_preflight_uses_active_format_and_waits_for_lock(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as retention_module
    from tests.test_retention import (
        _dates,
        _seed_paper,
        _setup_store,
    )

    profile = _setup_store(isolated_env, monkeypatch)
    old_date, old_ms, _, _ = _dates()
    c = _init_store(isolated_env)
    try:
        _seed_paper(
            c,
            "2612.25331",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
        )
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        # Seed a healthy digest root with an invalid unused legacy dated file.
        _write_digest_manifest(assets_dir, {"schema_version": 1, "dates": {}})
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile=profile,
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        malformed = data_dir / "2026-12-09_AI_enhanced_English.jsonl"
        malformed.write_text("{NOT_JSON\n", encoding="utf-8")
        old_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        old_digests = referenced_digests(old_manifest)
        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        fake_run = lambda cmd, **kwargs: __import__(
            "subprocess"
        ).CompletedProcess(cmd, 0, stdout="", stderr="")
        rc, report = retention_module.run_retention(
            dry_run=False,
            object_grace_ms=100,
            run_cmd=fake_run,
            now_ms_fn=lambda: int(time.time() * 1000),
        )
        assert rc == 0 and report["status"] == "ok"
        assert report["deleted_papers"] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.25331'"
        ).fetchone()[0] == 0
        assert malformed.exists()
        active = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert old_date not in active["dates"]
        assert old_digests
        # Old references survive grace; a later retention run prunes them.
        for digest in old_digests:
            assert object_path(data_dir, digest).exists()
        grace_row = c.execute(
            "SELECT value FROM schema_meta WHERE key=?",
            (UNREFERENCED_OBJECTS_KEY,),
        ).fetchone()
        tracked = json.loads(str(grace_row["value"]))["objects"]
        later = max(int(v) for v in tracked.values()) + 100
        rc2, report2 = retention_module.run_retention(
            dry_run=False,
            object_grace_ms=100,
            run_cmd=fake_run,
            now_ms_fn=lambda: later,
        )
        assert rc2 == 0 and report2["status"] == "ok"
        for digest in old_digests:
            assert not object_path(data_dir, digest).exists()

        # Invalid active digest manifest fails before deleting the fresh paper.
        _seed_paper(
            c,
            "2612.25332",
            paper_date=old_date,
            seen_ms=old_ms,
            profile=profile,
        )
        (assets_dir / "file-list.txt").write_bytes(b'{"schema_version":1,"dates":')
        rc3, report3 = retention_module.run_retention(
            dry_run=False,
            object_grace_ms=100,
            run_cmd=fake_run,
            now_ms_fn=lambda: later + 100,
        )
        assert rc3 == 3
        assert report3["status"] == "failed"
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.25332'"
        ).fetchone()[0] == 1

        # Plaintext roots still use the legacy preflight.
        (assets_dir / "file-list.txt").write_text("", encoding="utf-8")
        malformed.write_text("{NOT_JSON\n", encoding="utf-8")
        rc4, report4 = retention_module.run_retention(
            dry_run=False,
            object_grace_ms=100,
            run_cmd=fake_run,
            now_ms_fn=lambda: later + 200,
        )
        assert rc4 == 3
        assert report4["status"] == "failed"
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id='2612.25332'"
        ).fetchone()[0] == 1

        # Live retention waits for publish.lock before resolving active format.
        (assets_dir / "file-list.txt").write_bytes(
            digest_manifest_bytes({"schema_version": 1, "dates": {}})
        )
        entered = threading.Event()
        release = threading.Event()
        result_box: dict[str, Any] = {}

        def hold_lock() -> None:
            with file_lock("publish", store_dir=isolated_env["store_dir"]):
                entered.set()
                assert release.wait(timeout=5)
                # Switch format to digest while retention waits.
                (assets_dir / "file-list.txt").write_bytes(
                    digest_manifest_bytes({"schema_version": 1, "dates": {}})
                )

        thread = threading.Thread(target=hold_lock)
        thread.start()
        assert entered.wait(timeout=2)
        ret_thread = threading.Thread(
            target=lambda: result_box.setdefault(
                "result",
                retention_module.run_retention(
                    dry_run=False,
                    object_grace_ms=100,
                    run_cmd=fake_run,
                    now_ms_fn=lambda: later + 300,
                ),
            )
        )
        ret_thread.start()
        time.sleep(0.05)
        assert ret_thread.is_alive()
        release.set()
        thread.join(timeout=2)
        ret_thread.join(timeout=5)
        assert not ret_thread.is_alive()
        rc5, report5 = result_box["result"]
        assert rc5 == 0 and report5["status"] == "ok"
    finally:
        c.close()


def test_task8a_direct_writer_helper_fences_concurrent_digest_switch(
    isolated_env: dict[str, Path],
) -> None:
    import subprocess
    import sys

    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    manifest = assets_dir / "file-list.txt"
    digest_manifest = {
        "schema_version": 1,
        "dates": {
            DATE: {
                "summaries": {
                    "Chinese": {
                        "digest": install_object(data_dir, b'{"id":"x"}\n'),
                        "provenance": "preserved_snapshot",
                    }
                }
            }
        },
    }
    digest_bytes = digest_manifest_bytes(digest_manifest)
    legacy_bytes = b"2026-11-30_AI_enhanced_English.jsonl\n"
    manifest.write_bytes(legacy_bytes)
    entered = threading.Event()
    release = threading.Event()

    def switch_holder() -> None:
        with file_lock("publish", store_dir=isolated_env["store_dir"]):
            entered.set()
            assert release.wait(timeout=5)
            manifest.write_bytes(digest_bytes)

    thread = threading.Thread(target=switch_holder)
    thread.start()
    assert entered.wait(timeout=2)
    writer_result: dict[str, Any] = {}

    def direct_writer() -> None:
        try:
            writer_result["result"] = plaintext_manifest_module.update_plaintext_manifest(
                manifest,
                store_dir=isolated_env["store_dir"],
                payload=b"2026-12-01_AI_enhanced_English.jsonl\n",
            )
        except Exception as exc:
            writer_result["error"] = exc

    writer_thread = threading.Thread(target=direct_writer)
    writer_thread.start()
    time.sleep(0.05)
    assert writer_thread.is_alive()
    release.set()
    thread.join(timeout=2)
    writer_thread.join(timeout=5)
    assert not writer_thread.is_alive()
    assert isinstance(writer_result.get("error"), DeliveryError)
    assert manifest.read_bytes() == digest_bytes

    # CLI writer entries also refuse a digest manifest and digest-shaped copy source.
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parent.parent)
    removed = subprocess.run(
        [
            sys.executable,
            "-m",
            "publisher.plaintext_manifest",
            "--manifest",
            str(manifest),
            "--store-dir",
            str(isolated_env["store_dir"]),
            "--remove-plaintext",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert removed.returncode != 0
    assert manifest.read_bytes() == digest_bytes
    digest_source = assets_dir / "digest-source.txt"
    digest_source.write_bytes(digest_bytes)
    copied = subprocess.run(
        [
            sys.executable,
            "-m",
            "publisher.plaintext_manifest",
            "--manifest",
            str(manifest),
            "--store-dir",
            str(isolated_env["store_dir"]),
            "--copy-from",
            str(digest_source),
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert copied.returncode != 0
    assert manifest.read_bytes() == digest_bytes

    # Successful plaintext path updates atomically under the shared lock.
    manifest.write_bytes(legacy_bytes)
    (
        isolated_env["data_dir"] / "2026-12-01_AI_enhanced_English.jsonl"
    ).write_bytes(b'{"id":"2612.99999"}\n')
    assert plaintext_manifest_module.update_plaintext_manifest(
        manifest,
        store_dir=isolated_env["store_dir"],
        payload=b"2026-12-01_AI_enhanced_English.jsonl\n",
    ) is True
    assert manifest.read_bytes() == b"2026-12-01_AI_enhanced_English.jsonl\n"

    # Every legacy shell/workflow writer routes through the coordinated helper.
    root = Path(__file__).resolve().parent.parent
    expected_counts = {
        "run.sh": 1,
        "run-local.sh": 1,
        ".github/workflows/run.yml": 2,
    }
    for relative, expected_count in expected_counts.items():
        text = (root / relative).read_text(encoding="utf-8")
        assert text.count("publisher.plaintext_manifest") == expected_count
        assert "> assets/file-list.txt" not in text
        assert "cp assets/file-list.txt assets/" not in text
