"""Round 16 byte-bound provenance and exact-wire manifest regressions."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import publisher.delivery as delivery_module
import publisher.manifest as manifest_module
import publisher.publisher as publisher_module
from publisher import plaintext_manifest as plaintext_manifest_module
from publisher.cutover import cutover_to_digest
from publisher.delivery import DeliveryError, digest_manifest_bytes
from publisher.manifest import parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.publication_state import load_evidence_dirty_tokens
from quality.storage import record_citation_observation
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import write_tx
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
    _seed_version,
    _write_manifest,
)
from tests.test_round13_publication import _policy


def _english_snapshot(arxiv_id: str, title: str) -> bytes:
    row = {
        "id": f"{arxiv_id}v1",
        "version": 1,
        "title": title,
        "summary": "snapshot summary",
        "authors": ["A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
    }
    return (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")


def test_task7b_plaintext_writer_legacy_files_stay_preserved_through_evidence_only_drain(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        db_id = "2612.26301"
        added_id = "2612.26302"
        _seed_version(c, db_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, db_id, 1, relevance=9, now_ms=NOW)
        _seed_version(c, added_id, version=1, paper_date=DATE2, now_ms=NOW + 1)
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        en1 = f"{DATE}_AI_enhanced_English.jsonl"
        en2 = f"{DATE2}_AI_enhanced_English.jsonl"
        replacement_bytes = _english_snapshot(db_id, "Replaced Legacy A")
        added_bytes = _english_snapshot(added_id, "Added Legacy B")
        (data_dir / en1).write_bytes(replacement_bytes)
        (data_dir / en2).write_bytes(added_bytes)
        manifest_path = assets_dir / "file-list.txt"
        assert plaintext_manifest_module.update_plaintext_manifest(
            manifest_path,
            store_dir=isolated_env["store_dir"],
            payload=(f"{en1}\n{en2}\n").encode("utf-8"),
        )
        clean = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 200,
            policy=policy,
        )
        assert clean.dates_written == []
        assert (data_dir / en1).read_bytes() == replacement_bytes
        assert (data_dir / en2).read_bytes() == added_bytes
        assert set(_read_manifest(assets_dir)) == {en1, en2}

        # Citation-only work for the added retained paper preserves its snapshot.
        assert record_citation_observation(
            c,
            arxiv_id=added_id,
            citation_count=7,
            returned_arxiv_id=added_id,
            now_ms=NOW + 300,
            fetch_token=_bump_fetch(c, NOW + 300),
            policy=policy,
        ).accepted
        # Citation-only work for the replaced DB date also preserves its snapshot.
        assert record_citation_observation(
            c,
            arxiv_id=db_id,
            citation_count=4,
            returned_arxiv_id=db_id,
            now_ms=NOW + 301,
            fetch_token=_bump_fetch(c, NOW + 301),
            policy=policy,
        ).accepted
        assert {date for date, _ in _dirty_rows(c)} == {DATE, DATE2}
        drained = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert drained.dates_written == []
        assert (data_dir / en1).read_bytes() == replacement_bytes
        assert (data_dir / en2).read_bytes() == added_bytes
        assert set(_read_manifest(assets_dir)) == {en1, en2}
        assert _dirty_rows(c) == []
        ev1 = json.loads(
            (data_dir / evidence_filename_for_date(DATE)).read_text(
                encoding="utf-8"
            )
        )
        ev2 = json.loads(
            (data_dir / evidence_filename_for_date(DATE2)).read_text(
                encoding="utf-8"
            )
        )
        assert ev1["members"][db_id]["citations"]["count"] == 4
        assert ev2["members"][added_id]["citations"]["count"] == 7
        assert (
            ev1["members"][db_id]["locales"]["English"]["source"]
            == "preserved_snapshot"
        )
        assert (
            ev2["members"][added_id]["locales"]["English"]["source"]
            == "preserved_snapshot"
        )
    finally:
        c.close()


def test_task8a_digest_wire_parser_accepts_exact_emitted_limit_and_rejects_one_over(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = {
        "schema_version": 1,
        "dates": {
            DATE: {
                "summaries": {
                    "English": {
                        "digest": "a" * 64,
                        "provenance": "db_published",
                    }
                }
            }
        },
    }
    compact = json.dumps(
        manifest,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    expected = compact + b"\n"
    limit = len(expected)
    monkeypatch.setattr(manifest_module, "MAX_MANIFEST_JSON_BYTES", limit)
    monkeypatch.setattr(delivery_module, "MAX_MANIFEST_JSON_BYTES", limit)
    assert digest_manifest_bytes(manifest) == expected
    parse_digest_manifest(expected)

    monkeypatch.setattr(manifest_module, "MAX_MANIFEST_JSON_BYTES", limit - 1)
    monkeypatch.setattr(delivery_module, "MAX_MANIFEST_JSON_BYTES", limit - 1)
    with pytest.raises(DeliveryError):
        digest_manifest_bytes(manifest)


def test_task8a_digest_commit_rejects_oversize_wire_preserving_manifest_and_dirty(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        aid = "2612.26311"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        from publisher.delivery import install_object

        install_object(data_dir, b'{"id":"seed"}\n')
        digest_manifest = {
            "schema_version": 1,
            "dates": {
                DATE2: {
                    "summaries": {
                        "Chinese": {
                            "digest": "b" * 64,
                            "provenance": "preserved_snapshot",
                        }
                    }
                }
            },
        }
        # Build active digest manifest with a valid object.
        chinese_digest = install_object(
            data_dir, b'{"id":"2612.26399","title":"chinese"}\n'
        )
        digest_manifest["dates"][DATE2]["summaries"]["Chinese"][
            "digest"
        ] = chinese_digest
        active_bytes = digest_manifest_bytes(digest_manifest)
        (assets_dir / "file-list.txt").write_bytes(active_bytes)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 100,
            fetch_token=_bump_fetch(c, NOW + 100),
            policy=policy,
        ).accepted
        # The new manifest (date added) is larger than the active one.
        next_manifest = {
            "schema_version": 1,
            "dates": {
                **digest_manifest["dates"],
                DATE: {
                    "summaries": {
                        "English": {
                            "digest": "c" * 64,
                            "provenance": "db_published",
                        }
                    }
                },
            },
        }
        next_compact = json.dumps(
            next_manifest,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        limit = len(next_compact)
        assert len(active_bytes) < limit
        monkeypatch.setattr(manifest_module, "MAX_MANIFEST_JSON_BYTES", limit)
        monkeypatch.setattr(delivery_module, "MAX_MANIFEST_JSON_BYTES", limit)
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
        assert (assets_dir / "file-list.txt").read_bytes() == active_bytes
        assert _dirty_rows(c) == [(DATE, NOW + 100)]
        assert load_evidence_dirty_tokens(c).get(DATE) == NOW + 100
    finally:
        c.close()


def test_task8a_cutover_rejects_oversize_wire_preserving_plaintext_and_dirty(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        aid = "2612.26321"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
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
        legacy_bytes = (assets_dir / "file-list.txt").read_bytes()
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, NOW + 200),
            )
        # A tiny wire cap larger than the plaintext manifest but smaller than the
        # emitted digest manifest must reject before replacement.
        monkeypatch.setattr(
            manifest_module, "MAX_MANIFEST_JSON_BYTES", len(legacy_bytes) + 16
        )
        monkeypatch.setattr(
            delivery_module, "MAX_MANIFEST_JSON_BYTES", len(legacy_bytes) + 16
        )
        with pytest.raises((DeliveryError, publisher_module.PublisherError)):
            cutover_to_digest(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 300,
                policy=policy,
            )
        assert (assets_dir / "file-list.txt").read_bytes() == legacy_bytes
        assert _dirty_rows(c) == [(DATE, NOW + 200)]
    finally:
        c.close()


def test_task7b_preserved_promotion_is_precommitted_before_manifest_swap(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from publisher.publisher import (
        _load_summary_provenance_records,
        _save_summary_provenance_if_changed,
    )
    from publisher.provenance import payload_digest

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        policy = _policy()
        aid = "2612.26331"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        legacy_name = f"{DATE3}_AI_enhanced_English.jsonl"
        legacy_bytes = _english_snapshot("2612.26332", "Legacy Snapshot")
        (data_dir / legacy_name).write_bytes(legacy_bytes)
        _write_manifest(assets_dir, [legacy_name])
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)""",
                (DATE, NOW + 100),
            )

        def fail_after_swap(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("interrupted after manifest replacement")

        monkeypatch.setattr(
            publisher_module,
            "_save_summary_provenance_if_changed",
            fail_after_swap,
        )
        with pytest.raises(
            RuntimeError, match="interrupted after manifest replacement"
        ):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 200,
                policy=policy,
            )
        monkeypatch.setattr(
            publisher_module,
            "_save_summary_provenance_if_changed",
            _save_summary_provenance_if_changed,
        )
        assert _dirty_rows(c) == [(DATE, NOW + 100)]
        records = _load_summary_provenance_records(c)
        assert records[DATE]["English"].provenance == "db_published"
        assert records[DATE]["English"].digest == payload_digest(
            (data_dir / f"{DATE}_AI_enhanced_English.jsonl").read_bytes()
        )
        assert records[DATE3]["English"].provenance == "preserved_snapshot"
        assert records[DATE3]["English"].registered is True
        assert records[DATE3]["English"].digest == payload_digest(legacy_bytes)

        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        assert (data_dir / legacy_name).read_bytes() == legacy_bytes
        assert set(_read_manifest(assets_dir)) == {
            f"{DATE}_AI_enhanced_English.jsonl",
            legacy_name,
        }
        assert _dirty_rows(c) == []
    finally:
        c.close()
