"""Round 14 freshness lifecycle, policy authority, bootstrap, and parsing tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from acquisition.semantic_scholar import SemanticScholarAdapter
from acquisition.transport import HttpResponse
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.publication_state import (
    FRESHNESS_DUE_PREFIX,
    FRESHNESS_SUBJECT_PREFIX,
    load_effective_policy,
)
from quality.storage import (
    allocate_fetch_token,
    record_citation_observation,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from storage.schema import compute_content_hash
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


def _quality_token(c: Any) -> int:
    row = c.execute(
        "SELECT publication_token FROM quality_state WHERE id=1"
    ).fetchone()
    return int(row[0]) if row is not None else 0


def _subjects(c: Any) -> list[tuple[str, dict[str, Any]]]:
    rows = c.execute(
        """SELECT key, value FROM schema_meta
           WHERE substr(key,1,?)=? ORDER BY key ASC""",
        (len(FRESHNESS_SUBJECT_PREFIX), FRESHNESS_SUBJECT_PREFIX),
    ).fetchall()
    return [(str(r["key"]), json.loads(str(r["value"]))) for r in rows]


def test_task7a_consumed_expiry_is_stable_noop_and_revives_on_longer_ttl(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.24101"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        short = _policy(citation_ms=100)
        long = _policy(citation_ms=1000)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 10,
            fetch_token=_bump_fetch(c, NOW + 10),
            policy=short,
        ).accepted
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 20,
            policy=short,
        )
        en_path = data_dir / f"{DATE}_AI_enhanced_English.jsonl"
        ev_path = data_dir / evidence_filename_for_date(DATE)
        assert (
            _read_summary(en_path)[0]["evidence"]["citations"][aid][
                "freshness_deadline"
            ]
            == NOW + 110
        )
        first = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 110,
            policy=short,
        )
        assert first.dates_written == [DATE]
        assert _dirty_rows(c) == []
        evidence_first = json.loads(ev_path.read_text(encoding="utf-8"))
        assert evidence_first["as_of"] == NOW + 110
        assert (
            json.loads(en_path.read_text(encoding="utf-8").splitlines()[0])[
                "evidence"
            ]["citations"][aid]["current"]
            is False
        )
        subjects = _subjects(c)
        assert len(subjects) == 1
        assert subjects[0][1]["consumed_due_at_ms"] == NOW + 110
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE substr(key,1,?)=?",
            (len(FRESHNESS_DUE_PREFIX), FRESHNESS_DUE_PREFIX),
        ).fetchone()[0] == 0

        summary_bytes = en_path.read_bytes()
        evidence_bytes = ev_path.read_bytes()
        manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        token = _quality_token(c)
        changes = c.total_changes
        for now in (NOW + 111, NOW + 112, NOW + 113):
            repeat = drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=now,
                policy=short,
            )
            assert repeat.dates_written == []
            assert repeat.evidence_written == []
            assert _dirty_rows(c) == []
            assert c.total_changes == changes
            assert _quality_token(c) == token
            assert en_path.read_bytes() == summary_bytes
            assert ev_path.read_bytes() == evidence_bytes
            assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes

        # Lengthening the published TTL revives a previously consumed observation.
        revived = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 120,
            policy=long,
        )
        assert revived.dates_written == [DATE]
        assert load_effective_policy(c) == long
        revived_citation = _read_summary(en_path)[0]["evidence"]["citations"][aid]
        assert revived_citation["current"] is True
        assert revived_citation["freshness_deadline"] == NOW + 1010
        assert _subjects(c)[0][1]["consumed_due_at_ms"] is None
        expired_again = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 1010,
            policy=long,
        )
        assert expired_again.dates_written == [DATE]
        assert _read_summary(en_path)[0]["evidence"]["citations"][aid][
            "current"
        ] is False
        assert _subjects(c)[0][1]["consumed_due_at_ms"] == NOW + 1010
        assert _dirty_rows(c) == []
    finally:
        c.close()


def test_task7a_root_policy_survives_real_adapter_defaults_and_stale_policy(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid1 = "2612.24111"
        aid2 = "2612.24112"
        _seed_version(c, aid1, version=1, paper_date=DATE, now_ms=NOW)
        _seed_version(c, aid2, version=1, paper_date=DATE2, now_ms=NOW + 1)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=NOW)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=NOW + 1)
        short = _policy(citation_ms=100)
        stale = _policy(citation_ms=10 * DAY_MS)
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 10,
            policy=short,
        )
        assert load_effective_policy(c) == short

        def transport_for(aid: str, count: int) -> Any:
            def send(request: Any, timeout_ms: int) -> HttpResponse:
                assert f"arXiv:{aid}" in request.path
                return HttpResponse(
                    status=200,
                    headers={},
                    body=json.dumps(
                        {
                            "externalIds": {"ArXiv": aid},
                            "citationCount": count,
                        }
                    ).encode("utf-8"),
                )

            return send

        # Normal adapter constructor default must not replace the established root.
        first = SemanticScholarAdapter(
            transport=transport_for(aid1, 7),
            clock=lambda: NOW + 25,
        ).fetch(c, aid1, now_ms=NOW + 20)
        assert first.accepted is True
        assert load_effective_policy(c) == short
        # Explicit outdated adapter policy also cannot overwrite the root.
        second = SemanticScholarAdapter(
            transport=transport_for(aid2, 0),
            policy=stale,
            clock=lambda: NOW + 26,
        ).fetch(c, aid2, now_ms=NOW + 21)
        assert second.accepted is True
        assert load_effective_policy(c) == short

        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 30,
            policy=None,
        )
        assert load_effective_policy(c) == short
        en1 = data_dir / f"{DATE}_AI_enhanced_English.jsonl"
        en2 = data_dir / f"{DATE2}_AI_enhanced_English.jsonl"
        assert _read_summary(en1)[0]["evidence"]["citations"][aid1][
            "freshness_deadline"
        ] == NOW + 125
        assert _read_summary(en2)[0]["evidence"]["citations"][aid2][
            "freshness_deadline"
        ] == NOW + 126

        # Restart at the advertised deadline; both observations expire without traffic.
        reopened = conn(
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
        )
        try:
            expired = drain_dirty_from_db(
                reopened,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 126,
                policy=None,
            )
        finally:
            reopened.close()
        assert expired.dates_written == [DATE, DATE2]
        for path, aid in ((en1, aid1), (en2, aid2)):
            citation = _read_summary(path)[0]["evidence"]["citations"][aid]
            assert citation["current"] is False
            assert citation["unavailable_reason"] == "freshness_expired"
        assert load_effective_policy(c) == short
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations"
        ).fetchone()[0] == 2
    finally:
        c.close()


def test_task7ab_bootstrap_evidence_preserved_english_and_confirmed_removal(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid_en = "2612.24121"
        aid_zh = "2612.24122"
        _seed_version(c, aid_en, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid_en, 1, relevance=9, now_ms=NOW)
        _seed_version(c, aid_zh, version=1, paper_date=DATE, now_ms=NOW + 1)
        _add_analysis(
            c, aid_zh, 1, decision="EXCLUDE", relevance=5, now_ms=NOW + 1
        )
        zh_name = f"{DATE2}_AI_enhanced_Chinese.jsonl"
        zh_bytes = (
            json.dumps(
                {
                    "id": f"{aid_zh}v1",
                    "title": "中文保留",
                    "summary": "中文摘要",
                },
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh_name).write_bytes(zh_bytes)
        en_copy_name = f"{DATE3}_AI_enhanced_English.jsonl"
        en_copy_bytes = (
            json.dumps(
                {
                    "id": f"{aid_en}v1",
                    "title": "Copied snapshot",
                    "summary": "snapshot",
                    "categories": ["cs.LG"],
                    "primary_category": "cs.LG",
                    "authors": ["A"],
                }
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / en_copy_name).write_bytes(en_copy_bytes)
        _write_manifest(assets_dir, [zh_name, en_copy_name])
        assert record_citation_observation(
            c,
            arxiv_id=aid_zh,
            citation_count=9,
            returned_arxiv_id=aid_zh,
            now_ms=NOW + 10,
            fetch_token=_bump_fetch(c, NOW + 10),
            policy=_policy(),
        ).accepted
        first = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=_policy(),
        )
        assert first.dates_written == [DATE]
        assert _dirty_rows(c) == []
        assert (data_dir / zh_name).read_bytes() == zh_bytes
        assert (data_dir / en_copy_name).read_bytes() == en_copy_bytes
        zh_evidence = json.loads(
            (data_dir / evidence_filename_for_date(DATE2)).read_text(
                encoding="utf-8"
            )
        )
        assert zh_evidence["members"][aid_zh]["citations"]["count"] == 9
        assert set(_read_manifest(assets_dir)) == {
            zh_name,
            en_copy_name,
            f"{DATE}_AI_enhanced_English.jsonl",
        }

        # A citation update for the preserved English snapshot keeps its bytes.
        assert record_citation_observation(
            c,
            arxiv_id=aid_en,
            citation_count=4,
            returned_arxiv_id=aid_en,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=_policy(),
        ).accepted
        assert _dirty_rows(c) == [(DATE, NOW + 200), (DATE3, NOW + 200)]
        copy_drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=_policy(),
        )
        assert copy_drain.dates_written == [DATE]
        assert evidence_filename_for_date(DATE3) in copy_drain.evidence_written
        assert _dirty_rows(c) == []
        assert (data_dir / en_copy_name).read_bytes() == en_copy_bytes
        assert set(_read_manifest(assets_dir)) == {
            zh_name,
            en_copy_name,
            f"{DATE}_AI_enhanced_English.jsonl",
        }
        copy_evidence = json.loads(
            (data_dir / evidence_filename_for_date(DATE3)).read_text(
                encoding="utf-8"
            )
        )
        copy_locale = copy_evidence["members"][aid_en]["locales"]["English"]
        assert copy_locale["source"] == "preserved_snapshot"
        assert copy_locale["citations"]["count"] == 4

        # Confirmed DB removal drops the DB-managed English summary but preserves snapshots.
        manifest_before = (assets_dir / "file-list.txt").read_bytes()
        evidence_before = (data_dir / evidence_filename_for_date(DATE3)).read_bytes()
        changes = c.total_changes
        repeat = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 310,
            policy=_policy(),
        )
        assert repeat.dates_written == []
        assert c.total_changes == changes
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_before
        assert (data_dir / evidence_filename_for_date(DATE3)).read_bytes() == evidence_before

        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id=?",
                (aid_en,),
            )
            c.execute(
                """INSERT INTO schema_meta(key, value)
                   VALUES ('publisher_rebuild_pending', '1')
                   ON CONFLICT(key) DO UPDATE SET value='1'"""
            )
        removal = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=_policy(),
        )
        assert f"{DATE}_AI_enhanced_English.jsonl" in removal.files_deleted
        assert not (data_dir / f"{DATE}_AI_enhanced_English.jsonl").exists()
        assert (data_dir / zh_name).read_bytes() == zh_bytes
        assert (data_dir / en_copy_name).read_bytes() == en_copy_bytes
        assert set(_read_manifest(assets_dir)) == {zh_name, en_copy_name}
    finally:
        c.close()


def test_task7a_producer_derivation_runs_once_outside_merge_transaction(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from producer.producer import (
        ProducerReport,
        _apply_staged_ingest,
        _flush_staging_batch,
    )
    import quality.arxiv_metadata as metadata_module

    c = _init_store(isolated_env)
    try:
        aid = "2612.24131"
        title = "Producer Hands Off Prepared Winner"
        summary = "Summary"
        authors_json = '["A"]'
        content_hash = compute_content_hash(title, summary, ["A"])
        item = {
            "arxiv_id": aid,
            "version": 1,
            "title": title,
            "summary": summary,
            "authors_json": authors_json,
            "content_hash": content_hash,
            "arxiv_published_at": NOW,
            "arxiv_updated_at": NOW,
            "primary_category": "cs.LG",
            "categories_json": '["cs.LG"]',
            "evidence_title": title,
            "evidence_summary": summary,
            "returned_id": f"{aid}v1",
            "comments": "Code: https://github.com/Org/Prepared",
        }
        _flush_staging_batch(c, "r14_parse", "cs.LG", [item], NOW + 10)
        calls: list[bool] = []
        original = metadata_module._derive_declarations

        def spy(**kwargs: Any) -> Any:
            calls.append(bool(c.in_transaction))
            return original(**kwargs)

        monkeypatch.setattr(metadata_module, "_derive_declarations", spy)
        report = ProducerReport(run_id="r14_parse", categories=["cs.LG"])
        _apply_staged_ingest(
            c, "r14_parse", {"cs.LG": NOW}, "prof_curr", NOW + 10, report
        )
        assert calls == [False]
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/prepared'
                 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 1
    finally:
        c.close()
