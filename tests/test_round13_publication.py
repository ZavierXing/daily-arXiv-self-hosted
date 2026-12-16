"""Round 13 guarded publication, preserved membership, and policy consistency tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.publication_state import (
    MEMBERSHIP_ACTIVE_KEY,
    FRESHNESS_DUE_PREFIX,
    FRESHNESS_SUBJECT_PREFIX,
    load_effective_policy,
    load_membership_map,
    process_due_freshness_transitions,
)
from quality.storage import (
    allocate_fetch_token,
    list_citation_observations,
    record_arxiv_metadata_observation,
    record_citation_observation,
    record_repository_observation,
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
    _bump_fetch,
    _clear_dirty,
    _context,
    _dirty_rows,
    _init_store,
    _read_manifest,
    _read_summary,
    _seed_version,
    _write_manifest,
)


def _insert_analysis_in_tx(
    c: Any,
    arxiv_id: str,
    version: int,
    *,
    relevance: int = 10,
    decision: str = "INCLUDE",
    profile: str = "prof_curr",
    now_ms: int = NOW,
) -> None:
    payload = {
        "tldr": "t",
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
           ) VALUES (?,?,?,?, 'v1', ?,?,?,?,?)""",
        (
            arxiv_id,
            version,
            profile,
            f"ih_round13_{arxiv_id}_{version}_{profile}",
            decision,
            relevance,
            dumps_json_strict(payload),
            now_ms,
            now_ms,
        ),
    )


def _policy(
    arxiv_ms: int = 10 * DAY_MS,
    citation_ms: int = 10 * DAY_MS,
    repository_ms: int = 10 * DAY_MS,
) -> FreshnessPolicy:
    return FreshnessPolicy(
        arxiv_metadata_freshness_ms=arxiv_ms,
        citation_freshness_ms=citation_ms,
        repository_freshness_ms=repository_ms,
        not_indexed_ttl_ms=DAY_MS,
    )


def _summary_by_id(path: Path) -> dict[str, dict[str, Any]]:
    return {str(row["id"]): row for row in _read_summary(path)}


def test_task7ab_coverage_retry_survives_version_switch_and_render_race(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.23001"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _seed_version(c, aid, version=2, paper_date=DATE, now_ms=NOW + 1)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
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
        en_name = f"{DATE}_AI_enhanced_English.jsonl"
        ev_name = evidence_filename_for_date(DATE)
        assert _summary_by_id(data_dir / en_name)[aid]["version"] == 1
        obs = record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=1,
            returned_arxiv_id=aid,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        )
        assert obs.accepted is True
        assert _dirty_rows(c) == [(DATE, NOW + 200)]

        original_replace = publisher_module.replace_staged_membership
        switched = {"done": False}

        def switching_replace(conn_arg: Any, memberships: Any) -> Any:
            result = original_replace(conn_arg, memberships)
            if not switched["done"] and DATE in memberships:
                switched["done"] = True
                _insert_analysis_in_tx(
                    conn_arg,
                    aid,
                    2,
                    relevance=10,
                    now_ms=NOW + 300,
                )
                conn_arg.execute(
                    """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                       VALUES (?, ?)
                       ON CONFLICT(paper_date) DO UPDATE SET
                           updated_at=MAX(excluded.updated_at,
                                          publisher_dirty_dates.updated_at+1)""",
                    (DATE, NOW + 300),
                )
            return result

        monkeypatch.setattr(
            publisher_module, "replace_staged_membership", switching_replace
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
                    assert record_arxiv_metadata_observation(
                        other,
                        arxiv_id=aid,
                        version=2,
                        now_ms=NOW + 400,
                        journal_ref="MLSys 2026",
                        comments="Code: https://github.com/Org/Target",
                        returned_id=f"{aid}v2",
                        fetch_token=allocate_fetch_token(other, NOW + 400),
                        policy=policy,
                    ).accepted
                finally:
                    other.close()
            return rendered

        monkeypatch.setattr(
            publisher_module, "render_date_publication", racing_render
        )
        drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 450,
            policy=policy,
        )
        assert switched["done"] is True and raced["done"] is True
        assert drain.dates_written == [DATE]
        # The newer exact-version metadata token survives guarded cleanup.
        assert _dirty_rows(c) == [(DATE, NOW + 400)]
        rendered_records = _summary_by_id(data_dir / en_name)
        assert rendered_records[aid]["version"] == 2
        assert rendered_records[aid]["evidence"]["citations"][aid]["count"] == 1
        assert (
            rendered_records[aid]["evidence"]["versions"][f"{aid}@2"][
                "recorded_publication"
            ]["current"]
            is False
        )
        rendered_evidence = json.loads((data_dir / ev_name).read_text(encoding="utf-8"))
        assert rendered_evidence["displayed_version_keys"] == [f"{aid}@2"]

        monkeypatch.setattr(
            publisher_module, "render_date_publication", original_render
        )
        monkeypatch.setattr(
            publisher_module, "replace_staged_membership", original_replace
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
        final_records = _summary_by_id(data_dir / en_name)
        version_evidence = final_records[aid]["evidence"]["versions"][f"{aid}@2"]
        assert version_evidence["recorded_publication"]["current"] is True
        assert version_evidence["recorded_publication"]["journal_ref"] == "MLSys 2026"
        assert len(list_citation_observations(c, aid)) == 1
    finally:
        c.close()


def test_task7b_new_dirty_date_between_planning_and_snapshot_is_restaged(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid1 = "2612.23011"
        aid2 = "2612.23012"
        _seed_version(c, aid1, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=NOW)
        _seed_version(c, aid2, version=1, paper_date=DATE2, now_ms=NOW + 1)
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
        assert record_citation_observation(
            c,
            arxiv_id=aid1,
            citation_count=3,
            returned_arxiv_id=aid1,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        original_replace = publisher_module.replace_staged_membership
        injected = {"done": False}

        def injecting_replace(conn_arg: Any, memberships: Any) -> Any:
            result = original_replace(conn_arg, memberships)
            if not injected["done"] and DATE in memberships and DATE2 not in memberships:
                injected["done"] = True
                _insert_analysis_in_tx(
                    conn_arg, aid2, 1, relevance=8, now_ms=NOW + 300
                )
                conn_arg.execute(
                    """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                       VALUES (?, ?)
                       ON CONFLICT(paper_date) DO UPDATE SET
                           updated_at=MAX(excluded.updated_at,
                                          publisher_dirty_dates.updated_at+1)""",
                    (DATE2, NOW + 300),
                )
            return result

        monkeypatch.setattr(
            publisher_module, "replace_staged_membership", injecting_replace
        )
        drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert injected["done"] is True
        assert drain.dates_written == [DATE, DATE2]
        assert _dirty_rows(c) == []
        assert [row["id"] for row in _read_summary(data_dir / f"{DATE}_AI_enhanced_English.jsonl")] == [aid1]
        assert [row["id"] for row in _read_summary(data_dir / f"{DATE2}_AI_enhanced_English.jsonl")] == [aid2]
    finally:
        c.close()


def test_task7b_bootstrap_legacy_chinese_manifest_and_preserved_version_fanout(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid_en = "2612.23021"
        aid_zh = "2612.23022"
        _seed_version(c, aid_en, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid_en, 1, relevance=9, now_ms=NOW)
        _seed_version(c, aid_zh, version=1, paper_date=DATE2, now_ms=NOW + 1)
        zh2_name = f"{DATE2}_AI_enhanced_Chinese.jsonl"
        zh2_bytes = (
            json.dumps(
                {"id": aid_zh, "title": "保留仅中文", "summary": "中文摘要"},
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh2_name).write_bytes(zh2_bytes)
        _write_manifest(assets_dir, [zh2_name])
        policy = _policy()
        # Dirty another date first; bootstrap must still index the untouched Chinese date.
        assert record_citation_observation(
            c,
            arxiv_id=aid_en,
            citation_count=1,
            returned_arxiv_id=aid_en,
            now_ms=NOW + 100,
            fetch_token=_bump_fetch(c, NOW + 100),
            policy=policy,
        ).accepted
        first = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 200,
            policy=policy,
        )
        assert first.dates_written == [DATE]
        active = load_membership_map(c, MEMBERSHIP_ACTIVE_KEY)
        assert active is not None
        assert DATE in active and DATE2 in active
        assert aid_zh in active[DATE2]["papers"]
        assert set(_read_manifest(assets_dir)) == {
            zh2_name,
            f"{DATE}_AI_enhanced_English.jsonl",
        }
        # A citation for the retained Chinese-only paper now dirties its date.
        assert record_citation_observation(
            c,
            arxiv_id=aid_zh,
            citation_count=5,
            returned_arxiv_id=aid_zh,
            now_ms=NOW + 300,
            fetch_token=_bump_fetch(c, NOW + 300),
            policy=policy,
        ).accepted
        assert _dirty_rows(c) == [(DATE2, NOW + 300)]
        second = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert evidence_filename_for_date(DATE2) in second.evidence_written
        assert _dirty_rows(c) == []
        assert (data_dir / zh2_name).read_bytes() == zh2_bytes
        sidecar = json.loads(
            (data_dir / evidence_filename_for_date(DATE2)).read_text(
                encoding="utf-8"
            )
        )
        assert sidecar["members"][aid_zh]["citations"]["count"] == 5
        assert not (data_dir / f"{DATE2}_AI_enhanced_English.jsonl").exists()

        # A declared preserved v2 stays indexed before v2 exists in the DB.
        preserved = "2612.23023"
        _seed_version(c, preserved, version=1, paper_date=DATE3, now_ms=NOW + 2)
        zh3_name = f"{DATE3}_AI_enhanced_Chinese.jsonl"
        zh3_bytes = (
            json.dumps(
                {"id": f"{preserved}v2", "title": "保留声明版本", "summary": "中文"},
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh3_name).write_bytes(zh3_bytes)
        manifest = _read_manifest(assets_dir)
        _write_manifest(assets_dir, [*manifest, zh3_name])
        assert record_citation_observation(
            c,
            arxiv_id=aid_en,
            citation_count=2,
            returned_arxiv_id=aid_en,
            now_ms=NOW + 500,
            fetch_token=_bump_fetch(c, NOW + 500),
            policy=policy,
        ).accepted
        drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 600,
            policy=policy,
        )
        active = load_membership_map(c, MEMBERSHIP_ACTIVE_KEY)
        assert active is not None
        assert active[DATE3]["papers"][preserved]["preserved_versions"] == [2]
        # Later retention of v2 and exact metadata dirties the preserved date.
        _seed_version(c, preserved, version=2, paper_date=DATE3, now_ms=NOW + 650)
        short_policy = _policy(arxiv_ms=1000)
        meta = record_arxiv_metadata_observation(
            c,
            arxiv_id=preserved,
            version=2,
            now_ms=NOW + 660,
            journal_ref="MLSys 2026",
            returned_id=f"{preserved}v2",
            fetch_token=_bump_fetch(c, NOW + 660),
            policy=short_policy,
        )
        assert meta.accepted is True
        assert _dirty_rows(c) == [(DATE3, NOW + 660)]
        drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 700,
            policy=short_policy,
        )
        assert (data_dir / zh3_name).read_bytes() == zh3_bytes
        sidecar3 = json.loads(
            (data_dir / evidence_filename_for_date(DATE3)).read_text(
                encoding="utf-8"
            )
        )
        v2_evidence = sidecar3["versions"][f"{preserved}@2"]
        assert v2_evidence["recorded_publication"]["current"] is True
        assert v2_evidence["recorded_publication"]["journal_ref"] == "MLSys 2026"
        # Expiry without another successful fetch still republishes the stale state.
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0]
        provider_before = [
            tuple(row)
            for row in c.execute(
                "SELECT * FROM quality_provider_state ORDER BY provider"
            ).fetchall()
        ]
        expired = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 660 + 1000,
            policy=short_policy,
        )
        assert evidence_filename_for_date(DATE3) in expired.evidence_written
        assert (data_dir / zh3_name).read_bytes() == zh3_bytes
        sidecar_expired = json.loads(
            (data_dir / evidence_filename_for_date(DATE3)).read_text(
                encoding="utf-8"
            )
        )
        recorded = sidecar_expired["versions"][f"{preserved}@2"][
            "recorded_publication"
        ]
        assert recorded["state"] == "stale"
        assert recorded["unavailable_reason"] == "freshness_expired"
        assert recorded["next_freshness_deadline"] is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0] == obs_before
        assert [
            tuple(row)
            for row in c.execute(
                "SELECT * FROM quality_provider_state ORDER BY provider"
            ).fetchall()
        ] == provider_before
    finally:
        c.close()


def test_task7a_effective_policy_shortening_reconciles_without_provider_traffic(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.23031"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        long_policy = _policy(citation_ms=1000)
        short_policy = _policy(citation_ms=100)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=7,
            returned_arxiv_id=aid,
            now_ms=NOW + 10,
            fetch_token=_bump_fetch(c, NOW + 10),
            policy=long_policy,
        ).accepted
        assert load_effective_policy(c) == long_policy
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 20,
            policy=long_policy,
        )
        en_path = data_dir / f"{DATE}_AI_enhanced_English.jsonl"
        before = _summary_by_id(en_path)[aid]
        assert before["evidence"]["citations"][aid]["current"] is True
        assert before["evidence"]["citations"][aid]["freshness_deadline"] == NOW + 1010
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations"
        ).fetchone()[0]
        provider_before = [
            tuple(row)
            for row in c.execute(
                "SELECT * FROM quality_provider_state ORDER BY provider"
            ).fetchall()
        ]
        drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 110,
            policy=short_policy,
        )
        assert drain.dates_written == [DATE]
        assert _dirty_rows(c) == []
        after = _summary_by_id(en_path)[aid]
        citation = after["evidence"]["citations"][aid]
        assert citation["current"] is False
        assert citation["state"] == "stale"
        assert citation["unavailable_reason"] == "freshness_expired"
        assert citation["freshness_deadline"] == NOW + 110
        assert citation["next_freshness_deadline"] is None
        assert load_effective_policy(c) == short_policy
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations"
        ).fetchone()[0] == obs_before
        assert [
            tuple(row)
            for row in c.execute(
                "SELECT * FROM quality_provider_state ORDER BY provider"
            ).fetchall()
        ] == provider_before
    finally:
        c.close()


def test_task7a_effective_policy_lengthening_reconciles_around_restart(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.23041"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        short_policy = _policy(citation_ms=100)
        long_policy = _policy(citation_ms=1000)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=4,
            returned_arxiv_id=aid,
            now_ms=NOW + 10,
            fetch_token=_bump_fetch(c, NOW + 10),
            policy=short_policy,
        ).accepted
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 20,
            policy=short_policy,
        )
        en_path = data_dir / f"{DATE}_AI_enhanced_English.jsonl"
        assert (
            _summary_by_id(en_path)[aid]["evidence"]["citations"][aid][
                "freshness_deadline"
            ]
            == NOW + 110
        )
        # Restart with the longer effective policy; the deadline and dirty membership update.
        reopened = conn(
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
        )
        try:
            lengthened = drain_dirty_from_db(
                reopened,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 50,
                policy=long_policy,
            )
        finally:
            reopened.close()
        assert lengthened.dates_written == [DATE]
        assert load_effective_policy(c) == long_policy
        current = _summary_by_id(en_path)[aid]["evidence"]["citations"][aid]
        assert current["current"] is True
        assert current["freshness_deadline"] == NOW + 1010
        # Old short deadline no longer fires.
        old_deadline = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 110,
            policy=long_policy,
        )
        assert old_deadline.dates_written == []
        assert _summary_by_id(en_path)[aid]["evidence"]["citations"][aid][
            "current"
        ] is True
        # The effective deadline fires without provider traffic.
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations"
        ).fetchone()[0]
        at_effective = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 1010,
            policy=long_policy,
        )
        assert at_effective.dates_written == [DATE]
        stale = _summary_by_id(en_path)[aid]["evidence"]["citations"][aid]
        assert stale["current"] is False
        assert stale["unavailable_reason"] == "freshness_expired"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_observations"
        ).fetchone()[0] == obs_before
        assert _dirty_rows(c) == []
    finally:
        c.close()


def test_task7a_declaration_preparation_and_sidecar_rejection(
    isolated_env: dict[str, Path],
) -> None:
    from quality.arxiv_metadata import (
        ArxivMetadataPreparationError,
        prepare_arxiv_metadata_observation,
        prepared_observation_from_json,
        prepared_observation_to_json,
    )

    c = _init_store(isolated_env)
    try:
        aid = "2612.23051"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        first = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            now_ms=NOW + 10,
            comments="Code: https://github.com/Org/Keep",
            returned_id=f"{aid}v1",
            fetch_token=_bump_fetch(c, NOW + 10),
        )
        assert first.accepted is True
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/keep'
                 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 1
        token_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0]
        contradictory = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            now_ms=NOW + 20,
            comments="No code was supplied",
            returned_id=f"{aid}v1",
            fetch_token=_bump_fetch(c, NOW + 20),
            preparsed_declarations=(
                ("org/forged", "https://github.com/org/forged"),
            ),
        )
        assert contradictory.accepted is False
        assert contradictory.outcome == "invalid_input"
        assert contradictory.details == {"reason": "declaration_mismatch"}
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == token_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0] == obs_before
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_declarations
               WHERE repo_key='org/forged'"""
        ).fetchone()[0] == 0
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE repo_key='org/keep' AND ended_at IS NULL"""
        ).fetchone()[0] == 1

        prepared = prepare_arxiv_metadata_observation(
            arxiv_id=aid,
            version=1,
            comments="Accepted at MLSys 2026. Code: https://github.com/Org/Valid",
            journal_ref="MLSys 2026",
            returned_id=f"{aid}v1",
        )
        assert prepared.declarations == (
            ("org/valid", "https://github.com/Org/Valid"),
        )
        raw = json.loads(prepared_observation_to_json(prepared))
        tampered = dict(raw)
        tampered["declarations"] = [["org/forged", "https://github.com/org/forged"]]
        with pytest.raises(ArxivMetadataPreparationError):
            prepared_observation_from_json(json.dumps(tampered))
        incomplete = dict(raw)
        incomplete.pop("declarations")
        with pytest.raises(ArxivMetadataPreparationError):
            prepared_observation_from_json(json.dumps(incomplete))
        assert prepared_observation_from_json(json.dumps(raw)) == prepared

        removed = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            now_ms=NOW + 30,
            comments="No repository link now",
            returned_id=f"{aid}v1",
            fetch_token=_bump_fetch(c, NOW + 30),
        )
        assert removed.accepted is True
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE repo_key='org/keep' AND ended_at IS NULL"""
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_task7a_freshness_events_are_per_subject_and_sweep_is_bounded(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        policy = _policy(citation_ms=1000)
        aids = [f"2612.2306{i}" for i in range(5)]
        for idx, aid in enumerate(aids):
            _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW + idx)
            _add_analysis(c, aid, 1, relevance=8, now_ms=NOW + idx)
            assert record_citation_observation(
                c,
                arxiv_id=aid,
                citation_count=idx,
                returned_arxiv_id=aid,
                now_ms=NOW + 10 + idx,
                fetch_token=_bump_fetch(c, NOW + 10 + idx),
                policy=policy,
            ).accepted
        rows = c.execute(
            """SELECT key, value FROM schema_meta
               WHERE substr(key,1,?)=? OR substr(key,1,?)=?
               ORDER BY key ASC""",
            (
                len(FRESHNESS_SUBJECT_PREFIX),
                FRESHNESS_SUBJECT_PREFIX,
                len(FRESHNESS_DUE_PREFIX),
                FRESHNESS_DUE_PREFIX,
            ),
        ).fetchall()
        subject_rows = [r for r in rows if str(r["key"]).startswith(FRESHNESS_SUBJECT_PREFIX)]
        due_rows = [r for r in rows if str(r["key"]).startswith(FRESHNESS_DUE_PREFIX)]
        assert len(subject_rows) == len(aids)
        assert len(due_rows) == len(aids)
        assert all(len(str(r["value"])) < 512 for r in subject_rows)
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key='quality_freshness_events_v1'"
        ).fetchone() is None
        first_batch = process_due_freshness_transitions(c, NOW + 2000, limit=2)
        assert first_batch == [DATE]
        remaining_due = c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE substr(key,1,?)=?",
            (len(FRESHNESS_DUE_PREFIX), FRESHNESS_DUE_PREFIX),
        ).fetchone()[0]
        assert remaining_due == len(aids) - 2
        remaining_subjects = c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE substr(key,1,?)=?",
            (len(FRESHNESS_SUBJECT_PREFIX), FRESHNESS_SUBJECT_PREFIX),
        ).fetchone()[0]
        assert remaining_subjects == len(aids)
        consumed_rows = c.execute(
            """SELECT value FROM schema_meta
               WHERE substr(key,1,?)=?""",
            (len(FRESHNESS_SUBJECT_PREFIX), FRESHNESS_SUBJECT_PREFIX),
        ).fetchall()
        consumed_count = sum(
            1
            for row in consumed_rows
            if json.loads(str(row["value"])).get("consumed_due_at_ms")
            is not None
        )
        assert consumed_count == 2
        # Second sweep consumes the rest while keeping per-subject consumed state.
        assert process_due_freshness_transitions(c, NOW + 2000, limit=10) == [DATE]
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE substr(key,1,?)=?",
            (len(FRESHNESS_DUE_PREFIX), FRESHNESS_DUE_PREFIX),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE substr(key,1,?)=?",
            (len(FRESHNESS_SUBJECT_PREFIX), FRESHNESS_SUBJECT_PREFIX),
        ).fetchone()[0] == len(aids)
    finally:
        c.close()


def test_task7a_producer_sidecar_mismatch_does_not_close_existing_declaration(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from producer import producer as producer_module
    from producer.producer import (
        ProducerReport,
        _apply_staged_ingest,
        _flush_staging_batch,
    )
    from quality.arxiv_metadata import (
        PreparedArxivObservation,
        prepare_arxiv_metadata_observation,
    )
    from storage.schema import compute_content_hash

    c = _init_store(isolated_env)
    try:
        aid = "2612.23071"
        title = "Producer Metadata Paper"
        summary = "Summary"
        authors_json = '["A"]'
        content_hash = compute_content_hash(title, summary, ["A"])
        base_item = {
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
            "comments": "Code: https://github.com/Org/Keep",
        }
        _flush_staging_batch(c, "r13_valid", "cs.LG", [base_item], NOW + 10)
        report1 = ProducerReport(run_id="r13_valid", categories=["cs.LG"])
        _apply_staged_ingest(
            c, "r13_valid", {"cs.LG": NOW}, "prof_curr", NOW + 10, report1
        )
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/keep'
                 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 1
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0]

        update_item = {
            **base_item,
            "comments": "No code was supplied",
        }
        _flush_staging_batch(c, "r13_bad", "cs.LG", [update_item], NOW + 20)
        original_prepare = producer_module.prepare_arxiv_metadata_observation

        def forged_prepare(*args: Any, **kwargs: Any) -> Any:
            forged = original_prepare(
                arxiv_id=aid,
                version=1,
                title=title,
                summary=summary,
                comments="Code: https://github.com/Org/Forged",
                returned_id=f"{aid}v1",
            )
            return forged

        monkeypatch.setattr(
            producer_module, "prepare_arxiv_metadata_observation", forged_prepare
        )
        report2 = ProducerReport(run_id="r13_bad", categories=["cs.LG"])
        _apply_staged_ingest(
            c, "r13_bad", {"cs.LG": NOW}, "prof_curr", NOW + 20, report2
        )
        # The mismatched sidecar is rejected without touching existing declarations.
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/keep'
                 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE repo_key='org/forged'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0] == obs_before
    finally:
        c.close()
