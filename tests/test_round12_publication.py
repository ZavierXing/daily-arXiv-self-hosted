"""Round 12 regressions for atomic dirty coupling and guarded shared publication."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from publisher.selection import resolve_selection_context, select_displayed_records
from quality.eligibility import DAY_MS, DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
    GITHUB_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.projection import date_evidence_version_key, project_date_evidence
from quality.publication_state import (
    MEMBERSHIP_ACTIVE_KEY,
    MEMBERSHIP_STAGED_KEY,
    load_membership_map,
    process_due_freshness_transitions,
    upsert_freshness_event,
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
from storage.migrate import initialize_database
from storage.schema import dumps_json_strict, parse_json_strict

NOW = 1_765_200_000_000
DATE = "2026-12-01"
DATE2 = "2026-12-02"
DATE3 = "2026-12-03"


def _init_store(env: dict[str, Path]) -> Any:
    initialize_database(db_path=env["db_path"], store_dir=env["store_dir"])
    return conn(db_path=env["db_path"], store_dir=env["store_dir"])


def _context() -> Any:
    return resolve_selection_context(
        current_profile="prof_curr",
        legacy_profiles=[LEGACY_IMPORT_PROFILE],
        decisions=("INCLUDE", "UNCERTAIN"),
        excluded_categories=(),
    )


def _seed_version(
    c: Any,
    arxiv_id: str,
    *,
    version: int = 1,
    paper_date: str = DATE,
    content_source: str = "arxiv_api",
    title: str | None = None,
    summary: str | None = None,
    now_ms: int = NOW,
) -> None:
    cats = ["cs.LG", "cs.DC"]
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT (arxiv_id) DO UPDATE SET
                   latest_version = MAX(papers.latest_version, excluded.latest_version),
                   updated_at = excluded.updated_at""",
            (
                arxiv_id,
                paper_date,
                now_ms,
                now_ms,
                now_ms,
                now_ms,
                version,
                dumps_json_strict(cats),
                cats[0],
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                now_ms,
                now_ms,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, content_source, title, summary, authors_json,
                   content_hash, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(arxiv_id, version) DO NOTHING""",
            (
                arxiv_id,
                version,
                content_source,
                title or f"Title {arxiv_id} v{version}",
                summary or f"Summary {arxiv_id} v{version}",
                dumps_json_strict(["Alice", "Bob"]),
                f"hash_{arxiv_id}_{version}",
                now_ms,
                now_ms,
                now_ms,
            ),
        )


def _add_analysis(
    c: Any,
    arxiv_id: str,
    version: int,
    *,
    profile: str = "prof_curr",
    decision: str = "INCLUDE",
    relevance: int = 8,
    content_tags: list[str] | None = None,
    now_ms: int = NOW,
) -> None:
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
        "content_tags": list(content_tags or []),
    }
    with write_tx(c):
        c.execute(
            """INSERT INTO analysis_results (
                   arxiv_id, version, analysis_profile, input_hash, prompt_version,
                   decision, relevance, payload_json, created_at, updated_at
               ) VALUES (?,?,?,?, 'v1', ?,?,?,?,?)""",
            (
                arxiv_id,
                version,
                profile,
                f"ih_{arxiv_id}_{version}_{profile}",
                decision,
                relevance,
                dumps_json_strict(payload),
                now_ms,
                now_ms,
            ),
        )


def _bump_fetch(c: Any, now_ms: int) -> int:
    return allocate_fetch_token(c, now_ms)


def _declare_repo(
    c: Any,
    arxiv_id: str,
    version: int,
    repo: str,
    now_ms: int,
    comments: str | None = None,
    *,
    journal_ref: str | None = None,
    doi: str | None = None,
    policy: FreshnessPolicy | None = None,
) -> tuple[int, int]:
    text = comments or f"Code: https://github.com/{repo}"
    kwargs: dict[str, Any] = {}
    if policy is not None:
        kwargs["policy"] = policy
    observed = record_arxiv_metadata_observation(
        c,
        arxiv_id=arxiv_id,
        version=version,
        now_ms=now_ms,
        comments=text,
        journal_ref=journal_ref,
        doi=doi,
        returned_id=f"{arxiv_id}v{version}",
        fetch_token=_bump_fetch(c, now_ms),
        **kwargs,
    )
    assert observed.accepted is True
    key = repo.lower()
    decl = c.execute(
        """SELECT declaration_id FROM quality_repository_declarations
           WHERE arxiv_id=? AND version=? AND repo_key=?
           ORDER BY declaration_id DESC LIMIT 1""",
        (arxiv_id, version, key),
    ).fetchone()[0]
    assoc = c.execute(
        """SELECT association_id FROM quality_repository_associations
           WHERE arxiv_id=? AND version=? AND repo_key=?
             AND ended_at IS NULL
           ORDER BY association_id DESC LIMIT 1""",
        (arxiv_id, version, key),
    ).fetchone()[0]
    return int(decl), int(assoc)


def _dirty_rows(c: Any) -> list[tuple[str, int]]:
    return [
        (str(row["paper_date"]), int(row["updated_at"]))
        for row in c.execute(
            "SELECT paper_date, updated_at FROM publisher_dirty_dates ORDER BY paper_date"
        ).fetchall()
    ]


def _clear_dirty(c: Any) -> None:
    with write_tx(c):
        c.execute("DELETE FROM publisher_dirty_dates")


def _quality_state(c: Any) -> tuple[int, int]:
    row = c.execute(
        "SELECT revision, publication_token FROM quality_state WHERE id=1"
    ).fetchone()
    return int(row["revision"]), int(row["publication_token"])


def _read_summary(path: Path) -> list[dict[str, Any]]:
    return [
        parse_json_strict(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _write_manifest(assets_dir: Path, entries: list[str]) -> None:
    path = assets_dir / "file-list.txt"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(entries) + "\n", encoding="utf-8")


def _read_manifest(assets_dir: Path) -> list[str]:
    return [
        line.strip()
        for line in (assets_dir / "file-list.txt")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip()
    ]


def test_task7a_atomic_dirty_fanout_stale_rejection_and_freshness(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid_a = "2612.19101"
        aid_r = "2612.19102"
        aid_c = "2612.19103"

        # A displayed v2 on DATE, retained v1 preserved on DATE2.
        _seed_version(c, aid_a, version=1, paper_date=DATE, now_ms=NOW)
        _seed_version(c, aid_a, version=2, paper_date=DATE, now_ms=NOW + 1)
        _add_analysis(c, aid_a, 2, relevance=9, now_ms=NOW + 1)
        # R displayed v1 on DATE2 with same shared repository as A@2.
        _seed_version(c, aid_r, version=1, paper_date=DATE2, now_ms=NOW + 2)
        _add_analysis(c, aid_r, 1, relevance=8, now_ms=NOW + 2)
        # C exists but is excluded from English; preserved Chinese only on DATE3.
        _seed_version(c, aid_c, version=1, paper_date=DATE3, now_ms=NOW + 3)
        _add_analysis(c, aid_c, 1, decision="EXCLUDE", relevance=5, now_ms=NOW + 3)

        _declare_repo(c, aid_a, 2, "Org/Shared", NOW + 10)
        _declare_repo(c, aid_r, 1, "Org/Shared", NOW + 11)

        zh2_name = f"{DATE2}_AI_enhanced_Chinese.jsonl"
        zh3_name = f"{DATE3}_AI_enhanced_Chinese.jsonl"
        zh2_bytes = (
            json.dumps(
                {"id": f"{aid_a}v1", "title": "保留旧版", "summary": "中文摘要"},
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        zh3_bytes = (
            json.dumps(
                {"id": aid_c, "title": "仅保留", "summary": "中文摘要"},
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh2_name).write_bytes(zh2_bytes)
        (data_dir / zh3_name).write_bytes(zh3_bytes)
        _write_manifest(assets_dir, [zh2_name, zh3_name])

        context = _context()
        fast_policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=1000,
            citation_freshness_ms=10 * DAY_MS,
            repository_freshness_ms=10 * DAY_MS,
            not_indexed_ttl_ms=10_000,
        )
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=fast_policy,
        )
        _clear_dirty(c)
        active = load_membership_map(c, MEMBERSHIP_ACTIVE_KEY)
        assert active is not None
        assert set(active) == {DATE, DATE2, DATE3}
        assert active[DATE]["papers"][aid_a]["displayed_versions"] == [2]
        assert active[DATE2]["papers"][aid_a]["preserved_versions"] == [1]
        assert active[DATE2]["papers"][aid_r]["displayed_versions"] == [1]
        assert aid_c in active[DATE3]["papers"]
        assert (data_dir / zh2_name).read_bytes() == zh2_bytes
        assert (data_dir / zh3_name).read_bytes() == zh3_bytes

        # Paper-scoped citation fanout reaches both displaying and preserving dates.
        token_stale = _bump_fetch(c, NOW + 150)
        token_cit = _bump_fetch(c, NOW + 200)
        _, pub_before = _quality_state(c)
        obs = record_citation_observation(
            c,
            arxiv_id=aid_a,
            citation_count=5,
            returned_arxiv_id=aid_a,
            now_ms=NOW + 200,
            fetch_token=token_cit,
            policy=DEFAULT_FRESHNESS_POLICY,
        )
        assert obs.accepted is True
        assert obs.publication_token == pub_before + 1
        assert _dirty_rows(c) == [(DATE, NOW + 200), (DATE2, NOW + 200)]
        _clear_dirty(c)
        rev_after, pub_after = _quality_state(c)

        # Duplicate and stale completions leave evidence, dirty markers, and token untouched.
        duplicate = record_citation_observation(
            c,
            arxiv_id=aid_a,
            citation_count=5,
            returned_arxiv_id=aid_a,
            now_ms=NOW + 210,
            fetch_token=token_cit,
        )
        assert duplicate.accepted is False and duplicate.duplicate is True
        stale = record_citation_observation(
            c,
            arxiv_id=aid_a,
            citation_count=99,
            returned_arxiv_id=aid_a,
            now_ms=NOW + 220,
            fetch_token=token_stale,
        )
        assert stale.accepted is False and stale.stale is True
        assert _dirty_rows(c) == []
        assert _quality_state(c)[1] == pub_after
        assert _quality_state(c)[0] == rev_after
        assert len(list_citation_observations(c, aid_a)) == 1

        # Exact-version metadata change fans out to preserved DATE2 only.
        meta_v1 = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid_a,
            version=1,
            now_ms=NOW + 300,
            comments="No repository now",
            returned_id=f"{aid_a}v1",
            fetch_token=_bump_fetch(c, NOW + 300),
            policy=DEFAULT_FRESHNESS_POLICY,
        )
        assert meta_v1.accepted is True
        assert _dirty_rows(c) == [(DATE2, NOW + 300)]
        _clear_dirty(c)

        # Exact-version metadata change for displayed v2 fans out to DATE only.
        meta_v2 = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid_a,
            version=2,
            now_ms=NOW + 400,
            comments="Code: https://github.com/Org/Shared",
            returned_id=f"{aid_a}v2",
            fetch_token=_bump_fetch(c, NOW + 400),
            policy=fast_policy,
        )
        assert meta_v2.accepted is True
        assert _dirty_rows(c) == [(DATE, NOW + 400)]
        _clear_dirty(c)

        # Preserved-only paper-scoped citation fanout marks its preserved date.
        cit_c = record_citation_observation(
            c,
            arxiv_id=aid_c,
            citation_count=2,
            returned_arxiv_id=aid_c,
            now_ms=NOW + 500,
            fetch_token=_bump_fetch(c, NOW + 500),
            policy=DEFAULT_FRESHNESS_POLICY,
        )
        assert cit_c.accepted is True
        assert _dirty_rows(c) == [(DATE3, NOW + 500)]
        _clear_dirty(c)

        # Shared repository fanout reaches all live association dates.
        decl, assoc = _declare_repo(
            c,
            aid_r,
            1,
            "Org/Shared",
            NOW + 11,
            policy=DEFAULT_FRESHNESS_POLICY,
        )
        repo_obs = record_repository_observation(
            c,
            repo_key="Org/Shared",
            now_ms=NOW + 600,
            archived=False,
            stars=42,
            forks=3,
            fetch_token=_bump_fetch(c, NOW + 600),
            declaration_id=decl,
            association_id=assoc,
            policy=DEFAULT_FRESHNESS_POLICY,
        )
        assert repo_obs.accepted is True
        assert _dirty_rows(c) == [(DATE, NOW + 600), (DATE2, NOW + 600)]
        _clear_dirty(c)

        # Newer metadata observation replaces the scheduled transition (revision-bound).
        meta_v2_new = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid_a,
            version=2,
            now_ms=NOW + 700,
            comments="Code: https://github.com/Org/Shared",
            journal_ref="Venue 2026",
            returned_id=f"{aid_a}v2",
            fetch_token=_bump_fetch(c, NOW + 700),
            policy=fast_policy,
        )
        assert meta_v2_new.accepted is True
        _clear_dirty(c)
        provider_before = c.execute(
            "SELECT * FROM quality_provider_state ORDER BY provider"
        ).fetchall()
        obs_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0]
        attempt_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_attempts"
        ).fetchone()[0]
        assert process_due_freshness_transitions(c, NOW + 1400) == [DATE2]
        assert _dirty_rows(c) == [(DATE2, NOW + 1400)]
        _clear_dirty(c)
        # The old event due at NOW+1400 was replaced by NOW+1700.
        marked = process_due_freshness_transitions(c, NOW + 1700)
        assert marked == [DATE]
        assert _dirty_rows(c) == [(DATE, NOW + 1700)]
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0] == obs_count_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_attempts"
        ).fetchone()[0] == attempt_count_before
        provider_after = c.execute(
            "SELECT * FROM quality_provider_state ORDER BY provider"
        ).fetchall()
        assert [tuple(r) for r in provider_after] == [
            tuple(r) for r in provider_before
        ]

        # A stale revision event is dropped without dirtying anything.
        _clear_dirty(c)
        latest_rev = int(
            c.execute(
                """SELECT MAX(revision) FROM quality_arxiv_metadata_observations
                   WHERE arxiv_id=? AND version=2""",
                (aid_a,),
            ).fetchone()[0]
        )
        with write_tx(c):
            upsert_freshness_event(
                c,
                source="arxiv_metadata",
                arxiv_id=aid_a,
                version=2,
                revision=latest_rev - 1,
                due_at_ms=NOW + 1800,
            )
        assert process_due_freshness_transitions(c, NOW + 1800) == []
        assert _dirty_rows(c) == []
        # Remaining scheduled metadata/repository transitions still carry revisions.
        assert (data_dir / zh2_name).read_bytes() == zh2_bytes
        assert (data_dir / zh3_name).read_bytes() == zh3_bytes
    finally:
        c.close()


def test_task7b_shared_render_parity_dual_locale_selection_and_manifest(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        date = DATE
        older_id = "2612.19201"
        excluded_id = "2612.19202"
        v0_id = "2612.19203"
        missing_id = "2612.19999"
        _seed_version(c, older_id, version=1, paper_date=date, now_ms=NOW)
        _seed_version(c, older_id, version=2, paper_date=date, now_ms=NOW + 1)
        _add_analysis(
            c,
            older_id,
            1,
            relevance=9,
            content_tags=["DISPLAYED_TAG"],
            now_ms=NOW,
        )
        _seed_version(c, excluded_id, version=1, paper_date=date, now_ms=NOW + 2)
        _add_analysis(
            c,
            excluded_id,
            1,
            decision="EXCLUDE",
            relevance=10,
            content_tags=["EXCLUDED_TAG"],
            now_ms=NOW + 2,
        )
        _seed_version(
            c,
            v0_id,
            version=0,
            paper_date=date,
            content_source="legacy_inferred",
            title="Legacy v0",
            summary="Legacy v0 summary",
            now_ms=NOW + 3,
        )
        _add_analysis(
            c,
            v0_id,
            0,
            profile=LEGACY_IMPORT_PROFILE,
            relevance=5,
            content_tags=["V0_TAG"],
            now_ms=NOW + 3,
        )

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=10_000,
        )
        decl, assoc = _declare_repo(
            c,
            older_id,
            1,
            "Old/Code",
            NOW + 11,
            comments="Code: https://github.com/Old/Code",
            journal_ref="MLSys 2026",
            doi="10.1000/older",
            policy=policy,
        )
        repo_obs = record_repository_observation(
            c,
            repo_key="Old/Code",
            now_ms=NOW + 12,
            archived=False,
            stars=10,
            forks=2,
            fetch_token=_bump_fetch(c, NOW + 12),
            declaration_id=decl,
            association_id=assoc,
            policy=policy,
        )
        assert repo_obs.accepted is True
        for offset, (aid, count) in enumerate(
            ((older_id, 7), (excluded_id, 3), (v0_id, 0)), start=13
        ):
            obs = record_citation_observation(
                c,
                arxiv_id=aid,
                citation_count=count,
                returned_arxiv_id=aid,
                now_ms=NOW + offset,
                fetch_token=_bump_fetch(c, NOW + offset),
                policy=policy,
            )
            assert obs.accepted is True

        zh_name = f"{date}_AI_enhanced_Chinese.jsonl"
        zh_rows = [
            {
                "id": f"{older_id}v2",
                "title": "保留中文显式版本",
                "summary": "中文摘要",
            },
            {"id": excluded_id, "title": "仅保留且未显示", "AI": {"tldr": "中文"}},
            {"id": v0_id, "version": 0, "title": "v0 中文"},
            {"id": f"{missing_id}v1", "title": "未知版本"},
        ]
        zh_bytes = (
            "\n".join(json.dumps(row, ensure_ascii=False) for row in zh_rows)
        ).encode("utf-8")
        (data_dir / zh_name).write_bytes(zh_bytes)
        _write_manifest(assets_dir, [zh_name])

        context = _context()
        as_of = NOW + 1000
        rebuild = rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of,
            policy=policy,
        )
        assert rebuild.rows_written == 2
        assert rebuild.dates_written == [date]
        en_name = f"{date}_AI_enhanced_English.jsonl"
        ev_name = evidence_filename_for_date(date)
        assert ev_name in rebuild.evidence_written
        assert (data_dir / zh_name).read_bytes() == zh_bytes
        manifest = _read_manifest(assets_dir)
        assert set(manifest) == {zh_name, en_name}
        assert ev_name not in manifest
        assert (data_dir / ev_name).is_file()

        summary = _read_summary(data_dir / en_name)
        assert [row["id"] for row in summary] == [older_id, v0_id]
        assert [row["version"] for row in summary] == [1, 0]
        assert [row["displayed_version"] for row in summary] == [1, 0]
        assert [row["relevance_score"] for row in summary] == [9, 5]
        assert [row["content_tags"] for row in summary] == [
            ["DISPLAYED_TAG"],
            ["V0_TAG"],
        ]
        assert excluded_id not in {row["id"] for row in summary}
        older_record, v0_record = summary
        older_version_key = date_evidence_version_key(older_id, 1)
        assert older_record["evidence"]["citations"][older_id]["count"] == 7
        assert older_record["evidence"]["citations"][older_id]["current"] is True
        assert older_record["evidence"]["versions"][older_version_key]["version"] == 1
        assert (
            older_record["evidence"]["versions"][older_version_key][
                "recorded_publication"
            ]["current"]
            is True
        )
        v0_version_key = date_evidence_version_key(v0_id, 0)
        assert v0_record["evidence"]["citations"][v0_id]["count"] == 0
        assert v0_record["evidence"]["citations"][v0_id]["current"] is True
        assert (
            v0_record["evidence"]["versions"][v0_version_key][
                "recorded_publication"
            ]["reason"]
            == "no_arxiv_version"
        )
        sidecar = parse_json_strict((data_dir / ev_name).read_text(encoding="utf-8"))
        assert sidecar["as_of"] == as_of
        assert sidecar["date"] == date
        assert set(sidecar["members"]) == {
            older_id,
            excluded_id,
            v0_id,
            missing_id,
        }
        assert sidecar["members"][older_id]["locales"]["English"]["version"] == 1
        assert sidecar["members"][older_id]["locales"]["Chinese"]["version"] == 2
        assert sidecar["members"][older_id]["locales"]["Chinese"]["version_available"] is True
        excluded_zh = sidecar["members"][excluded_id]["locales"]["Chinese"]
        assert excluded_zh["version_unavailable_reason"] == "no_explicit_version"
        assert excluded_zh["citations"]["count"] == 3
        missing_zh = sidecar["members"][missing_id]["locales"]["Chinese"]
        assert missing_zh["version_unavailable_reason"] == "version_not_retained"
        assert missing_zh["citations"]["current"] is False
        assert missing_zh["citations"]["reason"] == "never_checked"
        assert v0_record["evidence"]["versions"][v0_version_key]["sources"]["github"][
            "reason"
        ] == "no_arxiv_version"

        # A new evidence commit marks DATE dirty; drain and full rebuild match byte-for-byte.
        new_count = 11
        obs_new = record_citation_observation(
            c,
            arxiv_id=older_id,
            citation_count=new_count,
            returned_arxiv_id=older_id,
            now_ms=NOW + 2000,
            fetch_token=_bump_fetch(c, NOW + 2000),
            policy=policy,
        )
        assert obs_new.accepted is True
        assert _dirty_rows(c) == [(date, NOW + 2000)]
        drain_as_of = NOW + 2100
        drain_report = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=drain_as_of,
            policy=policy,
        )
        assert drain_report.dates_written == [date]
        assert ev_name in drain_report.evidence_written
        assert _dirty_rows(c) == []
        drain_summary_bytes = (data_dir / en_name).read_bytes()
        drain_evidence_bytes = (data_dir / ev_name).read_bytes()
        assert (data_dir / zh_name).read_bytes() == zh_bytes
        assert set(_read_manifest(assets_dir)) == {zh_name, en_name}
        drained_summary = _read_summary(data_dir / en_name)
        assert [row["id"] for row in drained_summary] == [older_id, v0_id]
        assert (
            drained_summary[0]["evidence"]["citations"][older_id]["count"]
            == new_count
        )

        full_report = rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=drain_as_of,
            policy=policy,
        )
        assert full_report.rows_written == 2
        assert (data_dir / en_name).read_bytes() == drain_summary_bytes
        assert (data_dir / ev_name).read_bytes() == drain_evidence_bytes
        assert (data_dir / zh_name).read_bytes() == zh_bytes
        assert set(_read_manifest(assets_dir)) == {zh_name, en_name}
        # Selection context and projection remain consistent with stored records.
        selected = select_displayed_records(c, context, paper_date=date)
        assert [row["arxiv_id"] for row in selected] == [older_id, v0_id]
        date_evidence = project_date_evidence(
            c,
            date,
            selection_context=context,
            preserved_files=[data_dir / zh_name],
            now_ms=drain_as_of,
            policy=policy,
        )
        assert date_evidence["displayed_version_keys"] == [
            date_evidence_version_key(older_id, 1),
            date_evidence_version_key(v0_id, 0),
        ]
    finally:
        c.close()


def test_task7b_staged_preserved_membership_fanout_and_recovery(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        displayed_id = "2612.19301"
        preserved_id = "2612.19302"
        _seed_version(c, displayed_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, displayed_id, 1, relevance=8, now_ms=NOW)
        _seed_version(c, preserved_id, version=1, paper_date=DATE2, now_ms=NOW + 1)
        _add_analysis(
            c, preserved_id, 1, decision="EXCLUDE", relevance=5, now_ms=NOW + 1
        )
        context = _context()
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=10_000,
        )
        baseline = rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        assert baseline.dates_written == [DATE]
        assert _dirty_rows(c) == []
        active_before = load_membership_map(c, MEMBERSHIP_ACTIVE_KEY)
        assert active_before is not None and set(active_before) == {DATE}

        zh2_name = f"{DATE2}_AI_enhanced_Chinese.jsonl"
        zh2_bytes = (
            json.dumps(
                {"id": f"{preserved_id}v1", "title": "保留", "summary": "中文"},
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh2_name).write_bytes(zh2_bytes)
        manifest_path = assets_dir / "file-list.txt"
        existing_manifest = [
            line.strip()
            for line in manifest_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        _write_manifest(assets_dir, [*existing_manifest, zh2_name])

        original_render = publisher_module.render_date_publication
        interrupted = {"hit": False}

        def failing_render(*args: Any, **kwargs: Any) -> Any:
            interrupted["hit"] = True
            raise RuntimeError("publication interrupted after staging")

        monkeypatch.setattr(
            publisher_module, "render_date_publication", failing_render
        )
        with pytest.raises(RuntimeError, match="publication interrupted"):
            rebuild_all_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 200,
                policy=policy,
            )
        assert interrupted["hit"] is True
        active_mid = load_membership_map(c, MEMBERSHIP_ACTIVE_KEY)
        staged_mid = load_membership_map(c, MEMBERSHIP_STAGED_KEY)
        assert active_mid is not None and set(active_mid) == {DATE, DATE2}
        assert staged_mid is not None and DATE2 in staged_mid
        assert staged_mid[DATE2]["papers"][preserved_id]["preserved_versions"] == [1]

        # A commit for the preserved paper/version sees staged membership and marks DATE2.
        meta = record_arxiv_metadata_observation(
            c,
            arxiv_id=preserved_id,
            version=1,
            now_ms=NOW + 300,
            comments="No links",
            returned_id=f"{preserved_id}v1",
            fetch_token=_bump_fetch(c, NOW + 300),
            policy=policy,
        )
        assert meta.accepted is True
        assert _dirty_rows(c) == [(DATE2, NOW + 300)]
        # Simulate an interrupted publish with no surviving dirty marker: recovery
        # must still republish every staged date instead of losing it.
        _clear_dirty(c)

        monkeypatch.setattr(
            publisher_module, "render_date_publication", original_render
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
        assert evidence_filename_for_date(DATE2) in drain.evidence_written
        assert evidence_filename_for_date(DATE) in drain.evidence_written
        assert drain.dates_written == [DATE]
        assert _dirty_rows(c) == []
        active_after = load_membership_map(c, MEMBERSHIP_ACTIVE_KEY)
        staged_after = load_membership_map(c, MEMBERSHIP_STAGED_KEY)
        assert active_after is not None and set(active_after) == {DATE, DATE2}
        assert staged_after == {}
        assert (data_dir / zh2_name).read_bytes() == zh2_bytes
        d2_evidence = parse_json_strict(
            (data_dir / evidence_filename_for_date(DATE2)).read_text(
                encoding="utf-8"
            )
        )
        preserved_locale = d2_evidence["members"][preserved_id]["locales"]["Chinese"]
        assert preserved_locale["version"] == 1
        assert preserved_locale["version_unavailable_reason"] is None
        en1_name = f"{DATE}_AI_enhanced_English.jsonl"
        assert en1_name in _read_manifest(assets_dir)
        assert zh2_name in _read_manifest(assets_dir)
        assert (data_dir / en1_name).is_file()
    finally:
        c.close()


def test_task7b_guarded_cleanup_preserves_newer_concurrent_dirty_marker(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.19401"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=8, now_ms=NOW)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=10_000,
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
        old_time = NOW + 200
        first = record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=1,
            returned_arxiv_id=aid,
            now_ms=old_time,
            fetch_token=_bump_fetch(c, old_time),
            policy=policy,
        )
        assert first.accepted is True
        assert _dirty_rows(c) == [(DATE, old_time)]

        original_render = publisher_module.render_date_publication
        race_time = NOW + 300
        race = {"done": False}

        def racing_render(conn_arg: Any, **kwargs: Any) -> Any:
            rendered = original_render(conn_arg, **kwargs)
            if not race["done"]:
                race["done"] = True
                other = conn(
                    db_path=isolated_env["db_path"],
                    store_dir=isolated_env["store_dir"],
                )
                try:
                    result = record_citation_observation(
                        other,
                        arxiv_id=aid,
                        citation_count=2,
                        returned_arxiv_id=aid,
                        now_ms=race_time,
                        fetch_token=allocate_fetch_token(other, race_time),
                        policy=policy,
                    )
                    assert result.accepted is True
                finally:
                    other.close()
            return rendered

        publisher_module.render_date_publication = racing_render
        try:
            drain = drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 350,
                policy=policy,
            )
        finally:
            publisher_module.render_date_publication = original_render
        assert race["done"] is True
        assert drain.dates_written == [DATE]
        # Only the captured older token was removed; the racing newer mark survives.
        assert _dirty_rows(c) == [(DATE, race_time)]
        en_name = f"{DATE}_AI_enhanced_English.jsonl"
        ev_name = evidence_filename_for_date(DATE)
        assert _read_summary(data_dir / en_name)[0]["evidence"]["citations"][aid][
            "count"
        ] == 1
        assert parse_json_strict((data_dir / ev_name).read_text(encoding="utf-8"))[
            "citations"
        ][aid]["count"] == 1

        next_drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert next_drain.dates_written == [DATE]
        assert _dirty_rows(c) == []
        assert _read_summary(data_dir / en_name)[0]["evidence"]["citations"][aid][
            "count"
        ] == 2
        assert parse_json_strict((data_dir / ev_name).read_text(encoding="utf-8"))[
            "citations"
        ][aid]["count"] == 2
    finally:
        c.close()


def test_task7b_retention_deletion_pending_rebuild_does_not_resurrect(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        keep_id = "2612.19501"
        gone_id = "2612.19502"
        _seed_version(c, keep_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, keep_id, 1, relevance=8, now_ms=NOW)
        _seed_version(c, gone_id, version=1, paper_date=DATE, now_ms=NOW + 1)
        _add_analysis(c, gone_id, 1, relevance=7, now_ms=NOW + 1)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=10_000,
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
        en_name = f"{DATE}_AI_enhanced_English.jsonl"
        assert {row["id"] for row in _read_summary(data_dir / en_name)} == {
            keep_id,
            gone_id,
        }
        # Simulate retention settlement after a full rebuild request: delete paper
        # rows and set rebuild_pending with a newer dirty marker.
        deletion_time = NOW + 500
        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id=?", (gone_id,)
            )
            c.execute("DELETE FROM paper_versions WHERE arxiv_id=?", (gone_id,))
            c.execute("DELETE FROM papers WHERE arxiv_id=?", (gone_id,))
            c.execute(
                """INSERT INTO schema_meta (key, value)
                   VALUES ('publisher_rebuild_pending', '1')
                   ON CONFLICT(key) DO UPDATE SET value='1'"""
            )
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, deletion_time),
            )
        drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 600,
            policy=policy,
        )
        assert drain.dates_written == [DATE]
        assert _read_summary(data_dir / en_name)[0]["id"] == keep_id
        assert len(_read_summary(data_dir / en_name)) == 1
        assert gone_id not in (data_dir / evidence_filename_for_date(DATE)).read_text(
            encoding="utf-8"
        )
        assert _dirty_rows(c) == []
        assert (
            c.execute(
                "SELECT 1 FROM schema_meta WHERE key='publisher_rebuild_pending'"
            ).fetchone()
            is None
        )
    finally:
        c.close()
