"""Round 11 task6a/task6b eligibility snapshot and locale-neutral date projection tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from publisher.publisher import (
    PublisherError,
    format_jsonl_record,
    rebuild_all_from_db,
    validate_jsonl_record,
)
from publisher.selection import resolve_selection_context, select_displayed_records
from quality.eligibility import (
    DAY_MS,
    ELIGIBILITY_RULE_VERSION,
    FreshnessPolicy,
)
from quality.models import (
    ARXIV_SOURCE,
    REPOSITORY_INACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.projection import (
    date_evidence_version_key,
    project_date_evidence,
    resolve_member_evidence,
)
from quality.snapshot import project_paper_evidence_snapshot
from quality.storage import (
    allocate_fetch_token,
    project_paper_evidence,
    record_arxiv_metadata_observation,
    record_citation_attempt,
    record_citation_observation,
    record_repository_attempt,
    record_repository_observation,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import dumps_json_strict

NOW = 1_765_200_000_000
DATE = "2026-12-01"


def _init_store(env: dict[str, Path]):
    initialize_database(db_path=env["db_path"], store_dir=env["store_dir"])
    return conn(db_path=env["db_path"], store_dir=env["store_dir"])


def _seed_version(
    c,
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
               ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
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
    c,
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


def _declare_repo(
    c, arxiv_id: str, version: int, full_name: str, now_ms: int, comments: str
):
    token = allocate_fetch_token(c, now_ms)
    observed = record_arxiv_metadata_observation(
        c,
        arxiv_id=arxiv_id,
        version=version,
        now_ms=now_ms,
        comments=comments,
        returned_id=f"{arxiv_id}v{version}",
        fetch_token=token,
    )
    assert observed.accepted is True
    key = full_name.lower()
    decl = c.execute(
        """SELECT declaration_id FROM quality_repository_declarations
           WHERE arxiv_id=? AND version=? AND repo_key=?
           ORDER BY declaration_id DESC LIMIT 1""",
        (arxiv_id, version, key),
    ).fetchone()
    assoc = c.execute(
        """SELECT association_id FROM quality_repository_associations
           WHERE arxiv_id=? AND version=? AND repo_key=? AND ended_at IS NULL
           ORDER BY association_id DESC LIMIT 1""",
        (arxiv_id, version, key),
    ).fetchone()
    assert decl is not None and assoc is not None
    return int(decl["declaration_id"]), int(assoc["association_id"])


def _projection_context():
    return resolve_selection_context(
        current_profile="prof_curr",
        legacy_profiles=[LEGACY_IMPORT_PROFILE],
        decisions=("INCLUDE", "UNCERTAIN"),
        excluded_categories=(),
    )


def test_eligibility_snapshot_version_priority_deadlines_history_and_attempts(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=1_000,
            not_indexed_ttl_ms=DAY_MS,
        )
        _seed_version(c, "2612.81011")
        decl_public, assoc_public = _declare_repo(
            c,
            "2612.81011",
            1,
            "Org/Public",
            NOW + 100,
            "Accepted at MLSys 2026. Code: https://github.com/Org/Public "
            "and https://github.com/Org/Archived",
        )
        decl_public2 = c.execute(
            """SELECT declaration_id FROM quality_repository_declarations
               WHERE arxiv_id=? AND version=? AND repo_key='org/public'""",
            ("2612.81011", 1),
        ).fetchone()[0]
        decl_archived = c.execute(
            """SELECT declaration_id FROM quality_repository_declarations
               WHERE arxiv_id=? AND version=? AND repo_key='org/archived'""",
            ("2612.81011", 1),
        ).fetchone()[0]
        assoc_archived = c.execute(
            """SELECT association_id FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? AND repo_key='org/archived'
                 AND ended_at IS NULL""",
            ("2612.81011", 1),
        ).fetchone()[0]
        assert decl_public == decl_public2
        token_cit = allocate_fetch_token(c, NOW + 110)
        record_citation_observation(
            c,
            arxiv_id="2612.81011",
            citation_count=0,
            returned_arxiv_id="2612.81011",
            now_ms=NOW + 110,
            fetch_token=token_cit,
        )
        token_pub = allocate_fetch_token(c, NOW + 120)
        record_repository_observation(
            c,
            repo_key="Org/Public",
            now_ms=NOW + 120,
            archived=False,
            stars=12,
            forks=3,
            pushed_at="2026-12-01T12:00:00Z",
            fetch_token=token_pub,
            declaration_id=decl_public,
            association_id=assoc_public,
        )
        token_arch = allocate_fetch_token(c, NOW + 121)
        record_repository_observation(
            c,
            repo_key="Org/Archived",
            now_ms=NOW + 121,
            archived=True,
            stars=4,
            forks=1,
            fetch_token=token_arch,
            declaration_id=decl_archived,
            association_id=int(assoc_archived),
        )

        evidence = project_paper_evidence(
            c, arxiv_id="2612.81011", version=1, now_ms=NOW + 200, policy=policy
        )
        assert evidence["rule_version"] == ELIGIBILITY_RULE_VERSION
        assert evidence["as_of"] == NOW + 200
        assert evidence["snapshot"]["as_of"] == NOW + 200
        assert evidence["snapshot"]["rule_version"] == ELIGIBILITY_RULE_VERSION
        pub = evidence["recorded_publication"]
        assert pub["state"] == "current" and pub["current"] is True
        assert pub["reason"] is None and pub["unavailable_reason"] is None
        assert pub["rule_version"] == ELIGIBILITY_RULE_VERSION
        assert pub["freshness_deadline"] == NOW + 100 + 10_000
        assert pub["next_freshness_deadline"] == NOW + 100 + 10_000
        assert pub["history"][0]["scope"] == "version"
        cite = evidence["citation_count"]
        assert cite["count"] == 0 and cite["current"] is True
        assert cite["reason"] is None
        assert cite["next_freshness_deadline"] == NOW + 110 + 10_000
        assert cite["history"][0]["scope"] == "paper"
        by_key = {entry["repo_key"]: entry for entry in evidence["repositories"]}
        assert by_key["org/public"]["current"] is True
        assert by_key["org/public"]["next_freshness_deadline"] == min(
            NOW + 120 + 1_000, NOW + 100 + 10_000
        )
        assert by_key["org/archived"]["current"] is True
        assert by_key["org/archived"]["archived"] is True
        assert evidence["repository_status"]["current"] is True

        # Repository freshness expires independently while metadata/citation stay current.
        repo_stale = project_paper_evidence(
            c, arxiv_id="2612.81011", version=1, now_ms=NOW + 1_200, policy=policy
        )
        by_key_stale = {
            entry["repo_key"]: entry for entry in repo_stale["repositories"]
        }
        assert by_key_stale["org/public"]["state"] == "stale"
        assert by_key_stale["org/public"]["current"] is False
        assert by_key_stale["org/public"]["reason"] == "freshness_expired"
        assert by_key_stale["org/public"]["history"][0]["stars"] == 12
        assert repo_stale["citation_count"]["current"] is True
        assert repo_stale["recorded_publication"]["current"] is True

        all_stale = project_paper_evidence(
            c, arxiv_id="2612.81011", version=1, now_ms=NOW + 20_000, policy=policy
        )
        assert all_stale["recorded_publication"]["state"] == "stale"
        assert all_stale["recorded_publication"]["reason"] == "freshness_expired"
        assert all_stale["recorded_publication"]["history"][0]["comments"]
        assert all_stale["citation_count"]["state"] == "stale"
        assert all_stale["citation_count"]["count"] is None
        assert all_stale["citation_count"]["history"][0]["count"] == 0

        # Recovery later restores current eligibility and keeps dated history newest first.
        token_meta2 = allocate_fetch_token(c, NOW + 21_000)
        record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.81011",
            version=1,
            now_ms=NOW + 21_000,
            comments="Accepted at MLSys 2026. Code: https://github.com/Org/Public",
            returned_id="2612.81011v1",
            fetch_token=token_meta2,
        )
        token_cit2 = allocate_fetch_token(c, NOW + 21_001)
        record_citation_observation(
            c,
            arxiv_id="2612.81011",
            citation_count=5,
            returned_arxiv_id="2612.81011",
            now_ms=NOW + 21_001,
            fetch_token=token_cit2,
        )
        token_repo2 = allocate_fetch_token(c, NOW + 21_002)
        record_repository_observation(
            c,
            repo_key="Org/Public",
            now_ms=NOW + 21_002,
            archived=False,
            stars=20,
            forks=4,
            fetch_token=token_repo2,
            declaration_id=decl_public,
            association_id=assoc_public,
        )
        recovered = project_paper_evidence(
            c,
            arxiv_id="2612.81011",
            version=1,
            now_ms=NOW + 21_100,
            policy=policy,
        )
        assert recovered["recorded_publication"]["current"] is True
        assert recovered["citation_count"]["count"] == 5
        assert [h["count"] for h in recovered["citation_count"]["history"]] == [5, 0]
        recovered_repo = next(
            r for r in recovered["repositories"] if r["repo_key"] == "org/public"
        )
        assert recovered_repo["current"] is True
        assert recovered_repo["stars"] == 20
        assert [h["stars"] for h in recovered_repo["history"]] == [20, 12]
        # The removed declaration's archived neighbor is no longer declared.
        assert [r["repo_key"] for r in recovered["repositories"]] == ["org/public"]
        assert recovered["repository_status"]["declaration_history"]
        resolved_snapshot = project_paper_evidence_snapshot(
            c,
            arxiv_id="2612.81011",
            version=1,
            now_ms=NOW + 21_100,
            policy=policy,
        )
        assert resolved_snapshot == recovered

        # Declaration removal ends current eligibility immediately while preserving history.
        token_removed = allocate_fetch_token(c, NOW + 22_000)
        record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.81011",
            version=1,
            now_ms=NOW + 22_000,
            comments="No repository links now.",
            returned_id="2612.81011v1",
            fetch_token=token_removed,
        )
        removed = project_paper_evidence(
            c,
            arxiv_id="2612.81011",
            version=1,
            now_ms=NOW + 22_100,
            policy=policy,
        )
        assert removed["repositories"] == []
        assert removed["repository_status"]["unavailable_reason"] == "declaration_removed"
        assert removed["repository_status"]["reason"] == "declaration_removed"
        assert removed["repository_status"]["current"] is False
        history_decls = removed["repository_status"]["declaration_history"]
        public_hist = next(
            entry for entry in history_decls if entry["repo_key"] == "org/public"
        )
        assert public_hist["active"] is False
        assert public_hist["observations"][0]["stars"] == 20
        assert removed["repository_status"]["history"] == history_decls

        # Definitive inaccessibility outranks the still-fresh prior success, then recovers.
        _seed_version(c, "2612.81012")
        decl_def, assoc_def = _declare_repo(
            c,
            "2612.81012",
            1,
            "Org/Definitive",
            NOW + 100,
            "Code: https://github.com/Org/Definitive",
        )
        token_obs = allocate_fetch_token(c, NOW + 110)
        record_repository_observation(
            c,
            repo_key="Org/Definitive",
            now_ms=NOW + 110,
            stars=5,
            forks=1,
            fetch_token=token_obs,
            declaration_id=decl_def,
            association_id=assoc_def,
        )
        token_gone = allocate_fetch_token(c, NOW + 120)
        record_repository_attempt(
            c,
            repo_key="Org/Definitive",
            outcome=REPOSITORY_INACCESSIBLE,
            now_ms=NOW + 120,
            fetch_token=token_gone,
            declaration_id=decl_def,
            association_id=assoc_def,
            error_class="private_or_missing",
        )
        inaccessible = project_paper_evidence(
            c, arxiv_id="2612.81012", version=1, now_ms=NOW + 130, policy=policy
        )
        repo_inaccessible = inaccessible["repositories"][0]
        assert repo_inaccessible["state"] == "inaccessible"
        assert repo_inaccessible["current"] is False
        assert repo_inaccessible["reason"] == "repository_inaccessible"
        assert repo_inaccessible["accessible"] is False
        assert repo_inaccessible["history"][0]["stars"] == 5
        assert inaccessible["repository_status"]["state"] == "inaccessible"
        assert inaccessible["repository_status"]["reason"] == "repository_inaccessible"

        token_restore = allocate_fetch_token(c, NOW + 140)
        record_repository_observation(
            c,
            repo_key="Org/Definitive",
            now_ms=NOW + 140,
            stars=9,
            forks=2,
            fetch_token=token_restore,
            declaration_id=decl_def,
            association_id=assoc_def,
        )
        restored = project_paper_evidence(
            c, arxiv_id="2612.81012", version=1, now_ms=NOW + 150, policy=policy
        )
        assert restored["repositories"][0]["current"] is True
        assert restored["repositories"][0]["stars"] == 9
        assert len(restored["repositories"][0]["history"]) == 2

        # Verified zero is not conflated with missing/mismatched/no-count/not-indexed.
        for idx, (outcome_name, expected_reason) in enumerate(
            (
                ("matched_without_count", "matched_without_count"),
                ("missing_returned_id", "missing_returned_id"),
                ("conflicting_id", "conflicting_id"),
                ("not_indexed", "not_indexed"),
            )
        ):
            aid = f"2612.810{20 + idx}"
            _seed_version(c, aid)
            token = allocate_fetch_token(c, NOW + 200 + idx)
            recorded = record_citation_attempt(
                c,
                arxiv_id=aid,
                outcome=outcome_name,
                now_ms=NOW + 200 + idx,
                fetch_token=token,
                next_retry_at=NOW + 10_000,
                no_record_until=NOW + 10_000 if outcome_name == "not_indexed" else None,
                policy=policy,
            )
            assert recorded.accepted is True
            attempt_ev = project_paper_evidence(
                c, arxiv_id=aid, version=1, now_ms=NOW + 300, policy=policy
            )["citation_count"]
            assert attempt_ev["state"] == "unavailable"
            assert attempt_ev["current"] is False
            assert attempt_ev["count"] is None
            assert attempt_ev["unavailable_reason"] == expected_reason
            assert attempt_ev["reason"] == expected_reason
            assert attempt_ev["latest_attempt"]["outcome"] == outcome_name

        # Synthetic v0 has no arXiv version metadata but keeps paper-scoped citations zero.
        _seed_version(c, "2612.81030", version=0, content_source="legacy_inferred")
        token_v0 = allocate_fetch_token(c, NOW + 400)
        record_citation_observation(
            c,
            arxiv_id="2612.81030",
            citation_count=0,
            returned_arxiv_id="2612.81030",
            now_ms=NOW + 400,
            fetch_token=token_v0,
        )
        v0 = project_paper_evidence(
            c, arxiv_id="2612.81030", version=0, now_ms=NOW + 500, policy=policy
        )
        assert v0["recorded_publication"]["reason"] == "no_arxiv_version"
        assert v0["repository_status"]["reason"] == "no_arxiv_version"
        assert v0["citation_count"]["current"] is True
        assert v0["citation_count"]["count"] == 0
    finally:
        c.close()


def test_date_projection_dual_locale_exact_overlay_byte_preservation_and_v0(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _projection_context()
        older_id = "2612.82001"
        newer_retained = "2612.82001"
        excluded_id = "2612.82002"
        v0_id = "2612.82003"
        unknown_id = "2612.82999"
        for version, source in ((1, "arxiv_api"), (2, "arxiv_api")):
            _seed_version(
                c,
                older_id,
                version=version,
                content_source=source,
                title=f"Older Displayed v{version}",
                summary=f"Summary for displayed v{version}",
            )
        _add_analysis(
            c,
            older_id,
            1,
            relevance=9,
            content_tags=["DISPLAYED_TAG"],
        )
        _seed_version(c, excluded_id, version=1)
        _add_analysis(
            c,
            excluded_id,
            1,
            decision="EXCLUDE",
            relevance=10,
            content_tags=["EXCLUDED_TAG"],
        )
        _seed_version(
            c,
            v0_id,
            version=0,
            content_source="legacy_inferred",
            title="Legacy v0",
            summary="Legacy v0 summary",
            now_ms=NOW + 1,
        )
        _add_analysis(
            c,
            v0_id,
            0,
            profile=LEGACY_IMPORT_PROFILE,
            relevance=5,
            content_tags=["V0_TAG"],
            now_ms=NOW + 1,
        )

        # Version-scoped facts differ between the displayed v1 and retained v2.
        decl_v1, assoc_v1 = _declare_repo(
            c,
            older_id,
            1,
            "Old/Code",
            NOW + 10,
            "Accepted at MLSys 2026. Code: https://github.com/Old/Code",
        )
        token_meta_v1 = allocate_fetch_token(c, NOW + 11)
        record_arxiv_metadata_observation(
            c,
            arxiv_id=older_id,
            version=1,
            now_ms=NOW + 11,
            comments="Accepted at MLSys 2026. Code: https://github.com/Old/Code",
            journal_ref="MLSys 2026",
            doi="10.1000/older",
            returned_id=f"{older_id}v1",
            fetch_token=token_meta_v1,
        )
        # Fetch declaration id after latest metadata refresh (new declaration row).
        decl_v1 = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND version=1 AND repo_key='old/code'
                   ORDER BY declaration_id DESC LIMIT 1""",
                (older_id,),
            ).fetchone()[0]
        )
        assoc_v1 = int(
            c.execute(
                """SELECT association_id FROM quality_repository_associations
                   WHERE arxiv_id=? AND version=1 AND repo_key='old/code'
                     AND ended_at IS NULL""",
                (older_id,),
            ).fetchone()[0]
        )
        token_obs_v1 = allocate_fetch_token(c, NOW + 12)
        record_repository_observation(
            c,
            repo_key="Old/Code",
            now_ms=NOW + 12,
            archived=False,
            stars=10,
            forks=2,
            fetch_token=token_obs_v1,
            declaration_id=decl_v1,
            association_id=assoc_v1,
        )
        token_cit_v1 = allocate_fetch_token(c, NOW + 13)
        record_citation_observation(
            c,
            arxiv_id=older_id,
            citation_count=7,
            returned_arxiv_id=older_id,
            now_ms=NOW + 13,
            fetch_token=token_cit_v1,
        )

        decl_v2, assoc_v2 = _declare_repo(
            c,
            newer_retained,
            2,
            "New/Code",
            NOW + 20,
            "Code: https://github.com/New/Code",
        )
        token_meta_v2 = allocate_fetch_token(c, NOW + 21)
        record_arxiv_metadata_observation(
            c,
            arxiv_id=newer_retained,
            version=2,
            now_ms=NOW + 21,
            comments="Code: https://github.com/New/Code",
            returned_id=f"{newer_retained}v2",
            fetch_token=token_meta_v2,
        )
        decl_v2 = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND version=2 AND repo_key='new/code'
                   ORDER BY declaration_id DESC LIMIT 1""",
                (newer_retained,),
            ).fetchone()[0]
        )
        assoc_v2 = int(
            c.execute(
                """SELECT association_id FROM quality_repository_associations
                   WHERE arxiv_id=? AND version=2 AND repo_key='new/code'
                     AND ended_at IS NULL""",
                (newer_retained,),
            ).fetchone()[0]
        )
        token_obs_v2 = allocate_fetch_token(c, NOW + 22)
        record_repository_observation(
            c,
            repo_key="New/Code",
            now_ms=NOW + 22,
            archived=True,
            stars=20,
            forks=5,
            fetch_token=token_obs_v2,
            declaration_id=decl_v2,
            association_id=assoc_v2,
        )
        token_cit_excluded = allocate_fetch_token(c, NOW + 23)
        record_citation_observation(
            c,
            arxiv_id=excluded_id,
            citation_count=3,
            returned_arxiv_id=excluded_id,
            now_ms=NOW + 23,
            fetch_token=token_cit_excluded,
        )
        token_cit_v0 = allocate_fetch_token(c, NOW + 24)
        record_citation_observation(
            c,
            arxiv_id=v0_id,
            citation_count=0,
            returned_arxiv_id=v0_id,
            now_ms=NOW + 24,
            fetch_token=token_cit_v0,
        )

        zh_name = f"{DATE}_AI_enhanced_Chinese.jsonl"
        zh_path = isolated_env["data_dir"] / zh_name
        zh_rows = [
            {
                "id": f"{older_id}v2",
                "title": "保留中文显式版本",
                "summary": "中文摘要",
            },
            {"id": excluded_id, "title": "仅保留且未显示", "AI": {"tldr": "中文"}},
            {"id": v0_id, "version": 0, "title": "v0 中文"},
            {"id": f"{unknown_id}v1", "title": "未知版本"},
        ]
        zh_bytes = (
            "\n".join(json.dumps(row, ensure_ascii=False) for row in zh_rows)
        ).encode("utf-8")
        zh_path.write_bytes(zh_bytes)
        (isolated_env["assets_dir"] / "file-list.txt").write_text(
            zh_name + "\n", encoding="utf-8"
        )

        t = NOW + 100
        projection = project_date_evidence(
            c,
            DATE,
            selection_context=context,
            preserved_files=[zh_path],
            now_ms=t,
            policy=FreshnessPolicy(
                arxiv_metadata_freshness_ms=10_000,
                citation_freshness_ms=10_000,
                repository_freshness_ms=10_000,
            ),
        )
        assert projection["rule_version"] == ELIGIBILITY_RULE_VERSION
        assert projection["as_of"] == t
        assert projection["date"] == DATE
        selected = select_displayed_records(c, context, paper_date=DATE)
        assert [row["arxiv_id"] for row in selected] == [older_id, v0_id]
        assert projection["displayed_version_keys"] == [
            date_evidence_version_key(older_id, 1),
            date_evidence_version_key(v0_id, 0),
        ]
        assert set(projection["versions"]) == {
            date_evidence_version_key(older_id, 1),
            date_evidence_version_key(older_id, 2),
            date_evidence_version_key(v0_id, 0),
        }
        zones = projection["citations"]
        assert set(zones) == {older_id, excluded_id, v0_id, unknown_id}
        assert zones[older_id]["count"] == 7 and zones[older_id]["current"] is True
        assert zones[excluded_id]["count"] == 3
        assert zones[v0_id]["count"] == 0 and zones[v0_id]["current"] is True
        assert zones[unknown_id]["state"] == "unavailable"
        assert zones[unknown_id]["reason"] == "never_checked"

        v1_key = date_evidence_version_key(older_id, 1)
        v2_key = date_evidence_version_key(older_id, 2)
        v0_key = date_evidence_version_key(v0_id, 0)
        assert projection["version_evidence"] == projection["versions"]
        v1_ev = projection["versions"][v1_key]
        assert v1_ev["rule_version"] == ELIGIBILITY_RULE_VERSION
        assert v1_ev["as_of"] == t
        assert v1_ev["version"] == 1
        assert v1_ev["recorded_publication"]["current"] is True
        assert v1_ev["recorded_publication"]["journal_ref"] == "MLSys 2026"
        assert v1_ev["recorded_publication"]["doi"] == "10.1000/older"
        assert v1_ev["repositories"][0]["repo_key"] == "old/code"
        assert v1_ev["repositories"][0]["current"] is True
        assert v1_ev["repositories"][0]["stars"] == 10
        assert v1_ev["sources"]["arxiv"] == v1_ev["recorded_publication"]
        assert v1_ev["sources"]["github"] == v1_ev["repository_status"]
        v2_ev = projection["versions"][v2_key]
        assert v2_ev["version"] == 2
        assert v2_ev["recorded_publication"]["current"] is False
        assert v2_ev["repositories"][0]["repo_key"] == "new/code"
        assert v2_ev["repositories"][0]["current"] is True
        assert v2_ev["repositories"][0]["archived"] is True
        assert v2_ev["repositories"][0]["stars"] == 20
        v0_ev = projection["versions"][v0_key]
        assert v0_ev["version"] == 0
        assert v0_ev["recorded_publication"]["reason"] == "no_arxiv_version"
        assert v0_ev["repository_status"]["reason"] == "no_arxiv_version"

        older_member = projection["members"][older_id]
        assert older_member["retained"] is True
        assert older_member["version_keys"] == [v1_key, v2_key]
        assert older_member["locales"]["English"]["displayed_version"] == 1
        assert older_member["locales"]["English"]["version_key"] == v1_key
        assert older_member["locales"]["English"]["version_available"] is True
        assert older_member["locales"]["Chinese"]["version"] == 2
        assert older_member["locales"]["Chinese"]["version_key"] == v2_key
        assert older_member["locales"]["Chinese"]["version_available"] is True
        assert older_member["locales"]["Chinese"]["version_evidence"]["version"] == 2
        assert older_member["locales"]["Chinese"]["citations"]["count"] == 7

        excluded_member = projection["members"][excluded_id]
        assert excluded_member["english"] == []
        preserved_excluded = excluded_member["locales"]["Chinese"]
        assert preserved_excluded["version"] is None
        assert preserved_excluded["version_key"] is None
        assert preserved_excluded["version_evidence"] is None
        assert preserved_excluded["version_available"] is False
        assert preserved_excluded["version_unavailable_reason"] == "no_explicit_version"
        assert preserved_excluded["citations"]["count"] == 3
        assert projection["locales"]["Chinese"][excluded_id] == preserved_excluded
        assert resolve_member_evidence(projection, arxiv_id=excluded_id) == {
            "arxiv_id": excluded_id,
            "version": None,
            "citation_key": excluded_id,
            "citations": preserved_excluded["citations"],
            "citation_count": preserved_excluded["citations"],
            "version_key": None,
            "version_evidence": None,
            "version_available": False,
            "version_unavailable_reason": "no_explicit_version",
        }
        explicit_v2 = resolve_member_evidence(
            projection, arxiv_id=f"{older_id}v2"
        )
        assert explicit_v2["version"] == 2
        assert explicit_v2["version_available"] is True
        assert explicit_v2["version_key"] == v2_key

        v0_member = projection["members"][v0_id]
        assert v0_member["locales"]["English"]["displayed_version"] == 0
        assert v0_member["locales"]["English"]["version_key"] == v0_key
        assert v0_member["locales"]["Chinese"]["version"] == 0
        assert v0_member["locales"]["Chinese"]["version_available"] is True

        unknown_member = projection["members"][unknown_id]
        assert unknown_member["retained"] is False
        unknown_row = unknown_member["locales"]["Chinese"]
        assert unknown_row["version"] == 1
        assert unknown_row["version_available"] is False
        assert unknown_row["version_unavailable_reason"] == "version_not_retained"
        assert unknown_row["version_evidence"] is None
        assert unknown_row["version_key"] is None
        assert unknown_row["citations"]["reason"] == "never_checked"
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id=?", (unknown_id,)
        ).fetchone()[0] == 0

        # Formatter exports exact displayed version including v0 and optional evidence slice.
        displayed_records = [
            format_jsonl_record(row, evidence=projection)
            for row in selected
        ]
        assert displayed_records[0]["version"] == 1
        assert displayed_records[0]["displayed_version"] == 1
        assert displayed_records[0]["evidence"]["citations"][older_id]["count"] == 7
        assert displayed_records[0]["evidence"]["versions"][v1_key]["version"] == 1
        assert v2_key not in displayed_records[0]["evidence"]["versions"]
        assert displayed_records[1]["version"] == 0
        assert displayed_records[1]["displayed_version"] == 0
        assert v0_key in displayed_records[1]["evidence"]["versions"]
        legacy_record = {
            "id": excluded_id,
            "title": "Legacy",
            "summary": "Legacy summary",
            "authors": ["A"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "abs": f"https://arxiv.org/abs/{excluded_id}",
            "pdf": f"https://arxiv.org/pdf/{excluded_id}",
            "AI": {
                "tldr": "t",
                "motivation": "m",
                "method": "me",
                "result": "r",
                "conclusion": "c",
            },
            "relevance_score": None,
            "relevance_reason": "",
            "topic": "",
            "content_tags": [],
            "deep": False,
            "trend_tags": [],
        }
        assert validate_jsonl_record(legacy_record) == legacy_record
        with pytest.raises(PublisherError):
            validate_jsonl_record({**legacy_record, "version": True})
        with pytest.raises(PublisherError):
            validate_jsonl_record({**legacy_record, "evidence": "bad"})

        # Rebuild consumes the same DB selection; preserved Chinese bytes are untouched.
        report = rebuild_all_from_db(
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
        )
        assert report.rows_written == 2
        assert report.chinese_preserved == [zh_name]
        assert zh_path.read_bytes() == zh_bytes
        en_path = (
            isolated_env["data_dir"]
            / f"{DATE}_AI_enhanced_English.jsonl"
        )
        emitted = [
            json.loads(line)
            for line in en_path.read_text(encoding="utf-8").splitlines()
        ]
        assert [row["id"] for row in emitted] == [older_id, v0_id]
        assert [row["version"] for row in emitted] == [1, 0]
        assert [row["displayed_version"] for row in emitted] == [1, 0]
        assert [row["relevance_score"] for row in emitted] == [9, 5]
        assert [row["content_tags"] for row in emitted] == [
            ["DISPLAYED_TAG"],
            ["V0_TAG"],
        ]
        assert excluded_id not in {row["id"] for row in emitted}
        manifest = (
            isolated_env["assets_dir"] / "file-list.txt"
        ).read_text(encoding="utf-8").splitlines()
        assert sorted(manifest) == sorted(
            [f"{DATE}_AI_enhanced_English.jsonl", zh_name]
        )
    finally:
        c.close()


def test_projection_and_publication_parity_with_enrichment_disabled(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    context = _projection_context()
    c0 = _init_store(isolated_env)
    try:
        for aid, version, source, decision, profile, relevance, tags, now_ms in (
            ("2612.83001", 1, "arxiv_api", "INCLUDE", "prof_curr", 9, ["A"], NOW),
            ("2612.83002", 2, "arxiv_api", "INCLUDE", "prof_curr", 7, ["B"], NOW + 1),
            (
                "2612.83003",
                0,
                "legacy_inferred",
                "INCLUDE",
                LEGACY_IMPORT_PROFILE,
                5,
                ["V0"],
                NOW + 2,
            ),
            ("2612.83004", 1, "arxiv_api", "EXCLUDE", "prof_curr", 10, ["X"], NOW + 3),
        ):
            _seed_version(
                c0,
                aid,
                version=version,
                content_source=source,
                now_ms=now_ms,
            )
            _add_analysis(
                c0,
                aid,
                version,
                profile=profile,
                decision=decision,
                relevance=relevance,
                content_tags=tags,
                now_ms=now_ms,
            )
        baseline_selection = select_displayed_records(c0, context, paper_date=DATE)
        baseline_proj = project_date_evidence(
            c0,
            DATE,
            selection_context=context,
            now_ms=NOW + 100,
        )
        assert [row["arxiv_id"] for row in baseline_selection] == [
            "2612.83001",
            "2612.83002",
            "2612.83003",
        ]

        # Add quality observations without changing papers, versions, analyses or selection.
        _declare_repo(
            c0,
            "2612.83001",
            1,
            "Parity/Repo",
            NOW + 10,
            "Accepted at MLSys 2026. Code: https://github.com/Parity/Repo",
        )
        decl = int(
            c0.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.83001' AND version=1
                   ORDER BY declaration_id DESC LIMIT 1"""
            ).fetchone()[0]
        )
        assoc = int(
            c0.execute(
                """SELECT association_id FROM quality_repository_associations
                   WHERE arxiv_id='2612.83001' AND version=1
                     AND ended_at IS NULL"""
            ).fetchone()[0]
        )
        record_repository_observation(
            c0,
            repo_key="Parity/Repo",
            now_ms=NOW + 11,
            stars=8,
            forks=2,
            fetch_token=allocate_fetch_token(c0, NOW + 12),
            declaration_id=decl,
            association_id=assoc,
        )
        record_citation_observation(
            c0,
            arxiv_id="2612.83001",
            citation_count=0,
            returned_arxiv_id="2612.83001",
            now_ms=NOW + 13,
            fetch_token=allocate_fetch_token(c0, NOW + 14),
        )
        enriched_selection = select_displayed_records(
            c0, context, paper_date=DATE
        )
        enriched_proj = project_date_evidence(
            c0,
            DATE,
            selection_context=context,
            now_ms=NOW + 100,
        )

        assert [
            (
                row["paper_date"],
                row["arxiv_id"],
                row["version"],
                row["relevance"],
                row["decision"],
                row["payload_json"],
            )
            for row in baseline_selection
        ] == [
            (
                row["paper_date"],
                row["arxiv_id"],
                row["version"],
                row["relevance"],
                row["decision"],
                row["payload_json"],
            )
            for row in enriched_selection
        ]
        assert baseline_proj["displayed_version_keys"] == enriched_proj[
            "displayed_version_keys"
        ]
        assert baseline_proj["citations"]["2612.83001"]["reason"] == "never_checked"
        assert enriched_proj["citations"]["2612.83001"]["count"] == 0
        assert enriched_proj["citations"]["2612.83001"]["current"] is True
        formatted_baseline = [
            format_jsonl_record(row) for row in baseline_selection
        ]
        formatted_enriched = [
            format_jsonl_record(row) for row in enriched_selection
        ]
        assert formatted_baseline == formatted_enriched
        assert [row["content_tags"] for row in formatted_enriched] == [
            ["A"],
            ["B"],
            ["V0"],
        ]
    finally:
        c0.close()
