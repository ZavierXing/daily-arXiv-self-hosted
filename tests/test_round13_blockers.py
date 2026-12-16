"""Round 13 eligibility visible-state deadlines and oversized preserved JSON tests."""

from __future__ import annotations

import json
from pathlib import Path

from publisher.selection import resolve_selection_context
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.projection import project_date_evidence, resolve_member_evidence
from quality.storage import (
    allocate_fetch_token,
    project_paper_evidence,
    record_arxiv_metadata_observation,
    record_citation_observation,
    record_repository_observation,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from storage.migrate import initialize_database

NOW = 1_765_200_000_000
DATE = "2026-12-01"


def _init(env: dict[str, Path]):
    initialize_database(db_path=env["db_path"], store_dir=env["store_dir"])
    return conn(db_path=env["db_path"], store_dir=env["store_dir"])


def _seed(c, aid: str, *, date: str = DATE, version: int = 1) -> None:
    from storage.schema import dumps_json_strict

    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(arxiv_id) DO UPDATE SET
                   latest_version=MAX(papers.latest_version, excluded.latest_version)""",
            (
                aid,
                date,
                NOW,
                NOW,
                NOW,
                NOW,
                version,
                dumps_json_strict(["cs.LG"]),
                "cs.LG",
                f"https://arxiv.org/abs/{aid}",
                f"https://arxiv.org/pdf/{aid}",
                NOW,
                NOW,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, content_source, title, summary, authors_json,
                   content_hash, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?,?, 'arxiv_api', ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(arxiv_id, version) DO NOTHING""",
            (
                aid,
                version,
                f"Title {aid}",
                f"Summary {aid}",
                dumps_json_strict(["A"]),
                f"hash_{aid}_{version}",
                NOW,
                NOW,
                NOW,
            ),
        )


def test_task6a_visible_unavailable_reasons_and_declaration_deadlines(
    isolated_env: dict[str, Path],
) -> None:
    c = _init(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=1000,
            citation_freshness_ms=1000,
            repository_freshness_ms=500,
            not_indexed_ttl_ms=DAY_MS,
        )
        aid = "2612.22001"
        _seed(c, aid, version=1)
        assert record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            now_ms=NOW,
            comments="Code: https://github.com/Org/One",
            returned_id=f"{aid}v1",
            fetch_token=allocate_fetch_token(c, NOW),
            policy=policy,
        ).accepted
        decl_id = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND version=1 AND repo_key='org/one'
                   ORDER BY declaration_id DESC LIMIT 1""",
                (aid,),
            ).fetchone()[0]
        )
        assoc_id = int(
            c.execute(
                """SELECT association_id FROM quality_repository_associations
                   WHERE arxiv_id=? AND version=1 AND repo_key='org/one'
                     AND ended_at IS NULL""",
                (aid,),
            ).fetchone()[0]
        )

        before = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=NOW + 999, policy=policy
        )
        recorded = before["recorded_publication"]
        assert recorded["state"] == "unavailable"
        assert recorded["unavailable_reason"] == "no_recorded_publication_info"
        assert recorded["next_freshness_deadline"] is None
        assert recorded["freshness_deadline"] == NOW + 1000
        repo = before["repositories"][0]
        assert repo["state"] == "unavailable"
        assert repo["unavailable_reason"] == "never_checked"
        assert repo["next_freshness_deadline"] == NOW + 1000
        assert before["repository_status"]["state"] == "unavailable"
        assert before["repository_status"]["unavailable_reason"] == "never_checked"
        assert before["repository_status"]["next_freshness_deadline"] == NOW + 1000

        for now in (NOW + 1000, NOW + 1001):
            after = project_paper_evidence(
                c, arxiv_id=aid, version=1, now_ms=now, policy=policy
            )
            assert after["recorded_publication"]["state"] == "unavailable"
            assert (
                after["recorded_publication"]["unavailable_reason"]
                == "no_recorded_publication_info"
            )
            assert after["recorded_publication"]["next_freshness_deadline"] is None
            assert after["repositories"][0]["unavailable_reason"] == "declaration_freshness_expired"
            assert after["repositories"][0]["next_freshness_deadline"] is None
            assert after["repository_status"]["unavailable_reason"] == "declaration_freshness_expired"
            assert after["repository_status"]["next_freshness_deadline"] is None

        # An observation that expires before the declaration keeps freshness_expired
        # through the later declaration expiry.
        assert record_repository_observation(
            c,
            repo_key="Org/One",
            now_ms=NOW + 10,
            archived=False,
            stars=1,
            forks=1,
            fetch_token=allocate_fetch_token(c, NOW + 10),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        ).accepted
        at_obs_expiry = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=NOW + 510, policy=policy
        )
        entry = at_obs_expiry["repositories"][0]
        assert entry["state"] == "stale"
        assert entry["unavailable_reason"] == "freshness_expired"
        assert entry["next_freshness_deadline"] is None
        assert at_obs_expiry["repository_status"]["unavailable_reason"] == "freshness_expired"
        after_decl_expiry = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=NOW + 1200, policy=policy
        )
        entry = after_decl_expiry["repositories"][0]
        assert entry["state"] == "stale"
        assert entry["unavailable_reason"] == "freshness_expired"
        assert entry["next_freshness_deadline"] is None
        assert after_decl_expiry["repository_status"]["unavailable_reason"] == "freshness_expired"

        # When declaration expiry happens first, later observation expiry keeps that reason.
        aid2 = "2612.22002"
        _seed(c, aid2, version=1)
        policy2 = FreshnessPolicy(
            arxiv_metadata_freshness_ms=300,
            citation_freshness_ms=300,
            repository_freshness_ms=1000,
            not_indexed_ttl_ms=DAY_MS,
        )
        assert record_arxiv_metadata_observation(
            c,
            arxiv_id=aid2,
            version=1,
            now_ms=NOW,
            comments="Code: https://github.com/Org/Two",
            returned_id=f"{aid2}v1",
            fetch_token=allocate_fetch_token(c, NOW),
            policy=policy2,
        ).accepted
        decl2_id = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND version=1 AND repo_key='org/two'
                   ORDER BY declaration_id DESC LIMIT 1""",
                (aid2,),
            ).fetchone()[0]
        )
        assoc2_id = int(
            c.execute(
                """SELECT association_id FROM quality_repository_associations
                   WHERE arxiv_id=? AND version=1 AND repo_key='org/two'
                     AND ended_at IS NULL""",
                (aid2,),
            ).fetchone()[0]
        )
        assert record_repository_observation(
            c,
            repo_key="Org/Two",
            now_ms=NOW + 10,
            archived=False,
            stars=1,
            forks=1,
            fetch_token=allocate_fetch_token(c, NOW + 10),
            declaration_id=decl2_id,
            association_id=assoc2_id,
            policy=policy2,
        ).accepted
        before_decl = project_paper_evidence(
            c, arxiv_id=aid2, version=1, now_ms=NOW + 299, policy=policy2
        )
        assert before_decl["repositories"][0]["current"] is True
        assert before_decl["repositories"][0]["next_freshness_deadline"] == NOW + 300
        assert before_decl["repository_status"]["next_freshness_deadline"] == NOW + 300
        decl_expired = project_paper_evidence(
            c, arxiv_id=aid2, version=1, now_ms=NOW + 300, policy=policy2
        )
        assert decl_expired["repositories"][0]["state"] == "stale"
        assert (
            decl_expired["repositories"][0]["unavailable_reason"]
            == "declaration_freshness_expired"
        )
        assert decl_expired["repositories"][0]["next_freshness_deadline"] is None
        after_obs = project_paper_evidence(
            c, arxiv_id=aid2, version=1, now_ms=NOW + 1100, policy=policy2
        )
        assert after_obs["repositories"][0]["state"] == "stale"
        assert (
            after_obs["repositories"][0]["unavailable_reason"]
            == "declaration_freshness_expired"
        )
        assert after_obs["repositories"][0]["next_freshness_deadline"] is None
    finally:
        c.close()


def test_task6b_preserved_unquoted_oversized_json_version_number(
    isolated_env: dict[str, Path],
) -> None:
    c = _init(isolated_env)
    try:
        aid = "2612.22011"
        neighbor = "2612.22012"
        _seed(c, aid, version=1)
        _seed(c, neighbor, version=1)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 1,
            fetch_token=allocate_fetch_token(c, NOW + 1),
        ).accepted
        huge = "9" * 5000
        raw_huge = (
            '{"id":"%s","version":%s,"title":"huge"}' % (aid, huge)
        )
        raw_neighbor = json.dumps(
            {"id": neighbor, "version": 1, "title": "neighbor"}
        )
        zh_path = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_Chinese.jsonl"
        zh_bytes = (raw_huge + "\n" + raw_neighbor + "\n").encode("utf-8")
        zh_path.write_bytes(zh_bytes)
        context = resolve_selection_context(
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            decisions=("INCLUDE", "UNCERTAIN"),
            excluded_categories=(),
        )
        projection = project_date_evidence(
            c,
            DATE,
            selection_context=context,
            preserved_files=[zh_path],
            now_ms=NOW + 100,
        )
        assert zh_path.read_bytes() == zh_bytes
        chinese = projection["locale_rows"]["Chinese"]
        assert [row["id"] for row in chinese] == [aid, neighbor]
        huge_row = chinese[0]
        assert huge_row["version"] is None
        assert huge_row["version_unavailable_reason"] == "invalid_explicit_version"
        assert huge_row["version_evidence"] is None
        assert huge_row["citations"]["count"] == 5
        assert huge_row["citations"]["current"] is True
        assert chinese[1]["arxiv_id"] == neighbor
        assert chinese[1]["version"] == 1
        resolver = resolve_member_evidence(
            projection, arxiv_id=aid, version=huge
        )
        assert resolver["version"] is None
        assert resolver["version_unavailable_reason"] == "invalid_explicit_version"
        assert resolver["citations"]["count"] == 5
    finally:
        c.close()
