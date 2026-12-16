"""Round 12 regressions for eligibility deadlines/aggregate and preserved identities."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from publisher.selection import resolve_selection_context
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.models import REPOSITORY_INACCESSIBLE
from quality.projection import project_date_evidence, resolve_member_evidence
from quality.storage import (
    allocate_fetch_token,
    project_paper_evidence,
    record_arxiv_metadata_observation,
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


def _init(env: dict[str, Path]):
    initialize_database(db_path=env["db_path"], store_dir=env["store_dir"])
    return conn(db_path=env["db_path"], store_dir=env["store_dir"])


def _seed(c, aid: str, version: int = 1, date: str = DATE) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(arxiv_id) DO UPDATE SET
                   latest_version=MAX(papers.latest_version, excluded.latest_version),
                   updated_at=excluded.updated_at""",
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
                f"Title {aid} v{version}",
                f"Summary {aid} v{version}",
                dumps_json_strict(["A"]),
                f"hash_{aid}_{version}",
                NOW,
                NOW,
                NOW,
            ),
        )


def _binding(c, aid: str, version: int, repo: str) -> tuple[int, int]:
    decl = int(
        c.execute(
            """SELECT declaration_id FROM quality_repository_declarations
               WHERE arxiv_id=? AND version=? AND repo_key=?
               ORDER BY declaration_id DESC LIMIT 1""",
            (aid, version, repo.lower()),
        ).fetchone()[0]
    )
    assoc = int(
        c.execute(
            """SELECT association_id FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? AND repo_key=? AND ended_at IS NULL
               ORDER BY association_id DESC LIMIT 1""",
            (aid, version, repo.lower()),
        ).fetchone()[0]
    )
    return decl, assoc


def test_preserved_malformed_versions_keep_citations_and_resolver_matches_projection(
    isolated_env: dict[str, Path],
) -> None:
    c = _init(isolated_env)
    try:
        aid = "2612.12001"
        neighbor = "2612.12002"
        _seed(c, aid, 1)
        _seed(c, aid, 2)
        _seed(c, neighbor, 1)
        token = allocate_fetch_token(c, NOW + 1)
        record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 2,
            fetch_token=token,
        )
        huge_int_row = {"id": aid, "version": 9223372036854775808, "title": "huge"}
        huge_str_row = {"id": aid, "version": "9" * 5000, "title": "digits"}
        mismatch_row = {"id": f"{aid}v2", "version": 1, "title": "mismatch"}
        exact_row = {"id": f"{aid}v1", "title": "exact"}
        neighbor_row = {"id": neighbor, "title": "neighbor"}
        zh_path = isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl"
        zh_bytes = (
            "\n".join(
                json.dumps(row, ensure_ascii=False)
                for row in (
                    huge_int_row,
                    huge_str_row,
                    mismatch_row,
                    exact_row,
                    neighbor_row,
                )
            )
        ).encode("utf-8")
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
        chinese_rows = projection["locale_rows"]["Chinese"]
        assert [row["id"] for row in chinese_rows] == [
            aid,
            aid,
            f"{aid}v2",
            f"{aid}v1",
            neighbor,
        ]
        assert chinese_rows[0]["version_unavailable_reason"] == "invalid_explicit_version"
        assert chinese_rows[0]["citations"]["count"] == 5
        assert chinese_rows[0]["version_evidence"] is None
        assert chinese_rows[1]["version_unavailable_reason"] == "invalid_explicit_version"
        assert chinese_rows[1]["citations"]["count"] == 5
        assert chinese_rows[2]["version_unavailable_reason"] == "conflicting_version_identity"
        assert chinese_rows[2]["citations"]["count"] == 5
        assert chinese_rows[2]["version_evidence"] is None
        assert chinese_rows[3]["version"] == 1
        assert chinese_rows[3]["version_available"] is True
        assert chinese_rows[3]["version_key"] == f"{aid}@1"
        assert chinese_rows[3]["version_evidence"]["version"] == 1
        assert chinese_rows[3]["citations"]["count"] == 5
        assert chinese_rows[4]["arxiv_id"] == neighbor
        assert chinese_rows[4]["version_unavailable_reason"] == "no_explicit_version"

        invalid_resolver = resolve_member_evidence(
            projection, arxiv_id=f"{aid}v2", version=1
        )
        assert invalid_resolver["version"] is None
        assert invalid_resolver["version_evidence"] is None
        assert (
            invalid_resolver["version_unavailable_reason"]
            == "conflicting_version_identity"
        )
        assert invalid_resolver["citations"]["count"] == 5
        huge_resolver = resolve_member_evidence(
            projection, arxiv_id=aid, version=9223372036854775808
        )
        assert huge_resolver["version_unavailable_reason"] == "invalid_explicit_version"
        huge_str_resolver = resolve_member_evidence(
            projection, arxiv_id=aid, version="9" * 5000
        )
        assert huge_str_resolver["version_unavailable_reason"] == "invalid_explicit_version"
        exact_resolver = resolve_member_evidence(
            projection, arxiv_id=f"{aid}v1"
        )
        assert exact_resolver["version_available"] is True
        assert exact_resolver["version_key"] == f"{aid}@1"
        assert exact_resolver["version_evidence"]["version"] == 1
        assert exact_resolver["citations"]["count"] == 5
    finally:
        c.close()


def test_eligibility_next_deadline_tracks_future_transitions_and_definitive_aggregate(
    isolated_env: dict[str, Path],
) -> None:
    c = _init(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=110,
            not_indexed_ttl_ms=DAY_MS,
        )
        aid = "2612.12011"
        _seed(c, aid, 1)
        base_now = NOW + 1000
        token_meta = allocate_fetch_token(c, base_now)
        obs = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            now_ms=base_now,
            comments=(
                "Code: https://github.com/Org/First "
                "and https://github.com/Org/Second"
            ),
            returned_id=f"{aid}v1",
            fetch_token=token_meta,
        )
        assert obs.accepted is True
        decl_first, assoc_first = _binding(c, aid, 1, "Org/First")
        decl_second, assoc_second = _binding(c, aid, 1, "Org/Second")
        token_first = allocate_fetch_token(c, base_now + 1)
        assert record_repository_observation(
            c,
            repo_key="Org/First",
            now_ms=base_now,
            stars=1,
            fetch_token=token_first,
            declaration_id=decl_first,
            association_id=assoc_first,
        ).accepted
        token_second = allocate_fetch_token(c, base_now + 71)
        assert record_repository_observation(
            c,
            repo_key="Org/Second",
            now_ms=base_now + 70,
            stars=2,
            fetch_token=token_second,
            declaration_id=decl_second,
            association_id=assoc_second,
        ).accepted

        before = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=base_now + 109, policy=policy
        )
        before_by = {entry["repo_key"]: entry for entry in before["repositories"]}
        assert before["repository_status"]["state"] == "current"
        assert before["repository_status"]["next_freshness_deadline"] == base_now + 110
        assert before_by["org/first"]["current"] is True
        assert before_by["org/first"]["freshness_deadline"] == base_now + 110
        assert before_by["org/first"]["next_freshness_deadline"] == base_now + 110
        assert before_by["org/second"]["next_freshness_deadline"] == base_now + 180

        at_first = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=base_now + 110, policy=policy
        )
        at_by = {entry["repo_key"]: entry for entry in at_first["repositories"]}
        assert at_by["org/first"]["state"] == "stale"
        assert at_by["org/first"]["freshness_deadline"] == base_now + 110
        assert at_by["org/first"]["next_freshness_deadline"] is None
        assert at_by["org/second"]["current"] is True
        assert at_first["repository_status"]["state"] == "current"
        assert at_first["repository_status"]["next_freshness_deadline"] == base_now + 180

        after_first = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=base_now + 111, policy=policy
        )
        assert after_first["repository_status"]["next_freshness_deadline"] == base_now + 180
        final = project_paper_evidence(
            c, arxiv_id=aid, version=1, now_ms=base_now + 180, policy=policy
        )
        assert final["repository_status"]["state"] == "stale"
        assert final["repository_status"]["next_freshness_deadline"] is None
        assert all(
            entry["next_freshness_deadline"] is None
            for entry in final["repositories"]
        )

        # Definitive inaccessible open repositories remain inaccessible through metadata expiry.
        aid_def = "2612.12012"
        _seed(c, aid_def, 1)
        token_def_meta = allocate_fetch_token(c, base_now)
        assert record_arxiv_metadata_observation(
            c,
            arxiv_id=aid_def,
            version=1,
            now_ms=base_now,
            comments=(
                "Code: https://github.com/Org/DefOne "
                "and https://github.com/Org/DefTwo"
            ),
            returned_id=f"{aid_def}v1",
            fetch_token=token_def_meta,
        ).accepted
        def_policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=500,
            citation_freshness_ms=500,
            repository_freshness_ms=5000,
            not_indexed_ttl_ms=DAY_MS,
        )
        for repo_key in ("Org/DefOne", "Org/DefTwo"):
            decl, assoc = _binding(c, aid_def, 1, repo_key)
            obs_res = record_repository_observation(
                c,
                repo_key=repo_key,
                now_ms=base_now + 10,
                stars=3,
                fetch_token=allocate_fetch_token(c, base_now + 10),
                declaration_id=decl,
                association_id=assoc,
            )
            assert obs_res.accepted is True
            attempt = record_repository_attempt(
                c,
                repo_key=repo_key,
                outcome=REPOSITORY_INACCESSIBLE,
                now_ms=base_now + 20,
                error_class="private_or_missing",
                fetch_token=allocate_fetch_token(c, base_now + 20),
                declaration_id=decl,
                association_id=assoc,
                policy=def_policy,
            )
            assert attempt.accepted is True
        during = project_paper_evidence(
            c, arxiv_id=aid_def, version=1, now_ms=base_now + 100, policy=def_policy
        )
        assert during["repository_status"]["state"] == "inaccessible"
        after_ttl = project_paper_evidence(
            c, arxiv_id=aid_def, version=1, now_ms=base_now + 1000, policy=def_policy
        )
        assert all(
            entry["state"] == "inaccessible"
            for entry in after_ttl["repositories"]
        )
        assert after_ttl["repository_status"]["state"] == "inaccessible"
        assert after_ttl["repository_status"]["unavailable_reason"] == "repository_inaccessible"
        assert after_ttl["repository_status"]["next_freshness_deadline"] is None

        # Mixed stale/inaccessible stays inaccessible while enabled declarations remain.
        decl_one, assoc_one = _binding(c, aid_def, 1, "Org/DefOne")
        assert record_repository_observation(
            c,
            repo_key="Org/DefOne",
            now_ms=base_now + 1020,
            stars=7,
            fetch_token=allocate_fetch_token(c, base_now + 1020),
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=def_policy,
        ).accepted
        mixed = project_paper_evidence(
            c, arxiv_id=aid_def, version=1, now_ms=base_now + 1030, policy=def_policy
        )
        mixed_by = {entry["repo_key"]: entry for entry in mixed["repositories"]}
        assert mixed_by["org/defone"]["state"] == "stale"
        assert mixed_by["org/deftwo"]["state"] == "inaccessible"
        assert mixed["repository_status"]["state"] == "inaccessible"
        assert mixed["repository_status"]["unavailable_reason"] == "repository_inaccessible"
        assert mixed_by["org/defone"]["history"][0]["stars"] == 7
        assert mixed_by["org/defone"]["history"][1]["stars"] == 3

        # Successful metadata removal retains the removal reason and dated history.
        assert record_arxiv_metadata_observation(
            c,
            arxiv_id=aid_def,
            version=1,
            now_ms=base_now + 1100,
            comments="No links now",
            returned_id=f"{aid_def}v1",
            fetch_token=allocate_fetch_token(c, base_now + 1100),
            policy=def_policy,
        ).accepted
        removed = project_paper_evidence(
            c, arxiv_id=aid_def, version=1, now_ms=base_now + 1110, policy=def_policy
        )
        assert removed["repositories"] == []
        assert removed["repository_status"]["state"] == "unavailable"
        assert removed["repository_status"]["unavailable_reason"] == "declaration_removed"
        assert removed["repository_status"]["reason"] == "declaration_removed"
        assert removed["repository_status"]["declaration_history"]
    finally:
        c.close()
