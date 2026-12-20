"""Offline tests for task12 pre-gate collector target decoupling."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

import test_authorization_manifest as auth_base
from _producer_shared import _atom_entry_xml, _atom_feed_xml, _make_atom_client
from acquisition.arxiv import ArxivAttemptConfig
from acquisition.github import GitHubConfig
from acquisition.transport import HttpResponse
from publisher.curated import (
    CuratedPublicationConfig,
    load_curated_repository_evidence,
)
from publisher.publisher import rebuild_all_from_db
from publisher.selection import (
    iter_pre_gate_evidence_records,
    resolve_selection_context,
)
from quality.collector import CollectorConfig, CollectorError, run_quality_collection
from quality.collector_schedule import (
    build_family_selection,
    load_family_state,
    page_pre_gate_targets,
)
from quality.identity import (
    AnalysisCandidate,
    curated_publishable,
    metadata_observation_fingerprint,
)
from quality.identity_storage import record_identity_observation
from quality.projection import project_paper_evidence_snapshot
from quality.registry import load_registry_bundle
from quality.targets import (
    TARGET_POLICY_DISPLAYED,
    TARGET_POLICY_PRE_GATE,
    TargetSetError,
    build_pre_gate_target_set,
    build_target_set,
    deserialize_target_set,
    load_target_set,
    persist_target_set,
    serialize_target_set,
)
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import compute_content_hash, dumps_json_strict

REPO_ROOT = Path(__file__).resolve().parent.parent
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
REGISTRY = load_registry_bundle(REGISTRY_PATH)
PROFILE = "current"
DATE = "2026-12-10"
NOW = 2_000_000
T0 = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)


def _new_env(tmp_path: Path, name: str) -> dict[str, Path]:
    root = tmp_path / name
    root.mkdir(parents=True)
    store = root / "var"
    store.mkdir()
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    data = root / "data"
    assets = root / "assets"
    data.mkdir()
    assets.mkdir()
    return {
        "root": root,
        "store": store,
        "db_path": db_path,
        "data": data,
        "assets": assets,
    }


def _open(env: dict[str, Path]) -> sqlite3.Connection:
    return conn(db_path=env["db_path"], store_dir=env["store"])


def _seed_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    paper_date: str = DATE,
    title: str | None = None,
    summary: str | None = None,
    authors: list[str] | None = None,
) -> None:
    title = title or f"Title {arxiv_id}"
    summary = summary or f"Summary {arxiv_id}"
    authors = authors or ["Alice Researcher"]
    content_hash = compute_content_hash(title, summary, authors)
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?, ?, 1000, 1000, 1000, 1000, ?,
                         '["cs.LG"]', 'cs.LG', ?, ?, 1000, 1000)""",
            (
                arxiv_id,
                paper_date,
                version,
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at,
                   first_seen_at
               ) VALUES (?, ?, ?, ?, ?, ?, 'arxiv_api', 1000, 1000, 1000)""",
            (
                arxiv_id,
                version,
                title,
                summary,
                json.dumps(authors),
                content_hash,
            ),
        )


def _add_analysis(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    profile: str = PROFILE,
    decision: str = "INCLUDE",
    relevance: int = 8,
    updated_at: int = 1000,
) -> None:
    payload = {
        "tldr": "t",
        "motivation": "m",
        "method": "me",
        "result": "r",
        "conclusion": "c",
        "topic": "sys",
        "relevance_reason": "fits",
        "deep": False,
        "trend_tags": [],
        "content_tags": [],
    }
    with write_tx(c):
        c.execute(
            """INSERT INTO analysis_results (
                   arxiv_id, version, analysis_profile, input_hash, prompt_version,
                   decision, relevance, payload_json, created_at, updated_at
               ) VALUES (?, ?, ?, 'ih', 'pv', ?, ?, ?, ?, ?)""",
            (
                arxiv_id,
                version,
                profile,
                decision,
                relevance,
                json.dumps(payload),
                updated_at,
                updated_at,
            ),
        )


def _atom_responder(
    papers: dict[str, dict[str, Any]],
) -> Any:
    def responder(url: str) -> tuple[int, bytes]:
        query = parse_qs(urlparse(url).query)
        requested = query.get("id_list", [""])[0]
        entries = []
        for raw_id in [part for part in requested.split(",") if part]:
            base, version_text = raw_id.rsplit("v", 1)
            version = int(version_text)
            info = papers[base]
            entries.append(
                _atom_entry_xml(
                    f"{base}v{version}",
                    info["title"],
                    info["summary"],
                    ["cs.LG"],
                    T0,
                    T0,
                    authors=info.get("authors", ["Alice Researcher"]),
                    comment=info.get("comment"),
                ).replace(
                    f"http://arxiv.org/abs/{base}v{version}",
                    f"https://arxiv.org/abs/{base}v{version}",
                )
            )
        return 200, _atom_feed_xml(
            total_results=len(entries),
            start_index=0,
            items_per_page=max(1, len(entries)),
            entries_xml=entries,
        )

    return responder


def _github_transport(request: Any, timeout_ms: int) -> HttpResponse:
    del timeout_ms
    repo = str(request.path).rsplit("/repos/", 1)[-1]
    payload = {
        "full_name": repo,
        "private": False,
        "visibility": "public",
        "archived": False,
        "stargazers_count": 10,
        "forks_count": 2,
        "pushed_at": "2026-12-01T00:00:00Z",
    }
    return HttpResponse(
        status=200,
        headers={"Content-Type": "application/json"},
        body=json.dumps(payload).encode("utf-8"),
    )


def _config(run_id: str, *, target_policy: str, repo_budget: int) -> CollectorConfig:
    return CollectorConfig(
        enabled=True,
        run_id=run_id,
        max_claims=100,
        arxiv_budget=50,
        repository_budget=repo_budget,
        target_policy=target_policy,
        arxiv_config=ArxivAttemptConfig(
            spacing_ms=0,
            timeout_ms=1000,
            poll_interval_ms=5,
        ),
        github_config=GitHubConfig(token=None),
    )


def test_pre_gate_and_displayed_selection_decoupled_under_curated_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUALITY_CURATED_ONLY", "1")
    monkeypatch.setenv("QUALITY_RANKING_REGISTRY_DIR", str(REGISTRY_PATH))
    env = _new_env(tmp_path, "selection_decoupling")
    c = _open(env)
    try:
        papers: dict[str, dict[str, Any]] = {}
        # Eight analyzed INCLUDE winners spanning task5 archetypes; none have
        # identity/quality observations, so curated selection would exclude all.
        archetypes = [
            ("2605.80001", "Tri Dao", None),
            ("2605.80002", "Wei-Ming Chen", None),
            ("2605.80003", "Jane Researcher", None),
            ("2605.80004", "Institution Only Author", None),
            ("2605.80005", "Tri Dao", None),
            ("2605.80006", "URL Only Author", "Code: https://github.com/Dao-AILab/flash-attention"),
            ("2605.80007", "Missing Work Author", None),
            ("2605.80008", "Conflicting Work Author", None),
        ]
        for arxiv_id, author, comment in archetypes:
            summary = f"Summary {arxiv_id}"
            _seed_paper(
                c,
                arxiv_id,
                title=f"Title {arxiv_id}",
                summary=summary,
                authors=[author],
            )
            _add_analysis(c, arxiv_id, decision="INCLUDE")
            papers[arxiv_id] = {
                "title": f"Title {arxiv_id}",
                "summary": summary,
                "authors": [author],
                "comment": comment,
            }
        # EXCLUDE analyzed paper and unanalyzed PENDING paper.
        _seed_paper(
            c,
            "2605.80009",
            title="Title 2605.80009",
            summary="Summary 2605.80009",
            authors=["Pending Author"],
        )
        papers["2605.80009"] = {
            "title": "Title 2605.80009",
            "summary": "Summary 2605.80009",
            "authors": ["Pending Author"],
            "comment": None,
        }
        _seed_paper(
            c,
            "2605.80010",
            title="Title 2605.80010",
            summary="Summary 2605.80010",
            authors=["Excluded Author"],
        )
        _add_analysis(c, "2605.80010", decision="EXCLUDE")
        papers["2605.80010"] = {
            "title": "Title 2605.80010",
            "summary": "Summary 2605.80010",
            "authors": ["Excluded Author"],
            "comment": None,
        }
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )
        displayed_ids = [f"2605.800{i:02d}" for i in range(1, 9)]
        all_ids = [f"2605.800{i:02d}" for i in range(1, 11)]
        displayed = build_target_set(c, context, paper_date=DATE, policy="displayed")
        assert displayed.mode == "displayed"
        assert [item.arxiv_id for item in displayed.targets] == displayed_ids
        assert all(item.outcome == "displayed" for item in displayed.targets)

        pre_gate = build_target_set(c, context, paper_date=DATE, policy="pre_gate")
        assert pre_gate.mode == "pre_gate"
        assert [item.arxiv_id for item in pre_gate.targets] == all_ids
        assert all(item.outcome == "pre_gate" for item in pre_gate.targets)
        assert all(item.source == "pre_gate" for item in pre_gate.targets)
        assert all(item.paper_scoped and item.version_scoped for item in pre_gate.targets)

        records = list(iter_pre_gate_evidence_records(c, context, paper_date=DATE))
        assert [record["arxiv_id"] for record in records] == all_ids
        assert all("relevance" not in record for record in records)

        # Explicit mode preserves displayed/stored_not_displayed/no-display behavior.
        explicit = build_target_set(
            c,
            context,
            targets=["2605.80002", "2605.80009@1"],
        )
        assert explicit.mode == "explicit"
        assert [(t.arxiv_id, t.outcome) for t in explicit.targets] == [
            ("2605.80002", "displayed"),
            ("2605.80009", "stored_not_displayed"),
        ]

        # Paging traverses every retained paper deterministically and resumes.
        seen: list[str] = []
        cursor = None
        pages = 0
        while True:
            pages += 1
            page, cursor, has_more = page_pre_gate_targets(
                c, context, cursor=cursor, limit=3, paper_date=DATE
            )
            assert page.mode == "pre_gate"
            assert len(page.targets) <= 3
            seen.extend(item.arxiv_id for item in page.targets)
            persisted = load_target_set(c)
            assert persisted is not None and persisted.mode == "pre_gate"
            assert [item.arxiv_id for item in persisted.targets] == [
                item.arxiv_id for item in page.targets
            ]
            if not has_more:
                break
        assert pages == 4
        assert seen == all_ids
        assert len(seen) == len(set(seen))

        # Displayed collection executes arxiv handlers offline despite curated env.
        client_displayed, adapter_displayed = _make_atom_client(
            _atom_responder(papers), page_size=50
        )
        report_displayed = run_quality_collection(
            c,
            config=_config(
                "displayed-run",
                target_policy=TARGET_POLICY_DISPLAYED,
                repo_budget=0,
            ),
            store_dir=env["store"],
            context=context,
            paper_date=DATE,
            arxiv_client=client_displayed,
            now_ms=NOW,
        )
        assert report_displayed["selector"]["mode"] == "displayed"
        assert report_displayed["target_set_count"] == len(displayed_ids)
        assert len(adapter_displayed.urls) >= len(displayed_ids)

        # Pre-gate collection includes PENDING and EXCLUDE papers and executes
        # both arXiv and GitHub handlers through offline mocked transports.
        client_pre, adapter_pre = _make_atom_client(
            _atom_responder(papers), page_size=50
        )
        report_pre = run_quality_collection(
            c,
            config=_config(
                "pre-gate-run",
                target_policy=TARGET_POLICY_PRE_GATE,
                repo_budget=20,
            ),
            store_dir=env["store"],
            context=context,
            paper_date=DATE,
            arxiv_client=client_pre,
            transports={"github": _github_transport},
            now_ms=NOW + 1000,
        )
        assert report_pre["selector"]["mode"] == "pre_gate"
        assert report_pre["target_set_count"] == len(all_ids)
        # The PENDING and EXCLUDE papers had no prior metadata and were fetched.
        fetched = {
            raw_id
            for url in adapter_pre.urls
            for raw_id in parse_qs(urlparse(url).query).get("id_list", [""])[0].split(",")
        }
        assert "2605.80009v1" in fetched
        assert "2605.80010v1" in fetched
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='dao-ailab/flash-attention'"
        ).fetchone()[0] >= 1
        repo_row = c.execute(
            """SELECT fact_provenance, archived FROM quality_repository_observations
               WHERE repo_key='dao-ailab/flash-attention' LIMIT 1"""
        ).fetchone()
        assert repo_row is not None
        assert repo_row["fact_provenance"] == "verified_exact"
        assert int(repo_row["archived"]) == 0
    finally:
        c.close()


def test_curated_publication_needs_no_collector_repository_evidence(
    tmp_path: Path,
) -> None:
    root = tmp_path / "no_repo"
    root.mkdir()
    data = root / "data"
    assets = root / "assets"
    data.mkdir()
    assets.mkdir()
    c, db_path, store = auth_base.open_store(tmp_path, "no_repo_store")
    try:
        seeded = auth_base.seed_paper(c, "2605.80501", fetch_token=1)
        payload = {
            "tldr": "t",
            "motivation": "m",
            "method": "me",
            "result": "r",
            "conclusion": "c",
            "topic": "sys",
            "relevance_reason": "fits",
            "deep": False,
            "trend_tags": [],
            "content_tags": [],
        }
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_results (
                       arxiv_id, version, analysis_profile, input_hash,
                       prompt_version, decision, relevance, payload_json,
                       created_at, updated_at
                   ) VALUES (?, 1, ?, 'ih', 'pv', 'INCLUDE', 8, ?, 1000, 1000)""",
                (seeded.arxiv_id, PROFILE, json.dumps(payload)),
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id=?",
            (seeded.arxiv_id,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations"
        ).fetchone()[0] == 0
    finally:
        c.close()
    rebuild_all_from_db(
        db_path=db_path,
        store_dir=store,
        data_dir=data,
        assets_dir=assets,
        current_profile=PROFILE,
        legacy_profiles=[],
        now_ms=NOW,
        curated_only=True,
        registry_path=REGISTRY_PATH,
    )
    lines = (
        data / f"{DATE}_AI_enhanced_English.jsonl"
    ).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["id"] == "2605.80501"
    assert record["curated"] is True
    code = record["quality_components"]["code_reproducibility"]
    assert code["state"] == "unknown"
    assert code["contribution"] == 0.0


def _evidence_payload(
    conn_obj: sqlite3.Connection,
    arxiv_id: str,
    *,
    author: str,
    author_id: str,
    observations: list[dict[str, Any]],
    outcome_status: str = "found",
    outcome_reason: str | None = None,
) -> dict[str, Any]:
    from quality.authorization import load_current_verified_metadata

    metadata = load_current_verified_metadata(
        conn_obj, arxiv_id, 1, as_of_ms=NOW * 10
    )
    assert metadata is not None
    return {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_observation_fingerprint": metadata_observation_fingerprint(metadata),
        "metadata_observation_id": metadata.observation_id,
        "metadata_doi": metadata.doi,
        "requested_arxiv_id": arxiv_id,
        "requested_version": 1,
        "requested_doi": auth_base.canonical_arxiv_doi(arxiv_id),
        "outcome_status": outcome_status,
        "outcome_reason": outcome_reason,
        "observations": observations,
    }


def test_declared_url_vs_verified_observation_and_url_only_not_curated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUALITY_CURATED_ONLY", "1")
    monkeypatch.setenv("QUALITY_RANKING_REGISTRY_DIR", str(REGISTRY_PATH))
    env = _new_env(tmp_path, "declared_vs_observed")
    repo_url = "https://github.com/Dao-AILab/flash-attention"
    papers = {
        "2605.81001": {
            "title": "Verified Repo Paper",
            "summary": "Systems paper.",
            "authors": ["Tri Dao"],
            "comment": f"Code: {repo_url}",
        },
        "2605.81002": {
            "title": "URL Only Paper",
            "summary": f"URL only {repo_url}",
            "authors": ["Unknown Author"],
            "comment": f"Code: {repo_url}",
        },
    }
    c = _open(env)
    try:
        for arxiv_id, info in papers.items():
            _seed_paper(
                c,
                arxiv_id,
                title=info["title"],
                summary=info["summary"],
                authors=info["authors"],
            )
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )
        client1, _adapter1 = _make_atom_client(_atom_responder(papers), page_size=10)
        run_quality_collection(
            c,
            config=_config(
                "pass1",
                target_policy=TARGET_POLICY_PRE_GATE,
                repo_budget=0,
            ),
            store_dir=env["store"],
            context=context,
            paper_date=DATE,
            arxiv_client=client1,
            now_ms=1_000_000,
        )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations"
        ).fetchone()[0] == 0
        snapshot = project_paper_evidence_snapshot(
            c, arxiv_id="2605.81001", version=1, now_ms=NOW
        )
        assert not any(
            entry.get("state") == "accessible"
            for entry in snapshot.get("repositories", [])
        )
        declared = load_curated_repository_evidence(
            c,
            arxiv_id="2605.81001",
            version=1,
            registry=REGISTRY,
            as_of_ms=NOW,
        )
        assert declared
        assert all(
            item.state == "declared" and item.verified is False for item in declared
        )
        from quality.authorization import load_current_verified_metadata

        url_meta = load_current_verified_metadata(
            c, "2605.81002", 1, as_of_ms=NOW
        )
        assert url_meta is not None
        candidate = AnalysisCandidate(
            arxiv_id="2605.81002",
            version=1,
            analysis_profile=PROFILE,
            decision="INCLUDE",
            relevance=8,
            updated_at=2000,
        )
        assert (
            curated_publishable(
                candidate,
                url_meta,
                REGISTRY,
                (),
                decisions=("INCLUDE",),
                current_profile=PROFILE,
                legacy_profiles=(),
                evidence_cutoff_ms=NOW,
            )
            is False
        )

        # Insert verified identity evidence bound to pass-1 metadata for paper 1.
        work = {
            "provider": "openalex",
            "work_id": "W81001",
            "arxiv_id": "2605.81001",
            "version": 1,
            "title": "Verified Repo Paper",
            "authors": [
                {
                    "name": "Tri Dao",
                    "author_id": "A1001",
                    "collective": False,
                    "institutions": [
                        {"openalex_id": "I1003", "name": "Princeton University"}
                    ],
                    "raw_affiliations": ["Princeton University"],
                }
            ],
            "linked_dois": [auth_base.canonical_arxiv_doi("2605.81001")],
            "doi": auth_base.canonical_arxiv_doi("2605.81001"),
            "authors_truncated": False,
        }
        payload = _evidence_payload(
            c, "2605.81001", author="Tri Dao", author_id="A1001", observations=[work]
        )
        record_identity_observation(
            c,
            arxiv_id="2605.81001",
            version=1,
            provider="openalex",
            fetch_token=500,
            observed_at=1_100_000,
            source="openalex",
            source_version="openalex_work_v1",
            identity_provenance="verified_exact",
            normalized_payload=payload,
        )

        # Pass 2: GitHub returns accessible public repository.
        client2, _adapter2 = _make_atom_client(_atom_responder(papers), page_size=10)
        run_quality_collection(
            c,
            config=_config(
                "pass2",
                target_policy=TARGET_POLICY_PRE_GATE,
                repo_budget=10,
            ),
            store_dir=env["store"],
            context=context,
            paper_date=DATE,
            arxiv_client=client2,
            transports={"github": _github_transport},
            now_ms=1_100_001,
        )
        obs_count = c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations"
        ).fetchone()[0]
        assert obs_count >= 1
        verified_evidence = load_curated_repository_evidence(
            c,
            arxiv_id="2605.81001",
            version=1,
            registry=REGISTRY,
            as_of_ms=NOW,
        )
        assert any(
            item.state == "accessible"
            and item.verified is True
            and item.project_id == "flash-attention"
            for item in verified_evidence
        )
        # URL-only paper still fails curated_publishable after observation exists.
        assert (
            curated_publishable(
                candidate,
                url_meta,
                REGISTRY,
                (),
                decisions=("INCLUDE",),
                current_profile=PROFILE,
                legacy_profiles=(),
                evidence_cutoff_ms=NOW,
            )
            is False
        )
        _add_analysis(c, "2605.81001")
        _add_analysis(c, "2605.81002")
    finally:
        c.close()
    rebuild_all_from_db(
        db_path=env["db_path"],
        store_dir=env["store"],
        data_dir=env["data"],
        assets_dir=env["assets"],
        current_profile=PROFILE,
        legacy_profiles=[],
        now_ms=NOW * 2,
        curated_only=True,
        registry_path=REGISTRY_PATH,
    )
    lines = (
        env["data"] / f"{DATE}_AI_enhanced_English.jsonl"
    ).read_text(encoding="utf-8").splitlines()
    records = [json.loads(line) for line in lines]
    assert [record["id"] for record in records] == ["2605.81001"]
    code = records[0]["quality_components"]["code_reproducibility"]
    assert code["state"] == "known"
    assert code["value"] == 1.0
    assert code["contribution"] == 10.0


def test_collector_policy_negative_validation_and_corrupt_pre_gate_state(
    tmp_path: Path,
) -> None:
    env = _new_env(tmp_path, "negative")
    c = _open(env)
    try:
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )
        with pytest.raises(TargetSetError):
            build_target_set(c, context, policy="curated")
        with pytest.raises(TargetSetError):
            build_target_set(c, context, policy="unknown")
        with pytest.raises(TargetSetError):
            build_target_set(
                c,
                context,
                targets=["2605.82001"],
                policy="pre_gate",
            )
        with pytest.raises(TargetSetError):
            build_family_selection(
                c, "fam", now_ms=NOW, policy="curated"
            )
        with pytest.raises(TargetSetError):
            build_family_selection(
                c, "fam", now_ms=NOW, force_policy="curated"
            )
        with pytest.raises(CollectorError):
            CollectorConfig(target_policy="curated")
        with pytest.raises(CollectorError):
            CollectorConfig.from_env(
                {"QUALITY_COLLECTOR_TARGET_POLICY": "curated"}
            )
        with pytest.raises(CollectorError):
            CollectorConfig.from_env(
                {"QUALITY_COLLECTOR_TARGET_POLICY": "bogus"}
            )
        cfg = CollectorConfig(
            enabled=True,
            run_id="neg",
            target_policy="displayed",
        )
        with pytest.raises(CollectorError):
            run_quality_collection(
                c,
                config=cfg,
                context=context,
                target_policy="curated",
                now_ms=NOW,
            )
        with pytest.raises(CollectorError):
            run_quality_collection(
                c,
                config=cfg,
                context=context,
                targets=["2605.82001"],
                target_policy="pre_gate",
                now_ms=NOW,
            )

        valid = build_pre_gate_target_set(
            [
                {
                    "arxiv_id": "2605.82001",
                    "version": 1,
                    "paper_date": DATE,
                }
            ]
        )
        snap = serialize_target_set(valid)
        for field_name, value in (
            ("displayed_version", 1),
            ("requested_version", 1),
            ("outcome", "displayed"),
        ):
            corrupted = json.loads(json.dumps(snap))
            corrupted["targets"][0][field_name] = value
            with pytest.raises(TargetSetError):
                deserialize_target_set(corrupted)

        for field_name, value in (
            ("displayed_version", 1),
            ("requested_version", 1),
            ("outcome", "displayed"),
        ):
            persist_target_set(c, valid)
            with write_tx(c):
                row = c.execute(
                    "SELECT value FROM schema_meta WHERE key='quality_target_set_v1:target:000000'"
                ).fetchone()
                raw = json.loads(str(row["value"]))
                raw[field_name] = value
                c.execute(
                    "UPDATE schema_meta SET value=? WHERE key='quality_target_set_v1:target:000000'",
                    (dumps_json_strict(raw),),
                )
            with pytest.raises(TargetSetError):
                load_target_set(c)
    finally:
        c.close()


def test_collector_selection_modules_static_decoupling() -> None:
    sources = {
        path: (REPO_ROOT / path).read_text(encoding="utf-8")
        for path in (
            "publisher/selection.py",
            "quality/targets.py",
            "quality/collector_schedule.py",
            "quality/collector.py",
        )
    }
    for path, text in sources.items():
        assert "publisher.curated" not in text, path
        assert "QUALITY_CURATED_ONLY" not in text, path
        assert "curated_publishable" not in text, path


def test_collector_resumes_unfinished_explicit_under_pre_gate_then_falls_back(
    tmp_path: Path,
) -> None:
    env = _new_env(tmp_path, "resume_explicit_pre_gate")
    repo_url = "https://github.com/Dao-AILab/flash-attention"
    papers = {
        "2605.83001": {
            "title": "Resume Explicit",
            "summary": "Systems paper.",
            "authors": ["Tri Dao"],
            "comment": f"Code: {repo_url}",
        }
    }
    c = _open(env)
    try:
        _seed_paper(
            c,
            "2605.83001",
            title="Resume Explicit",
            summary="Systems paper.",
            authors=["Tri Dao"],
        )
        _add_analysis(c, "2605.83001", decision="INCLUDE")
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )
        cfg = _config(
            "fam-explicit",
            target_policy=TARGET_POLICY_PRE_GATE,
            repo_budget=10,
        )
        cfg.max_claims = 1
        client1, _adapter1 = _make_atom_client(_atom_responder(papers), page_size=5)
        rep1 = run_quality_collection(
            c,
            config=cfg,
            store_dir=env["store"],
            context=context,
            targets=["2605.83001"],
            arxiv_client=client1,
            transports={"github": _github_transport},
            now_ms=NOW,
        )
        assert rep1["selector"]["mode"] == "explicit"
        assert rep1["resumed_target_set"] is False
        assert rep1["backlog"]["remaining_items"] == 1
        state = load_family_state(c, "fam-explicit")
        assert state is not None
        assert state["selector"]["mode"] == "explicit"

        client2, _adapter2 = _make_atom_client(_atom_responder(papers), page_size=5)
        rep2 = run_quality_collection(
            c,
            config=cfg,
            store_dir=env["store"],
            context=context,
            arxiv_client=client2,
            transports={"github": _github_transport},
            now_ms=NOW + 10,
        )
        assert rep2["selector"]["mode"] == "explicit"
        assert rep2["resumed_target_set"] is True
        assert rep2["backlog"]["remaining_items"] == 0

        client3, _adapter3 = _make_atom_client(_atom_responder(papers), page_size=5)
        rep3 = run_quality_collection(
            c,
            config=cfg,
            store_dir=env["store"],
            context=context,
            arxiv_client=client3,
            transports={"github": _github_transport},
            now_ms=NOW + 20,
        )
        assert rep3["selector"]["mode"] == "pre_gate"
        assert rep3["target_mode"] == "pre_gate"
        state3 = load_family_state(c, "fam-explicit")
        assert state3 is not None and state3["selector"]["mode"] == "pre_gate"
    finally:
        c.close()


def test_collector_policy_switches_both_directions_and_one_off_pre_gate(
    tmp_path: Path,
) -> None:
    env = _new_env(tmp_path, "policy_switches")
    papers = {
        "2605.83101": {
            "title": "Policy Switch Paper",
            "summary": "Summary.",
            "authors": ["Alice Researcher"],
            "comment": None,
        }
    }
    c = _open(env)
    try:
        _seed_paper(
            c,
            "2605.83101",
            title="Policy Switch Paper",
            summary="Summary.",
            authors=["Alice Researcher"],
        )
        _add_analysis(c, "2605.83101", decision="INCLUDE")
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )

        def run_pass(
            run_id: str,
            policy: str,
            *,
            target_policy: str | None = None,
            now: int,
        ) -> dict[str, Any]:
            client, _adapter = _make_atom_client(
                _atom_responder(papers), page_size=5
            )
            return run_quality_collection(
                c,
                config=_config(
                    run_id,
                    target_policy=policy,
                    repo_budget=0,
                ),
                store_dir=env["store"],
                context=context,
                target_policy=target_policy,
                arxiv_client=client,
                now_ms=now,
            )

        # displayed -> pre_gate -> displayed on the same run_id.
        rep_a = run_pass("fam-switch", TARGET_POLICY_DISPLAYED, now=NOW)
        assert rep_a["selector"]["mode"] == "displayed"
        rep_b = run_pass("fam-switch", TARGET_POLICY_PRE_GATE, now=NOW + 10)
        assert rep_b["selector"]["mode"] == "pre_gate"
        rep_c = run_pass("fam-switch", TARGET_POLICY_DISPLAYED, now=NOW + 20)
        assert rep_c["selector"]["mode"] == "displayed"
        assert rep_c["target_mode"] == "displayed"

        # One-off target_policy=pre_gate under default displayed config switches back.
        rep_d = run_pass(
            "fam-oneoff",
            TARGET_POLICY_DISPLAYED,
            target_policy=TARGET_POLICY_PRE_GATE,
            now=NOW + 30,
        )
        assert rep_d["selector"]["mode"] == "pre_gate"
        rep_e = run_pass("fam-oneoff", TARGET_POLICY_DISPLAYED, now=NOW + 40)
        assert rep_e["selector"]["mode"] == "displayed"
        assert rep_e["target_mode"] == "displayed"
    finally:
        c.close()


def test_collector_pre_gate_multipage_cursor_advances_across_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quality.collector as collector_module
    import quality.collector_schedule as schedule_module

    monkeypatch.setattr(collector_module, "MAX_TARGET_SET_SIZE", 2)
    monkeypatch.setattr(schedule_module, "MAX_TARGET_SET_SIZE", 2)
    env = _new_env(tmp_path, "pre_gate_paging")
    papers = {
        f"2605.8320{i}": {
            "title": f"Paged Paper {i}",
            "summary": "Summary.",
            "authors": ["Alice Researcher"],
            "comment": None,
        }
        for i in range(1, 6)
    }
    c = _open(env)
    try:
        for arxiv_id, info in papers.items():
            _seed_paper(
                c,
                arxiv_id,
                title=info["title"],
                summary=info["summary"],
                authors=info["authors"],
            )
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )
        cfg = _config(
            "fam-paging",
            target_policy=TARGET_POLICY_PRE_GATE,
            repo_budget=0,
        )
        visited: list[str] = []
        for index, expected_count in enumerate((2, 2, 1)):
            client, _adapter = _make_atom_client(
                _atom_responder(papers), page_size=5
            )
            report = run_quality_collection(
                c,
                config=cfg,
                store_dir=env["store"],
                context=context,
                arxiv_client=client,
                now_ms=NOW + index * 10,
            )
            assert report["selector"]["mode"] == "pre_gate"
            assert report["target_set_count"] == expected_count
            page_ids = [item["arxiv_id"] for item in report["targets"]]
            visited.extend(page_ids)
            assert len(page_ids) == len(set(page_ids))
        assert visited == sorted(papers)
    finally:
        c.close()


def test_collector_policy_polish_validation_and_disabled_cli_fail_closed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    env = _new_env(tmp_path, "polish")
    c = _open(env)
    try:
        context = resolve_selection_context(
            current_profile=PROFILE,
            legacy_profiles=[],
            decisions=("INCLUDE",),
            excluded_categories=(),
        )
        with pytest.raises(TargetSetError):
            build_pre_gate_target_set(
                [
                    {
                        "arxiv_id": "2605.82001",
                        "version": True,
                        "paper_date": DATE,
                    }
                ]
            )
        with pytest.raises(TargetSetError):
            build_pre_gate_target_set(
                [
                    {
                        "arxiv_id": "2605.82001",
                        "version": False,
                        "paper_date": DATE,
                    }
                ]
            )
        with pytest.raises(TargetSetError):
            build_family_selection(c, "fam-empty", now_ms=NOW, policy="")
    finally:
        c.close()

    from quality.collector import main as collector_main

    capsys.readouterr()
    rc1 = collector_main(
        [
            "--once",
            "--policy",
            "curated",
            "--store-dir",
            str(env["store"]),
        ]
    )
    assert rc1 == 2
    out1 = capsys.readouterr().out
    assert '"ok": false' in out1
    assert "target_policy" in out1

    rc2 = collector_main(
        [
            "--once",
            "--policy",
            "pre_gate",
            "--targets",
            "2605.83201",
            "--store-dir",
            str(env["store"]),
        ]
    )
    assert rc2 == 2
    out2 = capsys.readouterr().out
    assert '"ok": false' in out2
    assert "target_policy" in out2
