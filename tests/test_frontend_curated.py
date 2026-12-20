"""Offline browser/DOM tests for curated frontend presentation."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

import test_authorization_manifest as auth_base
from publisher.publisher import rebuild_all_from_db
from quality.screening import screen_fixture
from storage.db import write_tx
from storage.migrate import initialize_database

REPO_ROOT = Path(__file__).resolve().parent.parent
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "screening_v1" / "fixture.json"
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
CASE_RUNNER = REPO_ROOT / "tests" / "fixtures" / "curated_frontend_cases.js"
PROFILE = "current"
NOW = 2_000_000


def _payload_json() -> str:
    return json.dumps(
        {
            "tldr": "tldr",
            "motivation": "motivation",
            "method": "method",
            "result": "result",
            "conclusion": "conclusion",
            "topic": "sys",
            "relevance_reason": "fits focus",
            "deep": False,
            "trend_tags": [],
            "content_tags": [],
        }
    )


def _add_analysis(
    c: Any,
    arxiv_id: str,
    *,
    relevance: int,
    updated_at: int,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO analysis_results (
                   arxiv_id, version, analysis_profile, input_hash, prompt_version,
                   decision, relevance, payload_json, created_at, updated_at
               ) VALUES (?, 1, ?, 'ih', 'pv', 'INCLUDE', ?, ?, ?, ?)""",
            (
                arxiv_id,
                PROFILE,
                relevance,
                _payload_json(),
                updated_at,
                updated_at,
            ),
        )


def _set_paper_date(c: Any, arxiv_id: str, paper_date: str) -> None:
    with write_tx(c):
        c.execute(
            "UPDATE papers SET paper_date=? WHERE arxiv_id=?",
            (paper_date, arxiv_id),
        )


def _publisher_fixture(tmp_path: Path) -> dict[str, str]:
    root = tmp_path / "publisher_env"
    root.mkdir()
    store = root / "var"
    store.mkdir()
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    data_dir = root / "data"
    assets_dir = root / "assets"
    data_dir.mkdir()
    assets_dir.mkdir()
    c = auth_base.conn(db_path=db_path, store_dir=store)
    try:
        verified = auth_base.seed_paper(
            c,
            "2605.90001",
            title="Alpha Verified",
            summary="Alpha summary.",
            author="Tri Dao",
            author_id="A1001",
            fetch_token=1,
        )
        declared = auth_base.seed_paper(
            c,
            "2605.90002",
            title="Beta Declared",
            summary="Beta summary. Code: https://github.com/Dao-AILab/flash-attention",
            author="Jane Researcher",
            author_id="A1004",
            fetch_token=2,
        )
        auth_base.seed_paper(
            c,
            "2605.90003",
            title="Gamma High Relevance",
            summary="Gamma summary.",
            author="Unknown Author",
            author_id="A9999",
            fetch_token=3,
        )
        assert verified.arxiv_id == "2605.90001"
        _add_analysis(c, "2605.90001", relevance=9, updated_at=1100)
        _add_analysis(c, "2605.90002", relevance=6, updated_at=1200)
        _add_analysis(c, "2605.90003", relevance=10, updated_at=1300)
        _set_paper_date(c, "2605.90001", "2026-12-11")
        _set_paper_date(c, "2605.90002", "2026-12-10")
        _set_paper_date(c, "2605.90003", "2026-12-11")
        with write_tx(c):
            c.execute(
                """INSERT INTO quality_repository_declarations (
                       observation_id, arxiv_id, version, repo_key,
                       declared_url, declared_at, declaration_provenance
                   ) VALUES (?, ?, 1, ?, ?, 1000, 'verified_exact')""",
                (
                    declared.observation_id,
                    declared.arxiv_id,
                    "Dao-AILab/flash-attention",
                    "https://github.com/Dao-AILab/flash-attention",
                ),
            )
    finally:
        c.close()

    rebuild_all_from_db(
        db_path=db_path,
        store_dir=store,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile=PROFILE,
        legacy_profiles=[],
        now_ms=NOW,
        curated_only=True,
        registry_path=REGISTRY_PATH,
        curated_start_date="2026-12-01",
    )

    files: dict[str, str] = {}
    for date in ("2026-12-10", "2026-12-11"):
        path = data_dir / f"{date}_AI_enhanced_English.jsonl"
        assert path.is_file()
        files[date] = path.read_text(encoding="utf-8")
    day_one = [json.loads(line) for line in files["2026-12-10"].splitlines()]
    day_two = [json.loads(line) for line in files["2026-12-11"].splitlines()]
    assert [record["id"] for record in day_one] == ["2605.90002"]
    assert [record["id"] for record in day_two] == ["2605.90001", "2605.90003"]
    declared_record = day_one[0]
    assert declared_record["quality_components"]["code_reproducibility"]["state"] == "inferred"
    assert declared_record["registry_matches"]["projects"] == []
    assert declared_record["identity_resolution"]["matched_projects"] == [
        {
            "project_id": "flash-attention",
            "name": "FlashAttention",
            "basis": "declared_repository_url",
            "author_id": None,
            "verified": False,
        }
    ]
    assert day_two[0]["quality_components"]["code_reproducibility"]["state"] == "unknown"
    return files


def _scenario_payload(tmp_path: Path) -> dict[str, Any]:
    screening = screen_fixture(
        FIXTURE_PATH,
        REGISTRY_PATH,
        start_date="2026-12-10",
        end_date="2026-12-11",
        profile=PROFILE,
        cutoff_ms=1000,
        output_dir=tmp_path / "screening_out",
    )
    task5_text = screening.curated_path.read_text(encoding="utf-8")
    task5_records = [json.loads(line) for line in task5_text.splitlines()]
    assert [record["id"] for record in task5_records] == [
        "2605.10004",
        "2605.10005",
        "2605.10003",
    ]
    return {
        "task5_curated": task5_text,
        "publisher_dates": _publisher_fixture(tmp_path),
    }


def test_curated_frontend_real_dom_scenarios(tmp_path: Path) -> None:
    node = shutil.which("node")
    assert node, "node is required for the curated frontend fixture tests"
    scenario = _scenario_payload(tmp_path)
    scenario_path = tmp_path / "curated_frontend_scenario.json"
    scenario_path.write_text(
        json.dumps(scenario, ensure_ascii=False, sort_keys=True),
        encoding="utf-8",
    )
    proc = subprocess.run(
        [node, str(CASE_RUNNER), str(scenario_path)],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout
    output = json.loads(proc.stdout)
    assert output["ok"] is True
    results = output["results"]
    assert results["task5"]["cards"] == 3
    assert results["task5"]["languages"] == ["en", "zh-CN"]
    assert results["task5"]["emptyState"] == "filtered"
    assert results["publisher"]["multiDateOrder"] == [
        "2605.90001",
        "2605.90003",
        "2605.90002",
    ]
    assert results["publisher"]["forgedCases"] == 28
    assert results["publisher"]["mixedAccepted"] == 1
    assert results["focus"] == {
        "keywordMatched": ["2605.90002"],
        "keywordOrderRestored": ["2605.90001", "2605.90003", "2605.90002"],
        "authorScopeMatched": ["2605.81002"],
        "authorScopeOrderRestored": ["2605.81001", "2605.81002"],
    }
    assert results["legacy"]["legacyOrder"] == ["2605.70002", "2605.70001"]
    assert results["legacy"]["legacyTagged"] == 2
    assert results["legacy"]["sortLabels"] == ["Relevance", "Date", "Relevance"]
    assert results["empty"] == {"emptyState": "curated", "rejectedHidden": 1}
    assert results["marked"] == {"qualityBadges": 1, "legacyTags": 4}
    assert results["stats"] == {
        "curated": 3,
        "legacy": 1,
        "rejected": 1,
        "total": 4,
        "hit": 3,
        "fallbackRejected": 2,
    }


def test_curated_frontend_static_assets_and_i18n() -> None:
    index = (REPO_ROOT / "index.html").read_text(encoding="utf-8")
    evidence_pos = index.index('src="js/evidence.js')
    curated_pos = index.index('src="js/curated.js?v=2.6.0"')
    app_pos = index.index('src="js/app.js?v=2.6.0"')
    stats_pos = index.index('src="js/statistic.js?v=2.6.0"')
    marked_pos = index.index('src="js/marked-page.js?v=2.6.0"')
    assert evidence_pos < curated_pos < app_pos < stats_pos
    assert marked_pos > app_pos
    assert 'src="js/i18n.js?v=2.6.0"' in index
    assert 'href="css/app.css?v=2.6.0"' in index

    css = (REPO_ROOT / "css" / "app.css").read_text(encoding="utf-8")
    for selector in (
        ".quality-badge",
        ".verified-badge",
        ".legacy-tag",
        ".curated-detail",
        ".quality-components",
    ):
        assert selector in css

    i18n = (REPO_ROOT / "js" / "i18n.js").read_text(encoding="utf-8")
    required_keys = (
        "papers.sortQuality",
        "papers.promoteFocus",
        "papers.emptyCurated",
        "papers.emptyFiltered",
        "papers.rejectedNotice",
        "curated.filtersLabel",
        "curated.filter.university",
        "curated.filter.company",
        "curated.filter.lab",
        "curated.filter.author",
        "curated.filter.project",
        "curated.detailTitle",
        "curated.componentsTitle",
        "curated.state.known",
        "curated.state.inferred",
        "curated.state.unknown",
        "curated.component.relevance",
        "curated.component.engineering_innovation",
        "curated.component.experiment_credibility",
        "curated.component.author_track_record",
        "curated.component.organization_lab",
        "curated.component.code_reproducibility",
        "curated.component.venue",
        "legacy.tag",
        "legacy.notice",
        "stats.curatedCount",
        "stats.legacyCount",
        "stats.rejectedCount",
        "stats.emptyCurated",
    )
    for key in required_keys:
        assert i18n.count(f"'{key}'") >= 2, f"missing bilingual key {key}"

    app = (REPO_ROOT / "js" / "app.js").read_text(encoding="utf-8")
    assert "Curated.parseJsonl" in app
    assert "Curated.compareDefaultOrder" in app
    assert "Curated.verifiedBasis" in app
    assert "Curated.isVerifiedProjectMatch" in app
    assert "Curated.verifiedAuthorNames" in app
    assert "data-personalize-promote" in app
    assert "data-empty-state" in app
    marked = (REPO_ROOT / "js" / "marked-page.js").read_text(encoding="utf-8")
    assert "global.Curated" in marked
    assert "quality-badge" in marked
    assert "legacy-tag" in marked
    stats = (REPO_ROOT / "js" / "statistic.js").read_text(encoding="utf-8")
    assert "Curated.parseJsonl" in stats
    assert "data-stats-rejected" in stats
