"""Offline tests for task11 curated publication gate, invalidation, and policy."""

from __future__ import annotations

import contextlib
import json
import shutil
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Mapping

import pytest

import test_authorization_manifest as auth_base
import consumer.consumer as consumer_module
from consumer.config import ConsumerConfig, ConsumerConfigError, load_consumer_config
from consumer.consumer import run_consumer_once
from publisher.curated import (
    CuratedPublicationConfig,
    load_curated_context,
    resolve_curated_config,
)
from publisher.publisher import (
    PublisherError,
    drain_dirty_from_db,
    format_jsonl_record,
    rebuild_all_from_db,
    validate_jsonl_record,
)
from quality.identity import metadata_observation_fingerprint
from quality.identity_storage import record_identity_observation
from quality.registry import create_registry_bundle, write_registry_bundle
from storage.db import conn, write_tx
from storage.migrate import initialize_database

REPO_ROOT = Path(__file__).resolve().parent.parent
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
PROFILE = "current"
CURATED_DATE = "2026-12-10"
NOW = 2_000_000


def _new_env(tmp_path: Path, name: str) -> dict[str, Path]:
    root = tmp_path / name
    root.mkdir(parents=True)
    store = root / "var"
    store.mkdir()
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    data_dir = root / "data"
    assets_dir = root / "assets"
    data_dir.mkdir()
    assets_dir.mkdir()
    focus = root / "focus.txt"
    focus.write_text("Systems for ML and efficient kernels.\n", encoding="utf-8")
    return {
        "root": root,
        "store": store,
        "db_path": db_path,
        "data": data_dir,
        "assets": assets_dir,
        "focus": focus,
    }


def _open(env: Mapping[str, Path]) -> sqlite3.Connection:
    return conn(db_path=env["db_path"], store_dir=env["store"])


def _payload_json(
    *, relevance: int = 8, legacy_relevance_exact: Any = None
) -> str:
    payload: dict[str, Any] = {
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
    if legacy_relevance_exact is not None:
        payload["legacy_relevance_exact"] = legacy_relevance_exact
    return json.dumps(payload)


def _add_analysis(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    profile: str = PROFILE,
    decision: str = "INCLUDE",
    relevance: int = 8,
    updated_at: int = 1000,
    payload_json: str | None = None,
) -> None:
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
                payload_json if payload_json is not None else _payload_json(relevance=relevance),
                updated_at,
                updated_at,
            ),
        )


def _set_paper_date(c: sqlite3.Connection, arxiv_id: str, paper_date: str) -> None:
    with write_tx(c):
        c.execute(
            "UPDATE papers SET paper_date=? WHERE arxiv_id=?",
            (paper_date, arxiv_id),
        )


def _seed_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    latest_version: int | None = None,
    paper_date: str = CURATED_DATE,
    eligible: bool = True,
    author: str = "Tri Dao",
    author_id: str = "A1001",
    title: str | None = None,
    summary: str | None = None,
    comments: str | None = None,
    observed_at: int = 1000,
    fetch_token: int = 1,
    add_analysis: bool = True,
    decision: str = "INCLUDE",
    profile: str = PROFILE,
    relevance: int = 8,
    updated_at: int = 1000,
    payload_json: str | None = None,
):
    seeded = auth_base.seed_paper(
        c,
        arxiv_id,
        version=version,
        latest_version=latest_version or version,
        title=title or f"Title {arxiv_id} v{version}",
        summary=summary or f"Summary {arxiv_id} v{version}.",
        comments=comments,
        author=author,
        author_id=author_id,
        eligible=eligible,
        observed_at=observed_at,
        fetch_token=fetch_token,
    )
    with write_tx(c):
        c.execute(
            "UPDATE papers SET paper_date=?, latest_version=MAX(latest_version, ?) WHERE arxiv_id=?",
            (paper_date, version, arxiv_id),
        )
    if add_analysis:
        _add_analysis(
            c,
            arxiv_id,
            version=version,
            profile=profile,
            decision=decision,
            relevance=relevance,
            updated_at=updated_at,
            payload_json=payload_json,
        )
    return seeded


def _run_kwargs(
    env: Mapping[str, Path],
    *,
    registry_path: Path | str = REGISTRY_PATH,
    now_ms: int = NOW,
    current_profile: str = PROFILE,
    legacy_profiles: list[str] | None = None,
    curated_start_date: str | None = None,
) -> dict[str, Any]:
    return {
        "db_path": env["db_path"],
        "store_dir": env["store"],
        "data_dir": env["data"],
        "assets_dir": env["assets"],
        "current_profile": current_profile,
        "legacy_profiles": legacy_profiles or [],
        "now_ms": now_ms,
        "curated_only": True,
        "registry_path": registry_path,
        "curated_start_date": curated_start_date,
    }


def _tree_bytes(*roots: Path) -> dict[str, bytes]:
    result: dict[str, bytes] = {}
    for root in roots:
        for path in sorted(root.rglob("*")):
            if path.is_file():
                result[str(path.relative_to(root.parent))] = path.read_bytes()
    return result


def _outputs(env: Mapping[str, Path]) -> dict[str, bytes]:
    return _tree_bytes(env["data"], env["assets"])


def _manifest_lines(env: Mapping[str, Path]) -> list[str]:
    path = env["assets"] / "file-list.txt"
    if not path.exists():
        return []
    return path.read_text(encoding="utf-8").splitlines()


def _curated_records(env: Mapping[str, Path], date: str = CURATED_DATE) -> list[dict[str, Any]]:
    path = env["data"] / f"{date}_AI_enhanced_English.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _copy_env(env: Mapping[str, Path], target: Path) -> dict[str, Path]:
    target.mkdir(parents=True)
    for key, sub in (("store", "var"), ("data", "data"), ("assets", "assets")):
        shutil.copytree(env[key], target / sub)
    return {
        "root": target,
        "store": target / "var",
        "db_path": target / "var" / "store.sqlite3",
        "data": target / "data",
        "assets": target / "assets",
        "focus": target / "focus.txt",
    }


def _membership_snapshot(env: Mapping[str, Path]) -> str:
    c = _open(env)
    try:
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_publication_membership_v1'"
        ).fetchone()
        return str(row["value"]) if row is not None else ""
    finally:
        c.close()


def _registry_with_project_repo(tmp_path: Path, repo_key: str, url: str) -> Path:
    base = Path(REGISTRY_PATH)
    docs = {
        "authors": json.loads((base / "authors.json").read_text(encoding="utf-8")),
        "organizations": json.loads(
            (base / "organizations.json").read_text(encoding="utf-8")
        ),
        "labs": json.loads((base / "labs.json").read_text(encoding="utf-8")),
        "projects": json.loads((base / "projects.json").read_text(encoding="utf-8")),
        "manifest": json.loads((base / "manifest.json").read_text(encoding="utf-8")),
    }
    docs["projects"]["projects"][0]["repo"] = repo_key
    docs["projects"]["projects"][0]["urls"] = [url]
    bundle = create_registry_bundle(
        authors=docs["authors"]["authors"],
        organizations=docs["organizations"]["organizations"],
        labs=docs["labs"]["labs"],
        projects=docs["projects"]["projects"],
        sources=docs["manifest"]["sources"],
        generated_at=docs["manifest"]["generated_at"],
        ambiguous_aliases={
            kind: docs[kind].get("ambiguous_aliases", [])
            for kind in ("authors", "organizations", "labs", "projects")
        },
    )
    target = tmp_path / "registry_changed"
    write_registry_bundle(target, bundle)
    return target


def _add_declaration_repo(
    c: sqlite3.Connection,
    seeded: Any,
    *,
    repo_key: str = "NewOrg/Repo",
    url: str = "https://github.com/NewOrg/Repo",
    declared_at: int = 1000,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key,
                   declared_url, declared_at, declaration_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, 'verified_exact')""",
            (
                seeded.observation_id,
                seeded.arxiv_id,
                seeded.version,
                repo_key,
                url,
                declared_at,
            ),
        )


def _add_repo_evidence(
    c: sqlite3.Connection,
    seeded: Any,
    *,
    repo_key: str = "Dao-AILab/flash-attention",
    url: str = "https://github.com/Dao-AILab/flash-attention",
    declared_at: int = 1000,
    started_at: int = 1000,
    observed_at: int = 1000,
    linked_at: int = 1000,
    ended_at: int | None = None,
    fetch_token: int = 101,
    declaration_provenance: str = "verified_exact",
    association_provenance: str = "verified_exact",
    fact_provenance: str = "verified_exact",
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key,
                   declared_url, declared_at, declaration_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                seeded.observation_id,
                seeded.arxiv_id,
                seeded.version,
                repo_key,
                url,
                declared_at,
                declaration_provenance,
            ),
        )
        cur = c.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision, ended_at,
                   declaration_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)""",
            (
                seeded.arxiv_id,
                seeded.version,
                repo_key,
                url,
                started_at,
                seeded.observation_id,
                ended_at,
                association_provenance,
            ),
        )
        association_id = int(cur.lastrowid)
        cur_obs = c.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision,
                   fact_provenance
               ) VALUES (?, ?, 0, 10, 2, NULL, ?, 'github', 'v1', ?, 1, ?)""",
            (repo_key, url, observed_at, fetch_token, fact_provenance),
        )
        observation_id = int(cur_obs.lastrowid)
        c.execute(
            """INSERT INTO quality_repository_association_observations (
                   association_id, observation_id, linked_at
               ) VALUES (?, ?, ?)""",
            (association_id, observation_id, linked_at),
        )


def _not_found_payload(c: sqlite3.Connection, arxiv_id: str, version: int = 1) -> dict[str, Any]:
    from quality.authorization import load_current_verified_metadata

    metadata = load_current_verified_metadata(c, arxiv_id, version, as_of_ms=NOW)
    assert metadata is not None
    return {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_observation_fingerprint": metadata_observation_fingerprint(metadata),
        "metadata_observation_id": metadata.observation_id,
        "metadata_doi": metadata.doi,
        "requested_arxiv_id": arxiv_id,
        "requested_version": version,
        "requested_doi": auth_base.canonical_arxiv_doi(arxiv_id),
        "outcome_status": "not_found",
        "outcome_reason": "not_found",
        "observations": [],
    }


def _push_not_found_identity(c: sqlite3.Connection, arxiv_id: str) -> None:
    record_identity_observation(
        c,
        arxiv_id=arxiv_id,
        version=1,
        provider="openalex",
        fetch_token=77,
        observed_at=1500,
        source="openalex",
        source_version="openalex_work_v1",
        identity_provenance="verified_exact",
        normalized_payload=_not_found_payload(c, arxiv_id),
    )


def _legacy_record(record_id: str) -> dict[str, Any]:
    return {
        "id": record_id,
        "version": 1,
        "displayed_version": 1,
        "title": "Historical",
        "summary": "Historical summary",
        "authors": ["A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
        "abs": f"https://arxiv.org/abs/{record_id}",
        "pdf": f"https://arxiv.org/pdf/{record_id}",
        "AI": {
            "tldr": "t",
            "motivation": "m",
            "method": "me",
            "result": "r",
            "conclusion": "c",
        },
        "relevance_score": 8,
        "relevance_reason": "r",
        "topic": "sys",
        "content_tags": [],
        "deep": False,
        "trend_tags": [],
    }


def test_curated_config_validation_and_default_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "QUALITY_CURATED_ONLY",
        "QUALITY_RANKING_REGISTRY_DIR",
        "QUALITY_RANKING_RULE_VERSION",
        "QUALITY_CURATED_START_DATE",
    ):
        monkeypatch.delenv(key, raising=False)
    cfg = resolve_curated_config()
    assert cfg.curated_only is False
    assert load_curated_context(cfg) is None

    with pytest.raises(PublisherError):
        resolve_curated_config(curated_only=True)
    with pytest.raises(PublisherError):
        resolve_curated_config(
            curated_only=True,
            registry_path=tmp_path / "missing",
        )
    with pytest.raises(PublisherError):
        resolve_curated_config(
            curated_only=True,
            registry_path=REGISTRY_PATH,
            rule_version="v2",
        )
    with pytest.raises(PublisherError):
        resolve_curated_config(
            curated_only=True,
            registry_path=REGISTRY_PATH,
            curated_start_date="2026-13-99",
        )
    with pytest.raises(PublisherError):
        resolve_curated_config(curated_only="maybe")

    enabled = resolve_curated_config(
        curated_only=True,
        registry_path=REGISTRY_PATH,
        curated_start_date="2026-12-01",
    )
    assert isinstance(enabled, CuratedPublicationConfig)
    context = load_curated_context(enabled)
    assert context is not None
    assert context.registry.snapshot_id.startswith("sha256:")

    env = _new_env(tmp_path, "default_disabled")
    c = _open(env)
    try:
        seeded = _seed_paper(c, "2605.72001", author="Alice Unknown", author_id="A9999")
        assert seeded.arxiv_id
    finally:
        c.close()
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    rebuild_all_from_db(
        db_path=env["db_path"],
        store_dir=env["store"],
        data_dir=env["data"],
        assets_dir=env["assets"],
        current_profile=PROFILE,
        now_ms=NOW,
    )
    records = _curated_records(env)
    assert len(records) == 1
    assert "curated" not in records[0]
    assert records[0]["relevance_score"] == 8


def test_curated_winner_rule_no_fallback_exact_version_and_decisions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = _new_env(tmp_path, "selection")
    c = _open(env)
    try:
        # legacy-only INCLUDE winner publishes when legacy profile configured.
        legacy = _seed_paper(
            c, "2605.73001", paper_date="2026-12-01", profile="legacy", decision="INCLUDE"
        )
        # current EXCLUDE + legacy INCLUDE does not fall back.
        _seed_paper(c, "2605.73002", paper_date="2026-12-02", add_analysis=False)
        _add_analysis(c, "2605.73002", profile=PROFILE, decision="EXCLUDE")
        _add_analysis(c, "2605.73002", profile="legacy", decision="INCLUDE", updated_at=900)
        # newer unverified v2 winner cannot be rescued by verified v1.
        _seed_paper(c, "2605.73003", version=1, latest_version=1, paper_date="2026-12-03", title="V1", add_analysis=False)
        _seed_paper(
            c, "2605.73003", version=2, latest_version=2, paper_date="2026-12-03",
            title="V2", eligible=False, fetch_token=2, add_analysis=False
        )
        _add_analysis(c, "2605.73003", version=1, decision="INCLUDE", updated_at=900)
        _add_analysis(c, "2605.73003", version=2, decision="INCLUDE", updated_at=1200)
        # unanalyzed v2 with analyzed verified v1 uses exact v1 evidence.
        _seed_paper(c, "2605.73004", version=1, latest_version=1, paper_date="2026-12-04", title="Only V1 Analyzed", add_analysis=False)
        _seed_paper(
            c, "2605.73004", version=2, latest_version=2, paper_date="2026-12-04",
            title="Unanalyzed V2", add_analysis=False, fetch_token=2
        )
        _add_analysis(c, "2605.73004", version=1, decision="INCLUDE", updated_at=1000)
    finally:
        c.close()
    rebuild_all_from_db(
        **_run_kwargs(
            env,
            legacy_profiles=["legacy"],
            curated_start_date="2026-12-01",
        )
    )
    assert [r["id"] for r in _curated_records(env, "2026-12-01")] == [legacy.arxiv_id]
    assert _curated_records(env, "2026-12-02") == []
    assert _curated_records(env, "2026-12-03") == []
    v1_records = _curated_records(env, "2026-12-04")
    assert len(v1_records) == 1
    assert v1_records[0]["id"] == "2605.73004"
    assert v1_records[0]["version"] == 1
    assert v1_records[0]["title"] == "Only V1 Analyzed"

    # Decisions can narrow but never widen curated eligibility.
    decisions_env = _new_env(tmp_path, "decisions")
    c = _open(decisions_env)
    try:
        _seed_paper(c, "2605.73010", paper_date="2026-12-05", decision="INCLUDE")
        _seed_paper(c, "2605.73011", paper_date="2026-12-05", decision="UNCERTAIN", relevance=9)
    finally:
        c.close()
    monkeypatch.setenv("PUBLISH_DECISIONS", "INCLUDE,UNCERTAIN")
    rebuild_all_from_db(**_run_kwargs(decisions_env, curated_start_date="2026-12-01"))
    records = _curated_records(decisions_env, "2026-12-05")
    assert [r["id"] for r in records] == ["2605.73010"]

    monkeypatch.setenv("PUBLISH_DECISIONS", "UNCERTAIN")
    rebuild_all_from_db(**_run_kwargs(decisions_env, curated_start_date="2026-12-01"))
    assert _curated_records(decisions_env, "2026-12-05") == []


def test_curated_corrupt_winner_fails_closed_without_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = _new_env(tmp_path, "corrupt_winner")
    c = _open(env)
    try:
        _seed_paper(c, "2605.73101", version=1, latest_version=1, add_analysis=False)
        _add_analysis(c, "2605.73101", version=1, decision="INCLUDE", updated_at=900)
        _seed_paper(
            c, "2605.73101", version=2, latest_version=2, fetch_token=2, add_analysis=False
        )
        _add_analysis(
            c,
            "2605.73101",
            version=2,
            decision="INCLUDE",
            updated_at=1200,
            payload_json="{not-json",
        )
    finally:
        c.close()
    with pytest.raises(PublisherError):
        rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    assert not (env["data"] / f"{CURATED_DATE}_AI_enhanced_English.jsonl").exists()
    assert _manifest_lines(env) == []


def test_curated_additive_fields_quality_rank_legacy_boost_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = _new_env(tmp_path, "fields")
    trusted = tmp_path / "trusted.json"
    trusted.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "boost": {"per_match": 1, "max_boost": 1, "score_cap": 10, "min_relevance": 7},
                "authors": [
                    {"name": "Tri Dao", "openalex_id": "A1001", "aliases": []},
                    {"name": "Unknown Author", "openalex_id": "A9999", "aliases": []},
                ],
                "institutions": [],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("TRUSTED_ENTITIES_PATH", str(trusted))
    c = _open(env)
    try:
        high = _seed_paper(c, "2605.73201", relevance=9, updated_at=1100)
        low = _seed_paper(c, "2605.73202", relevance=6, updated_at=1200)
        _seed_paper(
            c,
            "2605.73203",
            relevance=10,
            decision="UNCERTAIN",
            updated_at=1300,
        )
        _seed_paper(
            c,
            "2605.73204",
            author="Unknown Author",
            author_id="A9999",
            eligible=False,
            fetch_token=4,
            relevance=9,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    records = _curated_records(env)
    assert [r["id"] for r in records] == [high.arxiv_id, low.arxiv_id]
    assert [r["quality_rank"] for r in records] == [1, 2]
    assert records[0]["quality_score"] > records[1]["quality_score"]
    assert records[0]["relevance_score"] == 9
    assert records[1]["relevance_score"] == 6
    for record in records:
        assert record["curated"] is True
        assert record["quality_rule_version"] == "v1"
        assert record["registry_snapshot_id"].startswith("sha256:")
        assert record["evidence_cutoff_ms"] == NOW
        assert record["input_fingerprint"].startswith("sha256:")
        assert record["registry_matches"]["authors"] == ["Tri Dao"]
        assert record["registry_matches"]["organizations"] == ["Princeton University"]
        assert record["identity_resolution"]["identity_status"] == "identity_verified"
        assert record["identity_resolution"]["identity_provenance"] == "verified_exact"
        assert record["identity_resolution"]["metadata_observation_fingerprint"].startswith("sha256:")
        assert record["identity_resolution"]["resolution_fingerprint"].startswith("sha256:")
        for forbidden in (
            "base_relevance_score",
            "trusted_relevance_boost",
            "trusted_author_matches",
            "trusted_institution_matches",
        ):
            assert forbidden not in record

    tampered = json.loads(json.dumps(records[0]))
    tampered["identity_resolution"]["identity_status"] = "identity_unverified"
    with pytest.raises(PublisherError):
        validate_jsonl_record(tampered)
    tampered = json.loads(json.dumps(records[0]))
    tampered["trusted_relevance_boost"] = 1
    with pytest.raises(PublisherError):
        validate_jsonl_record(tampered)
    tampered = json.loads(json.dumps(records[0]))
    tampered.pop("quality_rank")
    with pytest.raises(PublisherError):
        validate_jsonl_record(tampered)

    # Explicit formatter bypass retains raw relevance and omits legacy boost fields.
    row = {
        "arxiv_id": "2605.73201",
        "title": "Title",
        "summary": "Summary",
        "authors_json": json.dumps(["Tri Dao"]),
        "categories_json": json.dumps(["cs.LG"]),
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2605.73201",
        "pdf": "https://arxiv.org/pdf/2605.73201",
        "version": 1,
        "payload_json": _payload_json(),
        "relevance": 9,
    }
    unboosted = format_jsonl_record(row, disable_legacy_boost=True)
    assert unboosted["relevance_score"] == 9
    assert "trusted_relevance_boost" not in unboosted


def _assert_incremental_equals_full(
    env: Mapping[str, Path],
    baseline_outputs: Mapping[str, bytes],
    *,
    scenario_root: Path,
    run_kwargs_extra: Mapping[str, Any] | None = None,
    mutate: Any,
    expect_changed: bool = True,
) -> dict[str, bytes]:
    inc = _copy_env(env, scenario_root / "incremental")
    full = _copy_env(env, scenario_root / "full")
    extra = dict(run_kwargs_extra or {})
    mutate(inc, full, extra)
    registry_path = extra.get("registry_path", REGISTRY_PATH)
    now_ms = extra.get("now_ms", NOW)
    drain_dirty_from_db(
        **_run_kwargs(
            inc,
            registry_path=registry_path,
            now_ms=now_ms,
            curated_start_date="2026-12-01",
        )
    )
    rebuild_all_from_db(
        **_run_kwargs(
            full,
            registry_path=registry_path,
            now_ms=now_ms,
            curated_start_date="2026-12-01",
        )
    )
    inc_out = _outputs(inc)
    full_out = _outputs(full)
    assert inc_out == full_out
    assert _membership_snapshot(inc) == _membership_snapshot(full)
    if expect_changed:
        assert _outputs(inc) != dict(baseline_outputs)
    return full_out


def test_curated_invalidation_registry_identity_cutoff_repository_matches_full(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)

    # 1. Registry snapshot change (project repository match enables code evidence).
    reg_root = tmp_path / "registry_case"
    env = _new_env(reg_root, "env")
    c = _open(env)
    try:
        seeded = _seed_paper(c, "2605.73301")
        _add_declaration_repo(c, seeded)
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    baseline = _outputs(env)
    changed_registry = _registry_with_project_repo(
        reg_root, "NewOrg/Repo", "https://github.com/NewOrg/Repo"
    )

    def mutate_registry(_inc: Any, _full: Any, extra: dict[str, Any]) -> None:
        extra["registry_path"] = changed_registry

    _assert_incremental_equals_full(
        env,
        baseline,
        scenario_root=reg_root / "cycle",
        mutate=mutate_registry,
        run_kwargs_extra={"registry_path": changed_registry},
    )

    # 2. Identity observation change (newer not_found invalidates found).
    ident_root = tmp_path / "identity_case"
    env = _new_env(ident_root, "env")
    c = _open(env)
    try:
        _seed_paper(c, "2605.73302")
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    baseline = _outputs(env)

    def mutate_identity(inc: Any, full: Any, _extra: dict[str, Any]) -> None:
        for target in (inc, full):
            c_local = _open(target)
            try:
                _push_not_found_identity(c_local, "2605.73302")
                if target is inc:
                    dirty = c_local.execute(
                        "SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date=?",
                        (CURATED_DATE,),
                    ).fetchone()[0]
                    assert dirty == 1
            finally:
                c_local.close()

    _assert_incremental_equals_full(
        env,
        baseline,
        scenario_root=ident_root / "cycle",
        mutate=mutate_identity,
    )

    # 3. Evidence cutoff now_ms change reveals repository observation.
    cutoff_root = tmp_path / "cutoff_case"
    env = _new_env(cutoff_root, "env")
    c = _open(env)
    try:
        seeded = _seed_paper(c, "2605.73303")
        _add_repo_evidence(c, seeded, observed_at=2500, linked_at=1000, started_at=1000)
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, now_ms=2000, curated_start_date="2026-12-01"))
    baseline = _outputs(env)

    def mutate_cutoff(_inc: Any, _full: Any, extra: dict[str, Any]) -> None:
        extra["now_ms"] = 3000

    _assert_incremental_equals_full(
        env,
        baseline,
        scenario_root=cutoff_root / "cycle",
        mutate=mutate_cutoff,
        run_kwargs_extra={"now_ms": 3000},
    )

    # 4. Repository evidence mutation changes score and auto-invalidates.
    repo_root = tmp_path / "repo_case"
    env = _new_env(repo_root, "env")
    c = _open(env)
    try:
        _seed_paper(c, "2605.73304")
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    baseline = _outputs(env)

    def mutate_repo(inc: Any, full: Any, _extra: dict[str, Any]) -> None:
        for target in (inc, full):
            c_local = _open(target)
            try:
                from quality.authorization import load_current_verified_metadata

                metadata = load_current_verified_metadata(
                    c_local, "2605.73304", 1, as_of_ms=NOW
                )
                assert metadata is not None
                seeded = SimpleNamespace(
                    observation_id=metadata.observation_id,
                    arxiv_id="2605.73304",
                    version=1,
                )
                _add_repo_evidence(c_local, seeded, observed_at=1000, linked_at=1000)
            finally:
                c_local.close()

    _assert_incremental_equals_full(
        env,
        baseline,
        scenario_root=repo_root / "cycle",
        mutate=mutate_repo,
    )


def test_identity_writes_push_dirty_dates(tmp_path: Path) -> None:
    env = _new_env(tmp_path, "identity_push")
    c = _open(env)
    try:
        seeded = _seed_paper(c, "2605.73401")
        with write_tx(c):
            c.execute("DELETE FROM publisher_dirty_dates")
        _push_not_found_identity(c, seeded.arxiv_id)
        assert c.execute(
            "SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date=?",
            (CURATED_DATE,),
        ).fetchone()[0] == 1
        with write_tx(c):
            c.execute("DELETE FROM publisher_dirty_dates")
        from quality.identity_storage import record_identity_resolution

        record_identity_resolution(
            c,
            seeded.eligibility,
            observed_at=1600,
            evidence_fingerprint="sha256:" + "a" * 64,
        )
        assert c.execute(
            "SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date=?",
            (CURATED_DATE,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_curated_empty_date_policy_and_historical_isolation(tmp_path: Path) -> None:
    env = _new_env(tmp_path, "empty_history")
    data = env["data"]
    assets = env["assets"]

    # Historical preserved Chinese + registered English snapshot + Evidence bytes.
    hist_zh = data / "2026-11-30_AI_enhanced_Chinese.jsonl"
    hist_en = data / "2026-11-30_AI_enhanced_English.jsonl"
    hist_ev = data / "2026-11-30_AI_enhanced_Evidence.json"
    hist_zh.write_text('{"id":"2611.00001"}\n', encoding="utf-8")
    hist_en.write_text(
        json.dumps(_legacy_record("2611.00001")) + "\n", encoding="utf-8"
    )
    hist_ev.write_bytes(b'{"historical":true}\n')
    # Preserved Chinese row on a curated-managed date.
    managed_zh = data / "2026-12-11_AI_enhanced_Chinese.jsonl"
    managed_zh.write_text('{"id":"2612.11001"}\n', encoding="utf-8")
    # Stale managed files not in manifest should be pruned during rebuild.
    stale_en = data / "2026-12-15_AI_enhanced_English.jsonl"
    stale_ev = data / "2026-12-15_AI_enhanced_Evidence.json"
    stale_en.write_text(
        json.dumps(_legacy_record("2612.15001")) + "\n", encoding="utf-8"
    )
    stale_ev.write_text("{}\n", encoding="utf-8")
    (assets / "file-list.txt").write_text(
        "2026-11-30_AI_enhanced_Chinese.jsonl\n"
        "2026-11-30_AI_enhanced_English.jsonl\n"
        "2026-12-11_AI_enhanced_Chinese.jsonl\n",
        encoding="utf-8",
    )
    before_hist_zh = hist_zh.read_bytes()
    before_hist_en = hist_en.read_bytes()
    before_hist_ev = hist_ev.read_bytes()
    before_managed_zh = managed_zh.read_bytes()

    c = _open(env)
    try:
        _seed_paper(c, "2605.73501", paper_date="2026-12-10")
        _seed_paper(c, "2605.73502", paper_date="2026-12-11")
        # Before curated_start_date DB rows are left isolated and not published.
        _seed_paper(c, "2605.73503", paper_date="2026-11-29")
    finally:
        c.close()

    rebuild_all_from_db(
        **_run_kwargs(env, curated_start_date="2026-12-01")
    )
    assert hist_zh.read_bytes() == before_hist_zh
    assert hist_en.read_bytes() == before_hist_en
    assert hist_ev.read_bytes() == before_hist_ev
    assert managed_zh.read_bytes() == before_managed_zh
    assert not (data / "2026-11-29_AI_enhanced_English.jsonl").exists()
    assert not stale_en.exists()
    assert not stale_ev.exists()
    assert _curated_records(env, "2026-12-10")
    assert _curated_records(env, "2026-12-11")
    assert sorted(_manifest_lines(env)) == [
        "2026-11-30_AI_enhanced_Chinese.jsonl",
        "2026-11-30_AI_enhanced_English.jsonl",
        "2026-12-10_AI_enhanced_English.jsonl",
        "2026-12-11_AI_enhanced_Chinese.jsonl",
        "2026-12-11_AI_enhanced_English.jsonl",
    ]

    # Remove last qualified papers: empty managed dates prune outputs/no fallback.
    c = _open(env)
    try:
        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id IN (?, ?)",
                ("2605.73501", "2605.73502"),
            )
    finally:
        c.close()
    drain_dirty_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    assert not (data / "2026-12-10_AI_enhanced_English.jsonl").exists()
    assert not (data / "2026-12-10_AI_enhanced_Evidence.json").exists()
    assert not (data / "2026-12-11_AI_enhanced_English.jsonl").exists()
    assert managed_zh.read_bytes() == before_managed_zh
    assert hist_zh.read_bytes() == before_hist_zh
    assert hist_en.read_bytes() == before_hist_en
    assert hist_ev.read_bytes() == before_hist_ev
    managed_evidence = data / "2026-12-11_AI_enhanced_Evidence.json"
    if managed_evidence.exists():
        evidence = json.loads(managed_evidence.read_text(encoding="utf-8"))
        assert set(evidence.get("members", {})) == {"2612.11001"}
    assert sorted(_manifest_lines(env)) == [
        "2026-11-30_AI_enhanced_Chinese.jsonl",
        "2026-11-30_AI_enhanced_English.jsonl",
        "2026-12-11_AI_enhanced_Chinese.jsonl",
    ]


def test_consumer_dirty_drain_guard_and_curated_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _new_env(tmp_path, "consumer")
    focus = env["focus"]
    monkeypatch.setenv("RESEARCH_FOCUS_PATH", str(focus))
    monkeypatch.setenv("PUBLISH_PROFILE", PROFILE)
    cfg_probe = load_consumer_config(focus_path=focus)
    c = _open(env)
    try:
        _seed_paper(c, "2605.73601", profile=cfg_probe.analysis_profile)
        _seed_paper(
            c,
            "2605.73602",
            author="Unknown Author",
            author_id="A9999",
            eligible=False,
            fetch_token=2,
            profile=cfg_probe.analysis_profile,
        )
        with write_tx(c):
            c.execute(
                "INSERT INTO publisher_dirty_dates (paper_date, updated_at) VALUES (?, ?)",
                (CURATED_DATE, NOW),
            )
    finally:
        c.close()

    monkeypatch.setenv("QUALITY_CURATED_ONLY", "1")
    monkeypatch.setenv("QUALITY_RANKING_REGISTRY_DIR", str(REGISTRY_PATH))
    monkeypatch.setenv("CONSUMER_PUBLISH_DIRTY_DATES", "0")
    cfg_disabled = load_consumer_config(focus_path=focus)
    assert cfg_disabled.publish_dirty_dates is False
    with pytest.raises(ConsumerConfigError):
        load_consumer_config(focus_path=focus, publish_dirty_dates="no")
    monkeypatch.setenv("CONSUMER_PUBLISH_DIRTY_DATES", "not-bool")
    with pytest.raises(ConsumerConfigError):
        load_consumer_config(focus_path=focus)
    monkeypatch.setenv("CONSUMER_PUBLISH_DIRTY_DATES", "0")
    cfg_disabled = load_consumer_config(focus_path=focus)
    @contextlib.contextmanager
    def fake_session(*_args: Any, **_kwargs: Any):
        yield SimpleNamespace(is_active=True)

    monkeypatch.setattr(consumer_module, "codex_session", fake_session)
    run_consumer_once(
        db_path=env["db_path"],
        store_dir=env["store"],
        data_dir=env["data"],
        assets_dir=env["assets"],
        config=cfg_disabled,
        runner=lambda *_a, **_k: [],
        now_ms_fn=lambda: NOW,
        now_mono_fn=lambda: 0.0,
    )
    assert list(env["data"].iterdir()) == []
    assert list(env["assets"].iterdir()) == []
    c = _open(env)
    try:
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 1
    finally:
        c.close()

    monkeypatch.setenv("CONSUMER_PUBLISH_DIRTY_DATES", "1")
    cfg_default = load_consumer_config(focus_path=focus)
    assert cfg_default.publish_dirty_dates is True
    run_consumer_once(
        db_path=env["db_path"],
        store_dir=env["store"],
        data_dir=env["data"],
        assets_dir=env["assets"],
        config=cfg_default,
        runner=lambda *_a, **_k: [],
        now_ms_fn=lambda: NOW,
        now_mono_fn=lambda: 0.0,
    )
    records = _curated_records(env)
    assert [record["id"] for record in records] == ["2605.73601"]
    assert records[0]["curated"] is True
    assert _manifest_lines(env) == [f"{CURATED_DATE}_AI_enhanced_English.jsonl"]
    c = _open(env)
    try:
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates").fetchone()[0] == 0
    finally:
        c.close()

def test_curated_registry_matches_filters_unverified_declared_projects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = _new_env(tmp_path, "project_matches")
    c = _open(env)
    try:
        _seed_paper(
            c,
            "2605.74001",
            paper_date="2026-12-10",
            author="Unknown Author",
            author_id="A9999",
            eligible=True,
            summary=(
                "Org-endorsed paper mentioning "
                "https://github.com/Dao-AILab/flash-attention"
            ),
            fetch_token=1,
        )
        _seed_paper(
            c,
            "2605.74002",
            paper_date="2026-12-10",
            fetch_token=2,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    records = {record["id"]: record for record in _curated_records(env)}
    org_record = records["2605.74001"]
    assert org_record["registry_matches"]["projects"] == []
    assert org_record["registry_matches"]["organizations"] == ["Princeton University"]
    assert org_record["identity_resolution"]["matched_projects"] == [
        {
            "project_id": "flash-attention",
            "name": "FlashAttention",
            "basis": "declared_repository_url",
            "author_id": None,
            "verified": False,
        }
    ]
    contrib_record = records["2605.74002"]
    assert contrib_record["registry_matches"]["projects"] == ["FlashAttention"]
    assert any(
        item["verified"] is True and item["basis"] == "core_contributor"
        for item in contrib_record["identity_resolution"]["matched_projects"]
    )


def test_curated_record_validation_rejects_unqualified_or_unverified_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = _new_env(tmp_path, "validation")
    c = _open(env)
    try:
        _seed_paper(c, "2605.74101")
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    original = _curated_records(env)[0]

    def mutated(mutator: Any) -> dict[str, Any]:
        record = json.loads(json.dumps(original))
        mutator(record)
        return record

    def set_empty_endorsements(record: dict[str, Any]) -> None:
        record["identity_resolution"]["endorsements"] = []

    def set_bogus_endorsement(record: dict[str, Any]) -> None:
        record["identity_resolution"]["endorsements"] = ["bogus"]

    def set_bad_matched_authors(record: dict[str, Any]) -> None:
        record["identity_resolution"]["matched_authors"] = "not-a-list"

    def set_bad_matched_projects(record: dict[str, Any]) -> None:
        record["identity_resolution"]["matched_projects"] = ["bad"]

    def set_bad_ambiguous_authors(record: dict[str, Any]) -> None:
        record["identity_resolution"]["ambiguous_authors"] = [123]

    def inject_unverified_project(record: dict[str, Any]) -> None:
        record["identity_resolution"]["matched_projects"] = [
            {
                "project_id": "flash-attention",
                "name": "FlashAttention",
                "basis": "declared_repository_url",
                "author_id": None,
                "verified": False,
            }
        ]
        record["registry_matches"]["projects"] = ["FlashAttention"]

    for mutator in (
        set_empty_endorsements,
        set_bogus_endorsement,
        set_bad_matched_authors,
        set_bad_matched_projects,
        set_bad_ambiguous_authors,
        inject_unverified_project,
    ):
        with pytest.raises(PublisherError):
            validate_jsonl_record(mutated(mutator))


def test_curated_unregistered_legacy_english_replaced_or_pruned_consistently(
    tmp_path: Path,
) -> None:
    from publisher.provenance import (
        SummaryProvenance,
        payload_digest,
        save_summary_provenance_records,
    )

    def prepare_env(root: Path, name: str) -> dict[str, Path]:
        env = _new_env(root, name)
        data = env["data"]
        assets = env["assets"]
        # Pre-start unregistered legacy English file.
        pre = data / "2026-11-30_AI_enhanced_English.jsonl"
        pre.write_text(json.dumps(_legacy_record("2611.90001")) + "\n", encoding="utf-8")
        # Registered preserved_snapshot English file on a managed date.
        registered = data / "2026-12-05_AI_enhanced_English.jsonl"
        registered_bytes = (json.dumps(_legacy_record("2612.90005")) + "\n").encode()
        registered.write_bytes(registered_bytes)
        # Unregistered legacy English files on curated-managed dates.
        unregistered_curated = data / "2026-12-10_AI_enhanced_English.jsonl"
        unregistered_curated.write_text(
            json.dumps(_legacy_record("2612.99991")) + "\n", encoding="utf-8"
        )
        unregistered_empty = data / "2026-12-11_AI_enhanced_English.jsonl"
        unregistered_empty.write_text(
            json.dumps(_legacy_record("2612.99992")) + "\n", encoding="utf-8"
        )
        assets.joinpath("file-list.txt").write_text(
            "2026-11-30_AI_enhanced_English.jsonl\n"
            "2026-12-05_AI_enhanced_English.jsonl\n"
            "2026-12-10_AI_enhanced_English.jsonl\n"
            "2026-12-11_AI_enhanced_English.jsonl\n",
            encoding="utf-8",
        )
        c = _open(env)
        try:
            with write_tx(c):
                save_summary_provenance_records(
                    c,
                    {
                        "2026-12-05": {
                            "English": SummaryProvenance(
                                "preserved_snapshot",
                                payload_digest(registered_bytes),
                                True,
                            )
                        }
                    },
                )
            _seed_paper(c, "2605.74201", paper_date="2026-12-10")
            with write_tx(c):
                c.execute(
                    "INSERT INTO publisher_dirty_dates (paper_date, updated_at) VALUES (?, ?)",
                    ("2026-12-10", NOW),
                )
                c.execute(
                    "INSERT INTO publisher_dirty_dates (paper_date, updated_at) VALUES (?, ?)",
                    ("2026-12-11", NOW),
                )
        finally:
            c.close()
        env["registered_bytes"] = registered_bytes  # type: ignore[assignment]
        env["pre_bytes"] = pre.read_bytes()  # type: ignore[assignment]
        return env

    base = tmp_path / "legacy"
    base.mkdir()
    rebuild_env = prepare_env(base, "rebuild_env")
    drain_env = prepare_env(base, "drain_env")
    kwargs = _run_kwargs(rebuild_env, curated_start_date="2026-12-01")
    rebuild_all_from_db(**kwargs)
    drain_dirty_from_db(
        **_run_kwargs(drain_env, curated_start_date="2026-12-01")
    )
    rebuild_outputs = _outputs(rebuild_env)
    drain_outputs = _outputs(drain_env)
    assert rebuild_outputs == drain_outputs
    for env in (rebuild_env, drain_env):
        records = _curated_records(env)
        assert [record["id"] for record in records] == ["2605.74201"]
        assert all(record["curated"] is True for record in records)
        assert "2612.99991" not in (
            env["data"] / "2026-12-10_AI_enhanced_English.jsonl"
        ).read_text(encoding="utf-8")
        assert not (env["data"] / "2026-12-11_AI_enhanced_English.jsonl").exists()
        assert not (env["data"] / "2026-12-11_AI_enhanced_Evidence.json").exists()
        assert (
            env["data"] / "2026-11-30_AI_enhanced_English.jsonl"
        ).read_bytes() == env["pre_bytes"]
        assert (
            env["data"] / "2026-12-05_AI_enhanced_English.jsonl"
        ).read_bytes() == env["registered_bytes"]
        assert sorted(_manifest_lines(env)) == [
            "2026-11-30_AI_enhanced_English.jsonl",
            "2026-12-05_AI_enhanced_English.jsonl",
            "2026-12-10_AI_enhanced_English.jsonl",
        ]


def test_curated_repository_evidence_ignores_unverified_association_and_late_metadata(
    tmp_path: Path,
) -> None:
    from publisher.curated import load_curated_repository_evidence
    from quality.registry import load_registry_bundle

    registry = load_registry_bundle(REGISTRY_PATH)
    env = _new_env(tmp_path, "repo_provenance")
    c = _open(env)
    try:
        seeded = _seed_paper(c, "2605.74301")
        with write_tx(c):
            c.execute(
                """INSERT INTO quality_repository_declarations (
                       observation_id, arxiv_id, version, repo_key,
                       declared_url, declared_at, declaration_provenance
                   ) VALUES (?, ?, ?, 'Dao-AILab/flash-attention',
                             'https://github.com/Dao-AILab/flash-attention',
                             1000, 'verified_exact')""",
                (seeded.observation_id, seeded.arxiv_id, 1),
            )
            cur_obs = c.execute(
                """INSERT INTO quality_repository_observations (
                       repo_key, canonical_url, archived, stars, forks, pushed_at,
                       observed_at, source, source_version, fetch_token, revision,
                       fact_provenance
                   ) VALUES ('Dao-AILab/flash-attention',
                             'https://github.com/Dao-AILab/flash-attention',
                             0, 10, 2, NULL, 1000, 'github', 'v1', 201, 1,
                             'verified_exact')"""
            )
            observation_id = int(cur_obs.lastrowid)
            # Active legacy association inserted first, linked to same observation.
            cur_legacy = c.execute(
                """INSERT INTO quality_repository_associations (
                       arxiv_id, version, repo_key, declared_url, started_at,
                       started_observation_id, started_revision,
                       declaration_provenance
                   ) VALUES (?, ?, 'legacy/repo',
                             'https://github.com/legacy/repo', 1000, ?, 1,
                             'legacy_unverified')""",
                (seeded.arxiv_id, 1, seeded.observation_id),
            )
            c.execute(
                """INSERT INTO quality_repository_association_observations (
                       association_id, observation_id, linked_at
                   ) VALUES (?, ?, 1000)""",
                (int(cur_legacy.lastrowid), observation_id),
            )
            cur_verified = c.execute(
                """INSERT INTO quality_repository_associations (
                       arxiv_id, version, repo_key, declared_url, started_at,
                       started_observation_id, started_revision,
                       declaration_provenance
                   ) VALUES (?, ?, 'Dao-AILab/flash-attention',
                             'https://github.com/Dao-AILab/flash-attention',
                             1000, ?, 1, 'verified_exact')""",
                (seeded.arxiv_id, 1, seeded.observation_id),
            )
            c.execute(
                """INSERT INTO quality_repository_association_observations (
                       association_id, observation_id, linked_at
                   ) VALUES (?, ?, 1000)""",
                (int(cur_verified.lastrowid), observation_id),
            )
        evidence = load_curated_repository_evidence(
            c,
            arxiv_id="2605.74301",
            version=1,
            registry=registry,
            as_of_ms=NOW,
        )
        accessible = [
            item for item in evidence if item.state == "accessible" and item.verified
        ]
        assert len(accessible) == 1
        assert accessible[0].project_id == "flash-attention"

        # Late backing metadata observation must not admit repository evidence.
        c2 = _open(_new_env(tmp_path, "repo_late_metadata"))
        try:
            late_paper = _seed_paper(c2, "2605.74302")
            with write_tx(c2):
                cur_meta = c2.execute(
                    """INSERT INTO quality_arxiv_metadata_observations (
                           arxiv_id, version, comments, journal_ref, doi,
                           observed_at, source, source_version, fetch_token,
                           revision, identity_provenance
                       ) SELECT arxiv_id, version, comments, journal_ref, doi,
                                3000, source, source_version, 99, revision,
                                identity_provenance
                          FROM quality_arxiv_metadata_observations
                         WHERE observation_id=?""",
                    (late_paper.observation_id,),
                )
                late_meta_id = int(cur_meta.lastrowid)
                cur_late_obs = c2.execute(
                    """INSERT INTO quality_repository_observations (
                           repo_key, canonical_url, archived, stars, forks,
                           pushed_at, observed_at, source, source_version,
                           fetch_token, revision, fact_provenance
                       ) VALUES ('Dao-AILab/flash-attention',
                                 'https://github.com/Dao-AILab/flash-attention',
                                 0, 10, 2, NULL, 1000, 'github', 'v1', 202, 1,
                                 'verified_exact')"""
                )
                late_obs_id = int(cur_late_obs.lastrowid)
                cur_assoc = c2.execute(
                    """INSERT INTO quality_repository_associations (
                           arxiv_id, version, repo_key, declared_url, started_at,
                           started_observation_id, started_revision,
                           declaration_provenance
                       ) VALUES (?, ?, 'Dao-AILab/flash-attention',
                                 'https://github.com/Dao-AILab/flash-attention',
                                 1000, ?, 1, 'verified_exact')""",
                    (late_paper.arxiv_id, 1, late_meta_id),
                )
                c2.execute(
                    """INSERT INTO quality_repository_association_observations (
                           association_id, observation_id, linked_at
                       ) VALUES (?, ?, 1000)""",
                    (int(cur_assoc.lastrowid), late_obs_id),
                )
            assert (
                load_curated_repository_evidence(
                    c2,
                    arxiv_id="2605.74302",
                    version=1,
                    registry=registry,
                    as_of_ms=2000,
                )
                == ()
            )
        finally:
            c2.close()
    finally:
        c.close()


def test_curated_fingerprints_track_start_date_changes_and_avoid_spurious_drain(
    tmp_path: Path,
) -> None:
    # (a) Lowering curated_start_date after rebuild triggers drain publication == full.
    env = _new_env(tmp_path, "start_lowering")
    c = _open(env)
    try:
        _seed_paper(c, "2605.74401", paper_date="2026-12-05")
    finally:
        c.close()
    rebuild_all_from_db(
        **_run_kwargs(env, curated_start_date="2026-12-10")
    )
    assert not (env["data"] / "2026-12-05_AI_enhanced_English.jsonl").exists()
    c = _open(env)
    try:
        stored = c.execute(
            "SELECT value FROM schema_meta WHERE key='quality_manifest_selection_fingerprint_v1'"
        ).fetchone()
        if stored is not None:
            assert "2026-12-05" not in json.loads(stored[0])["dates"]
    finally:
        c.close()
    inc = _copy_env(env, tmp_path / "start_lowering" / "inc")
    full = _copy_env(env, tmp_path / "start_lowering" / "full")
    drain_dirty_from_db(**_run_kwargs(inc, curated_start_date="2026-12-01"))
    rebuild_all_from_db(**_run_kwargs(full, curated_start_date="2026-12-01"))
    assert _outputs(inc) == _outputs(full)
    assert [r["id"] for r in _curated_records(inc, "2026-12-05")] == ["2605.74401"]
    assert [r["id"] for r in _curated_records(full, "2026-12-05")] == ["2605.74401"]

    # (b) Clean rebuild with a Chinese-only managed date -> drain performs zero writes.
    env_b = _new_env(tmp_path, "clean_drain")
    (env_b["data"] / "2026-12-11_AI_enhanced_Chinese.jsonl").write_text(
        '{"id":"2612.11002"}\n', encoding="utf-8"
    )
    (env_b["assets"] / "file-list.txt").write_text(
        "2026-12-11_AI_enhanced_Chinese.jsonl\n", encoding="utf-8"
    )
    c = _open(env_b)
    try:
        _seed_paper(c, "2605.74402", paper_date="2026-12-10")
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env_b, curated_start_date="2026-12-01"))
    before_tree = _outputs(env_b)
    before_inodes = {
        path.name: path.stat().st_ino
        for path in sorted(env_b["data"].iterdir())
        if path.is_file()
    }
    rep = drain_dirty_from_db(**_run_kwargs(env_b, curated_start_date="2026-12-01"))
    assert rep.dates_written == []
    assert rep.evidence_written == []
    assert rep.files_deleted == []
    assert _outputs(env_b) == before_tree
    after_inodes = {
        path.name: path.stat().st_ino
        for path in sorted(env_b["data"].iterdir())
        if path.is_file()
    }
    assert after_inodes == before_inodes

    # (c) Deleting last analysis_results row -> first drain prunes; second drain no-op.
    env_c = _new_env(tmp_path, "emptied_second_drain")
    c = _open(env_c)
    try:
        _seed_paper(c, "2605.74403", paper_date="2026-12-10")
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env_c, curated_start_date="2026-12-01"))
    assert (env_c["data"] / "2026-12-10_AI_enhanced_English.jsonl").exists()
    c = _open(env_c)
    try:
        with write_tx(c):
            c.execute("DELETE FROM analysis_results WHERE arxiv_id='2605.74403'")
    finally:
        c.close()
    drain_dirty_from_db(**_run_kwargs(env_c, curated_start_date="2026-12-01"))
    assert not (env_c["data"] / "2026-12-10_AI_enhanced_English.jsonl").exists()
    assert not (env_c["data"] / "2026-12-10_AI_enhanced_Evidence.json").exists()
    assert _manifest_lines(env_c) == []
    after_first = _outputs(env_c)
    rep_second = drain_dirty_from_db(
        **_run_kwargs(env_c, curated_start_date="2026-12-01")
    )
    assert rep_second.dates_written == []
    assert rep_second.evidence_written == []
    assert rep_second.files_deleted == []
    assert _outputs(env_c) == after_first
