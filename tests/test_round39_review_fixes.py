"""Focused regressions for Round 39 code-review findings."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_publisher_curated as pc
import test_semantic_scholar_enricher as s2
import test_identity_worker as wb
from acquisition.transport import HttpResponse
from publisher.delivery import install_object, parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.identity_storage import (
    get_identity_provider_state,
    identity_provider_wait_until,
)
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata
from quality.semantic_scholar import semantic_scholar_identity_lookup_path
from storage.db import write_tx


def _run_oa(
    c: Any,
    transport: Any,
    *,
    registry_path: str | Path = wb.REGISTRY_PATH,
    clock: Any = None,
    **overrides: Any,
):
    return wb.run_identity_worker(
        c,
        registry_path,
        transport=transport,
        config=wb._config(**overrides),
        clock=clock if clock is not None else (lambda: wb.NOW),
        monotonic=lambda: 0.0,
        disk_free_bytes=lambda: 10**12,
    )


def _run_s2(
    c: Any,
    transport: Any,
    *,
    candidates: Any = None,
    clock: Any = None,
    **overrides: Any,
):
    return s2.run_semantic_scholar_worker(
        c,
        s2.REGISTRY_PATH,
        candidates=[(wb.ARXIV_ID, 1)] if candidates is None else candidates,
        config=s2._s2_config(**overrides),
        transport=transport,
        clock=clock if clock is not None else (lambda: s2.NOW + 10),
        monotonic=lambda: 0.0,
        free_bytes_fn=lambda: 10**12,
    )


def _run_kwargs(env: Any, **overrides: Any) -> dict[str, Any]:
    values = {
        "db_path": env["db_path"],
        "store_dir": env["store"],
        "data_dir": env["data"],
        "assets_dir": env["assets"],
        "current_profile": pc.PROFILE,
        "legacy_profiles": [],
        "now_ms": pc.NOW,
        "curated_only": True,
        "registry_path": pc.REGISTRY_PATH,
        "curated_start_date": "2026-12-01",
    }
    values.update(overrides)
    return values


def _non_curated_kwargs(env: Any, **overrides: Any) -> dict[str, Any]:
    values = {
        "db_path": env["db_path"],
        "store_dir": env["store"],
        "data_dir": env["data"],
        "assets_dir": env["assets"],
        "current_profile": pc.PROFILE,
        "legacy_profiles": [],
        "now_ms": pc.NOW,
        "curated_only": False,
    }
    values.update(overrides)
    return values


def _convert_env_to_digest(
    env: dict[str, Path], dates: list[str]
) -> dict[str, Any]:
    data = env["data"]
    assets = env["assets"]
    manifest: dict[str, Any] = {"schema_version": 1, "dates": {}}
    for date in dates:
        en_path = data / f"{date}_AI_enhanced_English.jsonl"
        en_digest = install_object(data, en_path.read_bytes())
        entry: dict[str, Any] = {
            "summaries": {
                "English": {
                    "digest": en_digest,
                    "provenance": "db_published",
                }
            }
        }
        ev_path = data / evidence_filename_for_date(date)
        if ev_path.is_file():
            entry["evidence_digest"] = install_object(data, ev_path.read_bytes())
        manifest["dates"][date] = entry
    payload = (
        json.dumps(
            manifest,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    )
    (assets / "file-list.txt").write_text(payload, encoding="utf-8")
    return manifest


def test_non_curated_dirty_preserves_legacy_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key in (
        "QUALITY_CURATED_ONLY",
        "QUALITY_RANKING_REGISTRY_DIR",
        "QUALITY_RANKING_RULE_VERSION",
        "QUALITY_CURATED_START_DATE",
    ):
        monkeypatch.delenv(key, raising=False)
    env = pc._new_env(tmp_path, "legacy_snapshot")
    date = "2026-12-10"
    name = f"{date}_AI_enhanced_English.jsonl"
    payload = (
        json.dumps(pc._legacy_record("2612.99999"), ensure_ascii=False) + "\n"
    ).encode("utf-8")
    (env["data"] / name).write_bytes(payload)
    (env["assets"] / "file-list.txt").write_text(name + "\n", encoding="utf-8")
    c = pc._open(env)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO publisher_dirty_dates (paper_date, updated_at) "
                "VALUES (?, ?)",
                (date, pc.NOW),
            )
    finally:
        c.close()

    drain_dirty_from_db(**_non_curated_kwargs(env))
    assert (env["data"] / name).read_bytes() == payload
    assert (env["assets"] / "file-list.txt").read_text(encoding="utf-8").splitlines() == [
        name
    ]


def test_curated_digest_rebuild_preserves_historical_entry_digests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "digest_historical")
    date = "2026-12-10"
    c = pc._open(env)
    try:
        pc._seed_paper(c, "2605.73101", paper_date=date)
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-01"))
    digest = _convert_env_to_digest(env, [date])
    summary_digest = digest["dates"][date]["summaries"]["English"]["digest"]
    evidence_digest = digest["dates"][date]["evidence_digest"]

    rebuild_all_from_db(**_run_kwargs(env, curated_start_date="2026-12-15"))
    active = parse_digest_manifest(
        (env["assets"] / "file-list.txt").read_bytes()
    )
    assert date in active["dates"]
    assert active["dates"][date]["summaries"]["English"]["digest"] == summary_digest
    assert active["dates"][date]["evidence_digest"] == evidence_digest


def test_openalex_expired_primary_observation_refetches_after_s2_refresh(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "oa_primary_ttl")
    try:
        first = _run_oa(
            c,
            wb._QueueTransport(wb._ok_response()),
            clock=lambda: 1000,
        )
        assert first.status == "completed"
        s2_result = _run_s2(
            c,
            wb._QueueTransport(s2._s2_response(s2._s2_payload())),
            clock=lambda: 1500,
        )
        assert s2_result.status == "completed"
        latest = c.execute(
            "SELECT observed_at FROM quality_identity_resolutions "
            "ORDER BY resolution_id DESC LIMIT 1"
        ).fetchone()
        assert latest is not None and int(latest["observed_at"]) == 1500

        second_transport = wb._QueueTransport(wb._ok_response())
        second = _run_oa(
            c,
            second_transport,
            clock=lambda: 2500,
            ttl_ms=1000,
        )
        assert second.requests_sent == 1
        assert len(second_transport.calls) == 1
        assert second.outcomes[0].outcome != "cached_resolution"
    finally:
        c.close()


def test_openalex_redirect_hops_respect_min_interval(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "oa_redirect_spacing")
    try:
        equivalent = (
            "/works?per-page=10&filter=doi%3A10.48550%2Farxiv."
            f"{wb.ARXIV_ID}"
        )
        transport = wb._QueueTransport(
            HttpResponse(
                status=302,
                headers={"Location": f"https://api.openalex.org{equivalent}"},
                body=b"",
            ),
            wb._ok_response(),
        )
        result = _run_oa(
            c,
            transport,
            clock=lambda: 1500,
            min_interval_ms=3000,
        )
        assert len(transport.calls) == 1
        assert result.requests_sent == 1
        assert result.stopped_reason == "ceiling_exceeded"
    finally:
        c.close()


def test_s2_redirect_persists_spacing_after_fetch(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "s2_redirect_persist")
    try:
        requested = semantic_scholar_identity_lookup_path(wb.ARXIV_ID, 1)
        path, query = requested.split("?", 1)
        equivalent = (
            f"https://{s2.SEMANTIC_SCHOLAR_API_HOST}{path}?"
            f"{query.replace(',', '%2C')}"
        )
        clock = {"now": 1500}
        transport = wb._QueueTransport(
            HttpResponse(
                status=302,
                headers={"Location": equivalent},
                body=b"",
            ),
            s2._s2_response(s2._s2_payload()),
        )

        def advance(_request: Any) -> None:
            clock["now"] = 1601

        transport.before_call = advance
        result = _run_s2(
            c,
            transport,
            clock=lambda: clock["now"],
            min_interval_ms=100,
        )
        assert len(transport.calls) == 2
        assert result.requests_sent == 2
        state = get_identity_provider_state(c, "semantic_scholar")
        assert state is not None
        assert state.last_attempt_at == 1601
        assert (
            identity_provider_wait_until(
                c, "semantic_scholar", 1601, min_interval_ms=100
            )
            == 1701
        )
    finally:
        c.close()


def test_venue_evidence_requires_venue_specific_acceptance_and_excludes_workshops() -> None:
    table = load_venue_table()

    def metadata(comments: str | None, journal_ref: str | None = None) -> Any:
        return SimpleNamespace(
            identity_provenance="verified_exact",
            source="arxiv",
            observed_at=1000,
            comments=comments,
            journal_ref=journal_ref,
            doi="10.1000/example",
        )

    assert venue_evidence_from_metadata(
        metadata("Accepted at Foo 2025, builds on prior work at ICML 2025"), table
    ) == ()
    assert venue_evidence_from_metadata(
        metadata("Accepted at the NeurIPS 2025 Workshop on Efficient AI"), table
    ) == ()
    assert venue_evidence_from_metadata(
        metadata("Accepted at Foo 2025 and compares to ICML 2025"), table
    ) == ()
    only_icml = venue_evidence_from_metadata(
        metadata("Accepted at ICML 2025, builds on prior work at NeurIPS 2025"),
        table,
    )
    assert [(item.venue_id, item.year) for item in only_icml] == [("ICML", 2025)]
    assert venue_evidence_from_metadata(
        metadata("Accepted at NeurIPS 2025"), table
    )[0].venue_id == "NeurIPS"
    assert venue_evidence_from_metadata(
        metadata("Accepted for publication at NeurIPS 2025"), table
    )[0].venue_id == "NeurIPS"
    assert venue_evidence_from_metadata(
        metadata(None, "NeurIPS 2025"), table
    )[0].venue_id == "NeurIPS"


def test_curated_digest_empty_date_fingerprint_is_stable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "digest_empty_curated")
    date = "2026-12-10"
    (env["assets"] / "file-list.txt").write_text(
        '{"dates":{},"schema_version":1}\n', encoding="utf-8"
    )
    c = pc._open(env)
    try:
        pc._seed_paper(
            c,
            "2605.73201",
            paper_date=date,
            author="Unknown Author",
            author_id="A9999",
            eligible=False,
            fetch_token=2,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_run_kwargs(env, now_ms=pc.NOW))
    c = pc._open(env)
    try:
        stored_row = c.execute(
            "SELECT value FROM schema_meta "
            "WHERE key='quality_manifest_selection_fingerprint_v1'"
        ).fetchone()
        assert stored_row is not None
        stored = json.loads(str(stored_row["value"]))
        assert date in stored["dates"]
    finally:
        c.close()
    manifest_path = env["assets"] / "file-list.txt"
    before = manifest_path.read_bytes()
    before_stat = manifest_path.stat()
    for offset in range(3):
        rep = drain_dirty_from_db(**_run_kwargs(env, now_ms=pc.NOW + offset + 1))
        assert rep.dates_written == []
        assert manifest_path.read_bytes() == before
        current = manifest_path.stat()
        assert (current.st_ino, current.st_mtime_ns) == (
            before_stat.st_ino,
            before_stat.st_mtime_ns,
        )
