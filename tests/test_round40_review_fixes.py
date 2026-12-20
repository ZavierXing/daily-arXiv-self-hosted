"""Focused regressions for Round 40 code-review findings."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_identity_worker as wb
import test_publisher_curated as pc
import test_semantic_scholar_enricher as s2
from acquisition.transport import HttpResponse
from deploy.api import store
from publisher.cutover import cutover_to_digest
from publisher.delivery import parse_digest_manifest, read_object_bytes
from publisher.publisher import rebuild_all_from_db
from quality.publication_state import mark_dates_dirty
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata
from quality.semantic_scholar import semantic_scholar_identity_lookup_path
from storage.db import write_tx


def _run_oa(
    c: Any,
    transport: Any,
    *,
    clock: Any,
    **overrides: Any,
):
    return wb.run_identity_worker(
        c,
        wb.REGISTRY_PATH,
        transport=transport,
        config=wb._config(**overrides),
        clock=clock,
        monotonic=lambda: 0.0,
        disk_free_bytes=lambda: 10**12,
    )


def _run_s2(
    c: Any,
    transport: Any,
    *,
    candidates: Any,
    clock: Any,
    **overrides: Any,
):
    return s2.run_semantic_scholar_worker(
        c,
        s2.REGISTRY_PATH,
        candidates=candidates,
        config=s2._s2_config(**overrides),
        transport=transport,
        clock=clock,
        monotonic=lambda: 0.0,
        free_bytes_fn=lambda: 10**12,
    )


def _seed_curated_pair(env: dict[str, Path]) -> str:
    date = "2026-12-10"
    c = pc._open(env)
    try:
        pc._seed_paper(c, "2605.74001", paper_date=date)
        pc._seed_paper(
            c,
            "2605.74002",
            paper_date=date,
            author="Unknown Author",
            author_id="A9999",
            eligible=False,
            fetch_token=2,
        )
    finally:
        c.close()
    return date


@pytest.mark.parametrize("pending_rebuild", [False, True])
def test_digest_cutover_honors_curated_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pending_rebuild: bool
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, f"cutover_curated_{pending_rebuild}")
    date = _seed_curated_pair(env)
    rebuild_all_from_db(
        db_path=env["db_path"],
        store_dir=env["store"],
        data_dir=env["data"],
        assets_dir=env["assets"],
        current_profile=pc.PROFILE,
        legacy_profiles=[],
        now_ms=pc.NOW,
        curated_only=False,
    )
    c = pc._open(env)
    try:
        with write_tx(c):
            mark_dates_dirty(c, [date], pc.NOW)
            if pending_rebuild:
                c.execute(
                    "INSERT OR REPLACE INTO schema_meta(key, value) "
                    "VALUES ('publisher_rebuild_pending', '1')"
                )
    finally:
        c.close()

    cutover_to_digest(
        db_path=env["db_path"],
        store_dir=env["store"],
        data_dir=env["data"],
        assets_dir=env["assets"],
        current_profile=pc.PROFILE,
        legacy_profiles=[],
        now_ms=pc.NOW,
        curated_only=True,
        registry_path=pc.REGISTRY_PATH,
        curated_start_date="2026-12-01",
    )

    manifest = parse_digest_manifest(
        (env["assets"] / "file-list.txt").read_bytes()
    )
    assert date in manifest["dates"]
    digest = manifest["dates"][date]["summaries"]["English"]["digest"]
    payload = read_object_bytes(env["data"], digest)
    records = [
        json.loads(line)
        for line in payload.decode("utf-8").splitlines()
        if line.strip()
    ]
    assert [record["id"] for record in records] == ["2605.74001"]
    assert records[0]["curated"] is True
    assert records[0]["quality_rank"] == 1
    assert "quality_components" in records[0]
    assert "registry_snapshot_id" in records[0]


def test_openalex_redirect_spacing_resumes_and_reaches_next_candidate(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "oa_redirect_progress")
    second_id = "2605.12346"
    try:
        wb._seed_metadata(c, second_id, fetch_token=2, revision=2)
        equivalent = (
            "/works?per-page=10&filter=doi%3A10.48550%2Farxiv."
            f"{wb.ARXIV_ID}"
        )
        redirect = HttpResponse(
            status=302,
            headers={"Location": f"https://api.openalex.org{equivalent}"},
            body=b"",
        )

        first_transport = wb._QueueTransport(redirect)
        first = _run_oa(
            c,
            first_transport,
            clock=lambda: 1000,
            min_interval_ms=3000,
        )
        assert len(first_transport.calls) == 1
        assert first.requests_sent == 1
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key="
            "'quality_identity_pending_redirect_v1'"
        ).fetchone() is not None

        second_transport = wb._QueueTransport(wb._ok_response(wb.ARXIV_ID))
        second = _run_oa(
            c,
            second_transport,
            clock=lambda: 4000,
            min_interval_ms=3000,
        )
        assert len(second_transport.calls) == 1
        assert second.requests_sent == 1
        assert any(
            item.arxiv_id == wb.ARXIV_ID and item.outcome == "found"
            for item in second.outcomes
        )
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key="
            "'quality_identity_pending_redirect_v1'"
        ).fetchone() is None

        third_transport = wb._QueueTransport(wb._ok_response(second_id))
        third = _run_oa(
            c,
            third_transport,
            clock=lambda: 7000,
            min_interval_ms=3000,
        )
        assert len(third_transport.calls) == 1
        assert third.requests_sent == 1
        assert any(
            item.arxiv_id == second_id and item.outcome == "found"
            for item in third.outcomes
        )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations "
            "WHERE provider='openalex' AND arxiv_id=?",
            (second_id,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_s2_redirect_spacing_resumes_and_reaches_next_candidate(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "s2_redirect_progress")
    second_id = "2605.12346"
    candidates = [(wb.ARXIV_ID, 1), (second_id, 1)]
    try:
        wb._seed_metadata(c, second_id, fetch_token=2, revision=2)
        requested = semantic_scholar_identity_lookup_path(wb.ARXIV_ID, 1)
        path, query = requested.split("?", 1)
        equivalent = (
            f"https://{s2.SEMANTIC_SCHOLAR_API_HOST}{path}?"
            f"{query.replace(',', '%2C')}"
        )
        redirect = s2._s2_response(
            status=302,
            headers={"Location": equivalent},
            body=b"",
        )

        first_transport = wb._QueueTransport(redirect)
        first = _run_s2(
            c,
            first_transport,
            candidates=candidates,
            clock=lambda: 1000,
            min_interval_ms=3000,
        )
        assert len(first_transport.calls) == 1
        assert first.requests_sent == 1

        second_transport = wb._QueueTransport(
            s2._s2_response(s2._s2_payload(wb.ARXIV_ID))
        )
        second = _run_s2(
            c,
            second_transport,
            candidates=candidates,
            clock=lambda: 4000,
            min_interval_ms=3000,
        )
        assert len(second_transport.calls) == 1
        assert second.requests_sent == 1

        third_transport = wb._QueueTransport(
            s2._s2_response(
                s2._s2_payload(second_id, paper_id="S2PAPER2")
            )
        )
        third = _run_s2(
            c,
            third_transport,
            candidates=candidates,
            clock=lambda: 7000,
            min_interval_ms=3000,
        )
        assert len(third_transport.calls) == 1
        assert third.requests_sent == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations "
            "WHERE provider='semantic_scholar' AND arxiv_id=?",
            (second_id,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_venue_year_must_be_adjacent_to_controlled_venue() -> None:
    table = load_venue_table()

    def metadata(
        comments: str | None = None, journal_ref: str | None = None
    ) -> Any:
        return SimpleNamespace(
            identity_provenance="verified_exact",
            source="arxiv",
            observed_at=1000,
            comments=comments,
            journal_ref=journal_ref,
            doi="10.1000/example",
        )

    assert venue_evidence_from_metadata(
        metadata(comments="Accepted at ICML, code released in 2025"), table
    ) == ()
    assert venue_evidence_from_metadata(
        metadata(journal_ref="ICML, code released in 2025"), table
    ) == ()
    assert venue_evidence_from_metadata(
        metadata(comments="Accepted at ICML, 2025"), table
    )[0].venue_id == "ICML"
    assert venue_evidence_from_metadata(
        metadata(comments="Accepted at ICML 2025"), table
    )[0].year == 2025
    assert venue_evidence_from_metadata(
        metadata(journal_ref="ICML 2025"), table
    )[0].year == 2025
    assert venue_evidence_from_metadata(
        metadata(comments="Accepted at ICML, 2025"), table
    )[0].year == 2025


def test_duplicate_import_preserves_existing_curated_mark_metadata(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = isolated_env["db_path"]
    monkeypatch.setattr(store, "DB_PATH", str(db_path))
    monkeypatch.setenv("ARXIV_STORE_DIR", str(isolated_env["store_dir"]))
    store.initialize_database()
    pid = "2605.74051"
    current = {
        "title": "Newer title",
        "url": f"https://arxiv.org/abs/{pid}",
        "date": "2026-12-10",
        "categories": ["cs.LG"],
        "relevance_score": 9,
        "topic": "sys",
        "recordKind": "curated",
        "curated": True,
        "quality_rank": 1,
        "quality_score": 88.5,
        "quality_coverage": 0.65,
        "quality_rule_version": "v1",
        "quality_tags": ["verified_author"],
    }
    store.mark_put("alice", pid, current)
    imported = dict(current)
    imported.update(
        {
            "title": "Older title",
            "date": "2026-12-01",
            "quality_rank": 99,
            "quality_score": 12.5,
            "quality_coverage": 0.1,
            "quality_rule_version": "v0",
            "quality_tags": ["old"],
            "marked_at": 100,
        }
    )
    path = tmp_path / "marks.json"
    path.write_text(json.dumps({pid: imported}), encoding="utf-8")
    assert store.import_marks_json(str(path), "alice") == 1

    marks = store.mark_list("alice")
    assert len(marks) == 1
    mark = marks[0]
    assert mark["title"] == "Newer title"
    assert mark["date"] == "2026-12-10"
    assert mark["quality_rank"] == 1
    assert mark["quality_score"] == 88.5
    assert mark["quality_coverage"] == 0.65
    assert mark["quality_tags"] == ["verified_author"]
