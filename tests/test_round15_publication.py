"""Round 15 policy, locale provenance, and worker/preparation regressions."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
import quality.worker as worker_module
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from publisher.render import evidence_filename_for_date
from quality.eligibility import DAY_MS, FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
    GITHUB_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.publication_state import (
    configure_publication_policy,
    freshness_reconciliation_complete,
    load_effective_policy,
)
from quality.storage import (
    allocate_fetch_token,
    record_citation_observation,
)
from quality.targets import create_target_set
from quality.worker import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_TERMINAL,
    WorkerFetchResult,
    WorkerSettlement,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, write_tx
from storage.schema import compute_content_hash
from tests.test_round12_publication import (
    DATE,
    DATE2,
    DATE3,
    NOW,
    _add_analysis,
    _bump_fetch,
    _dirty_rows,
    _init_store,
    _read_manifest,
    _read_summary,
    _seed_version,
    _write_manifest,
)
from tests.test_round13_publication import _policy
from tests.test_worker import _context, _seed_versioned_paper


def _short_policy() -> FreshnessPolicy:
    return _policy(citation_ms=100)


def _long_policy() -> FreshnessPolicy:
    return _policy(citation_ms=1000)


def test_task7a_policy_change_recovers_after_interruption_shortening_and_lengthening(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        aid = "2612.25101"
        _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
        long = _long_policy()
        short = _short_policy()
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 10,
            fetch_token=_bump_fetch(c, NOW + 10),
            policy=long,
        ).accepted
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 20,
            policy=long,
        )
        assert freshness_reconciliation_complete(c, long) is True

        original_reconcile = publisher_module.reconcile_freshness_events

        def interrupted(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("interrupted after policy commit")

        monkeypatch.setattr(
            publisher_module, "reconcile_freshness_events", interrupted
        )
        with pytest.raises(RuntimeError, match="interrupted after policy commit"):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 50,
                policy=short,
            )
        monkeypatch.setattr(
            publisher_module, "reconcile_freshness_events", original_reconcile
        )
        assert load_effective_policy(c) == short
        assert freshness_reconciliation_complete(c, short) is False

        # Reopen at the advertised short deadline and resume reconciliation.
        reopened = conn(
            db_path=isolated_env["db_path"],
            store_dir=isolated_env["store_dir"],
        )
        try:
            expired = drain_dirty_from_db(
                reopened,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 110,
                policy=None,
            )
        finally:
            reopened.close()
        assert expired.dates_written == [DATE]
        citation = _read_summary(
            data_dir / f"{DATE}_AI_enhanced_English.jsonl"
        )[0]["evidence"]["citations"][aid]
        assert citation["current"] is False
        assert citation["freshness_deadline"] == NOW + 110
        assert freshness_reconciliation_complete(c, short) is True

        # Lengthening interrupted before reconciliation revives the deadline on reopen.
        aid2 = "2612.25102"
        _seed_version(c, aid2, version=1, paper_date=DATE2, now_ms=NOW)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=NOW)
        assert record_citation_observation(
            c,
            arxiv_id=aid2,
            citation_count=2,
            returned_arxiv_id=aid2,
            now_ms=NOW + 210,
            fetch_token=_bump_fetch(c, NOW + 210),
            policy=short,
        ).accepted
        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 220,
            policy=short,
        )
        monkeypatch.setattr(
            publisher_module, "reconcile_freshness_events", interrupted
        )
        with pytest.raises(RuntimeError, match="interrupted after policy commit"):
            drain_dirty_from_db(
                c,
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                legacy_profiles=[LEGACY_IMPORT_PROFILE],
                now_ms=NOW + 230,
                policy=long,
            )
        monkeypatch.setattr(
            publisher_module, "reconcile_freshness_events", original_reconcile
        )
        assert load_effective_policy(c) == long
        assert freshness_reconciliation_complete(c, long) is False
        revived = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 310,
            policy=None,
        )
        assert revived.dates_written == [DATE, DATE2]
        revived_citation = _read_summary(
            data_dir / f"{DATE2}_AI_enhanced_English.jsonl"
        )[0]["evidence"]["citations"][aid2]
        assert revived_citation["current"] is True
        assert revived_citation["freshness_deadline"] == NOW + 1210
        at_long_deadline = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 1210,
            policy=None,
        )
        assert at_long_deadline.dates_written == [DATE, DATE2]
        assert _read_summary(
            data_dir / f"{DATE2}_AI_enhanced_English.jsonl"
        )[0]["evidence"]["citations"][aid2]["current"] is False
    finally:
        c.close()


def test_task7a_worker_claim_resolves_shortened_policy_between_claims(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        context = _context()
        aid1 = "2612.25111"
        aid2 = "2612.25112"
        _seed_versioned_paper(c, aid1, version=1, now_ms=NOW)
        _seed_versioned_paper(c, aid2, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[aid1, aid2])
        long = _long_policy()
        short = _short_policy()
        configure_publication_policy(c, long)
        assert record_citation_observation(
            c,
            arxiv_id=aid2,
            citation_count=4,
            returned_arxiv_id=aid2,
            now_ms=NOW + 20,
            fetch_token=_bump_fetch(c, NOW + 20),
            policy=long,
        ).accepted
        clock = [NOW + 310]
        initialize_worker_run(
            c,
            run_id="mid_run_policy",
            now_ms=clock[0],
            lease_ms=1000,
            retry_delay_ms=500,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 5},
        )
        original_claim = worker_module._claim_next_work
        claims = {"n": 0}

        def claim_then_shorten(*args: Any, **kwargs: Any) -> Any:
            claimed = original_claim(*args, **kwargs)
            if claimed is not None:
                claims["n"] += 1
                if claims["n"] == 1:
                    configure_publication_policy(c, short)
            return claimed

        monkeypatch.setattr(worker_module, "_claim_next_work", claim_then_shorten)
        invoked: list[str] = []

        def handler(ctx: Any) -> WorkerFetchResult:
            invoked.append(ctx.item.arxiv_id)
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={SOURCE_CITATION: handler},
            run_id="mid_run_policy",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=2,
            policy=long,
        )
        assert invoked == [aid1, aid2]
        assert result.claimed_count == 2
        assert all(
            item.last_outcome == WORK_OUTCOME_TERMINAL
            for item in result.state.items
        )
    finally:
        c.close()


def _english_snapshot(arxiv_id: str, title: str, *, version: int = 1) -> bytes:
    row = {
        "id": f"{arxiv_id}v{version}" if version else arxiv_id,
        "version": version,
        "title": title,
        "summary": "snapshot summary",
        "authors": ["A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
    }
    return (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")


def test_task7b_legacy_coexistence_evidence_only_preserves_and_selection_replaces(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        selected_id = "2612.25121"
        snapshot_id = "2612.25122"
        _seed_version(c, selected_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, selected_id, 1, relevance=9, now_ms=NOW)
        _seed_version(c, snapshot_id, version=1, paper_date=DATE3, now_ms=NOW + 1)
        en_name = f"{DATE}_AI_enhanced_English.jsonl"
        snapshot_bytes = _english_snapshot(snapshot_id, "Legacy Snapshot B")
        (data_dir / en_name).write_bytes(snapshot_bytes)
        _write_manifest(assets_dir, [en_name])
        policy = _policy()

        clean = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        assert clean.dates_written == []
        assert (data_dir / en_name).read_bytes() == snapshot_bytes
        assert _read_manifest(assets_dir) == [en_name]

        # Citation-only evidence work preserves the carried snapshot B and does not project A.
        assert record_citation_observation(
            c,
            arxiv_id=snapshot_id,
            citation_count=9,
            returned_arxiv_id=snapshot_id,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        assert _dirty_rows(c) == [(DATE, NOW + 200)]
        evidence_only = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        assert evidence_only.dates_written == []
        assert (data_dir / en_name).read_bytes() == snapshot_bytes
        assert _read_manifest(assets_dir) == [en_name]
        sidecar = json.loads(
            (data_dir / evidence_filename_for_date(DATE)).read_text(
                encoding="utf-8"
            )
        )
        assert snapshot_id in sidecar["members"]
        assert selected_id not in sidecar["members"]
        assert (
            sidecar["members"][snapshot_id]["locales"]["English"]["source"]
            == "preserved_snapshot"
        )
        assert (
            sidecar["members"][snapshot_id]["citations"]["count"] == 9
        )

        # A selection change authorizes snapshot-to-DB replacement with A provenance.
        with write_tx(c):
            c.execute(
                "UPDATE analysis_results SET relevance=10 WHERE arxiv_id=? AND version=1",
                (selected_id,),
            )
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, NOW + 400),
            )
        replaced = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 500,
            policy=policy,
        )
        assert replaced.dates_written == [DATE]
        records = _read_summary(data_dir / en_name)
        assert [row["id"] for row in records] == [selected_id]
        assert records[0]["relevance_score"] == 10
        sidecar_after = json.loads(
            (data_dir / evidence_filename_for_date(DATE)).read_text(
                encoding="utf-8"
            )
        )
        assert selected_id in sidecar_after["members"]
        assert snapshot_id not in sidecar_after["members"]

        # Confirmed DB removal drops the DB-managed summary.
        with write_tx(c):
            c.execute(
                "DELETE FROM analysis_results WHERE arxiv_id=?", (selected_id,)
            )
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, NOW + 600),
            )
        removed = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 700,
            policy=policy,
        )
        assert en_name in removed.files_deleted
        assert not (data_dir / en_name).exists()
        assert en_name not in _read_manifest(assets_dir)
    finally:
        c.close()


def test_task7b_core_dirty_then_evidence_change_still_replaces_legacy_snapshot(
    isolated_env: dict[str, Path],
) -> None:
    from quality.publication_state import load_evidence_dirty_tokens

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        selected_id = "2612.25125"
        snapshot_id = "2612.25126"
        _seed_version(c, selected_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, selected_id, 1, relevance=9, now_ms=NOW)
        _seed_version(c, snapshot_id, version=1, paper_date=DATE, now_ms=NOW + 1)
        en_name = f"{DATE}_AI_enhanced_English.jsonl"
        snapshot_bytes = _english_snapshot(snapshot_id, "Core Snapshot")
        (data_dir / en_name).write_bytes(snapshot_bytes)
        _write_manifest(assets_dir, [en_name])
        policy = _policy()
        drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=policy,
        )
        # A core selection change commits dirty first.
        with write_tx(c):
            c.execute(
                "UPDATE analysis_results SET relevance=10 WHERE arxiv_id=? AND version=1",
                (selected_id,),
            )
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)""",
                (DATE, NOW + 200),
            )
        # A later evidence-only write must not reclassify the mixed dirty token.
        assert record_citation_observation(
            c,
            arxiv_id=snapshot_id,
            citation_count=3,
            returned_arxiv_id=snapshot_id,
            now_ms=NOW + 230,
            fetch_token=_bump_fetch(c, NOW + 230),
            policy=policy,
        ).accepted
        dirty = _dirty_rows(c)
        assert [date for date, _ in dirty] == [DATE]
        assert load_evidence_dirty_tokens(c).get(DATE) != dirty[0][1]

        replaced = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 300,
            policy=policy,
        )
        assert replaced.dates_written == [DATE]
        records = _read_summary(data_dir / en_name)
        assert [row["id"] for row in records] == [selected_id]
        assert records[0]["relevance_score"] == 10
        assert _dirty_rows(c) == []
    finally:
        c.close()


def test_task7b_digest_snapshot_replacement_projects_only_db_locale_and_matches_rebuild(
    isolated_env: dict[str, Path],
) -> None:
    from publisher.delivery import (
        digest_manifest_bytes,
        install_object,
        parse_digest_manifest,
        read_object_bytes,
    )

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        selected_id = "2612.25131"
        snapshot_id = "2612.25132"
        _seed_version(c, selected_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, selected_id, 1, relevance=9, now_ms=NOW)
        _seed_version(c, snapshot_id, version=1, paper_date=DATE3, now_ms=NOW + 1)
        policy = _policy()
        assert record_citation_observation(
            c,
            arxiv_id=selected_id,
            citation_count=3,
            returned_arxiv_id=selected_id,
            now_ms=NOW + 10,
            fetch_token=_bump_fetch(c, NOW + 10),
            policy=policy,
        ).accepted
        snapshot_digest = install_object(
            data_dir, _english_snapshot(snapshot_id, "Digest Snapshot B")
        )
        initial_manifest = {
            "schema_version": 1,
            "dates": {
                DATE: {
                    "summaries": {
                        "English": {
                            "digest": snapshot_digest,
                            "provenance": "preserved_snapshot",
                        }
                    }
                }
            },
        }
        (assets_dir / "file-list.txt").write_bytes(
            digest_manifest_bytes(initial_manifest)
        )
        # A core dirty commit authorizes snapshot-to-DB replacement.
        with write_tx(c):
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, NOW + 200),
            )
        as_of = NOW + 300
        drain = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of,
            policy=policy,
        )
        assert drain.dates_written == [DATE]
        manifest_bytes = (assets_dir / "file-list.txt").read_bytes()
        manifest = parse_digest_manifest(manifest_bytes)
        summaries = manifest["dates"][DATE]["summaries"]
        assert summaries["English"]["provenance"] == "db_published"
        assert summaries["English"]["digest"] != snapshot_digest
        evidence_digest = manifest["dates"][DATE]["evidence_digest"]
        evidence = json.loads(
            read_object_bytes(data_dir, evidence_digest).decode("utf-8")
        )
        assert selected_id in evidence["members"]
        assert snapshot_id not in evidence["members"]
        assert list(evidence["locales"]["English"]) == [selected_id]

        rebuild_all_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=as_of,
            policy=policy,
        )
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes
    finally:
        c.close()


def test_task7b_digest_evidence_only_preserves_snapshot_then_selection_replaces(
    isolated_env: dict[str, Path],
) -> None:
    from publisher.delivery import (
        digest_manifest_bytes,
        install_object,
        parse_digest_manifest,
        read_object_bytes,
    )

    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        selected_id = "2612.25151"
        snapshot_id = "2612.25152"
        _seed_version(c, selected_id, version=1, paper_date=DATE, now_ms=NOW)
        _add_analysis(c, selected_id, 1, relevance=9, now_ms=NOW)
        _seed_version(c, snapshot_id, version=1, paper_date=DATE, now_ms=NOW + 1)
        snapshot_bytes = _english_snapshot(snapshot_id, "Digest Evidence Snapshot")
        snapshot_digest = install_object(data_dir, snapshot_bytes)
        initial_manifest = {
            "schema_version": 1,
            "dates": {
                DATE: {
                    "summaries": {
                        "English": {
                            "digest": snapshot_digest,
                            "provenance": "preserved_snapshot",
                        }
                    }
                }
            },
        }
        manifest_bytes = digest_manifest_bytes(initial_manifest)
        (assets_dir / "file-list.txt").write_bytes(manifest_bytes)
        policy = _policy()

        # Clean drain bootstraps membership and baseline selection fingerprint.
        clean = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 50,
            policy=policy,
        )
        assert clean.dates_written == []
        assert (assets_dir / "file-list.txt").read_bytes() == manifest_bytes

        # Citation-only work for the carried snapshot keeps its bytes and provenance.
        assert record_citation_observation(
            c,
            arxiv_id=snapshot_id,
            citation_count=5,
            returned_arxiv_id=snapshot_id,
            now_ms=NOW + 100,
            fetch_token=_bump_fetch(c, NOW + 100),
            policy=policy,
        ).accepted
        evidence_only = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 200,
            policy=policy,
        )
        assert evidence_only.dates_written == [DATE]
        after_evidence = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        assert after_evidence["dates"][DATE]["summaries"]["English"] == {
            "digest": snapshot_digest,
            "provenance": "preserved_snapshot",
        }
        evidence = json.loads(
            read_object_bytes(
                data_dir, after_evidence["dates"][DATE]["evidence_digest"]
            ).decode("utf-8")
        )
        assert set(evidence["locales"]["English"]) == {snapshot_id}
        assert snapshot_id in evidence["members"]
        assert selected_id not in evidence["members"]
        assert (
            evidence["members"][snapshot_id]["locales"]["English"]["source"]
            == "preserved_snapshot"
        )
        assert evidence["members"][snapshot_id]["citations"]["count"] == 5

        # Authorized DB selection change replaces the snapshot at the next commit.
        with write_tx(c):
            c.execute(
                "UPDATE analysis_results SET relevance=10 WHERE arxiv_id=? AND version=1",
                (selected_id,),
            )
            c.execute(
                """INSERT INTO publisher_dirty_dates(paper_date, updated_at)
                   VALUES (?, ?)
                   ON CONFLICT(paper_date) DO UPDATE SET
                       updated_at=MAX(excluded.updated_at, publisher_dirty_dates.updated_at+1)""",
                (DATE, NOW + 300),
            )
        replaced = drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 400,
            policy=policy,
        )
        assert replaced.dates_written == [DATE]
        final_manifest = parse_digest_manifest(
            (assets_dir / "file-list.txt").read_bytes()
        )
        final_entry = final_manifest["dates"][DATE]
        assert final_entry["summaries"]["English"]["provenance"] == "db_published"
        assert final_entry["summaries"]["English"]["digest"] != snapshot_digest
        final_evidence = json.loads(
            read_object_bytes(data_dir, final_entry["evidence_digest"]).decode(
                "utf-8"
            )
        )
        assert set(final_evidence["locales"]["English"]) == {selected_id}
        assert selected_id in final_evidence["members"]
        assert snapshot_id not in final_evidence["members"]
    finally:
        c.close()


def test_task5b_worker_arxiv_preparation_runs_outside_settlement_transaction(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import quality.worker_settlement as settlement_module

    c = _init_store(isolated_env)
    try:
        context = _context()
        aid = "2612.25141"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        create_target_set(c, context, targets=[f"{aid}@1"])
        clock = [NOW + 10]
        initialize_worker_run(
            c,
            run_id="worker_prepare",
            now_ms=clock[0],
            lease_ms=10000,
            retry_delay_ms=500,
            budgets={
                SEMANTIC_SCHOLAR_SOURCE: 5,
                ARXIV_SOURCE: 5,
                GITHUB_SOURCE: 5,
            },
        )
        calls: list[bool] = []
        original_prepare = settlement_module.prepare_arxiv_metadata_observation

        def spy(**kwargs: Any) -> Any:
            calls.append(bool(c.in_transaction))
            return original_prepare(**kwargs)

        monkeypatch.setattr(
            settlement_module, "prepare_arxiv_metadata_observation", spy
        )

        def citation_terminal(ctx: Any) -> WorkerFetchResult:
            return WorkerFetchResult(outcome=WORK_OUTCOME_TERMINAL)

        def arxiv_handler(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome="observed",
                        returned_arxiv_id=f"{aid}v1",
                        returned_version=1,
                        comments="Code: https://github.com/Org/WorkerPrepared",
                    ),
                ),
            )

        worker_policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=1,
            citation_freshness_ms=DAY_MS,
            repository_freshness_ms=DAY_MS,
            not_indexed_ttl_ms=DAY_MS,
        )
        result = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: citation_terminal,
                SOURCE_ARXIV: arxiv_handler,
            },
            run_id="worker_prepare",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=2,
            policy=worker_policy,
        )
        arxiv_item = next(
            item for item in result.state.items if item.source == SOURCE_ARXIV
        )
        assert arxiv_item.last_outcome == WORK_OUTCOME_ACCEPTED
        assert calls == [False]
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/workerprepared'
                 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 1

        # Valid removal control still closes the declaration.
        clock[0] = NOW + 20
        initialize_worker_run(
            c,
            run_id="worker_remove",
            now_ms=clock[0],
            lease_ms=10000,
            retry_delay_ms=500,
            budgets={
                SEMANTIC_SCHOLAR_SOURCE: 5,
                ARXIV_SOURCE: 5,
                GITHUB_SOURCE: 5,
            },
        )

        def arxiv_remove(ctx: Any) -> WorkerFetchResult:
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            assert token is not None
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=clock[0],
                        outcome="observed",
                        returned_arxiv_id=f"{aid}v1",
                        comments="No repository link now",
                    ),
                ),
            )

        removed = run_quality_worker(
            c,
            store_dir=isolated_env["store_dir"],
            handlers={
                SOURCE_CITATION: citation_terminal,
                SOURCE_ARXIV: arxiv_remove,
            },
            run_id="worker_remove",
            owner_id="owner-1",
            clock_ms=lambda: clock[0],
            max_claims=2,
            policy=worker_policy,
        )
        assert removed.state.items[1].last_outcome == WORK_OUTCOME_ACCEPTED
        assert c.execute(
            """SELECT COUNT(*) FROM quality_repository_associations
               WHERE arxiv_id=? AND version=1 AND repo_key='org/workerprepared'
                 AND ended_at IS NULL""",
            (aid,),
        ).fetchone()[0] == 0
        assert all(call is False for call in calls)
    finally:
        c.close()
