"""Focused regressions for Round 43 code-review findings."""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_authorization_manifest as base
import test_identity_worker as wb
import test_semantic_scholar_enricher as s2
from acquisition.transport import HttpResponse
from consumer.queue import claim_jobs
from quality.authorization import apply_authorization_manifest
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata
from storage import migrate as migrate_module
from storage.db import write_tx


def _add_job(c: sqlite3.Connection, arxiv_id: str) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO analysis_jobs (
                   arxiv_id, version, analysis_profile, status, created_at
               ) VALUES (?, 1, ?, 'PENDING', 10)""",
            (arxiv_id, base.PROFILE),
        )


def test_claim_rechecks_authorization_expiry_after_lock_contention(
    tmp_path: Path,
) -> None:
    c, db_path, _ = base.open_store(tmp_path, "claim_expiry_lock")
    try:
        seeded = base.seed_paper(c, "2605.77001")
        auth = base.authorization_for(
            seeded, expires_at_ms=base.NOW + 500
        )
        assert apply_authorization_manifest(
            c,
            base.manifest_for([auth]),
            now_ms=base.NOW,
            registry=base.REGISTRY,
        )["members_inserted"] == 1
        _add_job(c, seeded.arxiv_id)
        clock_state = {"now": base.NOW}
        locked = threading.Event()

        def hold_lock() -> None:
            blocker = sqlite3.connect(str(db_path), timeout=5.0)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                locked.set()
                time.sleep(0.2)
                clock_state["now"] = base.NOW + 1000
                blocker.execute("COMMIT")
            finally:
                blocker.close()

        thread = threading.Thread(target=hold_lock)
        thread.start()
        try:
            assert locked.wait(timeout=5.0)
            claimed = claim_jobs(
                c,
                current_profile=base.PROFILE,
                worker_id="w",
                run_id="r-expired",
                run_max_job_id=100,
                lease_seconds=30,
                now_ms=base.NOW,
                now_ms_fn=lambda: clock_state["now"],
                limit=5,
                authorization_enforcement=True,
                registry=base.REGISTRY,
            )
        finally:
            thread.join(timeout=5.0)
        assert claimed == []
        row = c.execute(
            "SELECT status, attempt_count, lease_token, worker_id "
            "FROM analysis_jobs WHERE arxiv_id=?",
            (seeded.arxiv_id,),
        ).fetchone()
        assert tuple(row) == ("PENDING", 0, 0, None)

        clock_state["now"] = base.NOW + 400
        claimed_valid = claim_jobs(
            c,
            current_profile=base.PROFILE,
            worker_id="w",
            run_id="r-valid",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=base.NOW + 400,
            now_ms_fn=lambda: clock_state["now"],
            limit=5,
            authorization_enforcement=True,
            registry=base.REGISTRY,
        )
        assert [job.arxiv_id for job in claimed_valid] == [seeded.arxiv_id]
    finally:
        c.close()


def test_combined_resolution_timestamp_uses_latest_provider_evidence(
    tmp_path: Path,
) -> None:
    conflict = [
        {
            "authorId": "S2A1",
            "name": "Jane Smith",
            "affiliations": ["Princeton University"],
        }
    ]
    c, _, _ = wb._new_store(tmp_path, "combined_timestamp_s2")
    try:
        first = wb._run_worker(
            c,
            wb._QueueTransport(wb._ok_response()),
            clock=lambda: 1500,
        )
        assert first.status == "completed"
        s2_result = s2.run_semantic_scholar_worker(
            c,
            s2.REGISTRY_PATH,
            candidates=[(wb.ARXIV_ID, 1)],
            config=s2._s2_config(min_interval_ms=0),
            transport=wb._QueueTransport(
                s2._s2_response(s2._s2_payload(authors=conflict))
            ),
            clock=lambda: 1600,
            monotonic=lambda: 0.0,
            free_bytes_fn=lambda: 10**12,
        )
        assert s2_result.status == "completed"
        latest = c.execute(
            "SELECT observed_at, identity_status, pre_analysis_eligible "
            "FROM quality_identity_resolutions "
            "ORDER BY resolution_id DESC LIMIT 1"
        ).fetchone()
        assert latest is not None
        assert int(latest["observed_at"]) == 1600
        from quality.authorization import _load_latest_resolution

        earlier = _load_latest_resolution(
            c, wb.ARXIV_ID, 1, as_of_ms=1550
        )
        assert earlier is not None
        assert int(earlier["pre_analysis_eligible"]) == 1
    finally:
        c.close()

    c2, _, _ = wb._new_store(tmp_path, "combined_timestamp_openalex")
    try:
        wb._run_worker(
            c2,
            wb._QueueTransport(wb._ok_response()),
            clock=lambda: 1500,
        )
        s2.run_semantic_scholar_worker(
            c2,
            s2.REGISTRY_PATH,
            candidates=[(wb.ARXIV_ID, 1)],
            config=s2._s2_config(min_interval_ms=0),
            transport=wb._QueueTransport(
                s2._s2_response(s2._s2_payload(authors=conflict))
            ),
            clock=lambda: 1600,
            monotonic=lambda: 0.0,
            free_bytes_fn=lambda: 10**12,
        )
        with write_tx(c2):
            c2.execute("DELETE FROM quality_identity_resolutions")
        refreshed = wb._run_worker(
            c2,
            wb._QueueTransport(),
            clock=lambda: 1600,
        )
        assert refreshed.status == "completed"
        latest = c2.execute(
            "SELECT observed_at, identity_status, pre_analysis_eligible "
            "FROM quality_identity_resolutions "
            "ORDER BY resolution_id DESC LIMIT 1"
        ).fetchone()
        assert latest is not None
        assert int(latest["observed_at"]) == 1600
        assert latest["identity_status"] != "identity_verified"
    finally:
        c2.close()


def test_provider_admission_samples_clock_after_lock_for_spacing(
    tmp_path: Path,
) -> None:
    c, db_path, _ = wb._new_store(tmp_path, "post_lock_admission")
    try:
        clock_state = {"now": 1000}
        locked = threading.Event()

        def hold_lock() -> None:
            blocker = sqlite3.connect(str(db_path), timeout=5.0)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                locked.set()
                time.sleep(0.2)
                clock_state["now"] = 1700
                blocker.execute("COMMIT")
            finally:
                blocker.close()

        thread = threading.Thread(target=hold_lock)
        thread.start()
        try:
            assert locked.wait(timeout=5.0)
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
                wb._ok_response(wb.ARXIV_ID),
            )
            result = wb.run_identity_worker(
                c,
                wb.REGISTRY_PATH,
                transport=transport,
                config=wb._config(min_interval_ms=500),
                clock=lambda: clock_state["now"],
                monotonic=lambda: 0.0,
                disk_free_bytes=lambda: 10**12,
            )
        finally:
            thread.join(timeout=5.0)
        assert len(transport.calls) == 1
        assert result.requests_sent == 1
        state = c.execute(
            "SELECT last_attempt_at FROM quality_identity_provider_state "
            "WHERE provider='openalex'"
        ).fetchone()
        assert state is not None and int(state["last_attempt_at"]) == 1700
    finally:
        c.close()


def test_fast_path_startup_skips_exhaustive_identity_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    c, db_path, store = base.open_store(tmp_path, "fast_path_replay")
    c.close()
    original = migrate_module._validate_persisted_resolution_rows
    called = {"count": 0}

    def fail_if_called(conn: sqlite3.Connection) -> None:
        called["count"] += 1
        original(conn)

    monkeypatch.setattr(
        migrate_module, "_validate_persisted_resolution_rows", fail_if_called
    )
    report = migrate_module.initialize_database(
        db_path=db_path, store_dir=store
    )
    assert called["count"] == 0
    assert all(action == "UNCHANGED" for action in report.actions.values())


def test_newline_workshop_and_contracted_negation_venue_rejected() -> None:
    table = load_venue_table()

    def metadata(comments: str | None) -> Any:
        return SimpleNamespace(
            identity_provenance="verified_exact",
            source="arxiv",
            observed_at=1000,
            comments=comments,
            journal_ref=None,
            doi="10.1000/example",
        )

    for text in (
        "Accepted at NeurIPS 2025\nWorkshop on learning",
        "This paper wasn't accepted at NeurIPS 2025",
        "This paper wasn\u2019t accepted at NeurIPS 2025",
    ):
        assert venue_evidence_from_metadata(metadata(text), table) == (), text
    accepted = venue_evidence_from_metadata(
        metadata("Accepted at ICML 2025"), table
    )
    assert [(item.venue_id, item.year) for item in accepted] == [("ICML", 2025)]
