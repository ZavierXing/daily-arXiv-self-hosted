"""Offline tests for task5a target selection and v5 schema_meta persistence."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from publisher.selection import resolve_selection_context
from quality.targets import (
    MAX_TARGET_SET_SIZE,
    TARGET_JOB_CITATION,
    TARGET_JOB_VERSION,
    TARGET_SET_META_KEY,
    TARGET_SET_NAMESPACE,
    TARGET_SET_RECORD_PREFIX,
    TargetRecord,
    TargetRequest,
    TargetSet,
    TargetSetError,
    TargetSetLimitError,
    build_target_set,
    create_target_set,
    load_target_set,
    persist_target_set,
)
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import conn, read_tx, write_tx
from storage.migrate import initialize_database
from storage.schema import TARGET_SCHEMA_VERSION, dumps_json_strict

NOW = 1_765_200_000_000


def _seed_versioned_paper(
    c: Any,
    arxiv_id: str,
    *,
    paper_date: str,
    version: int = 1,
    content_source: str = "arxiv_api",
    categories: list[str] | None = None,
    now_ms: int = NOW,
) -> None:
    cats = categories or ["cs.LG", "cs.DC"]
    primary = cats[0]
    with write_tx(c):
        c.execute(
            "INSERT INTO papers (arxiv_id, paper_date, arxiv_published_at, "
            "arxiv_updated_at, first_seen_at, latest_version_first_seen_at, "
            "latest_version, categories_json, primary_category, abs_url, "
            "pdf_url, created_at, updated_at) VALUES (:arxiv_id, :paper_date, "
            ":now_ms, :now_ms, :now_ms, :now_ms, :version, :cats, :primary, "
            ":abs_url, :pdf_url, :now_ms, :now_ms) "
            "ON CONFLICT(arxiv_id) DO UPDATE SET "
            "latest_version = MAX(papers.latest_version, excluded.latest_version), "
            "updated_at = excluded.updated_at",
            {
                "arxiv_id": arxiv_id,
                "paper_date": paper_date,
                "now_ms": now_ms,
                "version": version,
                "cats": dumps_json_strict(cats),
                "primary": primary,
                "abs_url": f"https://arxiv.org/abs/{arxiv_id}",
                "pdf_url": f"https://arxiv.org/pdf/{arxiv_id}",
            },
        )
        c.execute(
            "INSERT INTO paper_versions (arxiv_id, version, content_source, "
            "title, summary, authors_json, content_hash, arxiv_published_at, "
            "arxiv_updated_at, first_seen_at) VALUES (:arxiv_id, :version, "
            ":content_source, :title, :summary, :authors, :hash, :now_ms, "
            ":now_ms, :now_ms)",
            {
                "arxiv_id": arxiv_id,
                "version": version,
                "content_source": content_source,
                "title": f"Title for {arxiv_id} v{version}",
                "summary": f"Summary for {arxiv_id} v{version}",
                "authors": dumps_json_strict(["Alice", "Bob"]),
                "hash": f"hash_{arxiv_id}_v{version}",
                "now_ms": now_ms,
            },
        )


def _add_analysis(
    c: Any,
    arxiv_id: str,
    version: int,
    profile: str,
    decision: str,
    relevance: int,
    now_ms: int,
) -> None:
    with write_tx(c):
        c.execute(
            "INSERT INTO analysis_results (arxiv_id, version, analysis_profile, "
            "input_hash, prompt_version, decision, relevance, payload_json, "
            "created_at, updated_at) VALUES (:arxiv_id, :version, :profile, "
            ":input_hash, 'v1', :decision, :relevance, :payload, :now_ms, :now_ms)",
            {
                "arxiv_id": arxiv_id,
                "version": version,
                "profile": profile,
                "input_hash": f"ih_{arxiv_id}_{version}_{profile}",
                "decision": decision,
                "relevance": relevance,
                "payload": dumps_json_strict(
                    {
                        "tldr": "t",
                        "motivation": "m",
                        "method": "me",
                        "result": "r",
                        "conclusion": "c",
                    }
                ),
                "now_ms": now_ms,
            },
        )


def _seed_target_store(isolated_env: dict[str, Path]) -> Any:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    c = conn(db_path=db_path, store_dir=store_dir)
    _seed_versioned_paper(
        c, "2612.61001", paper_date="2026-12-01", version=1, now_ms=NOW
    )
    _seed_versioned_paper(
        c, "2612.61001", paper_date="2026-12-01", version=2, now_ms=NOW + 1
    )
    _add_analysis(c, "2612.61001", 1, "prof_curr", "INCLUDE", 9, NOW + 1)
    _add_analysis(c, "2612.61001", 2, "prof_curr", "INCLUDE", 10, NOW + 2)
    _seed_versioned_paper(
        c, "2612.61002", paper_date="2026-12-01", version=1, now_ms=NOW + 3
    )
    _add_analysis(
        c,
        "2612.61002",
        1,
        LEGACY_IMPORT_PROFILE,
        "INCLUDE",
        5,
        NOW + 3,
    )
    _seed_versioned_paper(
        c,
        "2612.61006",
        paper_date="2026-11-30",
        version=0,
        content_source="legacy_inferred",
        now_ms=NOW + 4,
    )
    _seed_versioned_paper(
        c, "2612.61006", paper_date="2026-11-30", version=1, now_ms=NOW + 5
    )
    _add_analysis(
        c,
        "2612.61006",
        0,
        LEGACY_IMPORT_PROFILE,
        "INCLUDE",
        2,
        NOW + 5,
    )
    _seed_versioned_paper(
        c, "2612.61004", paper_date="2026-12-01", version=1, now_ms=NOW + 6
    )
    _add_analysis(c, "2612.61004", 1, "prof_curr", "EXCLUDE", 10, NOW + 6)
    _add_analysis(
        c,
        "2612.61004",
        1,
        LEGACY_IMPORT_PROFILE,
        "INCLUDE",
        9,
        NOW + 7,
    )
    _seed_versioned_paper(
        c,
        "2612.61005",
        paper_date="2026-12-01",
        version=1,
        categories=["cs.CR", "cs.LG"],
        now_ms=NOW + 8,
    )
    _add_analysis(c, "2612.61005", 1, "prof_curr", "INCLUDE", 9, NOW + 8)
    _seed_versioned_paper(
        c, "2612.61007", paper_date="2026-12-01", version=1, now_ms=NOW + 9
    )
    _add_analysis(c, "2612.61007", 1, "prof_curr", "INCLUDE", 8, NOW + 9)
    _seed_versioned_paper(
        c, "2612.61009", paper_date="2026-12-01", version=1, now_ms=NOW + 10
    )
    _add_analysis(c, "2612.61009", 1, "prof_curr", "INCLUDE", 8, NOW + 10)
    return c


def _selection_context() -> Any:
    return resolve_selection_context(
        current_profile="prof_curr",
        legacy_profiles=["prof_old", LEGACY_IMPORT_PROFILE],
        decisions=("INCLUDE", "UNCERTAIN"),
        excluded_categories=("cs.CR",),
    )


def _table_snapshot(c: Any) -> dict[str, list[tuple[Any, ...]]]:
    names = [
        str(row["name"])
        for row in c.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        if str(row["name"]) != "schema_meta"
    ]
    return {
        name: [
            tuple(row)
            for row in c.execute(f'SELECT * FROM "{name}"').fetchall()
        ]
        for name in names
    }


def test_displayed_target_set_orders_jobs_persists_restart_and_leaves_core_unchanged(
    isolated_env: dict[str, Path],
) -> None:
    c = _seed_target_store(isolated_env)
    try:
        context = _selection_context()
        schema_before = [
            tuple(row)
            for row in c.execute(
                "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
            ).fetchall()
        ]
        tables_before = _table_snapshot(c)
        assert load_target_set(c) is None

        built = build_target_set(c, context)
        assert built.mode == "displayed"
        assert [t.arxiv_id for t in built.targets] == [
            "2612.61006",
            "2612.61001",
            "2612.61007",
            "2612.61009",
            "2612.61002",
        ]
        assert [t.position for t in built.targets] == [0, 1, 2, 3, 4]
        for target in built.targets:
            assert target.source == "displayed"
            assert target.outcome == "displayed"
            assert target.paper_exists is True
            assert target.version_exists is True
            assert target.paper_scoped is True
            assert target.requested_version is None
        v0 = built.targets[0]
        assert v0.displayed_version == 0
        assert v0.arxiv_version is None
        assert v0.arxiv_outcome == "no_arxiv_version"
        assert v0.reason == "no_arxiv_version"
        assert v0.version_scoped is False
        assert v0.job_kinds == (TARGET_JOB_CITATION,)
        v2 = built.targets[1]
        assert v2.displayed_version == 2
        assert v2.arxiv_version == 2
        assert v2.reason == "displayed"
        assert v2.job_kinds == (TARGET_JOB_CITATION, TARGET_JOB_VERSION)
        assert built.targets[4].arxiv_version == 1
        assert built.targets[4].job_kinds == (
            TARGET_JOB_CITATION,
            TARGET_JOB_VERSION,
        )
        assert _table_snapshot(c) == tables_before

        date_only = build_target_set(c, context, paper_date="2026-11-30")
        assert [t.arxiv_id for t in date_only.targets] == ["2612.61006"]
        assert _table_snapshot(c) == tables_before

        persisted = create_target_set(c, context)
        assert persisted == built
        assert _table_snapshot(c) == tables_before
        assert (
            c.execute(
                "SELECT sql FROM sqlite_master ORDER BY type, name"
            ).fetchall()
            and [
                tuple(row)
                for row in c.execute(
                    "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
                ).fetchall()
            ]
            == schema_before
        )
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == TARGET_SCHEMA_VERSION == "5"
        target_rows = c.execute(
            "SELECT key, value FROM schema_meta WHERE substr(key,1,?) = ? "
            "ORDER BY key",
            (len(TARGET_SET_NAMESPACE) + 1, TARGET_SET_NAMESPACE + ":"),
        ).fetchall()
        assert len(target_rows) == len(built.targets) + 1
        assert target_rows[0]["key"] == TARGET_SET_META_KEY
        assert all(
            row["key"] == TARGET_SET_META_KEY
            or row["key"].startswith(TARGET_SET_RECORD_PREFIX)
            for row in target_rows
        )
    finally:
        c.close()

    reopened = conn(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    try:
        loaded = load_target_set(reopened)
        assert loaded == built
        rebuilt = create_target_set(reopened, context)
        assert rebuilt == built
        assert load_target_set(reopened) == built
        rows_after = reopened.execute(
            "SELECT key FROM schema_meta WHERE substr(key,1,?) = ?",
            (len(TARGET_SET_NAMESPACE) + 1, TARGET_SET_NAMESPACE + ":"),
        ).fetchall()
        assert len(rows_after) == len(built.targets) + 1
    finally:
        reopened.close()


def test_explicit_paper_and_version_targets_report_all_outcomes_and_job_kinds(
    isolated_env: dict[str, Path],
) -> None:
    c = _seed_target_store(isolated_env)
    try:
        context = _selection_context()
        tables_before = _table_snapshot(c)
        requests = [
            "2612.61001@2",
            "2612.61001@1",
            "2612.61001",
            "2612.61004",
            "2612.61006",
            "2612.61006@0",
            "2612.61006@1",
            "2612.61008",
            "2612.61007@2",
            "2612.61008@1",
        ]
        persisted = create_target_set(c, context, targets=requests)
        assert persisted.mode == "explicit"
        records = persisted.targets
        assert [r.position for r in records] == list(range(len(requests)))
        assert [r.arxiv_id for r in records] == [
            "2612.61001",
            "2612.61001",
            "2612.61001",
            "2612.61004",
            "2612.61006",
            "2612.61006",
            "2612.61006",
            "2612.61008",
            "2612.61007",
            "2612.61008",
        ]
        assert [r.requested_version for r in records] == [
            2,
            1,
            None,
            None,
            None,
            0,
            1,
            None,
            2,
            1,
        ]
        assert [r.source for r in records] == [
            "explicit_version",
            "explicit_version",
            "explicit_paper",
            "explicit_paper",
            "explicit_paper",
            "explicit_version",
            "explicit_version",
            "explicit_paper",
            "explicit_version",
            "explicit_version",
        ]
        by_pos = {r.position: r for r in records}

        assert by_pos[0].outcome == "displayed"
        assert by_pos[0].reason == "displayed"
        assert by_pos[0].displayed_version == 2
        assert by_pos[0].arxiv_version == 2
        assert by_pos[0].job_kinds == (
            TARGET_JOB_CITATION,
            TARGET_JOB_VERSION,
        )
        assert by_pos[1].outcome == "stored_not_displayed"
        assert by_pos[1].reason == "stored_not_displayed"
        assert by_pos[1].displayed_version == 2
        assert by_pos[1].arxiv_version == 1
        assert by_pos[1].version_scoped is True
        assert by_pos[1].job_kinds == (
            TARGET_JOB_CITATION,
            TARGET_JOB_VERSION,
        )
        assert by_pos[2].source == "explicit_paper"
        assert by_pos[2].outcome == "displayed"
        assert by_pos[2].displayed_version == 2
        assert by_pos[2].job_kinds == (
            TARGET_JOB_CITATION,
            TARGET_JOB_VERSION,
        )
        assert by_pos[3].outcome == "no_display_record"
        assert by_pos[3].reason == "no_display_record"
        assert by_pos[3].paper_scoped is True
        assert by_pos[3].version_scoped is False
        assert by_pos[3].arxiv_version is None
        assert by_pos[3].job_kinds == (TARGET_JOB_CITATION,)

        assert by_pos[4].outcome == "displayed"
        assert by_pos[4].reason == "no_arxiv_version"
        assert by_pos[4].arxiv_outcome == "no_arxiv_version"
        assert by_pos[4].displayed_version == 0
        assert by_pos[4].version_scoped is False
        assert by_pos[4].job_kinds == (TARGET_JOB_CITATION,)
        assert by_pos[5].outcome == "displayed"
        assert by_pos[5].reason == "no_arxiv_version"
        assert by_pos[5].job_kinds == (TARGET_JOB_CITATION,)
        assert by_pos[6].outcome == "stored_not_displayed"
        assert by_pos[6].reason == "stored_not_displayed"
        assert by_pos[6].arxiv_version == 1
        assert by_pos[6].job_kinds == (
            TARGET_JOB_CITATION,
            TARGET_JOB_VERSION,
        )

        assert by_pos[7].outcome == "missing_paper"
        assert by_pos[7].reason == "missing_paper"
        assert by_pos[7].paper_exists is False
        assert by_pos[7].paper_scoped is False
        assert by_pos[7].job_kinds == ()
        assert by_pos[8].outcome == "missing_version"
        assert by_pos[8].reason == "missing_version"
        assert by_pos[8].paper_exists is True
        assert by_pos[8].version_exists is False
        assert by_pos[8].paper_scoped is False
        assert by_pos[8].job_kinds == ()
        assert by_pos[9].outcome == "missing_paper"
        assert by_pos[9].job_kinds == ()

        assert _table_snapshot(c) == tables_before
        assert load_target_set(c) == persisted
        assert create_target_set(c, context, targets=requests) == persisted
        assert load_target_set(c) == persisted
    finally:
        c.close()


def test_explicit_targets_share_one_read_snapshot_across_connections(
    isolated_env: dict[str, Path],
) -> None:
    c = _seed_target_store(isolated_env)
    c2 = conn(
        db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
    )
    try:
        context = _selection_context()
        triggered = {"done": False, "display_queries": 0}

        def trace(sql: str) -> None:
            if "WITH candidates AS" in sql:
                triggered["display_queries"] += 1
                if triggered["display_queries"] == 2 and not triggered["done"]:
                    triggered["done"] = True
                    with write_tx(c2):
                        c2.execute(
                            "DELETE FROM paper_versions WHERE arxiv_id='2612.61007'"
                        )
                        c2.execute(
                            "DELETE FROM analysis_results WHERE arxiv_id='2612.61007'"
                        )
                        c2.execute("DELETE FROM papers WHERE arxiv_id='2612.61007'")

        c.set_trace_callback(trace)
        try:
            target_set = build_target_set(
                c, context, targets=["2612.61001", "2612.61007@1"]
            )
        finally:
            c.set_trace_callback(None)
        assert triggered["done"] is True
        assert [r.arxiv_id for r in target_set.targets] == [
            "2612.61001",
            "2612.61007",
        ]
        assert target_set.targets[1].outcome == "displayed"
        assert target_set.targets[1].arxiv_version == 1
        fresh = build_target_set(c, context, targets=["2612.61007@1"])
        assert fresh.targets[0].outcome == "missing_paper"
    finally:
        c.close()
        c2.close()


def test_target_bounds_and_validation_reject_without_overwriting(
    isolated_env: dict[str, Path],
) -> None:
    c = _seed_target_store(isolated_env)
    try:
        context = _selection_context()
        original = create_target_set(
            c, context, targets=["2612.61001", "2612.61006"]
        )
        rows_before = [
            tuple(row)
            for row in c.execute(
                "SELECT key, value FROM schema_meta WHERE substr(key,1,?) = ? "
                "ORDER BY key",
                (len(TARGET_SET_NAMESPACE) + 1, TARGET_SET_NAMESPACE + ":"),
            ).fetchall()
        ]

        for bad_limit in (0, -1, True, MAX_TARGET_SET_SIZE + 1):
            with pytest.raises(TargetSetError):
                create_target_set(
                    c, context, targets=["2612.61001"], max_targets=bad_limit
                )
        with pytest.raises(TargetSetError):
            create_target_set(c, context, targets=[])
        with pytest.raises(TargetSetError):
            create_target_set(c, context, targets=["2612.61001@1", "2612.61001@1"])
        with pytest.raises(TargetSetLimitError):
            create_target_set(
                c,
                context,
                targets=["2612.61001", "2612.61006", "2612.61007"],
                max_targets=2,
            )
        with pytest.raises(TargetSetLimitError):
            create_target_set(c, context, max_targets=2)

        bad_requests: list[Any] = [
            "",
            "not-an-id",
            "@1",
            "2612.61001@",
            "2612.61001@-1",
            "2612.61001@1@2",
            "2612.61001v1",
            "2612.61001@v1",
            "2612.61001@١",
            TargetRequest("2612.61001", True),
            TargetRequest("2612.61001", -1),
            ("2612.61001", 10**9),
            {"arxiv_id": "2612.61001", "version": "1"},
            {"arxiv_id": "2612.61001", "version": 1},
            object(),
        ]
        # @1 for a missing paper is valid; reject only syntactically invalid ones.
        for bad in bad_requests:
            if bad == {"arxiv_id": "2612.61001", "version": 1}:
                continue
            with pytest.raises(TargetSetError):
                create_target_set(c, context, targets=[bad])
        with pytest.raises(TargetSetError):
            create_target_set(
                c, context, targets=["2612.61001"], paper_date="2026-12-01"
            )
        with pytest.raises(TargetSetError):
            create_target_set(c, context, paper_date="2026-02-30")

        assert load_target_set(c) == original
        rows_after = [
            tuple(row)
            for row in c.execute(
                "SELECT key, value FROM schema_meta WHERE substr(key,1,?) = ? "
                "ORDER BY key",
                (len(TARGET_SET_NAMESPACE) + 1, TARGET_SET_NAMESPACE + ":"),
            ).fetchall()
        ]
        assert rows_after == rows_before

        invalid_set = TargetSet(
            mode="explicit",
            targets=(original.targets[0], original.targets[0]),
        )
        with pytest.raises(TargetSetError):
            persist_target_set(c, invalid_set)
        assert load_target_set(c) == original
    finally:
        c.close()


def test_corrupt_persisted_target_rows_fail_closed(
    isolated_env: dict[str, Path],
) -> None:
    c = _seed_target_store(isolated_env)
    try:
        context = _selection_context()
        persisted = create_target_set(c, context, targets=["2612.61001"])
        assert load_target_set(c) == persisted
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value='not-json' WHERE key=?",
                (TARGET_SET_RECORD_PREFIX + "000000",),
            )
        with pytest.raises(TargetSetError):
            load_target_set(c)
        with write_tx(c):
            c.execute(
                "DELETE FROM schema_meta WHERE key=?",
                (TARGET_SET_RECORD_PREFIX + "000000",),
            )
        with pytest.raises(TargetSetError):
            load_target_set(c)
        with write_tx(c):
            c.execute(
                "DELETE FROM schema_meta WHERE key=?", (TARGET_SET_META_KEY,)
            )
        assert load_target_set(c) is None
        with write_tx(c):
            c.execute(
                "INSERT INTO schema_meta(key, value) VALUES (?, ?)",
                (
                    TARGET_SET_RECORD_PREFIX + "000000",
                    json.dumps({"position": 0}),
                ),
            )
        with pytest.raises(TargetSetError):
            load_target_set(c)
    finally:
        c.close()


def test_target_contract_rejects_contradictory_rows_and_oversized_requests(
    isolated_env: dict[str, Path],
) -> None:
    from collections.abc import Sequence
    from dataclasses import replace

    c = _seed_target_store(isolated_env)
    try:
        context = _selection_context()
        persisted = create_target_set(c, context, targets=["2612.61001@1"])
        original_record = persisted.targets[0]
        assert original_record.arxiv_version == 1
        assert original_record.displayed_version == 2

        # A serialized row cannot relabel requested v1 as resolved arXiv v2.
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key=?",
            (TARGET_SET_RECORD_PREFIX + "000000",),
        ).fetchone()
        raw = json.loads(row["value"])
        raw["arxiv_version"] = 2
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (
                    json.dumps(raw),
                    TARGET_SET_RECORD_PREFIX + "000000",
                ),
            )
        with pytest.raises(TargetSetError):
            load_target_set(c)

        # Persisting the same contradictory record also fails closed.
        conflicting = TargetSet(
            mode="explicit",
            targets=(replace(original_record, arxiv_version=2),),
        )
        with pytest.raises(TargetSetError):
            persist_target_set(c, conflicting)

        # Contradictory scopes/jobs/outcomes and unhashable field types fail typed.
        bad_records = [
            replace(original_record, job_kinds=(TARGET_JOB_VERSION,)),
            replace(original_record, paper_scoped=False),
            replace(original_record, version_exists=False),
            replace(original_record, reason="displayed"),
            replace(original_record, source=["explicit_version"]),  # type: ignore[arg-type]
        ]
        for record in bad_records:
            with pytest.raises(TargetSetError):
                persist_target_set(
                    c,
                    TargetSet(mode="explicit", targets=(record,)),
                )

        # Restore a valid set before verifying malformed reload types.
        restore = TargetSet(mode="explicit", targets=(original_record,))
        persist_target_set(c, restore)
        assert load_target_set(c) == restore
        raw = json.loads(
            c.execute(
                "SELECT value FROM schema_meta WHERE key=?",
                (TARGET_SET_RECORD_PREFIX + "000000",),
            ).fetchone()["value"]
        )
        raw["source"] = ["explicit_version"]
        with write_tx(c):
            c.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                (json.dumps(raw), TARGET_SET_RECORD_PREFIX + "000000"),
            )
        with pytest.raises(TargetSetError):
            load_target_set(c)

        # The explicit count limit is checked before materializing a sequence.
        class CountedSequence(Sequence[str]):
            def __init__(self, count: int) -> None:
                self.count = count
                self.iterated = 0

            def __len__(self) -> int:
                return self.count

            def __getitem__(self, index: int) -> str:
                if index < 0 or index >= self.count:
                    raise IndexError(index)
                return f"2612.{80000 + index:05d}"

            def __iter__(self):
                for index in range(self.count):
                    self.iterated += 1
                    yield self[index]

        sequence = CountedSequence(5000)
        with pytest.raises(TargetSetLimitError):
            build_target_set(c, context, targets=sequence, max_targets=2)
        assert sequence.iterated == 0

        def infinite():
            yield "2612.61001"
            yield "2612.61002"
            yield "2612.61006"
            while True:
                yield "2612.61007"

        with pytest.raises(TargetSetLimitError):
            build_target_set(c, context, targets=infinite(), max_targets=2)
    finally:
        c.close()
