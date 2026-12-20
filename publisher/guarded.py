"""Shared bounded guarded publication preparation and digest commit mechanics."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from publisher.delivery import DeliveryError
from storage.db import read_tx, write_tx


@dataclass(frozen=True)
class GuardedPreparation:
    snapshot_dates: tuple[str, ...]
    dirty_dates: tuple[str, ...]
    rendered_by_date: dict[str, Any]
    rendered_memberships: dict[str, Any]
    final_inputs: dict[str, tuple[list[dict[str, Any]], list[Path]]]
    snapshot_rows_by_date: dict[str, list[dict[str, Any]]]
    observed_dirty: list[tuple[str, int]]


def selection_fingerprint(rows: Iterable[Mapping[str, Any]]) -> str:
    from storage.schema import dumps_json_strict

    payload = dumps_json_strict([dict(row) for row in rows]).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _validate_dates(
    dates: Iterable[str],
    selection_context: Any,
    conn: sqlite3.Connection,
    *,
    curated_context: Any = None,
    as_of_ms: int | None = None,
) -> tuple[list[str], dict[str, list[dict[str, Any]]]]:
    from publisher import publisher as pub

    rows_by_date: dict[str, list[dict[str, Any]]] = {}
    for pdate in sorted(set(dates)):
        pub.ensure_managed_english_filename(
            f"{pdate}_AI_enhanced_English.jsonl"
        )
        rows_by_date[pdate] = [
            dict(row)
            for row in pub.select_publication_rows(
                conn,
                selection_context,
                paper_date=pdate,
                curated_context=curated_context,
                as_of_ms=as_of_ms,
            )
        ]
    return sorted(set(dates)), rows_by_date


def prepare_guarded_publication(
    conn: sqlite3.Connection,
    *,
    selection_context: Any,
    captured: Any,
    effective_policy: Any,
    as_of_ms: int,
    mode: str,
    initial_dirty_dates: Iterable[str] = (),
    carry_dates: Iterable[str] = (),
    carry_memberships: Mapping[str, Any] | None = None,
    curated_context: Any = None,
) -> GuardedPreparation:
    """Stage final memberships, verify coverage, and render in one final snapshot."""
    from publisher import publisher as pub

    if mode not in ("full", "dirty", "cutover"):
        raise ValueError(f"unknown guarded publication mode: {mode!r}")
    max_retries = pub._MAX_PUBLICATION_COVERAGE_RETRIES
    preserved_dates = sorted(captured.preserved_paths_by_date.keys())
    carry_sorted = sorted(set(str(d) for d in carry_dates))
    carry_map = dict(carry_memberships or {}) if mode == "cutover" else {}
    if mode == "full":
        candidate_dates: list[str] = []
        candidate_rows_by_date: dict[str, list[dict[str, Any]]] | None = None
    elif mode == "dirty":
        candidate_dates = sorted(set(str(d) for d in initial_dirty_dates))
        candidate_rows_by_date = None
    else:
        candidate_dates = sorted(
            set(carry_sorted)
            | set(str(d) for d in initial_dirty_dates)
        )
        candidate_rows_by_date = None

    observed_dirty: list[tuple[str, int]] = []
    rendered_by_date: dict[str, Any] = {}
    rendered_memberships: dict[str, Any] = {}
    final_inputs: dict[str, tuple[list[dict[str, Any]], list[Path]]] = {}
    snapshot_rows_by_date: dict[str, list[dict[str, Any]]] = {}
    snapshot_dates: list[str] = []
    dirty_dates: list[str] = []
    candidate_evidence_tokens: dict[str, int] = {}
    planned_map: dict[str, int] = {}

    for attempt in range(max_retries):
        if mode == "full":
            if candidate_dates is None or candidate_rows_by_date is None:
                with read_tx(conn):
                    preliminary_rows = [
                        dict(row)
                        for row in pub.select_publication_rows(
                            conn,
                            selection_context,
                            curated_context=curated_context,
                            as_of_ms=as_of_ms,
                        )
                    ]
                candidate_rows_by_date = {}
                for row in preliminary_rows:
                    candidate_rows_by_date.setdefault(
                        str(row["paper_date"]), []
                    ).append(row)
                candidate_dates = sorted(
                    set(candidate_rows_by_date.keys()) | set(preserved_dates)
                )
            planned_map = {}
            candidate_evidence_tokens = {}
        elif candidate_rows_by_date is None:
            candidate_rows_by_date = {}
            with read_tx(conn):
                planned_map = dict(pub._read_dirty_tokens(conn))
                candidate_evidence_tokens = pub.load_evidence_dirty_tokens(conn)
                if mode == "dirty":
                    _dates, rows_by_date = _validate_dates(
                        candidate_dates,
                        selection_context,
                        conn,
                        curated_context=curated_context,
                        as_of_ms=as_of_ms,
                    )
                    candidate_rows_by_date.update(rows_by_date)
                else:
                    dirty_candidate_dates = [
                        pdate
                        for pdate in candidate_dates
                        if pdate not in carry_sorted or pdate in planned_map
                    ]
                    _dates, rows_by_date = _validate_dates(
                        dirty_candidate_dates,
                        selection_context,
                        conn,
                        curated_context=curated_context,
                        as_of_ms=as_of_ms,
                    )
                    candidate_rows_by_date.update(rows_by_date)
        else:
            planned_map = {}
        evidence_tokens = candidate_evidence_tokens or {}

        staged: dict[str, Any] = {}
        for pdate in candidate_dates:
            dirty_token = planned_map.get(pdate)
            if mode == "cutover" and pdate in carry_sorted and dirty_token is None:
                staged[pdate] = carry_map.get(pdate, {"papers": {}})
                continue
            historical = pdate in getattr(captured, "curated_historical_dates", set())
            final_rows, final_paths = pub._plan_date_inputs(
                captured,
                pdate,
                candidate_rows_by_date.get(pdate, []),
                replace_all=(mode == "full"),
                dirty_token=None if mode == "full" else dirty_token,
                evidence_token=None if mode == "full" else evidence_tokens.get(pdate),
                historical=historical,
                curated_only=curated_context is not None,
            )
            staged[pdate] = pub.merge_membership_sources(
                final_rows, final_paths
            )
        replay_dates = (
            sorted(
                pdate
                for pdate in staged
                if pdate not in carry_sorted or pdate in planned_map
            )
            if mode == "cutover"
            else sorted(staged)
        )
        with write_tx(conn):
            pub.replace_staged_membership(conn, staged)
            pub.save_staged_membership_intent(
                conn, mode=mode, replay_dates=replay_dates
            )

        retry_data: tuple[list[str], dict[str, list[dict[str, Any]]]] | None = None
        with read_tx(conn):
            observed_dirty = pub._read_dirty_tokens(conn)
            dirty_map = dict(observed_dirty)
            final_inputs = {}
            if mode == "full":
                snapshot_rows_by_date = {}
                for row in pub.select_publication_rows(
                    conn,
                    selection_context,
                    curated_context=curated_context,
                    as_of_ms=as_of_ms,
                ):
                    snapshot_rows_by_date.setdefault(
                        str(row["paper_date"]), []
                    ).append(dict(row))
                snapshot_dates = sorted(
                    set(snapshot_rows_by_date.keys()) | set(preserved_dates)
                )
                dirty_dates = [pdate for pdate, _ in observed_dirty]
                for pdate in snapshot_dates:
                    final_inputs[pdate] = pub._plan_date_inputs(
                        captured,
                        pdate,
                        snapshot_rows_by_date.get(pdate, []),
                        replace_all=True,
                        dirty_token=None,
                        evidence_token=None,
                        historical=pdate in getattr(captured, "curated_historical_dates", set()),
                        curated_only=curated_context is not None,
                    )
                coverage_dates = snapshot_dates
            elif mode == "dirty":
                live_evidence = pub.load_evidence_dirty_tokens(conn)
                dirty_dates = [pdate for pdate, _ in observed_dirty]
                snapshot_dates = sorted(set(dirty_dates))
                snapshot_rows_by_date = {}
                _dates, rows_by_date = _validate_dates(
                    dirty_dates,
                    selection_context,
                    conn,
                    curated_context=curated_context,
                    as_of_ms=as_of_ms,
                )
                snapshot_rows_by_date.update(rows_by_date)
                for pdate in dirty_dates:
                    final_inputs[pdate] = pub._plan_date_inputs(
                        captured,
                        pdate,
                        snapshot_rows_by_date.get(pdate, []),
                        replace_all=False,
                        dirty_token=dirty_map.get(pdate),
                        evidence_token=live_evidence.get(pdate),
                        historical=pdate in getattr(captured, "curated_historical_dates", set()),
                        curated_only=curated_context is not None,
                    )
                coverage_dates = dirty_dates
            else:
                live_evidence = pub.load_evidence_dirty_tokens(conn)
                dirty_dates = sorted(pdate for pdate, _ in observed_dirty)
                snapshot_dates = sorted(set(carry_sorted) | set(dirty_dates))
                snapshot_rows_by_date = {}
                _dates, rows_by_date = _validate_dates(
                    dirty_dates,
                    selection_context,
                    conn,
                    curated_context=curated_context,
                    as_of_ms=as_of_ms,
                )
                snapshot_rows_by_date.update(rows_by_date)
                final_inputs = {}
                for pdate in dirty_dates:
                    final_inputs[pdate] = pub._plan_date_inputs(
                        captured,
                        pdate,
                        snapshot_rows_by_date.get(pdate, []),
                        replace_all=False,
                        dirty_token=dirty_map.get(pdate),
                        evidence_token=live_evidence.get(pdate),
                        historical=pdate in getattr(captured, "curated_historical_dates", set()),
                        curated_only=curated_context is not None,
                    )
                coverage_dates = dirty_dates

            membership, _has_state = pub.load_fanout_membership(conn)
            covered = True
            for pdate in coverage_dates:
                rows, paths = final_inputs[pdate]
                if not pub.membership_covers_rows(
                    membership,
                    paper_date=pdate,
                    rows=rows,
                    preserved_paths=paths,
                ):
                    covered = False
                    break
            if not covered:
                retry_data = (snapshot_dates, snapshot_rows_by_date)
            else:
                rendered_by_date = {}
                rendered_memberships = {}
                render_dates = (
                    snapshot_dates if mode == "full" else dirty_dates
                )
                for pdate in render_dates:
                    rows, paths = final_inputs[pdate]
                    if pdate in getattr(captured, "curated_historical_dates", set()):
                        rendered_memberships[pdate] = staged.get(
                            pdate, {"papers": {}}
                        )
                        continue
                    rendered = pub.render_date_publication(
                        conn,
                        paper_date=pdate,
                        selection_context=selection_context,
                        preserved_paths=paths,
                        as_of_ms=as_of_ms,
                        policy=effective_policy,
                        rows=rows,
                        formatter=pub.format_jsonl_record,
                    )
                    rendered_by_date[pdate] = rendered
                    rendered_memberships[pdate] = rendered.membership

        if retry_data is not None:
            if mode == "cutover":
                candidate_dates = sorted(
                    set(carry_sorted) | set(retry_data[0])
                )
            else:
                candidate_dates = list(retry_data[0])
            candidate_rows_by_date = None
            candidate_evidence_tokens = {}
            if attempt == max_retries - 1:
                raise pub.PublisherError(
                    "publication membership coverage did not converge"
                )
            continue
        return GuardedPreparation(
            snapshot_dates=tuple(snapshot_dates),
            dirty_dates=tuple(dirty_dates),
            rendered_by_date=rendered_by_date,
            rendered_memberships=rendered_memberships,
            final_inputs=final_inputs,
            snapshot_rows_by_date=snapshot_rows_by_date,
            observed_dirty=list(observed_dirty),
        )
    raise pub.PublisherError("publication membership coverage did not converge")


def commit_digest_manifest(
    conn: sqlite3.Connection,
    *,
    resolved_data_dir: Path,
    file_list_path: Path,
    active_manifest: Any,
    new_manifest: Mapping[str, Any],
    as_of_ms: int | None,
    operation_start_mono: float | None,
    observed_dirty: list[tuple[str, int]],
    clear_rebuild_pending: bool,
    report: Any | None = None,
    written_dates: Iterable[str] = (),
    evidence_names: Iterable[str] = (),
    rendered_memberships: Mapping[str, Any] | None = None,
    replace_membership: bool = False,
    selection_fingerprints: Mapping[str, str] | None = None,
    old_manifest_identity: str | None = None,
    post_swap: Callable[[sqlite3.Connection], None] | None = None,
) -> None:
    """Verify references/wire bytes, persist retirement intent, swap, and finalize."""
    from publisher import publisher as pub

    tmp_manifest: Path | None = None
    manifest_replaced = False
    new_identity: str | None = None
    commit_start_mono = time.monotonic()
    effective_start_mono = (
        operation_start_mono
        if operation_start_mono is not None
        else commit_start_mono
    )
    old_digest = (
        active_manifest.digest
        if active_manifest is not None
        and getattr(active_manifest, "format", None) == "digest"
        else None
    )
    old_identity = old_manifest_identity or pub.active_manifest_identity(
        file_list_path, active_manifest
    )
    try:
        pub.sync_objects_dir(resolved_data_dir)
        pub.verify_manifest_objects(resolved_data_dir, new_manifest)
        manifest_payload = pub.digest_manifest_bytes(new_manifest)
        new_identity = pub.manifest_bytes_sha256(manifest_payload)
        tmp_manifest = pub._write_temp_bytes(
            file_list_path.parent,
            ".tmp-file-list-",
            ".json",
            manifest_payload,
        )
        pub._ensure_valid_public_destination(file_list_path)
        with write_tx(conn):
            pub.begin_object_retirement(
                conn,
                old_manifest=old_digest,
                new_manifest=new_manifest,
                old_manifest_sha256=old_identity,
                new_manifest_sha256=new_identity,
            )
        pub._atomic_replace_text(tmp_manifest, file_list_path)
        tmp_manifest = None
        manifest_replaced = True
        if report is not None:
            report.dates_written.extend(
                sorted({str(date_str) for date_str in written_dates})
            )
            report.evidence_written.extend(list(evidence_names))
        post_time_ms = pub._logical_commit_time_ms(
            as_of_ms, effective_start_mono
        )
        with write_tx(conn):
            pub.finalize_object_retirement(
                conn,
                new_manifest=new_manifest,
                new_manifest_sha256=new_identity,
                now_ms=post_time_ms,
            )
            pub._clear_observed_dirty_tokens(
                conn,
                observed_dirty,
                clear_rebuild_pending=clear_rebuild_pending,
            )
            if rendered_memberships is not None:
                pub.promote_staged_membership(
                    conn,
                    rendered_memberships,
                    replace_all=replace_membership,
                )
            if selection_fingerprints is not None:
                pub._save_selection_fingerprints_if_changed(
                    conn,
                    selection_fingerprints,
                    selection_fingerprints.keys(),
                )
            if post_swap is not None:
                post_swap(conn)
    except BaseException:
        try:
            recovery_ms = pub._logical_commit_time_ms(
                as_of_ms, effective_start_mono
            )
            swapped = manifest_replaced
            if not swapped and new_identity is not None:
                try:
                    current_active = pub._resolve_active_manifest(file_list_path)
                    if (
                        current_active.format == "digest"
                        and pub.active_manifest_identity(
                            file_list_path, current_active
                        )
                        == new_identity
                    ):
                        swapped = True
                except Exception:
                    swapped = False
            if swapped and new_identity is not None:
                with write_tx(conn):
                    pub.resolve_object_retirement(
                        conn,
                        data_dir=resolved_data_dir,
                        active_manifest_identity=new_identity,
                        manifest=new_manifest,
                        now_ms=recovery_ms,
                    )
                    pub.reconcile_object_tracking(
                        conn,
                        data_dir=resolved_data_dir,
                        manifest=new_manifest,
                        now_ms=recovery_ms,
                    )
                if rendered_memberships is not None:
                    try:
                        with write_tx(conn):
                            pub.promote_staged_membership(
                                conn,
                                rendered_memberships,
                                replace_all=replace_membership,
                            )
                    except Exception:
                        pass
            else:
                with write_tx(conn):
                    pub.resolve_object_retirement(
                        conn,
                        data_dir=resolved_data_dir,
                        active_manifest_identity=old_identity,
                        manifest=old_digest,
                        now_ms=recovery_ms,
                    )
                    pub.reconcile_object_tracking(
                        conn,
                        data_dir=resolved_data_dir,
                        manifest=old_digest,
                        now_ms=recovery_ms,
                    )
        except Exception:
            pass
        raise
    finally:
        if tmp_manifest is not None:
            try:
                if tmp_manifest.exists():
                    tmp_manifest.unlink()
            except OSError:
                pass


__all__ = [
    "GuardedPreparation",
    "commit_digest_manifest",
    "prepare_guarded_publication",
    "selection_fingerprint",
]
