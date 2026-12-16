"""Explicit coordinated legacy plaintext to digest manifest cutover."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import time
from pathlib import Path
from typing import Any

from publisher.delivery import DeliveryError
from publisher.manifest import validate_digest_manifest
from publisher.render import evidence_filename_for_date
from quality.projection import _parse_preserved_rows
from quality.publication_state import load_evidence_dirty_tokens
from storage.db import read_tx, write_tx
from storage.locks import file_lock


def _rows_membership(
    date_str: str,
    locale_rows: list[tuple[str, str, bytes]],
) -> dict[str, Any]:
    papers: dict[str, dict[str, list[int]]] = {}
    with tempfile.TemporaryDirectory(prefix="arxiv-cutover-parse-") as temp_name:
        temp_dir = Path(temp_name)
        for locale, provenance, payload in locale_rows:
            name = f"{date_str}_AI_enhanced_{locale}.jsonl"
            path = temp_dir / name
            path.write_bytes(payload)
            for row in _parse_preserved_rows(locale, path):
                base = str(row["arxiv_id"])
                entry = papers.setdefault(
                    base, {"displayed_versions": [], "preserved_versions": []}
                )
                explicit = row.get("explicit_version")
                if (
                    isinstance(explicit, int)
                    and not isinstance(explicit, bool)
                    and row.get("version_conflict_reason") is None
                ):
                    if provenance == "db_published":
                        entry["displayed_versions"] = sorted(
                            set(entry["displayed_versions"]) | {int(explicit)}
                        )
                    else:
                        entry["preserved_versions"] = sorted(
                            set(entry["preserved_versions"]) | {int(explicit)}
                        )
    return {"papers": papers}


def _selection_fingerprint(rows: list[dict[str, Any]]) -> str:
    from storage.schema import dumps_json_strict

    return hashlib.sha256(
        dumps_json_strict(rows).encode("utf-8")
    ).hexdigest()


def cutover_to_digest(
    conn: sqlite3.Connection | None = None,
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    data_dir: str | os.PathLike[str] | None = None,
    assets_dir: str | os.PathLike[str] | None = None,
    assume_locked: bool = False,
    current_profile: str | None = None,
    legacy_profiles: list[str] | None = None,
    now_ms: int | None = None,
    policy: Any = None,
) -> Any:
    from publisher import publisher as pub

    (
        resolved_data_dir,
        resolved_assets_dir,
        resolved_store_dir,
        resolved_db_path,
        resolved_current,
        resolved_legacy,
        selection_context,
    ) = pub._resolve_publish_context(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile=current_profile,
        legacy_profiles=legacy_profiles,
    )

    def _run_with_lock() -> Any:
        owns_conn = conn is None
        c = conn if conn is not None else pub.db_conn(
            db_path=resolved_db_path, store_dir=resolved_store_dir
        )
        report = pub.RebuildReport()
        as_of_ms = int(now_ms if now_ms is not None else time.time() * 1000)
        operation_start_mono = time.monotonic()
        captured = None
        active_manifest = None
        manifest_replaced = False
        staging_started = False
        try:
            file_list_path = resolved_assets_dir / "file-list.txt"
            pub._ensure_valid_public_destination(file_list_path)
            active_manifest = pub._resolve_active_manifest(file_list_path)
            pub.reconcile_object_tracking(
                c,
                data_dir=resolved_data_dir,
                manifest=(
                    active_manifest.digest
                    if active_manifest.format == "digest"
                    else None
                ),
                now_ms=as_of_ms,
            )
            if active_manifest.format == "digest":
                try:
                    pub.verify_manifest_objects(
                        resolved_data_dir, active_manifest.digest
                    )
                except DeliveryError as exc:
                    raise pub.PublisherError(str(exc)) from exc
                return report

            try:
                pub.validate_existing_managed_jsonl(resolved_data_dir)
            except pub.PublisherError:
                raise
            captured = pub._capture_manifest_state(
                c,
                file_list_path,
                resolved_data_dir,
                selection_context,
                active_manifest,
            )
            summary_bytes_by_name: dict[str, bytes] = {}
            for name in [*captured.preserved_zh, *captured.preserved_en]:
                path = resolved_data_dir / name
                if not path.is_file():
                    raise pub.PublisherError(f"missing manifest summary {name}")
                payload = path.read_bytes()
                summary_bytes_by_name[name] = payload
            evidence_bytes_by_date: dict[str, bytes] = {}
            manifest_dates = sorted(
                {
                    info[0]
                    for name in summary_bytes_by_name
                    for info in (pub._managed_summary_info(name),)
                    if info is not None
                }
            )
            for date_str in manifest_dates:
                evidence_path = resolved_data_dir / evidence_filename_for_date(
                    date_str
                )
                if evidence_path.is_file():
                    evidence_bytes_by_date[date_str] = evidence_path.read_bytes()
            effective_policy = pub._bootstrap_publication_state(
                c,
                preserved_zh=captured.preserved_zh,
                preserved_en=captured.preserved_en,
                preserved_en_snapshot_names=set(
                    captured.preserved_en_snapshots
                ),
                data_dir=captured.bootstrap_data_dir,
                as_of_ms=as_of_ms,
                policy=policy,
            )
            with read_tx(c):
                observed_dirty = pub._read_dirty_tokens(c)
                dirty_map = dict(observed_dirty)
                evidence_tokens = load_evidence_dirty_tokens(c)
                dirty_dates = [date_str for date_str, _ in observed_dirty]
                snapshot_rows_by_date: dict[str, list[dict[str, Any]]] = {}
                for date_str in dirty_dates:
                    snapshot_rows_by_date[date_str] = [
                        dict(row)
                        for row in pub.select_displayed_records(
                            c,
                            selection_context,
                            paper_date=date_str,
                        )
                    ]
                pending_row = c.execute(
                    "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
                ).fetchone()
                clear_rebuild_pending = bool(
                    pending_row is not None
                    and str(pending_row["value"]).strip().lower()
                    in ("1", "true", "yes")
                )

            rendered_by_date: dict[str, Any] = {}
            for date_str in dirty_dates:
                final_rows, final_paths = pub._plan_date_inputs(
                    captured,
                    date_str,
                    snapshot_rows_by_date.get(date_str, []),
                    replace_all=False,
                    dirty_token=dirty_map.get(date_str),
                    evidence_token=evidence_tokens.get(date_str),
                )
                rendered = pub.render_date_publication(
                    c,
                    paper_date=date_str,
                    selection_context=selection_context,
                    preserved_paths=final_paths,
                    as_of_ms=as_of_ms,
                    policy=effective_policy,
                    rows=final_rows,
                    formatter=pub.format_jsonl_record,
                )
                rendered_by_date[date_str] = rendered

            manifest_dates_set = set(manifest_dates) | set(dirty_dates)
            new_dates: dict[str, Any] = {}
            membership: dict[str, Any] = {}
            final_fingerprints = dict(captured.selection_fingerprints)
            staging_started = True
            for date_str in sorted(manifest_dates_set):
                rendered = rendered_by_date.get(date_str)
                locale_payloads: list[tuple[str, str, bytes]] = []
                date_summaries: dict[str, Any] = {}
                evidence_digest: str | None = None
                if rendered is not None:
                    if rendered.should_write_evidence:
                        evidence_digest = pub.install_object(
                            resolved_data_dir, rendered.evidence_bytes
                        )
                    if rendered.should_write_evidence:
                        report.evidence_written.append(
                            rendered.evidence_filename
                        )
                    if rendered.should_write_summary:
                        digest = pub.install_object(
                            resolved_data_dir, rendered.summary_bytes
                        )
                        date_summaries["English"] = {
                            "digest": digest,
                            "provenance": "db_published",
                        }
                        locale_payloads.append(
                            ("English", "db_published", rendered.summary_bytes)
                        )
                    # Carry preserved summaries not replaced by DB summary.
                    for locale in ("English", "Chinese"):
                        name = f"{date_str}_AI_enhanced_{locale}.jsonl"
                        if locale in date_summaries:
                            continue
                        payload = summary_bytes_by_name.get(name)
                        if payload is None:
                            continue
                        provenance = captured.provenance.get(
                            date_str, {}
                        ).get(locale)
                        if locale == "English":
                            if provenance != "preserved_snapshot":
                                continue
                        else:
                            provenance = provenance or "preserved_snapshot"
                        digest = pub.install_object(resolved_data_dir, payload)
                        date_summaries[locale] = {
                            "digest": digest,
                            "provenance": provenance,
                        }
                        locale_payloads.append(
                            (locale, str(provenance), payload)
                        )
                    membership[date_str] = rendered.membership
                    if date_str in snapshot_rows_by_date:
                        final_fingerprints[date_str] = _selection_fingerprint(
                            snapshot_rows_by_date[date_str]
                        )
                else:
                    for locale in ("English", "Chinese"):
                        name = f"{date_str}_AI_enhanced_{locale}.jsonl"
                        payload = summary_bytes_by_name.get(name)
                        if payload is None:
                            continue
                        provenance = captured.provenance.get(
                            date_str, {}
                        ).get(
                            locale,
                            "preserved_snapshot"
                            if locale == "Chinese"
                            else "db_published",
                        )
                        digest = pub.install_object(resolved_data_dir, payload)
                        date_summaries[locale] = {
                            "digest": digest,
                            "provenance": provenance,
                        }
                        locale_payloads.append(
                            (locale, str(provenance), payload)
                        )
                    if date_summaries:
                        membership[date_str] = _rows_membership(
                            date_str, locale_payloads
                        )
                    existing_evidence = evidence_bytes_by_date.get(date_str)
                    if existing_evidence is not None:
                        evidence_digest = pub.install_object(
                            resolved_data_dir, existing_evidence
                        )
                if not date_summaries:
                    continue
                entry_out: dict[str, Any] = {
                    "summaries": date_summaries,
                }
                if evidence_digest is not None:
                    entry_out["evidence_digest"] = evidence_digest
                new_dates[date_str] = entry_out

            pub.sync_objects_dir(resolved_data_dir)
            new_manifest = validate_digest_manifest(
                {"schema_version": 1, "dates": new_dates}
            )
            pub.verify_manifest_objects(resolved_data_dir, new_manifest)
            manifest_payload = pub.digest_manifest_bytes(new_manifest)
            tmp_manifest = pub._write_temp_bytes(
                file_list_path.parent,
                ".tmp-file-list-",
                ".json",
                manifest_payload,
            )
            try:
                commit_time_ms = pub._logical_commit_time_ms(
                    as_of_ms, operation_start_mono
                )
                with write_tx(c):
                    pub.update_unreferenced_objects(
                        c,
                        old_manifest=None,
                        new_manifest=new_manifest,
                        now_ms=commit_time_ms,
                    )
                pub._atomic_replace_text(tmp_manifest, file_list_path)
                tmp_manifest = None
                manifest_replaced = True
                report.dates_written.extend(sorted(new_dates.keys()))
                report.chinese_preserved = list(captured.preserved_zh)
                with write_tx(c):
                    pub._clear_observed_dirty_tokens(
                        c,
                        observed_dirty,
                        clear_rebuild_pending=clear_rebuild_pending,
                    )
                    pub.promote_staged_membership(
                        c,
                        membership,
                        replace_all=True,
                    )
                    pub._save_selection_fingerprints_if_changed(
                        c,
                        final_fingerprints,
                        new_dates.keys(),
                    )
            finally:
                if tmp_manifest is not None:
                    try:
                        tmp_manifest.unlink()
                    except OSError:
                        pass
            return report
        except BaseException:
            if (
                active_manifest is not None
                and active_manifest.format == "plaintext"
                and staging_started
                and not manifest_replaced
            ):
                try:
                    pub.reconcile_object_tracking(
                        c,
                        data_dir=resolved_data_dir,
                        manifest=None,
                        now_ms=pub._logical_commit_time_ms(
                            as_of_ms, operation_start_mono
                        ),
                    )
                except Exception:
                    pass
            raise
        finally:
            if captured is not None:
                captured.cleanup()
            if owns_conn:
                c.close()

    if assume_locked:
        return _run_with_lock()
    with file_lock("publish", store_dir=resolved_store_dir):
        return _run_with_lock()


__all__ = ["cutover_to_digest"]
