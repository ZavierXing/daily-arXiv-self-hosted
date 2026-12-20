"""Explicit coordinated legacy plaintext to digest manifest cutover."""

from __future__ import annotations

import os
import sqlite3
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from publisher.curated import (
    curated_historical_dates,
    refresh_curated_fingerprints_for_commit,
    refresh_curated_fingerprints_for_drain,
)
from publisher.delivery import DeliveryError
from publisher.guarded import (
    commit_digest_manifest,
    prepare_guarded_publication,
    selection_fingerprint,
)
from publisher.manifest import ManifestError, validate_digest_manifest
from publisher.render import evidence_filename_for_date
from publisher.provenance import payload_digest
from quality.projection import _parse_preserved_rows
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


@dataclass
class _PinnedLegacy:
    manifest_entries: list[tuple[str, str, str]]
    manifest_dates: list[str]
    summary_bytes_by_name: dict[str, bytes]
    evidence_bytes_by_date: dict[str, bytes]
    locale_payloads_by_date: dict[str, list[tuple[str, str, bytes]]]
    carry_memberships: dict[str, Any]
    captured: Any


def _pin_legacy_plaintext(
    pub: Any,
    c: sqlite3.Connection,
    *,
    file_list_path: Path,
    data_dir: Path,
    selection_context: Any,
    active_manifest: Any,
    curated_context: Any = None,
    as_of_ms: int | None = None,
) -> _PinnedLegacy:
    entries = pub._plaintext_manifest_entries(
        file_list_path, active_manifest.raw
    )
    for _date, _locale, name in entries:
        path = data_dir / name
        pub._ensure_valid_public_destination(path)
        if not path.is_file():
            raise pub.PublisherError(f"missing manifest summary {name}")
    pub.validate_existing_managed_jsonl(data_dir)
    temp_context = tempfile.TemporaryDirectory(prefix="arxiv-cutover-pinned-")
    temp_dir = Path(temp_context.name)
    try:
        summary_bytes_by_name: dict[str, bytes] = {}
        for _date, _locale, name in entries:
            payload = (data_dir / name).read_bytes()
            summary_bytes_by_name[name] = payload
            (temp_dir / name).write_bytes(payload)
        manifest_dates = sorted(
            {date for date, _locale, _name in entries}
        )
        evidence_bytes_by_date: dict[str, bytes] = {}
        for date_str in manifest_dates:
            path = data_dir / evidence_filename_for_date(date_str)
            pub._ensure_valid_public_destination(path)
            if path.is_file():
                evidence_bytes_by_date[date_str] = path.read_bytes()
        stored_records = pub._load_summary_provenance_records(c)
        preserved_zh: list[str] = []
        preserved_en: list[str] = []
        preserved_en_snapshots: list[str] = []
        provenance: dict[str, dict[str, str]] = {}
        preserved_paths: dict[str, list[Path]] = {}
        unregistered_dates: set[str] = set()
        for date_str, locale, name in entries:
            payload = summary_bytes_by_name[name]
            digest = payload_digest(payload)
            entry_prov = provenance.setdefault(date_str, {})
            if locale == "Chinese":
                preserved_zh.append(name)
                entry_prov["Chinese"] = "preserved_snapshot"
                preserved_paths.setdefault(date_str, []).append(
                    temp_dir / name
                )
                continue
            preserved_en.append(name)
            prior = stored_records.get(date_str, {}).get("English")
            registered = False
            if (
                prior is not None
                and prior.provenance == "db_published"
                and prior.digest == digest
            ):
                effective = "db_published"
                registered = True
            elif (
                prior is not None
                and prior.provenance == "preserved_snapshot"
                and (prior.digest == digest or prior.digest is None)
            ):
                effective = "preserved_snapshot"
                registered = bool(prior.registered)
            else:
                effective = "preserved_snapshot"
            if not registered:
                unregistered_dates.add(date_str)
            entry_prov["English"] = effective
            if effective == "preserved_snapshot":
                preserved_en_snapshots.append(name)
                preserved_paths.setdefault(date_str, []).append(
                    temp_dir / name
                )
        for paths in preserved_paths.values():
            paths.sort(key=lambda p: p.name)
        locale_payloads_by_date: dict[
            str, list[tuple[str, str, bytes]]
        ] = {}
        carry_memberships: dict[str, Any] = {}
        for date_str in manifest_dates:
            payloads: list[tuple[str, str, bytes]] = []
            for locale in ("Chinese", "English"):
                name = f"{date_str}_AI_enhanced_{locale}.jsonl"
                if name not in summary_bytes_by_name:
                    continue
                prov = provenance.get(date_str, {}).get(locale)
                if prov is None:
                    continue
                payloads.append(
                    (locale, prov, summary_bytes_by_name[name])
                )
            locale_payloads_by_date[date_str] = payloads
            carry_memberships[date_str] = _rows_membership(
                date_str, payloads
            )
        fingerprints = pub._compute_selection_fingerprints(
            c,
            selection_context,
            manifest_dates,
            curated_context=curated_context,
            as_of_ms=as_of_ms,
        )
        stored_fingerprints = pub._load_selection_fingerprints(c)
        changed_dates = {
            date_str
            for date_str, fingerprint in fingerprints.items()
            if date_str in stored_fingerprints
            and stored_fingerprints[date_str] != fingerprint
        }
        historical = curated_historical_dates(
            provenance,
            curated_context.config if curated_context is not None else None,
            conn=c,
            unregistered_preserved_en_dates=unregistered_dates,
        )
        for date_str in historical:
            for name in preserved_en:
                if not name.startswith(f"{date_str}_"):
                    continue
                if name not in preserved_en_snapshots:
                    preserved_en_snapshots.append(name)
                path = temp_dir / Path(name).name
                if path.is_file():
                    paths = preserved_paths.setdefault(date_str, [])
                    if path not in paths:
                        paths.append(path)
                    paths.sort(key=lambda p: p.name)
        captured = pub.CapturedManifestState(
            active=active_manifest,
            preserved_zh=preserved_zh,
            preserved_en=preserved_en,
            preserved_en_snapshots=preserved_en_snapshots,
            preserved_paths_by_date=preserved_paths,
            bootstrap_data_dir=temp_dir,
            provenance=provenance,
            selection_fingerprints=fingerprints,
            selection_changed_dates=changed_dates,
            unregistered_preserved_en_dates=unregistered_dates,
            curated_historical_dates=historical,
            temp_context=temp_context,
        )
    except BaseException:
        temp_context.cleanup()
        raise
    return _PinnedLegacy(
        manifest_entries=entries,
        manifest_dates=manifest_dates,
        summary_bytes_by_name=summary_bytes_by_name,
        evidence_bytes_by_date=evidence_bytes_by_date,
        locale_payloads_by_date=locale_payloads_by_date,
        carry_memberships=carry_memberships,
        captured=captured,
    )


def _pending_rebuild(c: sqlite3.Connection) -> bool:
    with read_tx(c):
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'"
        ).fetchone()
    return bool(
        row is not None
        and str(row["value"]).strip().lower() in ("1", "true", "yes")
    )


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
    curated_only: bool | None = None,
    registry_path: str | os.PathLike[str] | None = None,
    curated_start_date: str | None = None,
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
        curated_config,
    ) = pub._resolve_publish_context(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile=current_profile,
        legacy_profiles=legacy_profiles,
        curated_only=curated_only,
        registry_path=registry_path,
        curated_start_date=curated_start_date,
    )
    curated_context = pub.load_curated_context(curated_config)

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
        staging_started = False
        commit_started = False
        try:
            file_list_path = resolved_assets_dir / "file-list.txt"
            pub._ensure_valid_public_destination(file_list_path)
            active_manifest = pub._resolve_active_manifest(file_list_path)
            pub.sync_manifest_object_state(
                c,
                data_dir=resolved_data_dir,
                file_list_path=file_list_path,
                active=active_manifest,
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

            pinned = _pin_legacy_plaintext(
                pub,
                c,
                file_list_path=file_list_path,
                data_dir=resolved_data_dir,
                selection_context=selection_context,
                active_manifest=active_manifest,
                curated_context=curated_context,
                as_of_ms=as_of_ms,
            )
            captured = pinned.captured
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
            full_rebuild = _pending_rebuild(c)
            if curated_context is not None:
                refresh_curated_fingerprints_for_drain(
                    c, selection_context, captured, curated_context, as_of_ms
                )
            if full_rebuild:
                prepared = prepare_guarded_publication(
                    c,
                    selection_context=selection_context,
                    captured=captured,
                    effective_policy=effective_policy,
                    as_of_ms=as_of_ms,
                    mode="full",
                    curated_context=curated_context,
                )
            else:
                with read_tx(c):
                    initial_dirty_dates = [
                        pdate for pdate, _ in pub._read_dirty_tokens(c)
                    ]
                prepared = prepare_guarded_publication(
                    c,
                    selection_context=selection_context,
                    captured=captured,
                    effective_policy=effective_policy,
                    as_of_ms=as_of_ms,
                    mode="cutover",
                    initial_dirty_dates=initial_dirty_dates,
                    carry_dates=pinned.manifest_dates,
                    carry_memberships=pinned.carry_memberships,
                    curated_context=curated_context,
                )

            new_dates: dict[str, Any] = {}
            membership: dict[str, Any] = {}
            staging_started = True
            evidence_names: list[str] = []
            for date_str in prepared.snapshot_dates:
                rendered = prepared.rendered_by_date.get(date_str)
                date_summaries: dict[str, Any] = {}
                evidence_digest: str | None = None
                if rendered is not None:
                    if rendered.should_write_summary:
                        digest = pub.install_object(
                            resolved_data_dir, rendered.summary_bytes
                        )
                        date_summaries["English"] = {
                            "digest": digest,
                            "provenance": "db_published",
                        }
                    else:
                        en_name = f"{date_str}_AI_enhanced_English.jsonl"
                        retained_names = {
                            path.name
                            for path in prepared.final_inputs[date_str][1]
                        }
                        payload = pinned.summary_bytes_by_name.get(en_name)
                        prov = captured.provenance.get(date_str, {}).get(
                            "English"
                        )
                        if (
                            payload is not None
                            and prov == "preserved_snapshot"
                            and en_name in retained_names
                        ):
                            digest = pub.install_object(
                                resolved_data_dir, payload
                            )
                            date_summaries["English"] = {
                                "digest": digest,
                                "provenance": "preserved_snapshot",
                            }
                    zh_name = f"{date_str}_AI_enhanced_Chinese.jsonl"
                    zh_payload = pinned.summary_bytes_by_name.get(zh_name)
                    if zh_payload is not None:
                        digest = pub.install_object(
                            resolved_data_dir, zh_payload
                        )
                        date_summaries["Chinese"] = {
                            "digest": digest,
                            "provenance": "preserved_snapshot",
                        }
                    if rendered.should_write_evidence:
                        evidence_digest = pub.install_object(
                            resolved_data_dir, rendered.evidence_bytes
                        )
                        evidence_names.append(rendered.evidence_filename)
                    membership[date_str] = rendered.membership
                else:
                    for locale, prov, payload in pinned.locale_payloads_by_date.get(
                        date_str, []
                    ):
                        digest = pub.install_object(
                            resolved_data_dir, payload
                        )
                        date_summaries[locale] = {
                            "digest": digest,
                            "provenance": prov,
                        }
                    evidence_payload = pinned.evidence_bytes_by_date.get(
                        date_str
                    )
                    if evidence_payload is not None:
                        evidence_digest = pub.install_object(
                            resolved_data_dir, evidence_payload
                        )
                        evidence_names.append(
                            evidence_filename_for_date(date_str)
                        )
                    membership[date_str] = pinned.carry_memberships.get(
                        date_str, {"papers": {}}
                    )
                if not date_summaries:
                    membership.pop(date_str, None)
                    continue
                entry_out: dict[str, Any] = {"summaries": date_summaries}
                if evidence_digest is not None:
                    entry_out["evidence_digest"] = evidence_digest
                new_dates[date_str] = entry_out

            if full_rebuild:
                final_membership = dict(prepared.rendered_memberships)
            else:
                final_membership = {
                    date_str: membership.get(date_str, {"papers": {}})
                    for date_str in sorted(new_dates)
                }
            if curated_context is not None:
                final_fingerprints = refresh_curated_fingerprints_for_commit(
                    c,
                    selection_context,
                    captured,
                    curated_context,
                    as_of_ms,
                    manifest_entries=[
                        f"{date_str}_AI_enhanced_English.jsonl"
                        for date_str in sorted(new_dates)
                    ],
                )
            else:
                final_fingerprints = dict(captured.selection_fingerprints)
                if full_rebuild:
                    for date_str in prepared.snapshot_dates:
                        final_fingerprints[date_str] = selection_fingerprint(
                            prepared.snapshot_rows_by_date.get(date_str, [])
                        )
                else:
                    for date_str, rows in prepared.snapshot_rows_by_date.items():
                        final_fingerprints[date_str] = selection_fingerprint(rows)
            try:
                new_manifest = validate_digest_manifest(
                    {"schema_version": 1, "dates": new_dates}
                )
            except ManifestError as exc:
                raise DeliveryError("invalid digest manifest") from exc
            commit_started = True
            old_identity = pub.active_manifest_identity(
                file_list_path, active_manifest
            )
            commit_digest_manifest(
                c,
                resolved_data_dir=resolved_data_dir,
                file_list_path=file_list_path,
                active_manifest=active_manifest,
                new_manifest=new_manifest,
                as_of_ms=as_of_ms,
                operation_start_mono=operation_start_mono,
                observed_dirty=prepared.observed_dirty,
                clear_rebuild_pending=full_rebuild,
                report=report,
                written_dates=sorted(new_dates.keys()),
                evidence_names=evidence_names,
                rendered_memberships=final_membership,
                replace_membership=True,
                selection_fingerprints=final_fingerprints,
                old_manifest_identity=old_identity,
            )
            report.chinese_preserved = list(captured.preserved_zh)
            return report
        except BaseException:
            if (
                active_manifest is not None
                and active_manifest.format == "plaintext"
                and staging_started
                and not commit_started
            ):
                try:
                    pub.sync_manifest_object_state(
                        c,
                        data_dir=resolved_data_dir,
                        file_list_path=resolved_assets_dir / "file-list.txt",
                        active=active_manifest,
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
