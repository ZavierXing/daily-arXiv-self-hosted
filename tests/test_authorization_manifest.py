"""Authorization manifest v1 validation, apply/revoke, and freshness tests."""

from __future__ import annotations

import copy
import json
import sqlite3
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest

import test_quality_identity as qi
from quality.authorization import (
    AuthorizationManifestError,
    apply_authorization_manifest,
    build_authorization_manifest,
    load_current_verified_metadata,
    parse_authorization_manifest,
    revoke_authorization_manifest,
    validate_authorization_current,
)
from quality.identity import (
    AnalysisAuthorization,
    PaperMetadata,
    build_analysis_authorization,
    canonical_arxiv_doi,
    pre_analysis_eligible,
)
from quality.identity_models import (
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
)
from quality.identity_storage import (
    IdentityStorageError,
    record_identity_resolution,
)
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import compute_content_hash

REGISTRY = qi._fixture_registry()
PROFILE = "current"
NOW = 2_000_000
DEFAULT_TITLE = qi.TITLE
DEFAULT_SUMMARY = "A systems paper."
DEFAULT_AUTHOR = "Tri Dao"
DEFAULT_AUTHOR_ID = "A1001"


@dataclass(frozen=True)
class SeededPaper:
    arxiv_id: str
    version: int
    title: str
    summary: str
    author: str
    author_id: str
    content_hash: str
    comments: str | None
    journal_ref: str | None
    doi: str | None
    source_version: str
    observed_at: int
    fetch_token: int
    revision: int
    provenance: str
    observation_id: int
    metadata: PaperMetadata
    work: Any
    eligibility: Any
    resolution_id: int | None


def open_store(tmp_path: Path, name: str) -> tuple[sqlite3.Connection, Path, Path]:
    store = tmp_path / name
    store.mkdir(parents=True, exist_ok=True)
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    return conn(db_path=db_path, store_dir=store), db_path, store


def _insert_paper_row(
    c: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    latest_version: int,
    title: str,
    summary: str,
    authors: tuple[str, ...],
    content_hash: str,
    now_ms: int = 1000,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT OR IGNORE INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?, '2026-12-10', ?, ?, ?, ?, ?, '["cs.LG"]', 'cs.LG',
                         ?, NULL, ?, ?)""",
            (
                arxiv_id,
                now_ms,
                now_ms,
                now_ms,
                now_ms,
                latest_version,
                f"https://arxiv.org/abs/{arxiv_id}",
                now_ms,
                now_ms,
            ),
        )
        c.execute(
            """INSERT OR IGNORE INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?, ?, ?, ?, ?, ?, 'arxiv_api', ?, ?, ?)""",
            (
                arxiv_id,
                version,
                title,
                summary,
                json.dumps(list(authors)),
                content_hash,
                now_ms,
                now_ms,
                now_ms,
            ),
        )


def seed_paper(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    version: int = 1,
    latest_version: int | None = None,
    title: str = DEFAULT_TITLE,
    summary: str = DEFAULT_SUMMARY,
    author: str = DEFAULT_AUTHOR,
    author_id: str = DEFAULT_AUTHOR_ID,
    comments: str | None = None,
    journal_ref: str | None = None,
    doi: str | None = None,
    provenance: str = "verified_exact",
    observed_at: int = 1000,
    fetch_token: int = 1,
    revision: int = 1,
    eligible: bool = True,
    evidence_fingerprint: str | None = None,
    registry: Any = REGISTRY,
    record_resolution: bool = True,
    linked_dois: tuple[str, ...] | None = None,
    payload_overrides: dict[str, Any] | None = None,
) -> SeededPaper:
    authors = (author,)
    content_hash = compute_content_hash(title, summary, authors)
    _insert_paper_row(
        c,
        arxiv_id,
        version,
        latest_version=latest_version or version,
        title=title,
        summary=summary,
        authors=authors,
        content_hash=content_hash,
    )
    with write_tx(c):
        cur = c.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision,
                   identity_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, 'arxiv', 'v1', ?, ?, ?)""",
            (
                arxiv_id,
                version,
                comments,
                journal_ref,
                doi,
                observed_at,
                fetch_token,
                revision,
                provenance,
            ),
        )
        observation_id = int(cur.lastrowid)
    metadata = PaperMetadata(
        arxiv_id=arxiv_id,
        version=version,
        title=title,
        summary=summary,
        authors=authors,
        content_hash=content_hash,
        comments=comments,
        journal_ref=journal_ref,
        doi=doi,
        observation_id=observation_id,
        source="arxiv",
        source_version="v1",
        fetch_token=fetch_token,
        revision=revision,
        observed_at=observed_at,
        identity_provenance=provenance,
    )
    work_linked_dois = (
        list(linked_dois)
        if linked_dois is not None
        else [canonical_arxiv_doi(arxiv_id)]
    )
    work_payload = {
        "provider": "openalex",
        "work_id": "W1",
        "arxiv_id": arxiv_id,
        "version": version,
        "title": title,
        "authors": [
            {
                "name": author,
                "author_id": author_id,
                "collective": False,
                "institutions": [
                    {"openalex_id": "I1003", "name": "Princeton University"}
                ],
                "raw_affiliations": ["Princeton University"],
            }
        ],
        "linked_dois": work_linked_dois,
        "doi": None,
        "authors_truncated": False,
    }
    from storage.schema import dumps_json_strict

    if eligible:
        from quality.openalex import classify_openalex_record_set

        classification = classify_openalex_record_set(
            [(tuple(work_linked_dois), ())],
            requested_arxiv_id=arxiv_id,
            metadata_doi=doi,
        )
        outcome_status = classification.status
        outcome_reason = classification.reason
    else:
        outcome_status = "not_found"
        outcome_reason = "not_found"
    payload = {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_observation_fingerprint": qi.metadata_observation_fingerprint(
            metadata
        ),
        "metadata_observation_id": metadata.observation_id,
        "metadata_doi": metadata.doi,
        "requested_arxiv_id": arxiv_id,
        "requested_version": version,
        "requested_doi": canonical_arxiv_doi(arxiv_id),
        "outcome_status": outcome_status,
        "outcome_reason": outcome_reason,
        "observations": [work_payload] if eligible else [],
    }
    if payload_overrides:
        payload.update(payload_overrides)
    with write_tx(c):
        cur_obs = c.execute(
            """INSERT INTO quality_identity_observations (
                   arxiv_id, version, provider, fetch_token, observed_at,
                   source, source_version, identity_provenance,
                   normalized_payload_json
               ) VALUES (?, ?, 'openalex', ?, ?, 'openalex',
                         'openalex_work_v1', 'verified_exact', ?)""",
            (
                arxiv_id,
                version,
                fetch_token,
                observed_at,
                dumps_json_strict(payload),
            ),
        )
        identity_observation_id = int(cur_obs.lastrowid)
    work = qi._work(
        arxiv_id=arxiv_id,
        version=version,
        title=title,
        authors=(
            qi._work_author(
                name=author,
                author_id=author_id,
            ),
        ),
        linked_dois=tuple(work_linked_dois),
        observed_at=observed_at,
        observation_id=f"{identity_observation_id}:0",
        fetch_token=fetch_token,
        revision=fetch_token,
        source_version="openalex_work_v1",
        identity_provenance="verified_exact",
    )
    eligibility = pre_analysis_eligible(
        metadata,
        registry,
        [work] if eligible else [],
    )
    resolution_id = None
    if record_resolution:
        resolution_id = record_identity_resolution(
            c,
            eligibility,
            observed_at=observed_at,
            evidence_fingerprint=evidence_fingerprint,
        )
    return SeededPaper(
        arxiv_id=arxiv_id,
        version=version,
        title=title,
        summary=summary,
        author=author,
        author_id=author_id,
        content_hash=content_hash,
        comments=comments,
        journal_ref=journal_ref,
        doi=doi,
        source_version="v1",
        observed_at=observed_at,
        fetch_token=fetch_token,
        revision=revision,
        provenance=provenance,
        observation_id=observation_id,
        metadata=metadata,
        work=work,
        eligibility=eligibility,
        resolution_id=resolution_id,
    )


def add_metadata_observation(
    c: sqlite3.Connection,
    seeded: SeededPaper,
    *,
    fetch_token: int,
    comments: str | None = "changed",
    journal_ref: str | None = None,
    doi: str | None = None,
    provenance: str = "verified_exact",
    observed_at: int = 2000,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision,
                   identity_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, 'arxiv', 'v1', ?, ?, ?)""",
            (
                seeded.arxiv_id,
                seeded.version,
                comments,
                journal_ref,
                doi,
                observed_at,
                fetch_token,
                fetch_token,
                provenance,
            ),
        )


def authorization_for(
    seeded: SeededPaper,
    *,
    batch_id: str = "batch-1",
    report_id: str = "report-1",
    profile: str = PROFILE,
    expires_at_ms: int | None = None,
    registry: Any = REGISTRY,
) -> AnalysisAuthorization:
    return build_analysis_authorization(
        seeded.metadata,
        registry,
        [seeded.work] if seeded.eligibility.eligible else [],
        batch_id=batch_id,
        report_id=report_id,
        analysis_profile=profile,
        expires_at_ms=expires_at_ms,
    )


def manifest_for(
    entries: list[AnalysisAuthorization],
    *,
    batch_id: str = "batch-1",
    report_id: str = "report-1",
    source: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if source is None:
        source = {
            "registry_snapshot_id": entries[0].registry_snapshot_id if entries else REGISTRY.snapshot_id,
            "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
            "eligibility_rule_version": PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
        }
        profiles = {entry.analysis_profile for entry in entries}
        if len(profiles) == 1:
            source["profile"] = next(iter(profiles))
    return build_authorization_manifest(
        batch_id=batch_id,
        report_id=report_id,
        source=source,
        entries=entries,
    )


def reseal_manifest(manifest: dict[str, Any]) -> dict[str, Any]:
    base = {k: v for k, v in manifest.items() if k != "manifest_id"}
    from quality.authorization import MANIFEST_ID_PREFIX, _hash_canonical

    sealed = dict(manifest)
    sealed["manifest_id"] = (
        MANIFEST_ID_PREFIX + _hash_canonical(base).split(":", 1)[1][:16]
    )
    return sealed


def add_newer_resolution(
    c: sqlite3.Connection,
    seeded: SeededPaper,
    *,
    observed_at: int = 2000,
    evidence_fingerprint: str | None = None,
    eligibility: Any = None,
    registry_snapshot_id: str | None = None,
    rule_version: str | None = None,
) -> int:
    eligibility = eligibility or seeded.eligibility
    if rule_version is not None:
        fp = "sha256:" + "e" * 64
        resolution_payload = seeded.eligibility.identity
        from dataclasses import asdict
        from storage.schema import dumps_json_strict

        payload = asdict(resolution_payload)
        payload["resolution_fingerprint"] = fp
        payload["registry_snapshot_id"] = registry_snapshot_id or seeded.eligibility.registry_snapshot_id
        with write_tx(c):
            cur = c.execute(
                """INSERT INTO quality_identity_resolutions (
                       arxiv_id, version, identity_rule_version,
                       eligibility_rule_version, registry_snapshot_id,
                       evidence_fingerprint, resolution_fingerprint,
                       metadata_observation_fingerprint, identity_status,
                       identity_provenance, pre_analysis_eligible,
                       eligibility_reasons_json, conflicts_json, resolution_json,
                       observed_at, evidence_cutoff_ms
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, '[]', '[]', ?,
                             ?, NULL)""",
                (
                    seeded.arxiv_id,
                    seeded.version,
                    rule_version,
                    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
                    payload["registry_snapshot_id"],
                    evidence_fingerprint or ("sha256:" + "d" * 64),
                    fp,
                    seeded.eligibility.metadata_observation_fingerprint,
                    payload["identity_status"],
                    payload["identity_provenance"],
                    dumps_json_strict(payload),
                    observed_at,
                ),
            )
            return int(cur.lastrowid)
    if registry_snapshot_id is not None:
        other_fp = "sha256:" + "c" * 64
        identity = replace(
            eligibility.identity,
            registry_snapshot_id=registry_snapshot_id,
            resolution_fingerprint=other_fp,
        )
        eligibility = replace(
            eligibility,
            registry_snapshot_id=registry_snapshot_id,
            resolution_fingerprint=other_fp,
            identity=identity,
        )
    return record_identity_resolution(
        c,
        eligibility,
        observed_at=observed_at,
        evidence_fingerprint=evidence_fingerprint
        or ("sha256:" + "b" * 64),
    )


def test_manifest_v1_parse_rejects_tamper_duplicate_fields_and_versions(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "manifest_parse")
    try:
        seeded = seed_paper(c, "2605.10001")
        auth = authorization_for(seeded)
        manifest = manifest_for([auth])
        parsed = parse_authorization_manifest(manifest)
        assert parsed.manifest_id == manifest["manifest_id"]
        assert parsed.entries == (auth,)
        assert parse_authorization_manifest(
            json.dumps(manifest, sort_keys=True)
        ).manifest_id == manifest["manifest_id"]

        tampered = copy.deepcopy(manifest)
        tampered["entries"][0]["resolution_fingerprint"] = "sha256:" + "0" * 64
        with pytest.raises(AuthorizationManifestError) as exc_info:
            parse_authorization_manifest(tampered)
        assert exc_info.value.code == "manifest_digest_mismatch"

        forged_resealed = reseal_manifest(tampered)
        parsed_forged = parse_authorization_manifest(forged_resealed)
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, parsed_forged, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches"
        ).fetchone()[0] == 0

        version_manifest = copy.deepcopy(manifest)
        version_manifest["schema_version"] = 2
        version_manifest = reseal_manifest(version_manifest)
        with pytest.raises(AuthorizationManifestError) as exc_info:
            parse_authorization_manifest(version_manifest)
        assert exc_info.value.code == "unsupported_manifest_version"

        duplicate_json = json.dumps(manifest).replace(
            '"schema_version": 1', '"schema_version": 1, "schema_version": 1'
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            parse_authorization_manifest(duplicate_json)
        assert exc_info.value.code == "invalid_manifest"

        extra = copy.deepcopy(manifest)
        extra["entries"][0]["extra"] = 1
        extra = reseal_manifest(extra)
        with pytest.raises(AuthorizationManifestError):
            parse_authorization_manifest(extra)
    finally:
        c.close()


def test_apply_exact_replay_partial_replay_and_revoke(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "manifest_apply")
    try:
        first = seed_paper(c, "2605.10001")
        second = seed_paper(c, "2605.10002", fetch_token=2)
        auths = [
            authorization_for(first, batch_id="batch-2", report_id="report-2"),
            authorization_for(
                second,
                batch_id="batch-2",
                report_id="report-2",
                profile="other",
            ),
        ]
        first_entry = auths[0]
        manifest = manifest_for(
            [first_entry],
            batch_id="batch-2",
            report_id="report-2",
        )
        applied = apply_authorization_manifest(c, manifest, now_ms=NOW, registry=REGISTRY)
        assert applied == {"members_inserted": 1, "members_total": 1}
        replay = apply_authorization_manifest(c, manifest, now_ms=NOW + 1, registry=REGISTRY)
        assert replay == {"members_inserted": 0, "members_total": 1}

        two_manifest = manifest_for(
            auths, batch_id="batch-2", report_id="report-2"
        )
        # Original single-member batch cannot be replayed with a different member set.
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(c, two_manifest, now_ms=NOW + 2, registry=REGISTRY)
        assert exc_info.value.code == "batch_member_mismatch"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-2'"
        ).fetchone()[0] == 1

        # New batch with two members rejects a partial replay and altered replay.
        batch3_auths = [
            authorization_for(first, batch_id="batch-3", report_id="report-3"),
            authorization_for(
                second,
                batch_id="batch-3",
                report_id="report-3",
                profile="other",
            ),
        ]
        batch3_manifest = manifest_for(
            batch3_auths, batch_id="batch-3", report_id="report-3"
        )
        assert apply_authorization_manifest(c, batch3_manifest, now_ms=NOW, registry=REGISTRY) == {
            "members_inserted": 2,
            "members_total": 2,
        }
        partial = manifest_for(
            batch3_auths[:1], batch_id="batch-3", report_id="report-3"
        )
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(c, partial, now_ms=NOW + 1, registry=REGISTRY)
        assert exc_info.value.code == "batch_member_mismatch"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-3'"
        ).fetchone()[0] == 2

        assert revoke_authorization_manifest(c, batch3_manifest, now_ms=NOW + 5) == 2
        assert revoke_authorization_manifest(c, "batch-3", now_ms=NOW + 6) == 0
        assert c.execute(
            "SELECT state, revoked_at FROM quality_authorization_batches WHERE batch_id='batch-3'"
        ).fetchone()[:] == ("revoked", NOW + 5)
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(c, partial, now_ms=NOW + 7, registry=REGISTRY)
        assert exc_info.value.code in ("batch_revoked", "batch_member_mismatch")

        empty_manifest = manifest_for(
            [], batch_id="batch-empty", report_id="report-empty", source={}
        )
        assert apply_authorization_manifest(c, empty_manifest, now_ms=NOW, registry=REGISTRY) == {
            "members_inserted": 0,
            "members_total": 0,
        }
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id='batch-empty'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_apply_requires_current_eligible_and_rolls_back_on_failure(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "manifest_apply_errors")
    try:
        valid = seed_paper(c, "2605.10001")
        unendorsed = seed_paper(c, "2605.10002", fetch_token=2, eligible=False)
        assert unendorsed.eligibility.eligible is False
        forged = AnalysisAuthorization(
            batch_id="batch-rollback",
            report_id="report-rollback",
            arxiv_id=unendorsed.arxiv_id,
            version=1,
            analysis_profile=PROFILE,
            resolution_fingerprint=unendorsed.eligibility.resolution_fingerprint,
            metadata_observation_fingerprint=(
                unendorsed.eligibility.metadata_observation_fingerprint
            ),
            registry_snapshot_id=unendorsed.eligibility.registry_snapshot_id,
            identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
            eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            state="active",
            expires_at_ms=None,
        )
        good_auth = authorization_for(
            valid, batch_id="batch-rollback", report_id="report-rollback"
        )
        mixed = manifest_for(
            [good_auth, forged],
            batch_id="batch-rollback",
            report_id="report-rollback",
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, mixed, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id='batch-rollback'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-rollback'"
        ).fetchone()[0] == 0

        # Expired manifest fails closed and writes nothing.
        expired = authorization_for(
            valid,
            batch_id="batch-expired",
            report_id="report-expired",
            expires_at_ms=NOW - 1,
        )
        expired_manifest = manifest_for(
            [expired], batch_id="batch-expired", report_id="report-expired"
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, expired_manifest, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id='batch-expired'"
        ).fetchone()[0] == 0

        # Changed rule version in a resealed manifest is rejected.
        old_rule = replace(
            authorization_for(
                valid, batch_id="batch-old-rule", report_id="report-old-rule"
            ),
            identity_rule_version="v0",
        )
        old_rule_manifest = manifest_for(
            [old_rule],
            batch_id="batch-old-rule",
            report_id="report-old-rule",
            source={},
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, old_rule_manifest, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id='batch-old-rule'"
        ).fetchone()[0] == 0
    finally:
        c.close()


@pytest.mark.parametrize("change", ["comments", "journal_ref", "doi", "non_verified"])
def test_apply_and_current_check_reject_metadata_changes(
    tmp_path: Path, change: str
) -> None:
    c, _, _ = open_store(tmp_path, f"metadata_change_{change}")
    try:
        seeded = seed_paper(c, "2605.10001", comments="orig", journal_ref="NeurIPS", doi=None)
        auth = authorization_for(seeded)
        if change == "comments":
            add_metadata_observation(c, seeded, fetch_token=2, comments="changed")
            expected_reason = "metadata_fingerprint_mismatch"
        elif change == "journal_ref":
            add_metadata_observation(
                c, seeded, fetch_token=2, journal_ref="ICML", comments="orig"
            )
            expected_reason = "metadata_fingerprint_mismatch"
        elif change == "doi":
            add_metadata_observation(
                c,
                seeded,
                fetch_token=2,
                doi="10.1000/new",
                comments="orig",
                journal_ref="NeurIPS",
            )
            expected_reason = "metadata_fingerprint_mismatch"
        else:
            add_metadata_observation(
                c,
                seeded,
                fetch_token=2,
                comments="orig",
                journal_ref="NeurIPS",
                provenance="legacy_unverified",
            )
            expected_reason = "metadata_unverified_or_missing"
        assert load_current_verified_metadata(c, seeded.arxiv_id, 1) is None if change == "non_verified" else True
        ok, reason = validate_authorization_current(c, auth, now_ms=NOW, registry=REGISTRY)
        assert ok is False
        assert reason == expected_reason
        manifest = manifest_for([auth])
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, manifest, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
    finally:
        c.close()


def test_latest_resolution_registry_conflict_and_duplicate_json_rejections(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "latest_resolution")
    try:
        seeded = seed_paper(c, "2605.10001")
        auth = authorization_for(seeded)
        assert apply_authorization_manifest(
            c, manifest_for([auth]), now_ms=NOW, registry=REGISTRY) == {"members_inserted": 1, "members_total": 1}
        assert validate_authorization_current(c, auth, now_ms=NOW, registry=REGISTRY) == (True, None)

        # Newer unverified resolution supersedes the older eligible row.
        unverified = pre_analysis_eligible(seeded.metadata, REGISTRY, [])
        add_newer_resolution(
            c,
            seeded,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "1" * 64,
            eligibility=unverified,
        )
        ok, reason = validate_authorization_current(
            c, auth, now_ms=NOW, expected_resolution_id=seeded.resolution_id, registry=REGISTRY)
        assert ok is False
        assert reason == "stale_resolution"

        # Newer conflict resolution also invalidates the approval.
        seeded2 = seed_paper(c, "2605.10002", fetch_token=2)
        auth2 = authorization_for(
            seeded2, batch_id="batch-2", report_id="report-2"
        )
        assert apply_authorization_manifest(
            c,
            manifest_for(
                [auth2], batch_id="batch-2", report_id="report-2"
            ),
            now_ms=NOW, registry=REGISTRY) == {"members_inserted": 1, "members_total": 1}
        conflict_work = qi._work(
            arxiv_id=seeded2.arxiv_id,
            version=1,
            title="Different Title",
            observed_at=seeded2.observed_at,
            observation_id=5002,
            fetch_token=seeded2.fetch_token,
            revision=seeded2.revision,
        )
        conflict_elig = pre_analysis_eligible(
            seeded2.metadata, REGISTRY, [conflict_work]
        )
        add_newer_resolution(
            c,
            seeded2,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "2" * 64,
            eligibility=conflict_elig,
        )
        ok, reason = validate_authorization_current(
            c, auth2, now_ms=NOW, expected_resolution_id=seeded2.resolution_id, registry=REGISTRY)
        assert ok is False
        assert reason == "stale_resolution"

        # Newer resolution under a changed registry snapshot invalidates as well.
        seeded3 = seed_paper(c, "2605.10003", fetch_token=3)
        auth3 = authorization_for(
            seeded3, batch_id="batch-3", report_id="report-3"
        )
        assert apply_authorization_manifest(
            c,
            manifest_for(
                [auth3], batch_id="batch-3", report_id="report-3"
            ),
            now_ms=NOW, registry=REGISTRY) == {"members_inserted": 1, "members_total": 1}
        add_newer_resolution(
            c,
            seeded3,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "3" * 64,
            registry_snapshot_id="sha256:" + "9" * 64,
        )
        ok, reason = validate_authorization_current(
            c, auth3, now_ms=NOW, expected_resolution_id=seeded3.resolution_id, registry=REGISTRY)
        assert ok is False
        assert reason == "stale_resolution"

        # Direct SQL changed rule version on the latest resolution invalidates.
        seeded4 = seed_paper(c, "2605.10004", fetch_token=4)
        auth4 = authorization_for(
            seeded4, batch_id="batch-4", report_id="report-4"
        )
        assert apply_authorization_manifest(
            c,
            manifest_for(
                [auth4], batch_id="batch-4", report_id="report-4"
            ),
            now_ms=NOW, registry=REGISTRY) == {"members_inserted": 1, "members_total": 1}
        add_newer_resolution(
            c,
            seeded4,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "4" * 64,
            rule_version="v0",
        )
        ok, reason = validate_authorization_current(
            c, auth4, now_ms=NOW, expected_resolution_id=seeded4.resolution_id, registry=REGISTRY)
        assert ok is False
        assert reason == "stale_resolution"

        # Active registry snapshot mismatch is rejected at apply.
        seeded5 = seed_paper(c, "2605.10005", fetch_token=5)
        auth5 = authorization_for(seeded5)
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c,
                manifest_for([auth5], batch_id="batch-active-reg", report_id="report-active-reg"),
                now_ms=NOW,
                active_registry_snapshot_id="sha256:" + "8" * 64, registry=REGISTRY)
    finally:
        c.close()


def test_stored_resolution_duplicate_json_keys_rejected(tmp_path: Path) -> None:
    c, _, _ = open_store(tmp_path, "duplicate_resolution_json")
    try:
        seeded = seed_paper(c, "2605.10001")
        auth = authorization_for(seeded)
        original = c.execute(
            "SELECT * FROM quality_identity_resolutions WHERE resolution_id=?",
            (seeded.resolution_id,),
        ).fetchone()
        payload = json.loads(original["resolution_json"])
        fp = payload["resolution_fingerprint"]
        # Duplicate key: first value matches columns, last value disagrees.
        duplicate_json = (
            "{"
            f'"resolution_fingerprint":{json.dumps(fp)},'
            f'"resolution_fingerprint":{json.dumps("sha256:" + "0" * 64)},'
            + json.dumps(payload)[1:]
        )
        with write_tx(c):
            cur = c.execute(
                """INSERT INTO quality_identity_resolutions (
                       arxiv_id, version, identity_rule_version,
                       eligibility_rule_version, registry_snapshot_id,
                       evidence_fingerprint, resolution_fingerprint,
                       metadata_observation_fingerprint, identity_status,
                       identity_provenance, pre_analysis_eligible,
                       eligibility_reasons_json, conflicts_json, resolution_json,
                       observed_at, evidence_cutoff_ms
                   ) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, 1, '[]', '[]', ?,
                             ?, ?)""",
                (
                    seeded.arxiv_id,
                    original["identity_rule_version"],
                    original["eligibility_rule_version"],
                    original["registry_snapshot_id"],
                    "sha256:" + "a" * 64,
                    fp,
                    original["metadata_observation_fingerprint"],
                    original["identity_status"],
                    original["identity_provenance"],
                    duplicate_json,
                    original["observed_at"] + 10,
                    original["evidence_cutoff_ms"],
                ),
            )
            new_res_id = int(cur.lastrowid)
            cur2 = c.execute(
                """INSERT INTO quality_authorization_batches (
                       batch_id, report_id, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       state, created_at, updated_at, revoked_at
                   ) VALUES ('batch-dup', 'report-dup', ?, ?, ?, 'active',
                             1000, 1000, NULL)""",
                (
                    original["registry_snapshot_id"],
                    original["identity_rule_version"],
                    original["eligibility_rule_version"],
                ),
            )
            assert cur2.rowcount == 1
            c.execute(
                """INSERT INTO quality_authorization_members (
                       batch_id, arxiv_id, version, analysis_profile, report_id,
                       resolution_id, resolution_fingerprint,
                       metadata_observation_fingerprint, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       pre_analysis_eligible, state, expires_at_ms,
                       created_at, updated_at, revoked_at
                   ) VALUES ('batch-dup', ?, 1, ?, 'report-dup', ?, ?, ?, ?, ?, ?,
                             1, 'active', NULL, 1000, 1000, NULL)""",
                (
                    seeded.arxiv_id,
                    PROFILE,
                    new_res_id,
                    fp,
                    original["metadata_observation_fingerprint"],
                    original["registry_snapshot_id"],
                    original["identity_rule_version"],
                    original["eligibility_rule_version"],
                ),
            )
        ok, reason = validate_authorization_current(
            c,
            replace(auth, batch_id="batch-dup", report_id="report-dup"),
            now_ms=NOW,
            expected_resolution_id=new_res_id, registry=REGISTRY)
        assert ok is False
        assert reason == "invalid_resolution_payload"
    finally:
        c.close()


def test_manifest_path_and_source_mismatch_validation(tmp_path: Path) -> None:
    c, _, _ = open_store(tmp_path, "manifest_path")
    try:
        seeded = seed_paper(c, "2605.10001")
        auth = authorization_for(seeded)
        manifest = manifest_for(
            [auth],
            source={
                "profile": "current",
                "registry_snapshot_id": REGISTRY.snapshot_id,
                "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
                "eligibility_rule_version": PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            },
        )
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(manifest), encoding="utf-8")
        parsed = parse_authorization_manifest(path)
        assert parsed.batch_id == "batch-1"
        assert apply_authorization_manifest(c, path, now_ms=NOW, registry=REGISTRY) == {
            "members_inserted": 1,
            "members_total": 1,
        }
        bad_source = copy.deepcopy(manifest)
        bad_source["source"]["registry_snapshot_id"] = "sha256:" + "7" * 64
        bad_source = reseal_manifest(bad_source)
        with pytest.raises(AuthorizationManifestError) as exc_info:
            parse_authorization_manifest(bad_source)
        assert exc_info.value.code == "manifest_source_mismatch"
        with pytest.raises(AuthorizationManifestError):
            parse_authorization_manifest(b"not json")
        with pytest.raises(AuthorizationManifestError):
            parse_authorization_manifest("x" * 1024)
    finally:
        c.close()

def test_forged_cross_paper_resolution_and_arbitrary_fingerprint_fail_evidence(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "forged_cross_paper")
    try:
        eligible = seed_paper(c, "2605.10001", fetch_token=1)
        other = seed_paper(
            c,
            "2605.10002",
            fetch_token=2,
            author="Other Author",
            author_id="A9999",
            eligible=False,
        )
        assert eligible.eligibility.eligible is True
        assert other.eligibility.eligible is False
        forged_identity = replace(
            eligible.eligibility.identity,
            arxiv_id=other.arxiv_id,
            version=other.version,
        )
        forged = replace(
            eligible.eligibility,
            metadata_observation_fingerprint=(
                other.eligibility.metadata_observation_fingerprint
            ),
            identity=forged_identity,
        )
        record_identity_resolution(
            c,
            forged,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "5" * 64,
        )
        base_auth = authorization_for(eligible)
        forged_auth = replace(
            base_auth,
            batch_id="batch-forged-cross",
            report_id="report-forged-cross",
            arxiv_id=other.arxiv_id,
            version=other.version,
            metadata_observation_fingerprint=(
                other.eligibility.metadata_observation_fingerprint
            ),
        )
        manifest = manifest_for(
            [forged_auth],
            batch_id="batch-forged-cross",
            report_id="report-forged-cross",
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, manifest, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-forged-cross'"
        ).fetchone()[0] == 0

        # Arbitrary matching resolution fingerprint still fails pure evidence derivation.
        arbitrary_fp = "sha256:" + "7" * 64
        forged_identity2 = replace(
            forged_identity, resolution_fingerprint=arbitrary_fp
        )
        forged2 = replace(
            forged,
            resolution_fingerprint=arbitrary_fp,
            identity=forged_identity2,
        )
        record_identity_resolution(
            c,
            forged2,
            observed_at=2001,
            evidence_fingerprint="sha256:" + "6" * 64,
        )
        forged_auth2 = replace(
            forged_auth,
            batch_id="batch-arbitrary",
            report_id="report-arbitrary",
            resolution_fingerprint=arbitrary_fp,
        )
        manifest2 = manifest_for(
            [forged_auth2],
            batch_id="batch-arbitrary",
            report_id="report-arbitrary",
        )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, manifest2, now_ms=NOW, registry=REGISTRY)
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-arbitrary'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_missing_and_superseded_observation_evidence_fails_closed(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "missing_evidence")
    try:
        missing = seed_paper(c, "2605.10001", fetch_token=1)
        auth_missing = authorization_for(
            missing, batch_id="batch-missing", report_id="report-missing"
        )
        with write_tx(c):
            c.execute(
                "DELETE FROM quality_identity_observations WHERE arxiv_id=?",
                (missing.arxiv_id,),
            )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(
                c,
                manifest_for(
                    [auth_missing],
                    batch_id="batch-missing",
                    report_id="report-missing",
                ),
                now_ms=NOW,
                registry=REGISTRY,
            )
        assert exc_info.value.code == "authorization_not_current"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-missing'"
        ).fetchone()[0] == 0

        superseded = seed_paper(c, "2605.10002", fetch_token=2)
        auth_superseded = authorization_for(
            superseded, batch_id="batch-superseded", report_id="report-superseded"
        )
        payload = {
            "payload_version": 1,
            "provider": "openalex",
            "metadata_observation_fingerprint": (
                superseded.eligibility.metadata_observation_fingerprint
            ),
            "metadata_observation_id": superseded.metadata.observation_id,
            "metadata_doi": superseded.metadata.doi,
            "requested_arxiv_id": superseded.arxiv_id,
            "requested_version": superseded.version,
            "requested_doi": canonical_arxiv_doi(superseded.arxiv_id),
            "outcome_status": "not_found",
            "outcome_reason": "not_found",
            "observations": [],
        }
        from storage.schema import dumps_json_strict

        with write_tx(c):
            c.execute(
                """INSERT INTO quality_identity_observations (
                       arxiv_id, version, provider, fetch_token, observed_at,
                       source, source_version, identity_provenance,
                       normalized_payload_json
                   ) VALUES (?, 1, 'openalex', 99, 2000, 'openalex',
                             'openalex_work_v1', 'verified_exact', ?)""",
                (superseded.arxiv_id, dumps_json_strict(payload)),
            )
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(
                c,
                manifest_for(
                    [auth_superseded],
                    batch_id="batch-superseded",
                    report_id="report-superseded",
                ),
                now_ms=NOW,
                registry=REGISTRY,
            )
        assert exc_info.value.code == "authorization_not_current"
    finally:
        c.close()


def test_genuine_worker_produced_resolution_passes_evidence_verification(
    tmp_path: Path,
) -> None:
    import test_identity_worker as wb
    from quality.authorization import load_current_verified_metadata

    c, _, _ = wb._new_store(tmp_path, "genuine_worker")
    try:
        result = wb._run_worker(
            c, wb._QueueTransport(wb._ok_response(wb.ARXIV_ID))
        )
        assert result.outcomes[0].outcome == "found"
        resolution = c.execute(
            """SELECT * FROM quality_identity_resolutions
               WHERE arxiv_id=? AND version=? ORDER BY resolution_id DESC LIMIT 1""",
            (wb.ARXIV_ID, 1),
        ).fetchone()
        metadata = load_current_verified_metadata(c, wb.ARXIV_ID, 1)
        assert metadata is not None
        auth = AnalysisAuthorization(
            batch_id="batch-worker",
            report_id="report-worker",
            arxiv_id=wb.ARXIV_ID,
            version=1,
            analysis_profile=PROFILE,
            resolution_fingerprint=resolution["resolution_fingerprint"],
            metadata_observation_fingerprint=resolution[
                "metadata_observation_fingerprint"
            ],
            registry_snapshot_id=resolution["registry_snapshot_id"],
            identity_rule_version=resolution["identity_rule_version"],
            eligibility_rule_version=resolution["eligibility_rule_version"],
            state="active",
            expires_at_ms=None,
        )
        ok, reason = validate_authorization_current(
            c, auth, now_ms=NOW, registry=REGISTRY
        )
        assert (ok, reason) == (True, None)
        assert apply_authorization_manifest(
            c,
            manifest_for(
                [auth], batch_id="batch-worker", report_id="report-worker"
            ),
            now_ms=NOW,
            registry=REGISTRY,
        ) == {"members_inserted": 1, "members_total": 1}
    finally:
        c.close()

def test_parsed_manifest_objects_and_mapping_size_revalidated_before_mutation(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "manifest_object_validation")
    try:
        seeded = seed_paper(c, "2605.10001")
        auth = authorization_for(
            seeded, batch_id="batch-obj", report_id="report-obj"
        )
        valid = manifest_for(
            [auth], batch_id="batch-obj", report_id="report-obj"
        )
        parsed = parse_authorization_manifest(valid)
        round_trip = parse_authorization_manifest(parsed)
        assert round_trip == parsed
        assert apply_authorization_manifest(
            c, round_trip, now_ms=NOW, registry=REGISTRY
        ) == {"members_inserted": 1, "members_total": 1}

        # Altered parsed object retaining the old digest is rejected by apply.
        altered_schema = replace(parsed, schema_version=99)
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, altered_schema, now_ms=NOW + 1, registry=REGISTRY
            )
        altered_profile = replace(
            parsed,
            entries=(replace(parsed.entries[0], analysis_profile="other"),),
        )
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, altered_profile, now_ms=NOW + 1, registry=REGISTRY
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-obj'"
        ).fetchone()[0] == 1

        # Mutated source mapping also fails digest/source validation.
        mutated_source = parse_authorization_manifest(valid)
        mutated_source.source["profile"] = "other"
        with pytest.raises(AuthorizationManifestError):
            parse_authorization_manifest(mutated_source)
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, mutated_source, now_ms=NOW + 2, registry=REGISTRY
            )

        # Failed revocation of an altered parsed object leaves batch/member active.
        with pytest.raises(AuthorizationManifestError):
            revoke_authorization_manifest(c, altered_schema, now_ms=NOW + 3)
        assert c.execute(
            "SELECT state FROM quality_authorization_batches WHERE batch_id='batch-obj'"
        ).fetchone()[0] == "active"
        assert c.execute(
            "SELECT state FROM quality_authorization_members WHERE batch_id='batch-obj'"
        ).fetchone()[0] == "active"

        # Unchanged round-trip revocation still works.
        assert revoke_authorization_manifest(c, parsed, now_ms=NOW + 4) == 1

        # Mapping inputs are also bounded by the manifest byte ceiling.
        valid2 = manifest_for(
            [authorization_for(
                seeded, batch_id="batch-big", report_id="report-big"
            ),],
            batch_id="batch-big",
            report_id="report-big",
        )
        huge = copy.deepcopy(valid2)
        huge["source"] = {"blob": "x" * (1024 * 1024 + 10)}
        huge = reseal_manifest(huge)
        with pytest.raises(AuthorizationManifestError) as exc_info:
            parse_authorization_manifest(huge)
        assert exc_info.value.code == "manifest_too_large"
    finally:
        c.close()

def test_persisted_envelope_contradictions_rejected_and_journal_alias_positive(
    tmp_path: Path,
) -> None:
    from quality.identity_worker_payload import (
        IdentityWorkerError,
        _deserialize_work_observations,
    )

    base_payload = {
        "payload_version": 1,
        "provider": "openalex",
        "requested_arxiv_id": "2605.20001",
        "requested_version": 1,
        "requested_doi": canonical_arxiv_doi("2605.20001"),
        "metadata_doi": "10.1234/journal",
        "outcome_status": "found",
        "outcome_reason": "linked_journal_doi_alias",
        "observations": [
            {
                "provider": "openalex",
                "work_id": "W20001",
                "arxiv_id": "2605.20001",
                "version": 1,
                "title": DEFAULT_TITLE,
                "authors": [
                    {
                        "name": DEFAULT_AUTHOR,
                        "author_id": DEFAULT_AUTHOR_ID,
                        "collective": False,
                        "institutions": [
                            {"openalex_id": "I1003", "name": "Princeton University"}
                        ],
                        "raw_affiliations": ["Princeton University"],
                    }
                ],
                "linked_dois": ["10.1234/journal"],
                "doi": None,
                "authors_truncated": False,
            }
        ],
    }
    kwargs = dict(
        row_id=1,
        row_observed_at=1000,
        row_fetch_token=1,
        row_source_version="openalex_work_v1",
        row_provenance="verified_exact",
        expected_arxiv_id="2605.20001",
        expected_version=1,
    )
    alias_works = _deserialize_work_observations(base_payload, **kwargs)
    assert len(alias_works) == 1
    assert alias_works[0].linked_dois == ("10.1234/journal",)
    negative = copy.deepcopy(base_payload)
    negative["outcome_status"] = "not_found"
    negative["outcome_reason"] = "no_matching_work"
    negative["observations"] = []
    assert _deserialize_work_observations(negative, **kwargs) == ()
    for mutate in (
        lambda p: p.update({"requested_doi": canonical_arxiv_doi("2605.99999")}),
        lambda p: p.update(
            {"outcome_status": "not_found", "outcome_reason": "no_matching_work"}
        ),
        lambda p: p.update(
            {
                "requested_doi": canonical_arxiv_doi("2605.99999"),
                "outcome_status": "not_found",
                "outcome_reason": "no_matching_work",
            }
        ),
        lambda p: p.update({"outcome_status": "unknown_outcome"}),
        lambda p: p.update({"requested_version": True}),
        lambda p: p["observations"][0].update({"version": True}),
    ):
        bad = copy.deepcopy(base_payload)
        mutate(bad)
        with pytest.raises(IdentityWorkerError):
            _deserialize_work_observations(bad, **kwargs)

    c, _, _ = open_store(tmp_path, "envelope_contradictions")
    try:
        # Wrong request DOI alone, not_found with Work alone, and both together.
        bad_cases = [
            ({"requested_doi": canonical_arxiv_doi("2605.99999")}),
            ({"outcome_status": "not_found", "outcome_reason": "no_matching_work"}),
            (
                {
                    "requested_doi": canonical_arxiv_doi("2605.99999"),
                    "outcome_status": "not_found",
                    "outcome_reason": "no_matching_work",
                }
            ),
        ]
        for idx, overrides in enumerate(bad_cases, start=1):
            seeded = seed_paper(
                c,
                f"2605.3100{idx}",
                fetch_token=idx,
                payload_overrides=overrides,
            )
            auth = authorization_for(
                seeded,
                batch_id=f"batch-badenv-{idx}",
                report_id=f"report-badenv-{idx}",
            )
            with pytest.raises(AuthorizationManifestError) as exc_info:
                apply_authorization_manifest(
                    c,
                    manifest_for(
                        [auth],
                        batch_id=f"batch-badenv-{idx}",
                        report_id=f"report-badenv-{idx}",
                    ),
                    now_ms=NOW,
                    registry=REGISTRY,
                )
            assert exc_info.value.code == "authorization_not_current"
            assert c.execute(
                "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id=?",
                (f"batch-badenv-{idx}",),
            ).fetchone()[0] == 0

        # Mixed valid + contradictory apply rolls back atomically.
        valid = seed_paper(c, "2605.31010", fetch_token=10)
        forged = seed_paper(
            c,
            "2605.31011",
            fetch_token=11,
            payload_overrides={
                "requested_doi": canonical_arxiv_doi("2605.99999")
            },
        )
        mixed_manifest = manifest_for(
            [
                authorization_for(
                    valid, batch_id="batch-badenv-mix", report_id="report-badenv-mix"
                ),
                authorization_for(
                    forged, batch_id="batch-badenv-mix", report_id="report-badenv-mix"
                ),
            ],
            batch_id="batch-badenv-mix",
            report_id="report-badenv-mix",
        )
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, mixed_manifest, now_ms=NOW, registry=REGISTRY
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id='batch-badenv-mix'"
        ).fetchone()[0] == 0

        # Genuine journal-alias evidence remains valid with canonical request DOI.
        journal = seed_paper(
            c,
            "2605.31012",
            fetch_token=12,
            doi="10.1234/journal",
            linked_dois=("10.1234/journal",),
        )
        assert journal.eligibility.eligible is True
        journal_auth = authorization_for(
            journal, batch_id="batch-journal", report_id="report-journal"
        )
        assert apply_authorization_manifest(
            c,
            manifest_for(
                [journal_auth], batch_id="batch-journal", report_id="report-journal"
            ),
            now_ms=NOW,
            registry=REGISTRY,
        ) == {"members_inserted": 1, "members_total": 1}
    finally:
        c.close()


def test_manifest_expiry_field_presence_round_trips_all_formats_and_revokes(
    tmp_path: Path,
) -> None:
    c, _, _ = open_store(tmp_path, "expiry_presence")
    try:
        seeds = [
            seed_paper(c, f"2605.3200{idx}", fetch_token=idx)
            for idx in (1, 2, 3)
        ]

        def make_manifest(tag: str) -> dict[str, Any]:
            auths = [
                authorization_for(
                    seeds[0],
                    batch_id=f"batch-exp-{tag}",
                    report_id=f"report-exp-{tag}",
                    expires_at_ms=None,
                ),
                authorization_for(
                    seeds[1],
                    batch_id=f"batch-exp-{tag}",
                    report_id=f"report-exp-{tag}",
                    expires_at_ms=None,
                ),
                authorization_for(
                    seeds[2],
                    batch_id=f"batch-exp-{tag}",
                    report_id=f"report-exp-{tag}",
                    expires_at_ms=NOW + 600_000,
                ),
            ]
            manifest = manifest_for(
                auths,
                batch_id=f"batch-exp-{tag}",
                report_id=f"report-exp-{tag}",
            )
            del manifest["entries"][0]["expires_at_ms"]
            return reseal_manifest(manifest)

        for fmt in ("mapping", "bytes", "json_string", "path", "parsed"):
            manifest = make_manifest(fmt)
            if fmt == "mapping":
                target: Any = manifest
            elif fmt == "bytes":
                target = json.dumps(manifest).encode("utf-8")
            elif fmt == "json_string":
                target = json.dumps(manifest)
            elif fmt == "path":
                target = tmp_path / f"{fmt}.json"
                target.write_text(json.dumps(manifest), encoding="utf-8")
            else:
                target = parse_authorization_manifest(manifest)
            parsed = parse_authorization_manifest(target)
            assert parsed.entry_expiry_present == (False, True, True)
            assert parsed.entries[0].expires_at_ms is None
            assert parsed.entries[1].expires_at_ms is None
            assert parsed.entries[2].expires_at_ms == NOW + 600_000
            assert parse_authorization_manifest(parsed) == parsed
            assert apply_authorization_manifest(
                c, target, now_ms=NOW, registry=REGISTRY
            ) == {"members_inserted": 3, "members_total": 3}
            if fmt == "mapping":
                # Apply mapping, revoke the original JSON string representation.
                revoked = revoke_authorization_manifest(
                    c, json.dumps(manifest), now_ms=NOW + 1
                )
            elif fmt == "json_string":
                revoked = revoke_authorization_manifest(
                    c, manifest, now_ms=NOW + 1
                )
            elif fmt == "parsed":
                revoked = revoke_authorization_manifest(
                    c, parsed, now_ms=NOW + 1
                )
            else:
                revoked = revoke_authorization_manifest(
                    c, target, now_ms=NOW + 1
                )
            assert revoked == 3
            assert c.execute(
                "SELECT state FROM quality_authorization_batches WHERE batch_id=?",
                (f"batch-exp-{fmt}",),
            ).fetchone()[0] == "revoked"
            assert c.execute(
                "SELECT COUNT(*) FROM quality_authorization_members "
                "WHERE batch_id=? AND state='active'",
                (f"batch-exp-{fmt}",),
            ).fetchone()[0] == 0

        # Omitted expiry presence cannot hide a non-null value on a parsed object.
        parsed_mixed = parse_authorization_manifest(make_manifest("badobj"))
        bad_obj = replace(
            parsed_mixed,
            entries=(
                replace(parsed_mixed.entries[0], expires_at_ms=123),
                *parsed_mixed.entries[1:],
            ),
        )
        with pytest.raises(AuthorizationManifestError):
            parse_authorization_manifest(bad_obj)

        # Revocation leaves no subsequent enforced claim.
        from consumer.queue import claim_jobs

        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, created_at
                   ) VALUES (?, 1, ?, 'PENDING', 10)""",
                (seeds[0].arxiv_id, PROFILE),
            )
        assert claim_jobs(
            c,
            current_profile=PROFILE,
            worker_id="w",
            run_id="r",
            run_max_job_id=100,
            lease_seconds=30,
            now_ms=NOW + 2,
            limit=5,
            authorization_enforcement=True,
            registry=REGISTRY,
        ) == []
    finally:
        c.close()

CONTRADICTORY_ENVELOPE_OVERRIDES = [
    {"requested_doi": canonical_arxiv_doi("2605.99999")},
    {"outcome_status": "not_found", "outcome_reason": "no_matching_work"},
    {
        "requested_doi": canonical_arxiv_doi("2605.99999"),
        "outcome_status": "not_found",
        "outcome_reason": "no_matching_work",
    },
    {
        "outcome_status": "mismatched",
        "outcome_reason": "requested_doi_not_linked",
    },
    {
        "outcome_status": "partial",
        "outcome_reason": "incomplete_results",
    },
    {"outcome_status": "found", "outcome_reason": "not_found"},
    {"outcome_status": "unknown_outcome"},
    {"requested_version": True},
]


@pytest.mark.parametrize("overrides", CONTRADICTORY_ENVELOPE_OVERRIDES)
def test_parameterized_contradictory_envelopes_fail_apply_atomically(
    tmp_path: Path, overrides: dict[str, Any]
) -> None:
    c, _, _ = open_store(tmp_path, "param_envelope_apply")
    try:
        valid = seed_paper(c, "2605.34001", fetch_token=1)
        forged = seed_paper(
            c,
            "2605.34002",
            fetch_token=2,
            payload_overrides=overrides,
        )
        mixed = manifest_for(
            [
                authorization_for(
                    valid,
                    batch_id="batch-param-env",
                    report_id="report-param-env",
                ),
                authorization_for(
                    forged,
                    batch_id="batch-param-env",
                    report_id="report-param-env",
                ),
            ],
            batch_id="batch-param-env",
            report_id="report-param-env",
        )
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, mixed, now_ms=NOW, registry=REGISTRY
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches "
            "WHERE batch_id='batch-param-env'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members "
            "WHERE batch_id='batch-param-env'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_adapter_produced_outcomes_round_trip_through_worker_serialization(
    tmp_path: Path,
) -> None:
    import test_identity_worker as wb
    from quality.identity_worker_payload import (
        IdentityWorkerError,
        _deserialize_work_observations,
        _serialize_work_observation,
    )
    from quality.openalex import (
        classify_openalex_response,
        parse_openalex_works_payload,
    )
    from acquisition.transport import HttpResponse

    arxiv_id = "2605.35001"
    adoi = canonical_arxiv_doi(arxiv_id)
    work_ok = wb._work_payload(arxiv_id)
    work_journal = wb._work_payload(
        arxiv_id,
        doi="https://doi.org/10.1234/journal",
        ids_doi="https://doi.org/10.1234/journal",
    )
    work_truncated = wb._work_payload(arxiv_id, authors_count=2)
    work_partial_missing = wb._work_payload(arxiv_id, title="")
    work_unmatched = wb._work_payload(
        arxiv_id,
        doi="https://doi.org/10.5000/unmatched",
        ids_doi="https://doi.org/10.5000/unmatched",
    )
    work_other_arxiv = wb._work_payload(
        arxiv_id,
        doi="https://doi.org/10.48550/arxiv.2605.99999",
        ids_doi="https://doi.org/10.48550/arxiv.2605.99999",
    )

    adapter_outcomes = [
        parse_openalex_works_payload(
            wb._envelope(work_ok), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_journal),
            arxiv_id,
            1,
            metadata_doi="10.1234/journal",
        ),
        parse_openalex_works_payload(wb._envelope(), arxiv_id, 1),
        classify_openalex_response(HttpResponse(status=404, body=b""), arxiv_id, 1),
        parse_openalex_works_payload(
            wb._envelope(work_ok, count=2), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_truncated), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_partial_missing), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_unmatched), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_other_arxiv),
            arxiv_id,
            1,
            metadata_doi="10.1234/journal",
        ),
        parse_openalex_works_payload(
            wb._envelope(work_ok, wb._work_payload(arxiv_id, work_id="W10002")),
            arxiv_id,
            1,
        ),
    ]
    assert adapter_outcomes[0].status == "found" and adapter_outcomes[0].reason is None
    assert adapter_outcomes[1].reason == "linked_journal_doi_alias"
    assert adapter_outcomes[2].status == "not_found"
    assert adapter_outcomes[3].status == "not_found"
    assert adapter_outcomes[4].reason == "incomplete_results"
    assert adapter_outcomes[5].status == "partial"
    assert adapter_outcomes[6].status == "partial"
    assert adapter_outcomes[7].status == "mismatched"
    assert adapter_outcomes[8].status == "mismatched"
    assert adapter_outcomes[9].status == "multiple"
    for idx, outcome in enumerate(adapter_outcomes):
        payload = {
            "payload_version": 1,
            "provider": "openalex",
            "metadata_observation_fingerprint": "sha256:" + "a" * 64,
            "metadata_observation_id": 1,
            "metadata_doi": (
                "10.1234/journal" if idx in (1, 8) else None
            ),
            "requested_arxiv_id": arxiv_id,
            "requested_version": 1,
            "requested_doi": outcome.requested_doi,
            "outcome_status": outcome.status,
            "outcome_reason": outcome.reason,
            "observations": [
                _serialize_work_observation(
                    obs,
                    expected_arxiv_id=arxiv_id,
                    expected_version=1,
                )
                for obs in outcome.observations
            ],
        }
        replay = _deserialize_work_observations(
            payload,
            row_id=10 + idx,
            row_observed_at=1000,
            row_fetch_token=10 + idx,
            row_source_version="openalex_work_v1",
            row_provenance="verified_exact",
            expected_arxiv_id=arxiv_id,
            expected_version=1,
        )
        assert len(replay) == len(outcome.observations)
        if replay:
            assert replay[0].linked_dois == outcome.observations[0].linked_dois
            assert replay[0].authors_truncated == outcome.observations[0].authors_truncated
    # A legitimate partial reason with an observation is preserved; incompatible reasons reject.
    partial_payload = {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_doi": None,
        "requested_arxiv_id": arxiv_id,
        "requested_version": 1,
        "requested_doi": adoi,
        "outcome_status": "found",
        "outcome_reason": None,
        "observations": [
            _serialize_work_observation(
                adapter_outcomes[5].observations[0],
                expected_arxiv_id=arxiv_id,
                expected_version=1,
            )
        ],
    }
    with pytest.raises(IdentityWorkerError):
        _deserialize_work_observations(
            partial_payload,
            row_id=99,
            row_observed_at=1000,
            row_fetch_token=99,
            row_source_version="openalex_work_v1",
            row_provenance="verified_exact",
            expected_arxiv_id=arxiv_id,
            expected_version=1,
        )
