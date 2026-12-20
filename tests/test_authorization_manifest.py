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
        linked_dois=(canonical_arxiv_doi(arxiv_id),),
        observed_at=observed_at,
        observation_id=1000 + observation_id,
        fetch_token=fetch_token,
        revision=revision,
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
            apply_authorization_manifest(c, parsed_forged, now_ms=NOW)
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
        applied = apply_authorization_manifest(c, manifest, now_ms=NOW)
        assert applied == {"members_inserted": 1, "members_total": 1}
        replay = apply_authorization_manifest(c, manifest, now_ms=NOW + 1)
        assert replay == {"members_inserted": 0, "members_total": 1}

        two_manifest = manifest_for(
            auths, batch_id="batch-2", report_id="report-2"
        )
        # Original single-member batch cannot be replayed with a different member set.
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(c, two_manifest, now_ms=NOW + 2)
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
        assert apply_authorization_manifest(c, batch3_manifest, now_ms=NOW) == {
            "members_inserted": 2,
            "members_total": 2,
        }
        partial = manifest_for(
            batch3_auths[:1], batch_id="batch-3", report_id="report-3"
        )
        with pytest.raises(IdentityStorageError) as exc_info:
            apply_authorization_manifest(c, partial, now_ms=NOW + 1)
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
            apply_authorization_manifest(c, partial, now_ms=NOW + 7)
        assert exc_info.value.code in ("batch_revoked", "batch_member_mismatch")

        empty_manifest = manifest_for(
            [], batch_id="batch-empty", report_id="report-empty", source={}
        )
        assert apply_authorization_manifest(c, empty_manifest, now_ms=NOW) == {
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
            apply_authorization_manifest(c, mixed, now_ms=NOW)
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
            apply_authorization_manifest(c, expired_manifest, now_ms=NOW)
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
            apply_authorization_manifest(c, old_rule_manifest, now_ms=NOW)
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
        ok, reason = validate_authorization_current(c, auth, now_ms=NOW)
        assert ok is False
        assert reason == expected_reason
        manifest = manifest_for([auth])
        with pytest.raises(AuthorizationManifestError) as exc_info:
            apply_authorization_manifest(c, manifest, now_ms=NOW)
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
            c, manifest_for([auth]), now_ms=NOW
        ) == {"members_inserted": 1, "members_total": 1}
        assert validate_authorization_current(c, auth, now_ms=NOW) == (True, None)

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
            c, auth, now_ms=NOW, expected_resolution_id=seeded.resolution_id
        )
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
            now_ms=NOW,
        ) == {"members_inserted": 1, "members_total": 1}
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
            c, auth2, now_ms=NOW, expected_resolution_id=seeded2.resolution_id
        )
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
            now_ms=NOW,
        ) == {"members_inserted": 1, "members_total": 1}
        add_newer_resolution(
            c,
            seeded3,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "3" * 64,
            registry_snapshot_id="sha256:" + "9" * 64,
        )
        ok, reason = validate_authorization_current(
            c, auth3, now_ms=NOW, expected_resolution_id=seeded3.resolution_id
        )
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
            now_ms=NOW,
        ) == {"members_inserted": 1, "members_total": 1}
        add_newer_resolution(
            c,
            seeded4,
            observed_at=2000,
            evidence_fingerprint="sha256:" + "4" * 64,
            rule_version="v0",
        )
        ok, reason = validate_authorization_current(
            c, auth4, now_ms=NOW, expected_resolution_id=seeded4.resolution_id
        )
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
                active_registry_snapshot_id="sha256:" + "8" * 64,
            )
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
            expected_resolution_id=new_res_id,
        )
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
        assert apply_authorization_manifest(c, path, now_ms=NOW) == {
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
