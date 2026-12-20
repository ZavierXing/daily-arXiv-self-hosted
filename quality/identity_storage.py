"""Transactional storage contracts for identity evidence and analysis approvals."""

from __future__ import annotations

import re
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from typing import Any, Callable, Iterator, Mapping, Sequence

from storage.schema import dumps_json_strict, parse_json_strict

from quality.identity import (
    pre_analysis_eligibility_invariants,
    pre_analysis_endorsement_problems,
)
from quality.identity_models import (
    AUTHORIZATION_STATE_ACTIVE,
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    IDENTITY_RESOLUTION_RULE_VERSION,
    IDENTITY_STATUS_CONFLICT,
    IDENTITY_STATUS_UNVERIFIED,
    IDENTITY_STATUS_VERIFIED,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    AnalysisAuthorization,
    IdentityResolution,
    PreAnalysisEligibility,
    canonical_arxiv_identity,
    IdentityContractError,
)
from quality.models import MAX_OPERATIONAL_RETRY_AFTER_MS

IDENTITY_PROVIDERS = frozenset({"openalex", "semantic_scholar"})
_IDENTITY_PROVENANCE_VALUES = frozenset({"legacy_unverified", "verified_exact"})
_IDENTITY_STATUSES = frozenset(
    {IDENTITY_STATUS_VERIFIED, IDENTITY_STATUS_UNVERIFIED, IDENTITY_STATUS_CONFLICT}
)
_BATCH_STATES = frozenset({"active", "revoked"})
_FINGERPRINT_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")
_SQLITE_MIN = -(1 << 63)
_SQLITE_MAX = (1 << 63) - 1


class IdentityStorageError(ValueError):
    """Rejected identity evidence or authorization persistence operation."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


@contextmanager
def _atomic_write(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if not isinstance(conn, sqlite3.Connection):
        raise IdentityStorageError("invalid_connection", "conn must be sqlite3.Connection")
    if conn.in_transaction:
        conn.execute("SAVEPOINT identity_storage")
        try:
            yield conn
            conn.execute("RELEASE SAVEPOINT identity_storage")
        except BaseException:
            conn.execute("ROLLBACK TO SAVEPOINT identity_storage")
            conn.execute("RELEASE SAVEPOINT identity_storage")
            raise
        return
    from storage.db import write_tx

    with write_tx(conn):
        yield conn


def _require_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise IdentityStorageError("invalid_input", f"{field} must be a non-empty string")
    return value


def _require_fingerprint(value: Any, field: str) -> str:
    _require_text(value, field)
    if not _FINGERPRINT_RE.match(value):
        raise IdentityStorageError(
            "invalid_fingerprint", f"{field} must be a sha256 fingerprint"
        )
    return value


def _require_int(
    value: Any,
    field: str,
    *,
    minimum: int | None = None,
    maximum: int | None = _SQLITE_MAX,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise IdentityStorageError("invalid_input", f"{field} must be an integer")
    if value < _SQLITE_MIN or (maximum is not None and value > maximum):
        raise IdentityStorageError("invalid_input", f"{field} is out of range")
    if minimum is not None and value < minimum:
        raise IdentityStorageError("invalid_input", f"{field} must be >= {minimum}")
    return int(value)


def _require_optional_int(
    value: Any, field: str, *, minimum: int | None = None
) -> int | None:
    if value is None:
        return None
    return _require_int(value, field, minimum=minimum)


def _normalize_identity_provenance(value: Any) -> str:
    if value == IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return IDENTITY_PROVENANCE_VERIFIED_EXACT
    return "legacy_unverified"


def _strict_payload_json(payload: Any) -> str:
    if isinstance(payload, str):
        if not payload.strip():
            raise IdentityStorageError("invalid_payload", "payload must not be empty")
        try:
            parsed = parse_json_strict(payload)
            serialized = dumps_json_strict(parsed)
        except (TypeError, ValueError) as exc:
            raise IdentityStorageError(
                "invalid_payload", "payload must be strict JSON"
            ) from exc
        return serialized
    if not isinstance(payload, (Mapping, list, tuple)):
        raise IdentityStorageError(
            "invalid_payload", "payload must be a JSON object, array, or JSON string"
        )
    try:
        serialized = dumps_json_strict(payload)
        parse_json_strict(serialized)
    except (TypeError, ValueError) as exc:
        raise IdentityStorageError(
            "invalid_payload", "payload must be strict JSON"
        ) from exc
    return serialized


def _canonical_identity(arxiv_id: Any, version: Any) -> tuple[str, int]:
    try:
        return canonical_arxiv_identity(arxiv_id, version)
    except IdentityContractError as exc:
        raise IdentityStorageError("invalid_identity", str(exc)) from exc


def get_latest_identity_resolution_id(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> int | None:
    """Return the newest resolution row id across all registries for a paper version."""
    base, canonical_version = _canonical_identity(arxiv_id, version)
    row = conn.execute(
        """SELECT resolution_id FROM quality_identity_resolutions
           WHERE arxiv_id=? AND version=?
           ORDER BY resolution_id DESC LIMIT 1""",
        (base, canonical_version),
    ).fetchone()
    return int(row["resolution_id"]) if row is not None else None


def touch_identity_provider_request_time(
    conn: sqlite3.Connection,
    provider: str,
    fetch_token: int,
    now_ms: int,
) -> bool:
    """Advance persisted provider last_attempt_at for an allowed redirect hop."""
    provider = _require_identity_provider(provider)
    token = _require_int(fetch_token, "fetch_token", minimum=1)
    now = _require_int(now_ms, "now_ms")
    with _atomic_write(conn) as c:
        row = c.execute(
            "SELECT * FROM quality_identity_provider_state WHERE provider=?",
            (provider,),
        ).fetchone()
        if row is None or int(row["revision"]) != token:
            return False
        previous = row["last_attempt_at"]
        if previous is not None and int(previous) > now:
            return True
        c.execute(
            """UPDATE quality_identity_provider_state
               SET last_attempt_at=?
               WHERE provider=? AND revision=?""",
            (now, provider, token),
        )
        return True


def record_identity_observation(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    provider: str,
    fetch_token: int,
    observed_at: int,
    source: str,
    source_version: str,
    identity_provenance: str,
    normalized_payload: Any,
) -> int:
    """Persist one immutable normalized identity provider observation."""
    base, canonical_version = _canonical_identity(arxiv_id, version)
    if provider not in IDENTITY_PROVIDERS:
        raise IdentityStorageError("invalid_provider", f"unsupported provider {provider!r}")
    token = _require_int(fetch_token, "fetch_token", minimum=1)
    observed = _require_int(observed_at, "observed_at")
    source_text = _require_text(source, "source")
    source_version_text = _require_text(source_version, "source_version")
    if identity_provenance not in _IDENTITY_PROVENANCE_VALUES:
        raise IdentityStorageError(
            "invalid_provenance",
            f"identity_provenance must be one of {sorted(_IDENTITY_PROVENANCE_VALUES)}",
        )
    payload_json = _strict_payload_json(normalized_payload)
    with _atomic_write(conn) as c:
        existing = c.execute(
            """SELECT * FROM quality_identity_observations
               WHERE arxiv_id=? AND version=? AND provider=? AND fetch_token=?""",
            (base, canonical_version, provider, token),
        ).fetchone()
        if existing is not None:
            matches = (
                existing["observed_at"] == observed
                and existing["source"] == source_text
                and existing["source_version"] == source_version_text
                and existing["identity_provenance"] == identity_provenance
                and existing["normalized_payload_json"] == payload_json
            )
            if not matches:
                raise IdentityStorageError(
                    "conflicting_observation",
                    "identity observation key already exists with different content",
                )
            return int(existing["observation_id"])
        cur = c.execute(
            """INSERT INTO quality_identity_observations (
                   arxiv_id, version, provider, fetch_token, observed_at,
                   source, source_version, identity_provenance,
                   normalized_payload_json
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                base,
                canonical_version,
                provider,
                token,
                observed,
                source_text,
                source_version_text,
                identity_provenance,
                payload_json,
            ),
        )
        observation_id = int(cur.lastrowid)
        from quality.publication_state import record_evidence_dirty

        record_evidence_dirty(
            c,
            source="identity",
            arxiv_id=base,
            version=canonical_version,
            now_ms=observed,
        )
        return observation_id


def record_identity_resolution(
    conn: sqlite3.Connection,
    eligibility: PreAnalysisEligibility,
    *,
    observed_at: int,
    evidence_fingerprint: str | None = None,
) -> int:
    """Persist one deterministic derived pre-analysis identity resolution."""
    if not isinstance(eligibility, PreAnalysisEligibility) or not isinstance(
        eligibility.identity, IdentityResolution
    ):
        raise IdentityStorageError(
            "invalid_resolution", "eligibility must be a PreAnalysisEligibility"
        )
    resolution = eligibility.identity
    if not isinstance(eligibility.eligible, bool):
        raise IdentityStorageError("invalid_resolution", "eligible must be boolean")
    if isinstance(eligibility.reasons, (str, bytes, bytearray)) or not isinstance(
        eligibility.reasons, (tuple, list)
    ) or any(not isinstance(item, str) for item in eligibility.reasons):
        raise IdentityStorageError(
            "invalid_resolution", "eligibility reasons must be a tuple of strings"
        )
    try:
        endorsement_problems = pre_analysis_endorsement_problems(eligibility)
        if endorsement_problems:
            raise IdentityStorageError(
                "invalid_endorsement",
                "resolution contains invalid or unqualified endorsement claims",
            )
        expected_eligible, expected_reasons = pre_analysis_eligibility_invariants(
            eligibility
        )
    except IdentityContractError as exc:
        raise IdentityStorageError("invalid_resolution", str(exc)) from exc
    if (
        eligibility.eligible != expected_eligible
        or tuple(sorted(eligibility.reasons)) != expected_reasons
    ):
        raise IdentityStorageError(
            "inconsistent_eligibility",
            "eligibility flag or reasons disagree with the resolution invariants",
        )
    base, canonical_version = _canonical_identity(
        resolution.arxiv_id, resolution.version
    )
    if base != resolution.arxiv_id or canonical_version != resolution.version:
        raise IdentityStorageError(
            "invalid_resolution", "resolution identity must use canonical base/version"
        )
    if resolution.registry_snapshot_id != eligibility.registry_snapshot_id:
        raise IdentityStorageError(
            "invalid_resolution", "resolution and eligibility registry snapshots disagree"
        )
    registry_snapshot_id = _require_fingerprint(
        resolution.registry_snapshot_id, "registry_snapshot_id"
    )
    resolution_fingerprint = _require_fingerprint(
        resolution.resolution_fingerprint, "resolution_fingerprint"
    )
    if eligibility.resolution_fingerprint != resolution_fingerprint:
        raise IdentityStorageError(
            "invalid_resolution", "resolution fingerprints disagree"
        )
    metadata_fingerprint = _require_fingerprint(
        eligibility.metadata_observation_fingerprint,
        "metadata_observation_fingerprint",
    )
    evidence_fp = (
        resolution_fingerprint
        if evidence_fingerprint is None
        else _require_fingerprint(evidence_fingerprint, "evidence_fingerprint")
    )
    if resolution.identity_status not in _IDENTITY_STATUSES:
        raise IdentityStorageError(
            "invalid_resolution", f"unsupported identity status {resolution.identity_status!r}"
        )
    identity_provenance = _normalize_identity_provenance(
        resolution.identity_provenance
    )
    eligible_flag = 1 if eligibility.eligible else 0
    reasons = list(eligibility.reasons)
    conflicts = [str(item) for item in resolution.conflicts]
    try:
        resolution_payload = asdict(resolution)
        resolution_payload["identity_provenance"] = identity_provenance
        resolution_json = dumps_json_strict(resolution_payload)
        eligibility_reasons_json = dumps_json_strict(reasons)
        conflicts_json = dumps_json_strict(conflicts)
    except (TypeError, ValueError) as exc:
        raise IdentityStorageError(
            "invalid_resolution", "resolution payload must be strict JSON"
        ) from exc
    observed = _require_int(observed_at, "observed_at")
    cutoff = _require_optional_int(
        resolution.evidence_cutoff_ms, "evidence_cutoff_ms"
    )
    with _atomic_write(conn) as c:
        existing = c.execute(
            """SELECT * FROM quality_identity_resolutions
               WHERE arxiv_id=? AND version=? AND identity_rule_version=?
                 AND eligibility_rule_version=? AND registry_snapshot_id=?
                 AND evidence_fingerprint=?""",
            (
                base,
                canonical_version,
                IDENTITY_RESOLUTION_RULE_VERSION,
                PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
                registry_snapshot_id,
                evidence_fp,
            ),
        ).fetchone()
        if existing is not None:
            matches = (
                existing["resolution_fingerprint"] == resolution_fingerprint
                and existing["metadata_observation_fingerprint"] == metadata_fingerprint
                and existing["identity_status"] == resolution.identity_status
                and existing["identity_provenance"] == identity_provenance
                and int(existing["pre_analysis_eligible"]) == eligible_flag
                and existing["eligibility_reasons_json"] == eligibility_reasons_json
                and existing["conflicts_json"] == conflicts_json
                and existing["resolution_json"] == resolution_json
                and existing["observed_at"] == observed
                and existing["evidence_cutoff_ms"] == cutoff
            )
            if not matches:
                raise IdentityStorageError(
                    "conflicting_resolution",
                    "identity resolution key already exists with different content",
                )
            return int(existing["resolution_id"])
        cur = c.execute(
            """INSERT INTO quality_identity_resolutions (
                   arxiv_id, version, identity_rule_version,
                   eligibility_rule_version, registry_snapshot_id,
                   evidence_fingerprint, resolution_fingerprint,
                   metadata_observation_fingerprint, identity_status,
                   identity_provenance, pre_analysis_eligible,
                   eligibility_reasons_json, conflicts_json, resolution_json,
                   observed_at, evidence_cutoff_ms
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                base,
                canonical_version,
                IDENTITY_RESOLUTION_RULE_VERSION,
                PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
                registry_snapshot_id,
                evidence_fp,
                resolution_fingerprint,
                metadata_fingerprint,
                resolution.identity_status,
                identity_provenance,
                eligible_flag,
                eligibility_reasons_json,
                conflicts_json,
                resolution_json,
                observed,
                cutoff,
            ),
        )
        resolution_id = int(cur.lastrowid)
        from quality.publication_state import record_evidence_dirty

        record_evidence_dirty(
            c,
            source="identity",
            arxiv_id=base,
            version=canonical_version,
            now_ms=observed,
        )
        return resolution_id


def _validate_authorization(authorization: Any) -> tuple[str, int]:
    if not isinstance(authorization, AnalysisAuthorization):
        raise IdentityStorageError(
            "invalid_authorization", "authorization must be AnalysisAuthorization"
        )
    for field in (
        "batch_id",
        "report_id",
        "analysis_profile",
        "identity_rule_version",
        "eligibility_rule_version",
        "state",
    ):
        _require_text(getattr(authorization, field), field)
    base, version = _canonical_identity(
        authorization.arxiv_id, authorization.version
    )
    if base != authorization.arxiv_id or version != authorization.version:
        raise IdentityStorageError(
            "invalid_authorization", "authorization must use canonical base/version"
        )
    _require_fingerprint(
        authorization.resolution_fingerprint, "resolution_fingerprint"
    )
    _require_fingerprint(
        authorization.metadata_observation_fingerprint,
        "metadata_observation_fingerprint",
    )
    _require_fingerprint(
        authorization.registry_snapshot_id, "registry_snapshot_id"
    )
    if authorization.expires_at_ms is not None:
        _require_int(authorization.expires_at_ms, "expires_at_ms", minimum=0)
    if authorization.state not in _BATCH_STATES:
        raise IdentityStorageError(
            "invalid_authorization", "authorization state must be active or revoked"
        )
    if authorization.state != AUTHORIZATION_STATE_ACTIVE:
        raise IdentityStorageError(
            "invalid_authorization", "only active authorizations may be stored"
        )
    return base, version


def persist_authorization_batch(
    conn: sqlite3.Connection,
    *,
    batch_id: str,
    report_id: str,
    registry_snapshot_id: str,
    identity_rule_version: str,
    eligibility_rule_version: str,
    authorizations: Sequence[AnalysisAuthorization],
    now_ms: int,
) -> dict[str, int]:
    """Atomically persist an eligibility-bound authorization batch and members."""
    batch_id = _require_text(batch_id, "batch_id")
    report_id = _require_text(report_id, "report_id")
    registry_snapshot_id = _require_fingerprint(
        registry_snapshot_id, "registry_snapshot_id"
    )
    identity_rule_version = _require_text(
        identity_rule_version, "identity_rule_version"
    )
    eligibility_rule_version = _require_text(
        eligibility_rule_version, "eligibility_rule_version"
    )
    now = _require_int(now_ms, "now_ms")
    if isinstance(authorizations, (str, bytes, bytearray)) or not isinstance(
        authorizations, Sequence
    ):
        raise IdentityStorageError(
            "invalid_authorization", "authorizations must be a sequence"
        )
    prepared: list[tuple[AnalysisAuthorization, str, int, int]] = []
    seen_keys: set[tuple[str, int, str]] = set()
    for authorization in authorizations:
        base, version = _validate_authorization(authorization)
        if authorization.batch_id != batch_id:
            raise IdentityStorageError(
                "invalid_authorization", "authorization batch_id does not match batch"
            )
        if authorization.report_id != report_id:
            raise IdentityStorageError(
                "invalid_authorization", "authorization report_id does not match batch"
            )
        if authorization.registry_snapshot_id != registry_snapshot_id:
            raise IdentityStorageError(
                "invalid_authorization", "authorization registry snapshot differs"
            )
        if authorization.identity_rule_version != identity_rule_version:
            raise IdentityStorageError(
                "invalid_authorization", "authorization identity rule version differs"
            )
        if authorization.eligibility_rule_version != eligibility_rule_version:
            raise IdentityStorageError(
                "invalid_authorization", "authorization eligibility rule version differs"
            )
        key = (base, version, authorization.analysis_profile)
        if key in seen_keys:
            raise IdentityStorageError(
                "invalid_authorization", "duplicate authorization member in batch"
            )
        seen_keys.add(key)
        prepared.append((authorization, base, version, 0))

    with _atomic_write(conn) as c:
        batch_row = c.execute(
            "SELECT * FROM quality_authorization_batches WHERE batch_id=?",
            (batch_id,),
        ).fetchone()
        if batch_row is not None:
            if (
                batch_row["report_id"] != report_id
                or batch_row["registry_snapshot_id"] != registry_snapshot_id
                or batch_row["identity_rule_version"] != identity_rule_version
                or batch_row["eligibility_rule_version"] != eligibility_rule_version
            ):
                raise IdentityStorageError(
                    "batch_conflict", "existing batch metadata does not match"
                )
            if batch_row["state"] != "active":
                raise IdentityStorageError(
                    "batch_revoked", "batch is not active"
                )
            existing_members = {
                (str(row["arxiv_id"]), int(row["version"]), str(row["analysis_profile"]))
                for row in c.execute(
                    """SELECT arxiv_id, version, analysis_profile
                       FROM quality_authorization_members WHERE batch_id=?""",
                    (batch_id,),
                ).fetchall()
            }
            if existing_members != seen_keys:
                raise IdentityStorageError(
                    "batch_member_mismatch",
                    "authorization batch replay must contain the exact existing member set",
                )
        resolved_members: list[tuple[AnalysisAuthorization, str, int, int]] = []
        for authorization, base, version, _ in prepared:
            latest = c.execute(
                """SELECT resolution_id, identity_rule_version,
                          eligibility_rule_version, registry_snapshot_id,
                          resolution_fingerprint,
                          metadata_observation_fingerprint,
                          pre_analysis_eligible
                   FROM quality_identity_resolutions
                   WHERE arxiv_id=? AND version=?
                   ORDER BY resolution_id DESC LIMIT 1""",
                (base, version),
            ).fetchone()
            if (
                latest is None
                or latest["identity_rule_version"] != identity_rule_version
                or latest["eligibility_rule_version"] != eligibility_rule_version
                or latest["registry_snapshot_id"] != registry_snapshot_id
                or latest["resolution_fingerprint"]
                != authorization.resolution_fingerprint
                or latest["metadata_observation_fingerprint"]
                != authorization.metadata_observation_fingerprint
                or int(latest["pre_analysis_eligible"]) != 1
            ):
                raise IdentityStorageError(
                    "ineligible_resolution",
                    "authorization requires the latest stored resolution to be eligible and matching",
                )
            resolution_id = int(latest["resolution_id"])
            member_row = c.execute(
                """SELECT * FROM quality_authorization_members
                   WHERE batch_id=? AND arxiv_id=? AND version=?
                     AND analysis_profile=?""",
                (batch_id, base, version, authorization.analysis_profile),
            ).fetchone()
            if member_row is not None:
                matches = (
                    member_row["report_id"] == report_id
                    and member_row["resolution_fingerprint"]
                    == authorization.resolution_fingerprint
                    and member_row["metadata_observation_fingerprint"]
                    == authorization.metadata_observation_fingerprint
                    and member_row["registry_snapshot_id"] == registry_snapshot_id
                    and member_row["identity_rule_version"] == identity_rule_version
                    and member_row["eligibility_rule_version"]
                    == eligibility_rule_version
                    and member_row["state"] == "active"
                    and member_row["expires_at_ms"] == authorization.expires_at_ms
                )
                if not matches:
                    raise IdentityStorageError(
                        "member_conflict",
                        "authorization member already exists with different content",
                    )
                if int(member_row["resolution_id"]) != resolution_id:
                    c.execute(
                        """UPDATE quality_authorization_members
                           SET resolution_id=?, updated_at=?
                           WHERE batch_id=? AND arxiv_id=? AND version=?
                             AND analysis_profile=?""",
                        (
                            resolution_id,
                            now,
                            batch_id,
                            base,
                            version,
                            authorization.analysis_profile,
                        ),
                    )
            resolved_members.append((authorization, base, version, resolution_id))
        if batch_row is None:
            c.execute(
                """INSERT INTO quality_authorization_batches (
                       batch_id, report_id, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       state, created_at, updated_at, revoked_at
                   ) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, NULL)""",
                (
                    batch_id,
                    report_id,
                    registry_snapshot_id,
                    identity_rule_version,
                    eligibility_rule_version,
                    now,
                    now,
                ),
            )
        inserted = 0
        for authorization, base, version, resolution_id in resolved_members:
            existing = c.execute(
                """SELECT 1 FROM quality_authorization_members
                   WHERE batch_id=? AND arxiv_id=? AND version=?
                     AND analysis_profile=?""",
                (batch_id, base, version, authorization.analysis_profile),
            ).fetchone()
            if existing is not None:
                continue
            c.execute(
                """INSERT INTO quality_authorization_members (
                       batch_id, arxiv_id, version, analysis_profile, report_id,
                       resolution_id, resolution_fingerprint,
                       metadata_observation_fingerprint, registry_snapshot_id,
                       identity_rule_version, eligibility_rule_version,
                       pre_analysis_eligible, state, expires_at_ms,
                       created_at, updated_at, revoked_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 'active',
                             ?, ?, ?, NULL)""",
                (
                    batch_id,
                    base,
                    version,
                    authorization.analysis_profile,
                    report_id,
                    resolution_id,
                    authorization.resolution_fingerprint,
                    authorization.metadata_observation_fingerprint,
                    registry_snapshot_id,
                    identity_rule_version,
                    eligibility_rule_version,
                    authorization.expires_at_ms,
                    now,
                    now,
                ),
            )
            inserted += 1
        return {"members_inserted": inserted, "members_total": len(resolved_members)}


def revoke_authorization_batch(
    conn: sqlite3.Connection, batch_id: str, *, now_ms: int
) -> int:
    """Transactionally revoke an authorization batch and all of its members."""
    batch_id = _require_text(batch_id, "batch_id")
    now = _require_int(now_ms, "now_ms")
    with _atomic_write(conn) as c:
        batch = c.execute(
            "SELECT state, revoked_at FROM quality_authorization_batches WHERE batch_id=?",
            (batch_id,),
        ).fetchone()
        if batch is None:
            raise IdentityStorageError("missing_batch", "authorization batch not found")
        if batch["state"] == "revoked":
            return 0
        c.execute(
            """UPDATE quality_authorization_batches
               SET state='revoked', revoked_at=?, updated_at=?
               WHERE batch_id=?""",
            (now, now, batch_id),
        )
        cur = c.execute(
            """UPDATE quality_authorization_members
               SET state='revoked', revoked_at=?, updated_at=?
               WHERE batch_id=? AND state='active'""",
            (now, now, batch_id),
        )
        return int(cur.rowcount if cur.rowcount is not None else 0)


@dataclass(frozen=True)
class IdentityProviderState:
    provider: str
    health: str
    paused_until: int | None
    retry_at: int | None
    last_attempt_at: int | None
    last_success_at: int | None
    last_outcome: str | None
    last_error_class: str | None
    last_failure_token: int | None
    consecutive_failures: int
    revision: int
    updated_at: int
    failure_token_cutoff: int | None


@dataclass(frozen=True)
class IdentityProviderAdmission:
    fetch_token: int | None
    wait_until_ms: int | None = None
    created_state: bool = False
    previous_last_attempt_at: int | None = None
    previous_revision: int | None = None
    previous_updated_at: int | None = None
    admitted_at_ms: int | None = None


@dataclass(frozen=True)
class IdentityProviderCommitResult:
    accepted: bool
    outcome: str
    fetch_token: int
    duplicate: bool = False
    stale: bool = False
    conflict: bool = False
    pause_until: int | None = None
    retry_at: int | None = None
    revision: int | None = None
    wait_until_ms: int | None = None
    error_class: str | None = None


@dataclass(frozen=True)
class IdentityCandidateAttempt:
    provider: str
    arxiv_id: str
    version: int
    metadata_observation_fingerprint: str
    attempts: int
    last_fetch_token: int | None
    last_outcome: str | None
    last_error_class: str | None
    last_attempt_at: int | None
    retry_at: int | None
    terminal: bool
    updated_at: int


_SAFE_ERROR_CLASS_RE = re.compile(r"\A[a-z][a-z0-9_]{0,63}\Z")


def _require_identity_provider(provider: Any) -> str:
    if provider not in IDENTITY_PROVIDERS:
        raise IdentityStorageError("invalid_provider", f"unsupported provider {provider!r}")
    return str(provider)


def _safe_provider_error_class(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip().lower()
    if _SAFE_ERROR_CLASS_RE.fullmatch(text):
        return text
    normalized = re.sub(r"[^a-z0-9_]+", "_", text).strip("_")[:63]
    return normalized if normalized and _SAFE_ERROR_CLASS_RE.fullmatch(normalized) else "provider_error"


def _provider_row_to_state(row: sqlite3.Row) -> IdentityProviderState:
    return IdentityProviderState(
        provider=str(row["provider"]),
        health=str(row["health"]),
        paused_until=row["paused_until"],
        retry_at=row["retry_at"],
        last_attempt_at=row["last_attempt_at"],
        last_success_at=row["last_success_at"],
        last_outcome=row["last_outcome"],
        last_error_class=row["last_error_class"],
        last_failure_token=row["last_failure_token"],
        consecutive_failures=int(row["consecutive_failures"]),
        revision=int(row["revision"]),
        updated_at=int(row["updated_at"]),
        failure_token_cutoff=row["failure_token_cutoff"],
    )


def _ensure_identity_provider_row(
    conn: sqlite3.Connection, provider: str, now_ms: int
) -> sqlite3.Row:
    conn.execute(
        """INSERT OR IGNORE INTO quality_identity_provider_state (
               provider, health, paused_until, retry_at, last_attempt_at,
               last_success_at, last_outcome, last_error_class,
               last_failure_token, consecutive_failures, revision,
               updated_at, failure_token_cutoff
           ) VALUES (?, 'ok', NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, ?, NULL)""",
        (provider, int(now_ms)),
    )
    row = conn.execute(
        "SELECT * FROM quality_identity_provider_state WHERE provider=?",
        (provider,),
    ).fetchone()
    assert row is not None
    return row


def get_identity_provider_state(
    conn: sqlite3.Connection, provider: str
) -> IdentityProviderState | None:
    provider = _require_identity_provider(provider)
    row = conn.execute(
        "SELECT * FROM quality_identity_provider_state WHERE provider=?",
        (provider,),
    ).fetchone()
    return _provider_row_to_state(row) if row is not None else None


def _provider_wait_until_from_row(
    row: sqlite3.Row, now_ms: int, min_interval_ms: int
) -> int | None:
    candidates = [
        int(value)
        for value in (row["paused_until"], row["retry_at"])
        if value is not None and int(value) > now_ms
    ]
    if row["last_attempt_at"] is not None and min_interval_ms > 0:
        spacing_until = int(row["last_attempt_at"]) + int(min_interval_ms)
        if spacing_until > now_ms:
            candidates.append(spacing_until)
    return max(candidates) if candidates else None


def identity_provider_wait_until(
    conn: sqlite3.Connection,
    provider: str,
    now_ms: int,
    *,
    min_interval_ms: int = 0,
) -> int | None:
    provider = _require_identity_provider(provider)
    now = _require_int(now_ms, "now_ms")
    interval = _require_int(min_interval_ms, "min_interval_ms", minimum=0)
    row = conn.execute(
        "SELECT * FROM quality_identity_provider_state WHERE provider=?",
        (provider,),
    ).fetchone()
    if row is None:
        return None
    return _provider_wait_until_from_row(row, now, interval)


def admit_identity_provider_request(
    conn: sqlite3.Connection,
    *,
    provider: str,
    now_ms: int,
    min_interval_ms: int = 0,
    clock: Callable[[], int] | None = None,
) -> IdentityProviderAdmission:
    provider = _require_identity_provider(provider)
    now = _require_int(now_ms, "now_ms")
    interval = _require_int(min_interval_ms, "min_interval_ms", minimum=0)
    if clock is not None and not callable(clock):
        raise IdentityStorageError("invalid_input", "clock must be callable or None")
    with _atomic_write(conn) as c:
        if clock is not None:
            now = _require_int(clock(), "now_ms")
        existed = c.execute(
            "SELECT 1 FROM quality_identity_provider_state WHERE provider=?",
            (provider,),
        ).fetchone() is not None
        row = _ensure_identity_provider_row(c, provider, now)
        wait_until = _provider_wait_until_from_row(row, now, interval)
        if wait_until is not None:
            return IdentityProviderAdmission(
                fetch_token=None,
                wait_until_ms=wait_until,
                admitted_at_ms=now,
            )
        previous_last_attempt_at = row["last_attempt_at"]
        previous_revision = int(row["revision"])
        previous_updated_at = int(row["updated_at"])
        from quality.storage_core import allocate_fetch_token

        token = allocate_fetch_token(c, now)
        c.execute(
            """UPDATE quality_identity_provider_state
               SET last_attempt_at=?, revision=?, updated_at=?
               WHERE provider=?""",
            (now, int(token), now, provider),
        )
        return IdentityProviderAdmission(
            fetch_token=int(token),
            wait_until_ms=None,
            created_state=not existed,
            previous_last_attempt_at=previous_last_attempt_at,
            previous_revision=previous_revision,
            previous_updated_at=previous_updated_at,
            admitted_at_ms=now,
        )


def rollback_identity_provider_admission(
    conn: sqlite3.Connection,
    *,
    provider: str,
    admission: IdentityProviderAdmission,
) -> bool:
    """Undo an admission when no provider request was sent."""
    provider = _require_identity_provider(provider)
    token = admission.fetch_token
    if isinstance(token, bool) or not isinstance(token, int) or token < 1:
        return False
    with _atomic_write(conn) as c:
        state_row = c.execute(
            "SELECT * FROM quality_identity_provider_state WHERE provider=?",
            (provider,),
        ).fetchone()
        if state_row is None or int(state_row["revision"]) != token:
            return False
        attempt = c.execute(
            """SELECT 1 FROM quality_identity_provider_attempts
               WHERE provider=? AND fetch_token=?""",
            (provider, token),
        ).fetchone()
        if attempt is not None:
            return False
        if admission.created_state:
            c.execute(
                """DELETE FROM quality_identity_provider_state
                   WHERE provider=? AND revision=?""",
                (provider, token),
            )
        else:
            c.execute(
                """UPDATE quality_identity_provider_state
                   SET last_attempt_at=?, revision=?, updated_at=?
                   WHERE provider=? AND revision=?""",
                (
                    admission.previous_last_attempt_at,
                    admission.previous_revision or 0,
                    admission.previous_updated_at or int(state_row["updated_at"]),
                    provider,
                    token,
                ),
            )
        return True


def commit_identity_provider_result(
    conn: sqlite3.Connection,
    *,
    provider: str,
    fetch_token: int,
    outcome: str,
    received_at_ms: int,
    success: bool,
    retry_after_ms: int | None = None,
    error_class: str | None = None,
    base_backoff_ms: int = 60_000,
    max_backoff_ms: int = 900_000,
    rate_limit_backoff_ms: int = 60_000,
) -> IdentityProviderCommitResult:
    """Persist an admitted provider result with revision/fetch-token fencing."""
    provider = _require_identity_provider(provider)
    token = _require_int(fetch_token, "fetch_token", minimum=1)
    outcome_text = _require_text(outcome, "outcome")
    received = _require_int(received_at_ms, "received_at_ms")
    if not isinstance(success, bool):
        raise IdentityStorageError("invalid_input", "success must be boolean")
    base = _require_int(base_backoff_ms, "base_backoff_ms", minimum=0)
    maximum = _require_int(max_backoff_ms, "max_backoff_ms", minimum=base)
    rate_limit = _require_int(
        rate_limit_backoff_ms, "rate_limit_backoff_ms", minimum=0
    )
    explicit_wait = None
    if retry_after_ms is not None:
        candidate_wait = _require_int(retry_after_ms, "retry_after_ms", minimum=0)
        if 0 < candidate_wait <= 365 * 24 * 60 * 60 * 1000:
            explicit_wait = min(candidate_wait, MAX_OPERATIONAL_RETRY_AFTER_MS)
    safe_error = None if success else _safe_provider_error_class(
        error_class if error_class is not None else outcome_text
    )
    with _atomic_write(conn) as c:
        state_row = c.execute(
            "SELECT * FROM quality_identity_provider_state WHERE provider=?",
            (provider,),
        ).fetchone()
        if state_row is None:
            raise IdentityStorageError(
                "provider_not_admitted", "provider state row is required before commit"
            )
        existing = c.execute(
            """SELECT * FROM quality_identity_provider_attempts
               WHERE provider=? AND fetch_token=?""",
            (provider, token),
        ).fetchone()
        if existing is not None:
            same = (
                existing["outcome"] == outcome_text
                and existing["error_class"] == (None if success else safe_error)
            )
            if same:
                wait_values = [
                    int(v)
                    for v in (existing["pause_until"], existing["retry_at"])
                    if v is not None
                ]
                return IdentityProviderCommitResult(
                    accepted=False,
                    outcome=outcome_text,
                    fetch_token=token,
                    duplicate=True,
                    pause_until=existing["pause_until"],
                    retry_at=existing["retry_at"],
                    revision=int(existing["revision"]),
                    wait_until_ms=max(wait_values) if wait_values else None,
                    error_class=existing["error_class"],
                )
            return IdentityProviderCommitResult(
                accepted=False,
                outcome=outcome_text,
                fetch_token=token,
                conflict=True,
                stale=True,
                pause_until=existing["pause_until"],
                retry_at=existing["retry_at"],
                revision=int(existing["revision"]),
                error_class=existing["error_class"],
            )
        current_revision = int(state_row["revision"])
        if current_revision > token:
            return IdentityProviderCommitResult(
                accepted=False,
                outcome=outcome_text,
                fetch_token=token,
                stale=True,
                pause_until=state_row["paused_until"],
                retry_at=state_row["retry_at"],
                revision=current_revision,
                error_class=state_row["last_error_class"],
            )
        cutoff = state_row["failure_token_cutoff"]
        if cutoff is not None and token <= int(cutoff):
            return IdentityProviderCommitResult(
                accepted=False,
                outcome=outcome_text,
                fetch_token=token,
                stale=True,
                pause_until=state_row["paused_until"],
                retry_at=state_row["retry_at"],
                revision=current_revision,
                error_class=state_row["last_error_class"],
            )
        last_attempt = state_row["last_attempt_at"]
        if last_attempt is None:
            last_attempt = received
        if success:
            c.execute(
                """UPDATE quality_identity_provider_state
                   SET health='ok', paused_until=NULL, retry_at=NULL,
                       last_attempt_at=?, last_success_at=?, last_outcome=?,
                       last_error_class=NULL, consecutive_failures=0,
                       revision=?, updated_at=?
                   WHERE provider=?""",
                (
                    int(last_attempt),
                    received,
                    outcome_text,
                    token,
                    received,
                    provider,
                ),
            )
            c.execute(
                """INSERT INTO quality_identity_provider_attempts (
                       provider, fetch_token, outcome, error_class, received_at,
                       pause_until, retry_at, revision
                   ) VALUES (?, ?, ?, NULL, ?, NULL, NULL, ?)""",
                (provider, token, outcome_text, received, token),
            )
            return IdentityProviderCommitResult(
                accepted=True,
                outcome=outcome_text,
                fetch_token=token,
                revision=token,
            )
        failures = int(state_row["consecutive_failures"]) + 1
        if explicit_wait is not None:
            delay = explicit_wait
        elif outcome_text == "rate_limited":
            delay = rate_limit
        else:
            exponent = min(failures - 1, 30)
            delay = min(maximum, base * (2**exponent))
        if outcome_text in ("rate_limited", "authorization_failure"):
            health = "paused"
            pause_until = received + delay
            retry_at = pause_until
        else:
            health = "degraded"
            pause_until = None
            retry_at = received + delay
        wait_values = [
            int(v) for v in (pause_until, retry_at) if v is not None
        ]
        wait_until = max(wait_values) if wait_values else None
        c.execute(
            """UPDATE quality_identity_provider_state
               SET health=?, paused_until=?, retry_at=?, last_attempt_at=?,
                   last_outcome=?, last_error_class=?, last_failure_token=?,
                   consecutive_failures=?, revision=?, updated_at=?,
                   failure_token_cutoff=?
               WHERE provider=?""",
            (
                health,
                pause_until,
                retry_at,
                int(last_attempt),
                outcome_text,
                safe_error,
                token,
                failures,
                token,
                received,
                token,
                provider,
            ),
        )
        c.execute(
            """INSERT INTO quality_identity_provider_attempts (
                   provider, fetch_token, outcome, error_class, received_at,
                   pause_until, retry_at, revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                provider,
                token,
                outcome_text,
                safe_error,
                received,
                pause_until,
                retry_at,
                token,
            ),
        )
        return IdentityProviderCommitResult(
            accepted=True,
            outcome=outcome_text,
            fetch_token=token,
            pause_until=pause_until,
            retry_at=retry_at,
            revision=token,
            wait_until_ms=wait_until,
            error_class=safe_error,
        )


def _candidate_row_to_attempt(row: sqlite3.Row) -> IdentityCandidateAttempt:
    return IdentityCandidateAttempt(
        provider=str(row["provider"]),
        arxiv_id=str(row["arxiv_id"]),
        version=int(row["version"]),
        metadata_observation_fingerprint=str(row["metadata_observation_fingerprint"]),
        attempts=int(row["attempts"]),
        last_fetch_token=row["last_fetch_token"],
        last_outcome=row["last_outcome"],
        last_error_class=row["last_error_class"],
        last_attempt_at=row["last_attempt_at"],
        retry_at=row["retry_at"],
        terminal=bool(row["terminal"]),
        updated_at=int(row["updated_at"]),
    )


def get_identity_candidate_attempt(
    conn: sqlite3.Connection,
    provider: str,
    arxiv_id: str,
    version: int,
    metadata_observation_fingerprint: str,
) -> IdentityCandidateAttempt | None:
    provider = _require_identity_provider(provider)
    base, canonical_version = _canonical_identity(arxiv_id, version)
    fingerprint = _require_fingerprint(
        metadata_observation_fingerprint, "metadata_observation_fingerprint"
    )
    row = conn.execute(
        """SELECT * FROM quality_identity_candidate_attempts
           WHERE provider=? AND arxiv_id=? AND version=?
             AND metadata_observation_fingerprint=?""",
        (provider, base, canonical_version, fingerprint),
    ).fetchone()
    return _candidate_row_to_attempt(row) if row is not None else None


def record_identity_candidate_failure(
    conn: sqlite3.Connection,
    provider: str,
    arxiv_id: str,
    version: int,
    metadata_observation_fingerprint: str,
    *,
    fetch_token: int | None,
    outcome: str,
    error_class: str | None,
    now_ms: int,
    terminal: bool,
    retry_at: int | None,
) -> IdentityCandidateAttempt:
    """Increment one candidate's attempt ledger in a single transaction."""
    provider = _require_identity_provider(provider)
    base, canonical_version = _canonical_identity(arxiv_id, version)
    fingerprint = _require_fingerprint(
        metadata_observation_fingerprint, "metadata_observation_fingerprint"
    )
    if fetch_token is None:
        token = None
    else:
        token = _require_int(fetch_token, "fetch_token", minimum=1)
    outcome_text = _require_text(outcome, "outcome")
    safe_error = (
        None if error_class is None else _safe_provider_error_class(error_class)
    )
    now = _require_int(now_ms, "now_ms")
    retry = _require_optional_int(retry_at, "retry_at")
    if not isinstance(terminal, bool):
        raise IdentityStorageError("invalid_input", "terminal must be boolean")
    with _atomic_write(conn) as c:
        row = c.execute(
            """SELECT * FROM quality_identity_candidate_attempts
               WHERE provider=? AND arxiv_id=? AND version=?
                 AND metadata_observation_fingerprint=?""",
            (provider, base, canonical_version, fingerprint),
        ).fetchone()
        if row is not None:
            same_payload = (
                row["last_outcome"] == outcome_text
                and row["last_error_class"] == safe_error
            )
            if row["last_fetch_token"] == token and same_payload:
                return _candidate_row_to_attempt(row)
            if row["last_fetch_token"] == token:
                raise IdentityStorageError(
                    "conflicting_candidate_attempt",
                    "candidate attempt token replay disagrees with stored outcome",
                )
            if (
                token is not None
                and row["last_fetch_token"] is not None
                and token < int(row["last_fetch_token"])
            ):
                return _candidate_row_to_attempt(row)
            attempts = int(row["attempts"]) + 1
            terminal_value = 1 if (bool(row["terminal"]) or terminal) else 0
            c.execute(
                """UPDATE quality_identity_candidate_attempts
                   SET attempts=?, last_fetch_token=?, last_outcome=?,
                       last_error_class=?, last_attempt_at=?, retry_at=?,
                       terminal=?, updated_at=?
                   WHERE provider=? AND arxiv_id=? AND version=?
                     AND metadata_observation_fingerprint=?""",
                (
                    attempts,
                    token,
                    outcome_text,
                    safe_error,
                    now,
                    retry,
                    terminal_value,
                    now,
                    provider,
                    base,
                    canonical_version,
                    fingerprint,
                ),
            )
        else:
            attempts = 1
            terminal_value = 1 if terminal else 0
            c.execute(
                """INSERT INTO quality_identity_candidate_attempts (
                       provider, arxiv_id, version,
                       metadata_observation_fingerprint, attempts,
                       last_fetch_token, last_outcome, last_error_class,
                       last_attempt_at, retry_at, terminal, updated_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    provider,
                    base,
                    canonical_version,
                    fingerprint,
                    attempts,
                    token,
                    outcome_text,
                    safe_error,
                    now,
                    retry,
                    terminal_value,
                    now,
                ),
            )
        stored = c.execute(
            """SELECT * FROM quality_identity_candidate_attempts
               WHERE provider=? AND arxiv_id=? AND version=?
                 AND metadata_observation_fingerprint=?""",
            (provider, base, canonical_version, fingerprint),
        ).fetchone()
        assert stored is not None
        return _candidate_row_to_attempt(stored)


__all__ = [
    "IDENTITY_PROVIDERS",
    "IdentityCandidateAttempt",
    "IdentityProviderAdmission",
    "IdentityProviderCommitResult",
    "IdentityProviderState",
    "IdentityStorageError",
    "admit_identity_provider_request",
    "commit_identity_provider_result",
    "get_identity_candidate_attempt",
    "get_identity_provider_state",
    "identity_provider_wait_until",
    "persist_authorization_batch",
    "record_identity_candidate_failure",
    "record_identity_observation",
    "record_identity_resolution",
    "revoke_authorization_batch",
    "rollback_identity_provider_admission",
]
