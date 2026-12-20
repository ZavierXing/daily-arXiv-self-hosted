"""Disabled-by-default standalone OpenAlex identity enrichment worker."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from acquisition.openalex import (
    DEFAULT_MAX_REDIRECTS,
    DEFAULT_TIMEOUT_MS,
    DEFAULT_TOTAL_TIMEOUT_MS,
    OpenAlexCeilingCallbacks,
    OpenAlexCeilingExceeded,
    OpenAlexConfig,
    OpenAlexWorkAdapter,
)
from quality.authorization import _load_latest_verified_semantic_scholar_observations
from quality.identity import pre_analysis_eligible
from quality.identity_models import (
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    PROVIDER_OPENALEX,
    IdentityContractError,
    PaperMetadata,
    WorkObservation,
    canonical_arxiv_identity,
    metadata_observation_fingerprint,
)
from quality.identity_storage import (
    IdentityStorageError,
    admit_identity_provider_request,
    commit_identity_provider_result,
    get_identity_candidate_attempt,
    get_identity_provider_state,
    get_latest_identity_resolution_id,
    identity_provider_wait_until,
    record_identity_candidate_failure,
    record_identity_observation,
    record_identity_resolution,
    rollback_identity_provider_admission,
    touch_identity_provider_request_time,
)
from quality.models import MAX_PROVIDER_RESPONSE_BYTES
from quality.provider_spacing import (
    advance_request_spacing,
    default_disk_free_bytes as _default_disk_free_bytes,
    fetch_with_resume,
    latest_evidence_observed_at,
    record_redirect_outcome,
    select_cached_observation_row,
)
from quality.openalex import (
    OPENALEX_SOURCE_VERSION,
    OpenAlexWorkOutcome,
    normalize_openalex_metadata_doi,
    OPENALEX_STATUS_CEILING_EXCEEDED,
    OPENALEX_STATUS_FOUND,
    OPENALEX_STATUS_HTTP_ERROR,
    OPENALEX_STATUS_INVALID_IDENTIFIER,
    OPENALEX_STATUS_MALFORMED,
    OPENALEX_STATUS_MISMATCHED,
    OPENALEX_STATUS_MULTIPLE,
    OPENALEX_STATUS_NETWORK_ERROR,
    OPENALEX_STATUS_NOT_FOUND,
    OPENALEX_STATUS_OVERSIZED,
    OPENALEX_STATUS_PARTIAL,
    OPENALEX_STATUS_RATE_LIMITED,
    OPENALEX_STATUS_REDIRECT_REJECTED,
    OPENALEX_STATUS_SERVER_ERROR,
    OPENALEX_STATUS_TIMEOUT,
)
from quality.identity_worker_payload import (
    IdentityWorkerError,
    _deserialize_work_observations,
    _resolution_evidence_fingerprint,
    _serialize_work_observation,
)
from quality.registry import RegistryBundle, load_registry_bundle
from storage.config import get_db_path, get_store_dir
from storage.db import conn as open_db_conn, write_tx
from storage.schema import dumps_json_strict

IDENTITY_ENRICHER_ENABLED_ENV = "IDENTITY_ENRICHER_ENABLED"
DEFAULT_BATCH_SIZE = 20
DEFAULT_MAX_REQUESTS = 100
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_MAX_ELAPSED_MS = 15 * 60 * 1000
DEFAULT_MIN_FREE_BYTES = 512 * 1024 * 1024
DEFAULT_MIN_INTERVAL_MS = 0
DEFAULT_BASE_BACKOFF_MS = 60_000
DEFAULT_MAX_BACKOFF_MS = 900_000
DEFAULT_RATE_LIMIT_BACKOFF_MS = 60_000
DEFAULT_MAX_CANDIDATE_ATTEMPTS = 3
DEFAULT_TTL_MS = 2_592_000_000
MAX_TTL_MS = 10**12
MAX_WORKER_BATCH_SIZE = 1000
MAX_WORKER_ELAPSED_MS = 24 * 60 * 60 * 1000
_PARSED_OUTCOMES = frozenset(
    {
        OPENALEX_STATUS_FOUND,
        OPENALEX_STATUS_PARTIAL,
        OPENALEX_STATUS_MISMATCHED,
        OPENALEX_STATUS_MULTIPLE,
        OPENALEX_STATUS_NOT_FOUND,
    }
)
_WORKER_OUTCOME_ALIASES = {
    OPENALEX_STATUS_FOUND: "found",
    OPENALEX_STATUS_PARTIAL: "partial",
    OPENALEX_STATUS_MISMATCHED: "mismatched",
    OPENALEX_STATUS_MULTIPLE: "multiple",
    OPENALEX_STATUS_NOT_FOUND: "not_found",
    OPENALEX_STATUS_RATE_LIMITED: "rate_limited",
    OPENALEX_STATUS_TIMEOUT: "timeout",
    OPENALEX_STATUS_NETWORK_ERROR: "network_error",
    OPENALEX_STATUS_SERVER_ERROR: "server_error",
    OPENALEX_STATUS_MALFORMED: "malformed",
    OPENALEX_STATUS_OVERSIZED: "oversized",
    OPENALEX_STATUS_REDIRECT_REJECTED: "redirect_rejected",
    OPENALEX_STATUS_HTTP_ERROR: "http_error",
}


@dataclass(frozen=True)
class IdentityWorkerConfig:
    enabled: bool = False
    provider: str = PROVIDER_OPENALEX
    source_version: str = OPENALEX_SOURCE_VERSION
    batch_size: int = DEFAULT_BATCH_SIZE
    max_requests: int = DEFAULT_MAX_REQUESTS
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    max_elapsed_ms: int = DEFAULT_MAX_ELAPSED_MS
    timeout_ms: int = DEFAULT_TIMEOUT_MS
    total_timeout_ms: int = DEFAULT_TOTAL_TIMEOUT_MS
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES
    max_redirects: int = DEFAULT_MAX_REDIRECTS
    min_free_bytes: int = DEFAULT_MIN_FREE_BYTES
    min_interval_ms: int = DEFAULT_MIN_INTERVAL_MS
    base_backoff_ms: int = DEFAULT_BASE_BACKOFF_MS
    max_backoff_ms: int = DEFAULT_MAX_BACKOFF_MS
    rate_limit_backoff_ms: int = DEFAULT_RATE_LIMIT_BACKOFF_MS
    max_candidate_attempts: int = DEFAULT_MAX_CANDIDATE_ATTEMPTS
    ttl_ms: int = DEFAULT_TTL_MS
    evidence_cutoff_ms: int | None = None
    api_key: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.enabled, bool):
            raise IdentityWorkerError("enabled must be boolean")
        if self.provider != PROVIDER_OPENALEX:
            raise IdentityWorkerError("identity worker currently supports openalex only")
        if not isinstance(self.source_version, str) or not self.source_version.strip():
            raise IdentityWorkerError("source_version must be a non-empty string")
        for name, minimum, maximum in (
            ("batch_size", 1, MAX_WORKER_BATCH_SIZE),
            ("max_requests", 0, 1_000_000),
            ("max_attempts", 0, 1_000_000),
            ("max_elapsed_ms", 0, MAX_WORKER_ELAPSED_MS),
            ("timeout_ms", 1, MAX_WORKER_ELAPSED_MS),
            ("total_timeout_ms", 1, MAX_WORKER_ELAPSED_MS),
            ("max_response_bytes", 1, MAX_PROVIDER_RESPONSE_BYTES),
            ("max_redirects", 0, 10),
            ("min_free_bytes", 0, 1 << 62),
            ("min_interval_ms", 0, MAX_WORKER_ELAPSED_MS),
            ("base_backoff_ms", 0, MAX_WORKER_ELAPSED_MS),
            ("max_backoff_ms", 0, MAX_WORKER_ELAPSED_MS),
            ("rate_limit_backoff_ms", 0, MAX_WORKER_ELAPSED_MS),
            ("max_candidate_attempts", 1, 1000),
            ("ttl_ms", 1, MAX_TTL_MS),
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise IdentityWorkerError(f"{name} must be an integer")
            if value < minimum or value > maximum:
                raise IdentityWorkerError(f"{name} out of range")
        if self.max_backoff_ms < self.base_backoff_ms:
            raise IdentityWorkerError("max_backoff_ms must be >= base_backoff_ms")
        if self.evidence_cutoff_ms is not None and (
            isinstance(self.evidence_cutoff_ms, bool)
            or not isinstance(self.evidence_cutoff_ms, int)
        ):
            raise IdentityWorkerError("evidence_cutoff_ms must be an integer or None")
        if self.api_key is not None:
            if not isinstance(self.api_key, str):
                raise IdentityWorkerError("api_key must be a string or None")
            if (
                len(self.api_key) > 4096
                or "\r" in self.api_key
                or "\n" in self.api_key
            ):
                raise IdentityWorkerError("api_key is invalid")
            normalized = self.api_key.strip() or None
            if normalized != self.api_key:
                object.__setattr__(self, "api_key", normalized)

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        enabled: bool | None = None,
    ) -> "IdentityWorkerConfig":
        env = os.environ if environ is None else environ

        def parse_bool(name: str, default: bool) -> bool:
            raw = env.get(name)
            if raw is None or not str(raw).strip():
                return default
            text = str(raw).strip().lower()
            if text in ("1", "true", "yes", "on"):
                return True
            if text in ("0", "false", "no", "off"):
                return False
            raise IdentityWorkerError(f"{name} must be boolean")

        def parse_int(name: str, default: int) -> int:
            raw = env.get(name)
            if raw is None or not str(raw).strip():
                return default
            if not re.fullmatch(r"[0-9]+", str(raw).strip()):
                raise IdentityWorkerError(f"{name} must be a non-negative integer")
            return int(str(raw).strip())

        config_enabled = parse_bool(IDENTITY_ENRICHER_ENABLED_ENV, False)
        evidence_raw = env.get("IDENTITY_ENRICHER_EVIDENCE_CUTOFF_MS")
        if evidence_raw is None or not str(evidence_raw).strip():
            cutoff: int | None = None
        elif re.fullmatch(r"[0-9]+", str(evidence_raw).strip()):
            cutoff = int(str(evidence_raw).strip())
        else:
            raise IdentityWorkerError(
                "IDENTITY_ENRICHER_EVIDENCE_CUTOFF_MS must be a non-negative integer"
            )
        return cls(
            enabled=config_enabled if enabled is None else bool(enabled),
            batch_size=parse_int(
                "IDENTITY_ENRICHER_BATCH_SIZE", DEFAULT_BATCH_SIZE
            ),
            max_requests=parse_int(
                "IDENTITY_ENRICHER_MAX_REQUESTS", DEFAULT_MAX_REQUESTS
            ),
            max_attempts=parse_int(
                "IDENTITY_ENRICHER_MAX_ATTEMPTS", DEFAULT_MAX_ATTEMPTS
            ),
            max_elapsed_ms=parse_int(
                "IDENTITY_ENRICHER_MAX_ELAPSED_MS", DEFAULT_MAX_ELAPSED_MS
            ),
            timeout_ms=parse_int(
                "OPENALEX_TIMEOUT_MS", DEFAULT_TIMEOUT_MS
            ),
            total_timeout_ms=parse_int(
                "OPENALEX_TOTAL_TIMEOUT_MS", DEFAULT_TOTAL_TIMEOUT_MS
            ),
            max_response_bytes=parse_int(
                "IDENTITY_ENRICHER_MAX_RESPONSE_BYTES", MAX_PROVIDER_RESPONSE_BYTES
            ),
            max_redirects=parse_int(
                "OPENALEX_MAX_REDIRECTS", DEFAULT_MAX_REDIRECTS
            ),
            min_free_bytes=parse_int(
                "IDENTITY_ENRICHER_MIN_FREE_BYTES", DEFAULT_MIN_FREE_BYTES
            ),
            min_interval_ms=parse_int(
                "IDENTITY_ENRICHER_MIN_INTERVAL_MS", DEFAULT_MIN_INTERVAL_MS
            ),
            base_backoff_ms=parse_int(
                "IDENTITY_ENRICHER_BASE_BACKOFF_MS", DEFAULT_BASE_BACKOFF_MS
            ),
            max_backoff_ms=parse_int(
                "IDENTITY_ENRICHER_MAX_BACKOFF_MS", DEFAULT_MAX_BACKOFF_MS
            ),
            rate_limit_backoff_ms=parse_int(
                "IDENTITY_ENRICHER_RATE_LIMIT_BACKOFF_MS",
                DEFAULT_RATE_LIMIT_BACKOFF_MS,
            ),
            max_candidate_attempts=parse_int(
                "IDENTITY_ENRICHER_MAX_CANDIDATE_ATTEMPTS",
                DEFAULT_MAX_CANDIDATE_ATTEMPTS,
            ),
            ttl_ms=parse_int("IDENTITY_ENRICHER_TTL_MS", DEFAULT_TTL_MS),
            evidence_cutoff_ms=cutoff,
            api_key=env.get("OPENALEX_API_KEY"),
        )


@dataclass(frozen=True)
class IdentityWorkerOutcome:
    arxiv_id: str
    version: int
    provider: str
    outcome: str
    metadata_observation_fingerprint: str | None = None
    fetch_token: int | None = None
    observation_id: int | None = None
    resolution_id: int | None = None
    identity_status: str | None = None
    pre_analysis_eligible: bool | None = None
    http_status: int | None = None
    retryable: bool = False
    retry_after_ms: int | None = None
    wait_until_ms: int | None = None
    error_class: str | None = None
    reason: str | None = None


@dataclass(frozen=True)
class IdentityWorkerResult:
    ok: bool
    enabled: bool
    status: str
    provider: str
    outcomes: tuple[IdentityWorkerOutcome, ...] = ()
    claims: int = 0
    requests_sent: int = 0
    attempts_used: int = 0
    observations_written: int = 0
    resolutions_written: int = 0
    candidates_failed_terminal: int = 0
    stopped_reason: str | None = None
    wait_until_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "enabled": self.enabled,
            "status": self.status,
            "provider": self.provider,
            "outcomes": [asdict(item) for item in self.outcomes],
            "claims": self.claims,
            "requests_sent": self.requests_sent,
            "attempts_used": self.attempts_used,
            "observations_written": self.observations_written,
            "resolutions_written": self.resolutions_written,
            "candidates_failed_terminal": self.candidates_failed_terminal,
            "stopped_reason": self.stopped_reason,
            "wait_until_ms": self.wait_until_ms,
        }

    as_dict = to_dict


def disabled_report(config: IdentityWorkerConfig | None = None) -> dict[str, Any]:
    cfg = config if config is not None else IdentityWorkerConfig()
    return IdentityWorkerResult(
        ok=True,
        enabled=False,
        status="disabled",
        provider=cfg.provider,
    ).to_dict()


@dataclass(frozen=True)
class _CandidateMetadata:
    metadata: PaperMetadata
    fingerprint: str
    arxiv_id: str
    version: int


@dataclass(frozen=True)
class _CachedObservation:
    observation_id: int
    observed_at: int
    fetch_token: int
    source_version: str
    observations: tuple[WorkObservation, ...]
    outcome_status: str | None


class _CommitAbort(Exception):
    def __init__(self, outcome: IdentityWorkerOutcome):
        super().__init__(outcome.outcome)
        self.outcome = outcome


def _canonical_identity(arxiv_id: Any, version: Any) -> tuple[str, int]:
    try:
        return canonical_arxiv_identity(arxiv_id, version)
    except IdentityContractError as exc:
        raise IdentityWorkerError(str(exc)) from exc


def _strict_json_loads(raw: str) -> Any:
    def reject_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key!r}")
            result[key] = value
        return result

    def reject_constant(token: str) -> Any:
        raise ValueError(f"invalid JSON constant: {token!r}")

    return json.loads(
        raw, object_pairs_hook=reject_pairs, parse_constant=reject_constant
    )


def _load_verified_metadata(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    as_of_ms: int | None = None,
) -> _CandidateMetadata:
    metadata_sql = """SELECT pv.title, pv.summary, pv.authors_json, pv.content_hash,
                  mo.observation_id, mo.comments, mo.journal_ref, mo.doi,
                  mo.observed_at, mo.source, mo.source_version,
                  mo.fetch_token, mo.revision, mo.identity_provenance
           FROM paper_versions pv
           JOIN quality_arxiv_metadata_observations mo
             ON mo.arxiv_id = pv.arxiv_id AND mo.version = pv.version
           WHERE pv.arxiv_id=? AND pv.version=?
             AND mo.source='arxiv'
             AND mo.observation_id = (
                 SELECT o2.observation_id
                 FROM quality_arxiv_metadata_observations o2
                 WHERE o2.arxiv_id=pv.arxiv_id
                   AND o2.version=pv.version
                   AND o2.source='arxiv'"""
    params: list[object] = [arxiv_id, int(version)]
    if as_of_ms is not None:
        metadata_sql += " AND o2.observed_at <= ?"
        params.append(int(as_of_ms))
    metadata_sql += """ ORDER BY o2.fetch_token DESC, o2.observation_id DESC
                 LIMIT 1
             )
           LIMIT 1"""
    row = conn.execute(metadata_sql, tuple(params)).fetchone()
    if row is None:
        raise IdentityWorkerError("metadata_unavailable")
    if row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        raise IdentityWorkerError("metadata_unverified")
    if row["source"] != "arxiv":
        raise IdentityWorkerError("metadata_invalid")
    try:
        authors_raw = json.loads(str(row["authors_json"]))
    except (TypeError, ValueError) as exc:
        raise IdentityWorkerError("metadata_invalid") from exc
    if isinstance(authors_raw, (str, bytes)) or not isinstance(authors_raw, list):
        raise IdentityWorkerError("metadata_invalid")
    if any(not isinstance(author, str) for author in authors_raw):
        raise IdentityWorkerError("metadata_invalid")
    try:
        metadata = PaperMetadata(
            arxiv_id=str(arxiv_id),
            version=int(version),
            title=str(row["title"]),
            summary=str(row["summary"]),
            authors=tuple(authors_raw),
            content_hash=str(row["content_hash"]),
            comments=row["comments"],
            journal_ref=row["journal_ref"],
            doi=row["doi"],
            observation_id=row["observation_id"],
            source=str(row["source"]),
            source_version=str(row["source_version"]),
            fetch_token=row["fetch_token"],
            revision=row["revision"],
            observed_at=row["observed_at"],
            identity_provenance=str(row["identity_provenance"]),
        )
        fingerprint = metadata_observation_fingerprint(metadata)
    except (IdentityContractError, TypeError, ValueError) as exc:
        raise IdentityWorkerError("metadata_invalid") from exc
    return _CandidateMetadata(
        metadata=metadata,
        fingerprint=fingerprint,
        arxiv_id=metadata.arxiv_id,
        version=metadata.version,
    )


def _candidate_keys(conn: sqlite3.Connection) -> list[tuple[str, int]]:
    rows = conn.execute(
        """SELECT pv.arxiv_id, pv.version
           FROM paper_versions pv
           WHERE EXISTS (
               SELECT 1 FROM quality_arxiv_metadata_observations mo
               WHERE mo.arxiv_id=pv.arxiv_id AND mo.version=pv.version
                 AND mo.source='arxiv'
           )
           ORDER BY pv.arxiv_id ASC, pv.version ASC"""
    ).fetchall()
    return [(str(row["arxiv_id"]), int(row["version"])) for row in rows]


def _current_resolution(
    conn: sqlite3.Connection,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    *,
    evidence_cutoff_ms: int | None,
) -> sqlite3.Row | None:
    return conn.execute(
        """SELECT resolution_id, identity_status, pre_analysis_eligible, observed_at
           FROM quality_identity_resolutions
           WHERE arxiv_id=? AND version=? AND identity_rule_version=?
             AND eligibility_rule_version=? AND registry_snapshot_id=?
             AND metadata_observation_fingerprint=?
             AND evidence_cutoff_ms IS ?
             AND resolution_id = (
                 SELECT resolution_id FROM quality_identity_resolutions
                 WHERE arxiv_id=? AND version=?
                 ORDER BY resolution_id DESC LIMIT 1
             )
           ORDER BY resolution_id DESC
           LIMIT 1""",
        (
            candidate.arxiv_id,
            candidate.version,
            IDENTITY_RESOLUTION_RULE_VERSION,
            PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            registry.snapshot_id,
            candidate.fingerprint,
            evidence_cutoff_ms,
            candidate.arxiv_id,
            candidate.version,
        ),
    ).fetchone()


def _observation_payload(
    candidate: _CandidateMetadata,
    outcome: Any,
    *,
    outcome_status: str | None = None,
) -> dict[str, Any]:
    status = outcome_status if outcome_status is not None else str(outcome.status)
    observations = []
    for observation in tuple(outcome.observations):
        observations.append(
            _serialize_work_observation(
                observation,
                expected_arxiv_id=candidate.arxiv_id,
                expected_version=candidate.version,
            )
        )
    return {
        "payload_version": 1,
        "provider": PROVIDER_OPENALEX,
        "metadata_observation_fingerprint": candidate.fingerprint,
        "metadata_observation_id": candidate.metadata.observation_id,
        "metadata_doi": candidate.metadata.doi,
        "requested_arxiv_id": candidate.arxiv_id,
        "requested_version": candidate.version,
        "requested_doi": outcome.requested_doi,
        "outcome_status": status,
        "outcome_reason": outcome.reason,
        "observations": observations,
    }


def _load_cached_observation(
    conn: sqlite3.Connection,
    candidate: _CandidateMetadata,
    *,
    now_ms: int,
    ttl_ms: int,
    evidence_cutoff_ms: int | None = None,
) -> _CachedObservation | None:
    row, post_cutoff = select_cached_observation_row(
        conn,
        PROVIDER_OPENALEX,
        candidate.arxiv_id,
        candidate.version,
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    if row is None:
        return None
    if not post_cutoff and now_ms - int(row["observed_at"]) > ttl_ms:
        return None
    if row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return None
    try:
        payload = _strict_json_loads(str(row["normalized_payload_json"]))
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, Mapping):
        return None
    if payload.get("metadata_observation_fingerprint") != candidate.fingerprint:
        return None
    if payload.get("metadata_doi") != candidate.metadata.doi:
        return None
    try:
        observations = _deserialize_work_observations(
            payload,
            row_id=int(row["observation_id"]),
            row_observed_at=int(row["observed_at"]),
            row_fetch_token=int(row["fetch_token"]),
            row_source_version=str(row["source_version"]),
            row_provenance=str(row["identity_provenance"]),
            expected_arxiv_id=candidate.arxiv_id,
            expected_version=candidate.version,
        )
    except IdentityWorkerError:
        return None
    return _CachedObservation(
        observation_id=int(row["observation_id"]),
        observed_at=int(row["observed_at"]),
        fetch_token=int(row["fetch_token"]),
        source_version=str(row["source_version"]),
        observations=observations,
        outcome_status=payload.get("outcome_status")
        if isinstance(payload.get("outcome_status"), str)
        else None,
    )


def _record_resolution_for_observations(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    observations: Sequence[WorkObservation],
    observed_at: int,
    evidence_cutoff_ms: int | None,
) -> tuple[int, Any]:
    supplemental = _load_latest_verified_semantic_scholar_observations(
        conn,
        candidate.metadata,
        candidate.fingerprint,
        as_of_ms=evidence_cutoff_ms,
    )
    combined_observations = (*tuple(observations), *tuple(supplemental))
    eligibility = pre_analysis_eligible(
        candidate.metadata,
        registry,
        combined_observations,
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    evidence_observed_at = latest_evidence_observed_at(
        combined_observations, observed_at
    )
    resolution_observed_at = (
        evidence_observed_at
        if evidence_cutoff_ms is None or evidence_observed_at <= evidence_cutoff_ms
        else evidence_cutoff_ms
    )
    evidence_fp = _resolution_evidence_fingerprint(
        eligibility,
        candidate.fingerprint,
        resolution_observed_at,
        latest_resolution_id=get_latest_identity_resolution_id(
            conn, candidate.arxiv_id, candidate.version
        ),
    )
    resolution_id = record_identity_resolution(
        conn,
        eligibility,
        observed_at=resolution_observed_at,
        evidence_fingerprint=evidence_fp,
    )
    return resolution_id, eligibility


def _outcome_from_parsed(
    candidate: _CandidateMetadata,
    *,
    outcome_status: str,
    outcome_reason: str | None,
    http_status: int | None,
    fetch_token: int,
    observation_id: int | None,
    resolution_id: int | None,
    identity_status: str | None,
    pre_analysis_eligible: bool | None,
    worker_outcome: str | None = None,
) -> IdentityWorkerOutcome:
    return IdentityWorkerOutcome(
        arxiv_id=candidate.arxiv_id,
        version=candidate.version,
        provider=PROVIDER_OPENALEX,
        outcome=worker_outcome or _WORKER_OUTCOME_ALIASES.get(
            outcome_status, outcome_status
        ),
        metadata_observation_fingerprint=candidate.fingerprint,
        fetch_token=fetch_token,
        observation_id=observation_id,
        resolution_id=resolution_id,
        identity_status=identity_status,
        pre_analysis_eligible=pre_analysis_eligible,
        http_status=http_status,
        reason=outcome_reason,
    )


def _commit_parsed_outcome(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    outcome: Any,
    fetch_token: int,
    config: IdentityWorkerConfig,
) -> tuple[IdentityWorkerOutcome, int, int, int]:
    received_at = outcome.received_at_ms
    if isinstance(received_at, bool) or not isinstance(received_at, int):
        received_at = int(time.time() * 1000)
    payload = _observation_payload(candidate, outcome)
    payload_json = dumps_json_strict(payload)
    status = str(outcome.status)
    try:
        with write_tx(conn):
            state = get_identity_provider_state(conn, PROVIDER_OPENALEX)
            if state is None:
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=status,
                        outcome_reason="provider_not_admitted",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="commit_conflict",
                    ),
                    0,
                    0,
                    0,
                )
            if state.revision > fetch_token:
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=status,
                        outcome_reason="stale_fenced",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="stale_fenced",
                    ),
                    0,
                    0,
                    0,
                )
            newer = conn.execute(
                """SELECT MAX(fetch_token) AS token
                   FROM quality_identity_observations
                   WHERE arxiv_id=? AND version=? AND provider=?""",
                (candidate.arxiv_id, candidate.version, PROVIDER_OPENALEX),
            ).fetchone()
            if (
                newer is not None
                and newer["token"] is not None
                and int(newer["token"]) > fetch_token
            ):
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=status,
                        outcome_reason="stale_fenced",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="stale_fenced",
                    ),
                    0,
                    0,
                    0,
                )
            existing_obs = conn.execute(
                """SELECT * FROM quality_identity_observations
                   WHERE arxiv_id=? AND version=? AND provider=?
                     AND fetch_token=?""",
                (candidate.arxiv_id, candidate.version, PROVIDER_OPENALEX, fetch_token),
            ).fetchone()
            if existing_obs is not None:
                if (
                    existing_obs["identity_provenance"]
                    != IDENTITY_PROVENANCE_VERIFIED_EXACT
                    or existing_obs["normalized_payload_json"] != payload_json
                ):
                    return (
                        _outcome_from_parsed(
                            candidate,
                            outcome_status=status,
                            outcome_reason="conflicting_observation_replay",
                            http_status=outcome.http_status,
                            fetch_token=fetch_token,
                            observation_id=int(existing_obs["observation_id"]),
                            resolution_id=None,
                            identity_status=None,
                            pre_analysis_eligible=None,
                            worker_outcome="commit_conflict",
                        ),
                        0,
                        0,
                        0,
                    )
                existing_resolution = _current_resolution(
                    conn,
                    candidate,
                    registry,
                    evidence_cutoff_ms=config.evidence_cutoff_ms,
                )
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=status,
                        outcome_reason="duplicate_replay",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=int(existing_obs["observation_id"]),
                        resolution_id=(
                            int(existing_resolution["resolution_id"])
                            if existing_resolution is not None
                            else None
                        ),
                        identity_status=(
                            str(existing_resolution["identity_status"])
                            if existing_resolution is not None
                            else None
                        ),
                        pre_analysis_eligible=(
                            bool(existing_resolution["pre_analysis_eligible"])
                            if existing_resolution is not None
                            else None
                        ),
                        worker_outcome="duplicate_replay",
                    ),
                    0,
                    0,
                    0,
                )
            try:
                current_metadata = _load_verified_metadata(
                    conn,
                    candidate.arxiv_id,
                    candidate.version,
                    as_of_ms=config.evidence_cutoff_ms,
                )
            except IdentityWorkerError:
                current_metadata = None
            if (
                current_metadata is None
                or current_metadata.fingerprint != candidate.fingerprint
            ):
                commit = commit_identity_provider_result(
                    conn,
                    provider=PROVIDER_OPENALEX,
                    fetch_token=fetch_token,
                    outcome="stale_metadata",
                    received_at_ms=received_at,
                    success=True,
                )
                worker_status = "stale_metadata"
                if commit.stale or commit.conflict:
                    worker_status = "stale_fenced"
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=status,
                        outcome_reason="metadata_changed_during_fetch",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome=worker_status,
                    ),
                    0,
                    0,
                    0,
                )
            obs_id = record_identity_observation(
                conn,
                arxiv_id=candidate.arxiv_id,
                version=candidate.version,
                provider=PROVIDER_OPENALEX,
                fetch_token=fetch_token,
                observed_at=received_at,
                source=PROVIDER_OPENALEX,
                source_version=config.source_version,
                identity_provenance=IDENTITY_PROVENANCE_VERIFIED_EXACT,
                normalized_payload=payload,
            )
            row = conn.execute(
                """SELECT observed_at, fetch_token, source_version,
                          identity_provenance
                   FROM quality_identity_observations
                   WHERE observation_id=?""",
                (obs_id,),
            ).fetchone()
            assert row is not None
            observations = _deserialize_work_observations(
                payload,
                row_id=obs_id,
                row_observed_at=int(row["observed_at"]),
                row_fetch_token=int(row["fetch_token"]),
                row_source_version=str(row["source_version"]),
                row_provenance=str(row["identity_provenance"]),
                expected_arxiv_id=candidate.arxiv_id,
                expected_version=candidate.version,
            )
            resolution_id, eligibility = _record_resolution_for_observations(
                conn,
                candidate=candidate,
                registry=registry,
                observations=observations,
                observed_at=received_at,
                evidence_cutoff_ms=config.evidence_cutoff_ms,
            )
            commit = commit_identity_provider_result(
                conn,
                provider=PROVIDER_OPENALEX,
                fetch_token=fetch_token,
                outcome=status,
                received_at_ms=received_at,
                success=True,
            )
            if commit.stale or commit.conflict:
                raise _CommitAbort(
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=status,
                        outcome_reason="provider_state_fenced",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=obs_id,
                        resolution_id=resolution_id,
                        identity_status=eligibility.identity.identity_status,
                        pre_analysis_eligible=eligibility.eligible,
                        worker_outcome="stale_fenced",
                    )
                )
            return (
                _outcome_from_parsed(
                    candidate,
                    outcome_status=status,
                    outcome_reason=outcome.reason,
                    http_status=outcome.http_status,
                    fetch_token=fetch_token,
                    observation_id=obs_id,
                    resolution_id=resolution_id,
                    identity_status=eligibility.identity.identity_status,
                    pre_analysis_eligible=eligibility.eligible,
                ),
                obs_id,
                resolution_id,
                1,
            )
    except _CommitAbort as exc:
        return exc.outcome, 0, 0, 0
    except (IdentityStorageError, IdentityContractError) as exc:
        return (
            _outcome_from_parsed(
                candidate,
                outcome_status=status,
                outcome_reason=getattr(exc, "code", "resolution_failed"),
                http_status=outcome.http_status,
                fetch_token=fetch_token,
                observation_id=None,
                resolution_id=None,
                identity_status=None,
                pre_analysis_eligible=None,
                worker_outcome="commit_conflict",
            ),
            0,
            0,
            0,
        )


def _commit_cached_observation_resolution(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    cached: _CachedObservation,
    config: IdentityWorkerConfig,
) -> tuple[IdentityWorkerOutcome, int]:
    try:
        with write_tx(conn):
            try:
                current_metadata = _load_verified_metadata(
                    conn,
                    candidate.arxiv_id,
                    candidate.version,
                    as_of_ms=config.evidence_cutoff_ms,
                )
            except IdentityWorkerError:
                current_metadata = None
            if (
                current_metadata is None
                or current_metadata.fingerprint != candidate.fingerprint
            ):
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=cached.outcome_status or OPENALEX_STATUS_FOUND,
                        outcome_reason="metadata_changed_before_reuse",
                        http_status=None,
                        fetch_token=cached.fetch_token,
                        observation_id=cached.observation_id,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="stale_metadata",
                    ),
                    0,
                )
            resolution_id, eligibility = _record_resolution_for_observations(
                conn,
                candidate=candidate,
                registry=registry,
                observations=cached.observations,
                observed_at=cached.observed_at,
                evidence_cutoff_ms=config.evidence_cutoff_ms,
            )
            return (
                _outcome_from_parsed(
                    candidate,
                    outcome_status=cached.outcome_status or OPENALEX_STATUS_FOUND,
                    outcome_reason="cached_observation",
                    http_status=None,
                    fetch_token=cached.fetch_token,
                    observation_id=cached.observation_id,
                    resolution_id=resolution_id,
                    identity_status=eligibility.identity.identity_status,
                    pre_analysis_eligible=eligibility.eligible,
                    worker_outcome="cached_observation",
                ),
                1,
            )
    except (IdentityStorageError, IdentityContractError) as exc:
        return (
            _outcome_from_parsed(
                candidate,
                outcome_status=cached.outcome_status or OPENALEX_STATUS_FOUND,
                outcome_reason=getattr(exc, "code", "resolution_failed"),
                http_status=None,
                fetch_token=cached.fetch_token,
                observation_id=cached.observation_id,
                resolution_id=None,
                identity_status=None,
                pre_analysis_eligible=None,
                worker_outcome="commit_conflict",
            ),
            0,
        )


def _failure_mapping(outcome: Any) -> tuple[str, bool, str, int | None]:
    status = str(outcome.status)
    mapped = _WORKER_OUTCOME_ALIASES.get(status, status)
    if status == OPENALEX_STATUS_HTTP_ERROR and outcome.http_status in (401, 403):
        return "authorization_failure", False, "authorization_failure", outcome.retry_after_ms
    if status in (OPENALEX_STATUS_RATE_LIMITED, OPENALEX_STATUS_SERVER_ERROR):
        return mapped, True, mapped, outcome.retry_after_ms
    if status in (
        OPENALEX_STATUS_TIMEOUT,
        OPENALEX_STATUS_NETWORK_ERROR,
    ):
        return mapped, True, mapped, None
    if status in (
        OPENALEX_STATUS_MALFORMED,
        OPENALEX_STATUS_OVERSIZED,
        OPENALEX_STATUS_REDIRECT_REJECTED,
        OPENALEX_STATUS_HTTP_ERROR,
    ):
        return mapped, False, mapped, outcome.retry_after_ms
    return mapped, outcome.retryable, mapped, outcome.retry_after_ms


def _received_at_or_fallback(outcome: Any, now_ms: int) -> int:
    received_at = outcome.received_at_ms
    if isinstance(received_at, bool) or not isinstance(received_at, int):
        return int(time.time() * 1000) if now_ms is None else now_ms
    return received_at


def _is_candidate_specific_failure(outcome: Any) -> bool:
    status = str(outcome.status)
    if status in (
        OPENALEX_STATUS_MALFORMED,
        OPENALEX_STATUS_OVERSIZED,
        OPENALEX_STATUS_REDIRECT_REJECTED,
        OPENALEX_STATUS_INVALID_IDENTIFIER,
    ):
        return True
    return status == OPENALEX_STATUS_HTTP_ERROR and outcome.http_status not in (401, 403)


def _is_transient_failure(outcome: Any) -> bool:
    return str(outcome.status) in (
        OPENALEX_STATUS_TIMEOUT,
        OPENALEX_STATUS_NETWORK_ERROR,
        OPENALEX_STATUS_SERVER_ERROR,
    )


def _commit_candidate_specific_failure(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    outcome: Any,
    fetch_token: int | None,
    config: IdentityWorkerConfig,
    now_ms: int,
    immediate_terminal: bool,
) -> tuple[IdentityWorkerOutcome, bool]:
    mapped, retryable, error_class, retry_after_ms = _failure_mapping(outcome)
    received_at = _received_at_or_fallback(outcome, now_ms)
    status = str(outcome.status)
    stale_outcome = _outcome_from_parsed(
        candidate,
        outcome_status=status,
        outcome_reason="stale_fenced",
        http_status=outcome.http_status,
        fetch_token=fetch_token or 0,
        observation_id=None,
        resolution_id=None,
        identity_status=None,
        pre_analysis_eligible=None,
        worker_outcome="stale_fenced",
    )
    try:
        with write_tx(conn):
            prior = get_identity_candidate_attempt(
                conn,
                PROVIDER_OPENALEX,
                candidate.arxiv_id,
                candidate.version,
                candidate.fingerprint,
            )
            prior_terminal = bool(prior.terminal) if prior is not None else False
            attempts_before = int(prior.attempts) if prior is not None else 0
            terminal = bool(
                immediate_terminal
                or attempts_before + 1 >= config.max_candidate_attempts
            )
            attempt = record_identity_candidate_failure(
                conn,
                PROVIDER_OPENALEX,
                candidate.arxiv_id,
                candidate.version,
                candidate.fingerprint,
                fetch_token=fetch_token,
                outcome=mapped,
                error_class=error_class,
                now_ms=now_ms,
                terminal=terminal,
                retry_at=None,
            )
            if fetch_token is not None:
                commit = commit_identity_provider_result(
                    conn,
                    provider=PROVIDER_OPENALEX,
                    fetch_token=fetch_token,
                    outcome=mapped,
                    received_at_ms=received_at,
                    success=True,
                )
                if commit.stale or commit.conflict:
                    raise _CommitAbort(stale_outcome)
            newly_terminal = bool(attempt.terminal) and not prior_terminal
            return (
                IdentityWorkerOutcome(
                    arxiv_id=candidate.arxiv_id,
                    version=candidate.version,
                    provider=PROVIDER_OPENALEX,
                    outcome=(
                        "candidate_terminal"
                        if attempt.terminal
                        else "candidate_failed"
                    ),
                    metadata_observation_fingerprint=candidate.fingerprint,
                    fetch_token=fetch_token,
                    http_status=outcome.http_status,
                    retryable=retryable,
                    retry_after_ms=retry_after_ms,
                    error_class=error_class,
                    reason=mapped,
                ),
                newly_terminal,
            )
    except _CommitAbort as exc:
        return exc.outcome, False
    except IdentityStorageError as exc:
        return (
            _outcome_from_parsed(
                candidate,
                outcome_status=status,
                outcome_reason=exc.code,
                http_status=outcome.http_status,
                fetch_token=fetch_token or 0,
                observation_id=None,
                resolution_id=None,
                identity_status=None,
                pre_analysis_eligible=None,
                worker_outcome="commit_conflict",
            ),
            False,
        )


def _commit_failure_outcome(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    outcome: Any,
    fetch_token: int,
    config: IdentityWorkerConfig,
    now_ms: int,
    record_candidate: bool,
) -> tuple[IdentityWorkerOutcome, bool]:
    mapped, retryable, error_class, retry_after_ms = _failure_mapping(outcome)
    received_at = _received_at_or_fallback(outcome, now_ms)
    try:
        with write_tx(conn):
            commit = commit_identity_provider_result(
                conn,
                provider=PROVIDER_OPENALEX,
                fetch_token=fetch_token,
                outcome=mapped,
                received_at_ms=received_at,
                success=False,
                retry_after_ms=retry_after_ms,
                error_class=error_class,
                base_backoff_ms=config.base_backoff_ms,
                max_backoff_ms=config.max_backoff_ms,
                rate_limit_backoff_ms=config.rate_limit_backoff_ms,
            )
            if commit.stale or commit.conflict:
                return (
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=str(outcome.status),
                        outcome_reason="stale_fenced",
                        http_status=outcome.http_status,
                        fetch_token=fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="stale_fenced",
                    ),
                    False,
                )
            newly_terminal = False
            if record_candidate:
                prior = get_identity_candidate_attempt(
                    conn,
                    PROVIDER_OPENALEX,
                    candidate.arxiv_id,
                    candidate.version,
                    candidate.fingerprint,
                )
                prior_terminal = bool(prior.terminal) if prior is not None else False
                attempts_before = int(prior.attempts) if prior is not None else 0
                attempt = record_identity_candidate_failure(
                    conn,
                    PROVIDER_OPENALEX,
                    candidate.arxiv_id,
                    candidate.version,
                    candidate.fingerprint,
                    fetch_token=fetch_token,
                    outcome=mapped,
                    error_class=commit.error_class or error_class,
                    now_ms=now_ms,
                    terminal=attempts_before + 1 >= config.max_candidate_attempts,
                    retry_at=commit.wait_until_ms,
                )
                newly_terminal = bool(attempt.terminal) and not prior_terminal
            return (
                IdentityWorkerOutcome(
                    arxiv_id=candidate.arxiv_id,
                    version=candidate.version,
                    provider=PROVIDER_OPENALEX,
                    outcome=mapped,
                    metadata_observation_fingerprint=candidate.fingerprint,
                    fetch_token=fetch_token,
                    http_status=outcome.http_status,
                    retryable=retryable,
                    retry_after_ms=retry_after_ms,
                    wait_until_ms=commit.wait_until_ms,
                    error_class=commit.error_class,
                    reason=outcome.reason,
                ),
                newly_terminal,
            )
    except IdentityStorageError as exc:
        return (
            _outcome_from_parsed(
                candidate,
                outcome_status=str(outcome.status),
                outcome_reason=exc.code,
                http_status=outcome.http_status,
                fetch_token=fetch_token,
                observation_id=None,
                resolution_id=None,
                identity_status=None,
                pre_analysis_eligible=None,
                worker_outcome="commit_conflict",
            ),
            False,
        )

def _candidate_adapter(
    *,
    transport: Any,
    config: IdentityWorkerConfig,
    clock: Callable[[], int],
    monotonic: Callable[[], float],
    deadline: float,
    requests_remaining: int,
    min_interval_ms: int = 0,
    start_ms: int | None = None,
    conn: sqlite3.Connection | None = None,
    fetch_token: int | None = None,
) -> tuple[OpenAlexWorkAdapter, dict[str, int]]:
    hop_counter = {"count": 0}
    spacing = {"last_ms": int(start_ms) if start_ms is not None else None}

    def before_request(hop: int) -> bool:
        if hop_counter["count"] >= requests_remaining:
            return False
        if hop > 0 and min_interval_ms > 0:
            allowed, current = advance_request_spacing(
                hop=hop,
                clock=clock,
                min_interval_ms=min_interval_ms,
                last_ms=spacing["last_ms"],
            )
            if not allowed or current is None:
                raise OpenAlexCeilingExceeded("provider_interval", retryable=True)
            if conn is not None and fetch_token is not None:
                if not touch_identity_provider_request_time(
                    conn, PROVIDER_OPENALEX, fetch_token, current
                ):
                    raise OpenAlexCeilingExceeded("provider_state_fenced")
            spacing["last_ms"] = current
        hop_counter["count"] += 1
        return True

    def remaining_elapsed_ms() -> int:
        remaining = int((deadline - monotonic()) * 1000)
        return remaining if remaining > 0 else 0

    callbacks = OpenAlexCeilingCallbacks(
        before_request=before_request,
        remaining_elapsed_ms=remaining_elapsed_ms,
    )
    adapter = OpenAlexWorkAdapter(
        transport=transport,
        config=OpenAlexConfig(
            timeout_ms=config.timeout_ms,
            total_timeout_ms=config.total_timeout_ms,
            max_response_bytes=config.max_response_bytes,
            max_redirects=config.max_redirects,
            source_version=config.source_version,
            api_key=config.api_key,
        ),
        clock=clock,
        monotonic=monotonic,
        ceiling_callbacks=callbacks,
    )
    return adapter, hop_counter


def run_identity_worker(
    conn: sqlite3.Connection | None,
    registry: RegistryBundle | str | os.PathLike[str],
    *,
    transport: Any = None,
    config: IdentityWorkerConfig | None = None,
    clock: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    disk_free_bytes: Callable[[], int] | None = None,
) -> IdentityWorkerResult:
    """Run one bounded offline-testable OpenAlex identity enrichment pass."""
    cfg = config if config is not None else IdentityWorkerConfig()
    if not cfg.enabled:
        return IdentityWorkerResult(
            ok=True,
            enabled=False,
            status="disabled",
            provider=cfg.provider,
        )
    if not isinstance(conn, sqlite3.Connection):
        raise IdentityWorkerError("conn must be sqlite3.Connection")
    if conn.in_transaction:
        raise IdentityWorkerError("active_transaction")
    if isinstance(registry, RegistryBundle):
        registry_bundle = registry
    else:
        try:
            registry_bundle = load_registry_bundle(Path(registry))
        except Exception as exc:
            raise IdentityWorkerError(f"invalid_registry: {exc}") from exc
    if clock is not None and not callable(clock):
        raise IdentityWorkerError("clock must be callable or None")
    if monotonic is not None and not callable(monotonic):
        raise IdentityWorkerError("monotonic must be callable or None")
    if disk_free_bytes is not None and not callable(disk_free_bytes):
        raise IdentityWorkerError("disk_free_bytes must be callable or None")
    current_clock = clock if clock is not None else (lambda: int(time.time() * 1000))
    current_monotonic = monotonic if monotonic is not None else time.monotonic
    free_bytes_fn = (
        disk_free_bytes
        if disk_free_bytes is not None
        else (lambda: _default_disk_free_bytes(conn))
    )

    def sample_clock() -> int:
        try:
            sampled = current_clock()
        except Exception as exc:
            raise IdentityWorkerError("clock failed") from exc
        if isinstance(sampled, bool) or not isinstance(sampled, int):
            raise IdentityWorkerError("clock must return integer milliseconds")
        return sampled

    now_ms = sample_clock()
    deadline = current_monotonic() + cfg.max_elapsed_ms / 1000.0
    cached_skip_outcomes: list[IdentityWorkerOutcome] = []
    selected: list[tuple[str, _CandidateMetadata, _CachedObservation | None]] = []
    claims = 0
    candidate_backoff_until: int | None = None
    scan_stopped_reason: str | None = None

    def add_skip(item: IdentityWorkerOutcome) -> None:
        if len(cached_skip_outcomes) < cfg.batch_size:
            cached_skip_outcomes.append(item)

    try:
        for arxiv_id, version in _candidate_keys(conn):
            if len(selected) >= cfg.batch_size:
                break
            if current_monotonic() >= deadline:
                scan_stopped_reason = "elapsed_ceiling"
                break
            try:
                scan_free = int(free_bytes_fn())
            except Exception:
                scan_free = 0
            if scan_free < cfg.min_free_bytes:
                scan_stopped_reason = "disk_ceiling"
                break
            try:
                candidate = _load_verified_metadata(
                    conn, arxiv_id, version, as_of_ms=cfg.evidence_cutoff_ms
                )
            except IdentityWorkerError as exc:
                add_skip(
                    IdentityWorkerOutcome(
                        arxiv_id=arxiv_id,
                        version=version,
                        provider=PROVIDER_OPENALEX,
                        outcome=str(exc),
                        reason=str(exc),
                    )
                )
                continue
            attempt = get_identity_candidate_attempt(
                conn, PROVIDER_OPENALEX, arxiv_id, version, candidate.fingerprint
            )
            attempt_skip = None
            if attempt is not None:
                if attempt.terminal:
                    attempt_skip = "candidate_terminal"
                elif attempt.retry_at is not None and attempt.retry_at > now_ms:
                    attempt_skip = "candidate_backoff"
            if attempt_skip is not None:
                if attempt_skip == "candidate_backoff" and attempt.retry_at is not None:
                    if (
                        candidate_backoff_until is None
                        or attempt.retry_at < candidate_backoff_until
                    ):
                        candidate_backoff_until = int(attempt.retry_at)
                add_skip(
                    IdentityWorkerOutcome(
                        arxiv_id=candidate.arxiv_id,
                        version=candidate.version,
                        provider=PROVIDER_OPENALEX,
                        outcome=attempt_skip,
                        metadata_observation_fingerprint=candidate.fingerprint,
                        fetch_token=attempt.last_fetch_token or 0,
                        wait_until_ms=(
                            attempt.retry_at
                            if attempt_skip == "candidate_backoff"
                            else None
                        ),
                        reason=attempt_skip,
                    )
                )
                continue
            cached_observation = _load_cached_observation(
                conn,
                candidate,
                now_ms=now_ms,
                ttl_ms=cfg.ttl_ms,
                evidence_cutoff_ms=cfg.evidence_cutoff_ms,
            )
            resolution = _current_resolution(
                conn,
                candidate,
                registry_bundle,
                evidence_cutoff_ms=cfg.evidence_cutoff_ms,
            )
            if (
                resolution is not None
                and cached_observation is not None
                and (
                    (
                        cfg.evidence_cutoff_ms is not None
                        and cached_observation.observed_at > cfg.evidence_cutoff_ms
                    )
                    or now_ms - int(resolution["observed_at"]) <= cfg.ttl_ms
                )
            ):
                add_skip(
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=OPENALEX_STATUS_FOUND,
                        outcome_reason="cached_resolution",
                        http_status=None,
                        fetch_token=0,
                        observation_id=None,
                        resolution_id=int(resolution["resolution_id"]),
                        identity_status=str(resolution["identity_status"]),
                        pre_analysis_eligible=bool(
                            resolution["pre_analysis_eligible"]
                        ),
                        worker_outcome="cached_resolution",
                    )
                )
                continue
            selected.append((arxiv_id, candidate, cached_observation))
            claims += 1
    except sqlite3.Error as exc:
        raise IdentityWorkerError(f"database_error: {exc}") from exc

    outcomes: list[IdentityWorkerOutcome] = list(cached_skip_outcomes)
    requests_sent = 0
    attempts_used = 0
    observations_written = 0
    resolutions_written = 0
    candidates_failed_terminal = 0
    stopped_reason: str | None = scan_stopped_reason
    wait_until_ms: int | None = None
    status = "partial" if scan_stopped_reason else "completed"
    if (
        not selected
        and candidate_backoff_until is not None
        and scan_stopped_reason is None
    ):
        stopped_reason = "candidate_backoff"
        wait_until_ms = candidate_backoff_until
        status = "waiting"

    for _arxiv_id, candidate, cached_observation in selected:
        if current_monotonic() >= deadline:
            stopped_reason = "elapsed_ceiling"
            status = "partial"
            break
        try:
            free_bytes = int(free_bytes_fn())
        except Exception:
            free_bytes = 0
        if free_bytes < cfg.min_free_bytes:
            stopped_reason = "disk_ceiling"
            status = "partial"
            break
        if cached_observation is not None:
            outcome, written = _commit_cached_observation_resolution(
                conn,
                candidate=candidate,
                registry=registry_bundle,
                cached=cached_observation,
                config=cfg,
            )
            outcomes.append(outcome)
            resolutions_written += written
            if outcome.outcome == "stale_metadata":
                stopped_reason = outcome.outcome
                status = "partial"
                break
            continue
        try:
            canonical_base, canonical_version = _canonical_identity(
                candidate.arxiv_id, candidate.version
            )
            if (
                canonical_base != candidate.arxiv_id
                or canonical_version != candidate.version
            ):
                raise IdentityWorkerError("invalid_identifier")
            normalize_openalex_metadata_doi(candidate.metadata.doi)
        except (IdentityWorkerError, ValueError):
            invalid = OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_INVALID_IDENTIFIER,
                reason="invalid_identifier",
                received_at_ms=now_ms,
            )
            outcome, newly_terminal = _commit_candidate_specific_failure(
                conn,
                candidate=candidate,
                outcome=invalid,
                fetch_token=None,
                config=cfg,
                now_ms=now_ms,
                immediate_terminal=True,
            )
            outcomes.append(outcome)
            candidates_failed_terminal += int(newly_terminal)
            if outcome.outcome in ("stale_fenced", "commit_conflict"):
                stopped_reason = outcome.outcome
                status = "partial"
                break
            continue
        if attempts_used >= cfg.max_attempts:
            stopped_reason = "attempt_ceiling"
            status = "partial"
            break
        if requests_sent >= cfg.max_requests:
            stopped_reason = "request_ceiling"
            status = "partial"
            break
        now_ms = sample_clock()
        wait = identity_provider_wait_until(
            conn,
            PROVIDER_OPENALEX,
            now_ms,
            min_interval_ms=cfg.min_interval_ms,
        )
        if wait is not None and wait > now_ms:
            wait_until_ms = wait
            stopped_reason = "provider_wait"
            status = "waiting"
            outcomes.append(
                _outcome_from_parsed(
                    candidate,
                    outcome_status=OPENALEX_STATUS_FOUND,
                    outcome_reason="provider_wait",
                    http_status=None,
                    fetch_token=0,
                    observation_id=None,
                    resolution_id=None,
                    identity_status=None,
                    pre_analysis_eligible=None,
                    worker_outcome="provider_wait",
                )
            )
            break
        admission = admit_identity_provider_request(
            conn,
            provider=PROVIDER_OPENALEX,
            now_ms=now_ms,
            min_interval_ms=cfg.min_interval_ms,
            clock=sample_clock,
        )
        if admission.fetch_token is None:
            wait_until_ms = admission.wait_until_ms
            stopped_reason = "provider_wait"
            status = "waiting"
            outcomes.append(
                _outcome_from_parsed(
                    candidate,
                    outcome_status=OPENALEX_STATUS_FOUND,
                    outcome_reason="provider_wait",
                    http_status=None,
                    fetch_token=0,
                    observation_id=None,
                    resolution_id=None,
                    identity_status=None,
                    pre_analysis_eligible=None,
                    worker_outcome="provider_wait",
                )
            )
            break
        token = admission.fetch_token
        if admission.admitted_at_ms is not None:
            now_ms = admission.admitted_at_ms
        if current_monotonic() >= deadline:
            rollback_identity_provider_admission(
                conn, provider=PROVIDER_OPENALEX, admission=admission
            )
            stopped_reason = "elapsed_ceiling"
            status = "partial"
            break
        if conn.in_transaction:
            raise IdentityWorkerError("active_transaction")
        adapter, hop_counter = _candidate_adapter(
            transport=transport,
            config=cfg,
            clock=sample_clock,
            monotonic=current_monotonic,
            deadline=deadline,
            requests_remaining=max(0, cfg.max_requests - requests_sent),
            min_interval_ms=cfg.min_interval_ms,
            start_ms=now_ms,
            conn=conn,
            fetch_token=token,
        )
        try:
            fetch_outcome = fetch_with_resume(
                adapter,
                conn,
                provider=PROVIDER_OPENALEX,
                candidate=candidate,
                fetch_kwargs={
                    "fetch_token": token,
                    "revision": token,
                    "metadata_doi": candidate.metadata.doi,
                    "deadline_mono": deadline,
                    "clock": sample_clock,
                },
            )
        except Exception as exc:
            fetch_outcome = None
            import_error = IdentityWorkerError(f"adapter_error: {type(exc).__name__}")
            raise import_error
        if conn.in_transaction:
            raise IdentityWorkerError("active_transaction")
        actual_sent = int(fetch_outcome.sent_count)
        requests_sent += actual_sent
        if fetch_outcome.sent_count > 0:
            attempts_used += 1
        record_redirect_outcome(
            conn, PROVIDER_OPENALEX, candidate, fetch_outcome, actual_sent=actual_sent
        )
        if (
            actual_sent == 0
            and fetch_outcome.status == OPENALEX_STATUS_TIMEOUT
        ):
            rollback_identity_provider_admission(
                conn, provider=PROVIDER_OPENALEX, admission=admission
            )
            stopped_reason = fetch_outcome.reason or "elapsed_ceiling"
            status = "partial"
            outcomes.append(
                _outcome_from_parsed(
                    candidate,
                    outcome_status=OPENALEX_STATUS_TIMEOUT,
                    outcome_reason=stopped_reason,
                    http_status=fetch_outcome.http_status,
                    fetch_token=token,
                    observation_id=None,
                    resolution_id=None,
                    identity_status=None,
                    pre_analysis_eligible=None,
                    worker_outcome="timeout",
                )
            )
            break
        if fetch_outcome.status == OPENALEX_STATUS_INVALID_IDENTIFIER and actual_sent == 0:
            outcome, newly_terminal = _commit_candidate_specific_failure(
                conn,
                candidate=candidate,
                outcome=fetch_outcome,
                fetch_token=token,
                config=cfg,
                now_ms=now_ms,
                immediate_terminal=True,
            )
            outcomes.append(outcome)
            candidates_failed_terminal += int(newly_terminal)
            if outcome.outcome in ("stale_fenced", "commit_conflict"):
                stopped_reason = outcome.outcome
                status = "partial"
                break
            continue
        if fetch_outcome.status == OPENALEX_STATUS_CEILING_EXCEEDED:
            if actual_sent == 0:
                rollback_identity_provider_admission(
                    conn, provider=PROVIDER_OPENALEX, admission=admission
                )
                stopped_reason = fetch_outcome.reason or "ceiling_exceeded"
                status = "partial"
                outcomes.append(
                    _outcome_from_parsed(
                        candidate,
                        outcome_status=fetch_outcome.status,
                        outcome_reason=stopped_reason,
                        http_status=fetch_outcome.http_status,
                        fetch_token=token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="ceiling_exceeded",
                    )
                )
                break
            received_at = _received_at_or_fallback(fetch_outcome, now_ms)
            with write_tx(conn):
                commit_identity_provider_result(
                    conn,
                    provider=PROVIDER_OPENALEX,
                    fetch_token=token,
                    outcome="ceiling_exceeded",
                    received_at_ms=received_at,
                    success=True,
                )
            outcomes.append(
                _outcome_from_parsed(
                    candidate,
                    outcome_status=fetch_outcome.status,
                    outcome_reason=fetch_outcome.reason or "ceiling_exceeded",
                    http_status=fetch_outcome.http_status,
                    fetch_token=token,
                    observation_id=None,
                    resolution_id=None,
                    identity_status=None,
                    pre_analysis_eligible=None,
                    worker_outcome="ceiling_exceeded",
                )
            )
            stopped_reason = "ceiling_exceeded"
            status = "partial"
            break
        if fetch_outcome.status in _PARSED_OUTCOMES:
            outcome, _obs_id, _res_id, written = _commit_parsed_outcome(
                conn,
                candidate=candidate,
                registry=registry_bundle,
                outcome=fetch_outcome,
                fetch_token=token,
                config=cfg,
            )
            outcomes.append(outcome)
            if outcome.observation_id is not None and outcome.outcome in _WORKER_OUTCOME_ALIASES.values():
                observations_written += 1
            if outcome.resolution_id is not None and outcome.outcome in _WORKER_OUTCOME_ALIASES.values():
                resolutions_written += 1
            if outcome.outcome in ("stale_fenced", "stale_metadata", "commit_conflict"):
                stopped_reason = outcome.outcome
                status = "partial"
                break
            continue
        if _is_candidate_specific_failure(fetch_outcome):
            outcome, newly_terminal = _commit_candidate_specific_failure(
                conn,
                candidate=candidate,
                outcome=fetch_outcome,
                fetch_token=token,
                config=cfg,
                now_ms=now_ms,
                immediate_terminal=str(fetch_outcome.status)
                in (OPENALEX_STATUS_OVERSIZED, OPENALEX_STATUS_INVALID_IDENTIFIER),
            )
            outcomes.append(outcome)
            candidates_failed_terminal += int(newly_terminal)
            if outcome.outcome in ("stale_fenced", "commit_conflict"):
                stopped_reason = outcome.outcome
                status = "partial"
                break
            continue
        failure_outcome, newly_terminal = _commit_failure_outcome(
            conn,
            candidate=candidate,
            outcome=fetch_outcome,
            fetch_token=token,
            config=cfg,
            now_ms=now_ms,
            record_candidate=_is_transient_failure(fetch_outcome),
        )
        outcomes.append(failure_outcome)
        candidates_failed_terminal += int(newly_terminal)
        wait_until_ms = failure_outcome.wait_until_ms
        if failure_outcome.outcome in ("stale_fenced", "commit_conflict"):
            stopped_reason = failure_outcome.outcome
            status = "partial"
        else:
            stopped_reason = (
                "provider_wait"
                if wait_until_ms is not None and wait_until_ms > now_ms
                else "provider_failure"
            )
            status = "waiting" if stopped_reason == "provider_wait" else "partial"
        break

    return IdentityWorkerResult(
        ok=True,
        enabled=True,
        status=status,
        provider=PROVIDER_OPENALEX,
        outcomes=tuple(outcomes),
        claims=claims,
        requests_sent=requests_sent,
        attempts_used=attempts_used,
        observations_written=observations_written,
        resolutions_written=resolutions_written,
        candidates_failed_terminal=candidates_failed_terminal,
        stopped_reason=stopped_reason,
        wait_until_ms=wait_until_ms,
    )


def build_arg_parser() -> Any:
    import argparse

    parser = argparse.ArgumentParser(
        description="Run one bounded OpenAlex identity enrichment pass"
    )
    parser.add_argument("--once", action="store_true", help="Run one bounded pass")
    parser.add_argument(
        "--enabled",
        "--enable",
        dest="enabled",
        action="store_true",
        help="Explicitly enable identity enrichment",
    )
    parser.add_argument("--registry", default=None, help="Registry bundle directory")
    parser.add_argument("--db-path", default=None)
    parser.add_argument("--store-dir", default=None)
    parser.add_argument("--batch-size", type=int, default=None)
    parser.add_argument("--max-requests", type=int, default=None)
    parser.add_argument("--max-attempts", type=int, default=None)
    parser.add_argument("--max-elapsed-ms", type=int, default=None)
    parser.add_argument("--max-candidate-attempts", type=int, default=None)
    parser.add_argument("--ttl-ms", type=int, default=None)
    parser.add_argument("--now-ms", type=int, default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(list(argv) if argv is not None else None)
    try:
        config = IdentityWorkerConfig.from_env(
            enabled=True if args.enabled else None
        )
        overrides = {}
        for arg_name in (
            "batch_size",
            "max_requests",
            "max_attempts",
            "max_elapsed_ms",
            "max_candidate_attempts",
            "ttl_ms",
        ):
            value = getattr(args, arg_name)
            if value is not None:
                overrides[arg_name] = value
        if overrides:
            config = replace(config, **overrides)
        if not config.enabled:
            print(json.dumps(disabled_report(config), sort_keys=True))
            return 0
        registry_path = args.registry or os.environ.get("IDENTITY_ENRICHER_REGISTRY")
        if not registry_path:
            raise IdentityWorkerError("registry is required when enabled")
        store_dir = get_store_dir(args.store_dir)
        db_path = get_db_path(db_path=args.db_path, store_dir=store_dir)
        database = open_db_conn(db_path=db_path, store_dir=store_dir)
        try:
            clock = (lambda: int(args.now_ms)) if args.now_ms is not None else None
            result = run_identity_worker(
                database,
                registry_path,
                config=config,
                clock=clock,
            )
        finally:
            database.close()
        print(json.dumps(result.to_dict(), sort_keys=True))
        return 0 if result.ok else 1
    except (IdentityWorkerError, IdentityStorageError, ValueError) as exc:
        print(
            json.dumps(
                {"ok": False, "enabled": bool(args.enabled), "error": str(exc)},
                sort_keys=True,
            )
        )
        return 2


__all__ = [
    "DEFAULT_BASE_BACKOFF_MS",
    "DEFAULT_BATCH_SIZE",
    "DEFAULT_MAX_ATTEMPTS",
    "DEFAULT_MAX_BACKOFF_MS",
    "DEFAULT_MAX_ELAPSED_MS",
    "DEFAULT_MAX_REQUESTS",
    "DEFAULT_MIN_FREE_BYTES",
    "DEFAULT_MAX_CANDIDATE_ATTEMPTS",
    "DEFAULT_MIN_INTERVAL_MS",
    "DEFAULT_RATE_LIMIT_BACKOFF_MS",
    "DEFAULT_TTL_MS",
    "IDENTITY_ENRICHER_ENABLED_ENV",
    "IdentityWorkerConfig",
    "IdentityWorkerError",
    "IdentityWorkerOutcome",
    "IdentityWorkerResult",
    "disabled_report",
    "main",
    "run_identity_worker",
]


if __name__ == "__main__":
    raise SystemExit(main())
