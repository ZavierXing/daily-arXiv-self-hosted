"""Disabled-by-default standalone Semantic Scholar supplemental identity worker."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import time
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from acquisition.semantic_scholar import (
    DEFAULT_MAX_REDIRECTS,
    DEFAULT_TIMEOUT_MS,
    DEFAULT_TOTAL_TIMEOUT_MS,
    SemanticScholarCeilingCallbacks,
    SemanticScholarCeilingExceeded,
    SemanticScholarConfig,
    SemanticScholarIdentityAdapter,
)
from quality.authorization import (
    load_current_verified_metadata,
    load_current_verified_observations,
)
from quality.identity import pre_analysis_eligible
from quality.identity_models import (
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    PROVIDER_OPENALEX,
    PROVIDER_SEMANTIC_SCHOLAR,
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
from quality.identity_worker_payload import (
    IdentityWorkerError,
    _deserialize_semantic_scholar_observations,
    _serialize_semantic_scholar_observation,
)
from quality.models import MAX_PROVIDER_RESPONSE_BYTES
from quality.provider_spacing import (
    advance_request_spacing,
    default_disk_free_bytes as _default_disk_free_bytes,
    fetch_with_resume,
    record_redirect_outcome,
)
from quality.registry import RegistryBundle, load_registry_bundle
from quality.semantic_scholar import (
    S2_STATUS_AMBIGUOUS,
    S2_STATUS_AUTH_FAILURE,
    S2_STATUS_CEILING_EXCEEDED,
    S2_STATUS_HTTP_ERROR,
    S2_STATUS_INVALID_IDENTIFIER,
    S2_STATUS_MALFORMED,
    S2_STATUS_MISMATCHED,
    S2_STATUS_NETWORK_ERROR,
    S2_STATUS_NOT_FOUND,
    S2_STATUS_OVERSIZED,
    S2_STATUS_PARTIAL,
    S2_STATUS_RATE_LIMITED,
    S2_STATUS_REDIRECT_REJECTED,
    S2_STATUS_SERVER_ERROR,
    S2_STATUS_TIMEOUT,
    S2_STATUS_VERIFIED,
    S2_SUPPLEMENTAL_AMBIGUOUS,
    S2_SUPPLEMENTAL_ERROR,
    S2_SUPPLEMENTAL_NOT_FOUND,
    S2_SUPPLEMENTAL_RATE_LIMITED,
    S2_SUPPLEMENTAL_VERIFIED,
    SEMANTIC_SCHOLAR_SOURCE_VERSION,
    SemanticScholarIdentityOutcome,
    canonical_semantic_scholar_request_identity,
)
from storage.config import get_db_path, get_store_dir
from storage.db import conn as open_db_conn, write_tx
from storage.schema import dumps_json_strict, parse_arxiv_id_version

SEMANTIC_SCHOLAR_ENRICHER_ENABLED_ENV = "IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED"
IDENTITY_ENRICHER_ENABLED_ENV = "IDENTITY_ENRICHER_ENABLED"
DEFAULT_BATCH_SIZE = 20
DEFAULT_MAX_REQUESTS = 100
DEFAULT_MAX_ATTEMPTS = 100
DEFAULT_MAX_ELAPSED_MS = 15 * 60 * 1000
DEFAULT_MIN_FREE_BYTES = 512 * 1024 * 1024
DEFAULT_MIN_INTERVAL_MS = 3000
DEFAULT_BASE_BACKOFF_MS = 60_000
DEFAULT_MAX_BACKOFF_MS = 900_000
DEFAULT_RATE_LIMIT_BACKOFF_MS = 60_000
DEFAULT_MAX_CANDIDATE_ATTEMPTS = 3
DEFAULT_TTL_MS = 2_592_000_000
MAX_TTL_MS = 10**12
MAX_WORKER_BATCH_SIZE = 1000
MAX_WORKER_ELAPSED_MS = 24 * 60 * 60 * 1000
_MAX_CANDIDATES_FILE_BYTES = 4 * 1024 * 1024
_PARSED_OUTCOMES = frozenset(
    {
        S2_STATUS_VERIFIED,
        S2_STATUS_AMBIGUOUS,
        S2_STATUS_NOT_FOUND,
        S2_STATUS_MISMATCHED,
    }
)
from quality.semantic_scholar_worker_support import (
    _OUTCOME_ALIASES,
    _UNSET,
    SemanticScholarWorkerOutcome,
    _failure_mapping,
    _is_candidate_specific_failure,
    _is_transient_failure,
    _outcome_from_s2,
    _received_at_or_fallback,
    _resolution_evidence_fingerprint,
)


class SemanticScholarWorkerError(ValueError):
    """Raised for invalid semantic scholar worker configuration or inputs."""


@dataclass(frozen=True)
class SemanticScholarWorkerConfig:
    enabled: bool = False
    source_version: str = SEMANTIC_SCHOLAR_SOURCE_VERSION
    min_interval_ms: int = DEFAULT_MIN_INTERVAL_MS
    timeout_ms: int = DEFAULT_TIMEOUT_MS
    total_timeout_ms: int = DEFAULT_TOTAL_TIMEOUT_MS
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES
    max_redirects: int = DEFAULT_MAX_REDIRECTS
    max_candidate_attempts: int = DEFAULT_MAX_CANDIDATE_ATTEMPTS
    max_requests: int = DEFAULT_MAX_REQUESTS
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    batch_size: int = DEFAULT_BATCH_SIZE
    ttl_ms: int = DEFAULT_TTL_MS
    base_backoff_ms: int = DEFAULT_BASE_BACKOFF_MS
    max_backoff_ms: int = DEFAULT_MAX_BACKOFF_MS
    rate_limit_backoff_ms: int = DEFAULT_RATE_LIMIT_BACKOFF_MS
    max_elapsed_ms: int = DEFAULT_MAX_ELAPSED_MS
    min_free_bytes: int = DEFAULT_MIN_FREE_BYTES
    evidence_cutoff_ms: int | None = None
    api_key: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.enabled, bool):
            raise SemanticScholarWorkerError("enabled must be boolean")
        if not isinstance(self.source_version, str) or not self.source_version.strip():
            raise SemanticScholarWorkerError("source_version must be a non-empty string")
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
                raise SemanticScholarWorkerError(f"{name} must be an integer")
            if value < minimum or value > maximum:
                raise SemanticScholarWorkerError(f"{name} out of range")
        if self.max_backoff_ms < self.base_backoff_ms:
            raise SemanticScholarWorkerError("max_backoff_ms must be >= base_backoff_ms")
        if self.evidence_cutoff_ms is not None and (
            isinstance(self.evidence_cutoff_ms, bool)
            or not isinstance(self.evidence_cutoff_ms, int)
        ):
            raise SemanticScholarWorkerError("evidence_cutoff_ms must be an integer or None")
        if self.api_key is not None:
            if not isinstance(self.api_key, str) or "\r" in self.api_key or "\n" in self.api_key:
                raise SemanticScholarWorkerError("api_key is invalid")
            normalized = self.api_key.strip() or None
            if normalized != self.api_key:
                object.__setattr__(self, "api_key", normalized)

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        enabled: bool | None = None,
    ) -> "SemanticScholarWorkerConfig":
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
            raise SemanticScholarWorkerError(f"{name} must be boolean")

        def parse_int(name: str, default: int) -> int:
            raw = env.get(name)
            if raw is None or not str(raw).strip():
                return default
            if not re.fullmatch(r"[0-9]+", str(raw).strip()):
                raise SemanticScholarWorkerError(f"{name} must be a non-negative integer")
            return int(str(raw).strip())

        semantic_enabled = parse_bool(SEMANTIC_SCHOLAR_ENRICHER_ENABLED_ENV, False)
        master_raw = env.get(IDENTITY_ENRICHER_ENABLED_ENV)
        master_enabled = True
        if master_raw is not None and str(master_raw).strip():
            master_enabled = parse_bool(IDENTITY_ENRICHER_ENABLED_ENV, True)
        if enabled is not None:
            resolved_enabled = bool(enabled) and master_enabled
        else:
            resolved_enabled = semantic_enabled and master_enabled
        cutoff_raw = env.get("IDENTITY_ENRICHER_EVIDENCE_CUTOFF_MS")
        if cutoff_raw is None or not str(cutoff_raw).strip():
            cutoff: int | None = None
        elif re.fullmatch(r"[0-9]+", str(cutoff_raw).strip()):
            cutoff = int(str(cutoff_raw).strip())
        else:
            raise SemanticScholarWorkerError(
                "IDENTITY_ENRICHER_EVIDENCE_CUTOFF_MS must be a non-negative integer"
            )
        return cls(
            enabled=resolved_enabled,
            min_interval_ms=parse_int(
                "SEMANTIC_SCHOLAR_MIN_INTERVAL_MS", DEFAULT_MIN_INTERVAL_MS
            ),
            timeout_ms=parse_int("SEMANTIC_SCHOLAR_TIMEOUT_MS", DEFAULT_TIMEOUT_MS),
            total_timeout_ms=parse_int(
                "SEMANTIC_SCHOLAR_TOTAL_TIMEOUT_MS", DEFAULT_TOTAL_TIMEOUT_MS
            ),
            max_response_bytes=parse_int(
                "SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES", MAX_PROVIDER_RESPONSE_BYTES
            ),
            max_redirects=parse_int(
                "SEMANTIC_SCHOLAR_MAX_REDIRECTS", DEFAULT_MAX_REDIRECTS
            ),
            max_candidate_attempts=parse_int(
                "SEMANTIC_SCHOLAR_MAX_ATTEMPTS", DEFAULT_MAX_CANDIDATE_ATTEMPTS
            ),
            max_requests=parse_int(
                "SEMANTIC_SCHOLAR_RUN_BUDGET", DEFAULT_MAX_REQUESTS
            ),
            max_attempts=parse_int(
                "SEMANTIC_SCHOLAR_MAX_RUN_ATTEMPTS", DEFAULT_MAX_ATTEMPTS
            ),
            batch_size=parse_int(
                "IDENTITY_ENRICHER_BATCH_SIZE", DEFAULT_BATCH_SIZE
            ),
            ttl_ms=parse_int("IDENTITY_ENRICHER_TTL_MS", DEFAULT_TTL_MS),
            base_backoff_ms=parse_int(
                "SEMANTIC_SCHOLAR_BASE_BACKOFF_MS", DEFAULT_BASE_BACKOFF_MS
            ),
            max_backoff_ms=parse_int(
                "SEMANTIC_SCHOLAR_MAX_BACKOFF_MS", DEFAULT_MAX_BACKOFF_MS
            ),
            rate_limit_backoff_ms=parse_int(
                "SEMANTIC_SCHOLAR_RATE_LIMIT_BACKOFF_MS",
                DEFAULT_RATE_LIMIT_BACKOFF_MS,
            ),
            max_elapsed_ms=parse_int(
                "SEMANTIC_SCHOLAR_MAX_ELAPSED_MS", DEFAULT_MAX_ELAPSED_MS
            ),
            min_free_bytes=parse_int(
                "SEMANTIC_SCHOLAR_MIN_FREE_BYTES", DEFAULT_MIN_FREE_BYTES
            ),
            evidence_cutoff_ms=cutoff,
            api_key=env.get("SEMANTIC_SCHOLAR_API_KEY"),
        )


@dataclass(frozen=True)
class SemanticScholarWorkerResult:
    ok: bool
    enabled: bool
    status: str
    provider: str
    outcomes: tuple[SemanticScholarWorkerOutcome, ...] = ()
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


def disabled_report(config: SemanticScholarWorkerConfig | None = None) -> dict[str, Any]:
    cfg = config if config is not None else SemanticScholarWorkerConfig()
    return SemanticScholarWorkerResult(
        ok=True,
        enabled=False,
        status="disabled",
        provider=PROVIDER_SEMANTIC_SCHOLAR,
    ).to_dict()


@dataclass(frozen=True)
class _CandidateMetadata:
    metadata: PaperMetadata
    fingerprint: str
    arxiv_id: str
    version: int


@dataclass(frozen=True)
class _CachedSemanticScholar:
    observation_id: int
    observed_at: int
    fetch_token: int
    source_version: str
    outcome_status: str
    outcome_reason: str | None
    observations: tuple[WorkObservation, ...]
    audit: Mapping[str, Any]
    payload: Mapping[str, Any]


class _S2CommitAbort(Exception):
    def __init__(self, outcome: SemanticScholarWorkerOutcome):
        super().__init__(outcome.outcome)
        self.outcome = outcome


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


def _candidate_metadata(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    as_of_ms: int | None = None,
) -> _CandidateMetadata | None:
    try:
        metadata = load_current_verified_metadata(
            conn, arxiv_id, version, as_of_ms=as_of_ms
        )
    except (IdentityContractError, TypeError, ValueError):
        return None
    if metadata is None:
        return None
    try:
        fingerprint = metadata_observation_fingerprint(metadata)
    except (IdentityContractError, TypeError, ValueError):
        return None
    return _CandidateMetadata(
        metadata=metadata,
        fingerprint=fingerprint,
        arxiv_id=metadata.arxiv_id,
        version=metadata.version,
    )


def _parse_candidate_spec(value: Any) -> tuple[str, int]:
    if isinstance(value, (tuple, list)) and len(value) == 2:
        raw_id, raw_version = value
        if isinstance(raw_version, bool):
            raise SemanticScholarWorkerError("invalid_candidate")
        try:
            version = int(raw_version)
        except (TypeError, ValueError) as exc:
            raise SemanticScholarWorkerError("invalid_candidate") from exc
        if str(version) != str(raw_version).strip() and not isinstance(raw_version, int):
            raise SemanticScholarWorkerError("invalid_candidate")
        try:
            return canonical_semantic_scholar_request_identity(raw_id, version)
        except IdentityContractError as exc:
            raise SemanticScholarWorkerError("invalid_candidate") from exc
    if isinstance(value, Mapping):
        raw_id = value.get("arxiv_id", value.get("id"))
        raw_version = value.get("version", 1)
        return _parse_candidate_spec((raw_id, raw_version))
    if not isinstance(value, str):
        raise SemanticScholarWorkerError("invalid_candidate")
    text = value.strip()
    if not text:
        raise SemanticScholarWorkerError("invalid_candidate")
    if ":" in text:
        raw_id, suffix = text.rsplit(":", 1)
        suffix = suffix.strip()
        if suffix[:1] in ("v", "V"):
            suffix = suffix[1:]
        if not suffix.isdigit():
            raise SemanticScholarWorkerError("invalid_candidate")
        version = int(suffix)
        try:
            return canonical_semantic_scholar_request_identity(raw_id, version)
        except IdentityContractError as exc:
            raise SemanticScholarWorkerError("invalid_candidate") from exc
    base, parsed_version, has_explicit = parse_arxiv_id_version(text)
    version = parsed_version if has_explicit else 1
    try:
        return canonical_semantic_scholar_request_identity(base, version)
    except IdentityContractError as exc:
        raise SemanticScholarWorkerError("invalid_candidate") from exc


def _normalize_candidates(
    candidates: Iterable[Any], batch_size: int
) -> list[tuple[str, int]]:
    if candidates is None:
        return []
    if isinstance(candidates, (str, bytes, bytearray)):
        raise SemanticScholarWorkerError("candidates must be an iterable of candidates")
    try:
        iterator = iter(candidates)
    except TypeError as exc:
        raise SemanticScholarWorkerError("candidates must be iterable") from exc
    del batch_size
    seen: set[tuple[str, int]] = set()
    result: list[tuple[str, int]] = []
    for item in iterator:
        key = _parse_candidate_spec(item)
        if key in seen:
            continue
        seen.add(key)
        result.append(key)
    return result


def _payload_for_outcome(
    candidate: _CandidateMetadata,
    outcome: SemanticScholarIdentityOutcome,
    *,
    observed_at: int,
    attempts: int,
) -> dict[str, Any]:
    observations = [
        _serialize_semantic_scholar_observation(
            observation,
            expected_arxiv_id=candidate.arxiv_id,
            expected_version=candidate.version,
        )
        for observation in tuple(outcome.observations)
    ]
    return {
        "payload_version": 1,
        "provider": PROVIDER_SEMANTIC_SCHOLAR,
        "metadata_observation_fingerprint": candidate.fingerprint,
        "metadata_observation_id": candidate.metadata.observation_id,
        "requested_arxiv_id": candidate.arxiv_id,
        "requested_version": candidate.version,
        "outcome_status": outcome.status,
        "outcome_reason": outcome.reason,
        "semantic_scholar": {
            "status": outcome.status,
            "paper_id": outcome.paper_id,
            "author_ids": list(outcome.author_ids),
            "affiliations": list(outcome.affiliations),
            "venue": outcome.venue,
            "publication_venue": outcome.publication_venue,
            "attempts": int(attempts),
            "observed_at_ms": int(observed_at),
        },
        "observations": observations,
    }


def _load_cached_observation(
    conn: sqlite3.Connection,
    candidate: _CandidateMetadata,
    *,
    now_ms: int,
    ttl_ms: int,
    evidence_cutoff_ms: int | None = None,
) -> _CachedSemanticScholar | None:
    sql = """SELECT observation_id, fetch_token, observed_at, source_version,
                  identity_provenance, normalized_payload_json
           FROM quality_identity_observations
           WHERE arxiv_id=? AND version=? AND provider=?"""
    params: list[object] = [
        candidate.arxiv_id,
        candidate.version,
        PROVIDER_SEMANTIC_SCHOLAR,
    ]
    if evidence_cutoff_ms is not None:
        sql += " AND observed_at <= ?"
        params.append(int(evidence_cutoff_ms))
    sql += " ORDER BY fetch_token DESC, observation_id DESC LIMIT 1"
    row = conn.execute(sql, tuple(params)).fetchone()
    if row is None or now_ms - int(row["observed_at"]) > ttl_ms:
        return None
    if row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return None
    try:
        payload = _strict_json_loads(str(row["normalized_payload_json"]))
    except (TypeError, ValueError, RecursionError):
        return None
    if not isinstance(payload, Mapping):
        return None
    if payload.get("metadata_observation_fingerprint") != candidate.fingerprint:
        return None
    if payload.get("metadata_observation_id") != candidate.metadata.observation_id:
        return None
    outcome_status = payload.get("outcome_status")
    if outcome_status not in (
        S2_STATUS_VERIFIED,
        S2_STATUS_AMBIGUOUS,
        S2_STATUS_NOT_FOUND,
        S2_STATUS_MISMATCHED,
    ):
        return None
    try:
        observations = _deserialize_semantic_scholar_observations(
            payload,
            row_id=int(row["observation_id"]),
            row_observed_at=int(row["observed_at"]),
            row_fetch_token=int(row["fetch_token"]),
            row_source_version=str(row["source_version"]),
            row_provenance=str(row["identity_provenance"]),
            expected_arxiv_id=candidate.arxiv_id,
            expected_version=candidate.version,
        )
    except (IdentityWorkerError, TypeError, ValueError, RecursionError):
        return None
    audit = payload.get("semantic_scholar")
    if not isinstance(audit, Mapping):
        return None
    outcome_reason = payload.get("outcome_reason")
    return _CachedSemanticScholar(
        observation_id=int(row["observation_id"]),
        observed_at=int(row["observed_at"]),
        fetch_token=int(row["fetch_token"]),
        source_version=str(row["source_version"]),
        outcome_status=str(outcome_status),
        outcome_reason=outcome_reason if isinstance(outcome_reason, str) else None,
        observations=tuple(observations),
        audit=audit,
        payload=payload,
    )


def _current_resolution(
    conn: sqlite3.Connection,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    *,
    evidence_cutoff_ms: int | None,
) -> sqlite3.Row | None:
    return conn.execute(
        """SELECT resolution_id, resolution_fingerprint, identity_status,
                  pre_analysis_eligible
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
           ORDER BY resolution_id DESC LIMIT 1""",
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


def _record_resolution_for_combined(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    observations: Sequence[WorkObservation],
    observed_at: int,
    evidence_cutoff_ms: int | None,
    trigger_observation_id: int | str | None = None,
) -> tuple[int, Any, bool]:
    eligibility = pre_analysis_eligible(
        candidate.metadata,
        registry,
        tuple(observations),
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    existing = _current_resolution(
        conn, candidate, registry, evidence_cutoff_ms=evidence_cutoff_ms
    )
    if (
        existing is not None
        and existing["resolution_fingerprint"] == eligibility.resolution_fingerprint
        and int(existing["pre_analysis_eligible"]) == int(eligibility.eligible)
    ):
        return int(existing["resolution_id"]), eligibility, False
    resolution_observed_at = (
        observed_at
        if evidence_cutoff_ms is None or observed_at <= evidence_cutoff_ms
        else evidence_cutoff_ms
    )
    evidence_fp = _resolution_evidence_fingerprint(
        eligibility,
        candidate.fingerprint,
        resolution_observed_at,
        trigger_observation_id=trigger_observation_id,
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
    return resolution_id, eligibility, True


def _commit_parsed_outcome(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    outcome: SemanticScholarIdentityOutcome,
    fetch_token: int,
    config: SemanticScholarWorkerConfig,
    attempts: int,
) -> tuple[SemanticScholarWorkerOutcome, int, int]:
    received_at = outcome.received_at_ms
    if isinstance(received_at, bool) or not isinstance(received_at, int):
        received_at = int(time.time() * 1000)
    payload = _payload_for_outcome(
        candidate,
        outcome,
        observed_at=received_at,
        attempts=attempts,
    )
    payload_json = dumps_json_strict(payload)
    status = str(outcome.status)

    def fail(
        outcome_reason: str,
        *,
        worker_outcome: str | None = None,
        rejected: bool = True,
        **extra: Any,
    ):
        return _outcome_from_s2(
            candidate,
            outcome_status=status,
            outcome_reason=outcome_reason,
            http_status=outcome.http_status,
            fetch_token=fetch_token,
            observation_id=extra.get("observation_id"),
            resolution_id=extra.get("resolution_id"),
            identity_status=extra.get("identity_status"),
            pre_analysis_eligible=extra.get("pre_analysis_eligible"),
            worker_outcome=worker_outcome,
            supplemental_status=(
                S2_SUPPLEMENTAL_ERROR if rejected else _UNSET
            ),
        )

    try:
        with write_tx(conn):
            state = get_identity_provider_state(conn, PROVIDER_SEMANTIC_SCHOLAR)
            if state is None or state.revision > fetch_token:
                return fail("stale_fenced", worker_outcome="stale_fenced"), 0, 0
            newer = conn.execute(
                """SELECT MAX(fetch_token) AS token
                   FROM quality_identity_observations
                   WHERE arxiv_id=? AND version=? AND provider=?""",
                (candidate.arxiv_id, candidate.version, PROVIDER_SEMANTIC_SCHOLAR),
            ).fetchone()
            if (
                newer is not None
                and newer["token"] is not None
                and int(newer["token"]) > fetch_token
            ):
                return fail("stale_fenced", worker_outcome="stale_fenced"), 0, 0
            existing_obs = conn.execute(
                """SELECT * FROM quality_identity_observations
                   WHERE arxiv_id=? AND version=? AND provider=?
                     AND fetch_token=?""",
                (
                    candidate.arxiv_id,
                    candidate.version,
                    PROVIDER_SEMANTIC_SCHOLAR,
                    fetch_token,
                ),
            ).fetchone()
            if existing_obs is not None:
                existing_obs_id = int(existing_obs["observation_id"])
                if (
                    existing_obs["identity_provenance"]
                    != IDENTITY_PROVENANCE_VERIFIED_EXACT
                    or existing_obs["normalized_payload_json"] != payload_json
                ):
                    return (
                        fail(
                            "conflicting_observation_replay",
                            worker_outcome="commit_conflict",
                            observation_id=existing_obs_id,
                        ),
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
                    fail(
                        "duplicate_replay",
                        worker_outcome="duplicate_replay",
                        rejected=False,
                        observation_id=existing_obs_id,
                        resolution_id=(
                            None
                            if existing_resolution is None
                            else int(existing_resolution["resolution_id"])
                        ),
                        identity_status=(
                            None
                            if existing_resolution is None
                            else str(existing_resolution["identity_status"])
                        ),
                        pre_analysis_eligible=(
                            None
                            if existing_resolution is None
                            else bool(existing_resolution["pre_analysis_eligible"])
                        ),
                    ),
                    0,
                    0,
                )
            current_metadata = _candidate_metadata(
                conn,
                candidate.arxiv_id,
                candidate.version,
                as_of_ms=config.evidence_cutoff_ms,
            )
            if (
                current_metadata is None
                or current_metadata.fingerprint != candidate.fingerprint
            ):
                commit = commit_identity_provider_result(
                    conn,
                    provider=PROVIDER_SEMANTIC_SCHOLAR,
                    fetch_token=fetch_token,
                    outcome="stale_metadata",
                    received_at_ms=received_at,
                    success=True,
                )
                worker_status = (
                    "stale_fenced" if commit.stale or commit.conflict else "stale_metadata"
                )
                return (
                    fail(
                        "metadata_changed_during_fetch",
                        worker_outcome=worker_status,
                    ),
                    0,
                    0,
                )
            obs_id = record_identity_observation(
                conn,
                arxiv_id=candidate.arxiv_id,
                version=candidate.version,
                provider=PROVIDER_SEMANTIC_SCHOLAR,
                fetch_token=fetch_token,
                observed_at=received_at,
                source=PROVIDER_SEMANTIC_SCHOLAR,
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
            _deserialize_semantic_scholar_observations(
                payload,
                row_id=obs_id,
                row_observed_at=int(row["observed_at"]),
                row_fetch_token=int(row["fetch_token"]),
                row_source_version=str(row["source_version"]),
                row_provenance=str(row["identity_provenance"]),
                expected_arxiv_id=candidate.arxiv_id,
                expected_version=candidate.version,
            )
            resolution_id = None
            eligibility = None
            wrote = False
            combined = load_current_verified_observations(
                conn,
                candidate.metadata,
                candidate.fingerprint,
                as_of_ms=config.evidence_cutoff_ms,
            )
            if combined is not None and any(
                observation.provider == PROVIDER_OPENALEX
                for observation in combined
            ):
                resolution_id, eligibility, wrote = _record_resolution_for_combined(
                    conn,
                    candidate=candidate,
                    registry=registry,
                    observations=combined,
                    observed_at=received_at,
                    evidence_cutoff_ms=config.evidence_cutoff_ms,
                    trigger_observation_id=obs_id,
                )
            commit = commit_identity_provider_result(
                conn,
                provider=PROVIDER_SEMANTIC_SCHOLAR,
                fetch_token=fetch_token,
                outcome=status,
                received_at_ms=received_at,
                success=True,
            )
            identity_status = (
                eligibility.identity.identity_status
                if eligibility is not None
                else None
            )
            eligible = eligibility.eligible if eligibility is not None else None
            if commit.stale or commit.conflict:
                raise _S2CommitAbort(
                    fail(
                        "provider_state_fenced",
                        worker_outcome="stale_fenced",
                        observation_id=obs_id,
                        resolution_id=resolution_id,
                        identity_status=identity_status,
                        pre_analysis_eligible=eligible,
                    )
                )
            omitted_outcome = (
                status in (S2_STATUS_NOT_FOUND, S2_STATUS_MISMATCHED)
                and not wrote
            )
            return (
                _outcome_from_s2(
                    candidate,
                    outcome_status=status,
                    outcome_reason=outcome.reason,
                    http_status=outcome.http_status,
                    fetch_token=fetch_token,
                    observation_id=obs_id,
                    resolution_id=None if omitted_outcome else resolution_id,
                    identity_status=None if omitted_outcome else identity_status,
                    pre_analysis_eligible=None if omitted_outcome else eligible,
                    paper_id=outcome.paper_id,
                ),
                1,
                1 if wrote else 0,
            )
    except _S2CommitAbort as exc:
        return exc.outcome, 0, 0
    except (IdentityStorageError, IdentityContractError, IdentityWorkerError) as exc:
        return (
            fail(
                getattr(exc, "code", "commit_failed"),
                worker_outcome="commit_conflict",
            ),
            0,
            0,
        )


def _commit_cached_observation(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    registry: RegistryBundle,
    cached: _CachedSemanticScholar,
    config: SemanticScholarWorkerConfig,
) -> tuple[SemanticScholarWorkerOutcome, int]:
    audit = cached.audit
    raw_paper_id = audit.get("paper_id")
    paper_id = raw_paper_id if isinstance(raw_paper_id, str) else None

    def result(
        outcome_reason: str | None,
        *,
        worker_outcome: str = "cached_observation",
        rejected: bool = False,
        **extra: Any,
    ) -> SemanticScholarWorkerOutcome:
        return _outcome_from_s2(
            candidate,
            outcome_status=cached.outcome_status,
            outcome_reason=outcome_reason,
            http_status=None,
            fetch_token=cached.fetch_token,
            observation_id=cached.observation_id,
            resolution_id=extra.get("resolution_id"),
            identity_status=extra.get("identity_status"),
            pre_analysis_eligible=extra.get("pre_analysis_eligible"),
            worker_outcome=worker_outcome,
            supplemental_status=S2_SUPPLEMENTAL_ERROR if rejected else _UNSET,
            paper_id=paper_id,
        )

    try:
        with write_tx(conn):
            current_metadata = _candidate_metadata(
                conn,
                candidate.arxiv_id,
                candidate.version,
                as_of_ms=config.evidence_cutoff_ms,
            )
            if (
                current_metadata is None
                or current_metadata.fingerprint != candidate.fingerprint
            ):
                return (
                    result(
                        "metadata_changed_before_reuse",
                        worker_outcome="stale_metadata",
                        rejected=True,
                    ),
                    0,
                )
            combined = load_current_verified_observations(
                conn,
                candidate.metadata,
                candidate.fingerprint,
                as_of_ms=config.evidence_cutoff_ms,
            )
            resolution_id = None
            eligibility = None
            wrote = False
            if combined is not None and any(
                observation.provider == PROVIDER_OPENALEX for observation in combined
            ):
                resolution_id, eligibility, wrote = _record_resolution_for_combined(
                    conn,
                    candidate=candidate,
                    registry=registry,
                    observations=combined,
                    observed_at=cached.observed_at,
                    evidence_cutoff_ms=config.evidence_cutoff_ms,
                    trigger_observation_id=cached.observation_id,
                )
            if resolution_id is None or eligibility is None:
                return result(cached.outcome_reason), 0
            if (
                cached.outcome_status in (S2_STATUS_NOT_FOUND, S2_STATUS_MISMATCHED)
                and not wrote
            ):
                return result(cached.outcome_reason), 0
            return (
                result(
                    cached.outcome_reason,
                    resolution_id=resolution_id,
                    identity_status=eligibility.identity.identity_status,
                    pre_analysis_eligible=eligibility.eligible,
                ),
                1 if wrote else 0,
            )
    except (IdentityStorageError, IdentityContractError, IdentityWorkerError) as exc:
        return (
            result(
                getattr(exc, "code", "commit_failed"),
                worker_outcome="commit_conflict",
                rejected=True,
            ),
            0,
        )


def _commit_candidate_specific_failure(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    outcome: Any,
    fetch_token: int | None,
    config: SemanticScholarWorkerConfig,
    now_ms: int,
    immediate_terminal: bool,
    prior_attempts: int,
) -> tuple[SemanticScholarWorkerOutcome, bool]:
    mapped, retryable, error_class, retry_after_ms = _failure_mapping(outcome)
    received_at = _received_at_or_fallback(outcome, now_ms)
    status = str(outcome.status)

    def fail(
        reason: str,
        *,
        worker_outcome: str,
        include_failure_fields: bool = False,
    ) -> SemanticScholarWorkerOutcome:
        return _outcome_from_s2(
            candidate,
            outcome_status=status,
            outcome_reason=reason,
            http_status=outcome.http_status,
            fetch_token=fetch_token,
            observation_id=None,
            resolution_id=None,
            identity_status=None,
            pre_analysis_eligible=None,
            worker_outcome=worker_outcome,
            retryable=retryable if include_failure_fields else False,
            retry_after_ms=retry_after_ms if include_failure_fields else None,
            error_class=error_class if include_failure_fields else None,
        )

    try:
        with write_tx(conn):
            prior = get_identity_candidate_attempt(
                conn,
                PROVIDER_SEMANTIC_SCHOLAR,
                candidate.arxiv_id,
                candidate.version,
                candidate.fingerprint,
            )
            prior_terminal = bool(prior.terminal) if prior is not None else False
            attempts_before = int(prior.attempts) if prior is not None else 0
            newly_terminal = False
            if prior_terminal:
                worker_outcome = "candidate_terminal"
            else:
                terminal = bool(
                    immediate_terminal
                    or attempts_before + 1 >= config.max_candidate_attempts
                )
                attempt = record_identity_candidate_failure(
                    conn,
                    PROVIDER_SEMANTIC_SCHOLAR,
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
                newly_terminal = bool(attempt.terminal) and not prior_terminal
                worker_outcome = (
                    "candidate_terminal" if attempt.terminal else "candidate_failed"
                )
            if fetch_token is not None:
                commit = commit_identity_provider_result(
                    conn,
                    provider=PROVIDER_SEMANTIC_SCHOLAR,
                    fetch_token=fetch_token,
                    outcome=mapped,
                    received_at_ms=received_at,
                    success=True,
                )
                if commit.stale or commit.conflict:
                    raise _S2CommitAbort(
                        fail("stale_fenced", worker_outcome="stale_fenced")
                    )
            return (
                fail(
                    mapped,
                    worker_outcome=worker_outcome,
                    include_failure_fields=True,
                ),
                newly_terminal,
            )
    except _S2CommitAbort as exc:
        return exc.outcome, False
    except (IdentityStorageError, IdentityContractError) as exc:
        return (
            fail(
                getattr(exc, "code", "commit_failed"),
                worker_outcome="commit_conflict",
            ),
            False,
        )


def _commit_provider_failure(
    conn: sqlite3.Connection,
    *,
    candidate: _CandidateMetadata,
    outcome: Any,
    fetch_token: int,
    config: SemanticScholarWorkerConfig,
    now_ms: int,
    record_candidate: bool,
    prior_attempts: int,
) -> tuple[SemanticScholarWorkerOutcome, bool]:
    mapped, retryable, error_class, retry_after_ms = _failure_mapping(outcome)
    received_at = _received_at_or_fallback(outcome, now_ms)
    status = str(outcome.status)

    def fail(
        reason: str,
        *,
        worker_outcome: str | None = None,
        wait_until_ms: int | None = None,
        commit_error_class: str | None = None,
        include_failure_fields: bool = False,
    ) -> SemanticScholarWorkerOutcome:
        return _outcome_from_s2(
            candidate,
            outcome_status=status,
            outcome_reason=reason,
            http_status=outcome.http_status,
            fetch_token=fetch_token,
            observation_id=None,
            resolution_id=None,
            identity_status=None,
            pre_analysis_eligible=None,
            worker_outcome=worker_outcome,
            retryable=retryable if include_failure_fields else False,
            retry_after_ms=retry_after_ms if include_failure_fields else None,
            wait_until_ms=wait_until_ms,
            error_class=commit_error_class,
            paper_id=getattr(outcome, "paper_id", None)
            if include_failure_fields
            else None,
        )

    try:
        with write_tx(conn):
            rate_limit_backoff_ms = config.rate_limit_backoff_ms
            if status == S2_STATUS_RATE_LIMITED and (
                retry_after_ms is None or retry_after_ms <= 0
            ):
                state = get_identity_provider_state(
                    conn, PROVIDER_SEMANTIC_SCHOLAR
                )
                failures = state.consecutive_failures if state is not None else 0
                multiplier = 1 if failures == 0 else 5 if failures == 1 else 15
                rate_limit_backoff_ms = min(
                    config.max_backoff_ms,
                    config.rate_limit_backoff_ms * multiplier,
                )
            commit = commit_identity_provider_result(
                conn,
                provider=PROVIDER_SEMANTIC_SCHOLAR,
                fetch_token=fetch_token,
                outcome=mapped,
                received_at_ms=received_at,
                success=False,
                retry_after_ms=retry_after_ms,
                error_class=error_class,
                base_backoff_ms=config.base_backoff_ms,
                max_backoff_ms=config.max_backoff_ms,
                rate_limit_backoff_ms=rate_limit_backoff_ms,
            )
            if commit.stale or commit.conflict:
                return (
                    fail("stale_fenced", worker_outcome="stale_fenced"),
                    False,
                )
            newly_terminal = False
            if record_candidate:
                prior = get_identity_candidate_attempt(
                    conn,
                    PROVIDER_SEMANTIC_SCHOLAR,
                    candidate.arxiv_id,
                    candidate.version,
                    candidate.fingerprint,
                )
                prior_terminal = bool(prior.terminal) if prior is not None else False
                attempts_before = int(prior.attempts) if prior is not None else 0
                if not prior_terminal:
                    attempt = record_identity_candidate_failure(
                        conn,
                        PROVIDER_SEMANTIC_SCHOLAR,
                        candidate.arxiv_id,
                        candidate.version,
                        candidate.fingerprint,
                        fetch_token=fetch_token,
                        outcome=mapped,
                        error_class=commit.error_class or error_class,
                        now_ms=now_ms,
                        terminal=attempts_before + 1
                        >= config.max_candidate_attempts,
                        retry_at=commit.wait_until_ms,
                    )
                    newly_terminal = bool(attempt.terminal) and not prior_terminal
            return (
                fail(
                    outcome.reason,
                    wait_until_ms=commit.wait_until_ms,
                    commit_error_class=commit.error_class,
                    include_failure_fields=True,
                ),
                newly_terminal,
            )
    except (IdentityStorageError, IdentityContractError) as exc:
        return (
            fail(
                getattr(exc, "code", "commit_failed"),
                worker_outcome="commit_conflict",
            ),
            False,
        )


def _candidate_adapter(
    *,
    transport: Any,
    config: SemanticScholarWorkerConfig,
    clock: Callable[[], int],
    monotonic: Callable[[], float],
    deadline: float,
    requests_remaining: int,
    min_interval_ms: int = 0,
    start_ms: int | None = None,
    conn: sqlite3.Connection | None = None,
    fetch_token: int | None = None,
) -> tuple[SemanticScholarIdentityAdapter, dict[str, int]]:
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
                raise SemanticScholarCeilingExceeded("provider_interval")
            if conn is not None and fetch_token is not None:
                if not touch_identity_provider_request_time(
                    conn, PROVIDER_SEMANTIC_SCHOLAR, fetch_token, current
                ):
                    raise SemanticScholarCeilingExceeded("provider_state_fenced")
            spacing["last_ms"] = current
        hop_counter["count"] += 1
        return True

    def remaining_elapsed_ms() -> int:
        remaining = int((deadline - monotonic()) * 1000)
        return remaining if remaining > 0 else 0

    callbacks = SemanticScholarCeilingCallbacks(
        before_request=before_request,
        remaining_elapsed_ms=remaining_elapsed_ms,
    )
    adapter = SemanticScholarIdentityAdapter(
        transport=transport,
        config=SemanticScholarConfig(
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


def run_semantic_scholar_worker(
    conn: sqlite3.Connection | None,
    registry: RegistryBundle | str | os.PathLike[str],
    *,
    candidates: Iterable[Any] = (),
    config: SemanticScholarWorkerConfig | None = None,
    transport: Any = None,
    clock: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    free_bytes_fn: Callable[[], int] | None = None,
) -> SemanticScholarWorkerResult:
    """Run one bounded explicit-candidate Semantic Scholar enrichment pass."""
    cfg = config if config is not None else SemanticScholarWorkerConfig()
    if not cfg.enabled:
        return SemanticScholarWorkerResult(
            ok=True,
            enabled=False,
            status="disabled",
            provider=PROVIDER_SEMANTIC_SCHOLAR,
        )
    if not isinstance(conn, sqlite3.Connection):
        raise SemanticScholarWorkerError("conn must be sqlite3.Connection")
    if conn.in_transaction:
        raise SemanticScholarWorkerError("active_transaction")
    if isinstance(registry, RegistryBundle):
        registry_bundle = registry
    else:
        try:
            registry_bundle = load_registry_bundle(Path(registry))
        except Exception as exc:
            raise SemanticScholarWorkerError(f"invalid_registry: {exc}") from exc
    if clock is not None and not callable(clock):
        raise SemanticScholarWorkerError("clock must be callable or None")
    if monotonic is not None and not callable(monotonic):
        raise SemanticScholarWorkerError("monotonic must be callable or None")
    if free_bytes_fn is not None and not callable(free_bytes_fn):
        raise SemanticScholarWorkerError("free_bytes_fn must be callable or None")
    normalized_candidates = _normalize_candidates(candidates, cfg.batch_size)
    if not normalized_candidates:
        return SemanticScholarWorkerResult(
            ok=True,
            enabled=True,
            status="completed",
            provider=PROVIDER_SEMANTIC_SCHOLAR,
        )
    current_clock = clock if clock is not None else (lambda: int(time.time() * 1000))
    current_monotonic = monotonic if monotonic is not None else time.monotonic
    free_bytes = (
        free_bytes_fn
        if free_bytes_fn is not None
        else (lambda: _default_disk_free_bytes(conn))
    )
    def sample_clock() -> int:
        try:
            sampled = current_clock()
        except Exception as exc:
            raise SemanticScholarWorkerError("clock failed") from exc
        if isinstance(sampled, bool) or not isinstance(sampled, int):
            raise SemanticScholarWorkerError(
                "clock must return integer milliseconds"
            )
        return sampled

    now_ms = sample_clock()
    deadline = current_monotonic() + cfg.max_elapsed_ms / 1000.0
    outcomes: list[SemanticScholarWorkerOutcome] = []
    claims = 0
    requests_sent = 0
    attempts_used = 0
    observations_written = 0
    resolutions_written = 0
    candidates_failed_terminal = 0
    stopped_reason: str | None = None
    wait_until_ms: int | None = None
    status = "completed"
    had_failure = False
    candidate_backoff_until: int | None = None

    def ceiling_stop() -> str | None:
        if current_monotonic() >= deadline:
            return "elapsed_ceiling"
        try:
            free = int(free_bytes())
        except Exception:
            free = 0
        if free < cfg.min_free_bytes:
            return "disk_ceiling"
        return None

    for arxiv_id, version in normalized_candidates:
        now_ms = sample_clock()
        ceiling = ceiling_stop()
        if ceiling is not None:
            stopped_reason = ceiling
            status = "partial"
            break
        candidate = _candidate_metadata(
            conn, arxiv_id, version, as_of_ms=cfg.evidence_cutoff_ms
        )
        if candidate is None:
            outcomes.append(
                SemanticScholarWorkerOutcome(
                    arxiv_id=arxiv_id,
                    version=version,
                    provider=PROVIDER_SEMANTIC_SCHOLAR,
                    outcome="metadata_unavailable",
                    reason="metadata_unavailable",
                )
            )
            continue
        prior = get_identity_candidate_attempt(
            conn,
            PROVIDER_SEMANTIC_SCHOLAR,
            candidate.arxiv_id,
            candidate.version,
            candidate.fingerprint,
        )
        if prior is not None:
            if prior.terminal:
                outcomes.append(
                    _outcome_from_s2(
                        candidate,
                        outcome_status=str(prior.last_outcome or "candidate_terminal"),
                        outcome_reason="candidate_terminal",
                        http_status=None,
                        fetch_token=prior.last_fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="candidate_terminal",
                        error_class=prior.last_error_class,
                    )
                )
                continue
            if prior.retry_at is not None and prior.retry_at > now_ms:
                if (
                    candidate_backoff_until is None
                    or prior.retry_at < candidate_backoff_until
                ):
                    candidate_backoff_until = int(prior.retry_at)
                outcomes.append(
                    _outcome_from_s2(
                        candidate,
                        outcome_status=str(prior.last_outcome or "candidate_backoff"),
                        outcome_reason="candidate_backoff",
                        http_status=None,
                        fetch_token=prior.last_fetch_token,
                        observation_id=None,
                        resolution_id=None,
                        identity_status=None,
                        pre_analysis_eligible=None,
                        worker_outcome="candidate_backoff",
                        wait_until_ms=int(prior.retry_at),
                        error_class=prior.last_error_class,
                    )
                )
                continue
        cached = _load_cached_observation(
            conn,
            candidate,
            now_ms=now_ms,
            ttl_ms=cfg.ttl_ms,
            evidence_cutoff_ms=cfg.evidence_cutoff_ms,
        )
        if cached is not None:
            ceiling = ceiling_stop()
            if ceiling is not None:
                stopped_reason = ceiling
                status = "partial"
                break
            cached_outcome, wrote_resolution = _commit_cached_observation(
                conn,
                candidate=candidate,
                registry=registry_bundle,
                cached=cached,
                config=cfg,
            )
            outcomes.append(cached_outcome)
            resolutions_written += wrote_resolution
            if cached_outcome.outcome == "stale_metadata":
                stopped_reason = "stale_metadata"
                status = "partial"
                break
            continue
        if claims >= cfg.batch_size:
            break
        claims += 1
        prior_attempts = int(prior.attempts) if prior is not None else 0
        if attempts_used >= cfg.max_attempts:
            stopped_reason = "attempt_ceiling"
            status = "partial"
            break
        if requests_sent >= cfg.max_requests:
            stopped_reason = "request_ceiling"
            status = "partial"
            break
        provider_state = get_identity_provider_state(
            conn, PROVIDER_SEMANTIC_SCHOLAR
        )
        wait_supplemental_status = (
            S2_SUPPLEMENTAL_RATE_LIMITED
            if provider_state is not None
            and provider_state.last_outcome == "rate_limited"
            else None
        )
        wait = identity_provider_wait_until(
            conn,
            PROVIDER_SEMANTIC_SCHOLAR,
            now_ms,
            min_interval_ms=cfg.min_interval_ms,
        )
        if wait is not None and wait > now_ms:
            wait_until_ms = wait
            stopped_reason = "provider_wait"
            status = "waiting"
            outcomes.append(
                _outcome_from_s2(
                    candidate,
                    outcome_status=S2_STATUS_RATE_LIMITED,
                    supplemental_status=wait_supplemental_status,
                    outcome_reason="provider_wait",
                    http_status=None,
                    fetch_token=None,
                    observation_id=None,
                    resolution_id=None,
                    identity_status=None,
                    pre_analysis_eligible=None,
                    worker_outcome="provider_wait",
                    wait_until_ms=wait,
                )
            )
            break
        admission = admit_identity_provider_request(
            conn,
            provider=PROVIDER_SEMANTIC_SCHOLAR,
            now_ms=now_ms,
            min_interval_ms=cfg.min_interval_ms,
        )
        if admission.fetch_token is None:
            wait_until_ms = admission.wait_until_ms
            stopped_reason = "provider_wait"
            status = "waiting"
            outcomes.append(
                _outcome_from_s2(
                    candidate,
                    outcome_status=S2_STATUS_RATE_LIMITED,
                    supplemental_status=wait_supplemental_status,
                    outcome_reason="provider_wait",
                    http_status=None,
                    fetch_token=None,
                    observation_id=None,
                    resolution_id=None,
                    identity_status=None,
                    pre_analysis_eligible=None,
                    worker_outcome="provider_wait",
                    wait_until_ms=wait_until_ms,
                )
            )
            break
        token = admission.fetch_token
        if current_monotonic() >= deadline:
            rollback_identity_provider_admission(
                conn, provider=PROVIDER_SEMANTIC_SCHOLAR, admission=admission
            )
            stopped_reason = "elapsed_ceiling"
            status = "partial"
            break
        if conn.in_transaction:
            raise SemanticScholarWorkerError("active_transaction")
        adapter, _hop_counter = _candidate_adapter(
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
                provider=PROVIDER_SEMANTIC_SCHOLAR,
                candidate=candidate,
                fetch_kwargs={
                    "fetch_token": token,
                    "revision": token,
                    "deadline_mono": deadline,
                    "clock": sample_clock,
                },
            )
        except Exception as exc:
            raise SemanticScholarWorkerError(
                f"adapter_error: {type(exc).__name__}"
            ) from exc
        if conn.in_transaction:
            raise SemanticScholarWorkerError("active_transaction")
        actual_sent = int(fetch_outcome.sent_count)
        requests_sent += actual_sent
        if fetch_outcome.sent_count > 0:
            attempts_used += 1
        record_redirect_outcome(
            conn,
            PROVIDER_SEMANTIC_SCHOLAR,
            candidate,
            fetch_outcome,
            actual_sent=actual_sent,
        )
        if actual_sent == 0 and fetch_outcome.status == S2_STATUS_TIMEOUT:
            rollback_identity_provider_admission(
                conn, provider=PROVIDER_SEMANTIC_SCHOLAR, admission=admission
            )
            stopped_reason = fetch_outcome.reason or "elapsed_ceiling"
            status = "partial"
            outcomes.append(
                _outcome_from_s2(
                    candidate,
                    outcome_status=fetch_outcome.status,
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
        if fetch_outcome.status == S2_STATUS_CEILING_EXCEEDED:
            if actual_sent == 0:
                rollback_identity_provider_admission(
                    conn, provider=PROVIDER_SEMANTIC_SCHOLAR, admission=admission
                )
                stopped_reason = fetch_outcome.reason or "ceiling_exceeded"
                status = "partial"
                outcomes.append(
                    _outcome_from_s2(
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
                    provider=PROVIDER_SEMANTIC_SCHOLAR,
                    fetch_token=token,
                    outcome="ceiling_exceeded",
                    received_at_ms=received_at,
                    success=True,
                )
            outcomes.append(
                _outcome_from_s2(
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
            outcome, obs_written, res_written = _commit_parsed_outcome(
                conn,
                candidate=candidate,
                registry=registry_bundle,
                outcome=fetch_outcome,
                fetch_token=token,
                config=cfg,
                attempts=prior_attempts + 1,
            )
            outcomes.append(outcome)
            observations_written += obs_written
            resolutions_written += res_written
            if outcome.outcome in (
                "stale_fenced",
                "stale_metadata",
                "commit_conflict",
                "duplicate_replay",
            ):
                if outcome.outcome != "duplicate_replay":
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
                in (S2_STATUS_OVERSIZED, S2_STATUS_INVALID_IDENTIFIER),
                prior_attempts=prior_attempts,
            )
            outcomes.append(outcome)
            candidates_failed_terminal += int(newly_terminal)
            had_failure = True
            if outcome.outcome in ("stale_fenced", "commit_conflict"):
                stopped_reason = outcome.outcome
                status = "partial"
                break
            continue
        failure_outcome, newly_terminal = _commit_provider_failure(
            conn,
            candidate=candidate,
            outcome=fetch_outcome,
            fetch_token=token,
            config=cfg,
            now_ms=now_ms,
            record_candidate=_is_transient_failure(fetch_outcome),
            prior_attempts=prior_attempts,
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

    if status == "completed" and had_failure:
        status = "partial"
        stopped_reason = stopped_reason or "candidate_failure"
    if not claims and not outcomes and candidate_backoff_until is not None:
        status = "waiting"
        stopped_reason = "candidate_backoff"
        wait_until_ms = candidate_backoff_until
    elif status == "completed" and candidate_backoff_until is not None and claims == 0:
        status = "waiting"
        stopped_reason = "candidate_backoff"
        wait_until_ms = candidate_backoff_until

    return SemanticScholarWorkerResult(
        ok=True,
        enabled=True,
        status=status,
        provider=PROVIDER_SEMANTIC_SCHOLAR,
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


def _load_candidates_file(path: str | os.PathLike[str]) -> list[Any]:
    candidate_path = Path(path)
    try:
        if not candidate_path.is_file():
            raise SemanticScholarWorkerError("candidates file does not exist")
        raw_bytes = candidate_path.read_bytes()
    except OSError as exc:
        raise SemanticScholarWorkerError("candidates file is unreadable") from exc
    if len(raw_bytes) > _MAX_CANDIDATES_FILE_BYTES:
        raise SemanticScholarWorkerError("candidates file is too large")
    try:
        text = raw_bytes.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise SemanticScholarWorkerError("candidates file is not UTF-8") from exc
    stripped = text.strip()
    if not stripped:
        return []
    if stripped.startswith("["):
        try:
            loaded = json.loads(stripped)
        except (ValueError, TypeError) as exc:
            raise SemanticScholarWorkerError("candidates file is invalid JSON") from exc
        if not isinstance(loaded, list):
            raise SemanticScholarWorkerError("candidates file must contain a list")
        return loaded
    out: list[Any] = []
    for line in text.splitlines():
        item = line.strip()
        if not item:
            continue
        if item[0] not in '{["':
            out.append(item)
            continue
        try:
            parsed = json.loads(item)
        except (ValueError, TypeError):
            out.append(item)
            continue
        if isinstance(parsed, (str, list, dict)):
            out.append(parsed)
        else:
            raise SemanticScholarWorkerError("candidates file entry is invalid")
    return out


def build_arg_parser() -> Any:
    import argparse

    parser = argparse.ArgumentParser(
        description="Run one bounded Semantic Scholar supplemental enrichment pass"
    )
    parser.add_argument("--once", action="store_true", help="Run one bounded pass")
    parser.add_argument(
        "--enabled",
        "--enable",
        dest="enabled",
        action="store_true",
        help="Explicitly enable Semantic Scholar supplemental enrichment",
    )
    parser.add_argument("--registry", default=None, help="Registry bundle directory")
    parser.add_argument("--db-path", default=None)
    parser.add_argument("--store-dir", default=None)
    parser.add_argument(
        "--candidate",
        action="append",
        default=[],
        help="Explicit candidate id[:vN] (repeatable)",
    )
    parser.add_argument("--candidates-file", default=None)
    for flag, dest in (
        ("--batch-size", "batch_size"),
        ("--max-requests", "max_requests"),
        ("--max-attempts", "max_attempts"),
        ("--max-elapsed-ms", "max_elapsed_ms"),
        ("--max-candidate-attempts", "max_candidate_attempts"),
        ("--ttl-ms", "ttl_ms"),
        ("--min-interval-ms", "min_interval_ms"),
        ("--timeout-ms", "timeout_ms"),
        ("--total-timeout-ms", "total_timeout_ms"),
        ("--max-response-bytes", "max_response_bytes"),
        ("--max-redirects", "max_redirects"),
    ):
        parser.add_argument(flag, dest=dest, type=int, default=None)
    parser.add_argument("--now-ms", type=int, default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(list(argv) if argv is not None else None)
    try:
        config = SemanticScholarWorkerConfig.from_env(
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
            "min_interval_ms",
            "timeout_ms",
            "total_timeout_ms",
            "max_response_bytes",
            "max_redirects",
        ):
            value = getattr(args, arg_name)
            if value is not None:
                overrides[arg_name] = value
        if overrides:
            config = replace(config, **overrides)
        if not config.enabled:
            print(
                json.dumps(
                    disabled_report(config),
                    sort_keys=True,
                )
            )
            return 0
        registry_path = args.registry or os.environ.get("IDENTITY_ENRICHER_REGISTRY")
        if not registry_path:
            raise SemanticScholarWorkerError("registry is required when enabled")
        candidates: list[Any] = list(args.candidate or [])
        if args.candidates_file:
            candidates.extend(_load_candidates_file(args.candidates_file))
        normalized_candidates = _normalize_candidates(candidates, config.batch_size)
        store_dir = get_store_dir(args.store_dir)
        db_path = get_db_path(db_path=args.db_path, store_dir=store_dir)
        database = open_db_conn(db_path=db_path, store_dir=store_dir)
        try:
            clock = (lambda: int(args.now_ms)) if args.now_ms is not None else None
            result = run_semantic_scholar_worker(
                database,
                registry_path,
                candidates=normalized_candidates,
                config=config,
                clock=clock,
            )
        finally:
            database.close()
        print(json.dumps(result.to_dict(), sort_keys=True))
        return 0 if result.ok else 1
    except (
        SemanticScholarWorkerError,
        IdentityWorkerError,
        IdentityStorageError,
        ValueError,
    ) as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "enabled": bool(args.enabled),
                    "error": str(exc),
                },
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
    "DEFAULT_MAX_CANDIDATE_ATTEMPTS",
    "DEFAULT_MIN_FREE_BYTES",
    "DEFAULT_MIN_INTERVAL_MS",
    "DEFAULT_RATE_LIMIT_BACKOFF_MS",
    "DEFAULT_TTL_MS",
    "IDENTITY_ENRICHER_ENABLED_ENV",
    "SEMANTIC_SCHOLAR_ENRICHER_ENABLED_ENV",
    "SemanticScholarWorkerConfig",
    "SemanticScholarWorkerError",
    "SemanticScholarWorkerOutcome",
    "SemanticScholarWorkerResult",
    "disabled_report",
    "main",
    "run_semantic_scholar_worker",
]


if __name__ == "__main__":
    raise SystemExit(main())
