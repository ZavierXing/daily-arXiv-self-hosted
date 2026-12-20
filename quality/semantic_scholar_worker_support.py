"""Pure outcome helpers for the standalone Semantic Scholar worker."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Any

from quality.identity_models import PROVIDER_SEMANTIC_SCHOLAR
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
)

_UNSET = object()

_OUTCOME_ALIASES = {
    S2_STATUS_VERIFIED: "verified",
    S2_STATUS_AMBIGUOUS: "ambiguous",
    S2_STATUS_NOT_FOUND: "not_found",
    S2_STATUS_MISMATCHED: "mismatched",
    S2_STATUS_RATE_LIMITED: "rate_limited",
    S2_STATUS_AUTH_FAILURE: "authorization_failure",
    S2_STATUS_TIMEOUT: "timeout",
    S2_STATUS_NETWORK_ERROR: "network_error",
    S2_STATUS_SERVER_ERROR: "server_error",
    S2_STATUS_HTTP_ERROR: "http_error",
    S2_STATUS_MALFORMED: "malformed",
    S2_STATUS_OVERSIZED: "oversized",
    S2_STATUS_REDIRECT_REJECTED: "redirect_rejected",
    S2_STATUS_INVALID_IDENTIFIER: "invalid_identifier",
    S2_STATUS_PARTIAL: "partial",
    S2_STATUS_CEILING_EXCEEDED: "ceiling_exceeded",
}

_SUPPLEMENTAL_STATUS_BY_OUTCOME = {
    S2_STATUS_VERIFIED: S2_SUPPLEMENTAL_VERIFIED,
    S2_STATUS_AMBIGUOUS: S2_SUPPLEMENTAL_AMBIGUOUS,
    S2_STATUS_NOT_FOUND: S2_SUPPLEMENTAL_NOT_FOUND,
    S2_STATUS_MISMATCHED: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_RATE_LIMITED: S2_SUPPLEMENTAL_RATE_LIMITED,
    S2_STATUS_AUTH_FAILURE: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_TIMEOUT: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_NETWORK_ERROR: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_SERVER_ERROR: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_HTTP_ERROR: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_MALFORMED: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_OVERSIZED: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_REDIRECT_REJECTED: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_INVALID_IDENTIFIER: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_CEILING_EXCEEDED: S2_SUPPLEMENTAL_ERROR,
    S2_STATUS_PARTIAL: S2_SUPPLEMENTAL_ERROR,
}


@dataclass(frozen=True)
class SemanticScholarWorkerOutcome:
    arxiv_id: str
    version: int
    provider: str
    outcome: str
    supplemental_status: str | None = None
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
    paper_id: str | None = None


def _outcome_from_s2(
    candidate: Any,
    *,
    outcome_status: str,
    outcome_reason: str | None,
    http_status: int | None,
    fetch_token: int | None,
    observation_id: int | None,
    resolution_id: int | None,
    identity_status: str | None,
    pre_analysis_eligible: bool | None,
    worker_outcome: str | None = None,
    supplemental_status: Any = _UNSET,
    retryable: bool = False,
    retry_after_ms: int | None = None,
    wait_until_ms: int | None = None,
    error_class: str | None = None,
    paper_id: str | None = None,
) -> SemanticScholarWorkerOutcome:
    return SemanticScholarWorkerOutcome(
        arxiv_id=candidate.arxiv_id,
        version=candidate.version,
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        outcome=worker_outcome or _OUTCOME_ALIASES.get(outcome_status, outcome_status),
        supplemental_status=(
            _SUPPLEMENTAL_STATUS_BY_OUTCOME.get(
                outcome_status, S2_SUPPLEMENTAL_ERROR
            )
            if supplemental_status is _UNSET
            else supplemental_status
        ),
        metadata_observation_fingerprint=candidate.fingerprint,
        fetch_token=fetch_token,
        observation_id=observation_id,
        resolution_id=resolution_id,
        identity_status=identity_status,
        pre_analysis_eligible=pre_analysis_eligible,
        http_status=http_status,
        retryable=retryable,
        retry_after_ms=retry_after_ms,
        wait_until_ms=wait_until_ms,
        error_class=error_class,
        reason=outcome_reason,
        paper_id=paper_id,
    )


def _failure_mapping(outcome: Any) -> tuple[str, bool, str, int | None]:
    status = str(outcome.status)
    mapped = _OUTCOME_ALIASES.get(status, status)
    if status == S2_STATUS_RATE_LIMITED:
        return mapped, True, mapped, outcome.retry_after_ms
    if status == S2_STATUS_AUTH_FAILURE:
        return "authorization_failure", False, "authorization_failure", None
    if status in (
        S2_STATUS_TIMEOUT,
        S2_STATUS_NETWORK_ERROR,
        S2_STATUS_SERVER_ERROR,
    ):
        return mapped, True, mapped, outcome.retry_after_ms
    return mapped, bool(outcome.retryable), mapped, outcome.retry_after_ms


def _resolution_evidence_fingerprint(
    eligibility: Any,
    metadata_fingerprint: str,
    observed_at: int,
    *,
    trigger_observation_id: int | str | None = None,
    latest_resolution_id: int | None = None,
) -> str:
    payload = {
        "resolution_fingerprint": eligibility.resolution_fingerprint,
        "metadata_observation_fingerprint": metadata_fingerprint,
        "observed_at": observed_at,
        "trigger_observation_id": trigger_observation_id,
    }
    if latest_resolution_id is not None:
        payload["latest_resolution_id"] = int(latest_resolution_id)
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def _received_at_or_fallback(outcome: Any, now_ms: int) -> int:
    received_at = outcome.received_at_ms
    if isinstance(received_at, bool) or not isinstance(received_at, int):
        return int(time.time() * 1000) if now_ms is None else now_ms
    return received_at


def _is_candidate_specific_failure(outcome: Any) -> bool:
    return str(outcome.status) in (
        S2_STATUS_MALFORMED,
        S2_STATUS_OVERSIZED,
        S2_STATUS_REDIRECT_REJECTED,
        S2_STATUS_INVALID_IDENTIFIER,
        S2_STATUS_PARTIAL,
        S2_STATUS_HTTP_ERROR,
    )


def _is_transient_failure(outcome: Any) -> bool:
    return str(outcome.status) in (
        S2_STATUS_TIMEOUT,
        S2_STATUS_NETWORK_ERROR,
        S2_STATUS_SERVER_ERROR,
    )
