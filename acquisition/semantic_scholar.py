"""Offline-testable Semantic Scholar exact-ID lookup transport."""

from __future__ import annotations

import http.client  # exposed for offline sender fixtures/monkeypatching
import os
import socket
import time  # noqa: F401 - exposed for monotonic monkeypatching in fixtures
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.models import (
    MAX_PROVIDER_RESPONSE_BYTES,
    PROVIDER_MALFORMED,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.outcomes import (
    ProviderResponse,
    SourceOutcome,
    classify_semantic_scholar_response,
    semantic_scholar_lookup_path,
    strict_normalize_arxiv_id,
)
from quality.storage import (
    CommitResult,
    allocate_fetch_token,
    commit_citation_outcome,
    provider_wait_until,
)
from storage.db import write_tx

from acquisition.admission import SendRefused
from acquisition.budget import ProviderBudget
from acquisition.transport import (
    HttpRequest,
    HttpResponse,
    Transport,
    bounded_response_headers,
    https_transport,
    response_text_prefix,
    response_wire_size,
)

SEMANTIC_SCHOLAR_HOST = "api.semanticscholar.org"
SEMANTIC_SCHOLAR_PORT = 443
SEMANTIC_SCHOLAR_API_KEY_HEADER = "x-api-key"
DEFAULT_TIMEOUT_MS = 10_000
DEFAULT_RUN_BUDGET = 100


def _epoch_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class SemanticScholarConfig:
    api_key: str | None = field(default=None, repr=False)
    timeout_ms: int = DEFAULT_TIMEOUT_MS
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES
    run_budget: int = DEFAULT_RUN_BUDGET
    source_version: str = "semantic_scholar_graph_v1"

    def __post_init__(self) -> None:
        if isinstance(self.timeout_ms, bool) or not isinstance(self.timeout_ms, int):
            raise ValueError("timeout_ms must be a positive integer")
        if self.timeout_ms <= 0:
            raise ValueError("timeout_ms must be a positive integer")
        if isinstance(self.max_response_bytes, bool) or not isinstance(
            self.max_response_bytes, int
        ):
            raise ValueError("max_response_bytes must be a positive integer")
        if self.max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be a positive integer")
        if isinstance(self.run_budget, bool) or not isinstance(self.run_budget, int):
            raise ValueError("run_budget must be a non-negative integer")
        if self.run_budget < 0:
            raise ValueError("run_budget must be a non-negative integer")
        if self.api_key is not None:
            if not isinstance(self.api_key, str):
                raise ValueError("api_key must be a string or None")
            stripped = self.api_key.strip()
            object.__setattr__(self, "api_key", stripped or None)
        if not isinstance(self.source_version, str) or not self.source_version.strip():
            raise ValueError("source_version must be a non-empty string")

    @classmethod
    def from_env(
        cls, environ: Mapping[str, str] | None = None
    ) -> "SemanticScholarConfig":
        env = os.environ if environ is None else environ

        def parse_int(name: str, default: int) -> int:
            raw = env.get(name, "").strip()
            if not raw:
                return default
            try:
                return int(raw)
            except ValueError as exc:
                raise ValueError(f"{name} must be an integer") from exc

        raw_key = env.get("SEMANTIC_SCHOLAR_API_KEY", "").strip()
        return cls(
            api_key=raw_key or None,
            timeout_ms=parse_int("SEMANTIC_SCHOLAR_TIMEOUT_MS", DEFAULT_TIMEOUT_MS),
            max_response_bytes=parse_int(
                "SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES",
                MAX_PROVIDER_RESPONSE_BYTES,
            ),
            run_budget=parse_int("SEMANTIC_SCHOLAR_RUN_BUDGET", DEFAULT_RUN_BUDGET),
        )


def default_https_transport(
    request: HttpRequest,
    timeout_ms: int,
    *,
    max_response_bytes: int | None = None,
    monotonic: Callable[[], float] | None = None,
) -> HttpResponse:
    """Bounded stdlib HTTPS send restricted to the Semantic Scholar API host."""
    return https_transport(
        request,
        timeout_ms,
        allowed_host=SEMANTIC_SCHOLAR_HOST,
        allowed_port=SEMANTIC_SCHOLAR_PORT,
        max_response_bytes=max_response_bytes,
        monotonic=monotonic,
    )


@dataclass(frozen=True)
class SemanticScholarFetchResult:
    arxiv_id: str | None
    status: str
    sent: bool
    fetch_token: int | None = None
    source_outcome: SourceOutcome | None = None
    commit_result: CommitResult | None = None
    wait_until: int | None = None
    received_at_ms: int | None = None

    @property
    def outcome(self) -> str | None:
        return self.source_outcome.outcome if self.source_outcome is not None else None

    @property
    def accepted(self) -> bool:
        return bool(self.commit_result is not None and self.commit_result.accepted)


def _normalize_transport_result(
    raw: Any, *, max_response_bytes: int, base: str
) -> tuple[ProviderResponse | None, SourceOutcome | None]:
    if isinstance(raw, ProviderResponse):
        if raw.error_class or raw.status is None:
            return raw, None
        raw = HttpResponse(
            status=raw.status,
            headers=raw.headers,
            body=raw.body,
            text=raw.text,
        )
    if not isinstance(raw, HttpResponse):
        return ProviderResponse(status=None, error_class="network_error"), None
    headers = bounded_response_headers(raw.headers)
    if raw.error_class:
        return (
            ProviderResponse(
                status=raw.status,
                headers=headers,
                error_class=raw.error_class,
            ),
            None,
        )
    size = response_wire_size(raw)
    if size is None or size > max_response_bytes:
        if raw.status == 200:
            return (
                None,
                SourceOutcome(
                    outcome=PROVIDER_MALFORMED,
                    category="protocol_failure",
                    reason="response_too_large",
                    requested_arxiv_id=base,
                    http_status=raw.status,
                ),
            )
        # Preserve status and bounded headers for status-driven classifications;
        # a bounded text prefix is needed only for diagnostics such as 403 quota.
        return (
            ProviderResponse(
                status=raw.status,
                headers=headers,
                text=response_text_prefix(raw, max_response_bytes),
            ),
            None,
        )
    return (
        ProviderResponse(
            status=raw.status,
            headers=headers,
            body=raw.body if raw.text is None else None,
            text=raw.text,
        ),
        None,
    )


class SemanticScholarAdapter:
    def __init__(
        self,
        *,
        transport: Transport | None = None,
        config: SemanticScholarConfig | None = None,
        budget: ProviderBudget | None = None,
        policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.config = config if config is not None else SemanticScholarConfig.from_env()
        self.transport: Transport = (
            transport if transport is not None else default_https_transport
        )
        self.budget = (
            budget
            if budget is not None
            else ProviderBudget(self.config.run_budget)
        )
        self.policy = policy
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable or None")
        self.clock = clock if clock is not None else _epoch_ms

    def fetch(
        self,
        conn: Any,
        arxiv_id: str,
        *,
        now_ms: int,
        clock: Callable[[], int] | None = None,
        preauthorized_token: int | None = None,
        commit: bool = True,
        deadline_mono: float | None = None,
        monotonic: Callable[[], float] | None = None,
        admission: Callable[[float], int] | None = None,
        refund: Callable[[int], Any] | None = None,
    ) -> SemanticScholarFetchResult:
        base = strict_normalize_arxiv_id(arxiv_id)
        if base is None:
            return SemanticScholarFetchResult(
                arxiv_id=None,
                status="invalid_identifier",
                sent=False,
            )
        if admission is not None and not callable(admission):
            raise ValueError("admission must be callable or None")
        if refund is not None and not callable(refund):
            raise ValueError("refund must be callable or None")
        if admission is not None and preauthorized_token is not None:
            raise ValueError("admission and preauthorized_token are mutually exclusive")
        if admission is not None and commit:
            raise ValueError("admission requires commit=False")
        if admission is None and conn.in_transaction:
            return SemanticScholarFetchResult(
                arxiv_id=base,
                status="skipped_active_transaction",
                sent=False,
            )
        if preauthorized_token is not None and (
            isinstance(preauthorized_token, bool)
            or not isinstance(preauthorized_token, int)
            or preauthorized_token <= 0
        ):
            raise ValueError("preauthorized_token must be a positive integer or None")
        if not isinstance(commit, bool):
            raise ValueError("commit must be a boolean")
        try:
            path = semantic_scholar_lookup_path(base)
        except ValueError:
            return SemanticScholarFetchResult(
                arxiv_id=None,
                status="invalid_identifier",
                sent=False,
            )
        headers: dict[str, str] = {}
        if self.config.api_key:
            headers[SEMANTIC_SCHOLAR_API_KEY_HEADER] = self.config.api_key
        effective_limit = min(
            self.config.max_response_bytes, MAX_PROVIDER_RESPONSE_BYTES
        )
        request = HttpRequest(
            method="GET",
            scheme="https",
            host=SEMANTIC_SCHOLAR_HOST,
            port=SEMANTIC_SCHOLAR_PORT,
            path=path,
            headers=headers,
            max_response_bytes=effective_limit,
        )

        token: int | None = None
        if admission is None:
            if preauthorized_token is None:
                with write_tx(conn):
                    subject = conn.execute(
                        "SELECT 1 FROM papers WHERE arxiv_id=?", (base,)
                    ).fetchone()
                    if subject is None:
                        return SemanticScholarFetchResult(
                            arxiv_id=base,
                            status="skipped_missing_subject",
                            sent=False,
                        )
                    wait_until = provider_wait_until(
                        conn, SEMANTIC_SCHOLAR_SOURCE, now_ms
                    )
                    if wait_until is not None:
                        return SemanticScholarFetchResult(
                            arxiv_id=base,
                            status="skipped_provider_wait",
                            sent=False,
                            wait_until=wait_until,
                        )
                    if not self.budget.try_consume():
                        return SemanticScholarFetchResult(
                            arxiv_id=base,
                            status="skipped_budget",
                            sent=False,
                        )
                    token = allocate_fetch_token(conn, now_ms)
            else:
                token = int(preauthorized_token)

            if conn.in_transaction:
                raise RuntimeError(
                    "write transaction remained open before provider request"
                )

        timeout_ms = self.config.timeout_ms
        effective_deadline: float | None = None
        mono = monotonic if monotonic is not None else time.monotonic
        if deadline_mono is not None:
            if isinstance(deadline_mono, bool):
                raise ValueError("deadline_mono must be a finite float or None")
            effective_deadline = float(deadline_mono)
            if not (effective_deadline == effective_deadline) or effective_deadline in (
                float("inf"),
                float("-inf"),
            ):
                raise ValueError("deadline_mono must be a finite float or None")
            remaining = effective_deadline - mono()
            if remaining <= 0:
                sampled_clock = clock if clock is not None else self.clock
                sampled = sampled_clock()
                return SemanticScholarFetchResult(
                    arxiv_id=base,
                    status="stopped_deadline",
                    sent=False,
                    fetch_token=token,
                    received_at_ms=sampled if isinstance(sampled, int) else None,
                )
            timeout_ms = max(1, min(timeout_ms, int(remaining * 1000)))

        if admission is not None:
            admit_deadline = (
                effective_deadline
                if effective_deadline is not None
                else mono() + self.config.timeout_ms / 1000.0
            )
            if effective_deadline is None:
                effective_deadline = admit_deadline
            try:
                token = admission(admit_deadline)
            except SendRefused as exc:
                return SemanticScholarFetchResult(
                    arxiv_id=base,
                    status=exc.stopped_status(sent=False),
                    sent=False,
                    wait_until=exc.wait_until_ms,
                )
            if (
                isinstance(token, bool)
                or not isinstance(token, int)
                or token <= 0
            ):
                raise ValueError("admission returned an invalid fetch token")
            token = int(token)
            remaining_after_admit = effective_deadline - mono()
            remaining_admit_ms = int(remaining_after_admit * 1000)
            if remaining_after_admit <= 0 or remaining_admit_ms <= 0:
                if refund is not None:
                    try:
                        refund(token)
                    except Exception:
                        pass
                sampled_clock = clock if clock is not None else self.clock
                sampled = sampled_clock()
                return SemanticScholarFetchResult(
                    arxiv_id=base,
                    status="stopped_deadline",
                    sent=False,
                    received_at_ms=sampled if isinstance(sampled, int) else None,
                )
            timeout_ms = max(
                1, min(self.config.timeout_ms, remaining_admit_ms)
            )
        transport_error: str | None = None
        raw_response: Any = None
        try:
            raw_response = self.transport(request, timeout_ms)
        except (TimeoutError, socket.timeout):
            transport_error = "timeout"
        except Exception:
            transport_error = "network_error"

        receipt_clock = clock if clock is not None else self.clock
        sampled = receipt_clock()
        if isinstance(sampled, bool) or not isinstance(sampled, int):
            raise ValueError("clock must return integer milliseconds")
        received_at_ms = sampled
        if (
            transport_error is None
            and effective_deadline is not None
            and mono() > effective_deadline
        ):
            return SemanticScholarFetchResult(
                arxiv_id=base,
                status="stopped_deadline",
                sent=True,
                fetch_token=token,
                received_at_ms=received_at_ms,
            )

        if transport_error is not None:
            response: ProviderResponse | None = ProviderResponse(
                status=None, error_class=transport_error
            )
            source_outcome: SourceOutcome | None = None
        else:
            response, source_outcome = _normalize_transport_result(
                raw_response,
                max_response_bytes=effective_limit,
                base=base,
            )

        if source_outcome is None:
            if response is None:
                source_outcome = SourceOutcome(
                    outcome=PROVIDER_MALFORMED,
                    category="protocol_failure",
                    reason="response_too_large",
                    requested_arxiv_id=base,
                )
            else:
                source_outcome = classify_semantic_scholar_response(
                    response, base, now_ms=received_at_ms
                )
        commit_result = (
            commit_citation_outcome(
                conn,
                arxiv_id=base,
                outcome=source_outcome,
                now_ms=received_at_ms,
                fetch_token=token,
                source_version=self.config.source_version,
                policy=self.policy,
            )
            if commit
            else None
        )
        return SemanticScholarFetchResult(
            arxiv_id=base,
            status="committed" if commit else "dispatched",
            sent=True,
            fetch_token=token,
            source_outcome=source_outcome,
            commit_result=commit_result,
            received_at_ms=received_at_ms,
        )


def fetch_semantic_scholar_citation(
    conn: Any,
    arxiv_id: str,
    *,
    now_ms: int,
    transport: Transport | None = None,
    config: SemanticScholarConfig | None = None,
    budget: ProviderBudget | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    clock: Callable[[], int] | None = None,
    preauthorized_token: int | None = None,
    commit: bool = True,
    deadline_mono: float | None = None,
    monotonic: Callable[[], float] | None = None,
    admission: Callable[[float], int] | None = None,
    refund: Callable[[int], Any] | None = None,
) -> SemanticScholarFetchResult:
    adapter = SemanticScholarAdapter(
        transport=transport,
        config=config,
        budget=budget,
        policy=policy,
        clock=clock,
    )
    return adapter.fetch(
        conn,
        arxiv_id,
        now_ms=now_ms,
        preauthorized_token=preauthorized_token,
        commit=commit,
        deadline_mono=deadline_mono,
        monotonic=monotonic,
        admission=admission,
        refund=refund,
    )
