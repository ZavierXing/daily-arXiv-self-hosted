"""Offline-testable Semantic Scholar exact-ID lookup transport."""

from __future__ import annotations

import http.client
import json
import os
import socket
from dataclasses import dataclass, field, replace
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

from acquisition.budget import ProviderBudget

SEMANTIC_SCHOLAR_HOST = "api.semanticscholar.org"
SEMANTIC_SCHOLAR_PORT = 443
SEMANTIC_SCHOLAR_API_KEY_HEADER = "x-api-key"
DEFAULT_TIMEOUT_MS = 10_000
DEFAULT_RUN_BUDGET = 100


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


@dataclass(frozen=True)
class HttpRequest:
    method: str
    scheme: str
    host: str
    port: int
    path: str
    headers: Mapping[str, str] = field(default_factory=dict)

    @property
    def url(self) -> str:
        default_port = (self.scheme == "https" and self.port == 443) or (
            self.scheme == "http" and self.port == 80
        )
        authority = self.host if default_port else f"{self.host}:{self.port}"
        return f"{self.scheme}://{authority}{self.path}"


@dataclass(frozen=True)
class HttpResponse:
    status: int | None
    headers: Mapping[str, Any] = field(default_factory=dict)
    body: Any = b""
    text: str | None = None
    error_class: str | None = None


Transport = Callable[[HttpRequest, int], HttpResponse | ProviderResponse]


def default_https_transport(
    request: HttpRequest, timeout_ms: int
) -> HttpResponse:
    """Bounded stdlib HTTPS send for the fixed Semantic Scholar destination."""
    if (
        request.method != "GET"
        or request.scheme != "https"
        or request.host != SEMANTIC_SCHOLAR_HOST
        or request.port != SEMANTIC_SCHOLAR_PORT
    ):
        return HttpResponse(status=None, error_class="network_error")
    connection = http.client.HTTPSConnection(
        request.host,
        request.port,
        timeout=max(1, int(timeout_ms)) / 1000.0,
    )
    try:
        connection.request(
            request.method,
            request.path,
            headers=dict(request.headers),
        )
        response = connection.getresponse()
        body = response.read(MAX_PROVIDER_RESPONSE_BYTES + 1)
        headers = {key: value for key, value in response.getheaders()}
        return HttpResponse(status=int(response.status), headers=headers, body=body)
    except (TimeoutError, socket.timeout):
        return HttpResponse(status=None, error_class="timeout")
    except Exception:
        return HttpResponse(status=None, error_class="network_error")
    finally:
        try:
            connection.close()
        except Exception:
            pass


@dataclass(frozen=True)
class SemanticScholarFetchResult:
    arxiv_id: str | None
    status: str
    sent: bool
    fetch_token: int | None = None
    source_outcome: SourceOutcome | None = None
    commit_result: CommitResult | None = None
    wait_until: int | None = None

    @property
    def outcome(self) -> str | None:
        return self.source_outcome.outcome if self.source_outcome is not None else None

    @property
    def accepted(self) -> bool:
        return bool(self.commit_result is not None and self.commit_result.accepted)


def _response_wire_size(response: HttpResponse) -> int | None:
    if response.text is not None:
        try:
            return len(str(response.text).encode("utf-8", errors="strict"))
        except UnicodeEncodeError:
            return None
    body = response.body
    if isinstance(body, (bytes, bytearray)):
        return len(body)
    if isinstance(body, str):
        try:
            return len(body.encode("utf-8", errors="strict"))
        except UnicodeEncodeError:
            return None
    if isinstance(body, (dict, list)):
        try:
            raw = json.dumps(
                body,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8", errors="strict")
        except (TypeError, ValueError, UnicodeEncodeError):
            return None
        return len(raw)
    return 0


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
    if raw.error_class:
        return (
            ProviderResponse(
                status=raw.status,
                headers=raw.headers,
                error_class=raw.error_class,
            ),
            None,
        )
    size = _response_wire_size(raw)
    if size is None or size > max_response_bytes:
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
    return (
        ProviderResponse(
            status=raw.status,
            headers=raw.headers,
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

    def fetch(
        self, conn: Any, arxiv_id: str, *, now_ms: int
    ) -> SemanticScholarFetchResult:
        base = strict_normalize_arxiv_id(arxiv_id)
        if base is None:
            return SemanticScholarFetchResult(
                arxiv_id=None,
                status="invalid_identifier",
                sent=False,
            )
        if conn.in_transaction:
            return SemanticScholarFetchResult(
                arxiv_id=base,
                status="skipped_active_transaction",
                sent=False,
            )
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
        request = HttpRequest(
            method="GET",
            scheme="https",
            host=SEMANTIC_SCHOLAR_HOST,
            port=SEMANTIC_SCHOLAR_PORT,
            path=path,
            headers=headers,
        )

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
            wait_until = provider_wait_until(conn, SEMANTIC_SCHOLAR_SOURCE, now_ms)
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

        if conn.in_transaction:
            raise RuntimeError("write transaction remained open before provider request")

        try:
            raw_response = self.transport(request, self.config.timeout_ms)
        except (TimeoutError, socket.timeout):
            response: ProviderResponse | None = ProviderResponse(
                status=None, error_class="timeout"
            )
            source_outcome: SourceOutcome | None = None
        except Exception:
            response = ProviderResponse(status=None, error_class="network_error")
            source_outcome = None
        else:
            response, source_outcome = _normalize_transport_result(
                raw_response,
                max_response_bytes=self.config.max_response_bytes,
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
                    response, base, now_ms=now_ms
                )
        commit_result = commit_citation_outcome(
            conn,
            arxiv_id=base,
            outcome=source_outcome,
            now_ms=now_ms,
            fetch_token=token,
            source_version=self.config.source_version,
            policy=self.policy,
        )
        return SemanticScholarFetchResult(
            arxiv_id=base,
            status="committed",
            sent=True,
            fetch_token=token,
            source_outcome=source_outcome,
            commit_result=commit_result,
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
) -> SemanticScholarFetchResult:
    adapter = SemanticScholarAdapter(
        transport=transport,
        config=config,
        budget=budget,
        policy=policy,
    )
    return adapter.fetch(conn, arxiv_id, now_ms=now_ms)
