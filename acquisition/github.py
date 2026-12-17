"""Offline-testable GitHub canonical-repository acquisition adapter."""

from __future__ import annotations

import http.client  # exposed for offline sender fixtures/monkeypatching
import os
import re
import socket
import sqlite3
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Mapping

from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.models import (
    GITHUB_SOURCE,
    MAX_PROVIDER_RESPONSE_BYTES,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_MALFORMED,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    PROVIDER_TIMEOUT,
    REPOSITORY_REDIRECT_ALLOWED,
    REPOSITORY_REDIRECT_REJECTED,
)
from quality.outcomes import (
    CanonicalRepository,
    ProviderResponse,
    SourceOutcome,
    GITHUB_API_HOST,
    canonical_repository_from_identity,
    classify_github_repository_response,
)
from quality.storage import (
    CommitResult,
    allocate_fetch_token,
    commit_repository_outcome,
    find_open_repository_declarations,
    provider_wait_until,
    resolve_repository_declaration_binding,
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

GITHUB_API_PORT = 443
GITHUB_AUTHORIZATION_HEADER = "Authorization"
DEFAULT_TIMEOUT_MS = 10_000
DEFAULT_TOTAL_TIMEOUT_MS = 30_000
DEFAULT_MAX_REDIRECTS = 3
DEFAULT_RUN_BUDGET = 100
_PROVIDER_WAIT_OUTCOMES = frozenset(
    {
        PROVIDER_AUTH_FAILURE,
        PROVIDER_RATE_LIMITED,
        PROVIDER_SERVER_ERROR,
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
    }
)


def _epoch_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class GitHubConfig:
    token: str | None = field(default=None, repr=False)
    timeout_ms: int = DEFAULT_TIMEOUT_MS
    total_timeout_ms: int = DEFAULT_TOTAL_TIMEOUT_MS
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES
    max_redirects: int = DEFAULT_MAX_REDIRECTS
    run_budget: int = DEFAULT_RUN_BUDGET
    source_version: str = "github_repo_v1"

    def __post_init__(self) -> None:
        for name in (
            "timeout_ms",
            "total_timeout_ms",
            "max_response_bytes",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if (
            isinstance(self.max_redirects, bool)
            or not isinstance(self.max_redirects, int)
            or self.max_redirects < 0
        ):
            raise ValueError("max_redirects must be a non-negative integer")
        if (
            isinstance(self.run_budget, bool)
            or not isinstance(self.run_budget, int)
            or self.run_budget < 0
        ):
            raise ValueError("run_budget must be a non-negative integer")
        if self.token is not None:
            if not isinstance(self.token, str):
                raise ValueError("token must be a string or None")
            stripped = self.token.strip()
            object.__setattr__(self, "token", stripped or None)
        if not isinstance(self.source_version, str) or not self.source_version.strip():
            raise ValueError("source_version must be a non-empty string")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "GitHubConfig":
        env = os.environ if environ is None else environ

        def parse_int(name: str, default: int) -> int:
            raw = env.get(name, "").strip()
            if not raw:
                return default
            try:
                return int(raw)
            except ValueError as exc:
                raise ValueError(f"{name} must be an integer") from exc

        raw_token = env.get("GITHUB_TOKEN", "").strip()
        return cls(
            token=raw_token or None,
            timeout_ms=parse_int("GITHUB_TIMEOUT_MS", DEFAULT_TIMEOUT_MS),
            total_timeout_ms=parse_int(
                "GITHUB_TOTAL_TIMEOUT_MS", DEFAULT_TOTAL_TIMEOUT_MS
            ),
            max_response_bytes=parse_int(
                "GITHUB_MAX_RESPONSE_BYTES", MAX_PROVIDER_RESPONSE_BYTES
            ),
            max_redirects=parse_int("GITHUB_MAX_REDIRECTS", DEFAULT_MAX_REDIRECTS),
            run_budget=parse_int("GITHUB_RUN_BUDGET", DEFAULT_RUN_BUDGET),
        )


_GITHUB_REPOSITORY_API_PATH_RE = re.compile(
    r"\A/repos/[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9._-]{1,100}\Z"
)


def default_github_https_transport(
    request: HttpRequest,
    timeout_ms: int,
    *,
    max_response_bytes: int | None = None,
    monotonic: Callable[[], float] | None = None,
) -> HttpResponse:
    """Bounded one-attempt sender restricted to canonical GitHub repository GETs."""
    if (
        not isinstance(request.path, str)
        or _GITHUB_REPOSITORY_API_PATH_RE.fullmatch(request.path) is None
    ):
        return HttpResponse(status=None, error_class="network_error")
    return https_transport(
        request,
        timeout_ms,
        allowed_host=GITHUB_API_HOST,
        allowed_port=GITHUB_API_PORT,
        max_response_bytes=max_response_bytes,
        monotonic=monotonic,
    )


default_https_transport = default_github_https_transport


@dataclass(frozen=True)
class GitHubFetchResult:
    repo_key: str | None
    status: str
    sent: bool
    fetch_token: int | None = None
    source_outcome: SourceOutcome | None = None
    commit_result: CommitResult | None = None
    wait_until: int | None = None
    sent_count: int = 0
    received_at_ms: int | None = None

    @property
    def outcome(self) -> str | None:
        return self.source_outcome.outcome if self.source_outcome is not None else None

    @property
    def accepted(self) -> bool:
        return bool(self.commit_result is not None and self.commit_result.accepted)


def _normalize_github_transport_result(
    raw: Any,
    *,
    max_response_bytes: int,
    requested: CanonicalRepository,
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
                    canonical_repo=requested.key,
                    requested_repo=requested.key,
                    http_status=raw.status,
                ),
            )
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


def _repository_request(
    *,
    path: str,
    headers: Mapping[str, str],
    max_response_bytes: int,
) -> HttpRequest:
    return HttpRequest(
        method="GET",
        scheme="https",
        host=GITHUB_API_HOST,
        port=GITHUB_API_PORT,
        path=path,
        headers=dict(headers),
        max_response_bytes=max_response_bytes,
    )


class GitHubAdapter:
    def __init__(
        self,
        *,
        transport: Transport | None = None,
        config: GitHubConfig | None = None,
        budget: ProviderBudget | None = None,
        policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
        clock: Callable[[], int] | None = None,
        monotonic: Callable[[], float] | None = None,
    ) -> None:
        self.config = config if config is not None else GitHubConfig.from_env()
        self.transport: Transport = (
            transport if transport is not None else default_github_https_transport
        )
        self.budget = (
            budget if budget is not None else ProviderBudget(self.config.run_budget)
        )
        self.policy = policy
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable or None")
        if monotonic is not None and not callable(monotonic):
            raise ValueError("monotonic must be callable or None")
        self.clock = clock if clock is not None else _epoch_ms
        self.monotonic = monotonic if monotonic is not None else time.monotonic

    def _sample_receipt_time(
        self,
        clock: Callable[[], int] | None,
    ) -> int:
        receipt_clock = clock if clock is not None else self.clock
        sampled = receipt_clock()
        if isinstance(sampled, bool) or not isinstance(sampled, int):
            raise ValueError("clock must return integer milliseconds")
        return sampled

    def _headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "daily-arxiv-quality",
        }
        if self.config.token:
            headers[GITHUB_AUTHORIZATION_HEADER] = f"Bearer {self.config.token}"
        return headers

    def _stopped_result(
        self,
        *,
        repo_key: str,
        status: str,
        sent: bool,
        fetch_token: int | None,
        sent_count: int,
        received_at_ms: int,
        wait_until: int | None = None,
    ) -> GitHubFetchResult:
        return GitHubFetchResult(
            repo_key=repo_key,
            status=status,
            sent=sent,
            fetch_token=fetch_token,
            wait_until=wait_until,
            sent_count=sent_count,
            received_at_ms=received_at_ms,
        )

    def _fetch_admitted(
        self,
        identity: CanonicalRepository,
        *,
        now_ms: int,
        clock: Callable[[], int] | None,
        deadline_mono: float | None,
        admission: Callable[[float], int],
        refund: Callable[[int], Any] | None,
    ) -> GitHubFetchResult:
        start_monotonic = self.monotonic()
        deadline = start_monotonic + self.config.total_timeout_ms / 1000.0
        if deadline_mono is not None:
            if isinstance(deadline_mono, bool):
                raise ValueError("deadline_mono must be a finite float or None")
            requested_deadline = float(deadline_mono)
            if requested_deadline != requested_deadline or requested_deadline in (
                float("inf"),
                float("-inf"),
            ):
                raise ValueError("deadline_mono must be a finite float or None")
            deadline = min(deadline, requested_deadline)
        effective_limit = min(
            self.config.max_response_bytes, MAX_PROVIDER_RESPONSE_BYTES
        )
        headers = self._headers()
        current_path = f"/repos/{identity.owner}/{identity.repo}"
        initial_url = f"https://{GITHUB_API_HOST}{current_path}"
        visited = {initial_url}
        redirects_followed = 0
        sent_count = 0
        last_received_at = now_ms
        last_token: int | None = None
        outcome: SourceOutcome | None = None
        while True:
            remaining_seconds = deadline - self.monotonic()
            remaining_ms = int(remaining_seconds * 1000)
            if remaining_seconds <= 0 or remaining_ms <= 0:
                return self._stopped_result(
                    repo_key=identity.key,
                    status="stopped_deadline",
                    sent=sent_count > 0,
                    fetch_token=last_token if sent_count > 0 else None,
                    sent_count=sent_count,
                    received_at_ms=last_received_at,
                )
            try:
                token = admission(deadline)
            except SendRefused as exc:
                return self._stopped_result(
                    repo_key=identity.key,
                    status=exc.stopped_status(sent=sent_count > 0),
                    sent=sent_count > 0,
                    fetch_token=last_token if sent_count > 0 else None,
                    sent_count=sent_count,
                    received_at_ms=last_received_at,
                    wait_until=exc.wait_until_ms,
                )
            if isinstance(token, bool) or not isinstance(token, int) or token <= 0:
                raise ValueError("admission returned an invalid fetch token")
            token = int(token)
            remaining_seconds = deadline - self.monotonic()
            remaining_ms = int(remaining_seconds * 1000)
            if remaining_seconds <= 0 or remaining_ms <= 0:
                if refund is not None:
                    try:
                        refund(token)
                    except Exception:
                        pass
                return self._stopped_result(
                    repo_key=identity.key,
                    status="stopped_deadline",
                    sent=sent_count > 0,
                    fetch_token=last_token if sent_count > 0 else None,
                    sent_count=sent_count,
                    received_at_ms=last_received_at,
                )
            send_timeout_ms = max(1, min(self.config.timeout_ms, remaining_ms))
            request = _repository_request(
                path=current_path,
                headers=headers,
                max_response_bytes=effective_limit,
            )
            transport_error: str | None = None
            raw_response: Any = None
            try:
                raw_response = self.transport(request, send_timeout_ms)
            except (TimeoutError, socket.timeout):
                transport_error = "timeout"
            except Exception:
                transport_error = "network_error"
            sent_count += 1
            last_token = token
            received_within_deadline = self.monotonic() <= deadline
            last_received_at = self._sample_receipt_time(clock)
            if transport_error is not None:
                response: ProviderResponse | None = ProviderResponse(
                    status=None, error_class=transport_error
                )
                outcome = None
            else:
                response, outcome = _normalize_github_transport_result(
                    raw_response,
                    max_response_bytes=effective_limit,
                    requested=identity,
                )
            if outcome is None:
                if response is None:
                    outcome = SourceOutcome(
                        outcome=PROVIDER_MALFORMED,
                        category="protocol_failure",
                        reason="response_too_large",
                        canonical_repo=identity.key,
                        requested_repo=identity.key,
                    )
                else:
                    outcome = classify_github_repository_response(
                        response, identity, now_ms=last_received_at
                    )
            if outcome.outcome != REPOSITORY_REDIRECT_ALLOWED:
                if (
                    not received_within_deadline
                    and outcome.outcome not in _PROVIDER_WAIT_OUTCOMES
                ):
                    return self._stopped_result(
                        repo_key=identity.key,
                        status="stopped_deadline",
                        sent=True,
                        fetch_token=last_token,
                        sent_count=sent_count,
                        received_at_ms=last_received_at,
                    )
                if outcome.accepted and self.monotonic() > deadline:
                    return self._stopped_result(
                        repo_key=identity.key,
                        status="stopped_deadline",
                        sent=True,
                        fetch_token=last_token,
                        sent_count=sent_count,
                        received_at_ms=last_received_at,
                    )
                break
            redirect_url = outcome.redirect_url
            if (
                not redirect_url
                or redirect_url in visited
                or redirects_followed >= self.config.max_redirects
            ):
                outcome = replace(
                    outcome,
                    outcome=REPOSITORY_REDIRECT_REJECTED,
                    accepted=False,
                    category="protocol_failure",
                    reason="unapproved_redirect",
                    redirect_url=None,
                    requested_repo=identity.key,
                )
                break
            visited.add(redirect_url)
            redirects_followed += 1
            prefix = f"https://{GITHUB_API_HOST}"
            if not isinstance(redirect_url, str) or not redirect_url.startswith(prefix):
                outcome = replace(
                    outcome,
                    outcome=REPOSITORY_REDIRECT_REJECTED,
                    accepted=False,
                    category="protocol_failure",
                    reason="unapproved_redirect",
                    redirect_url=None,
                    requested_repo=identity.key,
                )
                break
            current_path = redirect_url[len(prefix) :]
        assert outcome is not None
        return GitHubFetchResult(
            repo_key=identity.key,
            status="dispatched",
            sent=sent_count > 0,
            fetch_token=last_token,
            source_outcome=outcome,
            commit_result=None,
            wait_until=None,
            sent_count=sent_count,
            received_at_ms=last_received_at,
        )

    def fetch(
        self,
        conn: Any,
        repo_key: CanonicalRepository | str | int | None = None,
        *,
        now_ms: int,
        declaration_id: int | None = None,
        association_id: int | None = None,
        clock: Callable[[], int] | None = None,
        preauthorized_token: int | None = None,
        commit: bool = True,
        deadline_mono: float | None = None,
        admission: Callable[[float], int] | None = None,
        refund: Callable[[int], Any] | None = None,
    ) -> GitHubFetchResult:
        if admission is not None and not callable(admission):
            raise ValueError("admission must be callable or None")
        if refund is not None and not callable(refund):
            raise ValueError("refund must be callable or None")
        if admission is not None and preauthorized_token is not None:
            raise ValueError("admission and preauthorized_token are mutually exclusive")
        if admission is not None and commit:
            raise ValueError("admission requires commit=False")
        if preauthorized_token is not None and (
            isinstance(preauthorized_token, bool)
            or not isinstance(preauthorized_token, int)
            or preauthorized_token <= 0
        ):
            raise ValueError("preauthorized_token must be a positive integer or None")
        if not isinstance(commit, bool):
            raise ValueError("commit must be a boolean")
        if isinstance(repo_key, bool):
            return GitHubFetchResult(
                repo_key=None,
                status="invalid_repository",
                sent=False,
            )
        if isinstance(repo_key, int):
            if declaration_id is not None:
                return GitHubFetchResult(
                    repo_key=None,
                    status="invalid_declaration",
                    sent=False,
                )
            declaration_id = repo_key
            target_identity: CanonicalRepository | None = None
        elif isinstance(repo_key, CanonicalRepository):
            target_identity = repo_key
        elif isinstance(repo_key, str):
            target_identity = canonical_repository_from_identity(repo_key)
            if target_identity is None:
                return GitHubFetchResult(
                    repo_key=None,
                    status="invalid_repository",
                    sent=False,
                )
        elif repo_key is None:
            target_identity = None
        else:
            return GitHubFetchResult(
                repo_key=None,
                status="invalid_repository",
                sent=False,
            )

        if admission is not None:
            if target_identity is None:
                return GitHubFetchResult(
                    repo_key=None,
                    status="invalid_repository",
                    sent=False,
                )
            if association_id is not None and (
                isinstance(association_id, bool)
                or not isinstance(association_id, int)
            ):
                return GitHubFetchResult(
                    repo_key=target_identity.key,
                    status="skipped_declaration_mismatch",
                    sent=False,
                )
            return self._fetch_admitted(
                target_identity,
                now_ms=now_ms,
                clock=clock,
                deadline_mono=deadline_mono,
                admission=admission,
                refund=refund,
            )
        if conn.in_transaction:
            return GitHubFetchResult(
                repo_key=target_identity.key if target_identity else None,
                status="skipped_active_transaction",
                sent=False,
            )

        supplied_association: int | None = None
        if association_id is not None:
            if isinstance(association_id, bool) or not isinstance(association_id, int):
                return GitHubFetchResult(
                    repo_key=target_identity.key if target_identity else None,
                    status="skipped_declaration_mismatch",
                    sent=False,
                )
            supplied_association = int(association_id)

        start_monotonic = self.monotonic()
        deadline = start_monotonic + self.config.total_timeout_ms / 1000.0
        if deadline_mono is not None:
            if isinstance(deadline_mono, bool):
                raise ValueError("deadline_mono must be a finite float or None")
            requested_deadline = float(deadline_mono)
            if requested_deadline != requested_deadline or requested_deadline in (
                float("inf"),
                float("-inf"),
            ):
                raise ValueError("deadline_mono must be a finite float or None")
            deadline = min(deadline, requested_deadline)

        identity: CanonicalRepository | None = None
        token: int | None = None
        try:
            with write_tx(
                conn,
                deadline_mono=deadline,
                mono_fn=self.monotonic,
            ):
                if declaration_id is not None:
                    resolved = resolve_repository_declaration_binding(
                        conn, declaration_id
                    )
                    if resolved is None:
                        return GitHubFetchResult(
                            repo_key=target_identity.key if target_identity else None,
                            status="skipped_missing_declaration",
                            sent=False,
                        )
                    identity, resolved_association = resolved
                    if (
                        target_identity is not None
                        and target_identity.key != identity.key
                    ):
                        return GitHubFetchResult(
                            repo_key=target_identity.key,
                            status="skipped_declaration_mismatch",
                            sent=False,
                        )
                    if (
                        supplied_association is not None
                        and supplied_association != resolved_association
                    ):
                        return GitHubFetchResult(
                            repo_key=identity.key,
                            status="skipped_declaration_mismatch",
                            sent=False,
                        )
                    association_id = resolved_association
                else:
                    if target_identity is None:
                        return GitHubFetchResult(
                            repo_key=None,
                            status="invalid_repository",
                            sent=False,
                        )
                    bindings = find_open_repository_declarations(
                        conn, target_identity.key
                    )
                    if not bindings:
                        return GitHubFetchResult(
                            repo_key=target_identity.key,
                            status="skipped_missing_declaration",
                            sent=False,
                        )
                    if supplied_association is not None:
                        matching = [
                            b for b in bindings if b[2] == supplied_association
                        ]
                        if len(matching) != 1:
                            return GitHubFetchResult(
                                repo_key=target_identity.key,
                                status="skipped_declaration_mismatch",
                                sent=False,
                            )
                        identity, declaration_id, association_id = matching[0]
                    else:
                        if len(bindings) > 1:
                            return GitHubFetchResult(
                                repo_key=target_identity.key,
                                status="skipped_ambiguous_declaration",
                                sent=False,
                            )
                        identity, declaration_id, association_id = bindings[0]
                remaining_seconds = deadline - self.monotonic()
                remaining_ms = int(remaining_seconds * 1000)
                if remaining_seconds <= 0 or remaining_ms <= 0:
                    return self._stopped_result(
                        repo_key=identity.key,
                        status="stopped_deadline",
                        sent=False,
                        fetch_token=None,
                        sent_count=0,
                        received_at_ms=now_ms,
                    )
                if preauthorized_token is None:
                    wait_until = provider_wait_until(conn, GITHUB_SOURCE, now_ms)
                    if wait_until is not None:
                        return GitHubFetchResult(
                            repo_key=identity.key,
                            status="skipped_provider_wait",
                            sent=False,
                            wait_until=wait_until,
                        )
                    if self.budget.remaining <= 0:
                        return GitHubFetchResult(
                            repo_key=identity.key,
                            status="skipped_budget",
                            sent=False,
                        )
                    token = allocate_fetch_token(conn, now_ms)
                else:
                    token = int(preauthorized_token)
        except sqlite3.OperationalError:
            if self.monotonic() >= deadline:
                repo_key = (
                    identity.key
                    if identity is not None
                    else (
                        target_identity.key
                        if target_identity is not None
                        else None
                    )
                )
                return GitHubFetchResult(
                    repo_key=repo_key,
                    status="stopped_deadline",
                    sent=False,
                )
            raise
        assert identity is not None
        assert token is not None

        if conn.in_transaction:
            raise RuntimeError("write transaction remained open before provider request")

        effective_limit = min(
            self.config.max_response_bytes, MAX_PROVIDER_RESPONSE_BYTES
        )
        headers = self._headers()
        current_path = f"/repos/{identity.owner}/{identity.repo}"
        initial_url = f"https://{GITHUB_API_HOST}{current_path}"
        visited = {initial_url}
        redirects_followed = 0
        sent_count = 0
        last_received_at = now_ms
        outcome: SourceOutcome | None = None

        while True:
            if sent_count > 0:
                try:
                    with write_tx(
                        conn,
                        deadline_mono=deadline,
                        mono_fn=self.monotonic,
                    ):
                        resolved = resolve_repository_declaration_binding(
                            conn, declaration_id
                        )
                        if (
                            resolved is None
                            or resolved[0].key != identity.key
                            or resolved[1] != association_id
                        ):
                            return self._stopped_result(
                                repo_key=identity.key,
                                status="stopped_declaration_missing",
                                sent=True,
                                fetch_token=token,
                                sent_count=sent_count,
                                received_at_ms=last_received_at,
                            )
                        hop_now_ms = self._sample_receipt_time(clock)
                        wait_until = provider_wait_until(
                            conn, GITHUB_SOURCE, hop_now_ms
                        )
                        if wait_until is not None:
                            return self._stopped_result(
                                repo_key=identity.key,
                                status="stopped_provider_wait",
                                sent=True,
                                fetch_token=token,
                                sent_count=sent_count,
                                received_at_ms=last_received_at,
                                wait_until=wait_until,
                            )
                        if self.budget.remaining <= 0:
                            return self._stopped_result(
                                repo_key=identity.key,
                                status="stopped_budget",
                                sent=True,
                                fetch_token=token,
                                sent_count=sent_count,
                                received_at_ms=last_received_at,
                            )
                except sqlite3.OperationalError:
                    if self.monotonic() >= deadline:
                        return self._stopped_result(
                            repo_key=identity.key,
                            status="stopped_deadline",
                            sent=True,
                            fetch_token=token,
                            sent_count=sent_count,
                            received_at_ms=last_received_at,
                        )
                    raise
                if conn.in_transaction:
                    raise RuntimeError(
                        "write transaction remained open before redirect request"
                    )

            remaining_seconds = deadline - self.monotonic()
            remaining_ms = int(remaining_seconds * 1000)
            if remaining_seconds <= 0 or remaining_ms <= 0:
                return self._stopped_result(
                    repo_key=identity.key,
                    status="stopped_deadline",
                    sent=sent_count > 0,
                    fetch_token=token if sent_count > 0 else None,
                    sent_count=sent_count,
                    received_at_ms=last_received_at,
                )
            if not self.budget.try_consume():
                return self._stopped_result(
                    repo_key=identity.key,
                    status=(
                        "stopped_budget" if sent_count > 0 else "skipped_budget"
                    ),
                    sent=sent_count > 0,
                    fetch_token=token if sent_count > 0 else None,
                    sent_count=sent_count,
                    received_at_ms=last_received_at,
                )
            send_timeout_ms = max(
                1, min(self.config.timeout_ms, remaining_ms)
            )

            request = _repository_request(
                path=current_path,
                headers=headers,
                max_response_bytes=effective_limit,
            )
            transport_error: str | None = None
            raw_response: Any = None
            try:
                raw_response = self.transport(request, send_timeout_ms)
            except (TimeoutError, socket.timeout):
                transport_error = "timeout"
            except Exception:
                transport_error = "network_error"
            sent_count += 1
            received_within_deadline = self.monotonic() <= deadline
            last_received_at = self._sample_receipt_time(clock)

            if transport_error is not None:
                response: ProviderResponse | None = ProviderResponse(
                    status=None, error_class=transport_error
                )
                outcome = None
            else:
                response, outcome = _normalize_github_transport_result(
                    raw_response,
                    max_response_bytes=effective_limit,
                    requested=identity,
                )
            if outcome is None:
                if response is None:
                    outcome = SourceOutcome(
                        outcome=PROVIDER_MALFORMED,
                        category="protocol_failure",
                        reason="response_too_large",
                        canonical_repo=identity.key,
                        requested_repo=identity.key,
                    )
                else:
                    outcome = classify_github_repository_response(
                        response, identity, now_ms=last_received_at
                    )

            if outcome.outcome != REPOSITORY_REDIRECT_ALLOWED:
                if (
                    not received_within_deadline
                    and outcome.outcome not in _PROVIDER_WAIT_OUTCOMES
                ):
                    return self._stopped_result(
                        repo_key=identity.key,
                        status="stopped_deadline",
                        sent=True,
                        fetch_token=token,
                        sent_count=sent_count,
                        received_at_ms=last_received_at,
                    )
                if outcome.accepted and self.monotonic() > deadline:
                    return self._stopped_result(
                        repo_key=identity.key,
                        status="stopped_deadline",
                        sent=True,
                        fetch_token=token,
                        sent_count=sent_count,
                        received_at_ms=last_received_at,
                    )
                break

            redirect_url = outcome.redirect_url
            if (
                not redirect_url
                or redirect_url in visited
                or redirects_followed >= self.config.max_redirects
            ):
                outcome = replace(
                    outcome,
                    outcome=REPOSITORY_REDIRECT_REJECTED,
                    accepted=False,
                    category="protocol_failure",
                    reason="unapproved_redirect",
                    redirect_url=None,
                    requested_repo=identity.key,
                )
                break
            visited.add(redirect_url)
            redirects_followed += 1
            prefix = f"https://{GITHUB_API_HOST}"
            if not isinstance(redirect_url, str) or not redirect_url.startswith(prefix):
                outcome = replace(
                    outcome,
                    outcome=REPOSITORY_REDIRECT_REJECTED,
                    accepted=False,
                    category="protocol_failure",
                    reason="unapproved_redirect",
                    redirect_url=None,
                    requested_repo=identity.key,
                )
                break
            current_path = redirect_url[len(prefix):]

        assert outcome is not None
        commit_result = (
            commit_repository_outcome(
                conn,
                repo_key=identity.key,
                outcome=outcome,
                now_ms=last_received_at,
                fetch_token=token,
                declaration_id=declaration_id,
                association_id=association_id,
                source_version=self.config.source_version,
                policy=self.policy,
            )
            if commit
            else None
        )
        return GitHubFetchResult(
            repo_key=identity.key,
            status="committed" if commit else "dispatched",
            sent=True,
            fetch_token=token,
            source_outcome=outcome,
            commit_result=commit_result,
            wait_until=provider_wait_until(conn, GITHUB_SOURCE, last_received_at),
            sent_count=sent_count,
            received_at_ms=last_received_at,
        )

def fetch_github_repository(
    conn: Any,
    repo_key: CanonicalRepository | str | int | None = None,
    *,
    now_ms: int,
    declaration_id: int | None = None,
    association_id: int | None = None,
    transport: Transport | None = None,
    config: GitHubConfig | None = None,
    budget: ProviderBudget | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    clock: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    preauthorized_token: int | None = None,
    commit: bool = True,
    deadline_mono: float | None = None,
    admission: Callable[[float], int] | None = None,
    refund: Callable[[int], Any] | None = None,
) -> GitHubFetchResult:
    adapter = GitHubAdapter(
        transport=transport,
        config=config,
        budget=budget,
        policy=policy,
        clock=clock,
        monotonic=monotonic,
    )
    return adapter.fetch(
        conn,
        repo_key,
        now_ms=now_ms,
        declaration_id=declaration_id,
        association_id=association_id,
        preauthorized_token=preauthorized_token,
        commit=commit,
        deadline_mono=deadline_mono,
        admission=admission,
        refund=refund,
    )
