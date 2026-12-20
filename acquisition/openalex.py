"""Bounded one-attempt OpenAlex Work acquisition adapter."""

from __future__ import annotations

import math
import os
import socket
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Mapping

from acquisition.admission import SendRefused
from acquisition.transport import (
    HttpRequest,
    HttpResponse,
    Transport,
    bounded_response_headers,
    https_transport,
)
from quality.identity_models import IdentityContractError, canonical_arxiv_doi
from quality.models import MAX_PROVIDER_RESPONSE_BYTES, PROVIDER_TIMEOUT
from quality.openalex import (
    OPENALEX_API_HOST,
    OPENALEX_API_PORT,
    OPENALEX_SOURCE_VERSION,
    OPENALEX_STATUS_CEILING_EXCEEDED,
    OPENALEX_STATUS_INVALID_IDENTIFIER,
    OPENALEX_STATUS_NETWORK_ERROR,
    OPENALEX_STATUS_REDIRECT,
    OPENALEX_STATUS_REDIRECT_REJECTED,
    OPENALEX_STATUS_TIMEOUT,
    OpenAlexWorkOutcome,
    canonical_openalex_request_identity,
    classify_openalex_response,
    normalize_openalex_metadata_doi,
    openalex_work_lookup_path,
    validate_openalex_redirect,
)
from quality.outcomes import ProviderResponse

DEFAULT_TIMEOUT_MS = 10_000
DEFAULT_TOTAL_TIMEOUT_MS = 30_000
DEFAULT_MAX_REDIRECTS = 3
OPENALEX_USER_AGENT = "daily-arxiv-quality"


def _epoch_ms() -> int:
    return int(time.time() * 1000)


def _validate_positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _validate_non_negative_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return value


def _normalize_api_key(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("api_key must be a string or None")
    if len(value) > 4096 or "\r" in value or "\n" in value:
        raise ValueError("api_key is invalid")
    text = value.strip()
    return text or None


@dataclass(frozen=True)
class OpenAlexConfig:
    timeout_ms: int = DEFAULT_TIMEOUT_MS
    total_timeout_ms: int = DEFAULT_TOTAL_TIMEOUT_MS
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES
    max_redirects: int = DEFAULT_MAX_REDIRECTS
    source_version: str = OPENALEX_SOURCE_VERSION
    api_key: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _validate_positive_int(self.timeout_ms, "timeout_ms")
        _validate_positive_int(self.total_timeout_ms, "total_timeout_ms")
        _validate_positive_int(self.max_response_bytes, "max_response_bytes")
        _validate_non_negative_int(self.max_redirects, "max_redirects")
        if not isinstance(self.source_version, str) or not self.source_version.strip():
            raise ValueError("source_version must be a non-empty string")
        normalized_key = _normalize_api_key(self.api_key)
        if normalized_key != self.api_key:
            object.__setattr__(self, "api_key", normalized_key)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "OpenAlexConfig":
        env = os.environ if environ is None else environ

        def parse_int(name: str, default: int) -> int:
            raw = env.get(name, "").strip()
            if not raw:
                return default
            try:
                return int(raw)
            except ValueError as exc:
                raise ValueError(f"{name} must be an integer") from exc

        return cls(
            timeout_ms=parse_int("OPENALEX_TIMEOUT_MS", DEFAULT_TIMEOUT_MS),
            total_timeout_ms=parse_int(
                "OPENALEX_TOTAL_TIMEOUT_MS", DEFAULT_TOTAL_TIMEOUT_MS
            ),
            max_response_bytes=parse_int(
                "OPENALEX_MAX_RESPONSE_BYTES", MAX_PROVIDER_RESPONSE_BYTES
            ),
            max_redirects=parse_int("OPENALEX_MAX_REDIRECTS", DEFAULT_MAX_REDIRECTS),
            api_key=env.get("OPENALEX_API_KEY"),
        )


class OpenAlexCeilingExceeded(RuntimeError):
    """Raised by a ceiling callback to stop a fetch before or after a send."""

    def __init__(self, reason: str = "ceiling_exceeded", *, retryable: bool = True):
        self.reason = str(reason or "ceiling_exceeded")
        self.retryable = bool(retryable)
        super().__init__(self.reason)


@dataclass(frozen=True)
class OpenAlexCeilingCallbacks:
    before_request: Callable[[int], bool | None] | None = None
    remaining_elapsed_ms: Callable[[], int | None] | None = None
    response_byte_ceiling: Callable[[], int | None] | None = None

    def __post_init__(self) -> None:
        for name in (
            "before_request",
            "remaining_elapsed_ms",
            "response_byte_ceiling",
        ):
            value = getattr(self, name)
            if value is not None and not callable(value):
                raise ValueError(f"{name} must be callable or None")


def openalex_work_request(
    arxiv_id: Any,
    version: Any = None,
    *,
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES,
    api_key: str | None = None,
) -> HttpRequest:
    """Construct the fixed exact arXiv-DOI OpenAlex Works request."""
    _validate_positive_int(max_response_bytes, "max_response_bytes")
    normalized_key = _normalize_api_key(api_key)
    path = openalex_work_lookup_path(arxiv_id, version)
    headers = {
        "Accept": "application/json",
        "User-Agent": OPENALEX_USER_AGENT,
    }
    if normalized_key:
        headers["Authorization"] = f"Bearer {normalized_key}"
    return HttpRequest(
        method="GET",
        scheme="https",
        host=OPENALEX_API_HOST,
        port=OPENALEX_API_PORT,
        path=path,
        headers=headers,
        max_response_bytes=min(max_response_bytes, MAX_PROVIDER_RESPONSE_BYTES),
    )


def _is_safe_openalex_request_path(path: Any) -> bool:
    if not isinstance(path, str) or not path or len(path) > 4096:
        return False
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path):
        return False
    if any(ch.isspace() for ch in path):
        return False
    if not (path == "/works" or path.startswith("/works?") or path.startswith("/works/")):
        return False
    if "\\" in path or "//" in path:
        return False
    return not any(segment in (".", "..") for segment in path.split("?")[0].split("/"))


def default_openalex_https_transport(
    request: HttpRequest,
    timeout_ms: int,
    *,
    max_response_bytes: int | None = None,
    monotonic: Callable[[], float] | None = None,
) -> HttpResponse:
    """Bounded one-attempt sender restricted to OpenAlex Works API GET paths."""
    if request.method != "GET" or not _is_safe_openalex_request_path(request.path):
        return HttpResponse(status=None, error_class="network_error")
    return https_transport(
        request,
        timeout_ms,
        allowed_host=OPENALEX_API_HOST,
        allowed_port=OPENALEX_API_PORT,
        max_response_bytes=max_response_bytes,
        monotonic=monotonic,
    )


class OpenAlexWorkAdapter:
    def __init__(
        self,
        *,
        transport: Transport | None = None,
        config: OpenAlexConfig | None = None,
        clock: Callable[[], int] | None = None,
        monotonic: Callable[[], float] | None = None,
        ceiling_callbacks: OpenAlexCeilingCallbacks | None = None,
    ) -> None:
        self.config = config if config is not None else OpenAlexConfig()
        if transport is not None and not callable(transport):
            raise ValueError("transport must be callable or None")
        self.transport: Transport = (
            transport if transport is not None else default_openalex_https_transport
        )
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable or None")
        if monotonic is not None and not callable(monotonic):
            raise ValueError("monotonic must be callable or None")
        if ceiling_callbacks is not None and not isinstance(
            ceiling_callbacks, OpenAlexCeilingCallbacks
        ):
            raise ValueError(
                "ceiling_callbacks must be OpenAlexCeilingCallbacks or None"
            )
        self.clock = clock if clock is not None else _epoch_ms
        self.monotonic = monotonic if monotonic is not None else time.monotonic
        self.ceiling_callbacks = ceiling_callbacks

    def _sample_clock(self, clock: Callable[[], int] | None) -> int:
        sampled = (clock if clock is not None else self.clock)()
        if isinstance(sampled, bool) or not isinstance(sampled, int):
            raise ValueError("clock must return integer milliseconds")
        return sampled

    def _base_outcome(
        self,
        status: str,
        *,
        base: str,
        requested_version: int,
        requested_doi: str,
        reason: str | None = None,
        retryable: bool = False,
        wait_until_ms: int | None = None,
        sent_count: int = 0,
        redirects_followed: int = 0,
        fetch_token: int | None = None,
        received_at_ms: int | None = None,
        http_status: int | None = None,
        redirect_path: str | None = None,
    ) -> OpenAlexWorkOutcome:
        return OpenAlexWorkOutcome(
            status=status,
            reason=reason,
            http_status=http_status,
            retryable=retryable,
            wait_until_ms=wait_until_ms,
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            sent=sent_count > 0,
            sent_count=sent_count,
            fetch_token=fetch_token if sent_count > 0 else None,
            redirects_followed=redirects_followed,
            received_at_ms=received_at_ms,
            redirect_path=redirect_path,
        )

    def fetch(
        self,
        arxiv_id: Any,
        version: Any = None,
        *,
        observation_id: int | str | None = None,
        fetch_token: int | None = None,
        revision: int | None = None,
        identity_provenance: str = "verified_exact",
        metadata_doi: Any = None,
        deadline_mono: float | None = None,
        admission: Callable[[float], int] | None = None,
        refund: Callable[[int], Any] | None = None,
        ceiling_callbacks: OpenAlexCeilingCallbacks | None = None,
        clock: Callable[[], int] | None = None,
        start_path: Any = None,
        start_redirects: int = 0,
        start_visited: Any = (),
    ) -> OpenAlexWorkOutcome:
        if admission is not None and not callable(admission):
            raise ValueError("admission must be callable or None")
        if refund is not None and not callable(refund):
            raise ValueError("refund must be callable or None")
        if admission is not None and fetch_token is not None:
            raise ValueError("admission and fetch_token are mutually exclusive")
        if fetch_token is not None:
            _validate_positive_int(fetch_token, "fetch_token")
        if revision is not None:
            _validate_non_negative_int(revision, "revision")
        if observation_id is not None:
            if isinstance(observation_id, bool) or not isinstance(
                observation_id, (int, str)
            ):
                raise ValueError("observation_id must be an integer, string, or None")
            if isinstance(observation_id, str) and not observation_id.strip():
                raise ValueError("observation_id must be non-blank")
        if not isinstance(identity_provenance, str):
            raise ValueError("identity_provenance must be a string")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable or None")
        callbacks = (
            ceiling_callbacks
            if ceiling_callbacks is not None
            else self.ceiling_callbacks
        )
        if callbacks is not None and not isinstance(callbacks, OpenAlexCeilingCallbacks):
            raise ValueError(
                "ceiling_callbacks must be OpenAlexCeilingCallbacks or None"
            )
        if deadline_mono is not None:
            if isinstance(deadline_mono, bool):
                raise ValueError("deadline_mono must be a finite float or None")
            try:
                deadline_mono = float(deadline_mono)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("deadline_mono must be a finite float or None") from exc
            if not math.isfinite(deadline_mono):
                raise ValueError("deadline_mono must be a finite float or None")
        if start_path is not None and not isinstance(start_path, str):
            raise ValueError("start_path must be a string or None")
        if (
            isinstance(start_redirects, bool)
            or not isinstance(start_redirects, int)
            or start_redirects < 0
        ):
            raise ValueError("start_redirects must be a non-negative integer")
        if isinstance(start_visited, (str, bytes, Mapping)):
            raise ValueError("start_visited must be an iterable of paths")
        try:
            start_visited_paths = list(start_visited)
        except TypeError as exc:
            raise ValueError("start_visited must be an iterable of paths") from exc
        if any(not isinstance(item, str) for item in start_visited_paths):
            raise ValueError("start_visited must contain strings")

        try:
            base, requested_version = canonical_openalex_request_identity(
                arxiv_id, version
            )
        except IdentityContractError:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_INVALID_IDENTIFIER,
                reason="invalid_arxiv_identity",
            )
        requested_doi = canonical_arxiv_doi(base)
        try:
            normalized_metadata_doi = normalize_openalex_metadata_doi(metadata_doi)
        except ValueError:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_INVALID_IDENTIFIER,
                reason="invalid_metadata_doi",
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
            )
        initial_path = openalex_work_lookup_path(base, requested_version)
        start_monotonic = self.monotonic()
        deadline = start_monotonic + self.config.total_timeout_ms / 1000.0
        if deadline_mono is not None:
            deadline = min(deadline, deadline_mono)
        effective_limit = min(
            self.config.max_response_bytes, MAX_PROVIDER_RESPONSE_BYTES
        )
        current_path = initial_path
        visited = {initial_path}
        if start_path is not None:
            validated_start = validate_openalex_redirect(start_path, initial_path)
            if validated_start is None:
                raise ValueError(
                    "start_path must be a safe equivalent request path"
                )
            current_path = validated_start
            visited.add(validated_start)
        for prior_path in start_visited_paths:
            validated_prior = validate_openalex_redirect(
                prior_path, initial_path
            )
            if validated_prior is None:
                raise ValueError(
                    "start_visited must contain safe equivalent request paths"
                )
            visited.add(validated_prior)
        redirects_followed = start_redirects
        callback_hop_base = start_redirects
        sent_count = 0
        last_token = fetch_token
        last_received_at: int | None = None
        headers = {
            "Accept": "application/json",
            "User-Agent": OPENALEX_USER_AGENT,
        }
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        while True:
            remaining_seconds = deadline - self.monotonic()
            if remaining_seconds <= 0:
                return self._base_outcome(
                    OPENALEX_STATUS_TIMEOUT,
                    base=base,
                    requested_version=requested_version,
                    requested_doi=requested_doi,
                    reason="deadline_exceeded",
                    retryable=True,
                    sent_count=sent_count,
                    redirects_followed=redirects_followed,
                    fetch_token=last_token,
                    received_at_ms=last_received_at,
                    redirect_path=(
                        current_path if current_path != initial_path else None
                    ),
                )
            hop_limit = effective_limit
            if callbacks is not None:
                try:
                    if callbacks.before_request is not None:
                        allowed = callbacks.before_request(
                            redirects_followed - callback_hop_base
                        )
                        if allowed is False or (
                            allowed is not None and not bool(allowed)
                        ):
                            return self._base_outcome(
                                OPENALEX_STATUS_CEILING_EXCEEDED,
                                base=base,
                                requested_version=requested_version,
                                requested_doi=requested_doi,
                                reason="request_ceiling",
                                retryable=True,
                                sent_count=sent_count,
                                redirects_followed=redirects_followed,
                                fetch_token=last_token,
                                received_at_ms=last_received_at,
                                redirect_path=(
                                    current_path
                                    if current_path != initial_path
                                    else None
                                ),
                            )
                    if callbacks.remaining_elapsed_ms is not None:
                        remaining_ms = callbacks.remaining_elapsed_ms()
                        if remaining_ms is not None:
                            if (
                                isinstance(remaining_ms, bool)
                                or not isinstance(remaining_ms, int)
                            ):
                                raise ValueError(
                                    "remaining_elapsed_ms must return an integer or None"
                                )
                            if remaining_ms <= 0:
                                return self._base_outcome(
                                    OPENALEX_STATUS_CEILING_EXCEEDED,
                                    base=base,
                                    requested_version=requested_version,
                                    requested_doi=requested_doi,
                                    reason="elapsed_ceiling",
                                    retryable=True,
                                    sent_count=sent_count,
                                    redirects_followed=redirects_followed,
                                    fetch_token=last_token,
                                    received_at_ms=last_received_at,
                                    redirect_path=(
                                        current_path
                                        if current_path != initial_path
                                        else None
                                    ),
                                )
                            deadline = min(
                                deadline,
                                self.monotonic() + remaining_ms / 1000.0,
                            )
                            if deadline - self.monotonic() <= 0:
                                return self._base_outcome(
                                    OPENALEX_STATUS_CEILING_EXCEEDED,
                                    base=base,
                                    requested_version=requested_version,
                                    requested_doi=requested_doi,
                                    reason="elapsed_ceiling",
                                    retryable=True,
                                    sent_count=sent_count,
                                    redirects_followed=redirects_followed,
                                    fetch_token=last_token,
                                    received_at_ms=last_received_at,
                                    redirect_path=(
                                        current_path
                                        if current_path != initial_path
                                        else None
                                    ),
                                )
                    if callbacks.response_byte_ceiling is not None:
                        callback_limit = callbacks.response_byte_ceiling()
                        if callback_limit is not None:
                            if (
                                isinstance(callback_limit, bool)
                                or not isinstance(callback_limit, int)
                            ):
                                raise ValueError(
                                    "response_byte_ceiling must return an integer or None"
                                )
                            if callback_limit <= 0:
                                return self._base_outcome(
                                    OPENALEX_STATUS_CEILING_EXCEEDED,
                                    base=base,
                                    requested_version=requested_version,
                                    requested_doi=requested_doi,
                                    reason="response_ceiling",
                                    retryable=True,
                                    sent_count=sent_count,
                                    redirects_followed=redirects_followed,
                                    fetch_token=last_token,
                                    received_at_ms=last_received_at,
                                    redirect_path=(
                                        current_path
                                        if current_path != initial_path
                                        else None
                                    ),
                                )
                            hop_limit = min(effective_limit, callback_limit)
                except OpenAlexCeilingExceeded as exc:
                    return self._base_outcome(
                        OPENALEX_STATUS_CEILING_EXCEEDED,
                        base=base,
                        requested_version=requested_version,
                        requested_doi=requested_doi,
                        reason=exc.reason,
                        retryable=exc.retryable,
                        sent_count=sent_count,
                        redirects_followed=redirects_followed,
                        fetch_token=last_token,
                        received_at_ms=last_received_at,
                        redirect_path=(
                            current_path
                            if current_path != initial_path
                            else None
                        ),
                    )
            token = fetch_token
            if admission is not None:
                try:
                    admitted = admission(deadline)
                except SendRefused as exc:
                    return self._base_outcome(
                        OPENALEX_STATUS_CEILING_EXCEEDED,
                        base=base,
                        requested_version=requested_version,
                        requested_doi=requested_doi,
                        reason=exc.reason,
                        retryable=True,
                        wait_until_ms=exc.wait_until_ms,
                        sent_count=sent_count,
                        redirects_followed=redirects_followed,
                        fetch_token=last_token,
                        received_at_ms=last_received_at,
                        redirect_path=(
                            current_path
                            if current_path != initial_path
                            else None
                        ),
                    )
                if (
                    isinstance(admitted, bool)
                    or not isinstance(admitted, int)
                    or admitted <= 0
                ):
                    raise ValueError("admission returned an invalid fetch token")
                token = admitted
                if deadline - self.monotonic() <= 0:
                    if refund is not None:
                        try:
                            refund(token)
                        except Exception:
                            pass
                    return self._base_outcome(
                        OPENALEX_STATUS_TIMEOUT,
                        base=base,
                        requested_version=requested_version,
                        requested_doi=requested_doi,
                        reason="deadline_exceeded",
                        retryable=True,
                        sent_count=sent_count,
                        redirects_followed=redirects_followed,
                        fetch_token=last_token,
                        received_at_ms=last_received_at,
                        redirect_path=(
                            current_path
                            if current_path != initial_path
                            else None
                        ),
                    )
            send_started_mono = self.monotonic()
            remaining_seconds_for_send = deadline - send_started_mono
            remaining_ms = int(remaining_seconds_for_send * 1000)
            if remaining_ms <= 0:
                if admission is not None and refund is not None and token is not None:
                    try:
                        refund(token)
                    except Exception:
                        pass
                return self._base_outcome(
                    OPENALEX_STATUS_TIMEOUT,
                    base=base,
                    requested_version=requested_version,
                    requested_doi=requested_doi,
                    reason="deadline_exceeded",
                    retryable=True,
                    sent_count=sent_count,
                    redirects_followed=redirects_followed,
                    fetch_token=last_token,
                    received_at_ms=last_received_at,
                    redirect_path=(
                        current_path if current_path != initial_path else None
                    ),
                )
            request_deadline = (
                send_started_mono + self.config.timeout_ms / 1000.0
            )
            send_deadline = min(deadline, request_deadline)
            send_timeout_ms = max(1, min(self.config.timeout_ms, remaining_ms))
            request_limited = request_deadline < deadline
            timeout_reason = (
                "request_timeout" if request_limited else "deadline_exceeded"
            )
            request = HttpRequest(
                method="GET",
                scheme="https",
                host=OPENALEX_API_HOST,
                port=OPENALEX_API_PORT,
                path=current_path,
                headers=dict(headers),
                max_response_bytes=hop_limit,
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
            receipt = self._sample_clock(clock)
            last_received_at = receipt
            if self.monotonic() > send_deadline:
                return self._base_outcome(
                    OPENALEX_STATUS_TIMEOUT,
                    base=base,
                    requested_version=requested_version,
                    requested_doi=requested_doi,
                    reason=timeout_reason,
                    retryable=True,
                    sent_count=sent_count,
                    redirects_followed=redirects_followed,
                    fetch_token=last_token,
                    received_at_ms=receipt,
                )
            if transport_error is not None:
                return self._base_outcome(
                    OPENALEX_STATUS_TIMEOUT
                    if transport_error == "timeout"
                    else OPENALEX_STATUS_NETWORK_ERROR,
                    base=base,
                    requested_version=requested_version,
                    requested_doi=requested_doi,
                    reason=PROVIDER_TIMEOUT
                    if transport_error == "timeout"
                    else "network_error",
                    retryable=True,
                    sent_count=sent_count,
                    redirects_followed=redirects_followed,
                    fetch_token=last_token,
                    received_at_ms=receipt,
                )
            provider_response = self._normalize_transport_response(raw_response)
            if provider_response is None:
                return self._base_outcome(
                    OPENALEX_STATUS_NETWORK_ERROR,
                    base=base,
                    requested_version=requested_version,
                    requested_doi=requested_doi,
                    reason="network_error",
                    retryable=True,
                    sent_count=sent_count,
                    redirects_followed=redirects_followed,
                    fetch_token=last_token,
                    received_at_ms=receipt,
                )
            outcome = classify_openalex_response(
                provider_response,
                base,
                requested_version,
                now_ms=receipt,
                max_response_bytes=hop_limit,
                source_version=self.config.source_version,
                observation_id=observation_id,
                fetch_token=last_token,
                revision=revision,
                identity_provenance=identity_provenance,
                metadata_doi=normalized_metadata_doi,
            )
            if outcome.status == OPENALEX_STATUS_REDIRECT:
                redirect_path = outcome.redirect_path
                if redirect_path is None or redirect_path in visited:
                    return replace(
                        outcome,
                        status=OPENALEX_STATUS_REDIRECT_REJECTED,
                        reason="redirect_loop",
                        redirect_path=None,
                        sent=True,
                        sent_count=sent_count,
                        fetch_token=last_token,
                        redirects_followed=redirects_followed,
                    )
                if redirects_followed >= self.config.max_redirects:
                    return replace(
                        outcome,
                        status=OPENALEX_STATUS_REDIRECT_REJECTED,
                        reason="too_many_redirects",
                        redirect_path=None,
                        sent=True,
                        sent_count=sent_count,
                        fetch_token=last_token,
                        redirects_followed=redirects_followed,
                    )
                visited.add(redirect_path)
                current_path = redirect_path
                redirects_followed += 1
                continue
            return replace(
                outcome,
                sent=True,
                sent_count=sent_count,
                fetch_token=last_token,
                redirects_followed=redirects_followed,
                received_at_ms=receipt,
            )

    def _normalize_transport_response(self, raw: Any) -> ProviderResponse | None:
        if isinstance(raw, ProviderResponse):
            source = raw
        elif isinstance(raw, HttpResponse) or all(
            hasattr(raw, attribute)
            for attribute in ("status", "body", "text", "headers", "error_class")
        ):
            raw_body = raw.body if isinstance(raw, HttpResponse) else getattr(raw, "body")
            raw_text = raw.text if isinstance(raw, HttpResponse) else getattr(raw, "text")
            use_text = raw_text is not None and (raw_text != "" or raw_body is None)
            source = ProviderResponse(
                status=raw.status if isinstance(raw, HttpResponse) else getattr(raw, "status"),
                body=None if use_text else raw_body,
                text=raw_text if use_text else (None if raw_text == "" else raw_text),
                headers=bounded_response_headers(raw.headers if isinstance(raw, HttpResponse) else getattr(raw, "headers")),
                error_class=raw.error_class if isinstance(raw, HttpResponse) else getattr(raw, "error_class"),
            )
        else:
            return None
        if source.error_class:
            return ProviderResponse(
                status=source.status,
                headers=bounded_response_headers(source.headers),
                error_class=source.error_class,
            )
        return ProviderResponse(
            status=source.status,
            body=source.body if source.text is None else None,
            text=source.text,
            headers=bounded_response_headers(source.headers),
            error_class=None,
        )


def fetch_openalex_work(
    arxiv_id: Any,
    version: Any = None,
    *,
    transport: Transport | None = None,
    config: OpenAlexConfig | None = None,
    clock: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    ceiling_callbacks: OpenAlexCeilingCallbacks | None = None,
    observation_id: int | str | None = None,
    fetch_token: int | None = None,
    revision: int | None = None,
    identity_provenance: str = "verified_exact",
    metadata_doi: Any = None,
    deadline_mono: float | None = None,
    admission: Callable[[float], int] | None = None,
    refund: Callable[[int], Any] | None = None,
) -> OpenAlexWorkOutcome:
    adapter = OpenAlexWorkAdapter(
        transport=transport,
        config=config,
        clock=clock,
        monotonic=monotonic,
        ceiling_callbacks=ceiling_callbacks,
    )
    return adapter.fetch(
        arxiv_id,
        version,
        observation_id=observation_id,
        fetch_token=fetch_token,
        revision=revision,
        identity_provenance=identity_provenance,
        metadata_doi=metadata_doi,
        deadline_mono=deadline_mono,
        admission=admission,
        refund=refund,
    )


__all__ = [
    "DEFAULT_MAX_REDIRECTS",
    "DEFAULT_TIMEOUT_MS",
    "DEFAULT_TOTAL_TIMEOUT_MS",
    "OPENALEX_USER_AGENT",
    "OpenAlexCeilingCallbacks",
    "OpenAlexCeilingExceeded",
    "OpenAlexConfig",
    "OpenAlexWorkAdapter",
    "default_openalex_https_transport",
    "fetch_openalex_work",
    "openalex_work_request",
]
