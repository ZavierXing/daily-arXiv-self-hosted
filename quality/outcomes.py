"""Offline source outcome classification and explicit declaration parsing."""

from __future__ import annotations

import json
import math
import re
import time
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Mapping
from urllib.parse import urlparse

from quality.models import (
    MAX_ARXIV_ID_LENGTH,
    MAX_ARXIV_VERSION_DIGITS,
    MAX_DECLARATION_TEXT_LENGTH,
    MAX_DECLARED_REPOSITORIES,
    MAX_GITHUB_DECLARATION_URL_LENGTH,
    MAX_GITHUB_REDIRECT_URL_LENGTH,
    MAX_PROVIDER_JSON_ABS_NUMBER,
    MAX_PROVIDER_JSON_COLLECTION_SIZE,
    MAX_PROVIDER_JSON_DEPTH,
    MAX_PROVIDER_JSON_NODES,
    MAX_PROVIDER_JSON_STRING_LENGTH,
    MAX_PROVIDER_RESPONSE_BYTES,
    MAX_PROVIDER_TIMESTAMP_LENGTH,
    CITATION_ACCEPTED,
    CITATION_CONFLICTING_ID,
    CITATION_MATCHED_WITHOUT_COUNT,
    CITATION_MISSING_RETURNED_ID,
    CITATION_NOT_INDEXED,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_MALFORMED,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_PROTOCOL_ERROR,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    PROVIDER_TIMEOUT,
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_IDENTITY_MISMATCH,
    REPOSITORY_INACCESSIBLE,
    REPOSITORY_REDIRECT_ALLOWED,
    REPOSITORY_REDIRECT_REJECTED,
    SQLITE_MAX_INT,
)

def _parse_provider_wire_json(raw: str) -> Any:
    def reject_constant(token: str) -> Any:
        raise ValueError(f"Non-standard JSON constant {token!r}")

    def reject_duplicate_object_pairs(
        pairs: list[tuple[str, Any]],
    ) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate JSON object key: {key!r}")
            result[key] = value
        return result

    return json.loads(
        raw,
        object_pairs_hook=reject_duplicate_object_pairs,
        parse_constant=reject_constant,
    )


SEMANTIC_SCHOLAR_LOOKUP_FIELDS = ("externalIds", "citationCount")
GITHUB_API_HOST = "api.github.com"
GITHUB_REPOSITORY_HOSTS = frozenset({"github.com", "www.github.com"})

_OWNER_RE = re.compile(r"\A[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})\Z")
_REPO_RE = re.compile(r"\A[A-Za-z0-9._-]{1,100}\Z")
_NEW_ARXIV_BASE_RE = re.compile(r"\A\d{4}\.\d{4,5}\Z")
_LEGACY_ARXIV_BASE_RE = re.compile(r"\A[a-z-]+(?:\.[A-Z]{2})?/\d{7}\Z")
_ARXIV_VERSION_SUFFIX_RE = re.compile(r"\A(?P<base>.+?)v(?P<version>\d+)\Z")
_GITHUB_FULL_URL_RE = re.compile(r"(?i)https?://[^\s<>'\"`]+")
_GITHUB_BARE_URL_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9@._/=-])(?:www\.)?github\.com/[^\s<>'\"`]+"
)
_HEADER_SAFE_RE = re.compile(r"[^A-Za-z0-9-]")
_URL_TRAILING_PUNCTUATION = ".,:!?)]}>'\"`"
_MAX_WAIT_MS = 365 * 24 * 60 * 60 * 1000
_ISO_TIMESTAMP_RE = re.compile(
    r"\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?"
    r"(?:Z|(?P<sign>[+-])(?P<offset_hour>\d{2}):(?P<offset_minute>\d{2}))\Z"
)
_QUOTA_TEXT_MARKERS = (
    "rate limit exceeded",
    "ratelimit exceeded",
    "rate_limit_exceeded",
    "quota exceeded",
    "quota_exceeded",
    "quota has been exceeded",
    "quota limit exceeded",
    "quota exhausted",
    "exceeded your quota",
    "exceeded your rate limit",
    "too many requests",
    "resource exhausted",
    "resource_exhausted",
    "rate_limit_error",
)
_TIMEOUT_ERROR_CODES = frozenset({"timeout", "timed_out", "deadline_exceeded"})
_NETWORK_ERROR_CODES = frozenset(
    {
        "network_error",
        "connection_reset",
        "connection_refused",
        "connection_aborted",
        "connection_error",
        "dns_error",
        "tls_error",
        "ssl_error",
        "socket_error",
        "read_error",
        "remote_disconnected",
        "network_pre_send",
        "network_post_send",
        "http_client_error",
    }
)
_ALLOWED_REASON_CODES: dict[str, frozenset[str]] = {
    "timeout": frozenset({PROVIDER_TIMEOUT}),
    "network_error": _NETWORK_ERROR_CODES,
    "server_error": frozenset({"server_error"}),
    "rate_limited": frozenset({"rate_limited", "quota_exhausted"}),
    "authorization_failure": frozenset({"authorization_failure"}),
    "malformed": frozenset(
        {
            "malformed",
            "invalid_json",
            "invalid_citation_count",
            "missing_public_visibility",
            "invalid_private",
            "invalid_visibility",
            "missing_archived",
            "invalid_archived",
            "invalid_stars",
            "invalid_forks",
            "invalid_pushed_at",
            "response_too_large",
        }
    ),
    "protocol_error": frozenset({"protocol_error"}),
    "matched_without_count": frozenset({"matched_without_count"}),
    "missing_returned_id": frozenset(
        {"missing_returned_id", "malformed_returned_id"}
    ),
    "conflicting_id": frozenset({"conflicting_id"}),
    "not_indexed": frozenset({"not_indexed"}),
    "inaccessible": frozenset(
        {
            "inaccessible",
            "private_or_missing",
            "legal_block",
            "private",
            "visibility_private",
            "visibility_internal",
            "repository_inaccessible",
        }
    ),
    "identity_mismatch": frozenset(
        {"identity_mismatch", "returned_repository_mismatch"}
    ),
    "redirect_allowed": frozenset({"approved_api_identity"}),
    "redirect_rejected": frozenset({"unapproved_redirect"}),
}
_REASON_FALLBACKS: dict[str, str] = {
    "timeout": PROVIDER_TIMEOUT,
    "network_error": PROVIDER_NETWORK_ERROR,
    "server_error": PROVIDER_SERVER_ERROR,
    "rate_limited": PROVIDER_RATE_LIMITED,
    "authorization_failure": PROVIDER_AUTH_FAILURE,
    "malformed": PROVIDER_MALFORMED,
    "protocol_error": PROVIDER_PROTOCOL_ERROR,
    "matched_without_count": CITATION_MATCHED_WITHOUT_COUNT,
    "missing_returned_id": CITATION_MISSING_RETURNED_ID,
    "conflicting_id": CITATION_CONFLICTING_ID,
    "not_indexed": CITATION_NOT_INDEXED,
    "inaccessible": REPOSITORY_INACCESSIBLE,
    "identity_mismatch": REPOSITORY_IDENTITY_MISMATCH,
    "redirect_allowed": "approved_api_identity",
    "redirect_rejected": REPOSITORY_REDIRECT_REJECTED,
}
_SUCCESS_OUTCOMES = frozenset(
    {
        CITATION_ACCEPTED,
        "matched_count",
        "observed",
        REPOSITORY_ACCESSIBLE,
        REPOSITORY_ARCHIVED,
    }
)


def sanitize_outcome_reason(outcome: str, reason: Any) -> str | None:
    """Return only a documented fixed reason code; never arbitrary exception text."""
    if outcome in _SUCCESS_OUTCOMES:
        return None
    if reason is None:
        return None
    if not isinstance(reason, str):
        return _REASON_FALLBACKS.get(outcome, outcome)
    value = reason.strip().lower()
    if outcome in ("server_error", "protocol_error") and re.fullmatch(
        r"http_[0-9]{3}", value
    ):
        return value
    allowed = _ALLOWED_REASON_CODES.get(outcome)
    if allowed is not None and value in allowed:
        return value
    return _REASON_FALLBACKS.get(outcome, outcome)
_AUTH_TEXT_MARKERS = (
    "invalid api key",
    "invalid_api_key",
    "invalid key",
    "unauthorized",
    "authentication failed",
    "invalid credentials",
    "bad credentials",
    "not authorized",
)
_AUTH_TEXT_RE = re.compile(
    r"(?i)(?:"
    r"\bapi[_\s-]?key\b[^.\n]{0,40}\b(?:invalid|expired|revoked|missing|required)\b"
    r"|\b(?:invalid|expired|revoked|missing)\b[^.\n]{0,20}\bapi[_\s-]?key\b"
    r"|\binvalid[_\s-]?key\b"
    r"|\binvalid\s+token\b"
    r")"
)
# Any scheme URI token (including data:, mailto:, ftp:) is claimed as a whole so a
# GitHub-looking path inside a non-HTTP URI can never be extracted as a declaration.
# An authority URI is still recognized when a prose label directly precedes it (Code:https://).
_ANY_URI_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9+._-])(?:"
    r"[a-z][a-z0-9+.-]*://"
    r"|[a-z][a-z0-9+.-]*:(?!//|https?://)"
    r")[^\s<>'\"`]+"
)


@dataclass(frozen=True)
class ProviderResponse:
    status: int | None
    body: Any = None
    text: str | None = None
    headers: Mapping[str, Any] = field(default_factory=dict)
    error_class: str | None = None


@dataclass(frozen=True)
class SourceOutcome:
    outcome: str
    accepted: bool = False
    category: str = ""
    value: int | None = None
    reason: str | None = None
    returned_arxiv_id: str | None = None
    retry_after_ms: int | None = None
    paused: bool = False
    rate_limited: bool = False
    authorization_failure: bool = False
    no_record: bool = False
    definitive_inaccessible: bool = False
    facts: dict[str, Any] = field(default_factory=dict)
    canonical_repo: str | None = None
    requested_arxiv_id: str | None = None
    requested_repo: str | None = None
    returned_repo: str | None = None
    redirect_url: str | None = None
    http_status: int | None = None


@dataclass(frozen=True)
class CanonicalRepository:
    key: str
    owner: str
    repo: str
    canonical_url: str


def parse_provider_arxiv_id(
    raw: Any,
) -> tuple[str, int, bool] | None:
    """Parse a provider-returned arXiv identifier, rejecting free-form URLs."""
    if not isinstance(raw, str):
        return None
    if len(raw) > MAX_ARXIV_ID_LENGTH:
        return None
    value = raw.strip()
    if not value or "://" in value or any(ch.isspace() for ch in value):
        return None
    match = _ARXIV_VERSION_SUFFIX_RE.match(value)
    if match is not None:
        base = match.group("base")
        version_text = match.group("version")
        if len(version_text) > MAX_ARXIV_VERSION_DIGITS:
            return None
        version = int(version_text)
        if version < 1:
            return None
        has_version = True
    else:
        base = value
        version = 0
        has_version = False
    if not (
        _NEW_ARXIV_BASE_RE.match(base) or _LEGACY_ARXIV_BASE_RE.match(base)
    ):
        return None
    return base, version, has_version


def strict_normalize_arxiv_id(raw: Any) -> str | None:
    parsed = parse_provider_arxiv_id(raw)
    return parsed[0] if parsed is not None else None


def semantic_scholar_lookup_path(arxiv_id: str) -> str:
    """Return the fixed exact-ID Graph API path without any title or DOI fallback."""
    parsed = parse_provider_arxiv_id(arxiv_id)
    if parsed is None:
        raise ValueError(f"Invalid arXiv identifier: {arxiv_id!r}")
    return f"/graph/v1/paper/arXiv:{parsed[0]}?fields=externalIds,citationCount"


def _header_value(headers: Mapping[str, Any], name: str) -> str | None:
    if not headers:
        return None
    target = _HEADER_SAFE_RE.sub("", name).lower()
    for key, value in headers.items():
        if _HEADER_SAFE_RE.sub("", str(key)).lower() == target and value is not None:
            return str(value).strip()
    return None


def is_valid_provider_timestamp(value: Any) -> bool:
    """Validate an optional provider timestamp as UTF-8-representable ISO-8601 time."""
    if (
        not isinstance(value, str)
        or not value
        or len(value) > MAX_PROVIDER_TIMESTAMP_LENGTH
    ):
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    match = _ISO_TIMESTAMP_RE.match(value)
    if match is None:
        return False
    offset_hour = match.group("offset_hour")
    offset_minute = match.group("offset_minute")
    if offset_hour is not None:
        if int(offset_hour) > 23 or int(offset_minute) > 59:
            return False
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return False
    return parsed.tzinfo is not None


def _bounded_wait_ms(seconds: float | None) -> int | None:
    if seconds is None or not math.isfinite(seconds) or seconds < 0:
        return None
    milliseconds = seconds * 1000.0
    if not math.isfinite(milliseconds) or milliseconds > _MAX_WAIT_MS:
        return None
    return int(round(milliseconds))


def _parse_wait_ms(response: ProviderResponse, *, now_ms: int | None = None) -> int | None:
    waits: list[int] = []
    retry_after = _header_value(response.headers, "Retry-After")
    if retry_after and len(retry_after) <= 64:
        seconds: float | None = None
        try:
            seconds = float(retry_after)
        except (ValueError, OverflowError):
            try:
                dt = parsedate_to_datetime(retry_after)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                now_s = (now_ms / 1000.0) if now_ms is not None else time.time()
                delta = dt.timestamp() - now_s
                if math.isfinite(delta) and delta >= 0:
                    seconds = delta
            except (TypeError, ValueError, OverflowError, OSError):
                seconds = None
        wait = _bounded_wait_ms(seconds)
        if wait is not None:
            waits.append(wait)

    reset_header = _header_value(response.headers, "X-RateLimit-Reset")
    if reset_header and re.fullmatch(r"[0-9]{1,18}", reset_header):
        reset_s = int(reset_header)
        now_ms_value = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        delta_ms = reset_s * 1000 - now_ms_value
        if delta_ms < 0:
            delta_ms = 0
        if delta_ms <= _MAX_WAIT_MS:
            waits.append(int(delta_ms))

    return max(waits) if waits else None


def _response_text(response: ProviderResponse) -> str:
    text = ""
    if response.text is not None:
        text = str(response.text)
    elif response.body is not None:
        if isinstance(response.body, (dict, list)):
            try:
                _validate_bounded_json_value(response.body)
                text = json.dumps(response.body, ensure_ascii=False)
            except (TypeError, ValueError, RecursionError):
                return ""
        elif isinstance(response.body, bytes):
            try:
                text = response.body[: MAX_PROVIDER_RESPONSE_BYTES + 1].decode(
                    "utf-8", errors="ignore"
                )
            except UnicodeDecodeError:
                return ""
        else:
            text = str(response.body)
    return text[: MAX_PROVIDER_RESPONSE_BYTES + 1]


def _looks_like_auth_failure(response: ProviderResponse) -> bool:
    lowered = _response_text(response).lower()
    return any(marker in lowered for marker in _AUTH_TEXT_MARKERS) or bool(
        _AUTH_TEXT_RE.search(lowered)
    )


def _looks_like_rate_limit(response: ProviderResponse) -> bool:
    remaining = _header_value(response.headers, "X-RateLimit-Remaining")
    if remaining == "0":
        return True
    lowered = _response_text(response).lower()
    return any(marker in lowered for marker in _QUOTA_TEXT_MARKERS)


def _strict_utf8_byte_len(value: str, *, label: str) -> int:
    try:
        return len(value.encode("utf-8", errors="strict"))
    except UnicodeEncodeError as exc:
        raise ValueError(f"{label} is not valid UTF-8") from exc


def _captured_utf8_byte_len(value: str) -> int:
    return len(value.encode("utf-8", errors="surrogatepass"))


def _validate_bounded_json_value(value: Any) -> None:
    # Iterative structural validation with a conservative lower bound on compact
    # JSON size. The lower bound never exceeds the actual encoding, so boundary
    # payloads are decided by the exact compact UTF-8 size check afterward.
    stack: list[tuple[Any, int]] = [(value, 1)]
    node_count = 0
    lower_bound = 0
    while stack:
        current, depth = stack.pop()
        node_count += 1
        if depth > MAX_PROVIDER_JSON_DEPTH:
            raise ValueError("JSON body nesting is too deep")
        if node_count > MAX_PROVIDER_JSON_NODES:
            raise ValueError("JSON body has too many values")
        if isinstance(current, dict):
            if len(current) > MAX_PROVIDER_JSON_COLLECTION_SIZE:
                raise ValueError("JSON body object is too large")
            lower_bound += 2 + max(0, len(current) - 1)
            for key, item in current.items():
                if not isinstance(key, str):
                    raise ValueError("JSON object key is not a string")
                if len(key) > MAX_PROVIDER_JSON_STRING_LENGTH:
                    raise ValueError("JSON object key is too long")
                lower_bound += _captured_utf8_byte_len(key) + 3
                stack.append((item, depth + 1))
        elif isinstance(current, (list, tuple)):
            if len(current) > MAX_PROVIDER_JSON_COLLECTION_SIZE:
                raise ValueError("JSON body array is too large")
            lower_bound += 2 + max(0, len(current) - 1)
            stack.extend((item, depth + 1) for item in current)
        elif isinstance(current, str):
            if len(current) > MAX_PROVIDER_JSON_STRING_LENGTH:
                raise ValueError("JSON string value is too long")
            lower_bound += _captured_utf8_byte_len(current) + 2
        elif isinstance(current, bool):
            lower_bound += 4
        elif isinstance(current, int):
            if abs(current) > MAX_PROVIDER_JSON_ABS_NUMBER:
                raise ValueError("JSON number is out of range")
            lower_bound += 1
        elif isinstance(current, float):
            if not math.isfinite(current):
                raise ValueError("JSON number is not finite")
            if abs(current) > MAX_PROVIDER_JSON_ABS_NUMBER:
                raise ValueError("JSON number is out of range")
            lower_bound += 1
        elif current is None:
            lower_bound += 4
        else:
            raise ValueError("JSON value has an unsupported type")
        if lower_bound > MAX_PROVIDER_RESPONSE_BYTES:
            raise ValueError("Response body exceeds the byte limit")
    if lower_bound > MAX_PROVIDER_RESPONSE_BYTES:
        raise ValueError("Response body exceeds the byte limit")


def _strict_compact_json_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8", errors="strict")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ValueError("JSON body cannot be encoded as strict UTF-8") from exc


def _validate_decoded_json_size(value: Any) -> None:
    _validate_bounded_json_value(value)
    if len(_strict_compact_json_bytes(value)) > MAX_PROVIDER_RESPONSE_BYTES:
        raise ValueError("Response body exceeds the byte limit")


def _validate_response_payload_for_classifier(
    response: ProviderResponse, payload: dict[str, Any]
) -> None:
    # Wire text/bytes were already bounded by their exact wire byte length. Do not
    # re-encode them to compare size because JSON literals such as 1e9 can expand
    # under Python serialization; only validate strict structural/Unicode form.
    if isinstance(response.body, dict):
        _validate_decoded_json_size(payload)
    else:
        _strict_compact_json_bytes(payload)


def _response_json_object(response: ProviderResponse) -> dict[str, Any]:
    if isinstance(response.body, str):
        if _strict_utf8_byte_len(response.body, label="Response body") > MAX_PROVIDER_RESPONSE_BYTES:
            raise ValueError("Response body exceeds the byte limit")
        raw: str = response.body
    elif isinstance(response.body, bytes):
        if len(response.body) > MAX_PROVIDER_RESPONSE_BYTES:
            raise ValueError("Response body exceeds the byte limit")
        raw = response.body.decode("utf-8", errors="strict")
    elif isinstance(response.body, dict):
        _validate_bounded_json_value(response.body)
        return response.body
    elif response.text is not None:
        if _strict_utf8_byte_len(response.text, label="Response text") > MAX_PROVIDER_RESPONSE_BYTES:
            raise ValueError("Response body exceeds the byte limit")
        raw = response.text
    else:
        raise ValueError("Missing JSON body")
    parsed = _parse_provider_wire_json(raw)
    if not isinstance(parsed, dict):
        raise ValueError("JSON body is not an object")
    _validate_bounded_json_value(parsed)
    return parsed


def _error_outcome(response: ProviderResponse, *, status: int | None) -> SourceOutcome:
    raw_error = str(response.error_class or "").strip().lower()
    if raw_error in _TIMEOUT_ERROR_CODES:
        return SourceOutcome(
            outcome=PROVIDER_TIMEOUT,
            category="transient",
            reason=PROVIDER_TIMEOUT,
            http_status=status,
        )
    reason = raw_error if raw_error in _NETWORK_ERROR_CODES else PROVIDER_NETWORK_ERROR
    return SourceOutcome(
        outcome=PROVIDER_NETWORK_ERROR,
        category="transient",
        reason=reason,
        http_status=status,
    )


def _safe_status(response: ProviderResponse) -> int | None:
    if response.status is None or isinstance(response.status, bool):
        return None
    try:
        return int(response.status)
    except (TypeError, ValueError, OverflowError):
        return None


def _classify_semantic_scholar_impl(
    response: ProviderResponse,
    requested_base: str,
    *,
    now_ms: int | None = None,
) -> SourceOutcome:
    status = _safe_status(response)
    if response.error_class or status is None:
        return _error_outcome(response, status=status)

    if status == 200:
        try:
            payload = _response_json_object(response)
            _validate_response_payload_for_classifier(response, payload)
        except (
            ValueError,
            TypeError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            RecursionError,
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_json",
                http_status=status,
            )
        external = payload.get("externalIds")
        raw_returned = external.get("ArXiv") if isinstance(external, dict) else None
        if not isinstance(raw_returned, str) or not raw_returned.strip():
            return SourceOutcome(
                outcome=CITATION_MISSING_RETURNED_ID,
                category="no_count",
                reason=CITATION_MISSING_RETURNED_ID,
                http_status=status,
            )
        returned = parse_provider_arxiv_id(raw_returned)
        if returned is None:
            return SourceOutcome(
                outcome=CITATION_MISSING_RETURNED_ID,
                category="no_count",
                reason="malformed_returned_id",
                http_status=status,
            )
        returned_base = returned[0]
        if returned_base != requested_base:
            return SourceOutcome(
                outcome=CITATION_CONFLICTING_ID,
                category="no_count",
                reason=CITATION_CONFLICTING_ID,
                returned_arxiv_id=returned_base,
                http_status=status,
            )
        if "citationCount" not in payload or payload.get("citationCount") is None:
            return SourceOutcome(
                outcome=CITATION_MATCHED_WITHOUT_COUNT,
                category="no_count",
                reason=CITATION_MATCHED_WITHOUT_COUNT,
                returned_arxiv_id=returned_base,
                http_status=status,
            )
        count = payload.get("citationCount")
        if (
            isinstance(count, bool)
            or not isinstance(count, int)
            or count < 0
            or count > SQLITE_MAX_INT
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_citation_count",
                returned_arxiv_id=returned_base,
                http_status=status,
            )
        return SourceOutcome(
            outcome=CITATION_ACCEPTED,
            accepted=True,
            category="accepted",
            value=count,
            returned_arxiv_id=returned_base,
            http_status=status,
        )

    if status == 404:
        return SourceOutcome(
            outcome=CITATION_NOT_INDEXED,
            category="not_indexed",
            reason=CITATION_NOT_INDEXED,
            no_record=True,
            http_status=status,
        )
    if status == 429:
        return SourceOutcome(
            outcome=PROVIDER_RATE_LIMITED,
            category="provider_pause",
            reason=PROVIDER_RATE_LIMITED,
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            paused=True,
            rate_limited=True,
            http_status=status,
        )
    if status == 401:
        return SourceOutcome(
            outcome=PROVIDER_AUTH_FAILURE,
            category="provider_pause",
            reason=PROVIDER_AUTH_FAILURE,
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            paused=True,
            authorization_failure=True,
            http_status=status,
        )
    if status == 403:
        if not _looks_like_auth_failure(response) and _looks_like_rate_limit(response):
            return SourceOutcome(
                outcome=PROVIDER_RATE_LIMITED,
                category="provider_pause",
                reason="quota_exhausted",
                retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
                paused=True,
                rate_limited=True,
                http_status=status,
            )
        return SourceOutcome(
            outcome=PROVIDER_AUTH_FAILURE,
            category="provider_pause",
            reason=PROVIDER_AUTH_FAILURE,
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            paused=True,
            authorization_failure=True,
            http_status=status,
        )
    if 500 <= status < 600:
        return SourceOutcome(
            outcome=PROVIDER_SERVER_ERROR,
            category="transient",
            reason=f"http_{status}",
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            http_status=status,
        )
    return SourceOutcome(
        outcome=PROVIDER_PROTOCOL_ERROR,
        category="protocol_failure",
        reason=f"http_{status}",
        http_status=status,
    )


def classify_semantic_scholar_response(
    response: ProviderResponse,
    requested_arxiv_id: str,
    *,
    now_ms: int | None = None,
) -> SourceOutcome:
    """Classify one recorded Graph API lookup response without performing I/O."""
    requested = parse_provider_arxiv_id(requested_arxiv_id)
    if requested is None:
        raise ValueError(f"Invalid arXiv identifier: {requested_arxiv_id!r}")
    requested_base = requested[0]
    outcome = _classify_semantic_scholar_impl(
        response, requested_base, now_ms=now_ms
    )
    return replace(outcome, requested_arxiv_id=requested_base)


def _strip_url_token(token: str) -> str:
    value = token
    punctuation = set(_URL_TRAILING_PUNCTUATION)
    while value and value[-1] in punctuation:
        if value[-1] == "." and (
            value.endswith("/.") or value.endswith("/..") or value.endswith("..")
        ):
            break
        if (
            value[-1] in ".,"
            and len(value) >= 2
            and value[-2] == value[-1]
        ):
            break
        value = value[:-1]
    return value


def _canonical_repository_components(
    owner: str,
    repo: str,
    *,
    allow_git_suffix: bool,
) -> CanonicalRepository | None:
    if allow_git_suffix and repo.lower().endswith(".git"):
        repo = repo[:-4]
    if not _OWNER_RE.match(owner) or not _REPO_RE.match(repo):
        return None
    if repo in (".", "..") or repo.endswith("."):
        return None
    key = f"{owner}/{repo}".lower()
    return CanonicalRepository(
        key=key,
        owner=owner,
        repo=repo,
        canonical_url=f"https://github.com/{owner}/{repo}",
    )


def _parse_url_authority(
    raw_url: str,
) -> tuple[str, str, str, int | None] | None:
    try:
        parsed = urlparse(raw_url)
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    netloc = parsed.netloc
    if ":" in netloc:
        if netloc.count(":") != 1:
            return None
        _host_part, port_part = netloc.rsplit(":", 1)
        if not re.fullmatch(r"[0-9]+", port_part):
            return None
    try:
        host = (parsed.hostname or "").lower()
        port = parsed.port
    except ValueError:
        return None
    if not host:
        return None
    if port is not None and port != (443 if scheme == "https" else 80):
        return None
    return scheme, host, parsed.path, port


def _repository_from_declaration_url(token: str) -> CanonicalRepository | None:
    if len(token) > MAX_GITHUB_DECLARATION_URL_LENGTH:
        return None
    value = _strip_url_token(token)
    if not value or len(value) > MAX_GITHUB_DECLARATION_URL_LENGTH:
        return None
    if ";" in value:
        return None
    if "://" not in value:
        value = f"https://{value}"
    try:
        parsed = urlparse(value)
    except ValueError:
        return None
    authority = _parse_url_authority(value)
    if authority is None:
        return None
    _scheme, host, _path, _port = authority
    if host not in GITHUB_REPOSITORY_HOSTS:
        return None
    if parsed.params or ";" in parsed.path:
        return None
    raw_path = parsed.path
    if not raw_path.startswith("/"):
        return None
    rest = raw_path[1:]
    if rest.endswith("/"):
        rest = rest[:-1]
    if not rest:
        return None
    segments = rest.split("/")
    if len(segments) < 2 or any(not segment for segment in segments):
        return None
    if any(segment in (".", "..") for segment in segments):
        return None
    if any(";" in segment or "%" in segment or "\\" in segment for segment in segments):
        return None
    if len(segments) > 2:
        for segment in segments[2:]:
            if not re.match(r"\A[A-Za-z0-9._~-]+\Z", segment):
                return None
    return _canonical_repository_components(
        segments[0], segments[1], allow_git_suffix=True
    )


def parse_github_declarations(text: str | None) -> tuple[CanonicalRepository, ...]:
    """Extract canonical GitHub repository identities from explicit metadata text."""
    if not text:
        return ()
    source = str(text)
    if len(source) > MAX_DECLARATION_TEXT_LENGTH:
        return ()
    candidates: list[tuple[int, CanonicalRepository]] = []
    uri_spans: list[tuple[int, int]] = []
    for match in _ANY_URI_RE.finditer(source):
        start, end = match.span()
        if any(lo <= start < hi for lo, hi in uri_spans):
            continue
        uri_spans.append((start, end))
        token = match.group(0)
        if re.match(r"(?i)^https?://", token):
            repository = _repository_from_declaration_url(token)
            if repository is not None:
                candidates.append((start, repository))
                if len(candidates) > MAX_DECLARED_REPOSITORIES:
                    return ()
    for match in _GITHUB_BARE_URL_RE.finditer(source):
        start = match.start()
        if any(lo <= start < hi for lo, hi in uri_spans):
            continue
        repository = _repository_from_declaration_url(match.group(0))
        if repository is not None:
            candidates.append((start, repository))
            if len(candidates) > MAX_DECLARED_REPOSITORIES:
                return ()
    found: dict[str, CanonicalRepository] = {}
    for _start, repository in sorted(candidates, key=lambda item: item[0]):
        if repository.key not in found:
            found[repository.key] = repository
            if len(found) > MAX_DECLARED_REPOSITORIES:
                return ()
    return tuple(found.values())


def parse_github_declarations_from_fields(*texts: str | None) -> tuple[CanonicalRepository, ...]:
    """Extract declarations in deterministic order across metadata text fields."""
    combined: list[str] = []
    total_length = 0
    for text in texts:
        if text:
            value = str(text)
            total_length += len(value) + (1 if combined else 0)
            if total_length > MAX_DECLARATION_TEXT_LENGTH:
                return ()
            combined.append(value)
    return parse_github_declarations("\n".join(combined))


def parse_github_response_full_name(raw: Any) -> CanonicalRepository | None:
    """Parse the GitHub API ``full_name`` field as exactly two name components."""
    if not isinstance(raw, str):
        return None
    if not raw or len(raw) > 160 or any(ch.isspace() for ch in raw):
        return None
    parts = raw.split("/")
    if len(parts) != 2:
        return None
    return _canonical_repository_components(parts[0], parts[1], allow_git_suffix=False)


def _exact_github_url_segments(raw_url: str) -> list[str] | None:
    if len(raw_url) > MAX_GITHUB_REDIRECT_URL_LENGTH:
        return None
    if ";" in raw_url:
        return None
    authority = _parse_url_authority(raw_url)
    if authority is None:
        return None
    _scheme, _host, _path, _port = authority
    try:
        parsed = urlparse(raw_url)
    except ValueError:
        return None
    if parsed.params or ";" in parsed.path:
        return None
    raw_path = parsed.path
    if not raw_path.startswith("/"):
        return None
    rest = raw_path[1:]
    if rest.endswith("/"):
        rest = rest[:-1]
    if not rest:
        return None
    segments = rest.split("/")
    if any(not segment for segment in segments):
        return None
    if any(segment in (".", "..") for segment in segments):
        return None
    if any(";" in segment or "%" in segment or "\\" in segment for segment in segments):
        return None
    return segments


def canonical_repository_from_identity(raw: str | None) -> CanonicalRepository | None:
    """Parse an exact ``owner/repo`` or GitHub repository URL (not free text)."""
    if not isinstance(raw, str):
        return None
    value = raw.strip()
    if not value or any(ch.isspace() for ch in value):
        return None
    if "://" in value or value.lower().startswith(
        ("github.com/", "www.github.com/", "api.github.com/")
    ):
        normalized_url = value if "://" in value else f"https://{value}"
        authority = _parse_url_authority(normalized_url)
        if authority is None:
            return None
        _scheme, host, _path, _port = authority
        segments = _exact_github_url_segments(normalized_url)
        if segments is None:
            return None
        if host in GITHUB_REPOSITORY_HOSTS:
            if len(segments) != 2:
                return None
            return _canonical_repository_components(
                segments[0], segments[1], allow_git_suffix=True
            )
        if host == GITHUB_API_HOST:
            if len(segments) != 3 or segments[0] != "repos":
                return None
            return _canonical_repository_components(
                segments[1], segments[2], allow_git_suffix=True
            )
        return None
    parts = value.split("/")
    if len(parts) != 2:
        return None
    return _canonical_repository_components(parts[0], parts[1], allow_git_suffix=False)


def canonical_repository_key(raw: str | None) -> str | None:
    identity = canonical_repository_from_identity(raw)
    return identity.key if identity else None


def _validate_github_api_redirect(
    location: str | None, requested: CanonicalRepository
) -> tuple[CanonicalRepository | None, str | None]:
    if not isinstance(location, str) or not location.strip():
        return None, None
    raw_location = location.strip()
    if len(raw_location) > MAX_GITHUB_REDIRECT_URL_LENGTH:
        return None, None
    authority = _parse_url_authority(raw_location)
    if authority is None:
        return None, None
    scheme, host, _raw_path, port = authority
    if scheme != "https" or host != GITHUB_API_HOST:
        return None, None
    if port not in (None, 443):
        return None, None
    try:
        parsed = urlparse(raw_location)
    except ValueError:
        return None, None
    if parsed.query or parsed.fragment:
        return None, None
    if parsed.params or ";" in parsed.path:
        return None, None
    segments = _exact_github_url_segments(raw_location)
    if segments is None or len(segments) != 3 or segments[0] != "repos":
        return None, None
    identity = parse_github_response_full_name(f"{segments[1]}/{segments[2]}")
    if identity is None or identity.key != requested.key:
        return None, None
    validated_url = (
        f"https://{GITHUB_API_HOST}/repos/{identity.owner}/{identity.repo}"
    )
    return identity, validated_url


def _classify_github_impl(
    response: ProviderResponse,
    requested: CanonicalRepository,
    *,
    now_ms: int | None = None,
) -> SourceOutcome:
    status = _safe_status(response)
    if response.error_class or status is None:
        return _error_outcome(response, status=status)

    if status in (301, 302, 303, 307, 308):
        location = _header_value(response.headers, "Location")
        target, validated_url = _validate_github_api_redirect(location, requested)
        if target is not None and validated_url is not None:
            return SourceOutcome(
                outcome=REPOSITORY_REDIRECT_ALLOWED,
                category="redirect",
                reason="approved_api_identity",
                canonical_repo=target.key,
                returned_repo=target.key,
                redirect_url=validated_url,
                http_status=status,
            )
        return SourceOutcome(
            outcome=REPOSITORY_REDIRECT_REJECTED,
            category="protocol_failure",
            reason="unapproved_redirect",
            canonical_repo=requested.key,
            redirect_url=location,
            http_status=status,
        )

    if status == 200:
        try:
            payload = _response_json_object(response)
        except (
            ValueError,
            TypeError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            RecursionError,
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_json",
                http_status=status,
            )
        try:
            _validate_response_payload_for_classifier(response, payload)
        except (ValueError, TypeError):
            reason = "invalid_json"
            if "pushed_at" in payload and not is_valid_provider_timestamp(
                payload.get("pushed_at")
            ):
                reason = "invalid_pushed_at"
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason=reason,
                http_status=status,
            )
        returned = parse_github_response_full_name(payload.get("full_name"))
        if returned is None or returned.key != requested.key:
            return SourceOutcome(
                outcome=REPOSITORY_IDENTITY_MISMATCH,
                category="protocol_failure",
                reason="returned_repository_mismatch",
                canonical_repo=returned.key if returned else None,
                returned_repo=returned.key if returned else None,
                http_status=status,
            )

        private_present = "private" in payload
        visibility_present = "visibility" in payload
        if not private_present and not visibility_present:
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="missing_public_visibility",
                http_status=status,
            )
        private_flag: bool | None = None
        if private_present:
            private_flag = payload.get("private")
            if not isinstance(private_flag, bool):
                return SourceOutcome(
                    outcome=PROVIDER_MALFORMED,
                    category="protocol_failure",
                    reason="invalid_private",
                    http_status=status,
                )
        visibility: str | None = None
        if visibility_present:
            raw_visibility = payload.get("visibility")
            if not isinstance(raw_visibility, str) or raw_visibility.strip().lower() not in (
                "public",
                "private",
                "internal",
            ):
                return SourceOutcome(
                    outcome=PROVIDER_MALFORMED,
                    category="protocol_failure",
                    reason="invalid_visibility",
                    http_status=status,
                )
            visibility = raw_visibility.strip().lower()

        nonpublic_reasons: list[str] = []
        if private_flag is True:
            nonpublic_reasons.append("private")
        if visibility is not None and visibility != "public":
            nonpublic_reasons.append(f"visibility_{visibility}")
        if nonpublic_reasons:
            return SourceOutcome(
                outcome=REPOSITORY_INACCESSIBLE,
                category="definitive_inaccessible",
                reason=nonpublic_reasons[0],
                canonical_repo=requested.key,
                definitive_inaccessible=True,
                http_status=status,
            )
        if not (
            (private_flag is False) or (visibility == "public")
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="missing_public_visibility",
                http_status=status,
            )

        if "archived" not in payload:
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="missing_archived",
                http_status=status,
            )
        archived = payload.get("archived")
        if not isinstance(archived, bool):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_archived",
                http_status=status,
            )
        stars = payload.get("stargazers_count")
        if stars is not None and (
            isinstance(stars, bool)
            or not isinstance(stars, int)
            or stars < 0
            or stars > SQLITE_MAX_INT
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_stars",
                http_status=status,
            )
        forks = payload.get("forks_count")
        if forks is not None and (
            isinstance(forks, bool)
            or not isinstance(forks, int)
            or forks < 0
            or forks > SQLITE_MAX_INT
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_forks",
                http_status=status,
            )
        pushed_at = payload.get("pushed_at")
        if pushed_at is not None and not is_valid_provider_timestamp(pushed_at):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_pushed_at",
                http_status=status,
            )
        outcome_name = REPOSITORY_ARCHIVED if archived else REPOSITORY_ACCESSIBLE
        return SourceOutcome(
            outcome=outcome_name,
            accepted=True,
            category="accepted",
            canonical_repo=requested.key,
            returned_repo=returned.key,
            facts={
                "canonical_url": requested.canonical_url,
                "archived": archived,
                "stars": stars,
                "forks": forks,
                "pushed_at": pushed_at,
            },
            http_status=status,
        )

    if status == 404:
        return SourceOutcome(
            outcome=REPOSITORY_INACCESSIBLE,
            category="definitive_inaccessible",
            reason="private_or_missing",
            canonical_repo=requested.key,
            definitive_inaccessible=True,
            http_status=status,
        )
    if status == 451:
        return SourceOutcome(
            outcome=REPOSITORY_INACCESSIBLE,
            category="definitive_inaccessible",
            reason="legal_block",
            canonical_repo=requested.key,
            definitive_inaccessible=True,
            http_status=status,
        )
    if status == 429:
        return SourceOutcome(
            outcome=PROVIDER_RATE_LIMITED,
            category="provider_pause",
            reason=PROVIDER_RATE_LIMITED,
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            paused=True,
            rate_limited=True,
            http_status=status,
        )
    if status == 403:
        if not _looks_like_auth_failure(response) and _looks_like_rate_limit(response):
            return SourceOutcome(
                outcome=PROVIDER_RATE_LIMITED,
                category="provider_pause",
                reason="rate_limited",
                retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
                paused=True,
                rate_limited=True,
                canonical_repo=requested.key,
                http_status=status,
            )
        return SourceOutcome(
            outcome=PROVIDER_AUTH_FAILURE,
            category="provider_pause",
            reason=PROVIDER_AUTH_FAILURE,
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            paused=True,
            authorization_failure=True,
            canonical_repo=requested.key,
            http_status=status,
        )
    if status == 401:
        return SourceOutcome(
            outcome=PROVIDER_AUTH_FAILURE,
            category="provider_pause",
            reason=PROVIDER_AUTH_FAILURE,
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            paused=True,
            authorization_failure=True,
            canonical_repo=requested.key,
            http_status=status,
        )
    if 500 <= status < 600:
        return SourceOutcome(
            outcome=PROVIDER_SERVER_ERROR,
            category="transient",
            reason=f"http_{status}",
            retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
            http_status=status,
        )
    return SourceOutcome(
        outcome=PROVIDER_PROTOCOL_ERROR,
        category="protocol_failure",
        reason=f"http_{status}",
        http_status=status,
    )


def classify_github_repository_response(
    response: ProviderResponse,
    requested_repo: CanonicalRepository | str,
    *,
    now_ms: int | None = None,
) -> SourceOutcome:
    """Classify one recorded GitHub repository API response without performing I/O."""
    requested = (
        requested_repo
        if isinstance(requested_repo, CanonicalRepository)
        else canonical_repository_from_identity(requested_repo)
    )
    if requested is None:
        raise ValueError(f"Invalid canonical GitHub repository identity: {requested_repo!r}")
    outcome = _classify_github_impl(response, requested, now_ms=now_ms)
    return replace(outcome, requested_repo=requested.key)
