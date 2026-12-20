"""Pure Semantic Scholar Graph API identity parsing and classification.

This module performs no network, database, clock, or model calls.  It turns a
recorded Semantic Scholar paper response into normalized supplemental
``WorkObservation`` evidence and returns bounded outcomes for provider errors.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlparse, urlsplit

from quality.identity_models import (
    PROVIDER_SEMANTIC_SCHOLAR,
    IdentityContractError,
    WorkAuthor,
    WorkObservation,
    canonical_arxiv_doi,
    canonical_arxiv_identity,
    normalize_doi,
)
from quality.models import (
    MAX_OPERATIONAL_RETRY_AFTER_MS,
    MAX_PROVIDER_JSON_ABS_NUMBER,
    MAX_PROVIDER_JSON_COLLECTION_SIZE,
    MAX_PROVIDER_JSON_DEPTH,
    MAX_PROVIDER_JSON_NODES,
    MAX_PROVIDER_JSON_STRING_LENGTH,
    MAX_PROVIDER_RESPONSE_BYTES,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_TIMEOUT,
)
from quality.outcomes import parse_provider_arxiv_id

SEMANTIC_SCHOLAR_API_HOST = "api.semanticscholar.org"
SEMANTIC_SCHOLAR_API_PORT = 443
SEMANTIC_SCHOLAR_SOURCE_VERSION = "semantic_scholar_graph_v1"
SEMANTIC_SCHOLAR_IDENTITY_FIELDS = (
    "paperId,title,externalIds,authors.authorId,authors.name,"
    "authors.affiliations,venue,publicationVenue"
)

S2_STATUS_VERIFIED = "verified"
S2_STATUS_AMBIGUOUS = "ambiguous"
S2_STATUS_NOT_FOUND = "not_found"
S2_STATUS_MISMATCHED = "mismatched"
S2_STATUS_PARTIAL = "partial"
S2_STATUS_RATE_LIMITED = "rate_limited"
S2_STATUS_AUTH_FAILURE = "authorization_failure"
S2_STATUS_TIMEOUT = PROVIDER_TIMEOUT
S2_STATUS_NETWORK_ERROR = PROVIDER_NETWORK_ERROR
S2_STATUS_SERVER_ERROR = "server_error"
S2_STATUS_HTTP_ERROR = "http_error"
S2_STATUS_MALFORMED = "malformed"
S2_STATUS_OVERSIZED = "oversized"
S2_STATUS_REDIRECT = "redirect"
S2_STATUS_REDIRECT_REJECTED = "redirect_rejected"
S2_STATUS_INVALID_IDENTIFIER = "invalid_identifier"
S2_STATUS_CEILING_EXCEEDED = "ceiling_exceeded"

S2_SUPPLEMENTAL_VERIFIED = "verified"
S2_SUPPLEMENTAL_AMBIGUOUS = "ambiguous"
S2_SUPPLEMENTAL_NOT_FOUND = "not_found"
S2_SUPPLEMENTAL_RATE_LIMITED = "rate_limited"
S2_SUPPLEMENTAL_ERROR = "error"

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_MAX_WAIT_MS = 365 * 24 * 60 * 60 * 1000
_MAX_REDIRECT_URL_LENGTH = 2048
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_HEADER_SAFE_RE = re.compile(r"[^A-Za-z0-9-]")
_TIMEOUT_ERROR_CODES = frozenset({"timeout", "timed_out", "deadline_exceeded"})
_OVERSIZED_ERROR_CODES = frozenset(
    {"oversized", "response_too_large", "byte_limit", "payload_too_large"}
)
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
_RATE_LIMIT_HEADER_NAMES = frozenset(
    {
        "retry-after",
        "x-ratelimit-remaining",
        "x-ratelimit-reset",
        "x-ratelimit-limit",
        "x-ratelimit-used",
    }
)


class SemanticScholarParseError(ValueError):
    """A recorded Semantic Scholar payload violates the bounded parser contract."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


class _OversizedPayloadError(ValueError):
    """A response body exceeds the configured provider byte ceiling."""


@dataclass(frozen=True)
class SemanticScholarIdentityOutcome:
    status: str
    supplemental_status: str
    reason: str | None = None
    http_status: int | None = None
    retryable: bool = False
    retry_after_ms: int | None = None
    wait_until_ms: int | None = None
    requested_arxiv_id: str | None = None
    requested_version: int | None = None
    paper_id: str | None = None
    title: str = ""
    author_ids: tuple[str, ...] = ()
    affiliations: tuple[str, ...] = ()
    venue: str | None = None
    publication_venue: str | None = None
    observations: tuple[WorkObservation, ...] = ()
    sent: bool = False
    sent_count: int = 0
    fetch_token: int | None = None
    redirects_followed: int = 0
    received_at_ms: int | None = None
    redirect_path: str | None = None

    @property
    def has_observations(self) -> bool:
        return bool(self.observations)


def _canonical_request_identity(
    arxiv_id: Any, version: Any = None
) -> tuple[str, int]:
    if version is None:
        parsed = parse_provider_arxiv_id(arxiv_id)
        if parsed is None or not parsed[2]:
            raise IdentityContractError(
                "invalid_arxiv_identity",
                "an explicit positive version or arXiv version suffix is required",
            )
        base, parsed_version, _has_version = parsed
        return canonical_arxiv_identity(base, parsed_version)
    return canonical_arxiv_identity(arxiv_id, version)


def canonical_semantic_scholar_request_identity(
    arxiv_id: Any, version: Any = None
) -> tuple[str, int]:
    """Return the canonical base arXiv identifier and requested positive version."""
    return _canonical_request_identity(arxiv_id, version)


def semantic_scholar_identity_lookup_path(
    arxiv_id: Any, version: Any = None
) -> str:
    """Build the fixed exact-ID Graph API identity path without fallbacks."""
    base, _version = _canonical_request_identity(arxiv_id, version)
    return (
        f"/graph/v1/paper/arXiv:{base}"
        f"?fields={SEMANTIC_SCHOLAR_IDENTITY_FIELDS}"
    )


def _header_value(headers: Any, name: str) -> str | None:
    if not isinstance(headers, Mapping):
        return None
    target = _HEADER_SAFE_RE.sub("", name).lower()
    for key, value in headers.items():
        if not isinstance(key, str) or value is None:
            continue
        if _HEADER_SAFE_RE.sub("", key).lower() == target:
            return str(value).strip()
    return None


def _bounded_wait_ms(seconds: float | None) -> int | None:
    if seconds is None or not math.isfinite(seconds) or seconds < 0:
        return None
    milliseconds = seconds * 1000.0
    if not math.isfinite(milliseconds) or milliseconds > _MAX_WAIT_MS:
        return None
    return min(int(round(milliseconds)), MAX_OPERATIONAL_RETRY_AFTER_MS)


def parse_semantic_scholar_retry_after_ms(
    headers: Any, *, now_ms: int | None = None
) -> int | None:
    """Parse a bounded Retry-After or rate-limit-reset wait from headers."""
    waits: list[int] = []
    retry_after = _header_value(headers, "Retry-After")
    if retry_after and len(retry_after) <= 64 and not _CONTROL_RE.search(retry_after):
        seconds: float | None = None
        try:
            seconds = float(retry_after)
        except (ValueError, OverflowError):
            if now_ms is not None:
                try:
                    parsed = parsedate_to_datetime(retry_after)
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=timezone.utc)
                    delta = parsed.timestamp() - (now_ms / 1000.0)
                    if math.isfinite(delta) and delta >= 0:
                        seconds = delta
                except (TypeError, ValueError, OverflowError, OSError):
                    seconds = None
        wait = _bounded_wait_ms(seconds)
        if wait is not None:
            waits.append(wait)
    reset_header = _header_value(headers, "X-RateLimit-Reset")
    if (
        reset_header
        and re.fullmatch(r"[0-9]{1,18}", reset_header)
        and now_ms is not None
    ):
        delta_ms = int(reset_header) * 1000 - int(now_ms)
        if 0 <= delta_ms <= _MAX_WAIT_MS:
            waits.append(delta_ms)
    return max(waits) if waits else None


def _has_rate_limit_headers(headers: Any, response: Any = None) -> bool:
    if not isinstance(headers, Mapping):
        return False
    remaining = _header_value(headers, "X-RateLimit-Remaining")
    if remaining is not None and remaining.strip() == "0":
        return True
    if _header_value(headers, "Retry-After") is not None:
        return True
    if response is not None:
        text = getattr(response, "text", None)
        if not isinstance(text, str):
            body = getattr(response, "body", None)
            if isinstance(body, (bytes, bytearray)):
                text = bytes(body[:4096]).decode("utf-8", "ignore")
            elif isinstance(body, str):
                text = body[:4096]
        if isinstance(text, str):
            lowered = text.lower()
            if any(
                marker in lowered
                for marker in (
                    "rate limit",
                    "rate_limit",
                    "too many requests",
                    "quota exceeded",
                    "resource_exhausted",
                )
            ):
                return True
    return False


def _has_auth_error_header(headers: Any) -> bool:
    value = _header_value(headers, "WWW-Authenticate")
    return bool(value)


def _parse_semantic_lookup_path(path: Any) -> tuple[str, str] | None:
    if (
        not isinstance(path, str)
        or not path
        or len(path) > 4096
        or _CONTROL_RE.search(path)
        or any(ch.isspace() for ch in path)
    ):
        return None
    parsed = urlsplit(path)
    if parsed.scheme or parsed.netloc or parsed.fragment:
        return None
    if not parsed.path.startswith("/graph/v1/paper/") or "\\" in parsed.path:
        return None
    if "//" in parsed.path:
        return None
    segments = parsed.path.split("/")
    if any(segment in (".", "..") for segment in segments):
        return None
    try:
        pairs = parse_qsl(parsed.query, keep_blank_values=True)
    except ValueError:
        return None
    if len(pairs) != 1 or pairs[0][0] != "fields":
        return None
    if pairs[0][1] != SEMANTIC_SCHOLAR_IDENTITY_FIELDS:
        return None
    return parsed.path, pairs[0][1]


def validate_semantic_scholar_redirect(
    location: Any, requested_path: str | None = None
) -> str | None:
    """Return a same-origin equivalent Graph API path for a safe redirect."""
    expected = _parse_semantic_lookup_path(requested_path)
    if expected is None or not isinstance(location, str):
        return None
    raw = location.strip()
    if (
        not raw
        or len(raw) > _MAX_REDIRECT_URL_LENGTH
        or _CONTROL_RE.search(raw)
        or any(ch.isspace() for ch in raw)
    ):
        return None
    if raw.startswith("//"):
        return None
    if raw.startswith("/"):
        parsed = urlsplit(raw)
        if parsed.scheme or parsed.netloc or parsed.fragment:
            return None
    else:
        try:
            parsed = urlparse(raw)
        except ValueError:
            return None
        if parsed.scheme.lower() != "https" or parsed.params:
            return None
        if parsed.username is not None or parsed.password is not None:
            return None
        try:
            host = parsed.hostname
            port = parsed.port
        except ValueError:
            return None
        if host is None or host.lower() != SEMANTIC_SCHOLAR_API_HOST:
            return None
        if port not in (None, SEMANTIC_SCHOLAR_API_PORT):
            return None
        if parsed.fragment:
            return None
    path = parsed.path
    if "\\" in path or "//" in path:
        return None
    query = parsed.query
    if _CONTROL_RE.search(query) or any(ch.isspace() for ch in query):
        return None
    redirect_path = path + (f"?{query}" if query else "")
    if _parse_semantic_lookup_path(redirect_path) != expected:
        return None
    return redirect_path


def _parse_wire_json(raw: str) -> Any:
    def reject_constant(token: str) -> Any:
        raise ValueError(f"Non-standard JSON constant {token!r}")

    def reject_duplicate_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate JSON object key: {key!r}")
            result[key] = value
        return result

    return json.loads(
        raw,
        object_pairs_hook=reject_duplicate_pairs,
        parse_constant=reject_constant,
    )


def _strict_utf8_len(value: str) -> int:
    try:
        return len(value.encode("utf-8", errors="strict"))
    except UnicodeEncodeError as exc:
        raise ValueError("invalid UTF-8 in response body") from exc


def _validate_json_shape(value: Any, *, max_bytes: int) -> None:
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
                lower_bound += len(key.encode("utf-8", "surrogatepass")) + 3
                stack.append((item, depth + 1))
        elif isinstance(current, (list, tuple)):
            if len(current) > MAX_PROVIDER_JSON_COLLECTION_SIZE:
                raise ValueError("JSON body array is too large")
            lower_bound += 2 + max(0, len(current) - 1)
            stack.extend((item, depth + 1) for item in current)
        elif isinstance(current, str):
            if len(current) > MAX_PROVIDER_JSON_STRING_LENGTH:
                raise ValueError("JSON string value is too long")
            lower_bound += len(current.encode("utf-8", "surrogatepass")) + 2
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
        if lower_bound > max_bytes:
            raise _OversizedPayloadError("JSON body exceeds the byte limit")


def _strict_compact_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8", errors="strict")
    except (TypeError, ValueError, UnicodeEncodeError, RecursionError) as exc:
        raise ValueError("JSON body cannot be encoded as strict UTF-8") from exc


def _response_wire_size(response: Any) -> int | None:
    body = getattr(response, "body", None)
    text = getattr(response, "text", None)
    if isinstance(body, dict):
        try:
            return len(_strict_compact_bytes(body))
        except (ValueError, TypeError, RecursionError):
            return None
    if text is not None and (
        body is None
        or (isinstance(body, (str, bytes, bytearray)) and len(body) == 0)
    ):
        if not isinstance(text, str):
            return None
        try:
            return _strict_utf8_len(text)
        except ValueError:
            return None
    if isinstance(body, str):
        try:
            return _strict_utf8_len(body)
        except ValueError:
            return None
    if isinstance(body, (bytes, bytearray)):
        return len(body)
    if text is not None:
        if not isinstance(text, str):
            return None
        try:
            return _strict_utf8_len(text)
        except ValueError:
            return None
    if body is None:
        return 0
    return None


def _response_json_object(response: Any, *, max_bytes: int) -> dict[str, Any]:
    body = getattr(response, "body", None)
    text = getattr(response, "text", None)
    if isinstance(body, dict):
        _validate_json_shape(body, max_bytes=max_bytes)
        if len(_strict_compact_bytes(body)) > max_bytes:
            raise _OversizedPayloadError("JSON body exceeds the byte limit")
        return body
    if text is not None and (
        body is None
        or (isinstance(body, (str, bytes, bytearray)) and len(body) == 0)
    ):
        if not isinstance(text, str):
            raise ValueError("Response text must be a string")
        if _strict_utf8_len(text) > max_bytes:
            raise _OversizedPayloadError("JSON body exceeds the byte limit")
        raw = text
    elif isinstance(body, str):
        if _strict_utf8_len(body) > max_bytes:
            raise _OversizedPayloadError("JSON body exceeds the byte limit")
        raw = body
    elif isinstance(body, (bytes, bytearray)):
        if len(body) > max_bytes:
            raise _OversizedPayloadError("JSON body exceeds the byte limit")
        raw = bytes(body).decode("utf-8", errors="strict")
    elif text is not None:
        if not isinstance(text, str):
            raise ValueError("Response text must be a string")
        if _strict_utf8_len(text) > max_bytes:
            raise _OversizedPayloadError("JSON body exceeds the byte limit")
        raw = text
    else:
        raise ValueError("Missing JSON body")
    parsed = _parse_wire_json(raw)
    if not isinstance(parsed, dict):
        raise ValueError("JSON body is not an object")
    _validate_json_shape(parsed, max_bytes=max_bytes)
    return parsed


def _outcome(
    status: str,
    *,
    base: str,
    requested_version: int,
    supplemental_status: str | None = None,
    reason: str | None = None,
    http_status: int | None = None,
    retryable: bool = False,
    retry_after_ms: int | None = None,
    wait_until_ms: int | None = None,
    received_at_ms: int | None = None,
    paper_id: str | None = None,
    title: str = "",
    author_ids: tuple[str, ...] = (),
    affiliations: tuple[str, ...] = (),
    venue: str | None = None,
    publication_venue: str | None = None,
    observations: tuple[WorkObservation, ...] = (),
    redirect_path: str | None = None,
) -> SemanticScholarIdentityOutcome:
    if supplemental_status is None:
        supplemental_status = {
            S2_STATUS_VERIFIED: S2_SUPPLEMENTAL_VERIFIED,
            S2_STATUS_AMBIGUOUS: S2_SUPPLEMENTAL_AMBIGUOUS,
            S2_STATUS_NOT_FOUND: S2_SUPPLEMENTAL_NOT_FOUND,
            S2_STATUS_RATE_LIMITED: S2_SUPPLEMENTAL_RATE_LIMITED,
        }.get(status, S2_SUPPLEMENTAL_ERROR)
    return SemanticScholarIdentityOutcome(
        status=status,
        supplemental_status=supplemental_status,
        reason=reason,
        http_status=http_status,
        retryable=retryable,
        retry_after_ms=retry_after_ms,
        wait_until_ms=wait_until_ms,
        requested_arxiv_id=base,
        requested_version=requested_version,
        paper_id=paper_id,
        title=title,
        author_ids=author_ids,
        affiliations=affiliations,
        venue=venue,
        publication_venue=publication_venue,
        observations=observations,
        sent=False,
        sent_count=0,
        fetch_token=None,
        redirects_followed=0,
        received_at_ms=received_at_ms,
        redirect_path=redirect_path,
    )


def parse_semantic_scholar_identity_payload(
    payload: Any,
    arxiv_id: Any,
    version: Any = None,
    *,
    observed_at: int | None = None,
    source_version: str = SEMANTIC_SCHOLAR_SOURCE_VERSION,
    observation_id: int | str | None = None,
    fetch_token: int | None = None,
    revision: int | None = None,
    identity_provenance: str = "verified_exact",
) -> SemanticScholarIdentityOutcome:
    """Normalize a decoded Semantic Scholar paper object into one observation."""
    base, requested_version = _canonical_request_identity(arxiv_id, version)
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")
    if not isinstance(identity_provenance, str):
        raise ValueError("identity_provenance must be a string")
    if observed_at is not None and (
        isinstance(observed_at, bool) or not isinstance(observed_at, int)
    ):
        raise ValueError("observed_at must be an integer or None")
    if not isinstance(payload, Mapping):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_payload",
        )
    raw_paper_id = payload.get("paperId")
    if not isinstance(raw_paper_id, str):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_paper_id",
        )
    paper_id = raw_paper_id.strip()
    if (
        not paper_id
        or len(paper_id) > 256
        or _CONTROL_RE.search(paper_id)
        or any(ch.isspace() for ch in paper_id)
    ):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_paper_id",
        )
    external_ids = payload.get("externalIds")
    if not isinstance(external_ids, Mapping):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_external_ids",
            paper_id=paper_id,
        )
    raw_arxiv = external_ids.get("ArXiv")
    raw_title = payload.get("title")
    title = raw_title if isinstance(raw_title, str) else ""
    if not isinstance(raw_arxiv, str) or not raw_arxiv.strip():
        return _outcome(
            S2_STATUS_MISMATCHED,
            base=base,
            requested_version=requested_version,
            reason="external_arxiv_missing",
            paper_id=paper_id,
            title=title,
        )
    parsed_external = parse_provider_arxiv_id(raw_arxiv)
    if parsed_external is None:
        return _outcome(
            S2_STATUS_MISMATCHED,
            base=base,
            requested_version=requested_version,
            reason="external_arxiv_mismatch",
            paper_id=paper_id,
            title=title,
        )
    arxiv_base, arxiv_version, has_explicit = parsed_external
    if (
        arxiv_base != base
        or (has_explicit and arxiv_version != requested_version)
    ):
        return _outcome(
            S2_STATUS_MISMATCHED,
            base=base,
            requested_version=requested_version,
            reason="external_arxiv_mismatch",
            paper_id=paper_id,
            title=title,
        )
    if raw_title is not None and not isinstance(raw_title, str):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_title",
            paper_id=paper_id,
        )
    title = raw_title if isinstance(raw_title, str) else ""
    normalized_doi: str | None = None
    raw_doi = external_ids.get("DOI")
    if raw_doi is not None and not isinstance(raw_doi, str):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_doi",
            paper_id=paper_id,
            title=title,
        )
    if isinstance(raw_doi, str) and raw_doi.strip():
        try:
            normalized_doi = normalize_doi(raw_doi)
        except IdentityContractError:
            normalized_doi = ""
        if not normalized_doi:
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_doi",
                paper_id=paper_id,
                title=title,
            )
        if normalized_doi.startswith("10.48550/arxiv."):
            doi_suffix = normalized_doi[len("10.48550/arxiv."):]
            parsed_doi_arxiv = parse_provider_arxiv_id(doi_suffix)
            if (
                parsed_doi_arxiv is None
                or parsed_doi_arxiv[0] != base
                or (
                    parsed_doi_arxiv[2]
                    and parsed_doi_arxiv[1] != requested_version
                )
            ):
                return _outcome(
                    S2_STATUS_MISMATCHED,
                    base=base,
                    requested_version=requested_version,
                    reason="external_doi_arxiv_mismatch",
                    paper_id=paper_id,
                    title=title,
                )
            normalized_doi = canonical_arxiv_doi(base)
    raw_authors = payload.get("authors")
    if raw_authors is None:
        raw_authors = []
    if not isinstance(raw_authors, list):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_authors",
            paper_id=paper_id,
            title=title,
        )
    authors: list[WorkAuthor] = []
    author_ids: list[str] = []
    affiliations: list[str] = []
    seen_author_ids: set[str] = set()
    seen_affiliations: set[str] = set()
    ambiguous = not raw_authors
    for item in raw_authors:
        if not isinstance(item, Mapping):
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_author",
                paper_id=paper_id,
                title=title,
            )
        raw_name = item.get("name")
        if raw_name is None:
            name = ""
        elif isinstance(raw_name, str):
            name = raw_name
        else:
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_author_name",
                paper_id=paper_id,
                title=title,
            )
        raw_author_id = item.get("authorId")
        author_id: str | None = None
        if raw_author_id is not None:
            if not isinstance(raw_author_id, str):
                return _outcome(
                    S2_STATUS_MALFORMED,
                    base=base,
                    requested_version=requested_version,
                    reason="invalid_author_id",
                    paper_id=paper_id,
                    title=title,
                )
            candidate_id = raw_author_id.strip()
            if candidate_id:
                if (
                    len(candidate_id) > 256
                    or _CONTROL_RE.search(candidate_id)
                    or any(ch.isspace() for ch in candidate_id)
                ):
                    return _outcome(
                        S2_STATUS_MALFORMED,
                        base=base,
                        requested_version=requested_version,
                        reason="invalid_author_id",
                        paper_id=paper_id,
                        title=title,
                    )
                author_id = candidate_id
        raw_affiliations = item.get("affiliations")
        if raw_affiliations is None:
            raw_affiliations = []
        if not isinstance(raw_affiliations, list) or any(
            not isinstance(value, str) for value in raw_affiliations
        ):
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_affiliations",
                paper_id=paper_id,
                title=title,
            )
        if not name.strip() or author_id is None:
            ambiguous = True
        if author_id is not None:
            if author_id in seen_author_ids:
                ambiguous = True
            seen_author_ids.add(author_id)
            author_ids.append(author_id)
        for affiliation in raw_affiliations:
            if affiliation not in seen_affiliations:
                seen_affiliations.add(affiliation)
                affiliations.append(affiliation)
        authors.append(
            WorkAuthor(
                name=name,
                author_id=author_id,
                institutions=(),
                raw_affiliations=tuple(raw_affiliations),
                collective=False,
            )
        )
    raw_venue = payload.get("venue")
    if raw_venue is not None and not isinstance(raw_venue, str):
        return _outcome(
            S2_STATUS_MALFORMED,
            base=base,
            requested_version=requested_version,
            reason="invalid_venue",
            paper_id=paper_id,
            title=title,
        )
    venue = raw_venue if isinstance(raw_venue, str) else None
    raw_publication_venue = payload.get("publicationVenue")
    publication_venue: str | None = None
    if raw_publication_venue is not None:
        if not isinstance(raw_publication_venue, Mapping):
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_publication_venue",
                paper_id=paper_id,
                title=title,
            )
        raw_publication_name = raw_publication_venue.get("name")
        if raw_publication_name is not None and not isinstance(
            raw_publication_name, str
        ):
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_publication_venue",
                paper_id=paper_id,
                title=title,
            )
        publication_venue = (
            raw_publication_name
            if isinstance(raw_publication_name, str)
            else None
        )
    canonical_doi = canonical_arxiv_doi(base)
    linked = {canonical_doi}
    if normalized_doi:
        linked.add(normalized_doi)
    primary_doi = normalized_doi or canonical_doi
    observation = WorkObservation(
        provider=PROVIDER_SEMANTIC_SCHOLAR,
        work_id=paper_id,
        arxiv_id=base,
        version=requested_version,
        title=title,
        authors=tuple(authors),
        linked_dois=tuple(sorted(linked)),
        doi=primary_doi if primary_doi in linked else canonical_doi,
        authors_truncated=False,
        observed_at=observed_at,
        observation_id=observation_id,
        fetch_token=fetch_token,
        revision=revision,
        source_version=source_version,
        identity_provenance=identity_provenance,
    )
    status = S2_STATUS_AMBIGUOUS if ambiguous else S2_STATUS_VERIFIED
    return _outcome(
        status,
        base=base,
        requested_version=requested_version,
        reason="ambiguous_author" if ambiguous else None,
        paper_id=paper_id,
        title=title,
        author_ids=tuple(author_ids),
        affiliations=tuple(affiliations),
        venue=venue,
        publication_venue=publication_venue,
        observations=(observation,),
    )


def _error_outcome(
    response: Any,
    status: int | None,
    *,
    base: str,
    requested_version: int,
    received_at_ms: int | None,
) -> SemanticScholarIdentityOutcome:
    raw_error = str(getattr(response, "error_class", None) or "").strip().lower()
    if raw_error in _TIMEOUT_ERROR_CODES:
        return _outcome(
            S2_STATUS_TIMEOUT,
            base=base,
            requested_version=requested_version,
            reason=PROVIDER_TIMEOUT,
            http_status=status,
            retryable=True,
            received_at_ms=received_at_ms,
        )
    if raw_error in _OVERSIZED_ERROR_CODES:
        return _outcome(
            S2_STATUS_OVERSIZED,
            base=base,
            requested_version=requested_version,
            reason="response_too_large",
            http_status=status,
            retryable=False,
            received_at_ms=received_at_ms,
        )
    reason = raw_error if raw_error in _NETWORK_ERROR_CODES else PROVIDER_NETWORK_ERROR
    return _outcome(
        S2_STATUS_NETWORK_ERROR,
        base=base,
        requested_version=requested_version,
        reason=reason,
        http_status=status,
        retryable=True,
        received_at_ms=received_at_ms,
    )


def classify_semantic_scholar_identity_response(
    response: Any,
    arxiv_id: Any,
    version: Any = None,
    *,
    now_ms: int | None = None,
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES,
    source_version: str = SEMANTIC_SCHOLAR_SOURCE_VERSION,
    observation_id: int | str | None = None,
    fetch_token: int | None = None,
    revision: int | None = None,
    identity_provenance: str = "verified_exact",
) -> SemanticScholarIdentityOutcome:
    """Classify one recorded Semantic Scholar response without performing I/O."""
    base, requested_version = _canonical_request_identity(arxiv_id, version)
    requested_path = semantic_scholar_identity_lookup_path(base, requested_version)
    if (
        isinstance(max_response_bytes, bool)
        or not isinstance(max_response_bytes, int)
        or max_response_bytes <= 0
    ):
        raise ValueError("max_response_bytes must be a positive integer")
    max_bytes = min(max_response_bytes, MAX_PROVIDER_RESPONSE_BYTES)
    if now_ms is not None and (
        isinstance(now_ms, bool) or not isinstance(now_ms, int)
    ):
        raise ValueError("now_ms must be an integer or None")
    status = getattr(response, "status", None)
    if isinstance(status, bool):
        status = None
    elif status is not None:
        try:
            status = int(status)
        except (TypeError, ValueError, OverflowError):
            status = None
    if getattr(response, "error_class", None) or status is None:
        return _error_outcome(
            response,
            status,
            base=base,
            requested_version=requested_version,
            received_at_ms=now_ms,
        )
    if status == 200:
        size = _response_wire_size(response)
        if size is None:
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_body_encoding",
                http_status=200,
                received_at_ms=now_ms,
            )
        if size > max_bytes:
            return _outcome(
                S2_STATUS_OVERSIZED,
                base=base,
                requested_version=requested_version,
                reason="response_too_large",
                http_status=200,
                received_at_ms=now_ms,
            )
        try:
            payload = _response_json_object(response, max_bytes=max_bytes)
        except _OversizedPayloadError:
            return _outcome(
                S2_STATUS_OVERSIZED,
                base=base,
                requested_version=requested_version,
                reason="response_too_large",
                http_status=200,
                received_at_ms=now_ms,
            )
        except (
            ValueError,
            TypeError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            RecursionError,
        ):
            return _outcome(
                S2_STATUS_MALFORMED,
                base=base,
                requested_version=requested_version,
                reason="invalid_json",
                http_status=200,
                received_at_ms=now_ms,
            )
        parsed = parse_semantic_scholar_identity_payload(
            payload,
            base,
            requested_version,
            observed_at=now_ms,
            source_version=source_version,
            observation_id=observation_id,
            fetch_token=fetch_token,
            revision=revision,
            identity_provenance=identity_provenance,
        )
        return SemanticScholarIdentityOutcome(
            status=parsed.status,
            supplemental_status=parsed.supplemental_status,
            reason=parsed.reason,
            http_status=200,
            retryable=parsed.retryable,
            retry_after_ms=parsed.retry_after_ms,
            wait_until_ms=parsed.wait_until_ms,
            requested_arxiv_id=base,
            requested_version=requested_version,
            paper_id=parsed.paper_id,
            title=parsed.title,
            author_ids=parsed.author_ids,
            affiliations=parsed.affiliations,
            venue=parsed.venue,
            publication_venue=parsed.publication_venue,
            observations=parsed.observations,
            sent=False,
            sent_count=0,
            fetch_token=None,
            redirects_followed=0,
            received_at_ms=now_ms,
            redirect_path=None,
        )
    if status in _REDIRECT_STATUSES:
        location = _header_value(getattr(response, "headers", None), "Location")
        redirect_path = validate_semantic_scholar_redirect(location, requested_path)
        if redirect_path is None:
            return _outcome(
                S2_STATUS_REDIRECT_REJECTED,
                base=base,
                requested_version=requested_version,
                reason="unsafe_redirect",
                http_status=status,
                received_at_ms=now_ms,
            )
        return _outcome(
            S2_STATUS_REDIRECT,
            base=base,
            requested_version=requested_version,
            reason="same_origin_paper_redirect",
            http_status=status,
            received_at_ms=now_ms,
            redirect_path=redirect_path,
        )
    if status == 404:
        return _outcome(
            S2_STATUS_NOT_FOUND,
            base=base,
            requested_version=requested_version,
            reason="not_found",
            http_status=404,
            retryable=False,
            received_at_ms=now_ms,
        )
    if status == 429:
        retry_after_ms = parse_semantic_scholar_retry_after_ms(
            getattr(response, "headers", None), now_ms=now_ms
        )
        wait_until = (
            now_ms + retry_after_ms
            if retry_after_ms is not None and now_ms is not None
            else None
        )
        return _outcome(
            S2_STATUS_RATE_LIMITED,
            base=base,
            requested_version=requested_version,
            reason="rate_limited",
            http_status=429,
            retryable=True,
            retry_after_ms=retry_after_ms,
            wait_until_ms=wait_until,
            received_at_ms=now_ms,
        )
    if status == 403 and _has_rate_limit_headers(
        getattr(response, "headers", None), response
    ) and not _has_auth_error_header(getattr(response, "headers", None)):
        retry_after_ms = parse_semantic_scholar_retry_after_ms(
            getattr(response, "headers", None), now_ms=now_ms
        )
        wait_until = (
            now_ms + retry_after_ms
            if retry_after_ms is not None and now_ms is not None
            else None
        )
        return _outcome(
            S2_STATUS_RATE_LIMITED,
            base=base,
            requested_version=requested_version,
            reason="rate_limited",
            http_status=403,
            retryable=True,
            retry_after_ms=retry_after_ms,
            wait_until_ms=wait_until,
            received_at_ms=now_ms,
        )
    if status in (401, 403):
        return _outcome(
            S2_STATUS_AUTH_FAILURE,
            base=base,
            requested_version=requested_version,
            reason="authorization_failure",
            http_status=status,
            retryable=False,
            received_at_ms=now_ms,
        )
    if 500 <= status < 600:
        retry_after_ms = parse_semantic_scholar_retry_after_ms(
            getattr(response, "headers", None), now_ms=now_ms
        )
        wait_until = (
            now_ms + retry_after_ms
            if retry_after_ms is not None and now_ms is not None
            else None
        )
        return _outcome(
            S2_STATUS_SERVER_ERROR,
            base=base,
            requested_version=requested_version,
            reason=f"http_{status}",
            http_status=status,
            retryable=True,
            retry_after_ms=retry_after_ms,
            wait_until_ms=wait_until,
            received_at_ms=now_ms,
        )
    return _outcome(
        S2_STATUS_HTTP_ERROR,
        base=base,
        requested_version=requested_version,
        reason=f"http_{status}",
        http_status=status,
        retryable=False,
        received_at_ms=now_ms,
    )


__all__ = [
    "SEMANTIC_SCHOLAR_API_HOST",
    "SEMANTIC_SCHOLAR_API_PORT",
    "SEMANTIC_SCHOLAR_IDENTITY_FIELDS",
    "SEMANTIC_SCHOLAR_SOURCE_VERSION",
    "S2_STATUS_AMBIGUOUS",
    "S2_STATUS_AUTH_FAILURE",
    "S2_STATUS_CEILING_EXCEEDED",
    "S2_STATUS_HTTP_ERROR",
    "S2_STATUS_INVALID_IDENTIFIER",
    "S2_STATUS_MALFORMED",
    "S2_STATUS_MISMATCHED",
    "S2_STATUS_NETWORK_ERROR",
    "S2_STATUS_NOT_FOUND",
    "S2_STATUS_OVERSIZED",
    "S2_STATUS_PARTIAL",
    "S2_STATUS_RATE_LIMITED",
    "S2_STATUS_REDIRECT",
    "S2_STATUS_REDIRECT_REJECTED",
    "S2_STATUS_SERVER_ERROR",
    "S2_STATUS_TIMEOUT",
    "S2_STATUS_VERIFIED",
    "S2_SUPPLEMENTAL_AMBIGUOUS",
    "S2_SUPPLEMENTAL_ERROR",
    "S2_SUPPLEMENTAL_NOT_FOUND",
    "S2_SUPPLEMENTAL_RATE_LIMITED",
    "S2_SUPPLEMENTAL_VERIFIED",
    "SemanticScholarIdentityOutcome",
    "SemanticScholarParseError",
    "canonical_semantic_scholar_request_identity",
    "classify_semantic_scholar_identity_response",
    "parse_semantic_scholar_retry_after_ms",
    "parse_semantic_scholar_identity_payload",
    "semantic_scholar_identity_lookup_path",
    "validate_semantic_scholar_redirect",
]
