"""Offline source outcome classification and explicit declaration parsing."""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from datetime import timezone
from typing import Any, Mapping
from urllib.parse import unquote, urlparse

from storage.schema import (
    is_valid_arxiv_id,
    normalize_arxiv_id,
    parse_json_strict,
)

from quality.models import (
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
)

SEMANTIC_SCHOLAR_LOOKUP_FIELDS = ("externalIds", "citationCount")
GITHUB_API_HOST = "api.github.com"
GITHUB_REPOSITORY_HOSTS = frozenset({"github.com", "www.github.com"})

_OWNER_RE = re.compile(r"\A[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})\Z")
_REPO_RE = re.compile(r"\A[A-Za-z0-9._-]{1,100}\Z")
_GITHUB_DECLARATION_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9.-])(?:https?://)?(?:www\.)?github\.com/"
    r"([A-Za-z0-9](?:[A-Za-z0-9-]{0,38}))/"
    r"([A-Za-z0-9._-]{1,100})"
)
_HEADER_SAFE_RE = re.compile(r"[^A-Za-z0-9-]")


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
    redirect_url: str | None = None
    http_status: int | None = None


@dataclass(frozen=True)
class CanonicalRepository:
    key: str
    owner: str
    repo: str
    canonical_url: str


def semantic_scholar_lookup_path(arxiv_id: str) -> str:
    """Return the fixed exact-ID Graph API path without any title or DOI fallback."""
    base = normalize_arxiv_id(str(arxiv_id or "").strip())
    if not is_valid_arxiv_id(base):
        raise ValueError(f"Invalid arXiv identifier: {arxiv_id!r}")
    return f"/graph/v1/paper/arXiv:{base}?fields=externalIds,citationCount"


def _header_value(headers: Mapping[str, Any], name: str) -> str | None:
    if not headers:
        return None
    target = _HEADER_SAFE_RE.sub("", name).lower()
    for key, value in headers.items():
        if _HEADER_SAFE_RE.sub("", str(key)).lower() == target and value is not None:
            return str(value).strip()
    return None


def _parse_wait_ms(response: ProviderResponse, *, now_ms: int | None = None) -> int | None:
    waits: list[int] = []
    retry_after = _header_value(response.headers, "Retry-After")
    if retry_after:
        seconds: float | None = None
        try:
            seconds = float(retry_after)
        except ValueError:
            try:
                dt = parsedate_to_datetime(retry_after)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                now_s = (now_ms / 1000.0) if now_ms is not None else time.time()
                seconds = max(0.0, dt.timestamp() - now_s)
            except (TypeError, ValueError, OverflowError):
                seconds = None
        if seconds is not None and seconds >= 0:
            waits.append(int(round(seconds * 1000)))

    reset_header = _header_value(response.headers, "X-RateLimit-Reset")
    if reset_header:
        try:
            reset_s = int(reset_header)
        except ValueError:
            reset_s = None
        if reset_s is not None:
            now_s = (now_ms / 1000.0) if now_ms is not None else time.time()
            waits.append(max(0, int(reset_s * 1000 - now_s * 1000)))

    return max(waits) if waits else None


def _response_text(response: ProviderResponse) -> str:
    if response.text is not None:
        return str(response.text)
    if response.body is not None:
        if isinstance(response.body, (dict, list)):
            try:
                return json.dumps(response.body, ensure_ascii=False)
            except (TypeError, ValueError):
                return ""
        if isinstance(response.body, bytes):
            try:
                return response.body.decode("utf-8")
            except UnicodeDecodeError:
                return ""
        return str(response.body)
    return ""


def _looks_like_rate_limit(response: ProviderResponse) -> bool:
    remaining = _header_value(response.headers, "X-RateLimit-Remaining")
    if remaining == "0":
        return True
    if _header_value(response.headers, "Retry-After") is not None:
        return True
    lowered = _response_text(response).lower()
    return any(
        marker in lowered
        for marker in (
            "rate limit",
            "ratelimit",
            "rate_limit",
            "quota",
            "too many requests",
        )
    )


def _response_json_object(response: ProviderResponse) -> dict[str, Any]:
    if isinstance(response.body, dict):
        return response.body
    raw: str | None = None
    if isinstance(response.body, str):
        raw = response.body
    elif isinstance(response.body, bytes):
        raw = response.body.decode("utf-8", errors="strict")
    elif response.text is not None:
        raw = response.text
    if raw is None:
        raise ValueError("Missing JSON body")
    parsed = parse_json_strict(raw)
    if not isinstance(parsed, dict):
        raise ValueError("JSON body is not an object")
    return parsed


def _error_outcome(response: ProviderResponse, *, status: int | None) -> SourceOutcome:
    raw_error = str(response.error_class or "").strip().lower()
    if raw_error in ("timeout", "timed_out", "deadline_exceeded"):
        return SourceOutcome(
            outcome=PROVIDER_TIMEOUT,
            category="transient",
            reason=raw_error or PROVIDER_TIMEOUT,
            http_status=status,
        )
    return SourceOutcome(
        outcome=PROVIDER_NETWORK_ERROR,
        category="transient",
        reason=raw_error or PROVIDER_NETWORK_ERROR,
        http_status=status,
    )


def classify_semantic_scholar_response(
    response: ProviderResponse,
    requested_arxiv_id: str,
    *,
    now_ms: int | None = None,
) -> SourceOutcome:
    """Classify one recorded Graph API lookup response without performing I/O."""
    requested_base = normalize_arxiv_id(str(requested_arxiv_id or "").strip())
    if not is_valid_arxiv_id(requested_base):
        raise ValueError(f"Invalid arXiv identifier: {requested_arxiv_id!r}")

    if response.error_class or response.status is None:
        return _error_outcome(response, status=response.status)

    status = int(response.status)
    if status == 200:
        try:
            payload = _response_json_object(response)
        except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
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
        returned_base = normalize_arxiv_id(raw_returned.strip())
        if not is_valid_arxiv_id(returned_base):
            return SourceOutcome(
                outcome=CITATION_MISSING_RETURNED_ID,
                category="no_count",
                reason="malformed_returned_id",
                http_status=status,
            )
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
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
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
    if status in (401, 403):
        if _looks_like_rate_limit(response):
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
    if 400 <= status < 500:
        return SourceOutcome(
            outcome=PROVIDER_PROTOCOL_ERROR,
            category="protocol_failure",
            reason=f"http_{status}",
            http_status=status,
        )
    return SourceOutcome(
        outcome=PROVIDER_PROTOCOL_ERROR,
        category="protocol_failure",
        reason=f"http_{status}",
        http_status=status,
    )


def parse_github_declarations(text: str | None) -> tuple[CanonicalRepository, ...]:
    """Extract canonical GitHub repository identities from explicit metadata text."""
    if not text:
        return ()
    found: dict[str, CanonicalRepository] = {}
    for match in _GITHUB_DECLARATION_RE.finditer(str(text)):
        owner = match.group(1)
        repo = match.group(2).rstrip(".,;:!?)]}>'\"`")
        if repo.lower().endswith(".git"):
            repo = repo[:-4]
        repo = repo.rstrip(".")
        if not _OWNER_RE.match(owner) or not _REPO_RE.match(repo):
            continue
        if repo in (".", ".."):
            continue
        key = f"{owner}/{repo}".lower()
        if key not in found:
            found[key] = CanonicalRepository(
                key=key,
                owner=owner,
                repo=repo,
                canonical_url=f"https://github.com/{owner}/{repo}",
            )
    return tuple(found.values())


def parse_github_declarations_from_fields(*texts: str | None) -> tuple[CanonicalRepository, ...]:
    """Extract declarations in deterministic order across metadata text fields."""
    combined: list[str] = []
    for text in texts:
        if text:
            combined.append(str(text))
    return parse_github_declarations("\n".join(combined))


def canonical_repository_from_identity(raw: str | None) -> CanonicalRepository | None:
    """Parse an exact ``owner/repo`` or GitHub repository URL (not free text)."""
    if not isinstance(raw, str):
        return None
    value = raw.strip()
    if not value:
        return None
    if "://" in value or value.lower().startswith(("github.com/", "www.github.com/")):
        parsed = urlparse(value if "://" in value else f"https://{value}")
        if parsed.scheme.lower() not in ("http", "https"):
            return None
        host = (parsed.hostname or "").lower()
        if host in GITHUB_REPOSITORY_HOSTS:
            parts = [p for p in parsed.path.split("/") if p]
            if len(parts) < 2:
                return None
            owner, repo = parts[0], parts[1]
        elif host == GITHUB_API_HOST:
            parts = [p for p in parsed.path.split("/") if p]
            if len(parts) != 3 or parts[0] != "repos":
                return None
            owner, repo = parts[1], parts[2]
        else:
            return None
    else:
        parts = value.split("/")
        if len(parts) != 2:
            return None
        owner, repo = parts
    repo = repo.strip().rstrip(".,;:!?)]}>'\"`")
    if repo.lower().endswith(".git"):
        repo = repo[:-4]
    if not _OWNER_RE.match(owner) or not _REPO_RE.match(repo):
        return None
    if repo in (".", ".."):
        return None
    key = f"{owner}/{repo}".lower()
    return CanonicalRepository(
        key=key,
        owner=owner,
        repo=repo,
        canonical_url=f"https://github.com/{owner}/{repo}",
    )


def canonical_repository_key(raw: str | None) -> str | None:
    identity = canonical_repository_from_identity(raw)
    return identity.key if identity else None


def _validate_github_api_redirect(
    location: str | None, requested: CanonicalRepository
) -> tuple[bool, CanonicalRepository | None]:
    if not isinstance(location, str) or not location.strip():
        return False, None
    parsed = urlparse(location.strip())
    if parsed.scheme.lower() != "https":
        return False, None
    if (parsed.hostname or "").lower() != GITHUB_API_HOST:
        return False, None
    if parsed.port not in (None, 443):
        return False, None
    if parsed.query or parsed.fragment:
        return False, None
    path = unquote(parsed.path).rstrip("/")
    parts = [part for part in path.split("/") if part]
    if len(parts) != 3 or parts[0] != "repos":
        return False, None
    identity = canonical_repository_from_identity(f"{parts[1]}/{parts[2]}")
    if identity is None or identity.key != requested.key:
        return False, None
    return True, identity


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

    if response.error_class or response.status is None:
        return _error_outcome(response, status=response.status)

    status = int(response.status)
    if status in (301, 302, 303, 307, 308):
        location = _header_value(response.headers, "Location")
        allowed, target = _validate_github_api_redirect(location, requested)
        if allowed and target is not None:
            return SourceOutcome(
                outcome=REPOSITORY_REDIRECT_ALLOWED,
                category="redirect",
                reason="approved_api_identity",
                canonical_repo=target.key,
                redirect_url=location,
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
        except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_json",
                http_status=status,
            )
        returned = canonical_repository_from_identity(payload.get("full_name"))
        if returned is None or returned.key != requested.key:
            return SourceOutcome(
                outcome=REPOSITORY_IDENTITY_MISMATCH,
                category="protocol_failure",
                reason="returned_repository_mismatch",
                canonical_repo=returned.key if returned else None,
                http_status=status,
            )
        private_flag = payload.get("private")
        if isinstance(private_flag, bool) and private_flag:
            return SourceOutcome(
                outcome=REPOSITORY_INACCESSIBLE,
                category="definitive_inaccessible",
                reason="private",
                canonical_repo=requested.key,
                definitive_inaccessible=True,
                http_status=status,
            )

        stars = payload.get("stargazers_count")
        if stars is not None and (
            isinstance(stars, bool) or not isinstance(stars, int) or stars < 0
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_stars",
                http_status=status,
            )
        forks = payload.get("forks_count")
        if forks is not None and (
            isinstance(forks, bool) or not isinstance(forks, int) or forks < 0
        ):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_forks",
                http_status=status,
            )
        archived = payload.get("archived", False)
        if not isinstance(archived, bool):
            return SourceOutcome(
                outcome=PROVIDER_MALFORMED,
                category="protocol_failure",
                reason="invalid_archived",
                http_status=status,
            )
        pushed_at = payload.get("pushed_at")
        if pushed_at is not None and not isinstance(pushed_at, str):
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
        if _looks_like_rate_limit(response):
            return SourceOutcome(
                outcome=PROVIDER_RATE_LIMITED,
                category="provider_pause",
                reason="rate_limited",
                retry_after_ms=_parse_wait_ms(response, now_ms=now_ms),
                paused=True,
                rate_limited=True,
                http_status=status,
            )
        return SourceOutcome(
            outcome=REPOSITORY_INACCESSIBLE,
            category="definitive_inaccessible",
            reason="forbidden",
            canonical_repo=requested.key,
            definitive_inaccessible=True,
            http_status=status,
        )
    if status == 401:
        return SourceOutcome(
            outcome=PROVIDER_AUTH_FAILURE,
            category="provider_pause",
            reason=PROVIDER_AUTH_FAILURE,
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
