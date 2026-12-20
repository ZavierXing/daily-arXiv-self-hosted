"""Pure OpenAlex Work parsing and response classification.

This module performs no network, database, clock, or model calls.  It turns a
recorded OpenAlex API response into normalized ``WorkObservation`` evidence for
identity resolution and returns explicit bounded outcomes for provider errors.
"""

from __future__ import annotations

import json
import math
import re
import time
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Mapping
from urllib.parse import parse_qsl, quote, urlparse, urlsplit

from quality.identity_models import (
    PROVIDER_OPENALEX,
    IdentityContractError,
    WorkAuthor,
    WorkInstitution,
    WorkObservation,
    canonical_arxiv_doi,
    canonical_arxiv_identity,
    normalize_doi,
    normalize_identity_text,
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

OPENALEX_API_HOST = "api.openalex.org"
OPENALEX_API_PORT = 443
OPENALEX_SOURCE_VERSION = "openalex_work_v1"
OPENALEX_WORK_RESULTS_PER_PAGE = 10

OPENALEX_STATUS_FOUND = "found"
OPENALEX_STATUS_PARTIAL = "partial"
OPENALEX_STATUS_NOT_FOUND = "not_found"
OPENALEX_STATUS_MISMATCHED = "mismatched"
OPENALEX_STATUS_MULTIPLE = "multiple"
OPENALEX_STATUS_MALFORMED = "malformed"
OPENALEX_STATUS_OVERSIZED = "oversized"
OPENALEX_STATUS_TIMEOUT = PROVIDER_TIMEOUT
OPENALEX_STATUS_NETWORK_ERROR = PROVIDER_NETWORK_ERROR
OPENALEX_STATUS_REDIRECT = "redirect"
OPENALEX_STATUS_REDIRECT_REJECTED = "redirect_rejected"
OPENALEX_STATUS_RATE_LIMITED = "rate_limited"
OPENALEX_STATUS_SERVER_ERROR = "server_error"
OPENALEX_STATUS_HTTP_ERROR = "http_error"
OPENALEX_STATUS_CEILING_EXCEEDED = "ceiling_exceeded"
OPENALEX_STATUS_INVALID_IDENTIFIER = "invalid_identifier"

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_MAX_WAIT_MS = 365 * 24 * 60 * 60 * 1000
_MAX_REDIRECT_URL_LENGTH = 2048
_HEADER_SAFE_RE = re.compile(r"[^A-Za-z0-9-]")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_OPENALEX_PREFIXES = ("https://openalex.org/", "http://openalex.org/")
_DATE_RE = re.compile(r"\A([0-9]{4})-([0-9]{2})-([0-9]{2})\Z")
_TIMESTAMP_RE = re.compile(
    r"\A([0-9]{4})-([0-9]{2})-([0-9]{2})T"
    r"([0-9]{2}):([0-9]{2}):([0-9]{2})"
    r"(?:\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})?\Z"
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


class OpenAlexParseError(ValueError):
    """A recorded OpenAlex Work payload violates the bounded parser contract."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


class _OversizedPayloadError(ValueError):
    """A response body exceeds the configured provider byte ceiling."""


@dataclass(frozen=True)
class OpenAlexWorkRecord:
    work_id: str
    linked_ids: tuple[tuple[str, str], ...]
    doi: str | None
    linked_dois: tuple[str, ...]
    title: str
    authors: tuple[WorkAuthor, ...]
    authors_truncated: bool
    created_date: str | None
    updated_date: str | None
    publication_date: str | None
    partial_reasons: tuple[str, ...]


@dataclass(frozen=True)
class OpenAlexWorkOutcome:
    status: str
    reason: str | None = None
    http_status: int | None = None
    retryable: bool = False
    retry_after_ms: int | None = None
    wait_until_ms: int | None = None
    requested_arxiv_id: str | None = None
    requested_version: int | None = None
    requested_doi: str | None = None
    sent: bool = False
    sent_count: int = 0
    fetch_token: int | None = None
    redirects_followed: int = 0
    received_at_ms: int | None = None
    redirect_path: str | None = None
    observations: tuple[WorkObservation, ...] = ()
    records: tuple[OpenAlexWorkRecord, ...] = ()

    @property
    def has_observations(self) -> bool:
        return bool(self.observations)

    @property
    def work_ids(self) -> tuple[str, ...]:
        return tuple(record.work_id for record in self.records)


@dataclass(frozen=True)
class OpenAlexRecordSetClassification:
    status: str
    reason: str | None
    include_observations: bool


def classify_openalex_record_set(
    records: Sequence[tuple[Sequence[str], Sequence[str]]],
    *,
    requested_arxiv_id: str,
    metadata_doi: Any = None,
) -> OpenAlexRecordSetClassification:
    """Classify normalized (linked_dois, partial_reasons) record summaries identically to parsing."""
    base, _ = canonical_arxiv_identity(requested_arxiv_id, 1)
    requested_doi = canonical_arxiv_doi(base)
    pinned_doi = normalize_openalex_metadata_doi(metadata_doi)
    summaries = [
        (tuple(linked), tuple(partial)) for linked, partial in records
    ]
    if not summaries:
        return OpenAlexRecordSetClassification(
            status=OPENALEX_STATUS_NOT_FOUND,
            reason="no_matching_work",
            include_observations=False,
        )

    def valid_journal_alias(linked_dois: tuple[str, ...]) -> bool:
        if (
            pinned_doi is None
            or pinned_doi.startswith("10.48550/arxiv.")
            or pinned_doi not in linked_dois
        ):
            return False
        return not any(
            doi.startswith("10.48550/arxiv.") for doi in linked_dois
        )

    matched: list[int] = []
    aliased: list[int] = []
    mismatched: list[int] = []
    no_doi: list[int] = []
    for index, (linked_dois, _partial) in enumerate(summaries):
        if requested_doi in linked_dois:
            matched.append(index)
        elif valid_journal_alias(linked_dois):
            aliased.append(index)
        elif linked_dois:
            mismatched.append(index)
        else:
            no_doi.append(index)

    def has_competing_arxiv_doi(linked_dois: tuple[str, ...]) -> bool:
        return any(doi.startswith("10.48550/arxiv.") for doi in linked_dois)

    unvalidated_mismatch = [
        index
        for index in mismatched
        if pinned_doi is None
        and not has_competing_arxiv_doi(summaries[index][0])
    ]
    if unvalidated_mismatch:
        return OpenAlexRecordSetClassification(
            status=OPENALEX_STATUS_MISMATCHED,
            reason="requested_doi_not_linked",
            include_observations=False,
        )
    if len(summaries) > 1:
        if not matched and not aliased:
            if mismatched:
                return OpenAlexRecordSetClassification(
                    status=OPENALEX_STATUS_MISMATCHED,
                    reason="requested_doi_not_linked",
                    include_observations=True,
                )
            reasons = sorted(
                {
                    item
                    for _linked, partial in summaries
                    for item in partial
                }
            )
            return OpenAlexRecordSetClassification(
                status=OPENALEX_STATUS_PARTIAL,
                reason=reasons[0] if reasons else "incomplete_work_fields",
                include_observations=True,
            )
        return OpenAlexRecordSetClassification(
            status=OPENALEX_STATUS_MULTIPLE,
            reason="multiple_works",
            include_observations=True,
        )
    partial = summaries[0][1]
    if 0 in matched:
        if partial:
            return OpenAlexRecordSetClassification(
                status=OPENALEX_STATUS_PARTIAL,
                reason=partial[0],
                include_observations=True,
            )
        return OpenAlexRecordSetClassification(
            status=OPENALEX_STATUS_FOUND,
            reason=None,
            include_observations=True,
        )
    if 0 in aliased:
        if partial:
            return OpenAlexRecordSetClassification(
                status=OPENALEX_STATUS_PARTIAL,
                reason=partial[0],
                include_observations=True,
            )
        return OpenAlexRecordSetClassification(
            status=OPENALEX_STATUS_FOUND,
            reason="linked_journal_doi_alias",
            include_observations=True,
        )
    if 0 in mismatched:
        return OpenAlexRecordSetClassification(
            status=OPENALEX_STATUS_MISMATCHED,
            reason="requested_doi_not_linked",
            include_observations=True,
        )
    return OpenAlexRecordSetClassification(
        status=OPENALEX_STATUS_PARTIAL,
        reason=partial[0] if partial else "incomplete_work_fields",
        include_observations=True,
    )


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


def canonical_openalex_request_identity(
    arxiv_id: Any, version: Any = None
) -> tuple[str, int]:
    """Return the canonical base arXiv identifier and requested positive version."""
    return _canonical_request_identity(arxiv_id, version)


def openalex_work_lookup_path(arxiv_id: Any, version: Any = None) -> str:
    """Build the fixed OpenAlex exact arXiv-DOI filter request path."""
    base, _version = _canonical_request_identity(arxiv_id, version)
    doi = canonical_arxiv_doi(base)
    encoded_doi = quote(doi, safe="/:")
    return (
        f"/works?filter=doi:{encoded_doi}"
        f"&per-page={OPENALEX_WORK_RESULTS_PER_PAGE}"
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


def parse_openalex_retry_after_ms(
    headers: Any, *, now_ms: int | None = None
) -> int | None:
    """Parse a bounded Retry-After or rate-limit-reset wait from response headers."""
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


def _normalize_openalex_id(value: Any, prefix: str, field: str) -> str:
    if not isinstance(value, str):
        raise OpenAlexParseError("invalid_id", f"{field} must be a string")
    text = value.strip()
    if (
        not text
        or len(text) > 256
        or _CONTROL_RE.search(text)
        or any(ch.isspace() for ch in text)
    ):
        raise OpenAlexParseError("invalid_id", f"{field} is not a valid OpenAlex id")
    for origin in _OPENALEX_PREFIXES:
        if text.startswith(origin):
            text = text[len(origin) :]
            break
    else:
        if "://" in text or "/" in text:
            raise OpenAlexParseError("invalid_id", f"{field} has an unsupported form")
    if re.fullmatch(rf"\A{re.escape(prefix)}[0-9]+\Z", text) is None:
        raise OpenAlexParseError("invalid_id", f"{field} is not a valid OpenAlex id")
    return text


def _optional_timestamp(value: Any, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 64:
        raise OpenAlexParseError("invalid_timestamp", f"{field} must be a string")
    if _DATE_RE.match(value):
        try:
            date(int(value[0:4]), int(value[5:7]), int(value[8:10]))
        except ValueError as exc:
            raise OpenAlexParseError(
                "invalid_timestamp", f"{field} is not a valid date"
            ) from exc
        return value
    match = _TIMESTAMP_RE.match(value)
    if match is None:
        raise OpenAlexParseError(
            "invalid_timestamp", f"{field} is not a valid OpenAlex timestamp"
        )
    year, month, day, hour, minute, second = (int(match.group(i)) for i in range(1, 7))
    if hour > 23 or minute > 59 or second > 59:
        raise OpenAlexParseError(
            "invalid_timestamp", f"{field} is not a valid OpenAlex timestamp"
        )
    offset = match.group(7)
    if offset and offset != "Z":
        off_hour = int(offset[1:3])
        off_minute = int(offset[4:6])
        if off_hour > 23 or off_minute > 59:
            raise OpenAlexParseError(
                "invalid_timestamp", f"{field} has an invalid timezone offset"
            )
    try:
        datetime(year, month, day, hour, minute, second)
    except ValueError as exc:
        raise OpenAlexParseError(
            "invalid_timestamp", f"{field} is not a valid OpenAlex timestamp"
        ) from exc
    return value


def _parse_linked_ids(raw_work: Mapping[str, Any]) -> dict[str, str]:
    value = raw_work.get("ids")
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise OpenAlexParseError("invalid_ids", "ids must be an object")
    linked: dict[str, str] = {}
    for key, item in value.items():
        if (
            not isinstance(key, str)
            or not key
            or len(key) > 64
            or _CONTROL_RE.search(key)
        ):
            raise OpenAlexParseError("invalid_ids", "ids object has an invalid key")
        if item is None:
            continue
        if not isinstance(item, str):
            raise OpenAlexParseError("invalid_ids", f"ids[{key!r}] must be a string")
        text = item.strip()
        if not text or len(text) > 2048 or _CONTROL_RE.search(text):
            raise OpenAlexParseError("invalid_ids", f"ids[{key!r}] is invalid")
        linked[key] = text
    return linked


def _parse_institutions(raw_authorship: Mapping[str, Any]) -> tuple[WorkInstitution, ...]:
    value = raw_authorship.get("institutions")
    if value is None:
        return ()
    if not isinstance(value, list):
        raise OpenAlexParseError(
            "invalid_institutions", "institutions must be a list"
        )
    result: list[WorkInstitution] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise OpenAlexParseError(
                "invalid_institutions", "institution entries must be objects"
            )
        raw_id = item.get("id")
        institution_id = (
            _normalize_openalex_id(raw_id, "I", "institution.id")
            if raw_id is not None
            else None
        )
        raw_name = item.get("display_name")
        if raw_name is None:
            raw_name = item.get("name")
        if raw_name is None:
            name = ""
        elif isinstance(raw_name, str):
            name = raw_name
        else:
            raise OpenAlexParseError(
                "invalid_institution_name", "institution name must be a string"
            )
        result.append(WorkInstitution(openalex_id=institution_id, name=name))
    return tuple(result)


def _parse_raw_affiliations(raw_authorship: Mapping[str, Any]) -> tuple[str, ...]:
    result: list[str] = []
    seen: set[str] = set()

    def add(value: str) -> None:
        if value not in seen:
            seen.add(value)
            result.append(value)

    raw_strings = raw_authorship.get("raw_affiliation_strings")
    if raw_strings is not None:
        if not isinstance(raw_strings, list):
            raise OpenAlexParseError(
                "invalid_raw_affiliations",
                "raw_affiliation_strings must be a list",
            )
        for item in raw_strings:
            if not isinstance(item, str):
                raise OpenAlexParseError(
                    "invalid_raw_affiliations",
                    "raw_affiliation_strings must contain strings",
                )
            add(item)
    raw_objects = raw_authorship.get("raw_affiliations")
    if raw_objects is not None:
        if not isinstance(raw_objects, list):
            raise OpenAlexParseError(
                "invalid_raw_affiliations", "raw_affiliations must be a list"
            )
        for item in raw_objects:
            if isinstance(item, str):
                add(item)
            elif isinstance(item, Mapping):
                raw = item.get("raw_affiliation_string")
                if raw is None:
                    continue
                if not isinstance(raw, str):
                    raise OpenAlexParseError(
                        "invalid_raw_affiliations",
                        "raw_affiliation_string must be a string",
                    )
                add(raw)
            else:
                raise OpenAlexParseError(
                    "invalid_raw_affiliations",
                    "raw_affiliations entries must be objects or strings",
                )
    return tuple(result)


_AUTHOR_LATIN_TRANSLATION = str.maketrans(
    {
        "ł": "l",
        "ø": "o",
        "đ": "d",
        "ð": "d",
        "þ": "th",
        "ß": "ss",
        "æ": "ae",
        "œ": "oe",
        "ı": "i",
        "ħ": "h",
        "ŋ": "ng",
        "ſ": "s",
    }
)


def _normalize_author_name(name: str) -> str:
    return normalize_identity_text(_canonical_author_name(name)).translate(
        _AUTHOR_LATIN_TRANSLATION
    )


def _canonical_author_name(name: str) -> str:
    """Return a Given-Family form for the common OpenAlex "Family, Given" form."""
    text = " ".join(name.strip().split())
    if "," not in text:
        return text
    family, given = text.split(",", 1)
    family = family.strip()
    given = given.strip()
    if family and given:
        return f"{given} {family}"
    return text


def _tokens_match(left: str, right: str) -> bool:
    if left == right:
        return True
    if len(left) == 1 and right.startswith(left):
        return True
    if len(right) == 1 and left.startswith(right):
        return True
    return False


def _author_tokens_compatible(
    left: tuple[str, ...], right: tuple[str, ...]
) -> bool:
    if not left or not right:
        return False
    if left == right:
        return True
    if len(left) == 1 or len(right) == 1:
        return _tokens_match(left[0], right[0])

    def contains(longer: tuple[str, ...], shorter: tuple[str, ...]) -> bool:
        index = 0
        for token in longer:
            if index < len(shorter) and _tokens_match(token, shorter[index]):
                index += 1
        return index == len(shorter)

    if contains(left, right) or contains(right, left):
        return True
    # Some OpenAlex records reverse the given/family order for names that
    # arXiv lists family-first (for example "Zhuang Ziman").
    if len(left) == len(right) and all(
        _tokens_match(a, b) for a, b in zip(left, reversed(right))
    ):
        return True
    return False


def _has_non_latin_script(name: str) -> bool:
    for ch in name:
        if not ch.isalpha() or ord(ch) <= 0x7F:
            continue
        try:
            if not unicodedata.name(ch).startswith("LATIN"):
                return True
        except ValueError:
            return True
    return False


def _author_names_agree(display_name: str, raw_name: str) -> bool:
    """Whether OpenAlex display and raw author names identify the same name.

    OpenAlex exposes raw_author_name in the source's bibliographic form, often
    "Family, Given", while display_name may use the OpenAlex author profile's
    canonical name (middle initials, expanded given names, or another script).
    Accept equivalent names and conservative initial/script variants, while
    still rejecting contradictory identities.
    """
    display = _normalize_author_name(display_name)
    raw = _normalize_author_name(raw_name)
    if display == raw:
        return True
    if _author_tokens_compatible(tuple(display.split()), tuple(raw.split())):
        return True
    if display and raw and (
        _has_non_latin_script(display_name) or _has_non_latin_script(raw_name)
    ):
        return True
    return False


def _select_author_name(display_name: str, raw_name: str) -> str:
    """Prefer the bibliographic source name when it carries more exact detail."""
    display_canonical = _canonical_author_name(display_name)
    raw_canonical = _canonical_author_name(raw_name)
    if normalize_identity_text(display_canonical) == normalize_identity_text(raw_canonical):
        if "," in display_name or "," in raw_name:
            return raw_canonical
        return " ".join(display_name.split())
    return raw_canonical


def _parse_authorships(
    raw_work: Mapping[str, Any],
) -> tuple[tuple[WorkAuthor, ...], bool, tuple[str, ...]]:
    value = raw_work.get("authorships")
    partial_reasons: set[str] = set()
    explicit_truncated = False
    for key in ("authors_truncated", "authorships_truncated"):
        raw_flag = raw_work.get(key)
        if raw_flag is None:
            continue
        if not isinstance(raw_flag, bool):
            raise OpenAlexParseError("invalid_authorships", f"{key} must be boolean")
        explicit_truncated = explicit_truncated or raw_flag
    authors_count = raw_work.get("authors_count")
    if authors_count is not None:
        if (
            isinstance(authors_count, bool)
            or not isinstance(authors_count, int)
            or authors_count < 0
        ):
            raise OpenAlexParseError(
                "invalid_authorships", "authors_count must be a non-negative integer"
            )
    if value is None:
        truncated = explicit_truncated or (
            authors_count is not None and authors_count > 0
        )
        reasons = {"work_authors_missing"}
        if truncated:
            reasons.add("work_authors_truncated")
        return (), truncated, tuple(sorted(reasons))
    if not isinstance(value, list):
        raise OpenAlexParseError("invalid_authorships", "authorships must be a list")
    authors: list[WorkAuthor] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise OpenAlexParseError(
                "invalid_authorship", "authorship entries must be objects"
            )
        author = item.get("author")
        if author is not None and not isinstance(author, Mapping):
            raise OpenAlexParseError(
                "invalid_author", "authorship author must be an object"
            )
        raw_name = item.get("raw_author_name")
        if raw_name is not None and not isinstance(raw_name, str):
            raise OpenAlexParseError(
                "invalid_author_name", "raw_author_name must be a string"
            )
        display_name = author.get("display_name") if author is not None else None
        if display_name is not None and not isinstance(display_name, str):
            raise OpenAlexParseError(
                "invalid_author_name", "author display_name must be a string"
            )
        display_populated = (
            isinstance(display_name, str) and bool(display_name.strip())
        )
        raw_name_populated = isinstance(raw_name, str) and bool(raw_name.strip())
        if display_populated and raw_name_populated:
            if not _author_names_agree(display_name, raw_name):
                raise OpenAlexParseError(
                    "conflicting_author_name",
                    "author display_name and raw_author_name disagree",
                )
            name = _select_author_name(display_name, raw_name)
        elif display_populated:
            name = _canonical_author_name(display_name)
        elif raw_name_populated:
            name = _canonical_author_name(raw_name)
        else:
            name = display_name if isinstance(display_name, str) else (raw_name or "")
        author_id: str | None = None
        if author is not None and author.get("id") is not None:
            author_id = _normalize_openalex_id(author.get("id"), "A", "author.id")
        collective_values: list[bool] = []
        for holder in (item, author):
            if holder is None or "collective" not in holder:
                continue
            flag = holder.get("collective")
            if flag is None:
                continue
            if not isinstance(flag, bool):
                raise OpenAlexParseError(
                    "invalid_collective", "collective must be boolean"
                )
            collective_values.append(flag)
        if collective_values:
            if len(set(collective_values)) > 1:
                raise OpenAlexParseError(
                    "invalid_collective", "conflicting collective markers"
                )
            collective = collective_values[0]
        else:
            collective = author is None and bool(name.strip())
        institutions = _parse_institutions(item)
        raw_affiliations = _parse_raw_affiliations(item)
        if not name.strip():
            partial_reasons.add("work_author_name_missing")
        authors.append(
            WorkAuthor(
                name=name,
                author_id=author_id,
                institutions=institutions,
                raw_affiliations=raw_affiliations,
                collective=collective,
            )
        )
    if not authors:
        partial_reasons.add("work_authors_missing")
    if authors_count is not None and authors_count < len(authors):
        raise OpenAlexParseError(
            "invalid_authorships",
            "authors_count is smaller than the returned authorships length",
        )
    truncated = explicit_truncated or (
        authors_count is not None and authors_count > len(authors)
    )
    if truncated:
        partial_reasons.add("work_authors_truncated")
    return tuple(authors), truncated, tuple(sorted(partial_reasons))


def _normalize_supplied_doi(value: Any, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise OpenAlexParseError("invalid_doi", f"{field} must be a string or null")
    if not value.strip():
        return None
    normalized = normalize_doi(value)
    if not normalized:
        raise OpenAlexParseError("invalid_doi", f"{field} is not a valid DOI")
    return normalized


def normalize_openalex_metadata_doi(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("metadata_doi must be a string or None")
    if not value.strip():
        return None
    normalized = normalize_doi(value)
    if not normalized:
        raise ValueError("metadata_doi is not a valid DOI")
    return normalized


def _normalize_pinned_metadata_doi(value: Any) -> str | None:
    return normalize_openalex_metadata_doi(value)


def _parse_location_dois(raw_work: Mapping[str, Any]) -> list[str]:
    """Collect valid DOIs attached to OpenAlex work locations."""
    locations = raw_work.get("locations")
    if not isinstance(locations, list):
        return []
    result: list[str] = []
    for item in locations:
        if not isinstance(item, Mapping):
            continue
        value = item.get("doi")
        if not isinstance(value, str) or not value.strip():
            continue
        normalized = normalize_doi(value)
        if normalized:
            result.append(normalized)
    return result


def _arxiv_doi_from_linked_id(value: Any) -> str | None:
    """Convert an OpenAlex ids.arxiv URL into its canonical arXiv DOI."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    prefixes = (
        "https://arxiv.org/abs/",
        "http://arxiv.org/abs/",
        "https://arxiv.org/pdf/",
        "http://arxiv.org/pdf/",
        "arXiv:",
    )
    for prefix in prefixes:
        if text.startswith(prefix):
            candidate = text[len(prefix):]
            if candidate.endswith(".pdf"):
                candidate = candidate[:-4]
            parsed = parse_provider_arxiv_id(candidate)
            if parsed is not None:
                return canonical_arxiv_doi(parsed[0])
            return None
    return None


def parse_openalex_work_record(raw: Any) -> OpenAlexWorkRecord:
    """Parse one OpenAlex Work object into a bounded normalized record."""
    if not isinstance(raw, Mapping):
        raise OpenAlexParseError("invalid_work", "work must be an object")
    linked_ids_map = _parse_linked_ids(raw)
    ids_openalex = linked_ids_map.get("openalex")
    raw_top_id = raw.get("id")
    top_id: str | None = None
    if raw_top_id is not None:
        top_id = _normalize_openalex_id(raw_top_id, "W", "id")
    ids_id: str | None = None
    if ids_openalex is not None:
        ids_id = _normalize_openalex_id(ids_openalex, "W", "ids.openalex")
    if top_id is not None and ids_id is not None and top_id != ids_id:
        raise OpenAlexParseError("conflicting_work_id", "work id fields disagree")
    work_id = top_id or ids_id
    if work_id is None:
        raise OpenAlexParseError("missing_work_id", "work id is required")

    raw_dois: list[str] = []
    top_doi = _normalize_supplied_doi(raw.get("doi"), "doi")
    if top_doi is not None:
        raw_dois.append(top_doi)
    ids_doi = _normalize_supplied_doi(linked_ids_map.get("doi"), "ids.doi")
    if ids_doi is not None:
        raw_dois.append(ids_doi)
    if top_doi is not None and ids_doi is not None and top_doi != ids_doi:
        top_is_arxiv = top_doi.startswith("10.48550/arxiv.")
        ids_is_arxiv = ids_doi.startswith("10.48550/arxiv.")
        if top_is_arxiv == ids_is_arxiv:
            raise OpenAlexParseError(
                "conflicting_doi", "doi and ids.doi disagree"
            )

    # Keep the persisted DOI pair bounded: primary top/ids DOI plus at most one
    # exact arXiv DOI carried by ids.arxiv or a work location.
    selected_dois: list[str] = []
    for candidate in raw_dois:
        if candidate not in selected_dois and len(selected_dois) < 2:
            selected_dois.append(candidate)
    extra_arxiv_dois: list[str] = []
    arxiv_doi = _arxiv_doi_from_linked_id(linked_ids_map.get("arxiv"))
    if arxiv_doi is not None:
        extra_arxiv_dois.append(arxiv_doi)
    for location_doi in _parse_location_dois(raw):
        if location_doi.startswith("10.48550/arxiv."):
            extra_arxiv_dois.append(location_doi)
    for candidate in extra_arxiv_dois:
        if candidate not in selected_dois and len(selected_dois) < 2:
            selected_dois.append(candidate)
    if len(selected_dois) == 1 and selected_dois[0].startswith("10.48550/arxiv."):
        for location_doi in _parse_location_dois(raw):
            if not location_doi.startswith("10.48550/arxiv."):
                if location_doi not in selected_dois:
                    selected_dois.append(location_doi)
                break
    if not selected_dois:
        for location_doi in _parse_location_dois(raw):
            selected_dois.append(location_doi)
            break
    linked_dois = tuple(sorted(set(selected_dois)))
    doi = top_doi or ids_doi

    partial_reasons: set[str] = set()
    display_name = raw.get("display_name")
    title_field = raw.get("title")
    if display_name is not None and not isinstance(display_name, str):
        raise OpenAlexParseError(
            "invalid_title", "display_name must be a string or null"
        )
    if title_field is not None and not isinstance(title_field, str):
        raise OpenAlexParseError("invalid_title", "title must be a string or null")
    display_populated = isinstance(display_name, str) and bool(display_name.strip())
    title_populated = isinstance(title_field, str) and bool(title_field.strip())
    if display_populated and title_populated:
        if normalize_identity_text(display_name) != normalize_identity_text(
            title_field
        ):
            raise OpenAlexParseError(
                "conflicting_title", "display_name and title disagree"
            )
        title = display_name
    elif display_populated:
        title = display_name
    elif title_populated:
        title = title_field
    else:
        title = display_name if isinstance(display_name, str) else ""
    if not title.strip():
        partial_reasons.add("work_title_missing")

    authors, authors_truncated, author_reasons = _parse_authorships(raw)
    partial_reasons.update(author_reasons)
    if not linked_dois:
        partial_reasons.add("work_doi_missing")

    created_date = _optional_timestamp(raw.get("created_date"), "created_date")
    updated_date = _optional_timestamp(raw.get("updated_date"), "updated_date")
    publication_date = _optional_timestamp(
        raw.get("publication_date"), "publication_date"
    )
    linked_ids = tuple(sorted(linked_ids_map.items()))
    return OpenAlexWorkRecord(
        work_id=work_id,
        linked_ids=linked_ids,
        doi=doi,
        linked_dois=linked_dois,
        title=title,
        authors=authors,
        authors_truncated=authors_truncated,
        created_date=created_date,
        updated_date=updated_date,
        publication_date=publication_date,
        partial_reasons=tuple(sorted(partial_reasons)),
    )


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


def parse_openalex_works_payload(
    payload: Any,
    arxiv_id: Any,
    version: Any = None,
    *,
    observed_at: int | None = None,
    source_version: str = OPENALEX_SOURCE_VERSION,
    observation_id: int | str | None = None,
    fetch_token: int | None = None,
    revision: int | None = None,
    identity_provenance: str = "verified_exact",
    metadata_doi: Any = None,
) -> OpenAlexWorkOutcome:
    """Normalize a decoded OpenAlex Works list payload into Work observations."""
    base, requested_version = _canonical_request_identity(arxiv_id, version)
    requested_doi = canonical_arxiv_doi(base)
    pinned_doi = _normalize_pinned_metadata_doi(metadata_doi)
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")
    if not isinstance(identity_provenance, str):
        raise ValueError("identity_provenance must be a string")
    if observed_at is not None and (
        isinstance(observed_at, bool) or not isinstance(observed_at, int)
    ):
        raise ValueError("observed_at must be an integer or None")
    if not isinstance(payload, Mapping):
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_MALFORMED,
            reason="invalid_payload",
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
        )
    meta_count: int | None = None
    if "meta" in payload and payload.get("meta") is not None:
        meta = payload.get("meta")
        if not isinstance(meta, Mapping):
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_MALFORMED,
                reason="invalid_meta",
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
            )
        if "count" in meta and meta.get("count") is not None:
            count = meta.get("count")
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                return OpenAlexWorkOutcome(
                    status=OPENALEX_STATUS_MALFORMED,
                    reason="invalid_meta",
                    requested_arxiv_id=base,
                    requested_version=requested_version,
                    requested_doi=requested_doi,
                )
            meta_count = count
    results = payload.get("results")
    if not isinstance(results, list):
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_MALFORMED,
            reason="invalid_results",
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
        )
    if meta_count is not None:
        if meta_count > len(results):
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_PARTIAL,
                reason="incomplete_results",
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                http_status=200,
                records=(),
                observations=(),
            )
        if meta_count < len(results):
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_MALFORMED,
                reason="inconsistent_result_count",
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                records=(),
                observations=(),
            )
    if len(results) > OPENALEX_WORK_RESULTS_PER_PAGE:
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_MALFORMED,
            reason="too_many_works",
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            records=(),
            observations=(),
        )
    records: list[OpenAlexWorkRecord] = []
    for raw in results:
        try:
            records.append(parse_openalex_work_record(raw))
        except OpenAlexParseError as exc:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_MALFORMED,
                reason=exc.code,
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                records=(),
                observations=(),
            )
    if not records:
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_NOT_FOUND,
            reason="no_matching_work",
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            http_status=200,
        )

    def observation_for(record: OpenAlexWorkRecord) -> WorkObservation:
        return WorkObservation(
            provider=PROVIDER_OPENALEX,
            work_id=record.work_id,
            arxiv_id=base,
            version=requested_version,
            title=record.title,
            authors=record.authors,
            linked_dois=record.linked_dois,
            doi=record.doi,
            authors_truncated=record.authors_truncated,
            observed_at=observed_at,
            observation_id=observation_id,
            fetch_token=fetch_token,
            revision=revision,
            source_version=source_version,
            identity_provenance=identity_provenance,
        )

    classification = classify_openalex_record_set(
        [
            (record.linked_dois, record.partial_reasons)
            for record in records
        ],
        requested_arxiv_id=base,
        metadata_doi=metadata_doi,
    )
    observations = (
        tuple(observation_for(record) for record in records)
        if classification.include_observations
        else ()
    )
    return OpenAlexWorkOutcome(
        status=classification.status,
        reason=classification.reason,
        requested_arxiv_id=base,
        requested_version=requested_version,
        requested_doi=requested_doi,
        http_status=200,
        records=tuple(records),
        observations=observations,
    )


def _parse_openalex_lookup_path(path: Any) -> tuple[str, str] | None:
    if (
        not isinstance(path, str)
        or not path
        or _CONTROL_RE.search(path)
        or any(ch.isspace() for ch in path)
    ):
        return None
    parsed = urlsplit(path)
    if parsed.scheme or parsed.netloc or parsed.fragment:
        return None
    if parsed.path != "/works" or "\\" in parsed.path:
        return None
    try:
        pairs = parse_qsl(parsed.query, keep_blank_values=True)
    except ValueError:
        return None
    if len(pairs) != 2:
        return None
    keys = [key for key, _value in pairs]
    if len(set(keys)) != 2 or set(keys) != {"filter", "per-page"}:
        return None
    values = dict(pairs)
    filter_value = values["filter"]
    page_value = values["per-page"]
    if not filter_value or not page_value:
        return None
    return filter_value, page_value


def validate_openalex_redirect(
    location: Any, requested_path: str | None = None
) -> str | None:
    """Return a same-origin equivalent Works lookup path for a safe redirect."""
    expected = _parse_openalex_lookup_path(requested_path)
    if expected is None:
        return None
    if not isinstance(location, str):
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
        if host is None or host.lower() != OPENALEX_API_HOST:
            return None
        if port not in (None, OPENALEX_API_PORT):
            return None
        if parsed.fragment:
            return None
    path = parsed.path
    if path != "/works" or "\\" in path or "//" in path:
        return None
    query = parsed.query
    if _CONTROL_RE.search(query) or any(ch.isspace() for ch in query):
        return None
    redirect_path = path + (f"?{query}" if query else "")
    if _parse_openalex_lookup_path(redirect_path) != expected:
        return None
    return redirect_path


def _error_outcome(
    response: Any,
    status: int | None,
    *,
    requested_arxiv_id: str | None = None,
    requested_version: int | None = None,
    requested_doi: str | None = None,
    received_at_ms: int | None = None,
) -> OpenAlexWorkOutcome:
    raw_error = str(getattr(response, "error_class", None) or "").strip().lower()
    if raw_error in _TIMEOUT_ERROR_CODES:
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_TIMEOUT,
            reason=PROVIDER_TIMEOUT,
            http_status=status,
            retryable=True,
            requested_arxiv_id=requested_arxiv_id,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=received_at_ms,
        )
    reason = raw_error if raw_error in _NETWORK_ERROR_CODES else PROVIDER_NETWORK_ERROR
    return OpenAlexWorkOutcome(
        status=OPENALEX_STATUS_NETWORK_ERROR,
        reason=reason,
        http_status=status,
        retryable=True,
        requested_arxiv_id=requested_arxiv_id,
        requested_version=requested_version,
        requested_doi=requested_doi,
        received_at_ms=received_at_ms,
    )


def classify_openalex_response(
    response: Any,
    arxiv_id: Any,
    version: Any = None,
    *,
    now_ms: int | None = None,
    max_response_bytes: int = MAX_PROVIDER_RESPONSE_BYTES,
    source_version: str = OPENALEX_SOURCE_VERSION,
    observation_id: int | str | None = None,
    fetch_token: int | None = None,
    revision: int | None = None,
    identity_provenance: str = "verified_exact",
    metadata_doi: Any = None,
) -> OpenAlexWorkOutcome:
    """Classify one recorded OpenAlex response without performing any I/O."""
    base, requested_version = _canonical_request_identity(arxiv_id, version)
    requested_doi = canonical_arxiv_doi(base)
    requested_path = openalex_work_lookup_path(base, requested_version)
    _normalize_pinned_metadata_doi(metadata_doi)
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
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=now_ms,
        )
    if status == 200:
        size = _response_wire_size(response)
        if size is None:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_MALFORMED,
                reason="invalid_body_encoding",
                http_status=200,
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                received_at_ms=now_ms,
            )
        if size > max_bytes:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_OVERSIZED,
                reason="response_too_large",
                http_status=200,
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                received_at_ms=now_ms,
            )
        try:
            payload = _response_json_object(response, max_bytes=max_bytes)
        except _OversizedPayloadError:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_OVERSIZED,
                reason="response_too_large",
                http_status=200,
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                received_at_ms=now_ms,
            )
        except (
            ValueError,
            TypeError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            RecursionError,
        ):
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_MALFORMED,
                reason="invalid_json",
                http_status=200,
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                received_at_ms=now_ms,
            )
        parsed = parse_openalex_works_payload(
            payload,
            base,
            requested_version,
            observed_at=now_ms,
            source_version=source_version,
            observation_id=observation_id,
            fetch_token=fetch_token,
            revision=revision,
            identity_provenance=identity_provenance,
            metadata_doi=metadata_doi,
        )
        return OpenAlexWorkOutcome(
            status=parsed.status,
            reason=parsed.reason,
            http_status=200,
            retryable=parsed.retryable,
            retry_after_ms=parsed.retry_after_ms,
            wait_until_ms=parsed.wait_until_ms,
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=now_ms,
            observations=parsed.observations,
            records=parsed.records,
        )
    if status in _REDIRECT_STATUSES:
        location = _header_value(getattr(response, "headers", None), "Location")
        redirect_path = validate_openalex_redirect(location, requested_path)
        if redirect_path is None:
            return OpenAlexWorkOutcome(
                status=OPENALEX_STATUS_REDIRECT_REJECTED,
                reason="unsafe_redirect",
                http_status=status,
                requested_arxiv_id=base,
                requested_version=requested_version,
                requested_doi=requested_doi,
                received_at_ms=now_ms,
            )
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_REDIRECT,
            reason="same_origin_works_redirect",
            http_status=status,
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=now_ms,
            redirect_path=redirect_path,
        )
    if status == 404:
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_NOT_FOUND,
            reason="not_found",
            http_status=404,
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=now_ms,
        )
    if status == 429:
        retry_after_ms = parse_openalex_retry_after_ms(
            getattr(response, "headers", None), now_ms=now_ms
        )
        wait_until = (
            now_ms + retry_after_ms
            if retry_after_ms is not None and now_ms is not None
            else None
        )
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_RATE_LIMITED,
            reason=OPENALEX_STATUS_RATE_LIMITED,
            http_status=429,
            retryable=True,
            retry_after_ms=retry_after_ms,
            wait_until_ms=wait_until,
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=now_ms,
        )
    if 500 <= status < 600:
        retry_after_ms = parse_openalex_retry_after_ms(
            getattr(response, "headers", None), now_ms=now_ms
        )
        wait_until = (
            now_ms + retry_after_ms
            if retry_after_ms is not None and now_ms is not None
            else None
        )
        return OpenAlexWorkOutcome(
            status=OPENALEX_STATUS_SERVER_ERROR,
            reason=f"http_{status}",
            http_status=status,
            retryable=True,
            retry_after_ms=retry_after_ms,
            wait_until_ms=wait_until,
            requested_arxiv_id=base,
            requested_version=requested_version,
            requested_doi=requested_doi,
            received_at_ms=now_ms,
        )
    return OpenAlexWorkOutcome(
        status=OPENALEX_STATUS_HTTP_ERROR,
        reason=f"http_{status}",
        http_status=status,
        requested_arxiv_id=base,
        requested_version=requested_version,
        requested_doi=requested_doi,
        received_at_ms=now_ms,
    )


__all__ = [
    "OPENALEX_API_HOST",
    "OPENALEX_API_PORT",
    "OPENALEX_SOURCE_VERSION",
    "OPENALEX_WORK_RESULTS_PER_PAGE",
    "OPENALEX_STATUS_CEILING_EXCEEDED",
    "OPENALEX_STATUS_FOUND",
    "OPENALEX_STATUS_HTTP_ERROR",
    "OPENALEX_STATUS_INVALID_IDENTIFIER",
    "OPENALEX_STATUS_MALFORMED",
    "OPENALEX_STATUS_MISMATCHED",
    "OPENALEX_STATUS_MULTIPLE",
    "OPENALEX_STATUS_NETWORK_ERROR",
    "OPENALEX_STATUS_NOT_FOUND",
    "OPENALEX_STATUS_OVERSIZED",
    "OPENALEX_STATUS_PARTIAL",
    "OPENALEX_STATUS_RATE_LIMITED",
    "OPENALEX_STATUS_REDIRECT",
    "OPENALEX_STATUS_REDIRECT_REJECTED",
    "OPENALEX_STATUS_SERVER_ERROR",
    "OPENALEX_STATUS_TIMEOUT",
    "OpenAlexParseError",
    "OpenAlexWorkOutcome",
    "OpenAlexRecordSetClassification",
    "OpenAlexWorkRecord",
    "canonical_openalex_request_identity",
    "classify_openalex_record_set",
    "classify_openalex_response",
    "normalize_openalex_metadata_doi",
    "openalex_work_lookup_path",
    "parse_openalex_retry_after_ms",
    "parse_openalex_work_record",
    "parse_openalex_works_payload",
    "validate_openalex_redirect",
]
