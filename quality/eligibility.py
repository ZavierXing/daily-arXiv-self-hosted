"""Freshness policy and pure current-eligibility versus dated-history evaluation."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any, Iterable

from quality.models import (
    ArxivMetadataAttempt,
    ArxivMetadataObservation,
    CitationAttempt,
    CitationObservation,
    MAX_ARXIV_COMMENTS_LENGTH,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_RATE_LIMITED,
    PROVIDER_TIMEOUT,
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_INACCESSIBLE,
    RepositoryDeclaration,
    RepositoryAttempt,
    RepositoryObservation,
    SEMANTIC_SCHOLAR_SOURCE,
    STATE_CURRENT,
    STATE_INACCESSIBLE,
    STATE_STALE,
    STATE_UNAVAILABLE,
)

DAY_MS = 24 * 60 * 60 * 1000
HOUR_MS = 60 * 60 * 1000
MINUTE_MS = 60 * 1000

# Stable version of the pure eligibility rules below. Bump this whenever the
# evaluation ordering or reason semantics change so stored/published snapshots
# remain auditable against the rule that produced them.
ELIGIBILITY_RULE_VERSION = 1
ELIGIBILITY_RULE_NAME = "eligibility_v1"

_BOUNDARY_RE = re.compile(r"[.!?;]+(?=\s|$)")
_PENDING_OR_NEGATED_RE = re.compile(
    r"(?i)(?:"
    r"\b(?:not|never|no\s+longer)\b[^.;!?]{0,30}\b(?:accepted|published|appears?|in\s+press)\b"
    r"|\b(?:under\s+review|in\s+review|submitted|awaiting|decision|pending|revisions?|whether|if)\b"
    r")"
)
_PAPER_SUBJECT_PATTERN = (
    r"(?:(?:this|our|the)\s+)?"
    r"(?:(?:paper|work|article|manuscript|submission|preprint|version|"
    r"camera-ready)(?:\s+(?:paper|version))?)"
)
_VENUE_PREPOSITION = r"(?:in|at|by|as)"
_ACCEPT_PREPOSITION = r"(?:at|to|by|for|in|into|as)"
_STANDALONE_ACCEPT_RE = re.compile(
    rf"(?i)^\s*accepted(?:\s+(?P<prep>{_ACCEPT_PREPOSITION})\b\s*"
    r"(?P<target>.+?))?\s*$"
)
_SUBJECT_ACCEPT_RE = re.compile(
    rf"(?i)^\s*{_PAPER_SUBJECT_PATTERN}\s+"
    r"(?:(?:has|have|was|is|were|got|will)\s+)?(?:been\s+)?"
    r"(?:recently\s+|now\s+|officially\s+)?accepted"
    rf"(?:\s+(?P<prep>{_ACCEPT_PREPOSITION})\b\s*(?P<target>.+?))?\s*$"
)
_PUBLICATION_VERB = (
    r"(?:to\s+appear|will\s+appear|appears?|to\s+be\s+published|"
    r"published(?:\s+online)?)"
)
_STANDALONE_PUBLICATION_RE = re.compile(
    rf"(?i)^\s*(?:{_PUBLICATION_VERB}\s+(?P<prep>{_VENUE_PREPOSITION})\b\s*"
    r"(?P<target>.+?)|in\s+press)\s*$"
)
_SUBJECT_PUBLICATION_RE = re.compile(
    rf"(?i)^\s*{_PAPER_SUBJECT_PATTERN}\s+"
    r"(?:(?:has|have|was|is|were|will|will\s+be|to\s+be)\s+)?(?:been\s+)?"
    rf"{_PUBLICATION_VERB}\s+(?P<prep>{_VENUE_PREPOSITION})\b\s*"
    r"(?P<target>.+?)\s*$"
)
_SUBJECT_IN_PRESS_RE = re.compile(
    rf"(?i)^\s*{_PAPER_SUBJECT_PATTERN}\s+(?:is\s+|was\s+)?in\s+press\s*$"
)
_NON_PAPER_TARGET_RE = re.compile(
    r"(?i)\b(?:"
    r"github|github\.com|gitlab|bitbucket|repository|repositories|repo|"
    r"pull\s+request|pull-request|merge\s+request|commit|commits|branch|"
    r"website|web\s+site|blog|blog\s+post|dataset|datasets|"
    r"data\s+set|codebase|code\s+base|source\s+code|package|library|readme|"
    r"wiki|twitter|mastodon|profile|account|channel|server|service|api|"
    r"toolkit|benchmark\s+suite|funding|grant|award|fellowship|scholarship|"
    r"job|position|offer|admission|press\s+release|newsletter|social\s+media|"
    r"email|mailing\s+list|reading\s+list|syllabus|curriculum|"
    r"github\s+issue"
    r")\b"
)
_PUBLICATION_ARTICLE_TYPES = (
    r"(?:paper|article|journal\s+article|proceedings\s+(?:paper|article)|"
    r"conference\s+(?:paper|article)|full\s+paper|short\s+paper|"
    r"regular\s+paper|research\s+paper|technical\s+paper|workshop\s+paper|"
    r"book\s+chapter|extended\s+abstract|special\s+issue)"
)
_PUBLICATION_AS_TARGET_RE = re.compile(
    rf"(?i)^(?:an?\s+|the\s+)?{_PUBLICATION_ARTICLE_TYPES}"
    r"(?:\s+(?:in|at|of|for)\s+(?P<tail>.+))?$"
)
_PROGRAM_COMMITTEE_RE = re.compile(
    r"(?i)^(?:the\s+)?program\s+committee(?:\s+(?:of|for)\s+(?P<tail>.+))?$"
)
_STRUCTURED_PUBLICATION_TYPE_RE = re.compile(
    r"(?i)^(?:the\s+|a\s+|an\s+)?"
    r"(?P<term>proceedings|proceeding|journal|transactions|letters|magazine|"
    r"review|special\s+issue)(?:\s+(?P<rest>.+))?$"
)
_STRUCTURED_VENUE_TYPE_RE = re.compile(
    r"(?i)^(?:the\s+|a\s+|an\s+)?"
    r"(?P<term>conf|conference|workshop|symposium|meeting|summit|forum)"
    r"(?:\s+(?P<rest>.+))?$"
)
_VENUE_PHRASE_RE = re.compile(
    r"(?i)^(?:the\s+)?"
    r"(?:(?:[0-9]{1,3}(?:st|nd|rd|th)|(?:19|20)[0-9]{2})\s+)?"
    r"(?:(?:international|annual|joint|ieee|acm)\s+)*"
    r"(?P<term>conference|workshop|symposium|meeting|summit|forum)"
    r"(?:\s+(?P<rest>.+))?$"
)
_IEEE_ACM_PUBLICATION_RE = re.compile(
    r"(?i)^(?:the\s+)?(?P<org>ieee|acm)(?:\s+(?P<rest>.+))?$"
)
_IEEE_ACM_TYPE_RE = re.compile(
    r"(?i)^(?P<type>transactions|journal|letters|proceedings|conference|"
    r"symposium|workshop|magazine|reviews?|communications|sig[a-z0-9]*)"
    r"(?:\s+(?P<rest>.+))?$"
)
_PUBLISHER_RE = re.compile(
    r"(?i)^(?:the\s+)?(?:"
    r"springer(?:\s+nature)?|elsevier|wiley|taylor\s*&\s*francis|"
    r"oxford\s+university\s+press|cambridge\s+university\s+press"
    r")$"
)
_NAMED_JOURNAL_RE = re.compile(
    r"(?i)^(?:the\s+)?(?:"
    r"nature|science|cell|lancet|bmj|jama|nejm|pnas|jmlr|tmlr"
    r")(?:\s+(?:19|20)[0-9]{2})?$"
)
_VENUE_SUFFIX_FULL_RE = re.compile(
    r"(?i)^[A-Za-z0-9][A-Za-z0-9&.-]*"
    r"(?:conf|conference|symposium|workshop|journal|proceedings|transactions|"
    r"letters|review|magazine)(?:\s+(?:19|20)[0-9]{2})?$"
)
_PUBLICATION_BY_KEYWORD_RE = re.compile(
    r"(?i)\b(?:journal|proceedings|transactions|letters|magazine|review|"
    r"publisher|publishers|publishing|press|ieee|acm|springer|elsevier|wiley|"
    r"taylor\s*&?\s*francis|nature|science|cell|arxiv|oxford\s+university\s+press|"
    r"cambridge\s+university\s+press|special\s+issue)\b"
)
_KNOWN_VENUE_NAMES = frozenset(
    {
        "mlsys",
        "cvpr",
        "iccv",
        "eccv",
        "wacv",
        "iclr",
        "icml",
        "neurips",
        "nips",
        "acl",
        "emnlp",
        "naacl",
        "coling",
        "conll",
        "tacl",
        "aaai",
        "ijcai",
        "uai",
        "aistats",
        "kdd",
        "wsdm",
        "sigir",
        "cikm",
        "recsys",
        "sigmod",
        "vldb",
        "icde",
        "pods",
        "osdi",
        "sosp",
        "nsdi",
        "eurosys",
        "asplos",
        "isca",
        "micro",
        "hpca",
        "fast",
        "atc",
        "apsys",
        "hotos",
        "pldi",
        "popl",
        "oopsla",
        "ecoop",
        "icfp",
        "cav",
        "icse",
        "fse",
        "ase",
        "issta",
        "ccs",
        "ndss",
        "chi",
        "uist",
        "cscw",
        "siggraph",
        "usenixsecurity",
        "rss",
        "corg",
        "icra",
        "iros",
        "ijrr",
        "jmlr",
        "tmlr",
        "pnas",
        "bmj",
        "jama",
        "nejm",
        "lancet",
        "nature",
        "science",
        "cell",
        "ieee",
        "acm",
    }
)
_KNOWN_VENUE_PATTERN = "|".join(
    re.escape(name) for name in sorted(_KNOWN_VENUE_NAMES, key=len, reverse=True)
)
_KNOWN_VENUE_RE = re.compile(
    rf"(?i)^(?:{_KNOWN_VENUE_PATTERN})(?:\s+(?:19|20)[0-9]{{2}})?$"
)
_YEAR_RE = re.compile(r"\b(?:19|20)\d{2}\b")
_BLOCKED_TARGET_FIRST_TOKENS = frozenset(
    {
        "our",
        "the",
        "a",
        "an",
        "this",
        "these",
        "that",
        "those",
        "my",
        "your",
        "their",
        "his",
        "her",
        "its",
        "we",
        "i",
        "internal",
        "some",
        "any",
    }
)
_MODIFIER_YEAR_RE = re.compile(r"(?i)^(?:[0-9]{1,3}(?:st|nd|rd|th)|(?:19|20)[0-9]{2})\s+")


def _normalize_target_text(cleaned: str) -> str:
    return " ".join(cleaned.split())


def _is_publication_name_tail(
    tail: str, *, allow_blocked: bool = False
) -> bool:
    """Accept a bounded publication-name title, never an arbitrary venue tail."""
    candidate = _normalize_target_text(tail).strip(".,:;!? ")
    if not candidate or _NON_PAPER_TARGET_RE.search(candidate):
        return False
    tokens = candidate.split()
    if not tokens or len(tokens) > 8:
        return False
    if not allow_blocked and tokens[0].lower() in _BLOCKED_TARGET_FIRST_TOKENS:
        return False
    connectors = frozenset({"of", "the", "on", "in", "for", "and", "&"})
    meaningful = 0
    for token in tokens:
        lowered = token.lower()
        if lowered in connectors:
            continue
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9&./+'()-]*", token) is None:
            return False
        if not re.match(r"\A[A-Z0-9]", token):
            return False
        meaningful += 1
    return meaningful > 0


def _structured_venue_target(match: re.Match[str], *, depth: int) -> bool:
    rest = match.groupdict().get("rest")
    if not rest:
        return True
    remainder = _MODIFIER_YEAR_RE.sub("", rest, count=1).strip()
    if not remainder:
        return True
    preposition = re.match(r"(?i)^(?:on|in|of|for)\s+(?P<tail>.+)$", remainder)
    if preposition is None:
        return False
    tail = preposition.group("tail").strip()
    if depth >= 3:
        return False
    return _is_venue_target_impl(tail, depth=depth + 1)


def _structured_publication_target(match: re.Match[str], *, depth: int) -> bool:
    rest = match.groupdict().get("rest")
    if not rest:
        return True
    remainder = _MODIFIER_YEAR_RE.sub("", rest, count=1).strip()
    if not remainder:
        return True
    preposition = re.match(r"(?i)^(?:on|in|of|for)\s+(?P<tail>.+)$", remainder)
    if preposition is not None:
        tail = preposition.group("tail").strip()
        if depth <= 3 and _is_publication_target_impl(tail, depth=depth + 1):
            return True
        return _is_publication_name_tail(tail)
    return _is_publication_name_tail(remainder)


def _ieee_acm_target(match: re.Match[str], *, depth: int) -> bool:
    rest = match.groupdict().get("rest")
    if not rest:
        return True
    type_match = _IEEE_ACM_TYPE_RE.match(rest.strip())
    if type_match is None:
        return False
    type_name = str(type_match.groupdict().get("type") or "").lower()
    venue_type = type_name in ("conference", "symposium", "workshop")
    type_rest = type_match.groupdict().get("rest")
    if not type_rest:
        return True
    remainder = _MODIFIER_YEAR_RE.sub("", type_rest, count=1).strip()
    if not remainder:
        return True
    preposition = re.match(r"(?i)^(?:on|in|of|for)\s+(?P<tail>.+)$", remainder)
    if venue_type:
        if preposition is None:
            return False
        tail = preposition.group("tail").strip()
        if depth >= 3:
            return False
        return _is_venue_target_impl(tail, depth=depth + 1)
    if preposition is not None:
        tail = preposition.group("tail").strip()
        if depth <= 3 and _is_publication_target_impl(tail, depth=depth + 1):
            return True
        return _is_publication_name_tail(tail)
    return False


def _is_venue_target_impl(cleaned: str, *, depth: int = 0) -> bool:
    target = _normalize_target_text(cleaned).strip(".,:;!? ")
    if not target or _NON_PAPER_TARGET_RE.search(target):
        return False
    if _KNOWN_VENUE_RE.match(target):
        return True
    if _VENUE_SUFFIX_FULL_RE.match(target):
        return True
    structured_venue = _STRUCTURED_VENUE_TYPE_RE.match(target)
    if structured_venue is not None:
        return _structured_venue_target(structured_venue, depth=depth)
    venue_phrase = _VENUE_PHRASE_RE.match(target)
    if venue_phrase is not None:
        return _structured_venue_target(venue_phrase, depth=depth)
    return False


def _is_venue_target(cleaned: str) -> bool:
    return _is_venue_target_impl(cleaned, depth=0)


def _is_publication_target_impl(cleaned: str, *, depth: int = 0) -> bool:
    target = _normalize_target_text(cleaned).strip(".,:;!? ")
    if not target or _NON_PAPER_TARGET_RE.search(target):
        return False
    if depth > 3:
        return False
    # Program committees are affirmative only as the accepting body of a
    # publication verb, never as the venue or published object itself.
    if _PROGRAM_COMMITTEE_RE.match(target) is not None:
        return False
    structured = _STRUCTURED_PUBLICATION_TYPE_RE.match(target)
    if structured is not None:
        return _structured_publication_target(structured, depth=depth)
    if _is_venue_target_impl(target, depth=depth):
        return True
    ieee = _IEEE_ACM_PUBLICATION_RE.match(target)
    if ieee is not None:
        return _ieee_acm_target(ieee, depth=depth)
    if _PUBLISHER_RE.match(target):
        return True
    if _NAMED_JOURNAL_RE.match(target):
        return True
    return False


def _is_publication_target(cleaned: str) -> bool:
    return _is_publication_target_impl(cleaned, depth=0)


def _is_publication_by_target(cleaned: str, *, allow_committee: bool = True) -> bool:
    target = _normalize_target_text(cleaned).strip(".,:;!? ")
    if not target or _NON_PAPER_TARGET_RE.search(target):
        return False
    committee = _PROGRAM_COMMITTEE_RE.match(target)
    if committee is not None:
        if not allow_committee:
            return False
        tail = committee.groupdict().get("tail")
        if tail is None:
            return True
        return _is_publication_target_impl(tail.strip(), depth=0)
    return _is_publication_target(target) and bool(
        _PUBLICATION_BY_KEYWORD_RE.search(target)
    )


def _is_publication_as_target(cleaned: str) -> bool:
    target = _normalize_target_text(cleaned).strip(".,:;!? ")
    if not target or _NON_PAPER_TARGET_RE.search(target):
        return False
    match = _PUBLICATION_AS_TARGET_RE.match(target)
    if match is None:
        return False
    tail = match.groupdict().get("tail")
    if tail is None:
        return True
    return _is_publication_target(tail.strip())


def _for_publication_target_is_affirmative(cleaned: str) -> bool:
    target = _normalize_target_text(cleaned).strip(".,:;!? ")
    if _NON_PAPER_TARGET_RE.search(target):
        return False
    publication = re.match(
        r"(?i)^publication(?:\s+(?:in|at|by|into|as)\s+(.+))?$", target
    )
    if publication is not None:
        remainder = publication.group(1)
        if remainder is None:
            return True
        return _is_publication_target(remainder.strip())
    inclusion = re.match(
        r"(?i)^inclusion\s+(?:in|into|at)\s+(.+?)$", target
    )
    if inclusion is not None:
        remainder = inclusion.group(1).strip()
        if _NON_PAPER_TARGET_RE.search(remainder):
            return False
        return _is_publication_target(remainder)
    if re.match(r"(?i)^(?:the\s+)?(?:proceedings|journal)\b", target):
        return _is_publication_target(target)
    return False


def _iter_sentences(text: str) -> Iterable[str]:
    start = 0
    for match in _BOUNDARY_RE.finditer(text):
        segment = text[start : match.end()]
        start = match.end()
        if segment.strip():
            yield segment
    if start < len(text):
        segment = text[start:]
        if segment.strip():
            yield segment


def _publication_target_is_affirmative(
    prep: str | None,
    target: str | None,
    *,
    allow_bare: bool = False,
    allow_committee_by: bool = False,
) -> bool:
    if target is None:
        return allow_bare
    cleaned = target.strip().strip(".,:;!? ")
    if not cleaned:
        return False
    if _NON_PAPER_TARGET_RE.search(cleaned):
        return False
    normalized_prep = (prep or "").lower()
    if normalized_prep == "for":
        return _for_publication_target_is_affirmative(cleaned)
    if normalized_prep == "as":
        return _is_publication_as_target(cleaned)
    if normalized_prep == "by":
        return _is_publication_by_target(
            cleaned, allow_committee=allow_committee_by
        )
    return _is_publication_target(cleaned)


def comment_contains_publication_statement(comments: str | None) -> bool:
    if not comments:
        return False
    text = str(comments)
    if len(text) > MAX_ARXIV_COMMENTS_LENGTH:
        return False
    # Layout line breaks inside a sentence are whitespace, not sentence boundaries.
    normalized_text = re.sub(r"\r\n|\r|\n", " ", text)
    for raw_clause in _iter_sentences(normalized_text):
        stripped = raw_clause.strip()
        if not stripped:
            continue
        # A question mark anywhere in a sentence keeps it interrogative.
        if "?" in raw_clause:
            continue
        clause = stripped.rstrip(".!?;").strip()
        if not clause:
            continue
        if _PENDING_OR_NEGATED_RE.search(clause):
            continue
        if _SUBJECT_IN_PRESS_RE.match(clause):
            return True
        for pattern, allow_bare, allow_committee_by in (
            (_STANDALONE_ACCEPT_RE, False, True),
            (_SUBJECT_ACCEPT_RE, True, True),
            (_STANDALONE_PUBLICATION_RE, True, False),
            (_SUBJECT_PUBLICATION_RE, False, False),
        ):
            match = pattern.match(clause)
            if match is not None:
                groups = match.groupdict()
                if _publication_target_is_affirmative(
                    groups.get("prep"),
                    groups.get("target"),
                    allow_bare=allow_bare,
                    allow_committee_by=allow_committee_by,
                ):
                    return True
    return False


def _env_positive_seconds(name: str, default_ms: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default_ms
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer number of seconds, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}")
    return value * 1000


@dataclass(frozen=True)
class FreshnessPolicy:
    """Configurable source freshness, retry, and negative-result lifetimes."""

    arxiv_metadata_freshness_ms: int = 30 * DAY_MS
    citation_freshness_ms: int = 30 * DAY_MS
    repository_freshness_ms: int = 7 * DAY_MS
    not_indexed_ttl_ms: int = DAY_MS
    transient_retry_ms: int = HOUR_MS
    auth_pause_ms: int = HOUR_MS
    rate_limit_pause_ms: int = MINUTE_MS

    @classmethod
    def from_env(cls) -> "FreshnessPolicy":
        return cls(
            arxiv_metadata_freshness_ms=_env_positive_seconds(
                "QUALITY_ARXIV_FRESHNESS_SECONDS", cls.arxiv_metadata_freshness_ms
            ),
            citation_freshness_ms=_env_positive_seconds(
                "QUALITY_CITATION_FRESHNESS_SECONDS", cls.citation_freshness_ms
            ),
            repository_freshness_ms=_env_positive_seconds(
                "QUALITY_REPOSITORY_FRESHNESS_SECONDS", cls.repository_freshness_ms
            ),
            not_indexed_ttl_ms=_env_positive_seconds(
                "QUALITY_NOT_INDEXED_TTL_SECONDS", cls.not_indexed_ttl_ms
            ),
            transient_retry_ms=_env_positive_seconds(
                "QUALITY_TRANSIENT_RETRY_SECONDS", cls.transient_retry_ms
            ),
            auth_pause_ms=_env_positive_seconds(
                "QUALITY_AUTH_PAUSE_SECONDS", cls.auth_pause_ms
            ),
            rate_limit_pause_ms=_env_positive_seconds(
                "QUALITY_RATE_LIMIT_PAUSE_SECONDS", cls.rate_limit_pause_ms
            ),
        )


DEFAULT_FRESHNESS_POLICY = FreshnessPolicy()


def freshness_deadline(observed_at: int | None, freshness_ms: int) -> int | None:
    if observed_at is None:
        return None
    return int(observed_at) + int(freshness_ms)


def is_fresh(observed_at: int | None, freshness_ms: int, now_ms: int) -> bool:
    if observed_at is None:
        return False
    return int(now_ms) < int(observed_at) + int(freshness_ms)


def comments_contain_publication_statement(comments: str | None) -> bool:
    return comment_contains_publication_statement(comments)


def has_recorded_publication_information(
    comments: str | None, journal_ref: str | None, doi: str | None
) -> bool:
    if isinstance(journal_ref, str) and journal_ref.strip():
        return True
    if isinstance(doi, str) and doi.strip():
        return True
    return comments_contain_publication_statement(comments)


def _obs_sort_key(obs: Any) -> tuple[int, int]:
    return (int(obs.fetch_token), int(obs.observation_id))


def _finalize_evaluation(
    result: dict[str, Any],
    *,
    now_ms: int,
    next_deadline: int | None = None,
) -> dict[str, Any]:
    """Attach stable snapshot/rule metadata shared by all typed evaluators."""
    result["rule_version"] = ELIGIBILITY_RULE_VERSION
    result["reason"] = result.get("unavailable_reason")
    if next_deadline is None:
        deadline = result.get("freshness_deadline")
        if (
            result.get("current") is True
            and deadline is not None
            and int(deadline) > int(now_ms)
        ):
            next_deadline = int(deadline)
    result["next_freshness_deadline"] = next_deadline
    return result


def _history_for_arxiv(obs: ArxivMetadataObservation, deadline: int | None) -> dict[str, Any]:
    return {
        "scope": "version",
        "observed_at": int(obs.observed_at),
        "freshness_deadline": deadline,
        "source": obs.source,
        "source_version": obs.source_version,
        "identity_provenance": obs.identity_provenance,
        "comments": obs.comments,
        "journal_ref": obs.journal_ref,
        "doi": obs.doi,
    }


def _arxiv_attempt_dict(attempt: ArxivMetadataAttempt | None) -> dict[str, Any] | None:
    if attempt is None:
        return None
    return {
        "scope": "version",
        "outcome": attempt.last_outcome,
        "attempted_at": int(attempt.last_attempt_at),
        "error_class": attempt.error_class,
        "next_retry_at": attempt.next_retry_at,
    }


def evaluate_recorded_publication(
    observations: Iterable[ArxivMetadataObservation],
    *,
    version: int,
    now_ms: int,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    latest_attempt: ArxivMetadataAttempt | None = None,
) -> dict[str, Any]:
    ordered = sorted(observations, key=_obs_sort_key, reverse=True)
    history = [
        _history_for_arxiv(
            obs, freshness_deadline(obs.observed_at, policy.arxiv_metadata_freshness_ms)
        )
        for obs in ordered
    ]
    base: dict[str, Any] = {
        "scope": "version",
        "version": int(version),
        "source": "arxiv",
        "provenance": "arxiv_recorded_author_supplied",
        "identity_provenance": None,
        "state": STATE_UNAVAILABLE,
        "current": False,
        "unavailable_reason": None,
        "observed_at": None,
        "freshness_deadline": None,
        "comments": None,
        "journal_ref": None,
        "doi": None,
        "latest_attempt": _arxiv_attempt_dict(latest_attempt),
        "history": history,
    }
    if int(version) <= 0:
        base["unavailable_reason"] = "no_arxiv_version"
        return _finalize_evaluation(base, now_ms=now_ms)
    if not ordered:
        if latest_attempt is not None and latest_attempt.last_outcome != "observed":
            base["unavailable_reason"] = latest_attempt.last_outcome
        else:
            base["unavailable_reason"] = "metadata_not_observed"
        return _finalize_evaluation(base, now_ms=now_ms)

    latest = ordered[0]
    deadline = freshness_deadline(latest.observed_at, policy.arxiv_metadata_freshness_ms)
    base["observed_at"] = int(latest.observed_at)
    base["freshness_deadline"] = deadline
    base["identity_provenance"] = latest.identity_provenance
    if latest.identity_provenance != "verified_exact":
        base["unavailable_reason"] = "unverified_version_provenance"
        return _finalize_evaluation(base, now_ms=now_ms)

    if not has_recorded_publication_information(
        latest.comments, latest.journal_ref, latest.doi
    ):
        base["comments"] = latest.comments
        base["unavailable_reason"] = "no_recorded_publication_info"
        return _finalize_evaluation(base, now_ms=now_ms)
    if not is_fresh(latest.observed_at, policy.arxiv_metadata_freshness_ms, now_ms):
        base["state"] = STATE_STALE
        base["unavailable_reason"] = "freshness_expired"
        return _finalize_evaluation(base, now_ms=now_ms)

    base["comments"] = latest.comments
    base["state"] = STATE_CURRENT
    base["current"] = True
    base["journal_ref"] = latest.journal_ref
    base["doi"] = latest.doi
    return _finalize_evaluation(base, now_ms=now_ms)


def _attempt_dict(attempt: CitationAttempt | RepositoryAttempt | None) -> dict[str, Any] | None:
    if attempt is None:
        return None
    out: dict[str, Any] = {
        "outcome": attempt.last_outcome,
        "attempted_at": int(attempt.last_attempt_at),
        "error_class": attempt.error_class,
        "next_retry_at": attempt.next_retry_at,
    }
    if isinstance(attempt, CitationAttempt):
        out["no_record_until"] = attempt.no_record_until
    return out


def _citation_reason_from_attempt(attempt: CitationAttempt | None) -> str:
    if attempt is None:
        return "never_checked"
    outcome = attempt.last_outcome
    if outcome in (
        "matched_without_count",
        "missing_returned_id",
        "conflicting_id",
        "not_indexed",
        PROVIDER_TIMEOUT,
        "network_error",
        "server_error",
        "malformed",
        "protocol_error",
    ):
        return outcome
    return "provider_unavailable"


def evaluate_citation(
    observations: Iterable[CitationObservation],
    *,
    latest_attempt: CitationAttempt | None,
    now_ms: int,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> dict[str, Any]:
    ordered = sorted(observations, key=_obs_sort_key, reverse=True)
    filtered = [obs for obs in ordered if obs.provider == provider]
    history = [
        {
            "scope": "paper",
            "count": int(obs.citation_count),
            "observed_at": int(obs.observed_at),
            "freshness_deadline": freshness_deadline(
                obs.observed_at, policy.citation_freshness_ms
            ),
            "source": obs.provider,
            "source_version": obs.source_version,
            "returned_arxiv_id": obs.returned_arxiv_id,
        }
        for obs in filtered
    ]
    result: dict[str, Any] = {
        "scope": "paper",
        "source": provider,
        "state": STATE_UNAVAILABLE,
        "current": False,
        "unavailable_reason": None,
        "count": None,
        "observed_at": None,
        "freshness_deadline": None,
        "latest_attempt": _attempt_dict(latest_attempt),
        "history": history,
    }
    if not filtered:
        result["unavailable_reason"] = _citation_reason_from_attempt(latest_attempt)
        return _finalize_evaluation(result, now_ms=now_ms)

    latest = filtered[0]
    deadline = freshness_deadline(latest.observed_at, policy.citation_freshness_ms)
    result["observed_at"] = int(latest.observed_at)
    result["freshness_deadline"] = deadline
    if not is_fresh(latest.observed_at, policy.citation_freshness_ms, now_ms):
        result["state"] = STATE_STALE
        result["unavailable_reason"] = "freshness_expired"
        return _finalize_evaluation(result, now_ms=now_ms)

    result["state"] = STATE_CURRENT
    result["current"] = True
    result["count"] = int(latest.citation_count)
    return _finalize_evaluation(result, now_ms=now_ms)


def repository_history_entry(
    obs: RepositoryObservation, deadline: int | None
) -> dict[str, Any]:
    return {
        "scope": "version",
        "observed_at": int(obs.observed_at),
        "freshness_deadline": deadline,
        "source": obs.source,
        "source_version": obs.source_version,
        "facts_scope": "repository",
        "fact_provenance": obs.fact_provenance,
        "archived": bool(obs.archived),
        "stars": obs.stars,
        "forks": obs.forks,
        "pushed_at": obs.pushed_at,
    }


def _definitive_dict(attempt: RepositoryAttempt | None) -> dict[str, Any] | None:
    if attempt is None:
        return None
    if attempt.definitive_outcome is None:
        if attempt.last_outcome != REPOSITORY_INACCESSIBLE:
            return None
        return {
            "outcome": REPOSITORY_INACCESSIBLE,
            "reason": attempt.error_class,
            "attempted_at": int(attempt.last_attempt_at),
            "fetch_token": int(attempt.last_fetch_token),
            "revision": int(attempt.last_revision),
        }
    return {
        "outcome": attempt.definitive_outcome,
        "reason": attempt.definitive_reason,
        "attempted_at": (
            int(attempt.definitive_attempted_at)
            if attempt.definitive_attempted_at is not None
            else None
        ),
        "fetch_token": attempt.definitive_fetch_token,
        "revision": attempt.definitive_revision,
    }


def evaluate_repository(
    declaration: RepositoryDeclaration | None,
    *,
    metadata_observed_at: int | None,
    observations: Iterable[RepositoryObservation],
    latest_attempt: RepositoryAttempt | None,
    now_ms: int,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    history_observations: Iterable[RepositoryObservation] | None = None,
) -> dict[str, Any]:
    ordered = sorted(observations, key=_obs_sort_key, reverse=True)
    history_ordered = (
        sorted(history_observations, key=_obs_sort_key, reverse=True)
        if history_observations is not None
        else ordered
    )
    history = [
        repository_history_entry(
            obs, freshness_deadline(obs.observed_at, policy.repository_freshness_ms)
        )
        for obs in history_ordered
    ]
    latest_obs = ordered[0] if ordered else None
    repo_key = declaration.repo_key if declaration is not None else None
    declaration_deadline = freshness_deadline(
        metadata_observed_at, policy.arxiv_metadata_freshness_ms
    )
    result: dict[str, Any] = {
        "scope": "version",
        "facts_scope": "repository",
        "source": "github",
        "repo_key": repo_key,
        "declared_url": declaration.declared_url if declaration is not None else None,
        "declared_at": int(declaration.declared_at) if declaration is not None else None,
        "declaration_state": "current" if declaration is not None else "removed",
        "declaration_provenance": (
            declaration.declaration_provenance if declaration is not None else None
        ),
        "version": int(declaration.version) if declaration is not None else None,
        "state": STATE_UNAVAILABLE,
        "current": False,
        "unavailable_reason": None,
        "accessible": None,
        "archived": None,
        "stars": None,
        "forks": None,
        "pushed_at": None,
        "observed_at": None,
        "freshness_deadline": None,
        "declaration_observed_at": metadata_observed_at,
        "declaration_freshness_deadline": declaration_deadline,
        "latest_attempt": _attempt_dict(latest_attempt),
        "definitive": _definitive_dict(latest_attempt),
        "history": history,
    }

    def finish(*, next_deadline: int | None = None) -> dict[str, Any]:
        if next_deadline is None and result.get("current") is True:
            candidates = [
                int(deadline)
                for deadline in (
                    result.get("freshness_deadline"),
                    result.get("declaration_freshness_deadline"),
                )
                if deadline is not None and int(deadline) > int(now_ms)
            ]
            next_deadline = min(candidates) if candidates else None
        return _finalize_evaluation(
            result, now_ms=now_ms, next_deadline=next_deadline
        )

    if declaration is None:
        result["unavailable_reason"] = "declaration_removed"
        return finish()
    if metadata_observed_at is None:
        result["unavailable_reason"] = "metadata_not_observed"
        return finish()

    blocked_token: int | None = None
    if latest_attempt is not None:
        if latest_attempt.definitive_outcome == REPOSITORY_INACCESSIBLE:
            blocked_token = latest_attempt.definitive_fetch_token
        elif latest_attempt.definitive_fetch_token is not None:
            blocked_token = latest_attempt.definitive_fetch_token
        elif latest_attempt.last_outcome == REPOSITORY_INACCESSIBLE:
            blocked_token = latest_attempt.last_fetch_token
    if blocked_token is not None and (
        latest_obs is None or blocked_token > latest_obs.fetch_token
    ):
        result["state"] = STATE_INACCESSIBLE
        result["unavailable_reason"] = "repository_inaccessible"
        result["accessible"] = False
        return finish()

    declaration_fresh = is_fresh(
        metadata_observed_at, policy.arxiv_metadata_freshness_ms, now_ms
    )
    if latest_obs is not None:
        deadline = freshness_deadline(
            latest_obs.observed_at, policy.repository_freshness_ms
        )
        result["observed_at"] = int(latest_obs.observed_at)
        result["freshness_deadline"] = deadline
        if latest_obs.fact_provenance != "verified_exact":
            result["state"] = STATE_UNAVAILABLE
            result["unavailable_reason"] = "unverified_repository_facts"
            return finish()
        observation_fresh = is_fresh(
            latest_obs.observed_at, policy.repository_freshness_ms, now_ms
        )
        if not observation_fresh or not declaration_fresh:
            result["state"] = STATE_STALE
            if (
                deadline is not None
                and declaration_deadline is not None
                and int(declaration_deadline) < int(deadline)
            ):
                result["unavailable_reason"] = "declaration_freshness_expired"
            elif deadline is not None and not observation_fresh:
                result["unavailable_reason"] = "freshness_expired"
            else:
                result["unavailable_reason"] = "declaration_freshness_expired"
            return finish()
        result["state"] = STATE_CURRENT
        result["current"] = True
        result["accessible"] = True
        result["archived"] = bool(latest_obs.archived)
        result["stars"] = latest_obs.stars
        result["forks"] = latest_obs.forks
        result["pushed_at"] = latest_obs.pushed_at
        return finish()

    if not declaration_fresh:
        result["unavailable_reason"] = "declaration_freshness_expired"
        return finish()
    if latest_attempt is None:
        result["unavailable_reason"] = "never_checked"
    elif latest_attempt.last_outcome in (
        REPOSITORY_ACCESSIBLE,
        REPOSITORY_ARCHIVED,
    ):
        result["unavailable_reason"] = "observation_missing"
    else:
        result["unavailable_reason"] = latest_attempt.last_outcome
    next_deadline = (
        int(declaration_deadline)
        if declaration_deadline is not None
        and int(declaration_deadline) > int(now_ms)
        else None
    )
    return finish(next_deadline=next_deadline)

def provider_pause_outcome(
    outcome: str, *, retry_after_ms: int | None, policy: FreshnessPolicy
) -> tuple[str, int | None, int]:
    """Return (health, paused_until_delta_ms, retry_delay_ms) for a provider outcome."""
    if outcome == PROVIDER_AUTH_FAILURE:
        delay = retry_after_ms if retry_after_ms is not None else policy.auth_pause_ms
        return "paused", delay, delay
    if outcome == PROVIDER_RATE_LIMITED:
        delay = retry_after_ms if retry_after_ms is not None else policy.rate_limit_pause_ms
        return "paused", delay, delay
    delay = retry_after_ms if retry_after_ms is not None else policy.transient_retry_ms
    return "degraded", None, delay
