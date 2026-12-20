"""Typed source observations, attempts, declarations, and state constants."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

ARXIV_SOURCE = "arxiv"
SEMANTIC_SCHOLAR_SOURCE = "semantic_scholar"
GITHUB_SOURCE = "github"
SQLITE_MAX_INT = (1 << 63) - 1

# Documented external-boundary limits. Inputs outside these limits are rejected or
# classified as unknown/provider-protocol-failure without partial storage.
MAX_ARXIV_ID_LENGTH = 128
MAX_ARXIV_VERSION_DIGITS = 9
MAX_OPERATIONAL_RETRY_AFTER_MS = 900_000
MAX_ARXIV_TITLE_LENGTH = 2048
MAX_ARXIV_SUMMARY_LENGTH = 20000
MAX_ARXIV_COMMENTS_LENGTH = 4096
MAX_ARXIV_JOURNAL_REF_LENGTH = 2048
MAX_ARXIV_DOI_LENGTH = 512
MAX_PROVIDER_TIMESTAMP_LENGTH = 64
MAX_GITHUB_DECLARATION_URL_LENGTH = 2048
MAX_GITHUB_REDIRECT_URL_LENGTH = 2048
MAX_DECLARATION_TEXT_LENGTH = 32768
MAX_DECLARED_REPOSITORIES = 32
MAX_PROVIDER_RESPONSE_BYTES = 262144
MAX_ARXIV_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_PROVIDER_JSON_DEPTH = 64
MAX_PROVIDER_JSON_STRING_LENGTH = 16384
MAX_PROVIDER_JSON_COLLECTION_SIZE = 1024
MAX_PROVIDER_JSON_NODES = 8192
MAX_PROVIDER_JSON_ABS_NUMBER = 10**20
# Publication manifest JSON limits shared with the immutable manifest layer.
MAX_MANIFEST_JSON_BYTES = 1048576
MAX_MANIFEST_JSON_DEPTH = 16
MAX_MANIFEST_JSON_STRING_LENGTH = 2048
MAX_MANIFEST_JSON_COLLECTION_SIZE = 10000
MAX_MANIFEST_DIGEST_LENGTH = 128

KNOWN_PROVIDERS = frozenset({ARXIV_SOURCE, SEMANTIC_SCHOLAR_SOURCE, GITHUB_SOURCE})

CLAIM_RECORDED_PUBLICATION = "recorded_publication"
CLAIM_CITATION_COUNT = "citation_count"
CLAIM_DECLARED_REPOSITORY = "declared_repository"
CLAIM_REPOSITORY_FACTS = "repository_facts"
PUBLISHABLE_CLAIMS = frozenset(
    {
        CLAIM_RECORDED_PUBLICATION,
        CLAIM_CITATION_COUNT,
        CLAIM_DECLARED_REPOSITORY,
        CLAIM_REPOSITORY_FACTS,
    }
)

SCOPE_VERSION = "version"
SCOPE_PAPER = "paper"

STATE_CURRENT = "current"
STATE_STALE = "stale"
STATE_UNAVAILABLE = "unavailable"
STATE_INACCESSIBLE = "inaccessible"

# Citation classification outcomes
CITATION_ACCEPTED = "accepted_count"
CITATION_MATCHED_WITHOUT_COUNT = "matched_without_count"
CITATION_MISSING_RETURNED_ID = "missing_returned_id"
CITATION_CONFLICTING_ID = "conflicting_id"
CITATION_NOT_INDEXED = "not_indexed"

# Shared request/provider outcomes
PROVIDER_AUTH_FAILURE = "authorization_failure"
PROVIDER_RATE_LIMITED = "rate_limited"
PROVIDER_TIMEOUT = "timeout"
PROVIDER_NETWORK_ERROR = "network_error"
PROVIDER_SERVER_ERROR = "server_error"
PROVIDER_MALFORMED = "malformed"
PROVIDER_PROTOCOL_ERROR = "protocol_error"

# Repository classification outcomes
REPOSITORY_ACCESSIBLE = "accessible"
REPOSITORY_ARCHIVED = "archived"
REPOSITORY_INACCESSIBLE = "inaccessible"
REPOSITORY_IDENTITY_MISMATCH = "identity_mismatch"
REPOSITORY_REDIRECT_ALLOWED = "redirect_allowed"
REPOSITORY_REDIRECT_REJECTED = "redirect_rejected"

CITATION_ATTEMPT_OUTCOMES = frozenset(
    {
        "matched_count",
        CITATION_MATCHED_WITHOUT_COUNT,
        CITATION_MISSING_RETURNED_ID,
        CITATION_CONFLICTING_ID,
        CITATION_NOT_INDEXED,
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
        PROVIDER_MALFORMED,
        PROVIDER_PROTOCOL_ERROR,
    }
)

ARXIV_ATTEMPT_OUTCOMES = frozenset(
    {
        "observed",
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
        PROVIDER_RATE_LIMITED,
        REPOSITORY_REDIRECT_REJECTED,
        PROVIDER_MALFORMED,
        PROVIDER_PROTOCOL_ERROR,
    }
)

REPOSITORY_ATTEMPT_OUTCOMES = frozenset(
    {
        REPOSITORY_ACCESSIBLE,
        REPOSITORY_ARCHIVED,
        REPOSITORY_INACCESSIBLE,
        REPOSITORY_IDENTITY_MISMATCH,
        REPOSITORY_REDIRECT_REJECTED,
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
        PROVIDER_MALFORMED,
        PROVIDER_PROTOCOL_ERROR,
    }
)

TRANSIENT_PROVIDER_OUTCOMES = frozenset(
    {
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
        PROVIDER_MALFORMED,
        PROVIDER_PROTOCOL_ERROR,
    }
)


@dataclass(frozen=True)
class ArxivMetadataObservation:
    observation_id: int
    arxiv_id: str
    version: int
    comments: str | None
    journal_ref: str | None
    doi: str | None
    observed_at: int
    source: str
    source_version: str
    fetch_token: int
    revision: int
    identity_provenance: str = "verified_exact"


@dataclass(frozen=True)
class ArxivMetadataAttempt:
    arxiv_id: str
    version: int
    last_outcome: str
    last_attempt_at: int
    next_retry_at: int | None
    error_class: str | None
    last_fetch_token: int
    last_revision: int


@dataclass(frozen=True)
class CitationObservation:
    observation_id: int
    arxiv_id: str
    provider: str
    returned_arxiv_id: str
    citation_count: int
    observed_at: int
    source_version: str
    fetch_token: int
    revision: int


@dataclass(frozen=True)
class CitationAttempt:
    arxiv_id: str
    provider: str
    last_outcome: str
    last_attempt_at: int
    next_retry_at: int | None
    no_record_until: int | None
    error_class: str | None
    last_fetch_token: int
    last_revision: int


@dataclass(frozen=True)
class RepositoryDeclaration:
    declaration_id: int
    observation_id: int
    arxiv_id: str
    version: int
    repo_key: str
    declared_url: str
    declared_at: int
    declaration_provenance: str = "verified_exact"


@dataclass(frozen=True)
class RepositoryAssociation:
    association_id: int
    arxiv_id: str
    version: int
    repo_key: str
    declared_url: str
    started_at: int
    started_observation_id: int
    started_revision: int
    ended_at: int | None
    ended_observation_id: int | None
    ended_revision: int | None
    declaration_provenance: str = "verified_exact"


@dataclass(frozen=True)
class RepositoryObservation:
    observation_id: int
    repo_key: str
    canonical_url: str
    archived: bool
    stars: int | None
    forks: int | None
    pushed_at: str | None
    observed_at: int
    source: str
    source_version: str
    fetch_token: int
    revision: int
    fact_provenance: str = "verified_exact"


@dataclass(frozen=True)
class RepositoryAttempt:
    repo_key: str
    last_outcome: str
    last_attempt_at: int
    next_retry_at: int | None
    error_class: str | None
    last_fetch_token: int
    last_revision: int
    definitive_outcome: str | None = None
    definitive_reason: str | None = None
    definitive_attempted_at: int | None = None
    definitive_fetch_token: int | None = None
    definitive_revision: int | None = None


@dataclass(frozen=True)
class ProviderState:
    provider: str
    health: str
    paused_until: int | None
    retry_at: int | None
    last_attempt_at: int | None
    last_success_at: int | None
    last_outcome: str | None
    last_error_class: str | None
    last_failure_token: int | None
    failure_token_cutoff: int | None
    revision: int
    updated_at: int


@dataclass(frozen=True)
class CommitResult:
    accepted: bool
    outcome: str
    observation_id: int | None = None
    revision: int | None = None
    publication_token: int | None = None
    duplicate: bool = False
    stale: bool = False
    subject_missing: bool = False
    details: dict[str, Any] | None = None
