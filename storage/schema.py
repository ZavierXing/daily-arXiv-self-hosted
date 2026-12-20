"""Target SQLite schema definitions and canonical arXiv/content helpers."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

TARGET_SCHEMA_VERSION = "6"

LEGACY_REC: dict[str, str] = {
    "接收": "accept",
    "小修": "minor",
    "大修": "major",
    "拒稿": "reject",
}

_VERSION_SUFFIX_RE = re.compile(r"\A(?P<base>.+?)v(?P<ver>[1-9][0-9]{0,8})\Z")
_BASE_ARXIV_ID_RE = re.compile(
    r"\A(?:[0-9]{4}\.[0-9]{4,5}|[a-z-]+(?:\.[A-Z]{2})?/[0-9]{7})\Z"
)
_MANAGED_EN_RE = re.compile(r"\A(?P<date>\d{4}-\d{2}-\d{2})_AI_enhanced_English\.jsonl\Z")


@dataclass(frozen=True)
class TableSpec:
    name: str
    create_sql: str
    indexes_sql: tuple[str, ...] = ()
    triggers_sql: tuple[str, ...] = ()


TARGET_TABLES: tuple[TableSpec, ...] = (
    TableSpec(
        name="schema_meta",
        create_sql="""
CREATE TABLE schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
)""".strip(),
    ),
    TableSpec(
        name="papers",
        create_sql="""
CREATE TABLE papers (
    arxiv_id                     TEXT PRIMARY KEY,
    paper_date                   TEXT NOT NULL,
    arxiv_published_at           INTEGER NOT NULL,
    arxiv_updated_at             INTEGER NOT NULL,
    first_seen_at                INTEGER NOT NULL,
    latest_version_first_seen_at INTEGER NOT NULL,
    latest_version               INTEGER NOT NULL,
    categories_json              TEXT NOT NULL,
    primary_category             TEXT NOT NULL,
    abs_url                      TEXT NOT NULL,
    pdf_url                      TEXT,
    created_at                   INTEGER NOT NULL,
    updated_at                   INTEGER NOT NULL
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_papers_date ON papers(paper_date)",
        ),
    ),
    TableSpec(
        name="paper_versions",
        create_sql="""
CREATE TABLE paper_versions (
    arxiv_id           TEXT NOT NULL,
    version            INTEGER NOT NULL,
    title              TEXT NOT NULL,
    summary            TEXT NOT NULL,
    authors_json       TEXT NOT NULL,
    content_hash       TEXT NOT NULL,
    content_source     TEXT NOT NULL DEFAULT 'arxiv_api' CHECK (content_source IN ('legacy_inferred','arxiv_api')),
    arxiv_published_at INTEGER NOT NULL,
    arxiv_updated_at   INTEGER NOT NULL,
    first_seen_at      INTEGER NOT NULL,
    PRIMARY KEY (arxiv_id, version),
    FOREIGN KEY (arxiv_id) REFERENCES papers(arxiv_id) ON DELETE CASCADE
)""".strip(),
    ),
    TableSpec(
        name="analysis_jobs",
        create_sql="""
CREATE TABLE analysis_jobs (
    job_id              INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id            TEXT NOT NULL,
    version             INTEGER NOT NULL,
    analysis_profile    TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN (
                            'PENDING','PROCESSING','SUCCEEDED',
                            'RETRY_WAIT','DEFERRED_QUOTA','FAILED','SUPERSEDED')),
    attempt_count       INTEGER NOT NULL DEFAULT 0,
    max_attempts        INTEGER NOT NULL DEFAULT 3,
    run_id              TEXT,
    last_attempt_run_id TEXT,
    worker_id           TEXT,
    lease_until         INTEGER,
    lease_token         INTEGER NOT NULL DEFAULT 0,
    next_retry_at       INTEGER,
    last_error          TEXT,
    error_class         TEXT,
    created_at          INTEGER NOT NULL,
    started_at          INTEGER,
    completed_at        INTEGER,
    UNIQUE (arxiv_id, version, analysis_profile)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_jobs_claim ON analysis_jobs(status, next_retry_at, created_at, job_id)",
            "CREATE INDEX idx_jobs_lease ON analysis_jobs(status, lease_until)",
            "CREATE INDEX idx_jobs_arxiv ON analysis_jobs(arxiv_id, version)",
        ),
    ),
    TableSpec(
        name="analysis_results",
        create_sql="""
CREATE TABLE analysis_results (
    arxiv_id         TEXT NOT NULL,
    version          INTEGER NOT NULL,
    analysis_profile TEXT NOT NULL,
    input_hash       TEXT NOT NULL,
    prompt_version   TEXT NOT NULL,
    decision         TEXT NOT NULL CHECK (decision IN ('INCLUDE','EXCLUDE','UNCERTAIN')),
    relevance        INTEGER,
    payload_json     TEXT NOT NULL,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (arxiv_id, version, analysis_profile),
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_results_profile ON analysis_results(analysis_profile, arxiv_id, version)",
        ),
    ),
    TableSpec(
        name="quality_state",
        create_sql="""
CREATE TABLE quality_state (
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    revision          INTEGER NOT NULL DEFAULT 0,
    publication_token INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL
)""".strip(),
    ),
    TableSpec(
        name="quality_provider_state",
        create_sql="""
CREATE TABLE quality_provider_state (
    provider           TEXT PRIMARY KEY,
    health             TEXT NOT NULL CHECK (health IN ('ok','degraded','paused')),
    paused_until       INTEGER,
    retry_at           INTEGER,
    last_attempt_at    INTEGER,
    last_success_at    INTEGER,
    last_outcome       TEXT,
    last_error_class   TEXT,
    last_failure_token INTEGER,
    revision           INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    failure_token_cutoff INTEGER
)""".strip(),
    ),
    TableSpec(
        name="quality_provider_attempts",
        create_sql="""
CREATE TABLE quality_provider_attempts (
    provider     TEXT NOT NULL,
    fetch_token  INTEGER NOT NULL,
    outcome      TEXT NOT NULL,
    error_class  TEXT,
    received_at  INTEGER NOT NULL,
    pause_until  INTEGER,
    retry_at     INTEGER,
    revision     INTEGER NOT NULL,
    PRIMARY KEY (provider, fetch_token)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_provider_attempt_retry ON quality_provider_attempts(provider, retry_at)",
        ),
    ),
    TableSpec(
        name="quality_arxiv_metadata_attempts",
        create_sql="""
CREATE TABLE quality_arxiv_metadata_attempts (
    arxiv_id         TEXT NOT NULL,
    version          INTEGER NOT NULL,
    last_outcome     TEXT NOT NULL CHECK (last_outcome IN (
                         'observed','timeout','network_error','server_error',
                         'rate_limited','redirect_rejected','malformed','protocol_error')),
    last_attempt_at  INTEGER NOT NULL,
    next_retry_at    INTEGER,
    error_class      TEXT,
    last_fetch_token INTEGER NOT NULL,
    last_revision    INTEGER NOT NULL,
    PRIMARY KEY (arxiv_id, version),
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
    ),
    TableSpec(
        name="quality_arxiv_metadata_observations",
        create_sql="""
CREATE TABLE quality_arxiv_metadata_observations (
    observation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id       TEXT NOT NULL,
    version        INTEGER NOT NULL,
    comments       TEXT,
    journal_ref    TEXT,
    doi            TEXT,
    observed_at    INTEGER NOT NULL,
    source         TEXT NOT NULL DEFAULT 'arxiv',
    source_version TEXT NOT NULL,
    fetch_token    INTEGER NOT NULL,
    revision       INTEGER NOT NULL,
    identity_provenance TEXT NOT NULL DEFAULT 'legacy_unverified',
    UNIQUE (arxiv_id, version, fetch_token),
    UNIQUE (observation_id, arxiv_id, version),
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_arxiv_obs_latest ON quality_arxiv_metadata_observations(arxiv_id, version, fetch_token DESC, observation_id DESC)",
        ),
    ),
    TableSpec(
        name="quality_repository_declarations",
        create_sql="""
CREATE TABLE quality_repository_declarations (
    declaration_id INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id INTEGER NOT NULL,
    arxiv_id       TEXT NOT NULL,
    version        INTEGER NOT NULL,
    repo_key       TEXT NOT NULL,
    declared_url   TEXT NOT NULL,
    declared_at    INTEGER NOT NULL,
    declaration_provenance TEXT NOT NULL DEFAULT 'legacy_unverified',
    UNIQUE (observation_id, repo_key),
    FOREIGN KEY (observation_id, arxiv_id, version)
        REFERENCES quality_arxiv_metadata_observations(observation_id, arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_repo_decl_version ON quality_repository_declarations(arxiv_id, version, observation_id)",
            "CREATE INDEX idx_q_repo_decl_key ON quality_repository_declarations(repo_key)",
        ),
    ),
    TableSpec(
        name="quality_repository_associations",
        create_sql="""
CREATE TABLE quality_repository_associations (
    association_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id                TEXT NOT NULL,
    version                 INTEGER NOT NULL,
    repo_key                TEXT NOT NULL,
    declared_url            TEXT NOT NULL,
    started_at              INTEGER NOT NULL,
    started_observation_id  INTEGER NOT NULL,
    started_revision        INTEGER NOT NULL,
    ended_at                INTEGER,
    ended_observation_id    INTEGER,
    ended_revision          INTEGER,
    declaration_provenance  TEXT NOT NULL DEFAULT 'legacy_unverified',
    FOREIGN KEY (started_observation_id, arxiv_id, version)
        REFERENCES quality_arxiv_metadata_observations(observation_id, arxiv_id, version) ON DELETE CASCADE,
    FOREIGN KEY (ended_observation_id, arxiv_id, version)
        REFERENCES quality_arxiv_metadata_observations(observation_id, arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_repo_assoc_version ON quality_repository_associations(arxiv_id, version, association_id)",
            "CREATE UNIQUE INDEX idx_q_repo_assoc_active ON quality_repository_associations(arxiv_id, version, repo_key) WHERE ended_at IS NULL",
        ),
    ),
    TableSpec(
        name="quality_repository_observations",
        create_sql="""
CREATE TABLE quality_repository_observations (
    observation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_key       TEXT NOT NULL,
    canonical_url  TEXT NOT NULL,
    archived       INTEGER NOT NULL CHECK (archived IN (0,1)),
    stars          INTEGER,
    forks          INTEGER,
    pushed_at      TEXT,
    observed_at    INTEGER NOT NULL,
    source         TEXT NOT NULL DEFAULT 'github',
    source_version TEXT NOT NULL,
    fetch_token    INTEGER NOT NULL,
    revision       INTEGER NOT NULL,
    fact_provenance TEXT NOT NULL DEFAULT 'legacy_unverified',
    UNIQUE (repo_key, fetch_token),
    CHECK (stars IS NULL OR stars >= 0),
    CHECK (forks IS NULL OR forks >= 0)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_repo_obs_latest ON quality_repository_observations(repo_key, fetch_token DESC, observation_id DESC)",
            "CREATE INDEX idx_q_repo_obs_observed_at ON quality_repository_observations(observed_at)",
        ),
    ),
    TableSpec(
        name="quality_repository_attempts",
        create_sql="""
CREATE TABLE quality_repository_attempts (
    repo_key                 TEXT PRIMARY KEY,
    last_outcome             TEXT NOT NULL CHECK (last_outcome IN (
                                 'accessible','archived','inaccessible','identity_mismatch',
                                 'redirect_rejected','timeout','network_error','server_error',
                                 'malformed','protocol_error')),
    last_attempt_at          INTEGER NOT NULL,
    next_retry_at            INTEGER,
    error_class              TEXT,
    definitive_outcome       TEXT CHECK (definitive_outcome IS NULL OR definitive_outcome IN ('inaccessible')),
    definitive_reason        TEXT,
    definitive_attempted_at  INTEGER,
    definitive_fetch_token   INTEGER,
    definitive_revision      INTEGER,
    last_fetch_token         INTEGER NOT NULL,
    last_revision            INTEGER NOT NULL
)""".strip(),
    ),
    TableSpec(
        name="quality_repository_attempt_events",
        create_sql="""
CREATE TABLE quality_repository_attempt_events (
    event_id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_key                  TEXT NOT NULL,
    outcome                   TEXT NOT NULL,
    error_class               TEXT,
    attempted_at              INTEGER NOT NULL,
    next_retry_at             INTEGER,
    definitive_outcome        TEXT,
    definitive_reason         TEXT,
    definitive_attempted_at   INTEGER,
    definitive_fetch_token    INTEGER,
    definitive_revision       INTEGER,
    fetch_token               INTEGER NOT NULL,
    revision                  INTEGER NOT NULL,
    UNIQUE (repo_key, fetch_token)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_repo_attempt_events_key_rev ON quality_repository_attempt_events(repo_key, revision, event_id)",
        ),
    ),
    TableSpec(
        name="quality_repository_association_observations",
        create_sql="""
CREATE TABLE quality_repository_association_observations (
    association_id INTEGER NOT NULL,
    observation_id INTEGER NOT NULL,
    linked_at      INTEGER NOT NULL,
    PRIMARY KEY (association_id, observation_id),
    FOREIGN KEY (association_id)
        REFERENCES quality_repository_associations(association_id) ON DELETE CASCADE,
    FOREIGN KEY (observation_id)
        REFERENCES quality_repository_observations(observation_id) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_repo_assoc_obs_obs ON quality_repository_association_observations(observation_id)",
        ),
    ),
    TableSpec(
        name="quality_repository_association_events",
        create_sql="""
CREATE TABLE quality_repository_association_events (
    association_id INTEGER NOT NULL,
    event_id       INTEGER NOT NULL,
    linked_at      INTEGER NOT NULL,
    PRIMARY KEY (association_id, event_id),
    FOREIGN KEY (association_id)
        REFERENCES quality_repository_associations(association_id) ON DELETE CASCADE,
    FOREIGN KEY (event_id)
        REFERENCES quality_repository_attempt_events(event_id) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_repo_assoc_events_event ON quality_repository_association_events(event_id)",
        ),
    ),
    TableSpec(
        name="quality_citation_observations",
        create_sql="""
CREATE TABLE quality_citation_observations (
    observation_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id          TEXT NOT NULL,
    provider          TEXT NOT NULL,
    returned_arxiv_id TEXT NOT NULL,
    citation_count    INTEGER NOT NULL CHECK (citation_count >= 0),
    observed_at       INTEGER NOT NULL,
    source_version    TEXT NOT NULL,
    fetch_token       INTEGER NOT NULL,
    revision          INTEGER NOT NULL,
    UNIQUE (arxiv_id, provider, fetch_token),
    FOREIGN KEY (arxiv_id) REFERENCES papers(arxiv_id) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_citation_obs_latest ON quality_citation_observations(arxiv_id, provider, fetch_token DESC, observation_id DESC)",
        ),
    ),
    TableSpec(
        name="quality_citation_attempts",
        create_sql="""
CREATE TABLE quality_citation_attempts (
    arxiv_id         TEXT NOT NULL,
    provider         TEXT NOT NULL,
    last_outcome     TEXT NOT NULL CHECK (last_outcome IN (
                         'matched_count','matched_without_count','missing_returned_id',
                         'conflicting_id','not_indexed','timeout','network_error',
                         'server_error','malformed','protocol_error')),
    last_attempt_at  INTEGER NOT NULL,
    next_retry_at    INTEGER,
    no_record_until  INTEGER,
    error_class      TEXT,
    last_fetch_token INTEGER NOT NULL,
    last_revision    INTEGER NOT NULL,
    PRIMARY KEY (arxiv_id, provider),
    FOREIGN KEY (arxiv_id) REFERENCES papers(arxiv_id) ON DELETE CASCADE
)""".strip(),
    ),
    TableSpec(
        name="quality_identity_observations",
        create_sql="""
CREATE TABLE quality_identity_observations (
    observation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id       TEXT NOT NULL,
    version        INTEGER NOT NULL CHECK (version >= 1),
    provider       TEXT NOT NULL CHECK (provider IN ('openalex','semantic_scholar')),
    fetch_token    INTEGER NOT NULL CHECK (fetch_token > 0),
    observed_at    INTEGER NOT NULL,
    source         TEXT NOT NULL CHECK (length(trim(source)) > 0),
    source_version TEXT NOT NULL CHECK (length(trim(source_version)) > 0),
    identity_provenance TEXT NOT NULL CHECK (identity_provenance IN ('legacy_unverified','verified_exact')),
    normalized_payload_json TEXT NOT NULL CHECK (length(normalized_payload_json) > 0),
    UNIQUE (arxiv_id, version, provider, fetch_token),
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_identity_obs_latest ON quality_identity_observations(arxiv_id, version, provider, observed_at DESC, observation_id DESC)",
            "CREATE INDEX idx_q_identity_obs_token ON quality_identity_observations(provider, fetch_token)",
        ),
        triggers_sql=(
            "CREATE TRIGGER trg_q_identity_obs_immutable BEFORE UPDATE ON quality_identity_observations BEGIN SELECT RAISE(ABORT, 'quality_identity_observations rows are immutable'); END",
        ),
    ),
    TableSpec(
        name="quality_identity_resolutions",
        create_sql="""
CREATE TABLE quality_identity_resolutions (
    resolution_id INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id       TEXT NOT NULL,
    version        INTEGER NOT NULL CHECK (version >= 1),
    identity_rule_version TEXT NOT NULL CHECK (length(trim(identity_rule_version)) > 0),
    eligibility_rule_version TEXT NOT NULL CHECK (length(trim(eligibility_rule_version)) > 0),
    registry_snapshot_id TEXT NOT NULL CHECK (length(trim(registry_snapshot_id)) > 0),
    evidence_fingerprint TEXT NOT NULL CHECK (length(trim(evidence_fingerprint)) > 0),
    resolution_fingerprint TEXT NOT NULL CHECK (length(trim(resolution_fingerprint)) > 0),
    metadata_observation_fingerprint TEXT NOT NULL CHECK (length(trim(metadata_observation_fingerprint)) > 0),
    identity_status TEXT NOT NULL CHECK (identity_status IN (
        'identity_verified','identity_unverified','identity_conflict')),
    identity_provenance TEXT NOT NULL CHECK (identity_provenance IN ('legacy_unverified','verified_exact')),
    pre_analysis_eligible INTEGER NOT NULL CHECK (pre_analysis_eligible IN (0,1)),
    eligibility_reasons_json TEXT NOT NULL CHECK (length(trim(eligibility_reasons_json)) > 0),
    conflicts_json TEXT NOT NULL CHECK (length(trim(conflicts_json)) > 0),
    resolution_json TEXT NOT NULL CHECK (length(trim(resolution_json)) > 0),
    observed_at    INTEGER NOT NULL,
    evidence_cutoff_ms INTEGER,
    CHECK (json_valid(eligibility_reasons_json) = 1),
    CHECK (json_valid(conflicts_json) = 1),
    CHECK (json_valid(resolution_json) = 1),
    CHECK (json_type(eligibility_reasons_json) IS 'array'),
    CHECK (json_type(conflicts_json) IS 'array'),
    CHECK (json_type(resolution_json) IS 'object'),
    CHECK (
        json_type(resolution_json, '$.arxiv_id') IS 'text'
        AND json_extract(resolution_json, '$.arxiv_id') IS arxiv_id
    ),
    CHECK (
        json_type(resolution_json, '$.version') IS 'integer'
        AND json_extract(resolution_json, '$.version') IS version
    ),
    CHECK (
        json_type(resolution_json, '$.resolution_fingerprint') IS 'text'
        AND json_extract(resolution_json, '$.resolution_fingerprint') IS resolution_fingerprint
    ),
    CHECK (
        json_type(resolution_json, '$.registry_snapshot_id') IS 'text'
        AND json_extract(resolution_json, '$.registry_snapshot_id') IS registry_snapshot_id
    ),
    CHECK (
        json_type(resolution_json, '$.identity_status') IS 'text'
        AND json_extract(resolution_json, '$.identity_status') IS identity_status
    ),
    CHECK (
        json_type(resolution_json, '$.identity_provenance') IS 'text'
        AND json_extract(resolution_json, '$.identity_provenance') IS identity_provenance
    ),
    CHECK (
        json_type(resolution_json, '$.evidence_cutoff_ms') IS NOT NULL
        AND (
            (
                json_type(resolution_json, '$.evidence_cutoff_ms') IS 'null'
                AND evidence_cutoff_ms IS NULL
            )
            OR (
                json_type(resolution_json, '$.evidence_cutoff_ms') IS 'integer'
                AND evidence_cutoff_ms IS NOT NULL
                AND json_extract(resolution_json, '$.evidence_cutoff_ms') IS evidence_cutoff_ms
            )
        )
    ),
    CHECK (
        json_type(resolution_json, '$.conflicts') IS 'array'
        AND json_type(conflicts_json) IS 'array'
        AND json_extract(resolution_json, '$.conflicts') IS json(conflicts_json)
    ),
    CHECK (
        pre_analysis_eligible = 0
        OR (
            identity_status = 'identity_verified'
            AND identity_provenance = 'verified_exact'
            AND json_array_length(eligibility_reasons_json) = 0
            AND json_array_length(conflicts_json) = 0
            AND json_type(resolution_json, '$.endorsements') IS 'array'
            AND json_array_length(json_extract(resolution_json, '$.endorsements')) > 0
            AND json_type(resolution_json, '$.conflicts') IS 'array'
            AND json_array_length(json_extract(resolution_json, '$.conflicts')) = 0
        )
    ),
    CHECK (
        pre_analysis_eligible = 1
        OR identity_status != 'identity_verified'
        OR identity_provenance != 'verified_exact'
        OR json_array_length(eligibility_reasons_json) > 0
        OR json_array_length(conflicts_json) > 0
        OR json_type(resolution_json, '$.endorsements') IS NOT 'array'
        OR json_array_length(json_extract(resolution_json, '$.endorsements')) = 0
        OR json_type(resolution_json, '$.conflicts') IS NOT 'array'
        OR json_array_length(json_extract(resolution_json, '$.conflicts')) > 0
    ),
    UNIQUE (arxiv_id, version, identity_rule_version, eligibility_rule_version, registry_snapshot_id, evidence_fingerprint),
    UNIQUE (
        resolution_id, arxiv_id, version, resolution_fingerprint,
        metadata_observation_fingerprint, registry_snapshot_id,
        identity_rule_version, eligibility_rule_version,
        pre_analysis_eligible
    ),
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_identity_res_paper ON quality_identity_resolutions(arxiv_id, version, observed_at DESC, resolution_id DESC)",
            "CREATE INDEX idx_q_identity_res_eligible ON quality_identity_resolutions(arxiv_id, version, pre_analysis_eligible, identity_status)",
        ),
        triggers_sql=(
            """
CREATE TRIGGER trg_q_identity_res_invariants
BEFORE INSERT ON quality_identity_resolutions
BEGIN
    SELECT CASE
        WHEN json_valid(NEW.resolution_json) != 1
          OR json_type(NEW.resolution_json) != 'object'
          OR json_valid(NEW.eligibility_reasons_json) != 1
          OR json_type(NEW.eligibility_reasons_json) != 'array'
          OR json_valid(NEW.conflicts_json) != 1
          OR json_type(NEW.conflicts_json) != 'array'
          OR json_type(NEW.resolution_json, '$.endorsements') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.conflicts') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.matched_authors') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.matched_organizations') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.matched_labs') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.matched_projects') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.relied_on_author_ids') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.relied_on_organization_ids') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.relied_on_lab_ids') IS NOT 'array'
          OR json_type(NEW.resolution_json, '$.relied_on_project_ids') IS NOT 'array'
        THEN RAISE(ABORT, 'quality_identity_resolutions invariant violation')
    END;
    SELECT RAISE(ABORT, 'quality_identity_resolutions invalid shape')
    WHERE EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.endorsements') AS e
        WHERE e.type IS NOT 'text'
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_authors') AS a
        WHERE a.type IS NOT 'object'
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_organizations') AS o
        WHERE o.type IS NOT 'object'
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_labs') AS l
        WHERE l.type IS NOT 'object'
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_projects') AS p
        WHERE p.type IS NOT 'object'
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.relied_on_author_ids') AS r
        WHERE r.type IS NOT 'text' OR length(trim(r.value)) = 0
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.relied_on_organization_ids') AS r
        WHERE r.type IS NOT 'text' OR length(trim(r.value)) = 0
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.relied_on_lab_ids') AS r
        WHERE r.type IS NOT 'text' OR length(trim(r.value)) = 0
    ) OR EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.relied_on_project_ids') AS r
        WHERE r.type IS NOT 'text' OR length(trim(r.value)) = 0
    );
    SELECT RAISE(ABORT, 'quality_identity_resolutions invalid shape')
    WHERE EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_authors') AS a
        WHERE json_type(a.value, '$.project_ids') IS NOT 'array'
    );
    SELECT RAISE(ABORT, 'quality_identity_resolutions invalid shape')
    WHERE EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_authors') AS a,
                      json_each(a.value, '$.project_ids') AS pid
        WHERE pid.type IS NOT 'text' OR length(trim(pid.value)) = 0
    );
    SELECT RAISE(ABORT, 'quality_identity_resolutions invalid endorsement')
    WHERE EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.endorsements') AS e
        WHERE e.type IS NOT 'text'
           OR e.value NOT IN (
               'verified_tier_a_author',
               'verified_organization',
               'verified_university',
               'verified_lab',
               'verified_project_core_contributor'
           )
    );
    SELECT RAISE(ABORT, 'quality_identity_resolutions unqualified endorsement')
    WHERE EXISTS (
        SELECT 1 FROM json_each(NEW.resolution_json, '$.endorsements') AS e
        WHERE (
            e.value = 'verified_tier_a_author'
            AND NOT EXISTS (
                SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_authors') AS a
                WHERE a.type IS 'object'
                  AND json_type(a.value, '$.tier') IS 'text'
                  AND json_extract(a.value, '$.tier') IS 'A'
                  AND json_type(a.value, '$.qualifying') IS 'true'
                  AND json_type(a.value, '$.author_id') IS 'text'
                  AND length(trim(json_extract(a.value, '$.author_id'))) > 0
                  AND json_extract(a.value, '$.author_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_author_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
            )
        ) OR (
            e.value = 'verified_organization'
            AND NOT EXISTS (
                SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_organizations') AS o
                WHERE o.type IS 'object'
                  AND json_type(o.value, '$.openalex_id') IS 'text'
                  AND length(trim(json_extract(o.value, '$.openalex_id'))) > 0
                  AND json_type(o.value, '$.organization_type') IS 'text'
                  AND length(trim(json_extract(o.value, '$.organization_type'))) > 0
                  AND json_extract(o.value, '$.organization_type') IS NOT 'university'
                  AND json_extract(o.value, '$.openalex_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_organization_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
            )
        ) OR (
            e.value = 'verified_university'
            AND NOT EXISTS (
                SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_organizations') AS o
                WHERE o.type IS 'object'
                  AND json_type(o.value, '$.openalex_id') IS 'text'
                  AND length(trim(json_extract(o.value, '$.openalex_id'))) > 0
                  AND json_type(o.value, '$.organization_type') IS 'text'
                  AND json_extract(o.value, '$.organization_type') IS 'university'
                  AND json_extract(o.value, '$.openalex_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_organization_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
            )
        ) OR (
            e.value = 'verified_lab'
            AND NOT EXISTS (
                SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_labs') AS l
                WHERE l.type IS 'object'
                  AND json_type(l.value, '$.lab_id') IS 'text'
                  AND length(trim(json_extract(l.value, '$.lab_id'))) > 0
                  AND json_type(l.value, '$.organization_id') IS 'text'
                  AND length(trim(json_extract(l.value, '$.organization_id'))) > 0
                  AND json_extract(l.value, '$.lab_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_lab_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
                  AND json_extract(l.value, '$.organization_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_organization_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
            )
        ) OR (
            e.value = 'verified_project_core_contributor'
            AND NOT EXISTS (
                SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_projects') AS p
                WHERE p.type IS 'object'
                  AND json_type(p.value, '$.verified') IS 'true'
                  AND json_type(p.value, '$.basis') IS 'text'
                  AND json_extract(p.value, '$.basis') IS 'core_contributor'
                  AND json_type(p.value, '$.project_id') IS 'text'
                  AND length(trim(json_extract(p.value, '$.project_id'))) > 0
                  AND json_extract(p.value, '$.project_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_project_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
                  AND json_type(p.value, '$.author_id') IS 'text'
                  AND length(trim(json_extract(p.value, '$.author_id'))) > 0
                  AND json_extract(p.value, '$.author_id') IN (
                      SELECT value FROM json_each(NEW.resolution_json, '$.relied_on_author_ids')
                      WHERE type = 'text' AND length(trim(value)) > 0
                  )
                  AND EXISTS (
                      SELECT 1 FROM json_each(NEW.resolution_json, '$.matched_authors') AS a
                      WHERE a.type IS 'object'
                        AND json_type(a.value, '$.author_id') IS 'text'
                        AND json_extract(a.value, '$.author_id') IS json_extract(p.value, '$.author_id')
                        AND json_type(a.value, '$.qualifying') IS 'true'
                        AND json_type(a.value, '$.project_ids') IS 'array'
                        AND EXISTS (
                            SELECT 1 FROM json_each(a.value, '$.project_ids') AS pid
                            WHERE pid.type IS 'text'
                              AND length(trim(pid.value)) > 0
                              AND pid.value IS json_extract(p.value, '$.project_id')
                        )
                  )
            )
        )
    );
END
""".strip(),
            "CREATE TRIGGER trg_q_identity_res_immutable BEFORE UPDATE ON quality_identity_resolutions BEGIN SELECT RAISE(ABORT, 'quality_identity_resolutions rows are immutable'); END",
        ),
    ),
    TableSpec(
        name="quality_identity_provider_state",
        create_sql="""
CREATE TABLE quality_identity_provider_state (
    provider             TEXT PRIMARY KEY CHECK (provider IN ('openalex','semantic_scholar')),
    health               TEXT NOT NULL CHECK (health IN ('ok','degraded','paused')),
    paused_until         INTEGER,
    retry_at             INTEGER,
    last_attempt_at      INTEGER,
    last_success_at      INTEGER,
    last_outcome         TEXT,
    last_error_class     TEXT,
    last_failure_token   INTEGER,
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    revision             INTEGER NOT NULL CHECK (revision >= 0),
    updated_at           INTEGER NOT NULL,
    failure_token_cutoff INTEGER
)""".strip(),
    ),
    TableSpec(
        name="quality_identity_provider_attempts",
        create_sql="""
CREATE TABLE quality_identity_provider_attempts (
    provider     TEXT NOT NULL CHECK (provider IN ('openalex','semantic_scholar')),
    fetch_token  INTEGER NOT NULL CHECK (fetch_token > 0),
    outcome      TEXT NOT NULL CHECK (length(trim(outcome)) > 0),
    error_class  TEXT,
    received_at  INTEGER NOT NULL,
    pause_until  INTEGER,
    retry_at     INTEGER,
    revision     INTEGER NOT NULL CHECK (revision >= 0),
    PRIMARY KEY (provider, fetch_token),
    FOREIGN KEY (provider)
        REFERENCES quality_identity_provider_state(provider) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_identity_provider_attempts_retry ON quality_identity_provider_attempts(provider, retry_at)",
        ),
    ),
    TableSpec(
        name="quality_identity_candidate_attempts",
        create_sql="""
CREATE TABLE quality_identity_candidate_attempts (
    provider       TEXT NOT NULL CHECK (provider IN ('openalex','semantic_scholar')),
    arxiv_id       TEXT NOT NULL CHECK (length(trim(arxiv_id)) > 0),
    version        INTEGER NOT NULL CHECK (version >= 1),
    metadata_observation_fingerprint TEXT NOT NULL CHECK (length(trim(metadata_observation_fingerprint)) > 0),
    attempts       INTEGER NOT NULL CHECK (attempts >= 0),
    last_fetch_token INTEGER CHECK (last_fetch_token IS NULL OR last_fetch_token > 0),
    last_outcome   TEXT,
    last_error_class TEXT,
    last_attempt_at INTEGER,
    retry_at       INTEGER,
    terminal       INTEGER NOT NULL CHECK (terminal IN (0,1)),
    updated_at     INTEGER NOT NULL,
    PRIMARY KEY (provider, arxiv_id, version, metadata_observation_fingerprint),
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
    ),
    TableSpec(
        name="quality_authorization_batches",
        create_sql="""
CREATE TABLE quality_authorization_batches (
    batch_id TEXT PRIMARY KEY CHECK (length(trim(batch_id)) > 0),
    report_id TEXT NOT NULL CHECK (length(trim(report_id)) > 0),
    registry_snapshot_id TEXT NOT NULL CHECK (length(trim(registry_snapshot_id)) > 0),
    identity_rule_version TEXT NOT NULL CHECK (length(trim(identity_rule_version)) > 0),
    eligibility_rule_version TEXT NOT NULL CHECK (length(trim(eligibility_rule_version)) > 0),
    state TEXT NOT NULL CHECK (state IN ('active','revoked')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    revoked_at INTEGER,
    CHECK (state = 'revoked' OR revoked_at IS NULL),
    UNIQUE (batch_id, report_id, registry_snapshot_id, identity_rule_version, eligibility_rule_version)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_auth_batches_report ON quality_authorization_batches(report_id, state)",
        ),
    ),
    TableSpec(
        name="quality_authorization_members",
        create_sql="""
CREATE TABLE quality_authorization_members (
    batch_id TEXT NOT NULL,
    arxiv_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    analysis_profile TEXT NOT NULL CHECK (length(trim(analysis_profile)) > 0),
    report_id TEXT NOT NULL CHECK (length(trim(report_id)) > 0),
    resolution_id INTEGER NOT NULL,
    resolution_fingerprint TEXT NOT NULL CHECK (length(trim(resolution_fingerprint)) > 0),
    metadata_observation_fingerprint TEXT NOT NULL CHECK (length(trim(metadata_observation_fingerprint)) > 0),
    registry_snapshot_id TEXT NOT NULL CHECK (length(trim(registry_snapshot_id)) > 0),
    identity_rule_version TEXT NOT NULL CHECK (length(trim(identity_rule_version)) > 0),
    eligibility_rule_version TEXT NOT NULL CHECK (length(trim(eligibility_rule_version)) > 0),
    pre_analysis_eligible INTEGER NOT NULL DEFAULT 1 CHECK (pre_analysis_eligible = 1),
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active','revoked')),
    expires_at_ms INTEGER CHECK (expires_at_ms IS NULL OR expires_at_ms >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    revoked_at INTEGER,
    PRIMARY KEY (batch_id, arxiv_id, version, analysis_profile),
    CHECK (state = 'revoked' OR revoked_at IS NULL),
    FOREIGN KEY (batch_id, report_id, registry_snapshot_id, identity_rule_version, eligibility_rule_version)
        REFERENCES quality_authorization_batches(
            batch_id, report_id, registry_snapshot_id, identity_rule_version, eligibility_rule_version
        ) ON DELETE CASCADE,
    FOREIGN KEY (
        resolution_id, arxiv_id, version, resolution_fingerprint,
        metadata_observation_fingerprint, registry_snapshot_id,
        identity_rule_version, eligibility_rule_version, pre_analysis_eligible
    ) REFERENCES quality_identity_resolutions(
        resolution_id, arxiv_id, version, resolution_fingerprint,
        metadata_observation_fingerprint, registry_snapshot_id,
        identity_rule_version, eligibility_rule_version, pre_analysis_eligible
    ) ON DELETE CASCADE,
    FOREIGN KEY (arxiv_id, version)
        REFERENCES paper_versions(arxiv_id, version) ON DELETE CASCADE
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_q_auth_members_paper ON quality_authorization_members(arxiv_id, version, analysis_profile, state)",
            "CREATE INDEX idx_q_auth_members_resolution ON quality_authorization_members(resolution_id)",
            "CREATE INDEX idx_q_auth_members_batch_state ON quality_authorization_members(batch_id, state, expires_at_ms)",
        ),
    ),
    TableSpec(
        name="producer_state",
        create_sql="""
CREATE TABLE producer_state (
    category                  TEXT PRIMARY KEY,
    last_successful_watermark INTEGER,
    last_run_at               INTEGER,
    last_success_at           INTEGER
)""".strip(),
    ),
    TableSpec(
        name="producer_runs",
        create_sql="""
CREATE TABLE producer_runs (
    run_id      TEXT PRIMARY KEY,
    started_at  INTEGER NOT NULL,
    finished_at INTEGER,
    status      TEXT NOT NULL CHECK (status IN ('running','committed','failed')),
    error       TEXT
)""".strip(),
    ),
    TableSpec(
        name="consumer_state",
        create_sql="""
CREATE TABLE consumer_state (
    id                    INTEGER PRIMARY KEY CHECK (id = 1),
    last_run_started_at   INTEGER,
    last_run_finished_at  INTEGER,
    last_run_id           TEXT,
    run_max_job_id        INTEGER,
    next_run_at           INTEGER,
    rate_limit_until      INTEGER,
    quota_scope           TEXT,
    quota_exhausted_at    INTEGER,
    quota_resume_at       INTEGER,
    external_schedule_seq INTEGER NOT NULL DEFAULT 0,
    schedule_source       TEXT,
    updated_at            INTEGER
)""".strip(),
    ),
    TableSpec(
        name="staging_papers",
        create_sql="""
CREATE TABLE staging_papers (
    run_id             TEXT NOT NULL,
    category           TEXT NOT NULL,
    arxiv_id           TEXT NOT NULL,
    version            INTEGER NOT NULL,
    title              TEXT NOT NULL,
    summary            TEXT NOT NULL,
    authors_json       TEXT NOT NULL,
    content_hash       TEXT NOT NULL,
    arxiv_published_at INTEGER NOT NULL,
    arxiv_updated_at   INTEGER NOT NULL,
    primary_category   TEXT NOT NULL,
    categories_json    TEXT NOT NULL,
    source_fetched_at  INTEGER NOT NULL,
    primary_fetched_at INTEGER,
    PRIMARY KEY (run_id, category, arxiv_id, version)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_staging_run ON staging_papers(run_id)",
            "CREATE INDEX idx_staging_arxiv_fetched ON staging_papers(arxiv_id, source_fetched_at)",
        ),
    ),
    TableSpec(
        name="review_inflight",
        create_sql="""
CREATE TABLE review_inflight (
    user       TEXT NOT NULL,
    arxiv_id   TEXT NOT NULL,
    mode       TEXT NOT NULL,
    lang       TEXT NOT NULL,
    request_id TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (user, arxiv_id, mode, lang),
    UNIQUE (request_id)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_review_inflight_exp ON review_inflight(expires_at)",
        ),
    ),
    TableSpec(
        name="llm_attempts",
        create_sql="""
CREATE TABLE llm_attempts (
    attempt_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id         TEXT NOT NULL,
    source           TEXT NOT NULL,
    job_id           INTEGER,
    arxiv_id         TEXT NOT NULL,
    version          INTEGER NOT NULL,
    analysis_profile TEXT NOT NULL,
    run_id           TEXT,
    worker_id        TEXT,
    lease_token      INTEGER,
    started_at       INTEGER NOT NULL,
    finished_at      INTEGER,
    outcome          TEXT,
    error_class      TEXT,
    retry_at         INTEGER,
    outcome_at       INTEGER,
    consumed_at      INTEGER,
    response_path    TEXT
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_llm_attempts_unconsumed ON llm_attempts(consumed_at, outcome, batch_id)",
            "CREATE INDEX idx_llm_attempts_job ON llm_attempts(job_id, lease_token, worker_id)",
            "CREATE INDEX idx_llm_attempts_batch ON llm_attempts(batch_id)",
        ),
    ),
    TableSpec(
        name="publisher_dirty_dates",
        create_sql="""
CREATE TABLE publisher_dirty_dates (
    paper_date TEXT PRIMARY KEY,
    updated_at INTEGER NOT NULL
)""".strip(),
    ),
    TableSpec(
        name="response_gc_queue",
        create_sql="""
CREATE TABLE response_gc_queue (
    response_path TEXT PRIMARY KEY,
    enqueued_at   INTEGER NOT NULL
)""".strip(),
    ),
    TableSpec(
        name="retention_runs",
        create_sql="""
CREATE TABLE retention_runs (
    run_id         TEXT PRIMARY KEY,
    started_at     INTEGER NOT NULL,
    finished_at    INTEGER,
    cutoff_date    TEXT NOT NULL,
    deleted_papers INTEGER DEFAULT 0,
    rebuilt_files  INTEGER DEFAULT 0,
    status         TEXT NOT NULL,
    error          TEXT
)""".strip(),
    ),
    TableSpec(
        name="marks",
        create_sql="""
CREATE TABLE marks (
    user            TEXT NOT NULL,
    id              TEXT NOT NULL,
    title           TEXT,
    url             TEXT,
    date            TEXT,
    categories      TEXT,
    relevance_score INTEGER,
    topic           TEXT,
    marked_at       INTEGER NOT NULL,
    PRIMARY KEY (user, id)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_marks_user_time ON marks(user, marked_at DESC)",
            "CREATE INDEX idx_marks_id ON marks(id)",
        ),
    ),
    TableSpec(
        name="mark_metadata",
        create_sql="""
CREATE TABLE mark_metadata (
    user      TEXT NOT NULL,
    id        TEXT NOT NULL,
    meta_json TEXT NOT NULL CHECK (json_valid(meta_json) = 1),
    PRIMARY KEY (user, id)
)""".strip(),
    ),
    TableSpec(
        name="reviews",
        create_sql="""
CREATE TABLE reviews (
    user       TEXT NOT NULL,
    id         TEXT NOT NULL,
    mode       TEXT NOT NULL,
    lang       TEXT NOT NULL DEFAULT 'zh-CN',
    venue      TEXT,
    model      TEXT,
    title      TEXT,
    sections   TEXT NOT NULL,
    rating     INTEGER,
    recommend  TEXT,
    confidence INTEGER,
    elapsed    REAL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (user, id, mode, lang)
)""".strip(),
        indexes_sql=(
            "CREATE INDEX idx_reviews_user_id ON reviews(user, id)",
            "CREATE INDEX idx_reviews_id ON reviews(id)",
        ),
    ),
)

TARGET_TABLE_MAP: dict[str, TableSpec] = {spec.name: spec for spec in TARGET_TABLES}


def parse_arxiv_id_version(raw_id: str) -> tuple[str, int, bool]:
    """Return (base_id, version, has_explicit_version) from a raw arXiv identifier."""
    s = str(raw_id or "").strip()
    m = _VERSION_SUFFIX_RE.match(s)
    if m:
        return m.group("base"), int(m.group("ver")), True
    return s, 0, False


def normalize_arxiv_id(raw_id: str) -> str:
    """Strip optional vN version suffix and return canonical base arXiv ID."""
    base, _, _ = parse_arxiv_id_version(raw_id)
    return base


def is_valid_arxiv_id(raw_id: str) -> bool:
    base = normalize_arxiv_id(raw_id)
    return bool(_BASE_ARXIV_ID_RE.match(base))


def is_valid_date_str(date_str: str) -> bool:
    """Return True iff date_str is a valid ASCII YYYY-MM-DD calendar date."""
    if not re.match(r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}\Z", date_str):
        return False
    try:
        datetime.strptime(date_str, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _reject_json_constant(token: str) -> None:
    raise ValueError(f"Non-standard JSON constant {token!r} is forbidden")


def parse_json_strict(raw: str):
    """Parse JSON strictly, rejecting NaN, Infinity, and -Infinity constants."""
    return json.loads(raw, parse_constant=_reject_json_constant)


def dumps_json_strict(obj) -> str:
    """Serialize JSON strictly with UTF-8 output and allow_nan=False."""
    return json.dumps(obj, ensure_ascii=False, allow_nan=False)


def parse_managed_english_filename(filename: str) -> str | None:
    """Return YYYY-MM-DD if filename is a calendar-valid managed English JSONL name."""
    if "/" in filename or "\\" in filename:
        return None
    m = _MANAGED_EN_RE.match(filename)
    if not m:
        return None
    d = m.group("date")
    return d if is_valid_date_str(d) else None


def compute_content_hash(title: str, summary: str, authors: Iterable[str]) -> str:
    """Compute canonical SHA-256 content hash over paper content fields only."""
    payload = json.dumps(
        {
            "title": str(title or ""),
            "summary": str(summary or ""),
            "authors": [str(a) for a in authors],
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
