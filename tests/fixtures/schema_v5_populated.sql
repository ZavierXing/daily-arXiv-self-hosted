-- Frozen canonical populated schema v5 fixture.
-- Generated before TARGET_SCHEMA_VERSION changed from 5 to 6.

CREATE TABLE schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);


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
);

CREATE INDEX idx_papers_date ON papers(paper_date);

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
);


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
);

CREATE INDEX idx_jobs_claim ON analysis_jobs(status, next_retry_at, created_at, job_id);
CREATE INDEX idx_jobs_lease ON analysis_jobs(status, lease_until);
CREATE INDEX idx_jobs_arxiv ON analysis_jobs(arxiv_id, version);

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
);

CREATE INDEX idx_results_profile ON analysis_results(analysis_profile, arxiv_id, version);

CREATE TABLE quality_state (
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    revision          INTEGER NOT NULL DEFAULT 0,
    publication_token INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL
);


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
);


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
);

CREATE INDEX idx_q_provider_attempt_retry ON quality_provider_attempts(provider, retry_at);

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
);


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
);

CREATE INDEX idx_q_arxiv_obs_latest ON quality_arxiv_metadata_observations(arxiv_id, version, fetch_token DESC, observation_id DESC);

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
);

CREATE INDEX idx_q_repo_decl_version ON quality_repository_declarations(arxiv_id, version, observation_id);
CREATE INDEX idx_q_repo_decl_key ON quality_repository_declarations(repo_key);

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
);

CREATE INDEX idx_q_repo_assoc_version ON quality_repository_associations(arxiv_id, version, association_id);
CREATE UNIQUE INDEX idx_q_repo_assoc_active ON quality_repository_associations(arxiv_id, version, repo_key) WHERE ended_at IS NULL;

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
);

CREATE INDEX idx_q_repo_obs_latest ON quality_repository_observations(repo_key, fetch_token DESC, observation_id DESC);
CREATE INDEX idx_q_repo_obs_observed_at ON quality_repository_observations(observed_at);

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
);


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
);

CREATE INDEX idx_q_repo_attempt_events_key_rev ON quality_repository_attempt_events(repo_key, revision, event_id);

CREATE TABLE quality_repository_association_observations (
    association_id INTEGER NOT NULL,
    observation_id INTEGER NOT NULL,
    linked_at      INTEGER NOT NULL,
    PRIMARY KEY (association_id, observation_id),
    FOREIGN KEY (association_id)
        REFERENCES quality_repository_associations(association_id) ON DELETE CASCADE,
    FOREIGN KEY (observation_id)
        REFERENCES quality_repository_observations(observation_id) ON DELETE CASCADE
);

CREATE INDEX idx_q_repo_assoc_obs_obs ON quality_repository_association_observations(observation_id);

CREATE TABLE quality_repository_association_events (
    association_id INTEGER NOT NULL,
    event_id       INTEGER NOT NULL,
    linked_at      INTEGER NOT NULL,
    PRIMARY KEY (association_id, event_id),
    FOREIGN KEY (association_id)
        REFERENCES quality_repository_associations(association_id) ON DELETE CASCADE,
    FOREIGN KEY (event_id)
        REFERENCES quality_repository_attempt_events(event_id) ON DELETE CASCADE
);

CREATE INDEX idx_q_repo_assoc_events_event ON quality_repository_association_events(event_id);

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
);

CREATE INDEX idx_q_citation_obs_latest ON quality_citation_observations(arxiv_id, provider, fetch_token DESC, observation_id DESC);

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
);


CREATE TABLE producer_state (
    category                  TEXT PRIMARY KEY,
    last_successful_watermark INTEGER,
    last_run_at               INTEGER,
    last_success_at           INTEGER
);


CREATE TABLE producer_runs (
    run_id      TEXT PRIMARY KEY,
    started_at  INTEGER NOT NULL,
    finished_at INTEGER,
    status      TEXT NOT NULL CHECK (status IN ('running','committed','failed')),
    error       TEXT
);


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
);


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
);

CREATE INDEX idx_staging_run ON staging_papers(run_id);
CREATE INDEX idx_staging_arxiv_fetched ON staging_papers(arxiv_id, source_fetched_at);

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
);

CREATE INDEX idx_review_inflight_exp ON review_inflight(expires_at);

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
);

CREATE INDEX idx_llm_attempts_unconsumed ON llm_attempts(consumed_at, outcome, batch_id);
CREATE INDEX idx_llm_attempts_job ON llm_attempts(job_id, lease_token, worker_id);
CREATE INDEX idx_llm_attempts_batch ON llm_attempts(batch_id);

CREATE TABLE publisher_dirty_dates (
    paper_date TEXT PRIMARY KEY,
    updated_at INTEGER NOT NULL
);


CREATE TABLE response_gc_queue (
    response_path TEXT PRIMARY KEY,
    enqueued_at   INTEGER NOT NULL
);


CREATE TABLE retention_runs (
    run_id         TEXT PRIMARY KEY,
    started_at     INTEGER NOT NULL,
    finished_at    INTEGER,
    cutoff_date    TEXT NOT NULL,
    deleted_papers INTEGER DEFAULT 0,
    rebuilt_files  INTEGER DEFAULT 0,
    status         TEXT NOT NULL,
    error          TEXT
);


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
);

CREATE INDEX idx_marks_user_time ON marks(user, marked_at DESC);
CREATE INDEX idx_marks_id ON marks(id);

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
);

CREATE INDEX idx_reviews_user_id ON reviews(user, id);
CREATE INDEX idx_reviews_id ON reviews(id);

INSERT INTO schema_meta(key, value) VALUES ('target_schema_version', '5');

INSERT INTO papers (
  arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
  first_seen_at, latest_version_first_seen_at, latest_version,
  categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
) VALUES (
  '2605.12345', '2026-12-10', 1000, 2000, 1000, 1000, 1,
  '["cs.LG"]', 'cs.LG', 'https://arxiv.org/abs/2605.12345', NULL, 1000, 2000
);

INSERT INTO paper_versions (
  arxiv_id, version, title, summary, authors_json, content_hash,
  content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
) VALUES (
  '2605.12345', 1, 'Efficient Kernels', 'A systems paper.', '["Tri Dao"]',
  'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
  'arxiv_api', 1000, 2000, 1000
);

INSERT INTO analysis_jobs (
  job_id, arxiv_id, version, analysis_profile, status, attempt_count,
  max_attempts, run_id, last_attempt_run_id, worker_id, lease_until,
  lease_token, next_retry_at, last_error, error_class, created_at,
  started_at, completed_at
) VALUES (
  7, '2605.12345', 1, 'current', 'PENDING', 0, 3, NULL, NULL, NULL, NULL,
  0, NULL, NULL, NULL, 1000, NULL, NULL
);

INSERT INTO analysis_results (
  arxiv_id, version, analysis_profile, input_hash, prompt_version,
  decision, relevance, payload_json, created_at, updated_at
) VALUES (
  '2605.12345', 1, 'current', 'input-hash', 'v1', 'INCLUDE', 8, '{}', 1000, 2000
);

INSERT INTO quality_state (id, revision, publication_token, updated_at)
VALUES (1, 7, 3, 2000);

INSERT INTO quality_provider_state (
  provider, health, paused_until, retry_at, last_attempt_at, last_success_at,
  last_outcome, last_error_class, last_failure_token, revision, updated_at,
  failure_token_cutoff
) VALUES (
  'openalex', 'paused', 3000, 3000, 2000, 1000, 'rate_limited',
  'rate_limited', 5, 7, 2000, 5
);

INSERT INTO quality_provider_attempts (
  provider, fetch_token, outcome, error_class, received_at, pause_until,
  retry_at, revision
) VALUES ('openalex', 5, 'rate_limited', 'rate_limited', 2000, 3000, 3000, 7);

INSERT INTO quality_arxiv_metadata_observations (
  observation_id, arxiv_id, version, comments, journal_ref, doi, observed_at,
  source, source_version, fetch_token, revision, identity_provenance
) VALUES (
  1, '2605.12345', 1, 'Accepted at ICML 2026', 'ICML 2026',
  '10.1000/journal.1', 1500, 'arxiv', 'arxiv_metadata_v1', 1, 1,
  'verified_exact'
);

INSERT INTO quality_arxiv_metadata_attempts (
  arxiv_id, version, last_outcome, last_attempt_at, next_retry_at,
  error_class, last_fetch_token, last_revision
) VALUES ('2605.12345', 1, 'observed', 1500, NULL, NULL, 1, 1);

INSERT INTO quality_repository_declarations (
  declaration_id, observation_id, arxiv_id, version, repo_key,
  declared_url, declared_at, declaration_provenance
) VALUES (
  1, 1, '2605.12345', 1, 'owner/repo', 'https://github.com/owner/repo',
  1500, 'verified_exact'
);

INSERT INTO quality_repository_associations (
  association_id, arxiv_id, version, repo_key, declared_url, started_at,
  started_observation_id, started_revision, ended_at, ended_observation_id,
  ended_revision, declaration_provenance
) VALUES (
  1, '2605.12345', 1, 'owner/repo', 'https://github.com/owner/repo', 1500,
  1, 1, NULL, NULL, NULL, 'verified_exact'
);

INSERT INTO quality_repository_observations (
  observation_id, repo_key, canonical_url, archived, stars, forks, pushed_at,
  observed_at, source, source_version, fetch_token, revision, fact_provenance
) VALUES (
  1, 'owner/repo', 'https://github.com/owner/repo', 0, 12, 2,
  '2026-01-02T03:04:05Z', 1600, 'github', 'github_repo_v1', 2, 2,
  'verified_exact'
);

INSERT INTO quality_repository_attempts (
  repo_key, last_outcome, last_attempt_at, next_retry_at, error_class,
  definitive_outcome, definitive_reason, definitive_attempted_at,
  definitive_fetch_token, definitive_revision, last_fetch_token, last_revision
) VALUES ('owner/repo', 'accessible', 1600, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2, 2);

INSERT INTO quality_repository_attempt_events (
  event_id, repo_key, outcome, error_class, attempted_at, next_retry_at,
  definitive_outcome, definitive_reason, definitive_attempted_at,
  definitive_fetch_token, definitive_revision, fetch_token, revision
) VALUES (1, 'owner/repo', 'accessible', NULL, 1600, NULL, NULL, NULL, NULL, NULL, NULL, 2, 2);

INSERT INTO quality_repository_association_observations (
  association_id, observation_id, linked_at
) VALUES (1, 1, 1500);

INSERT INTO quality_repository_association_events (
  association_id, event_id, linked_at
) VALUES (1, 1, 1500);

INSERT INTO publisher_dirty_dates (paper_date, updated_at)
VALUES ('2026-12-10', 2000);
