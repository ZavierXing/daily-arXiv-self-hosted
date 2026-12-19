# Verified-Only Quality Screening, Identity Resolution, Curated Publication, and Evaluation Plan

## Goal Description

Add an independent, reproducible, auditable quality-screening layer to the self-hosted pipeline without changing the existing LLM relevance model. The layer must:

1. Define a bounded, versioned registry bundle (authors, organizations, labs, projects) with explicit provenance and a canonical snapshot identifier.
2. Resolve paper-level identity using exact OpenAlex Work evidence (primary) and optional Semantic Scholar enrichment (supplemental), keeping raw provider observations separate from derived registry decisions.
3. Separate the predicates that the draft currently conflates: recall candidacy, pre-analysis verified eligibility, authorization to consume an LLM analysis job, and final curated publication eligibility.
4. Compute an explainable quality score and projection (components, coverage, tags, matches) while keeping score/coverage from creating a hidden eligibility gate over sparse evidence.
5. Produce a reproducible read-only screening report and an explicit authorization list before any LLM consumption, executable on offline snapshot/fixture inputs without unauthorized production inspection or live enrichment.
6. Enforce those authorizations in the consumer queue without changing `PENDING` job status, and without letting an empty, stale, forged, or partial approval widen consumption.
7. Publish curated-only records with additive quality fields, explicit empty-date and legacy-history behavior, and frontend behavior that cannot re-expose unverified records through legacy trust fields, filters, or client sorting.
8. Break the evidence-selection cycle so quality evidence collection never depends on a paper already having the quality evidence needed to be displayed.

The existing draft remains the source of product intent. This plan refines its chronology, eligibility semantics, task boundaries, and verification policy where the draft is ambiguous or would deadlock itself.

### Implementation Summary

- **Scope:** registry contract and bounded seed; pure identity-resolution and scoring contracts; an early offline vertical slice; OpenAlex provider adapter, persistent identity cache and enricher; v6 storage migration preserving documented compatibility and repair regressions; offline snapshot/fixture-capable screening report and approval manifest; consumer authorization enforcement; publisher curated gating and invalidation; collector target decoupling; frontend curated presentation; optional isolated Semantic Scholar enricher; bounded evaluation protocol.
- **Out of scope for implementation closure:** exhaustive 2025 venue ingestion, full-corpus external resolution, digest cutover, deleting legacy data, or redefining `relevance`/`decision`. Production rollout is authorized in stages by DEC-1..DEC-6: first validate the pipeline on the existing 13-paper published dataset and produce reviewable data for user review; only after that review, batch-process May 2026 papers; June–December backfills and recurring refresh follow after implementation/test gates. Implementation signoff still uses checked-in fixtures/recorded observations.

### Production Test and Review Gate

Production testing is phased, not an immediate May bulk run:

1. **Now — 13-paper pilot:** run the quality screening/scoring/output path against the previously published 13-paper dataset (the existing `2026-12-10` production sample) and produce reviewable data/report. Do not consume the 9,622 May 2026 `PENDING` jobs during this pilot.
2. **User review:** the user reviews the 13-paper pilot output and confirms the behavior/fields/scores.
3. **After review — May 2026 batch:** only after that review, batch-process the May 2026 papers (screening, identity resolution, approved LLM analysis candidates, curated output); preserve legacy history and keep June–December backfills and recurring automation as later stages.
- **Dependencies:** registry and pure contracts precede the offline slice; every downstream integration task explicitly depends on task5 so the early slice cannot be skipped; provider persistence and queue enforcement follow the slice and its frozen contracts; publication and presentation depend on identity data available from fixtures/cache, not on successful live provider calls; Semantic Scholar is supplemental and cannot block OpenAlex or publication tasks.
- **Known risks:** incomplete registry coverage and non-candidate recall misses; OpenAlex indexing gaps, ambiguous names, truncated author lists and institution conflicts; stale evidence and registry/rule/metadata-observation invalidation; schema v5→v6 version-sensitive migration and repair logic; legacy boost/badge leakage; frontend reordering; sparse-component score inflation; provider throttling and budget drift; an empty identity cache proves neither accuracy nor recall.

### Candidate Eligibility Model

Four concepts are normative; only the last depends on semantic analysis:

- **`recall_candidate`** is only a hint that a paper may warrant verification. It may be produced by unique or ambiguous author names, project keywords, declared repository URLs or other metadata. Ambiguous names remain recall candidates for exact Work resolution; they are never evidence of identity. Recall candidacy never gates anything and never authorizes consumption.
- **`pre_analysis_eligible`** is the single pre-analysis eligibility predicate. For an exact `(arxiv_id, version)` and a pinned evidence set, it requires exact verified paper identity, at least one qualifying endorsement (Tier A author, verified organization/university, verified lab, or verified project core contributor with OpenAlex ID plus contributor evidence) and no relied-on conflict or unresolved relied-on ambiguity. Tier B alone, declared URL alone, repository accessibility alone, keyword match, author-profile affiliation, name-only matches and `identity_provenance != 'verified_exact'` metadata are never qualifying. It never reads `decision`, `relevance`, `quality_score`, or publication output. The predicate result carries a deterministic **resolution fingerprint** covering identity-resolution rule version, registry snapshot id, evidence cutoff, provider observation ids/payload hashes and identity provenance.
- **`analysis_authorized`** exists only for a pre-analysis-eligible paper. The approval binds batch/report identifiers plus exact `(arxiv_id, version, analysis_profile)`, the resolution fingerprint, and a **metadata observation fingerprint** that includes `paper_versions.content_hash` plus the latest `identity_provenance='verified_exact'` arXiv metadata observation fields (title, summary, authors, comments, journal_ref, DOI, source/observation identity). `content_hash` covers only title/summary/authors, so it is insufficient alone. Apply and claim time revalidate that the resolution fingerprint, metadata observation fingerprint, active registry snapshot/rule version and absence of newly recorded relied-on conflicts still match; changed/stale/forged approvals are unclaimable and held, never auto-renewed. New versions, profiles, metadata observations, registry snapshots, rules, expired/revoked batches or conflicts do not inherit authorization.
- **`curated_publishable`** is evaluated only after an analysis result exists, against the exact analyzed winner version selected below: `base_eligible` (semantic decision `INCLUDE`; configured publication decisions may additionally narrow but never widen this) AND `paper_identity_verified` for that winner version's evidence set AND at least one qualifying endorsement AND no relied-on conflict. Score and coverage are not eligibility gates by default; they determine ordering and optional display filtering only.

A verified author or institution remains usable when a different coauthor has an unresolved ambiguous name, provided the paper-level Work alignment is exact and the unresolved name is not relied on for endorsement. A contradiction from a supplemental provider on a relied-on author/institution is `identity_conflict`; a missing or failed supplemental response is not a conflict.

### Publication Selection Rule (Frozen)

The existing `publisher/selection.py` semantics remain authoritative: for each paper, candidates across the current profile and configured legacy profiles are ranked to **one winner** by current profile first, newest analyzed version within profile, legacy-profile order, then `updated_at` and profile name. Decision filtering and the curated gate apply **after** this single winner is selected. Therefore:

- A legacy-only `INCLUDE` winner can qualify when the legacy profile is configured and its exact winner-version evidence satisfies `curated_publishable`; the predicate is not current-profile-only.
- A current-profile `EXCLUDE` winner with a legacy-profile `INCLUDE` row produces no curated publication; there is no fallback to the legacy row after the winner is filtered.
- Identity evidence is bound to the exact analyzed version of the winning result, never to the latest paper version or to another analyzed version. If a newer analyzed version is the winner and is unverified, an older verified result cannot rescue it; if a newer paper version has not been analyzed and the older analyzed version wins under existing ranking, only that winner version's evidence is used.
- A failed, filtered or uncurated winning result never permits fallback to another result, version, profile or legacy trust field.

## Draft Issue Map

| Issue | Draft Problem | Resolution in This Plan | Tasks / ACs |
|---|---|---|---|
| I-1 | Circular dependency: §6.1 needs `INCLUDE` for `curated_eligible`, §6.3 needs `curated_eligible` before LLM analysis | Split recall, pre-analysis verified eligibility, authorization and post-analysis curated eligibility as above | AC-1, task3, task5, task9 |
| I-2 | Stage 1 bundles registries, venue ingestion, disambiguation, GitHub attribution, OpenAlex, caching, S2, worker, deployment, May processing and evaluation | Each becomes a bounded task; comprehensive venue ingestion is not a prerequisite; fixed reviewed seed and offline slice come first | AC-2, AC-4, tasks 2–15 |
| I-3 | A report cannot select what the consumer claims; `claim_jobs` has no screening predicate; an explicit manifest alone does not prove endorsement | Require `pre_analysis_eligible`, bind approvals to resolution + metadata-observation fingerprints, revalidate at apply/claim; held jobs stay `PENDING`; fail closed | AC-7, task3, task7, task9 |
| I-4 | Collector uses displayed-record selection; making display require quality evidence creates a cycle; repository declarations vs verified observations are conflated | Collector selects pre-gate evidence targets independent of curated status; declared URLs and verified repository observations remain separate inputs; publication eligibility never requires collected repository evidence | AC-4, AC-9, task11, task12 |
| I-5 | Draft formula rewards sparse information; 55% coverage is unreachable without secondary evidence; thresholds have no defined role | Freeze unknown-as-zero scoring, coverage transparency, score/coverage as sort/optional display controls, not eligibility gates | AC-5, task4 |
| I-6 | Candidate recall misses unrecognized-author institution-backed papers and excludes ambiguous names from the lookup that could disambiguate them | Keep ambiguous names as resolution candidates; add bounded non-candidate sampling only when observations exist; full-corpus scope is a separate budgeted operational decision | AC-4, AC-11, task10 |
| I-7 | Legacy name boost and JS trust badges can expose unverified trust; double counting in ranking | Disable legacy boost in curated output; curated UI derives trust only from verified identity evidence; historical records remain labeled legacy | AC-9, AC-10, task11, task13 |
| I-8 | Operational assumptions drift (counts, disk, timers, credentials) | Implementation signoff uses deterministic fixtures/recorded observations; production baseline/May evaluation is separate authorized input and must not be assumed available | AC-11, task1, task10, task15 |
| I-9 | Missing truth table for Tier B, mixed coauthors, resolved ambiguity, partial providers, org/lab/project independently | Explicit three-predicate model and finite identity decision table in task3; S2 contradictions only block relied-on entities | AC-1, AC-3, task3 |
| I-10 | Ranking key omits analysis profile/revision; publication selection profile fallback and version choice are ambiguous; `analysis_jobs.status` CHECK and migration version checks are cross-cutting | Freeze single-winner publication rule and winner-version evidence; include profile/version/revision/fingerprint; curated mode intersects configured decisions explicitly; enumerate migration matrix and preserve repair regressions; avoid new status values; derive rankings initially | AC-5, AC-7, AC-8, AC-9, task4, task7, task11 |
| I-11 | Publication requires invalidation, summary/evidence/manifest consistency and empty-date policy; consumer drains dirty dates too | Explicit invalidation on registry/identity/rule/evidence changes, incremental/full equality tests, explicit empty-date and tree boundary; document that dirty-date draining alone is not publication isolation | AC-9, task11 |
| I-12 | Frontend maps/drops fields, re-sorts by relevance/date and promotes matches; older JSONL and legacy fields remain | Define default quality order vs date/personalized behavior, update allowlist and badges/filters, test empty/legacy/bilingual/marked/statistics views | AC-10, task13 |
| I-13 | External capabilities and quotas are unproven; in-memory `ProviderBudget` cannot persist pauses across runs | Provider adapters close against fixture matrices; persistent state and budgets are explicit; no live external calls are prerequisites for coding signoff | AC-6, task6, task7, task8, task14 |
| I-14 | Approval manifest could include unverified papers; `content_hash` misses metadata observations | Require `pre_analysis_eligible`; bind and revalidate resolution and metadata-observation fingerprints; respect `identity_provenance='verified_exact'` | AC-1, AC-7, task3, task7, task9, task10 |
| I-15 | Current-profile-only predicate conflicts with legacy fallback; version/institution evidence ambiguous | Freeze existing single-winner precedence, legacy-only qualification, no fallback after winner filter/failure, and exact winner-version identity evidence | AC-9, task3, task4, task11 |
| I-16 | Tasks 1/10/15 assumed production inspection or live enrichment | Provide deterministic offline snapshot/recorded-observation fixture input and signoff path; separate unavailable production baseline/actual May evaluation | AC-4, AC-11, AC-12, task1, task5, task10, task15 |
| I-17 | Migration scope said fresh/v5 while retaining released fixtures | Enumerate fresh and released v0/v1/v5 transitions, preserve existing v0–v5 regression and version-specific repair coverage, no new v2–v4 release obligations | AC-8, task7 |
| I-18 | Ambiguous aliases could be either rejected or silently collapsed | Permit explicitly declared multi-ID ambiguous aliases; reject undeclared collisions/silent merges; test loader and resolution outcomes | AC-2, AC-3, task2, task3 |

## Acceptance Criteria

Following TDD philosophy, each criterion includes positive and negative tests for deterministic verification.

- AC-1: Eligibility predicates are separate, endorsement-bound and circularity-free.
  - Positive Tests:
    - An unanalyzed paper with a metadata candidate can be evaluated for `pre_analysis_eligible` without any `analysis_results` row or decision; only exact verified identity + qualifying endorsement + no relied-on conflict makes it eligible.
    - An eligible paper can receive another record binding exact paper/version/profile to its resolution fingerprint and metadata-observation fingerprint; a post-analysis paper with `INCLUDE`, exact verified identity and one verified endorsement is `curated_publishable`.
    - A Tier B author alone, an unresolved relied-on ambiguous name, a declared URL alone, or a missing affiliation produces documented non-eligible/non-curated outcomes.
  - Negative Tests:
    - Predicate or authorization generation fails if it attempts to read `decision`, `relevance`, or `quality_score` as a gate; an ineligible or conflicting paper cannot receive an approval even if listed in an explicit manifest.
    - An ambiguous name, keyword hit, or repository URL cannot by itself make a paper approved or curated.
    - A verified endorsement of one author is not invalidated merely by an unrelated unresolved coauthor; a contradiction on the relied-on entity is invalidated; `identity_provenance='legacy_unverified'` metadata never establishes eligibility.
  - AC-1.1: Truth-table coverage.
    - Positive: tests cover verified author Tier A, Tier B, resolved ambiguous name via exact ID, unresolved ambiguous name, verified organization, university, lab, project contributor, missing affiliations, partial provider response, mixed coauthors and explicit ambiguous-alias resolution.
    - Negative: contradictory affiliations/IDs, multiple conflicting Works, title/author-order mismatches, undeclared alias collisions and silent merges map to conflict, ambiguous or invalid, never verified.

- AC-2: Registry contract is finite, versioned and deterministic.
  - Positive Tests:
    - All four entity schemas accept a bounded reviewed seed containing linked examples with required IDs, aliases, tier/role, provenance, confidence, `updated_at`, and snapshot manifest.
    - Rebuilding from the same normalized inputs yields the same canonical snapshot id; references between authors, labs, organizations and projects validate.
    - Unsupported higher schema versions are reported distinctly from invalid content.
    - An explicitly declared ambiguous alias mapping to multiple distinct IDs is accepted, retained as an ambiguity declaration, and resolved to `ambiguous_alias` unless exact Work evidence identifies one target.
  - Negative Tests:
    - Duplicate canonical IDs, undeclared duplicate/conflicting aliases, missing referenced IDs, invalid tiers/roles, missing provenance/confidence/update fields, invalid dates, and an alias that silently collapses two distinct identities are rejected with stable errors.
    - An empty or unparseable registry bundle cannot be reported as a valid snapshot; an alias declaration without provenance or with only one target where ambiguity is claimed is rejected or flagged invalid.

- AC-3: Identity resolution is exact, auditable and bounded.
  - Positive Tests:
    - Exact arXiv-to-DOI Work lookup, canonical ID/version rules, normalized exact title match, ordered author alignment, collective-author handling and journal/preprint DOI aliasing produce deterministic `identity_resolution` records with method, Work id, matched entity IDs, matched authors/institutions, ambiguity state, conflicts and confidence.
    - A paper-level institution or lab comes only from that paper's Work authorships/raw affiliation exact match; a project contributor requires OpenAlex ID plus registry evidence.
    - Ambiguous names remain lookup candidates and become verified only when their exact Work author ID resolves; missing or truncated provider data yields `identity_unverified`, not a conflict unless it contradicts a relied-on claim.
  - Negative Tests:
    - A name-only match, author-profile affiliation, repository-URL-only signal, wrong author order/count, wrong title, mismatched arXiv/journal DOI, multiple unmatched Works, or an unresolved relied-on ambiguity never yields verified identity.
    - A DOI alone never proves acceptance at a selected venue; unsupported entities are reported as unresolved, not silently dropped; a non-`verified_exact` metadata observation cannot satisfy identity verification.

- AC-4: Offline vertical slice and reproducible screening report work end-to-end.
  - Positive Tests:
    - Fixed fixtures exercise a verified registry author, same-name different-ID author, correctly disambiguated namesake, institution-only match, verified project contributor, URL-only paper, missing Work and conflicting Work through recall, resolution, scoring, report and temporary curated JSONL.
    - The temporary report contains exactly the expected memberships and rejection reasons, with zero external requests and no production writes.
    - On an explicitly supplied read-only snapshot or checked-in deterministic fixture/recorded-observation input, a report with an explicit half-open date interval, profile and source snapshot reconciles distinct papers, versions, candidate reasons, job statuses, attempted lookups, unresolved outcomes and overlaps separately from mutually exclusive final outcomes; future tests derive counts from fixtures.
    - The report and manifest contain only `pre_analysis_eligible` records carrying matching resolution and metadata-observation fingerprints; implementation signoff works with zero production DB/env/service access and zero network calls.
  - Negative Tests:
    - The slice fails closed when registry, resolution or metadata inputs are missing, malformed or from an unsupported version.
    - A report with overlapping/ambiguous job states or a mismatched paper/version count cannot claim reconciliation; an empty cache/unresolved lookup cannot be reported as identity accuracy or non-candidate recall evidence.
    - The report cannot mutate queue state, publish files, call an LLM or silently fall back to unverified records; unavailable production snapshot/evaluation is reported as unavailable, not fabricated.

- AC-5: Scoring and projection are deterministic and cannot inflate sparse evidence.
  - Positive Tests:
    - Golden tests cover all-known, all-unknown, relevance-only, inferred evidence, overlapping lab/organization evidence, duplicate project contributions, multiple authors/repos, stale observations outside the evidence cutoff, threshold boundaries and tied scores; exact component values, coverage, rounding, tags, order and exclusion reasons are asserted.
    - `quality_score` uses the frozen normalized values, weights and explicit aggregation for one fixed input fingerprint; exact golden component values include all-known `100.00`/coverage `1.0000`, relevance-only `25.00`/`0.2500`, and a known relevance `.9`, author `1.0`, organization `.8`, code `1.0`, venue `1.0` case scoring `60.50` at coverage `0.6500`; Stage B dimensions remain `unknown` (zero contribution, excluded from coverage, not inferred and not removed from the weight table) while Stage B LLM is disabled.
    - Ranking uses quality score, coverage, relevance and deterministic tie-break while the publication winner rule remains the frozen one described in Publication Selection Rule (current/legacy profile winner, no post-filter fallback).
  - Negative Tests:
    - Unknown evidence contributes zero rather than being renormalized upward; inferred evidence is treated as low-confidence per the frozen rule; zero-denominator and malformed component values are rejected or mapped to unknown, never NaN/Infinity; unavailable Stage B dimensions cannot be filled by LLM/abstract guessing.
    - Score/coverage thresholds cannot widen eligibility; changing rule version or evidence cutoff changes the fingerprint and cannot reuse a stale result silently.
    - No test or code path changes stored `relevance` or semantic `decision` values; selection re-ranking cannot bypass the frozen winner rule.

- AC-6: Provider behavior is bounded, restart-safe and isolated.
  - Positive Tests:
    - Mock HTTP/transport tests cover success, missing Work, incomplete response, mismatched identity, timeout, oversized/malformed body, HTTP 429 with and without `Retry-After`, transient 5xx, and resumption after a partial run; pauses and retry deadlines survive process restart via persisted state.
    - Configured request, elapsed-time, response-size, retry and disk-reserve ceilings are enforced; exhaustion yields a resumable partial result and never touches production publication.
    - No provider call occurs in API, consumer or publisher request paths; Semantic Scholar, when enabled separately, cannot block OpenAlex resolution and marks only supplemental status/outcomes.
  - Negative Tests:
    - Exceeding a request/time/attempt ceiling, missing credentials, unsafe redirect/malformed response, or exhausted retry budget stops with an explicit outcome rather than retrying unboundedly.
    - S2 429/timeout/error or a contradictory S2 claim marks only the affected supplementary state; a relied-on contradiction becomes `identity_conflict`, while missing S2 data cannot downgrade existing OpenAlex evidence.
    - Network calls inside write transactions, API threads or publication code are rejected by tests.

- AC-7: Selective queue enforcement claims only authorized current jobs.
  - Positive Tests:
    - In an isolated database mixing authorized, unauthorized, expired-retry, deferred-quota, obsolete-version, different-profile and stale-content jobs, an approved run claims only exact permitted current jobs whose `pre_analysis_eligible` result, resolution fingerprint, metadata-observation fingerprint and active registry/rule snapshot remain current; held jobs keep `PENDING`, attempt count and lease state.
    - Authorization apply/revoke is transactional and revalidates eligibility/fingerprints at apply and claim time; lease fencing, recovery, cooldown, retry, supersession and scheduling continue to pass existing tests.
  - Negative Tests:
    - With enforcement enabled, an empty, expired, revoked, stale, mismatched or forged approval (including a hand-edited manifest or one lacking verified endorsement) yields zero claims; it never means unrestricted consumption.
    - A new version/profile/metadata observation (including changed comments, journal_ref or DOI not covered by `paper_versions.content_hash`), changed registry/rule, newly recorded relied-on conflict or non-`verified_exact` metadata cannot inherit an old approval; a new status value is not added to the `analysis_jobs.status` CHECK constraint.
    - Scheduler/queue reporting distinguishes held jobs and does not busy-spin when only held jobs remain.

- AC-8: Schema v6 migration and compatibility are closed and auditable.
  - Positive Tests:
    - Supported transition matrix: fresh creation → v6; released sentinel v0 → v6; checked-in released v1 fixture (`tests/fixtures/released_v1_schema.py`) → v6; populated released v5 store → v6. Each reaches the same canonical v6 schema and repeated migration preserves data/provenance.
    - Existing migration regression coverage for recognized v0–v5 fixtures and version-specific repair branches remains green: v2 provider failure-token cutoff repair, v3 provenance promotion for historical metadata, and non-v5 repository/declaration provenance downgrade/validation behavior, including foreign keys and retention.
    - Identity observations, derived identity resolutions and authorization records retain separate lifetimes; a backup/restore dry run is demonstrated before live migration would be authorized.
  - Negative Tests:
    - Unknown schema versions, corrupt rows, invalid references and failed migration roll back safely without partial state; version-specific repair fixtures detect accidental changes.
    - Large ranking documents are not stored in `schema_meta`; no new compatibility obligation is required for unreleased intermediate formats v2–v4 beyond preserving their existing regression behavior; no new `analysis_jobs` status is introduced.

- AC-9: Publication and evidence targeting are consistent, selection-rule-frozen and leak-free.
  - Positive Tests:
    - Curated mode intersects configured publication decisions with `curated_publishable` after the existing single-winner selection: legacy-only `INCLUDE` can qualify with exact winner-version evidence; a current-profile `EXCLUDE` winner with a legacy `INCLUDE` row does not publish; a newer unverified analyzed winner is not rescued by an older verified result; a failed/filtered winner never falls back.
    - Curated mode writes additive quality/identity fields and disables legacy name boost for newly curated output; incremental and full publication agree for identical inputs; changing only registry snapshot, identity result, evidence cutoff or ranking rule invalidates/refreshes affected dates; JSONL, evidence membership and plaintext manifest stay consistent.
    - Collector selection remains independent of curated status and can select pre-gate evidence targets; declared repository URLs and verified repository observations remain distinct.
  - Negative Tests:
    - Previously included unverified records cannot appear in curated output; removing the last qualified paper follows the declared empty-date policy without falling back to unverified records; identity evidence from a different paper version/profile cannot be substituted.
    - Legacy trust arrays cannot grant curated status or be used as curated trust evidence; historical snapshots are not silently rewritten; stale managed entries are removed from curated output.
    - Disabling only the publisher timer is not treated as publication isolation; dirty-date draining paths remain guarded/documented.

- AC-10: Frontend behavior preserves curated guarantees.
  - Positive Tests:
    - A browser/JS fixture shows curated-only records render with quality order surviving parse/mapping, agreed personalized-match behavior, date sorting, filters and rank numbering; chips reflect exact verified evidence basis and both languages render.
    - Empty dates, older JSONL without quality fields, marked records, statistics and search views remain usable and labeled legacy where applicable.
  - Negative Tests:
    - Unverified-only records cannot enter the default list via search, sorting, chips, evidence filters or legacy trust fields; legacy name arrays do not render trusted badges/detail for curated records.
    - Client re-sorting or match promotion cannot silently violate agreed curated-only/default-order behavior.

- AC-11: Evaluation and operational boundaries are reproducible and safe.
  - Positive Tests:
    - The evaluation protocol requires review of 50 curated/verified matches when at least 50 are available for the actual May population (if fewer, evaluate all available and document the shortfall), plus sampling groups for rejected/ambiguous and bounded non-candidate samples, a labeling rubric, failure threshold and shortfall rule; identity correctness is scored separately from perceived engineering quality.
    - Implementation evaluation analysis runs on task10 fixture/recorded-observation output with zero production inspection, LLM calls, network calls or writes; results record fixture/source snapshot/date/profile/rule/snapshot IDs. Actual May evaluation is performed only against an explicitly supplied authorized snapshot/recorded observation input and is separately labeled; unavailable production baseline or empty identity cache cannot be represented as accuracy or recall evidence.
  - Negative Tests:
    - A network enrichment run, production inspection without supplied artifact, approval application, live migration, publication cutover, automation restart or June–December backfill is rejected without its own explicit authorization.
    - Exhausted API/LLM/disk budgets, unlabeled rows, an empty cache, unavailable production snapshot, or a sample that silently omits rejected/unretrieved groups cannot be reported as a completed evaluation or non-candidate recall estimate.

- AC-12: Regression closure is deterministic without live-provider prerequisites.
  - Positive Tests:
    - Existing pytest suite runs in its isolated environment alongside new fixture-driven Python tests and targeted browser checks; baseline failures are recorded separately from introduced regressions.
    - Task1, task5, task10 and task15 can execute and close using checked-in deterministic fixtures/recorded observations without production DB/env/systemd access; production baseline and actual May evaluation remain separately reported operational results.
  - Negative Tests:
    - No implementation task requires a live OpenAlex/S2 success, exhaustive venue coverage, production inspection/enrichment, production migration, timer changes or completion of June–December processing to close.
    - Contract tests do not depend on current wall-clock observations; operational counts/disk/timers are refreshed only when an authorized read-only artifact is supplied and are not asserted as fixed repository facts.

### Quantitative Metrics Confirmation

The draft distinguishes recommended/estimated values from fixed rules. The following disposition governs how numbers appear in acceptance criteria and tests:

| Draft metric or numeric statement | Draft basis | Classification and plan treatment |
|---|---|---|
| Component weights: relevance 25, innovation 20, experiment 15, author 15, organization/lab 10, code 10, venue 5 (total 100) | Fixed weight table §5.1 | **Hard requirement.** Frozen in AC-5 and task4; unknown dimensions keep their weight but contribute zero and are excluded from coverage. |
| Draft scoring formula: known-weight renormalization, `confidence_factor = 0.70 + 0.30 * coverage`, example scores (e.g., 82.5 at 0.80 coverage) | Explicitly "计算建议" and illustrative JSON §5.2 | **Direction/suggestion.** Superseded by the reviewer-accepted frozen unknown-as-zero formula, exact normalization table and golden values in task4/AC-5; illustrative example scores are not acceptance targets. |
| Thresholds: `QUALITY_RANKING_MIN_COVERAGE=0.55`, `QUALITY_RANKING_MIN_SCORE=60` | Config suggestions §8, role not defined | **Configurable defaults, not eligibility requirements.** Default off; optional display controls only; can never widen curated eligibility. Stage B unknown yields maximum coverage 0.65, confirming coverage 0.55 cannot be an unconditional gate. |
| Retention `RETENTION_DAYS=365`, `CLEANUP_DRY_RUN=true` | Existing configuration §1.1/§8 | **Hard constraint to leave independent/unchanged** by this plan; no live cleanup switch. |
| May 2026 interval 2026-05-01 to 2026-06-01; observations: 9,666 papers, 10,637 category rows, 9,622 `PENDING`, 68 matches, 889 explicit GitHub URLs, 543 keyword hits, 60 authors/30 organizations in `trusted_entities.json`, ~1.3 G free disk | Snapshot observations §1.2/§9/§10 | **Observations/current-state context, not requirements or fixtures.** Reports use an explicit half-open date interval/profile; tests derive counts from fixtures; production baseline is separately authorized; no hardcoded acceptance counts. |
| `MAX_PAPERS_PER_TRIGGER=10`, `QUOTA_COOLDOWN` 5 h 10 m, paused timers | Existing example/config/operational state §1.2/§6.4 | **Operational context, not plan requirements.** No timer/config/cooldown change is part of implementation; automation restart is pending authorization. |
| Registry seed guidance: 2025 venues (19 named), Tier A ≥2 papers or first/last + project contributor, Tier B ≥1 focus-venue first/last, estimated 300–800 authors, 80–150 institutions, 30–60 labs, 50–100 projects | "建议", "预计", "优先" §4.7 | **Seed-generation direction/estimate, not coverage or count acceptance.** Bounded reviewed seed with all four entity types and ambiguous aliases is required; tier semantics (Tier B alone never endorses) are tested; exhaustive venue ingestion is out of scope. |
| Provider/network defaults: S2 min interval 3000 ms, timeout 10000 ms, max response 262144 bytes, max attempts 3, run budget 100, batch size 20, TTL 2592000000 ms, 3 s spacing/1 RPS, 60 s→5 min→15 min backoff, 429 handling | "建议"/config example/approx §4.8 | **Configurable recommended defaults, not production authorization.** Tests enforce configured ceilings and mock 429/backoff/restart; no production network spending is approved until DEC-2; 1 RPS is an observed provider constraint, not a guaranteed quota. |
| Exploration ratio `0.15` and old 15%–20% mention | Example config/default-off §6.2/§10 | **Not a default quota.** Exploration pool remains off by default; if ever enabled, separate labeled view; ratio is configurable, no unverified mixing. |
| "人工抽查 50 个匹配" and 50-paper review | Acceptance step §9 Stage 1 / review criterion | **Hard requirement for actual May evaluation when ≥50 matches exist**; if fewer, evaluate all available and document shortfall. Fixture evaluation uses the same rule against its fixture population. |
| Schema/rule/report versions: registry `schema_version` 1, suggested DB schema v6, quality rule v1 | Draft schema suggestion §7.1/§7.2 and plan freeze | **Hard implementation freeze** for this plan: registry/report/manifest v1, identity/eligibility/quality rules v1, DB target v6 with compatibility matrix in AC-8. |
| "12 structured payload fields", five-step identity procedure, four registries, two providers | Descriptive/background §1.1/§3/§4.6/§4.8 | **Descriptive or procedural:** existing payload unchanged; identity decision table follows exact resolution steps; four registry contract required; S2 supplemental/optional. |
| June–December backfill phases and 1.3 G storage assumption | Draft phases §9/§10 | **Future operational scope/estimate**, not implementation closure or hard disk assertion; authorized separately and refreshed before operations. |

## Path Boundaries

Path boundaries define the acceptable range of implementation quality and choices.

### Upper Bound (Maximum Acceptable Scope)
A complete V1 curated pipeline on a bounded reviewed registry and exact OpenAlex identity evidence: versioned registry and deterministic seed; pure predicate/resolution/scoring engines with finite truth table and golden tests; offline vertical slice and May read-only report/manifest; persistent identity evidence cache and v6 migration with rollback/restore tests; restart-safe OpenAlex enricher with persistent throttling/budgets; authorization-enforced consumer queue; curated-only publisher with invalidation, empty-date/legacy behavior and consistent manifest/evidence; decoupled collector targets; curated frontend with quality ordering, chips, legacy isolation and bilingual/empty/legacy states; optional isolated Semantic Scholar supplement; reproducible evaluation protocol. All fields and formats frozen with explicit versions; existing tests pass in isolation.

### Lower Bound (Minimum Acceptable Scope)
A deterministic pure implementation of the registry contract, pre-analysis eligibility and identity decision table, frozen scoring/projection and offline vertical slice with fixtures; offline snapshot/recorded-observation-capable report and manifest with deterministic fixture signoff; schema v6 + migration tests covering the enumerated released/regression matrix for identity cache/authorizations; OpenAlex adapter/enricher with persisted pause/budget behavior on mocks; consumer authorization join with fail-closed/freshness tests; publisher curated gating, frozen selection rule and legacy-trust isolation with fixture identity data; frontend fixture tests; and fixture-validated evaluation protocol. No live network call, production inspection, production migration, timer change or exhaustive venue list is required for this lower bound.

### Allowed Choices
- Can use: existing Python 3.12+/uv/SQLite/pytest architecture; pure functions and dataclasses/typed modules; JSON registry snapshots with canonical hashing; SQLite tables and transactions following existing `storage/schema.py`, `storage/migrate.py`, `quality/storage*.py` patterns; dependency injection for clocks/transport; existing provider-state and lease/fencing conventions where they fit; Playwright/browser-fixture or existing JS test harness for frontend checks; additive optional JSONL fields and existing i18n structure.
- Cannot use: LLM guessing for missing evidence; SQLite schema changes outside a versioned migration task; new `analysis_jobs.status` values; ranking documents in `schema_meta`; new status strings instead of an authorization relation; network calls in API/consumer/publisher paths or inside write transactions; storing secrets/logging API keys; digest cutover; silently replacing historical snapshots; redefining `relevance`/`decision`; approving papers without `pre_analysis_eligible`; using `paper_versions.content_hash` alone as approval freshness; requiring production inspection/store access or live provider success to close implementation tasks.
- Fixed per draft/specification: weights (25/20/15/15/10/10/5), plaintext publication, no title/author fuzzy acceptance threshold in v1 (exact normalized matching), no Stage B LLM guessing (Stage B dimensions unknown), default exploration pool off, only additive JSONL fields, exact arXiv/DOI identity basis, separate declared-vs-verified repository signals, frozen single-winner publication selection rule, explicit multi-ID ambiguous aliases allowed with ambiguous outcomes.

## Feasibility Hints and Suggestions

> **Note**: This section is for reference and understanding only. These are conceptual suggestions, not prescriptive requirements.

### Conceptual Approach

```text
Read-only metadata observations + registry snapshot + cached provider observations
        │
        ├─ recall_candidate  (name incl. ambiguous / URL / keyword; hints only)
        ▼
Pre-analysis identity resolution (exact Work + exact title/author alignment)
        │
        ▼
pre_analysis_eligible = exact verified identity AND qualifying endorsement
        │               AND no relied-on conflict; emits resolution fingerprint
        │               (rule + registry snapshot + observed evidence hashes)
        ▼
Analysis authorization manifest (explicit batch, exact version/profile,
        │  resolution fingerprint + metadata observation fingerprint incl. comments/DOI)
        │  apply/claim revalidate eligibility + fingerprints; held jobs stay PENDING
        ▼
Existing LLM semantic analysis (unchanged INCLUDE / relevance / payload)
        │
        ▼
curated_publishable for the existing single selected winner version =
        │  base INCLUDE AND exact winner-version identity/endorsement AND no conflict
        ▼
Quality projection / scoring (frozen normalized values, unknown-as-zero, coverage,
        │  tags, input fingerprint)
        ▼
Publisher curated output + invalidation + empty/legacy policy
        │
        ▼
Frontend curated view (verified chips/order, legacy fields ignored for trust)

Independent path:
quality collector selects pre-gate evidence targets (never curates or gates itself)
```

Registry snapshots are immutable, canonically hashed JSON files. Provider observations are immutable per fetch token/time; derived identity resolutions are keyed by paper/version, rule version, registry snapshot and evidence fingerprint; authorizations bind batch + exact paper/version/profile + resolution fingerprint + metadata observation fingerprint, and are revalidated at apply and claim. Ranking is derived from pinned inputs in V1 (publish in JSONL/report/manifest with fingerprint) rather than persisted in a separate rankings table; persistence can be added later only if query/audit needs justify it.

Scoring v1 freeze (task4's first deliverable, before implementation tests): retain draft weights and component taxonomy, and freeze exact component normalization and golden values as follows. `effective_value = value` for known, `min(value, 0.5) * 0.5` for inferred, `0` for unknown. `quality_score = round_half_up(sum_i(weight_i * effective_i), 2)`; `quality_coverage = sum(weight_i for known components) / 100` (inferred is not counted as known coverage). `engineering_innovation` and `experiment_credibility` are always `unknown` while Stage B LLM review is disabled (zero contribution, excluded from coverage; coverage ceiling 0.65); no keyword or abstract guessing may infer them. `relevance = clamp(relevance, 0, 10) / 10` when the selected analysis result supplies a valid relevance else unknown. `author_track_record`: max over verified authors/contributors, Tier A verified author or project core contributor `1.0`, verified Tier B author `0.4`, otherwise unknown; no additive stacking. `organization_lab`: verified lab `1.0`, else verified top organization/university `0.8`, both recorded but scored once at max; none unknown. `code_reproducibility`: verified accessible non-archived registry repository `1.0`, verified accessible archived `0.25`, verified inaccessible `0.0`, declared-but-unobserved URL matched to a registry project inferred base `0.5` (effective credit `0.25`, not known coverage), none unknown; multiple repos max. `venue`: controlled registry venue/year match from verified comments/journal_ref/DOI acceptance `1.0`, otherwise unknown (a DOI alone is not acceptance). Golden examples: all-known values `1.0` => score `100.00`, coverage `1.0000`; relevance-only `1.0` => `25.00`, `0.2500`; relevance `.9`, author `1.0`, organization `.8`, code `1.0`, venue `1.0` with Stage B unknown => `60.50`, `0.6500`. Aggregate multiple authors/repos/contributors by the frozen max/dedup rules in task4. Sorting is `(quality_score desc, quality_coverage desc, relevance desc, arxiv_id asc)`. Score/coverage thresholds are optional display controls, default off, never eligibility.

### Relevant References

- `consumer/queue.py` — `claim_jobs` atomically claims current-profile latest-version `PENDING/RETRY_WAIT/DEFERRED_QUOTA` jobs in creation order; needs authorization join and held reporting.
- `publisher/selection.py` — `SelectionContext`, `build_appendix_c_sql`, single-winner profile/version precedence before decision filtering and default `PUBLISH_DECISIONS=INCLUDE,UNCERTAIN`; curated gate must intersect the winner rule rather than assume current-profile-only or fallback.
- `publisher/publisher.py` — `apply_relevance_boost` around lines 302–320, selection fingerprinting around 635, dirty-date/publication flow.
- `storage/schema.py`, `quality/storage.py`, `quality/snapshot.py` — `compute_content_hash` covers only title/summary/authors; `identity_provenance='verified_exact'` gates source observations; approval freshness needs metadata-observation fingerprints in addition to content hash.
- `publisher/render.py`, `quality/publication_state.py` — selection snapshot evidence membership, publication state, freshness/invalidation, dirty dates.
- `quality/collector_schedule.py`, `quality/targets.py`, `quality/storage*.py` — collector displayed/explicit target selection and source-backed evidence persistence; separate declared declarations from verified observations.
- `producer/producer.py` — persists sanitized comments, journal_ref, DOI and metadata observations; reuse these instead of parsing `paper_versions.summary` only.
- `acquisition/budget.py`, `quality/storage_provider.py` — in-memory per-run budget and existing provider failure/pause patterns; persistent identity throttling needs restart-safe state.
- `storage/schema.py`, `storage/migrate.py`, `storage/db.py` — `TARGET_SCHEMA_VERSION = "5"`, known-version checks, `migrate.py:1107` previous-version repair branch, strict version opening; v6 migration must audit version-sensitive paths.
- `js/app.js`, `js/evidence.js`, `js/i18n.js`, `js/marked-page.js`, `js/statistic.js`, `index.html` — field mapping, sorting/promotion, legacy trust badges/filters, bilingual/empty/marked/statistic views.
- `scripts/build_trusted_entities.py`, `ai/trusted_entities.json` — existing OpenAlex trusted-entity seed pattern; not a complete registry or identity proof.
- `tests/` — `conftest.py` isolated stores/systemd shim; `test_consumer_queue.py`, `test_scheduler.py`, `test_storage_migration.py`, `test_publisher.py`, `test_trusted_entities.py`, `test_retention.py`, `test_store_api.py`, round-publication/worker/store tests, JS page harness fixtures.
- `docs/GUIDE.md`, `docs/GUIDE.zh-CN.md`, `docs/rollout-runbook.md` — operational/documentation conventions and explicit authorization boundaries.

## Dependencies and Sequence

### Milestones
1. **M0 — Fixture baseline and frozen contracts:** task1 fixture/repository baseline + evaluation rubric (13-paper production pilot now, May read-only snapshot after user review per DEC-1); task2 registry contract/loader with explicit ambiguous aliases; task3 pre-analysis eligibility/publication winner rules and identity decision table; task4 frozen scoring normalization/golden values and projection. These are small, independently closeable slices with fixture tests.
2. **M1 — Early thin vertical slice:** task5 exercises one verified paper, one rejected namesake and one unresolved/conflict paper through the complete offline path using stubbed/recorded observations, fixture snapshot input and temporary outputs. This precedes network/provider/persistence/publication integration and is an explicit dependency of every downstream integration task.
3. **M2 — Provider, storage and persistent identity:** task6 OpenAlex adapter/transport contract; task7 v6 storage/migration with enumerated compatibility/repair matrix; task8 OpenAlex enricher with persistent throttling/budgets. task7 depends on the frozen pure contracts, not on live provider success.
4. **M3 — Screening and selective consumption:** task9 queue authorization enforcement with eligibility/fingerprint freshness (isolated DB fixture tests plus approved staging checks); task10 snapshot/recorded-observation-capable report and manifest; task15 evaluation analysis against task10 output. The 13-paper production pilot output (DEC-1/DEC-2) is produced first for user review; May 2026 screening/evaluation follows only after that review, while implementation signoff still includes deterministic fixture coverage.
5. **M4 — Publication and presentation:** task11 publisher curated gating/frozen winner rule/invalidation; task12 collector target decoupling; task13 curated frontend. These use identity/resolution data from storage/fixtures and can close without live enrichment.
6. **M5 — Optional supplement:** task14 isolated Semantic Scholar adapter/enricher; independently closeable, non-blocking.

### Operational Gates (Not Implementation Tasks)

Operational actions are authorized by DEC-1 through DEC-6 in stages: 13-paper test now, May 2026 batch after user review, later months after that; they remain outside implementation signoff and must follow the stated tests, backup and safety gates:
- accessing/refreshing production baseline counts, disk, timer/service state or production snapshot; implementation signoff uses checked-in fixtures/recorded observations instead;
- enabling a network-enabled OpenAlex or Semantic Scholar enrichment run and consuming API quota;
- creating/populating backup and performing live v6 migration;
- applying an approval manifest to production and resuming the consumer;
- enabling curated-only publication mode/cutover, changing timers, or publishing historical dates;
- running Stage B LLM quality review or any LLM consumption;
- running the actual May evaluation against production/authorized snapshot data, June–December backfill and recurring registry refresh.

## Task Breakdown

Each task must include exactly one routing tag:
- `coding`: implemented by the builder
- `analyze`: executed via the reviewer

| Task ID | Description | Target AC | Tag (`coding`/`analyze`) | Depends On |
|---------|-------------|-----------|----------------------------|------------|
| task1 | Offline fixture/repository baseline and evaluation protocol (optional authorized snapshot recorded separately; sampling, rubric, thresholds) | AC-11 | analyze | - |
| task2 | Registry v1 schema, normalization, loader with explicit ambiguous aliases, canonical snapshot id, bounded reviewed seed fixtures | AC-2 | coding | - |
| task3 | Pre-analysis eligibility, frozen publication winner rule, identity decision table/resolver pure module with finite outcome matrix and fingerprints | AC-1, AC-3 | coding | task2 |
| task4 | Scoring/projection v1 pure module: first freeze exact normalized values/golden values/Stage B unknown, aggregation, coverage, sort key, fingerprint | AC-5 | coding | task2, task3 |
| task5 | Offline vertical slice CLI: fixture snapshot/recorded observations → recall → resolve → `pre_analysis_eligible` → report/manifest → score → temp JSONL | AC-4, AC-5 | coding | task2, task3, task4 |
| task6 | OpenAlex Work adapter/transport contract: exact parser, response/error matrix, ceilings, injected transport | AC-3, AC-6 | coding | task3 |
| task7 | Schema v6 storage slice: identity observations/resolutions + eligibility-bound authorizations/fingerprints, enumerated migration/repair regression matrix | AC-8 | coding | task2, task3, task4 |
| task8 | OpenAlex identity enricher worker: persistent throttle/pause, budgets, resumable partial runs, no request-path calls | AC-6 | coding | task5, task6, task7 |
| task9 | Consumer approval enforcement in `claim_jobs`, manifest apply/revoke with eligibility/fingerprint freshness, held-job reporting/scheduler behavior | AC-7 | coding | task5, task7 |
| task10 | Offline snapshot/recorded-observation screening report + authorization manifest using existing metadata observations; fixture signoff; non-candidate sample | AC-4, AC-11 | coding | task5, task7, task9 |
| task11 | Publisher curated gate/output fields, frozen winner rule, boost/legacy isolation, invalidation and empty/legacy history policy | AC-9 | coding | task3, task4, task5, task7 |
| task12 | Decouple collector evidence target selection from curated publication gate; preserve declared-vs-verified evidence | AC-9 | coding | task5, task11 |
| task13 | Frontend curated view: field mapping, quality order/personalization/date/filters, verified chips, legacy/empty/bilingual states | AC-10 | coding | task5, task11 |
| task14 | Optional isolated Semantic Scholar supplemental adapter/enricher; non-blocking conflict semantics | AC-6 | coding | task5, task6, task7, task8 |
| task15 | Offline fixture evaluation analysis using task10 output and task1 protocol; production May evaluation separately authorized; identity vs perceived-quality gap report | AC-11, AC-12 | analyze | task1, task5, task10 |

### Task Sizing and Execution Policy
- Every coding task is one independently closeable contract slice; do not bundle multiple subsystems, or an open-ended foundation, into one task. Storage schema, provider behavior, queue enforcement, publication, collector targeting and presentation remain separate slices.
- Every task has a finite exit checklist and deterministic test matrix in the Task Contracts section below. Signoff is the declared contract and listed tests, not open-ended exploration.
- Include an early thin vertical slice through the integration path with stubbed/recorded external data: task5 precedes provider, persistence, publication and UI, must not depend on them, and is an explicit dependency of every downstream integration task (tasks 8–15).
- Schema/format freeze and compatibility scope: registry/report/manifest contract version 1, identity resolution rule version 1, eligibility rule version 1, quality rule version 1, and DB target schema version 6. Migration compatibility matrix: fresh creation, released sentinel v0, checked-in released v1 fixture, and populated released v5 store all target v6; existing migration regression coverage for recognized v0–v5 and version-specific repair branches is preserved. Unreleased intermediate formats v2–v4 gain no new compatibility obligations beyond preserving existing regression behavior. Changing a frozen algorithm/schema requires an explicit new version and fingerprint; additive JSONL fields remain optional for old rows. No digest cutover.
- Classify review findings as **contract blockers** (wrong predicate/truth table, leak of unverified records, unsafe consumption, migration corruption, external call in request path, broken frozen format/test) or **hardening backlog** (extra venue coverage, aliases, provider anomalies, performance and UI polish). Only contract blockers can keep a task open.
- Every coding task gets a finite review budget of two rounds (analysis tasks one round). If the budget is exhausted: fix only the declared contract blocker or split the remaining scope into a new task; move non-blocking findings to hardening backlog; reduce the gate to the declared contract if over-scoped; or re-plan if the contract itself is wrong. Do not add new hardening probes to reopen a closed task.
- Analysis tasks make no source/config/production changes; they produce a written artifact derived from read-only inspection or approved offline output.

### Task Contracts

**task1 — Offline fixture/repository baseline and evaluation protocol (`analyze`)**
- Exit checklist: derive baseline from checked-in repository fixtures/docs and isolated pytest defaults without production DB/env/systemd access; record fixture schema/input provenance and baseline failures; if an explicitly authorized read-only snapshot artifact is supplied separately, record production counts/disk/timers as a distinct optional observation, otherwise mark production baseline unavailable. Define fixed evaluation groups (50 curated/verified matches when at least 50 available, otherwise evaluate all available and state shortfall; up to 20 rejected/ambiguous samples; up to 20 non-candidate sampled papers), labeled rubric (identity correct/unresolved/conflict; quality description separate), failure threshold (any curated record lacking traceable exact evidence is a blocker), and explicit shortfall rule. Explicitly distinguish fixture-protocol validation from actual May evaluation; an empty identity cache proves neither accuracy nor recall.
- Test matrix: positive = protocol lists fixture inputs, the 50-match requirement when available (otherwise all available with shortfall), sampling groups, rubric, threshold, shortfall rule and reproducible commands without production access; negative = requiring production inspection/env/live enrichment to complete, hardcoding production counts/disk/timers as fixtures, omitting rejected/unretrieved groups, or treating an inspection as operational authorization is rejected.

**task2 — Registry v1 contract, explicit aliases and bounded seed (`coding`)**
- Exit checklist: define versioned JSON schema for authors, organizations, labs, projects and manifest; required IDs (OpenAlex/GitHub/entity), unambiguous aliases, explicit ambiguous-alias declarations mapping normalized alias to multiple IDs with provenance, tier/role, affiliations/leaders/contributors, provenance list, confidence, `updated_at`; canonical normalization and sha256 snapshot id; loader/validator with stable errors; fixed reviewed seed fixtures covering all four entity types and at least one declared ambiguous name/alias; no network or venue enumeration required.
- Test matrix: positive = linked valid seed loads, deterministic rebuild yields identical snapshot id, aliases normalize NFKD/casefold/punctuation/whitespace, declared multi-ID ambiguous alias loads and resolves to `ambiguous_alias` unless exact Work match disambiguates, unsupported schema version reports version error; negative = duplicate IDs, undeclared conflicting alias across IDs, silent merge/collapse of multiple IDs into one, missing provenance on ambiguity declaration, missing references, invalid tier/confidence/date, empty bundle, invalid author-org/project references and malformed JSON are rejected.

**task3 — Pre-analysis eligibility, publication rule and identity resolver (`coding`)**
- Exit checklist: implement pure `recall_candidate`, `pre_analysis_eligible`, `analysis_authorized`, `curated_publishable` and identity resolution from normalized paper metadata, verified-exact source observations, registry snapshot and normalized Work observations; exact canonical arXiv base/version rules, arXiv DOI `10.48550/arXiv.<base>` lookup, journal-DOI alias only when Work links it, exact normalized title match (no fuzzy threshold), ordered author alignment with collective/truncated/missing rules, multiple-Work handling, org/university/lab from paper authorships only, project contributor exact ID+evidence, declarations vs verified observations, `identity_provenance='verified_exact'` guard, explicit ambiguous-alias outcomes, truth table including Tier B/mixed coauthors/partial provider/contradictions; emit deterministic resolution fingerprint and metadata-observation fingerprint contract; freeze publication winner rule and exact winner-version evidence; no DB/network/LLM calls.
- Test matrix: positive = verified Tier A, resolved ambiguous name/alias, verified org/university/lab/contributor, exact mixed-coauthor behavior, conflict-free full Work; negative = same-name different-ID, unresolved ambiguous endorsement, Tier B-only, missing/truncated provider (unverified), non-verified_exact observation, wrong order/count/title/DOI, multiple unmatched Works, profile-affiliation inference, URL-only, undeclared alias collision, and S2 contradiction on relied-on entity; publication-rule tests cover legacy-only INCLUDE, current EXCLUDE + legacy INCLUDE, newer unverified analyzed winner vs older verified, and failed winner no-fallback.

**task4 — Scoring/projection v1 with first frozen normalization table (`coding`)**
- Exit checklist: **first frozen deliverable** is the exact normalized-value table and golden component values (relevance `clamp/10`; Stage B `engineering_innovation` and `experiment_credibility` always unknown while LLM disabled; author Tier A/contributor `1.0`, Tier B `0.4`, max aggregation; lab `1.0` over org/university `0.8`, scored once; code accessible non-archived `1.0`, archived `0.25`, inaccessible `0.0`, declared-only inferred base `0.5`; venue controlled match `1.0` else unknown; effective known/inferred/unknown rule; score/coverage/rounding) reviewed before tests are written; freeze rule version and input fingerprint including winner profile/version/revision/evidence; implement aggregation max/dedup, stale cutoff, tags, coverage, sort key and projection schema; preserve winner selection separately; no threshold-based eligibility.
- Test matrix: positive = all-known `100.00`/`1.0000`, all-unknown, relevance-only `25.00`/`0.2500`, golden mixed `60.50`/`0.6500`, inferred, overlaps, duplicates, stale cutoff, threshold boundaries, exact rounding, tied ordering and unchanged decision/relevance inputs produce golden outputs; negative = NaN/Infinity/out-of-range values, duplicate-weight collisions, unknown inflation, Stage B guessed values, threshold trying to widen curated eligibility, changed rule/cutoff reusing old fingerprint, or missing profile/revision silently selecting wrong analysis.

**task5 — Offline vertical slice and versioned report (`coding`)**
- Exit checklist: CLI reads a checked-in deterministic fixture snapshot/recorded-observation input (and may accept an explicitly supplied read-only snapshot path) with zero production env/systemd access; recalls candidates (including ambiguous names and URL signals), consumes stubbed/recorded observations, applies task3 `pre_analysis_eligible`/authorization-manifest contract and task4 projection, writes versioned report, manifest and temporary curated JSONL under an explicit temp output path; report records input snapshot/profile/interval/registry/rule/fingerprint IDs and per-paper outcomes; zero network, zero production DB/config/data/queue writes; deterministic rerun. This task is an explicit dependency of tasks 8–15.
- Test matrix: positive = eight fixture papers from AC-4 produce exact memberships/reasons and stable byte-equivalent normalized report/JSONL; only pre-analysis-eligible rows enter manifest; overlapping signals counted separately from final outcomes; negative = missing/malformed/unsupported fixture inputs fail closed, no fallback to unverified, an empty cache cannot be treated as verified, and any attempted write outside temp path or provider call is rejected.

**task6 — OpenAlex Work adapter/transport contract (`coding`)**
- Exit checklist: parse Work id, DOI/IDs, title, authorships author IDs/names/order, institutions IDs/raw affiliation, timestamps; request construction for exact arXiv DOI; injected transport with timeout, max response bytes, redirect/status handling and ceiling callbacks; normalization of malformed/oversized/missing/multiple/conflict outcomes; no DB/network in parser; ready for worker use.
- Test matrix: positive = success, missing record, incomplete fields, mismatched identity and multiple Works normalize deterministically; negative = malformed JSON, oversized body, timeout, 429 with/without `Retry-After`, 5xx, unsafe redirect, non-2xx and response exceeding ceiling produce bounded outcome/no retry storm.

**task7 — Schema v6 storage and migration (`coding`)**
- Exit checklist: add v6 tables/contracts for immutable identity observations (provider/paper/version/fetch token/time/source/identity provenance/normalized payload), derived identity resolutions keyed by paper/version/rule/registry/evidence fingerprint with eligibility/outcome/conflicts/provenance/observed time, and transactional eligibility-bound analysis authorizations keyed by batch/paper/version/profile/resolution fingerprint/metadata observation fingerprint/registry snapshot/rule/report/state; persistent provider state for identity pauses/retries; update `TARGET_SCHEMA_VERSION` and schema validation; audit all version-sensitive `migrate.py` paths including previous-version repair branches; no new job status and no ranking documents in `schema_meta`; define retention; enumerate migration matrix: fresh, released v0 sentinel, checked-in released v1 fixture, released v5; preserve existing v0–v5 regression coverage and version-specific repairs (v2 provider cutoff, v3 provenance promotion, non-v5 repository provenance downgrade/validation), no new v2–v4 release obligations; idempotent.
- Test matrix: positive = fresh/v0/v1/v5 each reach canonical v6; populated v5 copy migrates with data/foreign keys; repeated migration preserves rows/provenance; backup/restore test passes; existing migration regression tests and v2/v3/non-v5 repair fixtures pass; negative = unknown version, corrupt row, failed migration rolls back, dangling references rejected, authorization cannot be inserted without eligibility/fingerprint contract, unreleased intermediate v2–v4 gains no new compatibility test beyond retained behavior, migration does not write partial authorization state.

**task8 — OpenAlex identity enricher worker (`coding`)**
- Exit checklist: independent CLI/oneshot worker (systemd unit files may be added but not enabled) that claims bounded candidate requests, calls task6 adapter outside write transactions, persists observations/resolutions with fetch-token fencing and verified-exact provenance, uses persistent provider state for min-interval/Retry-After/exponential backoff, enforces request/elapsed/attempt/response/disk ceilings, resumes partial runs, records explicit outcomes; depends on task5 slice; no API/consumer/publisher call paths; feature disabled by default; no production network invoked by tests.
- Test matrix: positive = mock success/429/5xx/timeout/incomplete/mismatch/oversized paths, restart during pause preserves deadline, request/time/cap exhaustion yields resumable partial result, duplicate fetch replay is idempotent; negative = unbounded retry, call inside transaction, touching unrelated SQLite rows, ignoring ceiling/credential failure, downgrading verified provenance, or concurrent writer corruption are rejected.

**task9 — Consumer authorization enforcement (`coding`)**
- Exit checklist: implement manifest v1 validation and transactional apply/revoke requiring a current `pre_analysis_eligible` result and matching resolution + metadata-observation fingerprints; when enforcement config enabled, `claim_jobs` joins active exact approvals (paper/version/profile/fingerprints/batch state/expiry/registry/rule) and revalidates freshness/no newer relied-on conflict/fingerprint match at claim time; fail closed on no match; held jobs remain `PENDING` with attempts/lease unchanged; queue/scheduler reporting exposes held vs claimable and backs off when nothing claimable; preserve existing lease/recovery/retry/deferred/supersession/profile behavior and tests; no new job status.
- Test matrix: positive = mixed isolated DB matrix claims only exact authorized current eligible jobs; held/expired-retry/deferred/obsolete-version/different-profile/stale-metadata jobs remain unclaimed; existing queue/scheduler tests pass; negative = empty/expired/revoked/stale/partial/forged manifest, unendorsed or conflicting paper, changed registry/rule, changed metadata observation (comments/journal_ref/DOI despite unchanged content_hash), newly added relied-on conflict, or non-verified_exact metadata cannot trigger unrestricted claims; apply failure rolls back, and held-only scheduler does not spin or mutate attempts.

**task10 — Offline snapshot/recorded-observation report and manifest (`coding`)**
- Exit checklist: build a read-only report command over an explicitly supplied offline DB snapshot path or a checked-in deterministic fixture/recorded-observation dataset and date interval/profile; implementation signoff requires no production DB/env/service access or live enrichment; reuse existing `quality_arxiv_metadata_observations` comments/journal/DOI and repository declarations plus metadata/latest-version/job state (not summary-only parsing), respecting `identity_provenance='verified_exact'`; include ambiguous names in resolution candidates and separately report non-candidate recall sample plan/summary only when observations exist; reconcile distinct papers/versions/job statuses/overlap signals/final outcomes dynamically; emit versioned report and authorizations manifest containing only `pre_analysis_eligible` rows with fingerprints; no network/LLM/queue/publish writes; fail closed on stale/mismatched counts. Actual production May report is a separately authorized run using the same command.
- Test matrix: positive = fixture dataset with known counts derives exact reconciliation and manifests; supplied authorized snapshot bootstraps a distinct operational report when consistent; explicit interval/profile/rule/snapshot/fingerprint IDs recorded; negative = mismatched version/status counts, missing registry/snapshot, unsupported schema, unreadable/malformed metadata, empty cache claimed as accuracy/recall, ineligible/forged row entering manifest, attempt to write queue or call network rejected; non-candidate sample omission rejected when claiming recall estimate.

**task11 — Publication curated gate and invalidation (`coding`)**
- Exit checklist: freeze and implement the Publication Selection Rule: existing single-winner precedence (current profile first, newest analyzed version, legacy profile order, updated_at/profile) before decision/curated filters; legacy-only INCLUDE can qualify; current EXCLUDE + legacy INCLUDE does not fallback; identity evidence must match exact winner analyzed version; failed/filtered winner never falls back; curated-only mode intersects configured decisions with `curated_publishable`; write additive quality/identity/curated fields and rank; disable legacy name boost for newly curated output while retaining fields for schema compatibility and isolating curated trust from legacy arrays; define empty-date policy (explicit empty curated output/manifest, never fallback) and historical legacy boundary; recompute fingerprints on registry/identity/rule/evidence changes and mark affected dates dirty; keep summary/evidence/plaintext manifest consistent for incremental/full runs; document dirty-date draining isolation; no digest cutover.
- Test matrix: positive = legacy-only INCLUDE publishes with exact winner-version evidence; current EXCLUDE + legacy INCLUDE does not publish; newer unverified analyzed winner is not rescued by older verified result; failed winner no fallback; curated-only output excludes unverified even when decisions would include them; incremental equals full; registry/identity/rule/evidence change refreshes affected date; removing last paper obeys empty-date policy; historical snapshot unchanged; negative = version/profile evidence substitution, empty curated date falling back to unverified, legacy boost affecting curated score/trust, stale managed entry left in output, mismatched manifest/evidence, or relying only on timer disable rejected.

**task12 — Collector evidence-target decoupling (`coding`)**
- Exit checklist: define/use pre-gate evidence target selection by explicit date/profile/displayed policy independent of curated eligibility and quality fields; ensure publication gate never requires collector repository evidence; preserve declared URL declarations vs verified repository observations and existing explicit target mode; consume task5 fixture conventions; tests prove no selection cycle and no quality-driven target starvation.
- Test matrix: positive = unverified/ambiguous paper can be a collector target under the evidence policy; curated gate works with no repository observation; declared URL remains distinct from verified accessible observation; negative = target selection requiring curated predicate, inheriting quality evidence to select targets, or collapsing declaration/verification rejected.

**task13 — Frontend curated presentation (`coding`)**
- Exit checklist: update field allowlist/mapping for additive fields using task5 fixture output contracts; default curated quality order preserving server/agreed personalization and date-sort/filter/chip behavior with explicit rank numbering; verified chips derived only from exact identity evidence; curated mode ignores legacy trust arrays for badges/detail/filters or labels historical records; explicit empty-date/unknown-state messages; older JSONL without quality fields remains readable with legacy labeling; update i18n EN/ZH, evidence/marked/statistics assumptions and `index.html`/scripts as needed; no client search/sort/filter path can reinsert unverified records.
- Test matrix: positive = browser/JS fixture renders verified order/chips/filters/search/date/personalized cases, empty/legacy/marked/statistics views and both languages; negative = unverified-only record cannot appear via search/sort/filter/legacy trust fields, legacy name match cannot render verified badge/detail, a forged/ineligible manifest fixture is not displayed as curated, and server order is not silently overwritten by client sorting.

**task14 — Optional Semantic Scholar supplemental enricher (`coding`)**
- Exit checklist: separate adapter/queue/worker slice built on task5 slice contracts and reusing identity observation/resolution storage with distinct provider state, min interval, 429/backoff, timeout/response/attempt/request ceilings; records supplemental status/paper/author IDs/affiliations/observed time; runs only on explicitly queued candidates; never updates publication/consumer/API synchronously; conflict rules preserve primary OpenAlex evidence and mark `identity_conflict` only for relied-on contradictions; feature flag off by default.
- Test matrix: positive = mock success/ambiguous/not_found/429/error/restart resume and disabled-provider path leave OpenAlex resolution usable; negative = S2 failure/empty response downgrading primary evidence, overriding exact OpenAlex identity, blocking worker exit, logging key material, or calling from request path rejected.

**task15 — Offline fixture evaluation analysis (`analyze`)**
- Exit checklist: consume task5/task10 deterministic fixture report and task1 protocol; produce fixed-sample labeling results on fixture/recorded observations or explicit shortfall rationale (50 reviewed matches when the fixture/authorized population provides at least 50; otherwise all available with documented shortfall); evaluate identity correctness and false-negative sample separately from perceived engineering quality; state explicitly that fixture validation does not establish production identity accuracy or non-candidate recall and that actual May evaluation awaits separately authorized snapshot/observations; record any contract blocker (false curated/identity leak) vs hardening backlog; make zero network/LLM/production writes or inspections; recommend bounded next operational step or re-plan without silently changing thresholds/scope.
- Test matrix: positive = report records fixture input provenance, labels, rubric outcomes, failure-threshold verdict and reproducible inputs; negative = using live provider data/production store access without authorization, treating an empty cache or fixture-only result as production accuracy/recall, unlabeled/omitted rejected or non-candidate groups, conflating identity correctness with quality perception, or declaring operational authorization from evaluation results is rejected.

## Planner-Reviewer Deliberation

### Agreements

Both sides agree on the three-stage separation (recall hint, pre-analysis verified eligibility/authorization, post-analysis curated eligibility), the bounded registry seed, the early offline vertical slice, unknown-as-zero scoring, collector decoupling, legacy-trust isolation, fixture-based implementation signoff, explicit schema/format versions, finite per-task review budgets, and separate authorization for production operations.

### Disagreed and Resolved

- **Analysis/publication circularity:** resolved by separating `pre_analysis_eligible` and `analysis_authorized` from post-analysis `curated_publishable`; approval requires exact verified identity, qualifying endorsement and no relied-on conflict, bound to resolution and metadata-observation fingerprints and revalidated at apply/claim.
- **Open-ended Stage 1:** resolved by splitting registry/identity/scoring/provider/storage/queue/publication/presentation into thin tasks with task5 as an explicit dependency of downstream integration.
- **Sparse scoring and thresholds:** resolved by freezing unknown-as-zero normalization/golden values and treating score/coverage thresholds as optional display controls, not eligibility gates.
- **Publication selection/fallback:** resolved by freezing existing single-winner precedence, legacy-only qualification, exact winner-version identity evidence and no post-filter fallback.
- **Recall/collection/offline assumptions:** resolved by keeping ambiguous names as candidates, decoupling collector targets from curated display, requiring offline fixture/recorded-observation inputs for implementation signoff, and separating unproven production baseline/actual May evaluation from fixture validation.
- **Migration, aliases and legacy trust:** resolved by enumerating fresh/v0/v1/v5→v6 plus retained v0–v5 regression/repair coverage, permitting explicit ambiguous multi-ID aliases, and isolating legacy boost/badge fields from curated output.

### Convergence Matrix

| Topic | Planner position | Reviewer position | Status | Round-to-round delta |
|---|---|---|---|---|
| Pre-analysis eligibility and approval binding | Approval follows separate recall and pre-analysis eligibility; never requires semantic decision | Require exact verified identity + qualifying endorsement + no relied-on conflict; bind resolution fingerprint and freshness at apply/claim; `content_hash` misses metadata observations; respect `identity_provenance` | `resolved` | Added `pre_analysis_eligible`, resolution + metadata-observation fingerprints, apply/claim revalidation, forged/stale/conflict tests and `verified_exact` guard in tasks 3, 7, 9, 10 |
| Publication selection rule | Curated predicate after selection | Current-profile-only predicate conflicts with existing legacy fallback; version/evidence and failed-winner behavior ambiguous | `resolved` | Froze single-winner precedence, legacy-only qualification, no post-filter fallback, exact winner-version evidence and selection scenarios in tasks 3, 4, 11 |
| Offline executability of tasks 1, 10, 15 | Baseline/report/evaluation read observation inputs | Must run without separately authorized production inspection or live enrichment; fixture fallback; empty cache cannot prove accuracy/recall | `resolved` | Tasks 1/10/15 close on checked-in fixture snapshot/recorded observations; production baseline and actual May evaluation separated |
| Migration scope and regression coverage | Fresh/v5 target with released fixtures | Frozen scope said fresh/v5 while AC-8 retained released fixtures; migrate.py recognizes 0–5 with version-specific repairs | `resolved` | Enumerated fresh/v0/v1/v5 → v6 matrix and preserved existing v0–v5 regression/repair coverage; v2–v4 retain existing regression behavior only |
| Registry alias contract | Reject conflicting aliases | Permit explicitly declared ambiguous aliases mapping multiple IDs; reject undeclared collisions/silent merges | `resolved` | Schema/loader accepts declared multi-ID aliases with provenance and resolves to `ambiguous_alias` unless exact Work disambiguates |
| Scoring normalization and Stage B | Unknown-as-zero with frozen components | Identify exact normalization and golden values first, including unavailable Stage B dimensions | `resolved` | Task4 first deliverable freezes normalized table, golden scores/coverage and Stage B unknown; AC-5 records exact values |
| Early vertical slice dependency | Task5 precedes integration | Make task5 explicit dependency of downstream integration tasks | `resolved` | Task5 declared dependency of tasks 8–15 and milestone sequencing reflects it |
| Operational budgets, rollout and pending decisions | Prior defaults and deferred authorizations | Production work authorized under DEC-1..DEC-6 with staged review gate | `resolved` | Recorded staged authorization: 13-paper production pilot now for user review; May 2026 batch, curated cutover, timers/backfills and Stage B only after review; 9,622 May jobs stay PENDING during pilot |

### Convergence Status

- Final Status: `converged`

## Implementation Defaults

- **Gate scope:** enforcement applies to explicitly approved batches first; the same mechanism is reusable, but no implicit global gate is enabled for daily ingestion, retries or profile backfills without a configured and approved batch policy.
- **Curated eligibility:** semantic `INCLUDE` + exact verified identity for the selected winner version + one qualifying endorsement + no relied-on conflict; score/coverage thresholds are optional display controls (default off) and never eligibility gates.
- **Mixed coauthors and supplemental sources:** an unrelated unresolved coauthor does not cancel a different exact verified endorsement; contradictions on relied-on entities block; missing/failed Semantic Scholar data never blocks or downgrades primary OpenAlex evidence.
- **Legacy trust:** legacy name boost is disabled for newly curated output; legacy fields remain schema-compatible but are ignored for curated trust/badges; historical snapshots stay labeled legacy unless explicitly republished.
- **Registry and recall:** bounded reviewed seed with explicit ambiguous aliases; ambiguous names stay lookup candidates; candidate resolution is default with bounded non-candidate sampling when observations exist; full-corpus resolution is not implicit.
- **Scoring:** unknown-as-zero, inferred low-confidence, frozen normalization/golden values, Stage B dimensions unknown while disabled, deterministic tie-break, ranking derived from pinned inputs.
- **Publication selection:** frozen single-winner rule with legacy-only qualification, no fallback after winner filtering/failure, and exact winner-version evidence.
- **Migration:** fresh, released v0 sentinel, checked-in released v1 fixture and populated released v5 target v6; preserve existing v0–v5 regression and version-specific repair coverage; no new compatibility obligations for unreleased v2–v4.
- **Offline verification:** tasks 1/5/10/15 use deterministic checked-in fixtures/recorded observations without production access or live network; production baseline and actual May evaluation are separately labeled outputs.
- **Budgets:** proposed ceilings are production configuration defaults and DEC-2 authorizes bounded production API and curated-candidate LLM spending within them; coding signoff does not override those ceilings.

## User Decisions

Production authorization decision (recorded 2026-12-19): production work is AUTHORIZED for the demo/rollout path under the staged review gate below. The first production test uses the previously published **13-paper dataset (`2026-12-10`)** to produce reviewable data; the user reviews that output before any **May 2026** batch run. May's 9,622 `PENDING` jobs stay unconsumed during the 13-paper test. Implementation and safety gates still apply.

- DEC-1: Production May screening/evaluation input and recall scope (read-only snapshot/recorded observations; candidate resolution + bounded non-candidate sample vs full-corpus resolution).
  - Planner Position: first production test runs on the existing 13-paper published dataset and produces reviewable output; after user review, May 2026 screening/evaluation is authorized using a read-only production snapshot and recorded observations, candidate resolution including ambiguous names, and a bounded non-candidate recall sample.
  - Reviewer Position: N/A - authorized by user with 13-paper review gate
  - Tradeoff Summary: the 13-paper pilot exposes real output early with minimal cost; May batch waits for explicit user review, then uses bounded sampling to control provider cost/time.
  - Decision Status: `AUTHORIZED — production pilot on existing 13-paper dataset (2026-12-10) now; May 2026 batch screening/evaluation after user review of pilot output.`
- DEC-2: Numerical budgets for OpenAlex/Semantic Scholar enrichment, storage reserve and LLM consumption for any first network-enabled run or subsequent consumption.
  - Planner Position: authorize production OpenAlex/Semantic Scholar and LLM consumption within configured ceilings (100 provider requests/run, 15 min elapsed, 20-paper batch, 3 attempts, 256 KiB response cap, 512 MiB free-disk reserve, 3 s S2 spacing); apply only to the 13-paper pilot now, then to the May 2026 batch after user review, using existing production LLM configuration.
  - Reviewer Position: N/A - authorized by user with 13-paper review gate
  - Tradeoff Summary: bounded production budgets allow the 13-paper test and later May batch while limiting quota, throttling and disk risk; ceilings remain configurable and observable.
  - Decision Status: `AUTHORIZED — production provider/LLM budgets enabled for 13-paper pilot; May 2026 batch consumes within the same ceilings only after user review.`
- DEC-3: Authorization for backup, live v6 migration, approval-manifest application and consumer resume.
  - Planner Position: authorize backup, live v6 migration, approval-manifest application and consumer resume as needed for the 13-paper pilot after fixture tests and backup/restore checks; keep the May 2026 queue consumption paused until the user reviews the 13-paper output.
  - Reviewer Position: N/A - authorized by user with 13-paper review gate
  - Tradeoff Summary: production schema/queue path can be validated early on the 13-paper sample while the 9,622 May jobs remain protected until review.
  - Decision Status: `AUTHORIZED — production backup/live v6 migration/manifest/consumer path for 13-paper pilot; May 2026 consumer batch only after user review.`
- DEC-4: Curated-only publication cutover and treatment of previously published history.
  - Planner Position: produce the 13-paper curated pilot output for review; after user review, authorize production curated-only publication cutover for the May 2026 batch at an explicit boundary while preserving earlier published dates as legacy snapshots.
  - Reviewer Position: N/A - authorized by user with 13-paper review gate
  - Tradeoff Summary: the user sees curated output on the 13-paper sample before any May publication; historical outputs remain preserved and labeled legacy.
  - Decision Status: `AUTHORIZED — curated-only pilot output on 13-paper sample now; production cutover and May 2026 publication after user review, preserving earlier history as legacy.`
- DEC-5: Authorization to restart automation timers, perform June–December backfills and run recurring registry refresh.
  - Planner Position: timers stay paused during the 13-paper test; after user review, authorize May 2026 batch processing and restoration of automation, then June–December monthly backfills with dry-run/budget checks and backups, plus recurring registry refresh.
  - Reviewer Position: N/A - authorized by user with staged review gate
  - Tradeoff Summary: staged authorization keeps the 13-paper test isolated, unlocks May processing after review, and retains per-month checks for later backfills.
  - Decision Status: `AUTHORIZED — timers remain paused for 13-paper test; May 2026 batch, automation restoration, June–December backfills and recurring refresh authorized after user review.`
- DEC-6: Enabling Stage B LLM quality review or any additional production LLM consumption for quality dimensions.
  - Planner Position: Stage B remains off for the 13-paper pilot; authorize a production Stage B LLM quality-review pilot within DEC-2 budget ceilings after user reviews the 13-paper output and the May evaluation baseline/rubric is established.
  - Reviewer Position: N/A - authorized by user with staged review gate
  - Tradeoff Summary: keeps the initial 13-paper test deterministic and low-cost while allowing later bounded Stage B signal once review establishes the baseline.
  - Decision Status: `AUTHORIZED AFTER REVIEW — Stage B pilot within DEC-2 budgets after 13-paper user review and May evaluation baseline.`

## Implementation Notes

### Code Style Requirements
- Implementation code and comments must NOT contain plan-specific terminology such as "AC-", "Milestone", "Step", "Phase", or similar workflow markers
- These terms are for plan documentation only, not for the resulting codebase
- Use descriptive, domain-appropriate naming in code instead

### Engineering and Safety Notes
- Follow existing repository patterns for strict JSON (`dumps_json_strict`/`parse_json_strict`), write transactions, file locks, lease fencing, isolated stores and systemd shim tests; never perform network I/O inside a SQLite write transaction.
- Keep provider keys in `.env.local`/service environment files (permissions 600), never in logs, reports, versioned docs or test fixtures.
- Document frozen schema/rule/report versions and their compatibility scope in code and docs; reject malformed/unsupported versions rather than guessing.
- Update `docs/GUIDE.md`, `docs/GUIDE.zh-CN.md` and relevant runbook/configuration examples only for behavior actually implemented; do not enable timers, start live enrichment or mutate production state during implementation.
- Each task records its exit checklist/test results and review-round outcome; hardening backlog items remain listed but do not reopen a task whose declared contract and tests pass.
- Approval records must be derived from `pre_analysis_eligible` plus matching resolution and metadata-observation fingerprints and revalidated at apply/claim; never rely on `paper_versions.content_hash` alone or on `identity_provenance` other than `verified_exact`.
- Publication code must preserve the frozen single-winner selection rule and use only that winner version's identity evidence; do not add post-filter fallback or current-profile-only qualification.
- Migration work must keep existing v0–v5 migration/repair regression coverage green in addition to the new fresh/v6 and released v5→v6 cases; offline fixture signoff is the default for implementation tasks.

--- Original Design Draft Start ---

# AI Infra Paper Radar 质量过滤与排序优化方案

状态：**待审阅，不实施代码修改**  
日期：2026-12-19  
适用仓库：`/home/ubuntu/daily-arXiv-self-hosted`（`self-hosted` 分支）

---

## 1. 背景与当前问题

### 1.1 当前生产流水线

```text
arxiv-producer.timer
  → producer.producer：按 CATEGORIES=cs.SE,cs.LG,cs.CL 抓取 arXiv 元数据
  → 写入 papers / paper_versions / analysis_jobs（PENDING）

arxiv-consumer.timer + consumer-scheduler.timer
  → consumer.consumer：调 LLM 分析标题+摘要，写 analysis_results
      decision: INCLUDE / UNCERTAIN / EXCLUDE
      relevance: 0-10
      payload: 12 个结构化字段

publisher.publisher
  → publisher 按 PUBLISH_DECISIONS=INCLUDE、当前 profile、排除类别筛选
  → 输出 data/<date>_AI_enhanced_English.jsonl + Evidence.json + manifest

quality.collector
  → 只对 displayed 论文采集 metadata-only 证据：
      arXiv metadata、GitHub 仓库可访问性/活跃度
  → 已移除 Semantic Scholar / 引用采集

retention
  → RETENTION_DAYS=365，默认 CLEANUP_DRY_RUN=true
```

### 1.2 当前不足

1. **只有 LLM 相关性分数，没有独立质量分**
   - `relevance` 衡量“是否匹配研究方向”，不衡量工程质量、作者信誉、机构/实验室能力、可复现性。
   - `engineer_value` 等字段只是摘要重写，没有进入可比较的排序模型。

2. **当前可信作者/机构加权非常有限**
   - `ai/trusted_entities.json` 是 OpenAlex 自动生成的 60 位作者 / 30 个机构快照。
   - `publisher.trusted_entities` 只在发布时做 `relevance +1` 封顶 10 的 boost；不参与独立质量评分，也不是后端过滤条件。
   - 别名匹配只靠规范化全名，存在重名误匹配风险。

3. **“实际工程成果”还没有进入过滤逻辑**
   - 目前只有 GitHub repository 声明访问性、stars/forks/push 证据。
   - 没有 Project Registry（FlashAttention、Triton、vLLM、Megatron-LM 等），也没有作者与开源项目核心贡献者的映射。

4. **May 2026 回填暴露了规模/成本问题**
   - 2026-05-01 至 2026-06-01 已回填 **9,666 篇**论文（10,637 条类别记录去重后）。
   - 当前仍有 **9,622 个 PENDING** 分析任务。
   - 现有配置 `MAX_PAPERS_PER_TRIGGER=10`，且 `QUOTA_COOLDOWN` 默认 5h10m；按现配置需要数月才能排完。
   - 当前所有自动化 timer 已暂停，队列保持冻结，`arxiv-api` / `arxiv-web` 常驻服务正常。

5. **初步数据观察（2026-12-19 快照）**
   - May 论文 9,666 篇中，当前 60 人可信作者名单 + 机构信息匹配到 68 篇。
   - 人工抽查可见重名风险：例如 `Wei-Ming Chen` 匹配到多个不同主题论文，不能仅凭姓名直接认定。
   - 因此 V1 必须把“姓名匹配”降级为候选索引；进入推荐列表前必须通过外部作者/机构 ID 核验（见 4.6）。
   - 标题/摘要中出现明确 GitHub URL 的约 889 篇。
   - 标题/摘要出现 kernel/compiler/inference serving/Megatron/vLLM/Triton 等工程关键词的约 543 篇，但关键词不能等同工程质量。

---

## 2. 目标与非目标

### 目标

1. 在保留现有 LLM 语义分类能力的基础上，增加**独立、可解释、可复现的质量评分与过滤模块**。
2. 引入四类信誉库：
   - Author Registry（作者）
   - Organization Registry（机构/公司）
   - Lab Registry（实验室/团队）
   - Project Registry（实际工程项目及核心贡献者）
3. 把“知名作者/机构”作为**优先浏览信号**，把“实际工程成果/项目贡献/可复现代码”作为**更强信誉信号**。
4. **默认只展示高置信背书论文**：经身份核验的大机构/大公司/知名作者/高校/核心项目贡献者；非知名团队仅作为**独立探索池**保留，默认不混入主列表，需显式开启。
5. 输出可解释字段到发布 JSONL：分数、分项、匹配到的作者/机构/实验室/项目、证据来源、覆盖率。
6. 为 May 9,622 个 PENDING 任务设计**受控筛选/回填策略**，先验证再开放 LLM 分析，避免盲目消耗 token。

### 非目标

- 不修改现有 `relevance` 模型分数；质量分独立保存。
- 不读论文正文，不要求新 LLM 猜测摘要缺失的实验细节。
- 不在 V1 删除旧论文、旧分析结果或旧 citation 表。
- 不自动恢复所有 timer；实现完成并验收后再由用户决定启用节奏。
- 不把机构/作者声誉直接等同于论文质量，不允许单一维度一票通过。

---

## 3. 建议的整体流水线

```text
[Producer 抓取元数据]
      │
      ▼
[Stage A: 现有 LLM 语义分析]  ← 保持原 profile / decision / relevance
      │  Title + Abstract + Research Focus
      ▼
[Stage B: 独立质量排序模块 Quality Ranking]
      │
      ├─ Author Registry 匹配（作者）
      ├─ Organization Registry 匹配（机构）
      ├─ Lab Registry 匹配（实验室/团队）
      ├─ Project Registry 匹配（项目/仓库/核心贡献者）
      ├─ GitHub evidence（可访问性、stars/forks、archived、push）
      ├─ arXiv metadata publication evidence（comments/journal_ref/doi）
      └─ 可选的 Stage B LLM 质量维度评审（缺信息必须 unknown）
      │
      ▼
[Stage C: 过滤/分发规则]
      │  原有 decision INCLUDE
      │  + quality score / trusted match / engineering evidence
      │  + curated-only default; optional separate exploration pool (off by default)
      ▼
[Publisher + Web]
      │  plaintext JSONL / Evidence.json / manifest
      │  + quality_score / quality_components / registry_matches / tags
      ▼
[UI]
      质量分排序、可信标签、项目/工程证据标签、筛选 chip
```

### 推荐实现为独立模块

增加例如：

```text
quality/ranking/
  registry.py       # 四类 registry 加载、规范化、别名、消歧
  match.py          # 作者/机构/实验室/项目匹配
  score.py          # 0-100 质量评分及各分项
  filter.py         # curated/engineering/exploration 分发逻辑
  report.py         # dry-run 质量筛选报告
```

与现有 `quality.collector`（证据采集）解耦，避免继续扩大 collector 的职责。

---

## 4. 四个 Registry 设计

建议使用带版本号的 JSON 快照（例如 `registries/*.json`）而不是把逻辑写死在代码里；每个条目必须带来源、更新时间和置信度。

### 4.1 Author Registry

```json
{
  "schema_version": 1,
  "snapshot_id": "sha256:...",
  "authors": [
    {
      "openalex_id": "A...",
      "name": "Tri Dao",
      "aliases": ["Tri Dao", "Dao, Tri"],
      "affiliations": ["Princeton University", "Stanford University"],
      "labs": ["..."]
      "representative_projects": ["flash-attention", "cutlass"],
      "tier": "A",
      "engineering_weight": 1.0,
      "provenance": ["openalex", "github_contributor"],
      "updated_at": "2026-12-19"
    }
  ]
}
```

字段要求：

- 唯一身份优先使用 OpenAlex ID；GitHub login 作为辅助。
- `aliases` 仅包含可验证的姓名变体，禁止自动生成可能重名的短名。
- `affiliations`、`labs`、`representative_projects` 是匹配依据和展示依据，不直接冒充当前论文作者单位。
- `tier`/`engineering_weight` 明确来源和方法，不能由 LLM 凭名气生成。
- 第一版可从现有 OpenAlex 检索扩展到：
  - 用户提供的核心作者列表；
  - OpenAlex 高引用/领域关键词作者；
  - GitHub 项目核心贡献者；
  - 项目主页/论文作者映射。

### 4.2 Organization Registry

覆盖企业、高校、研究机构：

```json
{
  "openalex_id": "I...",
  "name": "NVIDIA",
  "aliases": ["NVIDIA", "Nvidia (United States)", "NVIDIA Corporation"],
  "type": "company",
  "focus": ["gpu_architecture", "kernels", "training", "inference"],
  "provenance": ["openalex"]
}
```

注意：

- 企业整体不能直接等于所有团队质量；V1 仅作为 `organization_match` 加分，不应覆盖“实验室/项目贡献”更强信号。
- 同一公司不同团队通过 `Lab Registry` 细分，例如 NVIDIA 架构/编译器团队、Microsoft Systems Research、DeepSeek Infra 等。
- 匹配论文机构需要 affiliations 数据。**arXiv metadata 只有作者姓名**；当前可通过匹配到的作者 registry 获得“作者关联机构”，或后续接入 OpenAlex paper DOI 解析出 authorships/institutions。没有数据时必须输出 `unknown`，不能把作者单位硬说成整篇论文所有作者单位。

### 4.3 Lab Registry

```json
{
  "id": "stanford-flash-attention-team",
  "name": "FlashAttention / Dao Lab",
  "organization": "Stanford University",
  "leaders": ["Tri Dao"],
  "members": ["Daniel Y. Fu", "..."],
  "focus": ["gpu_kernel", "attention"],
  "provenance": ["github_contributors", "openalex"]
}
```

V1 可以先从 Project Registry 的 maintainer + Author affiliations 自动生成核心实验室条目，不必人工穷举。

### 4.4 Project Registry（重点）

这是“实际工程成果”的核心库，建议独立于论文库维护：

```json
{
  "project_id": "flash-attention",
  "name": "FlashAttention",
  "repo": "Dao-AILab/flash-attention",
  "urls": [
    "https://github.com/Dao-AILab/flash-attention"
  ],
  "domain": ["attention", "gpu_kernel", "training"],
  "core_contributors": [
    {
      "github_login": "tri-dao",
      "author_names": ["Tri Dao"],
      "openalex_id": "A...",
      "evidence": "maintainer"
    }
  ],
  "observations": {
    "stars": 0,
    "last_pushed_at": "2026-12-01",
    "accessible": true,
    "archived": false
  },
  "provenance": ["github_api", "seed_project_list"],
  "updated_at": "2026-12-19"
}
```

首批种子项目可从用户建议和自己领域范围生成：

- `flash-attention`
- `cutlass`
- `triton`
- `FlashInfer`
- `DeepEP`
- `Megatron-LM`
- `DeepSpeed`
- `vLLM`
- `SGLang`
- `TensorRT-LLM`
- `TVM`
- `MLC-LLM`
- `llama.cpp`
- 以及后续通过 GitHub + 论文引用自动发现的项目

后续扩展原则：

- 只从**公开、可验证、有真实代码和贡献记录**的仓库/组织加入。
- GitHub 贡献者名单要抓取 top contributors / maintainers，并保留 hit 证据（提交数、角色或贡献者页面链接）。
- 项目与论文匹配信号：
  1. 论文摘要/comments 中显式 GitHub URL 命中 Project Registry；
  2. 论文作者姓名命中项目核心贡献者；
  3. 可选后续：论文 PDF/README 中的项目名匹配（需先扩展 metadata/协议，V1 可先只做摘要+comments）。

### 4.5 匹配与消歧规则

这是本项目最容易出错的地方：

1. 姓名规范化：NFKD 去重音、casefold、标点转空格、合并空白。
2. 不使用姓氏模糊匹配，不做“包含作者名即匹配”。
3. 每个别名全局唯一；如果一个别名对应多个不同 OpenAlex ID，标记为 ambiguous，**默认不自动加分、不得进入 curated**，输出 `ambiguous_match`；必须按下文 4.6 做 OpenAlex Work 论文级精确身份核验。
4. 机构/实验室匹配优先通过 OpenAlex ID 或完整唯一别名；不能从作者推测整篇所有机构。
5. 项目/代码匹配：
   - 显式 GitHub URL 必须位于合法 GitHub owner/repo 形式；
   - 项目仓库通过 GitHub evidence 验证 accessible；
   - archived 仓库降权或标 unavailable；
   - stars/forks/pushed_at 作为辅助活跃度，不机械等同于质量。
6. 所有匹配必须记录：
   - registry snapshot id
   - matched entity id/name
   - match basis（alias / repo URL / contributor）
   - confidence（high/medium/low）
   - ambiguity 状态


### 4.6 同名消歧与身份核验（解决 Wei-Ming Chen 这类误匹配）

**核心原则：姓名只能作为候选人，不能作为作者身份或机构归属的最终依据。**

当前 `Wei-Ming Chen` 等普通姓名在 OpenAlex 中存在多个不同作者 ID；单靠规范化全名会把量子、视觉、系统等完全不相关的论文都判为可信作者命中。采用以下五步身份核验。

#### 第一步：Registry 规范化与歧义标注

- Author Registry 以 OpenAlex `author.id` 为唯一主键；同时保存 ORCID（若 OpenAlex 有）、规范化姓名、有 `provenance` 的别名。
- 构建 Registry 时，不仅检查候选名单内部冲突，还要检查 OpenAlex 同名作者：如果一个规范化姓名对应多个不同 OpenAlex author ID，标记 `ambiguous_author_name=true`。
- `ambiguous_author_name=true` 的姓名（如 `Wei-Ming Chen`）**禁止进入自动 curated 过滤**；只能由后续的论文身份解析确认为具体哪个 OpenAlex ID，或由人工在 Registry 中显式绑定。
- 不生成“自动去掉中间名”的宽泛别名作为高置信匹配；宽泛别名只用于候选召回，最终必须核验 ID。

#### 第二步：论文级精确身份解析（主方案）

对进入候选集的论文，按 arXiv ID/DOI 查 OpenAlex Work，而不是只凭姓名匹配：

1. 用论文 arXiv ID 构造 DOI：`10.48550/arXiv.<arxiv_id>`（按 OpenAlex 支持的 DOI URL 编码规则）。
2. 查询 OpenAlex Work（使用批量 filter/cache 降低成本），必须验证：
   - OpenAlex 返回的标题与本地 `paper_versions.title` 规范化后**完全一致**（或达到严格相似度阈值且年份/摘要哈希一致）；
   - 返回 `authorships[]` 中的 `author.id`；
   - 返回的 `institutions[]` / `raw_affiliation_strings`（如有）。
3. 按作者顺序和规范化姓名，把 `authorships[]` 对齐到 arXiv `authors_json`；只有 OpenAlex `author.id` 命中 Author Registry 才算 `verified_trusted_author`。
4. 机构必须来自论文自身 OpenAlex `authorships[].institutions[].id` 或 `raw_affiliation_strings` 的精确别名匹配，才可标为 `verified_top_org` / `verified_top_university` / `verified_lab`。
5. 如果 OpenAlex 返回缺失（新论文尚未索引、无 institution、标题/作者冲突），标记 `identity_unverified` 或 `identity_conflict`；**不得用作者 profile 的机构冒充该论文机构，也不得靠姓名回退进 curated**。

#### 第三步：外部数据缺失时的保守回退

- **只做候选提示**：唯一规范化姓名 + 摘要/主题关键词与作者 Registry 的研究方向有明确重叠 + 同主题项目关键词命中，标记 `name_only_low_confidence`。
- `name_only_low_confidence` 不满足 curated 条件，只允许出现在独立探索池/待核验池。
- 如果作者姓名本身 `ambiguous_author_name=true`，即使主题看似相关也不自动升级为 verified；必须解析到唯一 OpenAlex author ID 或人工确认。
- 机构/实验室没有论文级 affiliations 数据时输出 `unknown`，不要从“作者曾在某公司/高校”推断整篇论文归属。

#### 第四步：项目/实际工程成果的身份核验

- Project Registry 也记录 GitHub `repo`、maintainer/core contributor 的 GitHub login、OpenAlex author ID（经姓名 + commit/贡献者证据映射）；不直接拿 GitHub 用户名和论文作者名做纯字符串匹配。
- 强工程信号必须满足至少一项：
  - 论文摘要/comments 中的 GitHub URL 命中 Project Registry 且仓库可访问；
  - 论文作者 OpenAlex ID 与 Project Registry 核心贡献者 OpenAlex ID 一致（且贡献记录可验证）；
  - 代码仓库可访问 + 非 archived + 有近期活动/核心维护记录。
- 仅“摘要里出现 GitHub URL”不算 curated 资格，只算工程线索。

#### 第五步：审计字段与冲突处理

每条匹配输出：

```json
{
  "identity_verified": true,
  "identity_method": "openalex_work_doi_authorships",
  "openalex_work_id": "https://openalex.org/W...",
  "title_match": "exact_normalized",
  "matched_authors": [
    {"name": "Tri Dao", "openalex_id": "A5091734792", "verified": true}
  ],
  "matched_institutions": [
    {"openalex_id": "I...", "name": "Princeton University", "basis": "paper_authorship"}
  ],
  "ambiguous_names": ["Wei-Ming Chen"],
  "conflicts": [],
  "confidence": "high"
}
```

- 标题不匹配、作者数量/顺序矛盾、机构 ID 冲突、论文 arXiv ID 与 DOI 不匹配：标记 `identity_conflict`，排除出 curated。
- 所有身份查询按 `(arxiv_id, version)` 缓存到 DB，记录 `resolved_at_ms`、source、registry snapshot id，供审计和重跑。
- 仅在候选集上做 OpenAlex Work 查询（先用姓名唯一性/项目词/GitHub link 做候选召回），不要对 9,622 篇无差别消耗 OpenAlex 配额；使用批量查询和持久化缓存。

#### 对 Wei-Ming Chen 的具体处理

- 构建 Registry 时发现该姓名对应多个 OpenAlex author ID → 标记 `ambiguous_author_name=true`。
- 旧逻辑的 68 个 May 命中中所有仅凭 `Wei-Ming Chen` 得到的条目全部移出 curated 候选。
- 如果某篇论文的 OpenAlex Work 返回的 `author.id` 明确属于 Registry 中某位 `Wei-Ming Chen` 且标题核验通过，才能保留该具体身份；否则只进入待核验/探索池。

### 4.7 初始 Registry Seed：2025 年顶会 + GitHub 项目

当前 `ai/trusted_entities.json`（60 位作者 / 30 个机构）只是 OpenAlex 关键词检索的第一版，**不是完整名单**：没有 Lab Registry、Project Registry，也没有按顶会/年份/作者角色做质量分层；不能直接把它当作最终“大机构/大公司/名校/知名作者”名单。

建议第一版 Registry 用 **2025 年顶会论文 + GitHub 种子项目**作为可审计 seed，再由身份解析模块验证：

#### A. Venue Seed（2025）

优先从 IEEE/ACM/USENIX/ML 顶会 2025 proceedings 抓取：
- Systems / Architecture / Compilers：`OSDI`, `SOSP`, `EuroSys`, `ASPLOS`, `ISCA`, `MICRO`, `HPCA`, `MLSys`, `NSDI`, `ATC`, `SC`, `PPoPP`, `CGO`, `PLDI`
- ML / NLP：`NeurIPS`, `ICML`, `ICLR`, `ACL`, `EMNLP`（只把与 AI Infra/训练推理/算子/agent 优化相关的论文纳入权重；其他方向降权）
- 数据源优先 OpenAlex `works` 的 venue/source id，缺失时用 OpenReview/官方 proceedings 补充；保留 venue 名称、年份、source id、paper URL。
- 每篇论文只从 OpenAlex `authorships[]` 提取 `author.id` 与 `institutions[].id`，不按姓名直接建库。

#### B. Seed 分层规则（避免“顶会所有作者 = 知名作者”）

- **Author Seed**
  - Tier A（强种子）：2025 顶会 **2 篇及以上**论文，或顶会第一/最后作者 + 代表项目核心贡献者/维护者；
  - Tier B（候选）：2025 顶会第一/最后作者（至少 1 篇，限定在 focus venue）；
  - 仅中间作者、或只出现一次的普通姓名：先放 `unverified_candidate`，不作为 curated 自动凭据；
  - 所有作者必须保存 OpenAlex `author.id`；同姓名对应多个 ID 时自动进入 `ambiguous_author_name`，禁止仅凭姓名进入 curated。
- **Organization / University Seed**
  - 从 2025 顶会论文 `authorships[].institutions[]` 聚合有论文产出的机构 ID；
  - 按去重顶会论文数、第一/最后作者数加权；companies 与 universities 分开；
  - 叠加用户显式指定的大厂/机构白名单（NVIDIA、AMD、DeepSeek、Meta、Microsoft、Google/DeepMind、OpenAI、Anthropic、Alibaba、ByteDance、Huawei 等；高校按实际论文产出排序）；
  - 大公司/大机构只作为 `verified_org`，不等于该论文所有团队都高质量；Lab/Project 细化优先级更高。
- **Lab Seed**
  - 由 Project Registry 的 maintainers + Author affiliations + 显式实验室（Berkeley Sky/BAIR、Stanford、MIT、CMU、UW、ETH、Princeton、清华、北大、上交、浙大、HKUST、NUS 等）生成；
  - 实验室必须带 institution 与成员 `author.id`/项目证据，不能只填学校名。
- **Project Seed**
  - 项目列表不来自顶会，而来自 GitHub：`flash-attention`, `cutlass`, `triton`, `FlashInfer`, `DeepEP`, `Megatron-LM`, `DeepSpeed`, `vLLM`, `SGLang`, `TensorRT-LLM`, `TVM`, `MLC-LLM`, `llama.cpp` 等；
  - 通过 GitHub API 抓取 maintainers、核心 contributors、最近提交、repo metadata；将 GitHub login→OpenAlex author.id 作为需要证据的映射，不靠用户名文本直接匹配。
- **Top conference 种子不是永久名单**
  - 每年重跑 2025/2026 seed；记录年份、venue id、author id、机构 id、来源 URL；
  - 2025 seed 只能覆盖 2025 年活跃作者；2026 新作者/新项目仍需 Project Registry 或探索池补充。

#### C. 预算与规模建议

- 不要把 NeurIPS/ICML 所有作者无差别加入 curated 名单：先提取 focus venue + first/last author + Project contributors，预计 300–800 位作者、80–150 个机构、30–60 个实验室、50–100 个项目，再由 dry-run 校准。
- 1 篇顶会论文只给 Tier B/candidate，不应凭此覆盖工程质量或长期信誉；Tier A/project evidence 才进入强过滤默认集。
- OpenAlex 抓 2025 顶会并批量核验身份需要额外 API 配额；所有查询缓存并记录 snapshot，避免每日重复拉取。

### 4.8 Semantic Scholar API 的定位：异步补充身份源，不是阻塞主链路的依赖

之前申请的 Semantic Scholar API key **可以派上用场**，但定位应是 **身份解析/信誉库的补充 provider**，不恢复引用采集/引用展示，也不放入 API、publisher 或 consumer 的同步调用路径。

#### 能提供什么

- 按精确 arXiv ID 查询论文：`GET /graph/v1/paper/arXiv:<id>?fields=title,externalIds,authors.authorId,authors.name,authors.affiliations,venue,publicationVenue`
- 按 S2 authorId 查询作者：`aliases`、`affiliations`、`homepage`、`paperCount`、`hIndex` 等身份/履历信号
- 可用 batch endpoint 降低请求数（仍须限流、重试、退避）
- 适合：
  - OpenAlex 未索引/缺少作者 ID 或机构时的补充核验；
  - 作者别名、S2 author ID 与 Registry 的交叉校验；
  - 2025 顶会/项目 seed 的作者身份补充。
- **不适合**：
  - 作为唯一身份依据（S2 author affiliations 也可能缺失/过时）；
  - 作为论文质量或引用数的自动硬过滤依据；
  - 在 publisher/API/consumer 请求线程中同步调用。

#### 可靠性与并发隔离设计

S2 实际遇到过 HTTP 429（即使带 key、按 3 秒间隔也不是稳定通过），因此必须是独立后台任务：

```text
identity_enrichment_queue（SQLite，独立表/独立锁）
        │
        ▼
单独的 systemd 进程/oneshot 服务：arxiv-identity-enricher.service
  ├─ 每次领取小批量候选论文（优先 curated 候选/待核验）
  ├─ 使用独立 ProviderBudget + 3s 最小间隔 + Retry-After/指数退避
  ├─ 单请求 timeout、最大响应字节、最大重试次数
  ├─ 429 时记录 provider_pause，不忙等、不影响其它任务
  ├─ 成功/失败写入 identity_resolutions 缓存
  └─ 退出或由 timer 下一次续跑

publisher / API / consumer 只读缓存结果，缓存缺失则保持 unverified，不阻塞
```

具体要求：

- **不要做成 API/Web 内部线程**；做成独立 user systemd 进程/oneshot + 独立 timer（或独立队列 worker），避免 GIL、SQLite 写锁和网络等待阻塞请求。
- `Semantic Scholar` 调用使用持久化限速：key 上限约 1 RPS（实际可能更严），最小间隔建议配置为 3 秒，429 遵循 `Retry-After`；无 `Retry-After` 时按指数退避（60s → 5min → 15min），设置最大尝试次数并记录 `provider_pause`。
- S2 失败只影响“是否获得额外身份确认”；OpenAlex 精确 Work 核验仍是主路径，失败时论文保持 `identity_unverified` 并排除出 curated，不阻塞其他论文。
- 只对候选/待核验论文入队，不对 9,622 篇全量论文无差别调用；批量请求优先。
- S2 key 只放在服务环境文件（权限 600），不写日志、不进报告；当前已验证并配置在 `/home/ubuntu/daily-arXiv-self-hosted/.env.local` 的 `SEMANTIC_SCHOLAR_API_KEY`（不在版本化文档/仓库中保存明文），实现独立 enricher 时直接读取该环境变量。

#### 新增配置建议

```env
IDENTITY_ENRICHER_ENABLED=1
IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED=1
SEMANTIC_SCHOLAR_API_KEY=...  # 已配置于 .env.local（600），不要提交到文档/仓库
SEMANTIC_SCHOLAR_MIN_INTERVAL_MS=3000
SEMANTIC_SCHOLAR_TIMEOUT_MS=10000
SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES=262144
SEMANTIC_SCHOLAR_MAX_ATTEMPTS=3
SEMANTIC_SCHOLAR_RUN_BUDGET=100
IDENTITY_ENRICHER_BATCH_SIZE=20
IDENTITY_ENRICHER_TTL_MS=2592000000
```

#### 数据输出

`identity_resolutions` 增补字段：

```json
{
  "semantic_scholar": {
    "status": "verified|ambiguous|not_found|rate_limited|error",
    "paper_id": "...",
    "author_ids": ["..."],
    "matched_author_ids": ["..."],
    "affiliations": ["..."],
    "attempts": 2,
    "observed_at_ms": 179...
  }
}
```

S2 结果只能作为补充来源，不能覆盖 OpenAlex/Registry 的精确冲突。若 Sources 冲突（S2 与 OpenAlex 作者/机构不一致），标记 `identity_conflict`，不进 curated。

---

## 5. 质量评分模型（建议 0–100）

评分发生在 LLM 语义分类之后，独立于 `decision` 和 `relevance`。

### 5.1 权重

| 维度 | 权重 | 数据来源 |
|---|---:|---|
| 与个人研究方向相关性 | 25 | 现有 `analysis_results.relevance`（0–10 归一化）+ topics/content tags |
| 工程技术创新程度 | 20 | 独立质量评审或规则：方法/工程贡献字段；无法判断时 unknown |
| 实验设计与验证可信度 | 15 | 摘要中是否给出实现/基线/真实工作负载/量化结果；缺信息 unknown |
| 作者历史工程成果 | 15 | Author Registry tier、Project Registry 核心贡献者、可验证历史项目 |
| 机构及实验室信誉 | 10 | Organization Registry + Lab Registry |
| 开源代码与可复现性 | 10 | GitHub 声明链接命中 Project Registry、仓库可访问性、活跃度 |
| 顶会/期刊录用情况 | 5 | arXiv metadata comments/journal_ref/DOI + 受控 venue 列表；未知 0/unknown |

> 注意：作者 + 机构/实验室两项目前合计 25 分，Project Registry/工程贡献是作者分中的重要证据，但**不单独让论文无条件通过**；实际工程成果还可通过代码/项目证据影响“开源与可复现”字段。

### 5.2 缺失值处理

必须区分：

- `known`：有可验证证据或明确结构化输出
- `unknown`：标题/摘要/元数据中没有信息，或无法消歧
- `inferred`：仅根据摘要声明推断，标记低置信度

计算建议：

```text
known_weight = sum(weight[i] for known components)
raw_score = sum(weight[i] * normalized_value[i]) / known_weight * 100
coverage = known_weight / 100
confidence_factor = 0.70 + 0.30 * coverage
final_score = round(raw_score * confidence_factor, 2)
```

显示字段至少包含：

```json
{
  "quality_score": 82.5,
  "quality_coverage": 0.80,
  "quality_rule_version": "v1",
  "quality_components": {
    "relevance": {"value": 0.9, "weight": 25, "source": "llm", "known": true},
    "engineering_innovation": {"value": null, "known": false, "reason": "abstract_insufficient"},
    "experiment_credibility": {"value": null, "known": false, "reason": "abstract_insufficient"},
    "author_track_record": {"value": 0.9, "weight": 15, "matched": ["Tri Dao"]},
    "organization_lab": {"value": 0.8, "weight": 10, "matched": ["Princeton University"]},
    "code_reproducibility": {"value": 1.0, "weight": 10, "repos": ["Dao-AILab/flash-attention"]},
    "venue": {"value": 0.0, "weight": 5, "known": false, "reason": "no_recorded_publication_info"}
  },
  "quality_tags": [
    "trusted_author",
    "trusted_project",
    "verified_repo",
    "abstract_only",
    "exploration"
  ]
}
```

**禁止**：把摘要没写的实验细节让 LLM 猜出一个具体分数；没有信息就输出 unknown，并在 UI 展示覆盖率。

---

## 6. 过滤与分发策略

### 6.1 默认强过滤：Curated Verified Only

保留现有 LLM semantic decision：

```text
base_eligible = decision == INCLUDE（现有生产规则，可配置）
```

**身份与机构门控优先于分数**：

```text
identity_verified =
    OpenAlex Work 标题/DOI 核验通过
    AND 至少一个作者/机构/实验室/项目贡献者通过 ID 核验
    AND 无 ambiguous_name / identity_conflict

curated_eligible =
    base_eligible
    AND identity_verified
    AND (
        verified_top_organization
        OR verified_top_university
        OR verified_lab
        OR verified_trusted_author
        OR verified_trusted_project_contributor
    )
```

补充规则：

- `verified_top_organization` / `verified_top_university` 必须来自论文本身的 OpenAlex authorships 机构 ID 或 `raw_affiliation_strings` 精确别名，不能靠作者 profile 猜测。
- `verified_trusted_project_contributor` 必须同时有 OpenAlex author ID 与 Project Registry core contributor 证据；仅姓名相同不算。
- 普通未知作者即使有 GitHub 链接，也不能进入 curated；GitHub 证据只作为探索池/待核验池的辅助信号，除非它是可信项目的核心贡献者/维护者。
- **默认页面只展示 curated**。探索池单独存储、默认关闭，不混入主列表；如后续开启，也必须与 curated 分开标记，不占用 curated 名额。
- 在 JSONL 添加 `quality_score`、`identity_resolution`、`curated`、`quality_tags`、`quality_rank`；不改变 `relevance_score` / `decision` 模型值。
- 页面筛选 chip：
  - `大机构/大公司`
  - `高校/实验室`
  - `知名作者`
  - `可信项目/工程成果`
  - `探索/待核验`（默认关闭/单独视图）

### 6.2 榜单与排序（默认不含未核验探索）

用户精力优先，默认按 curated 内的 `quality_score` 排序，页面只加载 curated：

```text
displayed = curated_eligible
sort = (quality_score DESC, quality_coverage DESC, relevance DESC)
```

如果以后希望保留探索渠道，使用**独立开关**而不是默认配额：

```text
QUALITY_DISCOVERY_ENABLED=0  # 默认关闭
QUALITY_DISCOVERY_RATIO=0.15 # 仅在显式开启时生效，且在单独的探索列表/标签中
```

探索名额不能通过“姓名相似”升级成 curated；未核验论文不得使用知名作者/机构标签。

### 6.3 May 2026 回填的受控筛选方案

当前状态：**已暂停所有 timer，9,622 个 PENDING 任务保留在库中**。在正式开放 consumer 之前按下面执行：

1. 构建并验证四类 Registry，先完成 Author Registry 的同名检测（特别把 `Wei-Ming Chen` 等标记为 ambiguous）。
2. 对 May 9,666 篇做 **metadata 候选召回**（不直接认定）：
   - 唯一规范化姓名/项目关键词/GitHub URL 召回候选；
   - 抽取 `paper_versions.summary` 中的显式 GitHub URL（producer 已将 `authors_json`、summary 入库）；
   - 工程关键词命中只作候选提示，不作为可信证据。
3. 对候选逐批执行 OpenAlex Work 精确身份解析（按 arXiv DOI，核验标题），得到 `verified_author` / `verified_institution` / `verified_lab` / `verified_project_contributor`。
4. 进行强过滤：只让 `curated_eligible` 进入 LLM 分析；`ambiguous_name`、`identity_unverified`、`identity_conflict` 的论文保留在待核验/探索池，不发送给 consumer。
5. 先运行 dry-run 报告，统计：
   - 候选召回数
   - OpenAlex 精确返回数 / 标题核验通过数
   - verified top org / university / lab / author / project contributor 数量
   - ambiguous 被拒绝数量（例如 Wei-Ming Chen）
   - 需要 LLM 分析的最终候选数量与 token 预算
6. 未经确认不删除未选中的论文元数据；PENDING 任务保持不消费或在实现时增加显式 `screened_out` 状态，不标成 EXCLUDE。

### 6.4 现有 `MAX_PAPERS_PER_TRIGGER` / cooldown 说明

- `MAX_PAPERS_PER_TRIGGER=10` 只是 `.env.local.example` 的示例配置，不是系统技术上限；不设置表示单次触发可由队列自然排空。
- `QUOTA_COOLDOWN` 默认 5h10m 是旧 Codex quota 逻辑；当前 `LLM_HARNESS=opencode` 下需要按实际 provider 配额重新评估。
- 在 9,622 个 May 任务前，建议先完成元数据预筛，而不是单纯把 `MAX_PAPERS_PER_TRIGGER` 放大后全量跑 LLM。

---

## 7. 数据模型与发布字段

### 7.1 Registry 文件（版本化）

```text
registries/
  authors.json
  organizations.json
  labs.json
  projects.json
  manifest.json       # snapshot_id / generated_at / sources / counts
```

- 生成脚本：`scripts/build_registries.py`（复用/扩展现有 `scripts/build_trusted_entities.py`）
- 支持 OpenAlex + GitHub API 自动生成；种子项目/作者可放 `registries/seeds/*.json`，但所有条目仍记录 provenance。
- Registry 文件须可回滚；每次评分记录 `registry_snapshot_id`。

### 7.2 持久化评分（建议）

新增质量排序结果表（可在确认方案后做 schema v6 迁移，先备份 DB）：

```sql
quality_rankings (
  arxiv_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  quality_rule_version TEXT NOT NULL,
  registry_snapshot_id TEXT NOT NULL,
  quality_score REAL,
  coverage REAL,
  components_json TEXT NOT NULL,
  tags_json TEXT NOT NULL,
  computed_at_ms INTEGER NOT NULL,
  PRIMARY KEY (arxiv_id, version, quality_rule_version, registry_snapshot_id)
)
```

若不想立即改 schema，V1 可先用 `schema_meta` 或发布时计算并附在 JSONL；但为了 May 回填筛选、可复现排序和后续重跑，**推荐持久化**，并按仓库规则先备份和迁移。

### 7.3 发布 JSONL 新增字段

保持现有字段兼容，新增可选字段：

```json
{
  "quality_score": 82.5,
  "quality_coverage": 0.8,
  "quality_rule_version": "v1",
  "quality_components": {},
  "quality_tags": ["trusted_author", "trusted_project"],
  "registry_matches": {
    "authors": ["Tri Dao"],
    "organizations": ["Princeton University"],
    "labs": [],
    "projects": ["flash-attention"]
  },
  "engineering_evidence": {
    "github_repos": ["Dao-AILab/flash-attention"],
    "verified": true
  }
}
```

原有 `relevance_score`、`base_relevance_score`、`trusted_relevance_boost`、`trusted_author_matches`、`trusted_institution_matches` 保留兼容；质量分不覆盖模型 `relevance_score`。

---

## 8. 配置建议

```env
# 触发质量排序/过滤模块
QUALITY_RANKING_ENABLED=1

# Registry 目录与规则版本
QUALITY_RANKING_REGISTRY_DIR=registries
QUALITY_RANKING_RULE_VERSION=v1

# 缺失数据处理
QUALITY_RANKING_MIN_COVERAGE=0.55

# 身份核验与 curated 强过滤
QUALITY_IDENTITY_RESOLUTION_ENABLED=1
QUALITY_IDENTITY_SOURCE=openalex_work
QUALITY_REQUIRE_VERIFIED_IDENTITY=1
QUALITY_CURATED_ONLY=1
QUALITY_REQUIRE_TOP_ORG_OR_VERIFIED_AUTHOR=1

# 探索池单独开关，默认关闭（不混入主列表）
QUALITY_DISCOVERY_ENABLED=0
QUALITY_DISCOVERY_RATIO=0.15

# 排序阈值（仅在 identity_verified 且 curated 后生效）
QUALITY_RANKING_MIN_SCORE=60

# 仅当 Stage B LLM 质量评审启用时需要
QUALITY_RANKING_LLM_ENABLED=0  # 先默认关闭，避免额外成本

# Semantic Scholar 身份补充（独立 enricher 进程，不阻塞主链路）
IDENTITY_ENRICHER_ENABLED=1
IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED=1
SEMANTIC_SCHOLAR_MIN_INTERVAL_MS=3000
SEMANTIC_SCHOLAR_MAX_ATTEMPTS=3
```

将 `RETENTION_DAYS=365` 与 `CLEANUP_DRY_RUN` 保持独立，不在本方案中自动切换 live 清理。

---

## 9. 实施阶段与验收

### 阶段 0：冻结与备份（当前）
- 所有 timer 已 paused；`arxiv-api`/`arxiv-web` 保持 active。
- 9,622 个 May PENDING job 保留。
- 启动实现前再次备份 `var/store.sqlite3`，记录磁盘余量（当前约 1.3G）。

### 阶段 1：Registry v1
- 扩展 OpenAlex trusted entities，并加入 2025 顶会 seed（focus venues：OSDI/SOSP/EuroSys/ASPLOS/ISCA/MICRO/HPCA/MLSys/NSDI/ATC/SC/PPoPP/CGO/PLDI/NeurIPS/ICML/ICLR/ACL/EMNLP；按 first/last author、>=2 篇论文和 Project Registry 分层）。
- 自动抓取 GitHub 种子项目 contributors/maintainers → Project Registry。
- 生成 Organization / University / Lab Registry（从 2025 顶会 authorships.institutions + 显式大厂/高校/实验室清单 + 项目 owners）。
- 输出 seed 的批量校验报告：author ID 去重/歧义、venue 来源、年份、机构 ID、project contributor 映射；2025 seed 不允许直接按姓名进入 curated。
- 消歧/重名策略和 snapshot id；建立 `ambiguous_author_name` 名单（包括 `Wei-Ming Chen`）。
- 实现 OpenAlex Work DOI/arXiv 精确身份解析缓存（标题核验、author.id、institution.id、raw affiliation）。
- 设计并实现独立的 `identity_enricher` 队列/进程：Semantic Scholar 只作为异步补充 provider，带独立限速/退避/缓存/熔断，不阻塞 API、consumer、publisher。
- 验收：Wei-Ming Chen 等同名条目不进入 curated；对 May 9,666 篇输出精确身份核验 dry-run，统计 resolved / unverified / ambiguous / conflict；人工抽查 50 个匹配；S2 持续 429 时主链路仍正常完成且未核验结果不被误标为 verified。

### 阶段 2：评分引擎
- 独立 `quality/ranking` 模块与纯函数测试。
- 实现 7 维度、权重、coverage、tags；
- 缺信息输出 `unknown`，不调用 LLM 猜实验；
- 可选 Stage B LLM 先关闭，用现有 payload + 规则计算工程/可复现/venue；工程创新/实验可信度暂 unknown，或经用户批准后小批量试评。

### 阶段 3：May 回填筛选试跑
- Dry-run 统计候选数量、匹配分布、预算；
- 用户审阅后才决定是否 consume 哪些候选及是否启用额外 LLM；
- 不删除非候选论文元数据。

### 阶段 4：发布与 UI
- JSONL 输出质量分、identity_resolution、curated、org/lab/author/project 标签与匹配来源；
- 默认页面只展示 curated；探索池仅显式开启后单独显示；
- UI 筛选 chip：大机构/大公司、高校/实验室、知名作者、可信项目/工程成果；探索标签默认不混入；
- 保持 plaintext 发布，不做 digest cutover；
- 更新 `docs/GUIDE*.md` 和相关测试。

### 阶段 5：按月回填 June–December
- 复用阶段 3 的筛选流程按月执行；
- 每批前备份、跑 dry-run、检查磁盘/LLM 预算，再决定是否扩大；
- 暂不自动把全量 9,622 任务直接送 LLM。

---

## 10. 已确定策略与剩余风险

1. **重名/同名作者（已采用方案）**
   - 姓名只做候选召回，不作为最终身份；用 OpenAlex Work 的 DOI/arXiv 精确 Work、标题核验、`author.id` 消歧。
   - `Wei-Ming Chen` 等 ambiguous 姓名不得进入 curated；只有精确 author.id 命中 Registry 才可信。
   - 剩余风险：部分新论文 OpenAlex 尚未索引或缺少 institutions；这类论文输出 `identity_unverified`，默认排除出 curated，不冒险猜测。

2. **机构和实验室归属（已采用方案）**
   - 只使用论文级 OpenAlex `authorships.institutions` 或 `raw_affiliation_strings` 精确别名；缺失标 unknown。
   - 不用作者 profile 的机构替代论文机构。

3. **“实际工程成果”的界定**
   - V1 接受 GitHub 仓库可访问/非 archived/活动状态、Project Registry 核心贡献者/维护者、摘要/comments 中显式 GitHub URL；
   - 关闭没有公开证据的闭源成果，避免不可验证推断。

4. **探索池**
   - 默认关闭且不混入主列表；不再默认保留 15%–20% 未知来源论文。
   - 如以后开启，独立列表/独立标签展示，不得冒用 curated 标签。

5. **存储与 API 配额**
   - 当前根分区约剩 1.3G；OpenAlex 查询按候选集批量/缓存，不无差别扫全量。
   - 首轮先对 May 回填做 dry-run，确认最终 curated 数量后再恢复 consumer timer。

6. **质量评审 LLM**
   - V1 仍默认关闭质量评审 LLM；工程创新/实验可信度缺失时标 unknown；先用 Rule + Registry + 证据跑通，再决定小批量校准。

## 11. 推荐的最小落地方案（供审阅）

先做 V1，不立即全量 LLM：

1. 冻结 consumer，保留 9,622 PENDING。
2. 生成 Author/Organization/Lab/Project Registry v1（OpenAlex + GitHub 种子项目），并标记同名 ambiguous 作者（含 `Wei-Ming Chen`）。
3. 新增独立 `quality/ranking` 模块及 OpenAlex 论文身份解析缓存，输出 `identity_resolution`、`curated`、`quality_score`、`coverage`、`components`、`tags`、`registry_matches`，不改变 `relevance_score` / `decision`。
4. 对 May 9,666 篇做 metadata 候选召回 + OpenAlex Work 精确身份核验 dry-run，输出 curated 候选、unverified、ambiguous、conflict 数量和预算统计。
5. 只对通过强过滤的 curated 候选运行 consumer LLM 分析；未核验/探索池论文保持 PENDING 不消费。
6. 发布结果默认只展示 curated；探索池单独开关默认关闭。确认效果后再恢复自动化 timer，并按月分批回填。

---

*本文件仅为方案审阅稿，未实施代码、未修改生产配置、未消费 PENDING 任务。*

--- Original Design Draft End ---
