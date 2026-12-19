# Quality Scoring and Projection v1 — Frozen Contract

Status: frozen v1 specification. Rule version: `v1`.

This contract defines the pure quality scoring and projection layer. It never
modifies semantic `decision` or stored `relevance`, never changes the
single-winner publication selection rule, and never uses score or coverage as
eligibility gates.

## 1. Weight table

| Component | Weight | Data source |
|---|---:|---|
| `relevance` | 25 | selected analysis result relevance `0..10` |
| `engineering_innovation` | 20 | Stage B quality review (disabled in v1) |
| `experiment_credibility` | 15 | Stage B quality review (disabled in v1) |
| `author_track_record` | 15 | verified registry authors/contributors |
| `organization_lab` | 10 | verified paper-level lab/organization |
| `code_reproducibility` | 10 | verified/declared registry project repositories |
| `venue` | 5 | controlled venue/year acceptance evidence |
| **Total** | **100** | |

Weights are fixed and must sum to 100.

## 2. Component states and normalization

Each component is `known`, `inferred`, or `unknown`.

- `known`: value is finite in `[0, 1]`; effective value = value.
- `inferred`: base value is finite in `[0, 1]`; effective value =
  `min(value, 0.5) * 0.5`. Inferred components are **not** known coverage.
- `unknown`: value is absent; effective value = `0`.

Normalized component values:

| Component | Rule |
|---|---|
| `relevance` | Valid finite numeric relevance clamped to `[0, 10]` then divided by `10` -> `known`. Missing, non-numeric, boolean, NaN, or Infinity -> `unknown`. Out-of-range finite values are clamped. |
| `engineering_innovation` | Always `unknown` while Stage B is disabled. |
| `experiment_credibility` | Always `unknown` while Stage B is disabled. |
| `author_track_record` | Max over deduplicated verified authors/contributors: Tier A verified author or project core contributor = `1.0`; Tier B verified author = `0.4`; otherwise `unknown`. No additive stacking. |
| `organization_lab` | Any verified lab = `1.0`; otherwise any verified organization/university = `0.8`; scored once at max; otherwise `unknown`. |
| `code_reproducibility` | Verified accessible non-archived registry repository = `1.0` (`known`); verified accessible archived = `0.25` (`known`); verified inaccessible = `0.0` (`known`); declared-but-unobserved URL matched to a registry project = base `0.5` (`inferred`, effective `0.25`). Repository evidence must supply an explicit boolean `verified` flag. Multiple repositories use max base value (known wins ties). A declared-only inference is ignored for a project that has any verified repository observation. |
| `venue` | Controlled registry venue/year acceptance from the checked-in bounded `quality/venues_v1.json` table with exact venue id and year membership, `controlled=true`, `verified=true`, and basis in `comments`, `journal_ref`, or `doi_acceptance` = `1.0` (`known`), otherwise `unknown`. `doi` / `doi_only` never counts. |

Stage B inputs are rejected while Stage B is disabled; projected Stage B
components remain `unknown` and are excluded from coverage but stay in the
weight table.

## 3. Score, coverage, rounding

- `quality_score = round_half_up(sum(weight_i * effective_i), 2)`
- `quality_coverage = sum(weight_i for known components) / 100`
- Rounding uses decimal half-up (`0.005` -> `0.01`) from the input decimal text
  through normalization, weighting, and final quantization, and never emits
  NaN or Infinity.
- Unknown components contribute zero and are never renormalized upward.

## 4. Evidence cutoff

`evidence_cutoff_ms` is an inclusive as-of upper bound for explicit repository
and venue evidence: evidence with missing `observed_at` or `observed_at >
evidence_cutoff_ms` is excluded when a cutoff is pinned. Identity evidence is
already pinned by the identity resolution fingerprint and its own cutoff.
Changing the cutoff changes the projection input fingerprint.

## 5. Fingerprint

The input fingerprint is a canonical SHA-256 digest over:

- quality rule version and registry snapshot id;
- bounded venue table version and digest;
- evidence cutoff;
- winner `(arxiv_id, version, analysis_profile, analysis_revision)`;
- semantic decision and sanitized relevance input;
- identity resolution fingerprint/status when supplied;
- canonical explicit repository and venue evidence (including those excluded
  by cutoff, deduplicated and order-invariant);
- all component explanations (`ComponentScore.to_dict()`: state, value,
  effective value, contribution, weight, known, source, matched, reason).

Identity-derived author/contributor/affiliation components consume matches
only when the resolution is `identity_verified`, `verified_exact`, and
conflict-free, and its `evidence_cutoff_ms` exactly equals the projection
cutoff including nullability; otherwise components are `unknown` with an
explicit reason and no trusted matches/tags. Missing/blank profile or revision,
invalid arxiv/version, mismatched identity paper/version/registry/cutoff,
malformed component inputs, duplicate component names, unknown component
names, and stage-B guesses are rejected.

## 6. Golden values

| Case | Score | Coverage |
|---|---:|---:|
| All seven known values `1.0` | `100.00` | `1.0000` |
| All unknown | `0.00` | `0.0000` |
| Relevance-only `1.0` | `25.00` | `0.2500` |
| Relevance `.9`, author `1.0`, org `.8`, code `1.0`, venue `1.0`, Stage B unknown | `60.50` | `0.6500` |

The all-known golden validates the complete formula through the core
component scorer with hypothetical known Stage B inputs. Production projection
always leaves Stage B `unknown` while disabled and rejects supplied Stage B
values, so projected coverage remains capped at `0.65`.

## 7. Tags

Tags are computed deterministically and sorted alphabetically:

- `verified_author`: author component known.
- `trusted_author`: author component known with value `1.0`.
- `verified_organization`: organization/lab component known.
- `verified_lab`: organization/lab component known with value `1.0`.
- `verified_repo`: code component known.
- `declared_repo`: code component inferred.
- `verified_venue`: venue component known.
- `abstract_only`: both Stage B components unknown.
- `inferred_evidence`: any component is inferred.

## 8. Ordering and display thresholds

Default sort order (descending score, descending coverage, descending original
finite semantic relevance with missing relevance last, ascending arXiv id):

`(quality_score DESC, quality_coverage DESC, relevance_input DESC NULLS LAST, arxiv_id ASC)`

Optional display thresholds (`min_score`, `min_coverage`) are inclusive and
default to disabled (`None`). They filter display only; they never alter
scores, eligibility, authorization, or curated publication decisions.
