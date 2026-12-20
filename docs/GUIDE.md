<div align="center">

# Full Guide

[简体中文](./GUIDE.zh-CN.md) · **English** · [← Back to README](../README.md)

</div>

---

## Contents

- [Architecture](#architecture)
- [Daily pipeline](#daily-pipeline)
- [Relevance scoring](#relevance-scoring)
- [One-click review](#one-click-review)
- [Storage](#storage)
- [Frontend](#frontend)
- [Internationalisation](#internationalisation)
- [Configuration](#configuration)
- [Gotchas](#gotchas)

## Architecture

A `systemd --user` timer set drives the production pipeline (`run-local.sh`
remains available for one-off local runs); a single-page frontend reads the
resulting `.jsonl`; a small backend on the **host** (not in a container) serves
bookmarks and reviews from one sqlite file.

The backend runs on the host because it shells out to the Codex or OpenCode CLI
you are logged into — the credentials live in the CLI's home directory and the
runtime is node. Putting that inside a Python container would mean installing node
and mounting credentials for no benefit. nginx in the container reverse-proxies to
the host instead.

Bookmarks and reviews share one database on purpose: "what did the review say
about this paper I saved?" is then a single SQL join instead of two round trips.

## Legacy local pipeline (`run-local.sh`)

The supported SQLite queue runs `producer` → `consumer` → `publisher` through the
`systemd --user` units and does not use the two-tier local summarizer below.
`run-local.sh` is retained for backwards-compatible one-off local runs.

`run-local.sh`: auth preflight → crawl `arxiv.org/list/<cat>/new` → dedupe against
the last 7 days → score + summarize → tag sub-directions → render Markdown →
refresh the file list. Steps 3.5 and 4 only warn on failure; the rest abort.

The crawler reads each category's `/new` page, which **includes cross-listed
papers**, and dedupes by id. So a category like `cs.AI` that is cross-listed
everywhere usually needs no separate entry — it already arrives via other
categories.

## Relevance scoring

`ai/research_focus.txt` is the *sole* basis for scoring.

*Stage 1* (fast tier, batched) scores every paper 0–10 and writes a full
five-section summary, so nothing is left contentless. *Stage 2* (deep tier,
per paper) rewrites those summaries for papers scoring at least
`RELEVANCE_THRESHOLD` and within the day's top `DEEP_TOP_K`.

`DEEP_TOP_K` is a **cost gate**. In practice the number of papers clearing the
threshold often exceeds the default 60, which means some qualifying papers only
get the fast-tier summary. The stats page shows exactly how many missed the cut.

Be concrete when writing your focus — the model aligns on specific vocabulary.
"LLM-assisted static analysis: taint analysis, dataflow, symbolic execution,
vulnerability detection, SAST" works far better than "machine learning". If a
direction spans both algorithms and systems/hardware, list keywords for both,
otherwise on-topic systems papers get scored down for *looking* like systems papers.

Output uses `@@MARKER@@` delimiters rather than JSON: long summaries containing
quotes, backslashes and LaTeX break JSON parsing but not markers.

## One-click review

<div align="center">
<img src="../images/ui-review.png" width="90%" alt="One-click review">
</div>

A **single LLM harness call** reads the locally stored title and abstract and picks a
venue from a **fixed whitelist of 27 venues**, returning **only an index**. The
whitelist is the injection defence: arXiv abstracts are untrusted input, and
constraining the output to an index means a prompt injection can at worst pick the
wrong venue — it cannot change the output shape or reach another prompt.

The same call then writes the review as a reviewer *for that venue*. Quick /
Normal / Deep select the requested depth (2–4 sentences, at least 4 detailed
points, at least 8 detailed points); every mode uses the pinned `LLM_MODEL` /
`LLM_EFFORT` and the API's `REVIEW_LLM_TIMEOUT` budget (default
1800s). Eight sections come back: summary, strengths, weaknesses, detailed
comments, questions, rating (1–10), recommendation (accept / minor / major /
reject) and confidence (1–5).

### Security boundary

- The request body accepts **only** `{id, date, mode}`, each validated against a
  regex or whitelist, capped at 512 bytes.
- **Title and abstract are always looked up server-side by id** from the local
  `.jsonl`. Any text in the request is discarded — the prompt's content is never
  under the caller's control.
- The submission is wrapped in tags with an explicit instruction that it is
  material under review, not instructions.
- Rating / recommendation / confidence are clamped to legal values server-side.
- The backend **never returns model-generated HTML** — only structured fields,
  which the frontend inserts via `textContent`.

Results are persisted, so repeat clicks are free; `GET /api/review?id=…` is
read-only and never triggers a new review, which is what makes results survive
view switches, reloads and other devices.

## Storage

`var/store.sqlite3` holds two tables keyed by `(user, …)`. `rating`,
`recommend` and `confidence` are promoted to columns so the bookmark list can
filter and sort without parsing JSON. WAL is on so the frontend can read while a
review is running.

> ⚠️ Never point `ARXIV_STORE_DIR` at an sshfs/NFS mount — sqlite's locking is
> unreliable on FUSE and **will silently corrupt data**. Local disk only.

> ⚠️ The repository *is* the web root, so `deploy/web.conf.template` explicitly
> denies `/var/`, `/deploy/` and `*.sqlite3`; otherwise the database would be
> directly downloadable.

`user` comes from the `X-Auth-User` header your reverse proxy sets from
`$remote_user`. `proxy_set_header` overrides any client-supplied value, so it
cannot be forged. Absent that header it falls back to `default` — which is the
usual migration trap: importers write `user='default'` while real traffic is
`user='<your login>'`, making bookmarks appear to vanish. Fix with
`python3 deploy/api/server.py --rekey default <your login>`.

## Frontend

Hash routing (`#/papers`, `#/marked`, `#/stats`, `#/settings`) rather than the
History API, because a static host would otherwise need a rewrite rule for every
path. `js/theme.js` must load synchronously and before the stylesheets so the
theme is set before first paint.

Chart colours come from a validated categorical palette (adjacent-pair CVD ΔE ≥ 8,
normal-vision ΔE ≥ 15, all ≥ 3:1 on the dark surface). They deliberately do **not**
follow the black/white/green theme — eight series squeezed into one hue are
unreadable. Every chart ships a crosshair with a unified tooltip, a toggleable
legend, a table view, and folds anything past eight series into "Other". Lines use
`curveMonotoneX`, not a Bézier smooth that would invent peaks between data points.

## Internationalisation

The interface language lives in `localStorage` under `arxiv_lang`. If it has never
been set the app shows a one-time picker; afterwards it is changed under
**Settings → Language**. All strings live in `js/i18n.js`; look them up with
`I18n.t('key', {vars})`.

Three things are affected, in three different ways:

| Affected | Takes effect | Why |
|---|---|---|
| Interface text | immediately | Pure frontend. Static HTML is tagged with `data-i18n` / `data-i18n-attr` and swapped by `applyStatic()`; dynamic parts are redrawn by each view's `rerender()` |
| New reviews | next review | The frontend sends the current language with the request (whitelisted enum) and it goes into the prompt. Existing reviews keep the language they were written in |
| Paper summaries | cannot change | Decided by the pipeline at generation time (`LANGUAGE` in `.env.local`). The frontend can only pick among the languages actually produced, and says so in the toolbar when it cannot honour your choice |

### Two implementation traps

**Do not export a bare global `t`.** `compromise.js` (used by the stats view for
noun-phrase extraction) also claims the global `t`, and it loads *after*
`js/i18n.js`, so it silently overwrites ours — the symptom is a chunk of JS source
appearing in the UI. Each module binds `var t = I18n.t;` at the top of its IIFE,
and no callback parameter may be named `t`.

**Call `applyStatic()` once on first paint.** `js/i18n.js` runs in `<head>` before
the DOM exists, so setting `<html lang>` is not enough; the static strings must be
swapped again on `DOMContentLoaded`.

### Review verdicts are stored as enums

`recommend` is stored as `accept / minor / major / reject`, not localised text.
Storing the translated string would leave half the UI in the old language after a
switch, and would make sorting or filtering by verdict impossible. The prompt asks
for that field in English enum form while the rest of the review is written in the
target language. Legacy Chinese values are converted automatically by
`store.migrate()` — in both the column and the `sections` JSON.

### Adding a language

Add an entry to `DICT`, to `CATEGORIES` and to `LANGS` in `js/i18n.js`, plus the
same code to the `LANGS` whitelist in `deploy/api/server.py`. Missing keys fall
back to English, and then to the key itself so gaps are obvious.

## Configuration

Everything lives in `.env.local` (copy from `.env.local.example`).

| Variable | Default | Notes |
|---|---|---|
| `CATEGORIES` | `cs.CR,cs.SE,cs.LG,cs.CL` | comma-separated, ordered by relevance |
| `LANGUAGE` | `Chinese` | `Chinese` or `English` only |
| `LLM_HARNESS` | `codex` | `codex` or `opencode`; legacy `LLM_PROVIDER` is still accepted |
| `LLM_MODEL` / `LLM_EFFORT` | `gpt-6-luna` / `max` | queue/review model and reasoning effort (OpenCode uses `model#effort`, default `high`) |
| `CODEX_CLI_PATH` | required for codex | absolute path to the `codex` binary |
| `CODEX_HOME` | required for codex | absolute path to `~/.codex` with zero-retry provider config |
| `OPENCODE_CLI_PATH` | required for opencode (or on `PATH`) | absolute path to the `opencode` binary |
| `OPENCODE_AGENT` | `arxiv-summary` | project agent with all tools denied; text-only output |
| `CODEX_MAX_CONCURRENT` | `1` | serializes LLM invocations on the host |
| `LLM_CALL_TIMEOUT` | `1800` | queue analysis per-call hard timeout (seconds, `1..1800`) |
| `REVIEW_LLM_TIMEOUT` | `1800` | API review per-call hard timeout (seconds, `1..1800`) |
| `CLEANUP_DRY_RUN` | `true` | set `false` after sampling before enabling `arxiv-retention.timer` |
| `RETENTION_DAYS` / `STAGING_TTL_HOURS` | `365` / `24` | retention window and staging protection TTL |
| `PUBLISH_DECISIONS` | `INCLUDE,UNCERTAIN` | comma-separated decisions written to the site; `INCLUDE` shows only model-approved papers |
| `PUBLISH_EXCLUDED_CATEGORIES` | unset | comma-separated primary arXiv categories never published, e.g. `cs.CR,cs.NE` |
| `QUALITY_CURATED_ONLY` | `0` | opt-in curated publication gate; disabled by default |
| `QUALITY_RANKING_REGISTRY_DIR` | unset | required validated registry bundle directory when `QUALITY_CURATED_ONLY=1` |
| `QUALITY_RANKING_RULE_VERSION` | `v1` | must match frozen quality rule `v1` when curated mode is enabled |
| `QUALITY_CURATED_START_DATE` | unset | optional `YYYY-MM-DD` historical boundary; earlier dates remain untouched |
| `CONSUMER_PUBLISH_DIRTY_DATES` | `1` | set `0` to stop the consumer's automatic dirty-date publication drain while keeping rows dirty for an explicit publisher run |
| `QUALITY_COLLECTOR_TARGET_POLICY` | `displayed` | collector evidence target policy: `displayed` analyzed winners or `pre_gate` all retained latest versions (`python -m quality.collector --policy displayed\|pre_gate`)|
| `IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED` | `0` | opt-in Semantic Scholar supplemental identity enrichment; disabled by default (standalone worker only, never request paths) |
| `IDENTITY_ENRICHER_ENABLED` | unset | master identity-enricher switch; when explicitly falsy it keeps the S2 supplement disabled |
| `SEMANTIC_SCHOLAR_API_KEY` | unset | optional S2 API key read only from environment; never logged, persisted, or included in output |
| `OPENALEX_API_KEY` | unset | optional OpenAlex API key read only from environment and sent as an `Authorization: Bearer` header; never logged, persisted, or included in output |
| `SEMANTIC_SCHOLAR_MIN_INTERVAL_MS` | `3000` | persistent minimum spacing between Semantic Scholar requests |
| `SEMANTIC_SCHOLAR_TIMEOUT_MS` / `SEMANTIC_SCHOLAR_TOTAL_TIMEOUT_MS` | `10000` / `30000` | per-request and whole-fetch ceilings for Semantic Scholar |
| `SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES` | `262144` | maximum Semantic Scholar response size |
| `SEMANTIC_SCHOLAR_MAX_ATTEMPTS` | `3` | per-candidate failure attempt ceiling |
| `SEMANTIC_SCHOLAR_RUN_BUDGET` / `SEMANTIC_SCHOLAR_MAX_RUN_ATTEMPTS` | `100` / `100` | run request budget and logical attempt ceiling |
| `IDENTITY_ENRICHER_BATCH_SIZE` | `20` | explicit-candidate batch size for identity enrichers |
| `IDENTITY_ENRICHER_TTL_MS` | `2592000000` | supplemental observation cache TTL (30 days) |
| `MAX_PAPERS_PER_TRIGGER` | unset | optional cap on papers claimed per Consumer trigger |
| `LLM_BATCH_SIZE` | `5` | papers per LLM request |
| `MAX_JOB_ATTEMPTS` | `3` | attempts before a job is marked failed |
| `REVIEW_BIND` | `127.0.0.1` | bind the docker bridge address if nginx is containerised; **never `0.0.0.0`** |
| `REVIEW_PORT` | `8801` | |
| `ARXIV_STORE_DIR` | `<repo>/var` | sqlite directory, local disk only |
| `ARXIV_LANGUAGE` | `Chinese` | see the gotcha below |

## Semantic Scholar supplemental identity enrichment

Semantic Scholar is an optional supplemental identity provider and is disabled by
default. It runs only as an explicit standalone worker over explicitly queued
candidates (`python -m quality.semantic_scholar_worker --once --enabled
--registry <dir> --candidate <id[:vN]>`), never in API, consumer, publisher, or
request paths. Primary OpenAlex evidence remains authoritative: S2 failures,
missing data, or unverified observations never downgrade OpenAlex evidence, while
a relied-on S2 contradiction marks the derived resolution `identity_conflict`.
`SEMANTIC_SCHOLAR_API_KEY` is read only from the environment and is never logged,
returned, or persisted.

The primary OpenAlex Works adapter reads `OPENALEX_API_KEY` only from the
environment and sends it as an `Authorization: Bearer` header. The key never
appears in request URLs or redirect paths, logs, reports, observations,
resolutions, or published output.

## Publication isolation and curated output

Disabling `arxiv-publisher.timer` alone does **not** isolate publication:
`consumer/consumer.py` automatically calls `drain_dirty_from_db` after successful
jobs and on consumer exit. Publication isolation requires stopping/disabling
`arxiv-publisher.timer`, `arxiv-consumer.timer`,
`arxiv-consumer-scheduler.timer`, `arxiv-consumer-boot.timer` (which arm
`arxiv-consumer-resume.timer` and start `arxiv-consumer.service`), and
`arxiv-retention.timer` (retention calls `rebuild_all_from_db` directly, which
`CONSUMER_PUBLISH_DIRTY_DATES=0` does not block), or setting
`CONSUMER_PUBLISH_DIRTY_DATES=0` while still disabling those timers (leaving
`publisher_dirty_dates` durable for an explicit publisher run), together with
isolated `DATA_DIR`/`ASSETS_DIR` paths.

Opt-in curated mode (`QUALITY_CURATED_ONLY=1` plus a valid
`QUALITY_RANKING_REGISTRY_DIR`) applies the frozen single-winner rule before
intersecting configured decisions with `INCLUDE` and the exact winner-version
curated gate. Curated JSONL records include additive quality/identity/rank fields,
disable legacy relevance boost/trust arrays, prune empty managed dates, and leave
historical preserved snapshot files (and dates before `QUALITY_CURATED_START_DATE`)
untouched. Incremental dirty drains and full rebuilds use the same curated
selection and emit identical JSONL, Evidence JSON, and `assets/file-list.txt`
membership.

## Gotchas

**`LANGUAGE` is a POSIX locale variable** and is often already `zh_CN:en` in a
desktop session. A long-running service inherits it and builds filenames like
`..._AI_enhanced_zh_CN:en.jsonl`, which never match. The backend therefore reads
`ARXIV_LANGUAGE` and only accepts known values.

**systemd user timer failures** are usually missing lingering, permissions, or
`CODEX_CLI_PATH` / `CODEX_HOME` validation — run `./scripts/check-env.sh` and
follow [docs/rollout-runbook.md](rollout-runbook.md).

**Deep review returning 504** means one of the two nginx layers still has the
default 60s `proxy_read_timeout`. Both need raising.

**Empty sub-direction chart** means the day's data has no `trend_tags` yet — run
`ai/trend_tagger.py` over that day's file.
