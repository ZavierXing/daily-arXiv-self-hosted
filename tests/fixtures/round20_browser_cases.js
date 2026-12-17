'use strict';
const assert = require('assert');
const crypto = require('crypto');
const { createHarness } = require('./round19_page_harness.js');

const DATE = '2026-12-05';
const DATE_A = '2026-12-03';
const DATE_B = '2026-12-04';
const sha = (b) => crypto.createHash('sha256').update(Buffer.from(b)).digest('hex');
const utf8 = (s) => Buffer.from(String(s), 'utf8');

function row(id, title, opts) {
  opts = opts || {};
  const record = {
    id, version: opts.version === undefined ? 1 : opts.version,
    displayed_version: opts.version === undefined ? 1 : opts.version,
    title, summary: opts.summary || ('summary ' + title),
    authors: opts.authors || ['Alice'], categories: opts.categories || ['cs.LG'],
    primary_category: (opts.categories || ['cs.LG'])[0],
    abs: opts.abs || ('https://arxiv.org/abs/' + id),
    pdf: opts.pdf || ('https://arxiv.org/pdf/' + id),
    AI: { tldr: opts.tldr || ('tldr ' + title), motivation: 'm', method: 'me', result: 'r', conclusion: 'c' },
    relevance_score: opts.relevance === undefined ? 9 : opts.relevance,
    relevance_reason: 'reason', topic: 'systems',
    content_tags: opts.tags || ['LLM'], deep: false, trend_tags: []
  };
  if (opts.noVersion) { delete record.version; delete record.displayed_version; }
  if (opts.inlineEvidence) record.evidence = opts.inlineEvidence;
  return record;
}
function jsonl(rows) { return rows.map(r => JSON.stringify(r)).join('\n') + (rows.length ? '\n' : ''); }
function cit(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  const count = opts.count === undefined ? 0 : opts.count;
  const observedAt = opts.observed_at === undefined ? now - 1000 : opts.observed_at;
  const deadline = opts.freshness_deadline === undefined ? now + 86400000 : opts.freshness_deadline;
  const history = (opts.history || []).slice();
  if (opts.base && (opts.state === undefined || opts.state === 'current') &&
      opts.current !== false && typeof count === 'number' &&
      !history.some(h => h && h.returned_arxiv_id === opts.base &&
        h.count === count && h.observed_at === observedAt)) {
    history.push({
      scope: 'paper', count, observed_at: observedAt,
      freshness_deadline: deadline, source: 'semantic_scholar',
      returned_arxiv_id: opts.base
    });
  }
  return {
    scope: 'paper', source: 'semantic_scholar', state: opts.state || 'current',
    current: opts.current === undefined ? true : opts.current,
    count, observed_at: observedAt, freshness_deadline: deadline,
    unavailable_reason: opts.reason === undefined ? null : opts.reason,
    reason: opts.reason === undefined ? null : opts.reason,
    history, latest_attempt: null
  };
}
function pub(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  return {
    scope: opts.scope === undefined ? 'version' : opts.scope,
    version: opts.version === undefined ? 1 : opts.version,
    source: opts.source === undefined ? 'arxiv' : opts.source,
    provenance: 'arxiv_recorded_author_supplied', identity_provenance: 'verified_exact',
    state: opts.state || 'current', current: opts.current === undefined ? true : opts.current,
    observed_at: opts.observed_at === undefined ? now - 1000 : opts.observed_at,
    freshness_deadline: opts.freshness_deadline === undefined ? now + 86400000 : opts.freshness_deadline,
    unavailable_reason: opts.reason === undefined ? null : opts.reason,
    comments: opts.comments === undefined ? null : opts.comments,
    journal_ref: opts.journal_ref === undefined ? null : opts.journal_ref,
    doi: opts.doi === undefined ? null : opts.doi,
    history: opts.history || []
  };
}
function repoEntry(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  const observed = opts.observed_at === undefined ? now - 1000 : opts.observed_at;
  return {
    scope: opts.scope === undefined ? 'version' : opts.scope,
    facts_scope: opts.facts_scope === undefined ? 'repository' : opts.facts_scope,
    source: opts.source === undefined ? 'github' : opts.source,
    version: opts.version === undefined ? 1 : opts.version,
    repo_key: opts.repo_key === undefined ? 'org/good' : opts.repo_key,
    declared_url: opts.declared_url === undefined ? 'https://github.com/Org/Good' : opts.declared_url,
    declaration_state: opts.declaration_state === undefined ? 'current' : opts.declaration_state,
    declaration_provenance: opts.declaration_provenance === undefined ? 'verified_exact' : opts.declaration_provenance,
    state: opts.state || 'current', current: opts.current === undefined ? true : opts.current,
    accessible: opts.accessible === undefined ? true : opts.accessible,
    archived: opts.archived === true,
    stars: opts.stars === undefined ? 11 : opts.stars,
    forks: opts.forks === undefined ? 2 : opts.forks,
    pushed_at: opts.pushed_at === undefined ? '2026-12-01T12:00:00Z' : opts.pushed_at,
    observed_at: observed,
    freshness_deadline: opts.freshness_deadline === undefined ? now + 86400000 : opts.freshness_deadline,
    declaration_observed_at: opts.declaration_observed_at === undefined ? observed : opts.declaration_observed_at,
    declaration_freshness_deadline: opts.declaration_freshness_deadline === undefined ? now + 86400000 : opts.declaration_freshness_deadline,
    unavailable_reason: opts.reason === undefined ? null : opts.reason,
    history: opts.history || [],
    declaration_history: opts.declaration_history || []
  };
}
function versionEntry(base, version, opts) {
  opts = opts || {};
  return {
    key: base + '@' + version, arxiv_id: base, paper_id: base, version,
    scope: 'version',
    recorded_publication: opts.publication === undefined ? pub({ version }) : opts.publication,
    repositories: opts.repositories === undefined ? [] : opts.repositories,
    repository_status: opts.repository_status === undefined
      ? { scope: 'version', source: 'github', version, state: 'unavailable', current: false, unavailable_reason: 'no_declared_repository', history: [] }
      : opts.repository_status
  };
}
function descriptor(locale, source, base, opts) {
  opts = opts || {};
  return {
    locale, source, arxiv_id: base, id: opts.rawId || base,
    version: opts.version === undefined ? null : opts.version,
    displayed_version: opts.version === undefined ? null : opts.version,
    version_key: opts.versionKey === undefined ? null : opts.versionKey,
    version_available: opts.versionAvailable === true,
    version_unavailable_reason: opts.versionUnavailableReason === undefined ? null : opts.versionUnavailableReason,
    citations: opts.citations || null,
    version_evidence: opts.versionEvidence || null
  };
}
function evidence(date, spec) {
  spec = spec || {};
  return {
    schema_version: 1, rule_version: 1, rule_name: 'eligibility_v1', as_of: Date.now(), date,
    citations: spec.citations || {}, versions: spec.versions || {},
    version_evidence: spec.versions || {}, members: spec.members || {},
    locales: spec.locales || {}, locale_rows: spec.locale_rows || {}, counts: {}
  };
}
function digestManifest(entries) { return JSON.stringify({ schema_version: 1, dates: entries }); }
function makeDigestBundle(date, summaries, evidenceTextOrNull, opts) {
  opts = opts || {};
  const files = {};
  const entries = {};
  const summaryEntries = {};
  for (const locale of Object.keys(summaries)) {
    const bytes = summaries[locale];
    const digest = sha(utf8(bytes));
    summaryEntries[locale] = { digest, provenance: locale === 'Chinese' ? 'preserved_snapshot' : 'db_published' };
    files['data/objects/' + digest] = bytes;
  }
  const entry = { summaries: summaryEntries };
  if (evidenceTextOrNull !== null && evidenceTextOrNull !== undefined) {
    const ed = opts.evidenceDigestOverride || sha(utf8(evidenceTextOrNull));
    entry.evidence_digest = ed;
    if (!opts.omitEvidenceObject) files['data/objects/' + ed] = evidenceTextOrNull;
  }
  if (opts.entryExtra) Object.assign(entry, opts.entryExtra);
  entries[date] = entry;
  files['assets/file-list.txt'] = digestManifest(entries);
  return { files, entries, entry };
}
function mergeFiles(target, source) { Object.assign(target, source); return target; }
async function boot(opts) {
  opts = Object.assign({}, opts);
  if (!opts.hash) opts.hash = '#/' + (opts.route || 'papers');
  const h = createHarness(opts);
  h.fireDOMContentLoaded();
  await h.waitFor(() => h.sandbox.Router && h.sandbox.Router.current === (opts.route || 'papers'));
  await new Promise(r => setTimeout(r, 35));
  return h;
}
async function waitText(h, needle, timeout) {
  await h.waitFor(() => h.doc.body.textContent.includes(needle), timeout || 3000);
}
function cardTitles(h) {
  return h.doc.getElementById('paperContainer').querySelectorAll('.paper-card')
    .map(c => c.querySelector('.paper-card-title').textContent);
}
function cardByTitle(h, title) {
  return h.doc.getElementById('paperContainer').querySelectorAll('.paper-card')
    .find(c => c.querySelector('.paper-card-title').textContent === title) || null;
}
function badgesOf(card) {
  return card.querySelectorAll('.evidence-badge').map(b => b.getAttribute('data-evidence-badge'));
}
async function openDetail(h, title) {
  const card = cardByTitle(h, title);
  assert.ok(card, 'card missing: ' + title);
  card.click();
  await new Promise(r => setTimeout(r, 5));
  return h.doc.getElementById('evidenceDetail');
}
function closeModal(h) { h.doc.getElementById('closeModal').click(); }
function filterChip(h, key) { return h.doc.querySelector('[data-evidence-filter="' + key + '"]'); }
function clickFilter(h, key) { filterChip(h, key).click(); }
async function clickCard(h, title) {
  const card = cardByTitle(h, title);
  assert.ok(card, 'card missing: ' + title);
  card.click();
  await new Promise(r => setTimeout(r, 5));
}

async function testInlineEvidenceBypass() {
  const base = '2612.72001';
  for (const locale of ['English', 'Chinese']) {
    for (const mode of ['mismatch', 'absent', 'empty']) {
      const title = locale === 'English' ? 'Inline EN Paper' : '内联中文论文';
      const inlineEvidence = {
        citations: { [base]: cit({ count: 888 }) },
        versions: {
          [base + '@1']: versionEntry(base, 1, {
            publication: pub({ comments: 'Inline Publication Claim' }),
            repositories: [repoEntry({})]
          })
        }
      };
      const summaryRow = locale === 'English'
        ? row(base, title, { relevance: 9, tags: ['LLM'], version: 1, inlineEvidence })
        : row(base, title, { relevance: 9, tags: ['LLM'], inlineEvidence, noVersion: true });
      const summaryText = jsonl([summaryRow]);
      const files = {};
      const entry = {
        summaries: {
          [locale]: {
            digest: sha(utf8(summaryText)),
            provenance: locale === 'Chinese' ? 'preserved_snapshot' : 'db_published'
          }
        }
      };
      files['data/objects/' + sha(utf8(summaryText))] = summaryText;
      let expectedReason;
      if (mode === 'mismatch') {
        const wrongDigest = 'b'.repeat(64);
        entry.evidence_digest = wrongDigest;
        files['data/objects/' + wrongDigest] = '{"schema_version":1,"members":{},"wrong":true}\n';
        expectedReason = locale === 'English' ? 'failed digest verification' : '未通过摘要校验';
      } else if (mode === 'absent') {
        expectedReason = locale === 'English' ? 'no evidence file was published' : '未发布证据文件';
      } else {
        const emptySidecar = JSON.stringify(evidence(DATE, {
          citations: {}, versions: {}, members: {}, locales: {}, locale_rows: {}
        })) + '\n';
        const ed = sha(utf8(emptySidecar));
        entry.evidence_digest = ed;
        files['data/objects/' + ed] = emptySidecar;
        expectedReason = locale === 'English' ? 'has not been checked yet' : '尚未检查';
      }
      files['assets/file-list.txt'] = digestManifest({ [DATE]: entry });
      const h = await boot({
        files, language: locale,
        localStorage: { arxiv_lang: locale === 'Chinese' ? 'zh-CN' : 'en' }
      });
      await waitText(h, title);
      assert.deepStrictEqual(cardTitles(h), [title], `${locale}/${mode} title`);
      assert.strictEqual(cardByTitle(h, title).querySelectorAll('.evidence-badge').length, 0,
        `${locale}/${mode} no inline badges`);
      assert.ok(cardByTitle(h, title).textContent.includes('9/10'), `${locale}/${mode} relevance kept`);
      assert.ok(!h.doc.body.textContent.includes('888'), `${locale}/${mode} inline count hidden`);
      clickFilter(h, 'citations');
      assert.strictEqual(cardTitles(h).length, 0, `${locale}/${mode} excluded from citations filter`);
      clickFilter(h, 'citations');
      const detail = await openDetail(h, title);
      assert.ok(detail.textContent.includes(expectedReason), `${locale}/${mode}: ${detail.textContent}`);
      assert.ok(!detail.textContent.includes('888'));
      assert.ok(!detail.textContent.includes('Inline Publication'));
      assert.strictEqual(detail.querySelector('a'), null);
    }
  }
}

async function testNestedClaimValidation() {
  const now = Date.now();
  const papers = [
    { base: '2612.72101', title: 'Pub Wrong Version', rel: 9 },
    { base: '2612.72102', title: 'Pub Wrong Scope Source', rel: 8 },
    { base: '2612.72103', title: 'Pub Missing Observation', rel: 7 },
    { base: '2612.72104', title: 'Pub No Supporting Field', rel: 6 },
    { base: '2612.72105', title: 'Repo Bad Declaration Deadline', rel: 5 },
    { base: '2612.72106', title: 'Repo Mismatched URL', rel: 4 },
    { base: '2612.72107', title: 'Repo Removed Declaration', rel: 3 },
    { base: '2612.72108', title: 'Repo Wrong Nested Version', rel: 2 },
    { base: '2612.72109', title: 'Valid Control Evidence', rel: 1 }
  ];
  const rows = papers.map(p => row(p.base, p.title, { relevance: p.rel }));
  const citations = {};
  const versions = {};
  for (const p of papers) {
    citations[p.base] = cit({ now, count: 4, base: p.base });
    versions[p.base + '@1'] = versionEntry(p.base, 1, { publication: pub({ now, comments: 'Default ' + p.title }), repositories: [] });
  }
  // A: nested publication version 2 inside @1 envelope; repo valid.
  versions['2612.72101@1'] = versionEntry('2612.72101', 1, {
    publication: pub({ now, version: 2, comments: 'Wrong V2 Journal', journal_ref: 'Wrong V2 Ref' }),
    repositories: [repoEntry({ now, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good' })]
  });
  // B: wrong nested source/scope.
  versions['2612.72102@1'] = versionEntry('2612.72102', 1, {
    publication: pub({ now, scope: 'paper', source: 'semantic_scholar', comments: 'Wrong Scope Claim' }),
    repositories: []
  });
  // C: missing observation date.
  versions['2612.72103@1'] = versionEntry('2612.72103', 1, {
    publication: pub({ now, comments: 'Missing Obs Claim', observed_at: null }),
    repositories: []
  });
  // D: current publication with no supported field.
  versions['2612.72104@1'] = versionEntry('2612.72104', 1, {
    publication: pub({ now, comments: null, journal_ref: null, doi: null }),
    repositories: []
  });
  // E: malformed declaration deadline; valid publication and history.
  versions['2612.72105@1'] = versionEntry('2612.72105', 1, {
    publication: pub({ now, comments: 'Valid Publication E' }),
    repositories: [repoEntry({
      now, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good',
      declaration_freshness_deadline: 'not-a-number',
      history: [{ scope: 'version', observed_at: now - 50000, freshness_deadline: now - 10000, source: 'github', facts_scope: 'repository', fact_provenance: 'verified_exact', archived: false, stars: 7, forks: 2, pushed_at: '2026-10-01T00:00:00Z' }]
    })]
  });
  // F: mismatched repository URL/key.
  versions['2612.72106@1'] = versionEntry('2612.72106', 1, {
    publication: pub({ now, comments: 'Valid Publication F' }),
    repositories: [repoEntry({ now, repo_key: 'org/good', declared_url: 'https://github.com/Different/Repo' })]
  });
  // G: removed declaration.
  versions['2612.72107@1'] = versionEntry('2612.72107', 1, {
    publication: pub({ now, comments: 'Valid Publication G' }),
    repositories: [repoEntry({
      now, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good',
      declaration_state: 'removed', current: false, accessible: false,
      reason: 'declaration_removed',
      declaration_history: [{ repo_key: 'org/good', declared_url: 'https://github.com/Org/Good', started_at: now - 90000, ended_at: now - 20000, active: false }]
    })]
  });
  // H: nested repository version contradiction inside @1 envelope.
  versions['2612.72108@1'] = versionEntry('2612.72108', 1, {
    publication: pub({ now, comments: 'Valid Publication H' }),
    repositories: [repoEntry({ now, version: 2, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good' })]
  });
  // I: valid control.
  versions['2612.72109@1'] = versionEntry('2612.72109', 1, {
    publication: pub({ now, comments: 'Valid Control Pub', journal_ref: 'Valid Journal' }),
    repositories: [repoEntry({ now, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good' })]
  });
  const evText = JSON.stringify(evidence(DATE, {
    citations, versions,
    members: Object.fromEntries(papers.map(p => [p.base, { citations: citations[p.base] }]))
  })) + '\n';
  const built = makeDigestBundle(DATE, { English: jsonl(rows) }, evText);
  const h = await boot({ files: built.files, language: 'English' });
  await waitText(h, 'Valid Control Evidence');
  assert.deepStrictEqual(cardTitles(h), papers.map(p => p.title).sort((a, b) =>
    papers.find(p => p.title === b).rel - papers.find(p => p.title === a).rel));
  const expectedBadges = {
    'Pub Wrong Version': ['citations', 'repository'],
    'Pub Wrong Scope Source': ['citations'],
    'Pub Missing Observation': ['citations'],
    'Pub No Supporting Field': ['citations'],
    'Repo Bad Declaration Deadline': ['citations', 'publication'],
    'Repo Mismatched URL': ['citations', 'publication'],
    'Repo Removed Declaration': ['citations', 'publication'],
    'Repo Wrong Nested Version': ['citations', 'publication'],
    'Valid Control Evidence': ['citations', 'repository', 'publication']
  };
  for (const title of Object.keys(expectedBadges)) {
    assert.deepStrictEqual(badgesOf(cardByTitle(h, title)), expectedBadges[title], title + ' badges');
  }
  // Filters use the same accepted facts.
  clickFilter(h, 'citations');
  assert.strictEqual(cardTitles(h).length, 9);
  clickFilter(h, 'citations');
  clickFilter(h, 'repository');
  assert.deepStrictEqual(cardTitles(h), ['Pub Wrong Version', 'Valid Control Evidence']);
  clickFilter(h, 'repository');
  clickFilter(h, 'publication');
  assert.deepStrictEqual(cardTitles(h), [
    'Repo Bad Declaration Deadline', 'Repo Mismatched URL', 'Repo Removed Declaration',
    'Repo Wrong Nested Version', 'Valid Control Evidence'
  ]);
  clickFilter(h, 'publication');

  let detail = await openDetail(h, 'Pub Wrong Version');
  assert.ok(detail.textContent.includes('Verified citation count: 4'));
  assert.ok(!detail.textContent.includes('Wrong V2 Journal'));
  assert.ok(!detail.textContent.includes('Wrong V2 Ref'));
  assert.strictEqual(detail.querySelector('a').getAttribute('href'), 'https://github.com/Org/Good');
  closeModal(h);

  detail = await openDetail(h, 'Pub Wrong Scope Source');
  assert.ok(!detail.textContent.includes('Wrong Scope Claim'));
  assert.strictEqual(detail.querySelector('a'), null);
  closeModal(h);

  detail = await openDetail(h, 'Pub Missing Observation');
  assert.ok(!detail.textContent.includes('Missing Obs Claim'));
  assert.ok(detail.textContent.includes('no accepted observation is stored'));
  closeModal(h);

  detail = await openDetail(h, 'Pub No Supporting Field');
  assert.ok(detail.textContent.includes('no recorded publication information'));
  closeModal(h);

  detail = await openDetail(h, 'Repo Bad Declaration Deadline');
  assert.ok(detail.textContent.includes('Valid Publication E'));
  assert.ok(!detail.textContent.includes('Stars: 11'));
  assert.ok(detail.textContent.includes('Stars: 7'));
  assert.strictEqual(detail.querySelector('a'), null);
  closeModal(h);

  detail = await openDetail(h, 'Repo Mismatched URL');
  assert.ok(detail.textContent.includes('Valid Publication F'));
  assert.ok(detail.textContent.includes('does not match its approved canonical GitHub identity'));
  assert.strictEqual(detail.querySelector('a'), null);
  assert.ok(!detail.innerHTML.includes('Different/Repo'));
  closeModal(h);

  detail = await openDetail(h, 'Repo Removed Declaration');
  assert.ok(detail.textContent.includes('Valid Publication G'));
  assert.ok(detail.textContent.includes('the repository declaration was removed'));
  assert.ok(detail.textContent.includes('Declaration history'));
  assert.strictEqual(detail.querySelector('a'), null);
  closeModal(h);

  detail = await openDetail(h, 'Repo Wrong Nested Version');
  assert.ok(detail.textContent.includes('Valid Publication H'));
  assert.strictEqual(detail.querySelector('a'), null);
  closeModal(h);

  detail = await openDetail(h, 'Valid Control Evidence');
  assert.ok(detail.textContent.includes('Valid Control Pub'));
  assert.ok(detail.textContent.includes('Valid Journal'));
  assert.strictEqual(detail.querySelector('a').getAttribute('href'), 'https://github.com/Org/Good');
  closeModal(h);
}

async function testNonemptyRepublishReconcilesDetail() {
  const now = Date.now();
  const oldBase = '2612.73001';
  const newBase = '2612.73002';
  const makeBundle = (bases, titles, counts, opts) => {
    opts = opts || {};
    const rows = bases.map((b, i) => row(b, titles[i], { relevance: 9 - i }));
    const citations = {};
    const versions = {};
    const members = {};
    bases.forEach((b, i) => {
      citations[b] = cit({ now, count: counts[i], base: b });
      if (opts.unversioned) {
        members[b] = { citations: citations[b] };
      } else {
        const entry = versionEntry(b, 1, {
          publication: opts.removed && i === 0
            ? pub({ now, state: 'unavailable', current: false, reason: 'no_recorded_publication_info' })
            : pub({ now, comments: opts.removed && i === 0 ? null : 'Publication ' + titles[i] }),
          repositories: opts.removed && i === 0
            ? [repoEntry({ now, declaration_state: 'removed', current: false, accessible: false, reason: 'declaration_removed' })]
            : [repoEntry({ now, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good' })]
        });
        versions[b + '@1'] = entry;
        members[b] = { citations: citations[b], locales: { English: descriptor('English', 'db_published', b, { version: 1, versionKey: b + '@1', versionAvailable: true, citations: citations[b], versionEvidence: entry }) } };
      }
    });
    const ev = evidence(DATE, { citations, versions, members });
    return { built: makeDigestBundle(DATE, { English: jsonl(rows) }, JSON.stringify(ev) + '\n'), ev };
  };
  const oldBundle = makeBundle([oldBase], ['Old Modal Title'], [1]);
  const h = await boot({ files: Object.assign({}, oldBundle.built.files), language: 'English' });
  await waitText(h, 'Old Modal Title');
  let detail = await openDetail(h, 'Old Modal Title');
  assert.ok(detail.textContent.includes('Verified citation count: 1'));
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, false);
  assert.ok(h.doc.getElementById('modalTitle').textContent.includes('Old Modal Title'));

  // Replacement by different ID.
  const newBundle = makeBundle([newBase], ['New Modal Title'], [2]);
  Object.assign(h.files, newBundle.built.files);
  await h.sandbox.PapersView.show();
  await waitText(h, 'New Modal Title');
  assert.deepStrictEqual(cardTitles(h), ['New Modal Title']);
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, true);
  assert.strictEqual(h.doc.getElementById('modalTitle').textContent, '');
  assert.strictEqual(h.doc.getElementById('modalBody').textContent, '');
  assert.strictEqual(h.doc.getElementById('evidenceDetail'), null);
  const reviewCallsBefore = h.calls.filter(c => c.url === '/api/review').length;
  h.doc.dispatchEvent({ type: 'keydown', key: 'ArrowRight', preventDefault: () => {}, target: h.doc.body });
  h.doc.dispatchEvent({ type: 'keydown', key: ' ', preventDefault: () => {}, target: h.doc.body });
  h.doc.querySelector('[data-review-mode="quick"]').click();
  await new Promise(r => setTimeout(r, 10));
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, true);
  assert.strictEqual(h.calls.filter(c => c.url === '/api/review').length, reviewCallsBefore);
  detail = await openDetail(h, 'New Modal Title');
  assert.ok(detail.textContent.includes('Verified citation count: 2'));
  closeModal(h);

  // Same ID, changed count and removed declaration/links.
  const sameOld = makeBundle([oldBase], ['Same ID Paper'], [1]);
  Object.assign(h.files, sameOld.built.files);
  await h.sandbox.PapersView.show();
  await waitText(h, 'Same ID Paper');
  detail = await openDetail(h, 'Same ID Paper');
  assert.ok(detail.textContent.includes('Verified citation count: 1'));
  assert.strictEqual(detail.querySelector('a').getAttribute('href'), 'https://github.com/Org/Good');
  const sameNew = makeBundle([oldBase], ['Same ID Paper Updated'], [9], { removed: true });
  Object.assign(h.files, sameNew.built.files);
  await h.sandbox.PapersView.show();
  await waitText(h, 'Same ID Paper Updated');
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, true);
  assert.strictEqual(h.doc.getElementById('modalBody').textContent, '');
  assert.deepStrictEqual(badgesOf(cardByTitle(h, 'Same ID Paper Updated')), ['citations']);
  detail = await openDetail(h, 'Same ID Paper Updated');
  assert.ok(detail.textContent.includes('Verified citation count: 9'));
  assert.ok(!detail.textContent.includes('Verified citation count: 1'));
  assert.ok(detail.textContent.includes('the repository declaration was removed'));
  assert.strictEqual(detail.querySelector('a'), null);
  closeModal(h);

  // Expiry refresh still updates the open detail and list.
  const liveBase = '2612.73003';
  const liveDeadline = Date.now() + 350;
  const liveCit = cit({ now, count: 6, base: liveBase, observed_at: now - 1000, freshness_deadline: liveDeadline });
  const liveEntry = versionEntry(liveBase, 1, {
    publication: pub({ now, comments: 'Live Expiring Detail', freshness_deadline: liveDeadline }),
    repositories: [repoEntry({ now, declaration_freshness_deadline: liveDeadline, freshness_deadline: liveDeadline })]
  });
  const liveEv = evidence(DATE, {
    citations: { [liveBase]: liveCit },
    versions: { [liveBase + '@1']: liveEntry },
    members: { [liveBase]: { citations: liveCit, locales: { English: descriptor('English', 'db_published', liveBase, { version: 1, versionKey: liveBase + '@1', versionAvailable: true, citations: liveCit, versionEvidence: liveEntry }) } } }
  });
  const liveBuilt = makeDigestBundle(DATE, { English: jsonl([row(liveBase, 'Expiring Detail Paper', { relevance: 9 })]) }, JSON.stringify(liveEv) + '\n');
  Object.assign(h.files, liveBuilt.files);
  await h.sandbox.PapersView.show();
  await waitText(h, 'Expiring Detail Paper');
  detail = await openDetail(h, 'Expiring Detail Paper');
  assert.ok(detail.textContent.includes('Verified citation count: 6'));
  await h.waitFor(() => h.doc.getElementById('evidenceDetail') &&
    h.doc.getElementById('evidenceDetail').textContent.includes('past its freshness deadline'), 2500);
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, false);
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, false);
  closeModal(h);

  // Switching to an unversioned preserved Chinese summary closes stale detail.
  const base = '2612.73004';
  const enRow = row(base, 'English Detail Open', { relevance: 9 });
  const zhRow = row(base, '中文详情切换', { relevance: 9, noVersion: true });
  const enCit = cit({ now, count: 5, base });
  const enEntry = versionEntry(base, 1, {
    publication: pub({ now, comments: 'English Version Claim' }),
    repositories: [repoEntry({ now })]
  });
  const enDesc = descriptor('English', 'db_published', base, { version: 1, versionKey: base + '@1', versionAvailable: true, citations: enCit, versionEvidence: enEntry });
  const zhDesc = descriptor('Chinese', 'preserved_snapshot', base, { version: null, versionAvailable: false, versionUnavailableReason: 'no_explicit_version', citations: enCit });
  const bothEv = evidence(DATE, {
    citations: { [base]: enCit },
    versions: { [base + '@1']: enEntry },
    locales: { English: { [base]: enDesc }, Chinese: { [base]: zhDesc } },
    locale_rows: { English: [enDesc], Chinese: [zhDesc] },
    members: { [base]: { citations: enCit, locales: { English: enDesc, Chinese: zhDesc } } }
  });
  const bothBuilt = makeDigestBundle(DATE, { English: jsonl([enRow]), Chinese: jsonl([zhRow]) }, JSON.stringify(bothEv) + '\n');
  Object.assign(h.files, bothBuilt.files);
  h.sandbox.I18n.set('en');
  await h.sandbox.PapersView.show();
  await waitText(h, 'English Detail Open');
  detail = await openDetail(h, 'English Detail Open');
  assert.ok(detail.textContent.includes('English Version Claim'));
  assert.ok(detail.querySelector('a'));
  h.sandbox.I18n.set('zh-CN');
  await waitText(h, '中文详情切换');
  await h.waitFor(() => !h.doc.body.textContent.includes('English Detail Open'));
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, true);
  assert.strictEqual(h.doc.getElementById('modalBody').textContent, '');
  assert.deepStrictEqual(badgesOf(cardByTitle(h, '中文详情切换')), ['citations']);
  detail = await openDetail(h, '中文详情切换');
  assert.ok(detail.textContent.includes('该保留快照未声明版本'));
  assert.ok(detail.textContent.includes('已验证引用数：5'));
  assert.strictEqual(detail.querySelector('a'), null);
}

async function testMissingEvidenceRefreshFailureFallback() {
  const now = Date.now();
  for (const routeMode of ['parse', 'network']) {
    const baseOne = '2612.74001';
    const baseTwo = '2612.74002';
    const evTwo = evidence(DATE_B, { members: {} });
    const dOneSummary = jsonl([row(baseOne, 'Missing Evidence Date One', { relevance: 9 })]);
    const dTwoSummary = jsonl([row(baseTwo, 'Healthy Date Two', { relevance: 8 })]);
    const missingDigest = 'c'.repeat(64);
    const twoEvText = JSON.stringify(evTwo) + '\n';
    const twoEvDigest = sha(utf8(twoEvText));
    const manifest = digestManifest({
      [DATE_A]: { summaries: { English: { digest: sha(utf8(dOneSummary)), provenance: 'db_published' } }, evidence_digest: missingDigest },
      [DATE_B]: { summaries: { English: { digest: sha(utf8(dTwoSummary)), provenance: 'db_published' } }, evidence_digest: twoEvDigest }
    });
    let failNext = false;
    let refreshFailures = 0;
    const files = {
      'assets/file-list.txt': async () => {
        if (!failNext) return manifest;
        failNext = false;
        refreshFailures++;
        if (routeMode === 'network') throw new Error('simulated network failure');
        return '{malformed manifest';
      },
      ['data/objects/' + sha(utf8(dOneSummary))]: dOneSummary,
      ['data/objects/' + sha(utf8(dTwoSummary))]: dTwoSummary,
      ['data/objects/' + twoEvDigest]: twoEvText
    };
    const h = await boot({ files, language: 'English' });
    await waitText(h, 'Healthy Date Two');
    failNext = true;
    h.sandbox.Store.setRange(DATE_A, DATE_B);
    await waitText(h, 'Missing Evidence Date One');
    await waitText(h, 'Healthy Date Two');
    assert.strictEqual(refreshFailures, 1, routeMode + ' refresh attempted once');
    assert.deepStrictEqual(cardTitles(h), ['Missing Evidence Date One', 'Healthy Date Two']);
    assert.ok(h.doc.getElementById('paperContainer').textContent.includes('No papers') === false);
    assert.ok(!h.doc.getElementById('paperContainer').classList.contains('is-refetching'));
    const detail = await openDetail(h, 'Missing Evidence Date One');
    assert.ok(detail.textContent.includes('evidence file or object is missing'), detail.textContent);
    assert.strictEqual(detail.querySelector('a'), null);
    // Healthy sibling keeps its own resolved state.
    closeModal(h);
    const detailTwo = await openDetail(h, 'Healthy Date Two');
    assert.ok(detailTwo.textContent.includes('Source-backed evidence'));
    closeModal(h);
  }
  // Statistics also preserves the verified range through failed refresh.
  for (const mode of ['parse', 'network']) {
    const baseOne = '2612.74101';
    const baseTwo = '2612.74102';
    const dOneSummary = jsonl([row(baseOne, 'Stats Missing One', { relevance: 9 })]);
    const dTwoSummary = jsonl([row(baseTwo, 'Stats Healthy Two', { relevance: 8 })]);
    const twoEvText = JSON.stringify(evidence(DATE_B, { members: {} })) + '\n';
    const twoEvDigest = sha(utf8(twoEvText));
    const missingDigest = 'd'.repeat(64);
    const manifest = digestManifest({
      [DATE_A]: { summaries: { English: { digest: sha(utf8(dOneSummary)), provenance: 'db_published' } }, evidence_digest: missingDigest },
      [DATE_B]: { summaries: { English: { digest: sha(utf8(dTwoSummary)), provenance: 'db_published' } }, evidence_digest: twoEvDigest }
    });
    let failNext = false;
    let failures = 0;
    const files = {
      'assets/file-list.txt': async () => {
        if (!failNext) return manifest;
        failNext = false;
        failures++;
        if (mode === 'network') throw new Error('stats network failure');
        return '{bad stats manifest';
      },
      ['data/objects/' + missingDigest]: async () => {
        failNext = true;
        return { status: 404, bytes: '' };
      },
      ['data/objects/' + sha(utf8(dOneSummary))]: dOneSummary,
      ['data/objects/' + sha(utf8(dTwoSummary))]: dTwoSummary,
      ['data/objects/' + twoEvDigest]: twoEvText
    };
    const h = await boot({ files, route: 'stats', language: 'English' });
    const host = h.doc.getElementById('papersList');
    await h.waitFor(() => host.querySelectorAll('.stat-tile').length === 4, 3000);
    await h.waitFor(() => host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim() === '2', 3000);
    assert.ok(failures >= 1, mode + ' stats refresh failure observed');
  }
  // Corrupt summary control still fails even when refresh would fail.
  {
    const baseOne = '2612.74201';
    const baseTwo = '2612.74202';
    const dOneSummary = jsonl([row(baseOne, 'Corrupt Summary Control', { relevance: 9 })]);
    const dTwoSummary = jsonl([row(baseTwo, 'Healthy Control Two', { relevance: 8 })]);
    const twoEvText = JSON.stringify(evidence(DATE_B, { members: {} })) + '\n';
    const twoEvDigest = sha(utf8(twoEvText));
    const manifest = digestManifest({
      [DATE_A]: { summaries: { English: { digest: sha(utf8(dOneSummary)), provenance: 'db_published' } }, evidence_digest: 'e'.repeat(64) },
      [DATE_B]: { summaries: { English: { digest: sha(utf8(dTwoSummary)), provenance: 'db_published' } }, evidence_digest: twoEvDigest }
    });
    let failNext = false;
    const files = {
      'assets/file-list.txt': async () => {
        if (!failNext) return manifest;
        failNext = false;
        return '{malformed';
      },
      ['data/objects/' + sha(utf8(dOneSummary))]: '{not matching summary bytes}\n',
      ['data/objects/' + sha(utf8(dTwoSummary))]: dTwoSummary,
      ['data/objects/' + twoEvDigest]: twoEvText
    };
    const h = await boot({ files, language: 'English' });
    await waitText(h, 'Healthy Control Two');
    failNext = true;
    h.sandbox.Store.setRange(DATE_A, DATE_B);
    await h.waitFor(() => cardTitles(h).includes('Healthy Control Two'));
    await new Promise(r => setTimeout(r, 40));
    assert.ok(!cardTitles(h).includes('Corrupt Summary Control'));
    assert.deepStrictEqual(cardTitles(h), ['Healthy Control Two']);
    assert.strictEqual(h.calls.filter(c => c.url === 'assets/file-list.txt').length >= 2, true);
  }
}

(async () => {
  await testInlineEvidenceBypass();
  await testNestedClaimValidation();
  await testNonemptyRepublishReconcilesDetail();
  await testMissingEvidenceRefreshFailureFallback();
  process.stdout.write('round20 browser cases ok\n');
})().catch(err => {
  console.error(err && err.stack ? err.stack : err);
  process.exit(1);
});
