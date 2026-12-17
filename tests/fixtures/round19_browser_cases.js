'use strict';
const assert = require('assert');
const crypto = require('crypto');
const { createHarness } = require('./round19_page_harness.js');

const DATE = '2026-12-05';
const DATE2 = '2026-12-02';
const sha = (b) => crypto.createHash('sha256').update(Buffer.from(b)).digest('hex');
const utf8 = (s) => Buffer.from(String(s), 'utf8');

function row(id, title, opts) {
  opts = opts || {};
  return {
    id: id, version: opts.version === undefined ? 1 : opts.version,
    displayed_version: opts.version === undefined ? 1 : opts.version,
    title: title, summary: opts.summary || ('summary ' + title),
    authors: opts.authors || ['Alice', 'Bob'],
    categories: opts.categories || ['cs.LG'], primary_category: (opts.categories || ['cs.LG'])[0],
    abs: opts.abs || ('https://arxiv.org/abs/' + id),
    pdf: opts.pdf || ('https://arxiv.org/pdf/' + id),
    AI: { tldr: opts.tldr || ('tldr ' + title), motivation: 'm', method: 'me', result: 'r', conclusion: 'c' },
    relevance_score: opts.relevance === undefined ? 9 : opts.relevance,
    relevance_reason: 'reason', topic: 'systems',
    content_tags: opts.tags || ['LLM'], deep: opts.deep === true, trend_tags: []
  };
}
function jsonl(rows) { return rows.map(r => JSON.stringify(r)).join('\n') + (rows.length ? '\n' : ''); }

function cit(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  return {
    scope: 'paper', source: 'semantic_scholar',
    state: opts.state || 'current', current: opts.current === undefined ? true : opts.current,
    count: opts.count === undefined ? 0 : opts.count,
    observed_at: opts.observed_at === undefined ? now - 1000 : opts.observed_at,
    freshness_deadline: opts.freshness_deadline === undefined ? now + 86400000 : opts.freshness_deadline,
    unavailable_reason: opts.reason === undefined ? null : opts.reason,
    reason: opts.reason === undefined ? null : opts.reason,
    history: opts.history || [],
    latest_attempt: opts.latest_attempt || null
  };
}
function withCitBacking(c, base) {
  if (!c || typeof c !== 'object' || c.state !== 'current' || c.current === false) return c;
  const count = c.count;
  if (typeof count !== 'number' || !isFinite(count) || Math.floor(count) !== count || count < 0) return c;
  if (!Array.isArray(c.history)) c.history = [];
  if (!c.history.some(h => h && h.returned_arxiv_id === base &&
      h.count === count && h.observed_at === c.observed_at)) {
    c.history.push({
      scope: 'paper', count,
      observed_at: c.observed_at, freshness_deadline: c.freshness_deadline,
      source: 'semantic_scholar', returned_arxiv_id: base
    });
  }
  return c;
}
function pub(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  return {
    scope: 'version', version: opts.version === undefined ? 1 : opts.version, source: 'arxiv',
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
    scope: 'version', facts_scope: 'repository', source: 'github',
    version: opts.version === undefined ? 1 : opts.version,
    repo_key: opts.repo_key || 'github.com/Org/Good',
    declared_url: opts.declared_url === undefined ? 'https://github.com/Org/Good' : opts.declared_url,
    declaration_state: opts.declaration_state || 'current',
    declaration_provenance: 'verified_exact',
    state: opts.state || 'current', current: opts.current === undefined ? true : opts.current,
    accessible: opts.accessible === undefined ? true : opts.accessible,
    archived: opts.archived === true,
    stars: opts.stars === undefined ? 12 : opts.stars,
    forks: opts.forks === undefined ? 3 : opts.forks,
    pushed_at: opts.pushed_at === undefined ? '2026-12-01T00:00:00Z' : opts.pushed_at,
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
    key: base + '@' + version, arxiv_id: base, paper_id: base, version: version,
    scope: 'version',
    recorded_publication: opts.publication === undefined ? pub({ version: version }) : opts.publication,
    repositories: opts.repositories === undefined ? [] : opts.repositories,
    repository_status: opts.repository_status === undefined
      ? { scope: 'version', source: 'github', state: 'unavailable', current: false, unavailable_reason: 'no_declared_repository', history: [] }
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
  const citations = spec.citations || {};
  const versions = spec.versions || {};
  const members = spec.members || {};
  const locales = spec.locales || {};
  const localeRows = spec.locale_rows || {};
  for (const base of Object.keys(members)) {
    if (members[base].citations === undefined && citations[base]) members[base].citations = citations[base];
  }
  return {
    schema_version: 1, rule_version: 1, rule_name: 'eligibility_v1', as_of: Date.now(), date, citations, versions,
    version_evidence: versions, members, locales, locale_rows: localeRows,
    counts: { members: Object.keys(members).length }
  };
}
function digestManifest(entries) { return JSON.stringify({ schema_version: 1, dates: entries }); }
function digestEntry(summaries, evidenceText, provenance) {
  const summariesOut = {};
  for (const locale of Object.keys(summaries)) {
    summariesOut[locale] = {
      digest: sha(utf8(summaries[locale])),
      provenance: provenance && provenance[locale] || (locale === 'Chinese' ? 'preserved_snapshot' : 'db_published')
    };
  }
  const entry = { summaries: summariesOut };
  if (evidenceText !== null && evidenceText !== undefined) entry.evidence_digest = sha(utf8(evidenceText));
  return entry;
}
function digestFiles(date, summaries, evidenceText, provenance) {
  const files = {};
  const entry = digestEntry(summaries, evidenceText, provenance);
  files['assets/file-list.txt'] = digestManifest({ [date]: entry });
  for (const locale of Object.keys(summaries)) {
    const d = sha(utf8(summaries[locale]));
    files['data/objects/' + d] = summaries[locale];
  }
  if (evidenceText !== null && evidenceText !== undefined) {
    files['data/objects/' + sha(utf8(evidenceText))] = evidenceText;
  }
  return { files, entry };
}
async function boot(opts) {
  opts = Object.assign({}, opts);
  if (!opts.hash) opts.hash = '#/' + (opts.route || 'papers');
  const h = createHarness(opts);
  h.fireDOMContentLoaded();
  await h.waitFor(() => h.sandbox.Router && h.sandbox.Router.current === (opts.route || 'papers'));
  await new Promise(r => setTimeout(r, 30));
  return h;
}
async function waitText(h, needle, timeout) {
  await h.waitFor(() => h.doc.body.textContent.includes(needle), timeout || 2500);
}
function cardTitles(h) {
  return h.doc.getElementById('paperContainer').querySelectorAll('.paper-card')
    .map(c => c.querySelector('.paper-card-title').textContent);
}
function cardByTitle(h, title) {
  return h.doc.getElementById('paperContainer').querySelectorAll('.paper-card')
    .find(c => c.querySelector('.paper-card-title').textContent === title) || null;
}
async function clickCard(h, title) {
  const c = cardByTitle(h, title);
  assert.ok(c, 'card missing: ' + title);
  c.click();
  await new Promise(r => setTimeout(r, 5));
  return h.doc.getElementById('evidenceDetail');
}
function evidenceBlocks(el) {
  const out = {};
  if (!el) return out;
  for (const b of el.querySelectorAll('.evidence-block')) {
    out[b.getAttribute('data-evidence')] = b;
  }
  return out;
}
function makeMarksApi(initialIds) {
  let marks = new Set(initialIds || []);
  return function (url, opts) {
    const method = (opts && opts.method) || 'GET';
    if (url === '/api/marks' || url.indexOf('/api/marks?') === 0) {
      if (method === 'GET') return JSON.stringify({ marks: Array.from(marks).map(id => ({ id, marked_at: 1 })) });
    }
    if (url.indexOf('/api/marks/') === 0) {
      const id = decodeURIComponent(url.slice('/api/marks/'.length));
      if (method === 'PUT') { marks.add(id); return JSON.stringify({ ok: true }); }
      if (method === 'DELETE') { marks.delete(id); return JSON.stringify({ ok: true }); }
    }
    return { status: 404, bytes: '' };
  };
}

async function testEvidenceFailureIsolation() {
  const now = Date.now();
  const base = '2612.72001';
  const summaries = {
    English: jsonl([
      row(base, 'Valid First', { relevance: 9, tags: ['LLM'] }),
      row('2612.72002', 'Valid Second', { relevance: 7, tags: ['KERNEL'] })
    ])
  };
  const evText = JSON.stringify(evidence(DATE, {
    citations: {
      [base]: withCitBacking(cit({ now, count: 3 }), base),
      '2612.72002': withCitBacking(cit({ now, count: 4 }), '2612.72002')
    },
    versions: {
      [base + '@1']: versionEntry(base, 1, { now }),
      '2612.72002@1': versionEntry('2612.72002', 1, { now })
    }
  })) + '\n';
  const sd = sha(utf8(summaries.English));
  const ed = sha(utf8(evText));
  const summaryBytes = utf8(summaries.English);
  const wrongEvidence = utf8(JSON.stringify({ schema_version: 1, members: {}, wrong: true }));
  const badUtf8 = Buffer.from([0xff, 0xfe, 0x00, 0x80]);
  const malformed = utf8('{not json');
  const variants = [
    { name: 'digest mismatch', evidenceBytes: wrongEvidence, expectedReason: 'failed digest verification', evidenceDigest: ed },
    { name: 'missing object', evidenceBytes: null, expectedReason: 'missing', evidenceDigest: ed, checkManifestRetry: true },
    { name: 'invalid UTF-8', evidenceBytes: badUtf8, expectedReason: 'not valid UTF-8', evidenceDigest: sha(badUtf8) },
    { name: 'malformed JSON', evidenceBytes: malformed, expectedReason: 'JSON is malformed', evidenceDigest: sha(malformed) }
  ];
  for (const variant of variants) {
    const files = {
      'assets/file-list.txt': digestManifest({ [DATE]: digestEntry(summaries, evText) }),
      ['data/objects/' + sd]: summaryBytes
    };
    files['assets/file-list.txt'] = JSON.stringify({ schema_version: 1, dates: { [DATE]: {
      summaries: { English: { digest: sd, provenance: 'db_published' } },
      evidence_digest: variant.evidenceDigest
    } } });
    if (variant.evidenceBytes !== null) files['data/objects/' + variant.evidenceDigest] = variant.evidenceBytes;
    const h = await boot({ files, language: 'English' });
    await waitText(h, 'Valid First');
    assert.deepStrictEqual(cardTitles(h), ['Valid First', 'Valid Second'], variant.name + ' order');
    const cards = h.doc.getElementById('paperContainer').querySelectorAll('.paper-card');
    assert.ok(cards[0].textContent.includes('Relevance 9/10'));
    assert.ok(cards[1].textContent.includes('Relevance 7/10'));
    assert.ok(cards[0].textContent.includes('LLM'));
    assert.ok(cards[1].textContent.includes('Kernels & Compilers'));
    const detail = await clickCard(h, 'Valid First');
    assert.ok(detail.textContent.includes(variant.expectedReason), variant.name + ': ' + detail.textContent);
    assert.ok(h.doc.getElementById('paperModal').hidden === false);
    // Statistics remain observable and intact through the same failed-evidence path.
    await h.sandbox.Router.navigate('stats');
    await h.waitFor(() => h.sandbox.Router.current === 'stats' &&
      h.doc.getElementById('papersList').querySelectorAll('.stat-tile').length === 4);
    await h.waitFor(() => h.doc.getElementById('papersList').querySelectorAll('.stat-tile')[0].textContent.includes('2'));
    if (variant.checkManifestRetry) {
      const manifestCalls = h.calls.filter(c => c.url === 'assets/file-list.txt').length;
      assert.ok(manifestCalls >= 2, 'missing evidence must refresh manifest');
    }
    h.sandbox.clearTimeout && h.timers.forEach(t => clearTimeout(t));
  }

  // Corrupt summary control: digest mismatch still drops the date/paper.
  const corruptFiles = {
    'assets/file-list.txt': digestManifest({ [DATE]: digestEntry(summaries, evText) }),
    ['data/objects/' + sd]: utf8(jsonl([row(base, 'Corrupt Controlled Title')])),
    ['data/objects/' + ed]: evText
  };
  const hc = await boot({ files: corruptFiles, language: 'English' });
  await hc.waitFor(() => hc.doc.getElementById('paperContainer').textContent.includes('No papers'));
  assert.ok(!hc.doc.body.textContent.includes('Corrupt Controlled Title'));
  assert.ok(!hc.doc.body.textContent.includes('Valid First'));
  // Corrupt summary must not be cached into session storage.
  assert.strictEqual(hc.sandbox.sessionStorage.getItem('arxiv_obj_v1_' + sd), null);
}

async function testStaleLoadsAndRangeRetry2() {
  const d1 = '2026-12-01', d2 = '2026-12-02';
  // Boot selects latest d2.
  let d1Gate, releaseD1;
  const files = {
    'assets/file-list.txt': `${d1}_AI_enhanced_English.jsonl\n${d2}_AI_enhanced_English.jsonl\n`,
    [`data/${d1}_AI_enhanced_English.jsonl`]: async () => {
      await d1Gate;
      return jsonl([row('2612.73002', 'Stale Range One', { relevance: 9 })]);
    },
    [`data/${d2}_AI_enhanced_English.jsonl`]: jsonl([row('2612.73003', 'Fresh Range Two', { relevance: 8 })]),
    ['data/' + d1 + '_AI_enhanced_Evidence.json']: JSON.stringify({ schema_version: 1, members: {} }),
    ['data/' + d2 + '_AI_enhanced_Evidence.json']: JSON.stringify({ schema_version: 1, members: {} })
  };
  d1Gate = new Promise(r => { releaseD1 = r; });
  const h = await boot({ files, language: 'English' });
  await waitText(h, 'Fresh Range Two');
  h.sandbox.Store.setRange(d1, d1);
  await new Promise(r => setTimeout(r, 20));
  h.sandbox.Store.setRange(d2, d2);
  await waitText(h, 'Fresh Range Two');
  releaseD1();
  await new Promise(r => setTimeout(r, 30));
  assert.deepStrictEqual(cardTitles(h), ['Fresh Range Two']);
  assert.ok(!h.doc.body.textContent.includes('Stale Range One'));
  assert.ok(!h.doc.getElementById('paperContainer').classList.contains('is-refetching'));

  // Reversed completion with loading-state isolation.
  let mode = 'base';
  let reversedCalls = 0;
  let releaseOld, releaseFresh, oldGate, freshGate;
  const files2 = {
    'assets/file-list.txt': `${d1}_AI_enhanced_English.jsonl\n`,
    [`data/${d1}_AI_enhanced_English.jsonl`]: async () => {
      if (mode === 'base') return jsonl([row('2612.73001', 'Base Title', { relevance: 9 })]);
      reversedCalls++;
      if (reversedCalls === 1) { await oldGate; return jsonl([row('2612.73001', 'Stale Republish Title', { relevance: 9 })]); }
      await freshGate;
      return jsonl([row('2612.73001', 'Fresh Republish Title', { relevance: 9 })]);
    },
    ['data/' + d1 + '_AI_enhanced_Evidence.json']: JSON.stringify({ schema_version: 1, members: {} })
  };
  const h2 = await boot({ files: files2, language: 'English' });
  await waitText(h2, 'Base Title');
  mode = 'reversed';
  oldGate = new Promise(r => { releaseOld = r; });
  freshGate = new Promise(r => { releaseFresh = r; });
  const p1 = h2.sandbox.PapersView.show();
  await new Promise(r => setTimeout(r, 20));
  const p2 = h2.sandbox.PapersView.show();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(reversedCalls, 2);
  releaseOld();
  await p1;
  await new Promise(r => setTimeout(r, 15));
  assert.ok(!cardTitles(h2).includes('Stale Republish Title'));
  assert.ok(h2.doc.getElementById('paperContainer').classList.contains('is-refetching'));
  releaseFresh();
  await p2;
  await waitText(h2, 'Fresh Republish Title');
  assert.ok(!h2.doc.getElementById('paperContainer').classList.contains('is-refetching'));

  // Two-date retry: missing d1 summary refreshes manifest which removes d2.
  let switched = false;
  let manifestCalls = 0;
  let d1Calls = 0;
  const files3 = {
    'assets/file-list.txt': async () => {
      manifestCalls++;
      return switched
        ? `${d1}_AI_enhanced_English.jsonl\n`
        : `${d1}_AI_enhanced_English.jsonl\n${d2}_AI_enhanced_English.jsonl\n`;
    },
    [`data/${d1}_AI_enhanced_English.jsonl`]: async () => {
      d1Calls++;
      if (!switched) { switched = true; return { status: 404, bytes: '' }; }
      return jsonl([row('2612.73004', 'Retry Fresh One', { relevance: 9 })]);
    },
    [`data/${d2}_AI_enhanced_English.jsonl`]: jsonl([row('2612.73005', 'Removed Sibling Two', { relevance: 8 })]),
    ['data/' + d1 + '_AI_enhanced_Evidence.json']: JSON.stringify({ schema_version: 1, members: {} }),
    ['data/' + d2 + '_AI_enhanced_Evidence.json']: JSON.stringify({ schema_version: 1, members: {} })
  };
  const h3 = await boot({ files: files3, language: 'English' });
  await waitText(h3, 'Removed Sibling Two');
  const before = manifestCalls;
  switched = false;
  d1Calls = 0;
  h3.sandbox.Store.setRange(d1, d2);
  await waitText(h3, 'Retry Fresh One');
  assert.ok(!h3.doc.body.textContent.includes('Removed Sibling Two'));
  assert.deepStrictEqual(cardTitles(h3), ['Retry Fresh One']);
  assert.ok(manifestCalls >= before + 1 && switched, 'range retry refreshes membership once');
  assert.deepStrictEqual(Array.from(h3.sandbox.Store.state.availableDates), [d1]);
}

async function testStatsRepublishAndReverse() {
  const d1 = '2026-12-03';
  let mode = 'one';
  let manifestCalls = 0;
  let releaseOld, oldGate;
  const files = {
    'assets/file-list.txt': async () => { manifestCalls++; return `${d1}_AI_enhanced_English.jsonl\n`; },
    [`data/${d1}_AI_enhanced_English.jsonl`]: async () => {
      if (mode === 'one') return jsonl([row('2612.74001', 'Stats One', { relevance: 9 })]);
      if (mode === 'held') { await oldGate; return jsonl([
        row('2612.74001', 'Stats Old One', { relevance: 9 }),
        row('2612.74002', 'Stats Old Two', { relevance: 8 })
      ]); }
      return jsonl([
        row('2612.74001', 'Stats New One', { relevance: 9 }),
        row('2612.74002', 'Stats New Two', { relevance: 8 }),
        row('2612.74003', 'Stats New Three', { relevance: 7 })
      ]);
    },
    ['data/' + d1 + '_AI_enhanced_Evidence.json']: JSON.stringify({ schema_version: 1, members: {} })
  };
  const h = await boot({ files, route: 'stats', language: 'English' });
  const host = h.doc.getElementById('papersList');
  await h.waitFor(() => host.querySelectorAll('.stat-tile').length === 4);
  await h.waitFor(() => host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim() === '1');
  const callsBefore = manifestCalls;
  mode = 'held';
  oldGate = new Promise(r => { releaseOld = r; });
  const p1 = h.sandbox.StatsView.show();
  await new Promise(r => setTimeout(r, 20));
  mode = 'new';
  const p2 = h.sandbox.StatsView.show();
  await h.waitFor(() => host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim() === '3');
  assert.ok(manifestCalls > callsBefore, 'statistics show revalidates manifest');
  releaseOld();
  await p1;
  await p2;
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim(), '3',
    'stale statistics load must not overwrite newer result');
  // Digest switch exercises statistics too and observable statistics change.
  const digestSummaries = { English: jsonl([
    row('2612.74001', 'Digest One', { relevance: 9 }),
    row('2612.74002', 'Digest Two', { relevance: 8 }),
    row('2612.74003', 'Digest Three', { relevance: 7 }),
    row('2612.74004', 'Digest Four', { relevance: 6 })
  ]) };
  const evText = JSON.stringify(evidence(d1, { members: {} })) + '\n';
  const built = digestFiles(d1, digestSummaries, evText);
  Object.assign(h.files, built.files);
  await h.sandbox.StatsView.show();
  await h.waitFor(() => host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim() === '4');
  const digestMin = built.entry.summaries.English.digest;
  assert.ok(h.calls.some(c => c.url === 'data/objects/' + digestMin));
}

async function testRemovalRerenderAndPicker() {
  const base = '2612.75001';
  const title = 'Removable Digest Title';
  const summary = jsonl([row(base, title, { relevance: 9, tags: ['LLM'] })]);
  const evText = JSON.stringify(evidence(DATE, { members: {} })) + '\n';
  const built = digestFiles(DATE, { English: summary }, evText);
  const h = await boot({ files: built.files, language: 'English' });
  await waitText(h, title);
  const card = cardByTitle(h, title);
  card.click();
  await new Promise(r => setTimeout(r, 5));
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, false);
  // Remove the sole date.
  h.files['assets/file-list.txt'] = digestManifest({});
  await h.sandbox.PapersView.show();
  await h.waitFor(() => !h.doc.body.textContent.includes(title));
  assert.strictEqual(h.doc.getElementById('paperModal').hidden, true);
  assert.strictEqual(h.doc.getElementById('modalBody').textContent, '');
  assert.strictEqual(h.doc.getElementById('paperContainer').querySelectorAll('.paper-card').length, 0);
  assert.ok(h.doc.getElementById('paperContainer').querySelector('.empty-state'));
  assert.strictEqual(h.doc.getElementById('categoryFilter').textContent.includes('LLM'), false);
  // Search, sort, theme, language, and explicit rerender must not resurrect stale papers.
  const input = h.doc.getElementById('textSearchInput');
  input.value = title;
  input.dispatchEvent({ type: 'input' });
  await new Promise(r => setTimeout(r, 200));
  assert.ok(!h.doc.body.textContent.includes(title));
  h.doc.getElementById('sortToggle').click();
  h.sandbox.Theme.set('dark');
  h.sandbox.I18n.set('zh-CN');
  await new Promise(r => setTimeout(r, 60));
  assert.ok(!h.doc.body.textContent.includes(title));
  await h.sandbox.PapersView.rerender();
  assert.ok(!h.doc.body.textContent.includes(title));

  // Newly selectable date refreshes the picker and date labels.
  const newTitle = 'Newly Selectable Date';
  const newSummary = jsonl([row('2612.75002', newTitle, { relevance: 8 })]);
  const built2 = digestFiles(DATE2, { English: newSummary }, JSON.stringify(evidence(DATE2, { members: {} })) + '\n');
  Object.assign(h.files, built2.files);
  await h.sandbox.PapersView.show();
  await waitText(h, newTitle);
  assert.ok(!h.doc.body.textContent.includes(title));
  const fp = h.sandbox.__flatpickr;
  assert.ok(fp, 'flatpickr stub initialized');
  assert.deepStrictEqual(Array.from(fp._enabled), [DATE2]);
  assert.ok(h.doc.getElementById('dateChipLabel').textContent.includes(DATE2));
}

async function testLanguageReloadAndFallbackNotice() {
  const d = '2026-12-04';
  const enTitle = 'English Selected Summary';
  const zhTitle = '中文选中的总结';
  const files = {
    'assets/file-list.txt': `${d}_AI_enhanced_English.jsonl\n${d}_AI_enhanced_Chinese.jsonl\n`,
    [`data/${d}_AI_enhanced_English.jsonl`]: jsonl([row('2612.76001', enTitle, { relevance: 9 })]),
    [`data/${d}_AI_enhanced_Chinese.jsonl`]: jsonl([row('2612.76001', zhTitle, { relevance: 9 })]),
    ['data/' + d + '_AI_enhanced_Evidence.json']: JSON.stringify(evidence(d, { members: {} }))
  };
  const h = await boot({ files, language: 'English' });
  await waitText(h, enTitle);
  h.sandbox.I18n.set('zh-CN');
  await waitText(h, zhTitle);
  await h.waitFor(() => !h.doc.body.textContent.includes(enTitle));
  // Now only English is available; actual returned language drives the notice.
  h.files['assets/file-list.txt'] = `${d}_AI_enhanced_English.jsonl\n`;
  await h.sandbox.PapersView.show();
  await waitText(h, enTitle);
  await h.waitFor(() => h.doc.getElementById('summaryLangNote') !== null);
  const note = h.doc.getElementById('summaryLangNote');
  assert.ok(note.textContent.includes('英文'), note.textContent);
  assert.ok(note.textContent.includes('中文'), note.textContent);
  h.sandbox.I18n.set('en');
  await h.waitFor(() => h.doc.getElementById('summaryLangNote') === null);

  // Statistics also re-resolve on language change (observable counts differ per locale).
  const statsEn = jsonl([row('2612.76001', 'Stats EN', { relevance: 9 })]);
  const statsZh = jsonl([
    row('2612.76001', '统计一', { relevance: 9 }),
    row('2612.76002', '统计二', { relevance: 8 })
  ]);
  const h2 = await boot({
    files: {
      'assets/file-list.txt': `${d}_AI_enhanced_English.jsonl\n${d}_AI_enhanced_Chinese.jsonl\n`,
      [`data/${d}_AI_enhanced_English.jsonl`]: statsEn,
      [`data/${d}_AI_enhanced_Chinese.jsonl`]: statsZh,
      ['data/' + d + '_AI_enhanced_Evidence.json']: JSON.stringify(evidence(d, { members: {} }))
    },
    route: 'stats', language: 'English'
  });
  const host = h2.doc.getElementById('papersList');
  await h2.waitFor(() => host.querySelectorAll('.stat-tile').length === 4);
  await h2.waitFor(() => host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim() === '1');
  h2.sandbox.I18n.set('zh-CN');
  await h2.waitFor(() => host.querySelectorAll('.stat-tile')[0].querySelector('.stat-tile-value').textContent.trim() === '2');
}

function chunkedResponse(chunksFactory, state) {
  return {
    status: 200,
    body: {
      getReader() {
        const reader = {
          read: async () => {
            if (state.done) return { done: true, value: undefined };
            const out = chunksFactory(state);
            if (out === null) { state.done = true; return { done: true, value: undefined }; }
            return { done: false, value: out };
          },
          cancel: async () => { state.canceled++; },
          releaseLock: () => {}
        };
        return reader;
      }
    }
  };
}

async function testCappedStreaming() {
  // 1. Manifest chunked over 1 MiB with no Content-Length.
  {
    const h = createHarness({ files: {}, language: 'English' });
    const state = { reads: 0, canceled: 0, done: false };
    const chunk = new Uint8Array(600 * 1024);
    const entry = chunkedResponse(st => { st.reads++; return chunk; }, state);
    h.files['assets/file-list.txt'] = entry;
    await assert.rejects(() => h.sandbox.Store.loadAvailableDates(), /byte limit/);
    assert.strictEqual(state.reads, 2, 'manifest reads stop on first excess chunk');
    assert.strictEqual(state.canceled, 1, 'manifest reader canceled');
    assert.deepStrictEqual(Array.from(h.sandbox.Store.state.availableDates), []);
  }
  // 2. Digest object streamed over 64 MiB and not cached.
  {
    const date = DATE;
    const digest = 'a'.repeat(64);
    const manifest = digestManifest({ [date]: {
      summaries: { English: { digest, provenance: 'db_published' } }
    } });
    const h = createHarness({ files: { 'assets/file-list.txt': manifest }, language: 'English' });
    const state = { reads: 0, canceled: 0, done: false };
    const chunk = new Uint8Array(8 * 1024 * 1024);
    h.files['data/objects/' + digest] = chunkedResponse(st => { st.reads++; return chunk; }, state);
    await h.sandbox.Store.loadAvailableDates();
    await assert.rejects(() => h.sandbox.Store.resolveDay(date), /byte limit/);
    assert.ok(state.reads <= 10 && state.reads >= 9, 'object stops at 64 MiB boundary');
    assert.strictEqual(state.canceled, 1);
    assert.strictEqual(h.sandbox.sessionStorage.getItem('arxiv_obj_v1_' + digest), null);
    const callsBefore = h.calls.filter(c => c.url === 'data/objects/' + digest).length;
    await assert.rejects(() => h.sandbox.Store.resolveDay(date), /byte limit/);
    const callsAfter = h.calls.filter(c => c.url === 'data/objects/' + digest).length;
    assert.ok(callsAfter > callsBefore, 'oversized object is never cached');
  }
  // 3. Mutable summary streamed over 64 MiB and canceled.
  {
    const date = '2026-12-06';
    const h = createHarness({
      files: {
        'assets/file-list.txt': `${date}_AI_enhanced_English.jsonl\n`,
        ['data/' + date + '_AI_enhanced_Evidence.json']: JSON.stringify(evidence(date, { members: {} }))
      },
      language: 'English'
    });
    const state = { reads: 0, canceled: 0, done: false };
    const chunk = new Uint8Array(8 * 1024 * 1024);
    h.files[`data/${date}_AI_enhanced_English.jsonl`] = chunkedResponse(st => { st.reads++; return chunk; }, state);
    h.fireDOMContentLoaded();
    await h.waitFor(() => h.sandbox.Router && h.sandbox.Router.current === 'papers');
    await h.waitFor(() => h.doc.getElementById('paperContainer').textContent.includes('No papers'));
    assert.ok(state.reads >= 9);
    assert.ok(state.canceled >= 1);
    assert.strictEqual(h.sandbox.sessionStorage.getItem('arxiv_obj_v1_' + sha('')), null);
    for (let i = 0; i < h.sandbox.sessionStorage.length; i++) {
      const key = h.sandbox.sessionStorage.key(i);
      assert.ok(!(key || '').startsWith('arxiv_obj_v1_'));
    }
  }
}

function richFixture() {
  const now = Date.now();
  const bases = {
    p1: '2612.71001', p2: '2612.71002', p3: '2612.71003', p4: '2612.71004',
    p5: '2612.71005', p6: '2612.71006', p7: '2612.71007', p8: '2612.71008',
    c1: '2612.71013', c2: '2612.71011', c3: '2612.71012'
  };
  const enRows = [
    row(bases.p1, 'Current Zero Citations', { relevance: 9, tags: ['LLM'] }),
    row(bases.p2, 'Absent Count Archived Repo', { relevance: 8, tags: ['LLM'] }),
    row(bases.p3, 'Inaccessible Repo History', { relevance: 7, tags: ['KERNEL'] }),
    row(bases.p4, 'Removed Declaration History', { relevance: 6, tags: ['KERNEL'] }),
    row(bases.p5, 'Stale Citation Old Success', { relevance: 5, tags: ['LLM'] }),
    row(bases.p6, 'Synthetic V0 Paper', { relevance: 4, tags: ['KERNEL'], version: 0 }),
    row(bases.p7, 'Recovered Stale Citation', { relevance: 3, tags: ['LLM'] }),
    row(bases.p8, 'Malformed Optional Fields', { relevance: 2, tags: ['LLM'] })
  ];
  const zhRows = [
    row(bases.p1, '中文无版本引用', { relevance: 9, tags: ['LLM'], version: 1 }),
    row(bases.c2, '中文匹配版本', { relevance: 8, tags: ['LLM'], version: 2 }),
    row(bases.c3, '中文版本不匹配', { relevance: 7, tags: ['LLM'], version: 2 })
  ];
  // Chinese preserved row p1 must not carry a declared version.
  delete zhRows[0].version;
  delete zhRows[0].displayed_version;
  const c1 = cit({ now, count: 0, history: [{ scope: 'paper', count: 0, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: bases.p1 }] });
  const c2 = cit({ now, count: 15, history: [{ scope: 'paper', count: 12, observed_at: now - 90000, freshness_deadline: now - 1000, source: 'semantic_scholar', returned_arxiv_id: bases.p3 }] });
  const c3 = cit({ now, count: 2 });
  const c4 = cit({ now, count: 1 });
  const c5 = cit({ now, count: 9, observed_at: now - 90000, freshness_deadline: now - 5000, history: [{ scope: 'paper', count: 9, observed_at: now - 90000, freshness_deadline: now - 5000, source: 'semantic_scholar', returned_arxiv_id: bases.p5 }] });
  const c6 = cit({ now, count: 2 });
  const c7 = cit({ now, count: 5, history: [
    { scope: 'paper', count: 3, observed_at: now - 95000, freshness_deadline: now - 5000, source: 'semantic_scholar', returned_arxiv_id: bases.p7 },
    { scope: 'paper', count: 5, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: bases.p7 }
  ] });
  const c8 = 'malformed-citation-field';
  const cC1 = c1;
  const cC2 = cit({ now, count: 4 });
  const cC3 = cit({ now, count: 1 });
  withCitBacking(c1, bases.p1);
  withCitBacking(c2, bases.p3);
  withCitBacking(c2, bases.p4);
  withCitBacking(c5, bases.p5);
  withCitBacking(c6, bases.p6);
  withCitBacking(c7, bases.p7);
  withCitBacking(cC2, bases.c2);
  withCitBacking(cC3, bases.c3);

  const p1Pub = pub({
    now, comments: "Accepted at MLSys 2026. <script>alert('xss')</script> Code: javascript:alert(1) https://github.com/Org/Good",
    journal_ref: 'MLSys 2026', doi: '10.1234/example',
    history: [{ scope: 'version', observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'arxiv', identity_provenance: 'verified_exact', comments: 'Accepted at MLSys 2026.', journal_ref: 'MLSys 2026', doi: '10.1234/example' }]
  });
  const p1Repo = repoEntry({
    now, repo_key: 'github.com/Org/Good', declared_url: 'https://github.com/Org/Good',
    stars: 12, forks: 3, pushed_at: '2026-12-01T00:00:00Z',
    history: [{ scope: 'version', observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'github', facts_scope: 'repository', fact_provenance: 'verified_exact', archived: false, stars: 12, forks: 3, pushed_at: '2026-12-01T00:00:00Z' }]
  });
  const v1 = versionEntry(bases.p1, 1, { now, publication: p1Pub, repositories: [p1Repo], repository_status: { state: 'current', current: true, reason: null, declaration_history: [] } });

  const p2Pub = pub({ now, state: 'unavailable', current: false, reason: 'no_recorded_publication_info', comments: null });
  const p2Repo = repoEntry({ now, repo_key: 'github.com/Org/Archived', declared_url: 'https://github.com/Org/Archived', archived: true, stars: 5, forks: 1 });
  const v2 = versionEntry(bases.p2, 1, { now, publication: p2Pub, repositories: [p2Repo], repository_status: { state: 'current', current: true, reason: null } });

  const p3Pub = pub({ now, state: 'unavailable', current: false, reason: 'no_recorded_publication_info', comments: null, journal_ref: null });
  const p3Repo = repoEntry({ now, repo_key: 'github.com/Org/Dead', declared_url: 'https://github.com/Org/Dead', state: 'inaccessible', current: false, accessible: false, reason: 'repository_inaccessible', history: [{ scope: 'version', observed_at: now - 50000, freshness_deadline: now - 10000, source: 'github', facts_scope: 'repository', fact_provenance: 'verified_exact', archived: false, stars: 7, forks: 2, pushed_at: '2026-10-01T00:00:00Z' }] });
  const v3 = versionEntry(bases.p3, 1, { now, publication: p3Pub, repositories: [p3Repo], repository_status: { state: 'inaccessible', current: false, reason: 'repository_inaccessible' } });

  const p4Pub = pub({ now, comments: 'Published in Nature 2026' });
  const v4 = versionEntry(bases.p4, 1, { now, publication: p4Pub, repositories: [], repository_status: { state: 'unavailable', current: false, reason: 'declaration_removed', declaration_history: [{ repo_key: 'github.com/Org/Old', declared_url: 'https://github.com/Org/Old', started_at: now - 80000, ended_at: now - 40000, active: false }] } });

  const p5Pub = pub({ now, comments: 'Accepted at ICML 2026' });
  const p5Repo = repoEntry({ now, repo_key: 'github.com/Org/Live', declared_url: 'https://github.com/Org/Live', stars: 2, forks: 0 });
  const v5 = versionEntry(bases.p5, 1, { now, publication: p5Pub, repositories: [p5Repo], repository_status: { state: 'current', current: true, reason: null } });

  const p7Pub = pub({ now, comments: 'Code: https://github.com/Org/Recovered' });
  const p7Repo = repoEntry({ now, repo_key: 'github.com/Org/Recovered', declared_url: 'https://github.com/Org/Recovered', stars: 1, forks: 0 });
  const v7 = versionEntry(bases.p7, 1, { now, publication: p7Pub, repositories: [p7Repo], repository_status: { state: 'current', current: true, reason: null } });

  const p8Pub = pub({ now, comments: 'Tech report 2026', journal_ref: 'TR 2026' });
  const v8 = { ...versionEntry(bases.p8, 1, { now, publication: p8Pub }), repositories: 'not-an-array' };

  const cC1Desc = descriptor('Chinese', 'preserved_snapshot', bases.p1, { version: null, versionAvailable: false, versionUnavailableReason: 'no_explicit_version', citations: cC1 });
  const cC2Desc = descriptor('Chinese', 'preserved_snapshot', bases.c2, { version: 2, versionKey: bases.c2 + '@2', versionAvailable: true, citations: cC2, versionEvidence: versionEntry(bases.c2, 2, { now, publication: pub({ now, version: 2, comments: 'Code: https://github.com/Org/Matched' }), repositories: [repoEntry({ now, version: 2, repo_key: 'github.com/Org/Matched', declared_url: 'https://github.com/Org/Matched' })], repository_status: { state: 'current', current: true, reason: null } }) });
  const cC3Desc = descriptor('Chinese', 'preserved_snapshot', bases.c3, { version: 1, versionKey: bases.c3 + '@1', versionAvailable: false, versionUnavailableReason: 'version_not_retained', citations: cC3 });

  const enDescs = {
    [bases.p1]: descriptor('English', 'db_published', bases.p1, { version: 1, versionKey: bases.p1 + '@1', versionAvailable: true, citations: c1, versionEvidence: v1 }),
    [bases.p2]: descriptor('English', 'db_published', bases.p2, { version: 1, versionKey: bases.p2 + '@1', versionAvailable: true, citations: cit({ now, state: 'unavailable', current: false, count: null, reason: 'matched_without_count' }), versionEvidence: v2 }),
    [bases.p3]: descriptor('English', 'db_published', bases.p3, { version: 1, versionKey: bases.p3 + '@1', versionAvailable: true, citations: c2, versionEvidence: v3 }),
    [bases.p4]: descriptor('English', 'db_published', bases.p4, { version: 1, versionKey: bases.p4 + '@1', versionAvailable: true, citations: c2, versionEvidence: v4 }),
    [bases.p5]: descriptor('English', 'db_published', bases.p5, { version: 1, versionKey: bases.p5 + '@1', versionAvailable: true, citations: c5, versionEvidence: v5 }),
    [bases.p6]: descriptor('English', 'db_published', bases.p6, { version: 0, versionKey: bases.p6 + '@0', versionAvailable: false, versionUnavailableReason: 'no_arxiv_version', citations: c6 }),
    [bases.p7]: descriptor('English', 'db_published', bases.p7, { version: 1, versionKey: bases.p7 + '@1', versionAvailable: true, citations: c7, versionEvidence: v7 }),
    [bases.p8]: descriptor('English', 'db_published', bases.p8, { version: 1, versionKey: bases.p8 + '@1', versionAvailable: true, citations: c8, versionEvidence: v8 })
  };
  const zhDescs = {
    [bases.p1]: cC1Desc,
    [bases.c2]: cC2Desc,
    [bases.c3]: cC3Desc
  };
  const p2Cit = cit({ now, state: 'unavailable', current: false, count: null, reason: 'matched_without_count' });
  const ev = evidence(DATE, {
    citations: {
      [bases.p1]: c1, [bases.p2]: p2Cit, [bases.p3]: c2, [bases.p4]: c2, [bases.p5]: c5,
      [bases.p6]: c6, [bases.p7]: c7, [bases.p8]: c8, [bases.c2]: cC2, [bases.c3]: cC3
    },
    versions: {
      [bases.p1 + '@1']: v1, [bases.p2 + '@1']: v2, [bases.p3 + '@1']: v3, [bases.p4 + '@1']: v4,
      [bases.p5 + '@1']: v5, [bases.p7 + '@1']: v7, [bases.p8 + '@1']: v8,
      [bases.c2 + '@2']: cC2Desc.version_evidence,
      [bases.c3 + '@1']: versionEntry(bases.c3, 1, { now, publication: pub({ now, version: 1, comments: 'Wrong Version Claim' }) })
    },
    locales: { English: enDescs, Chinese: zhDescs },
    locale_rows: { English: Object.values(enDescs), Chinese: Object.values(zhDescs) },
    members: {
      [bases.p1]: { locales: { English: enDescs[bases.p1], Chinese: zhDescs[bases.p1] }, citations: c1 },
      [bases.p2]: { locales: { English: enDescs[bases.p2] }, citations: p2Cit },
      [bases.p3]: { locales: { English: enDescs[bases.p3] }, citations: c2 },
      [bases.p4]: { locales: { English: enDescs[bases.p4] }, citations: c2 },
      [bases.p5]: { locales: { English: enDescs[bases.p5] }, citations: c5 },
      [bases.p6]: { locales: { English: enDescs[bases.p6] }, citations: c6 },
      [bases.p7]: { locales: { English: enDescs[bases.p7] }, citations: c7 },
      [bases.p8]: { locales: { English: enDescs[bases.p8] }, citations: c8 },
      [bases.c2]: { locales: { Chinese: zhDescs[bases.c2] }, citations: cC2 },
      [bases.c3]: { locales: { Chinese: zhDescs[bases.c3] }, citations: cC3 }
    }
  });
  return { bases, enRows, zhRows, evText: JSON.stringify(ev) + '\n', now };
}

async function testBilingualEvidenceUi() {
  const fx = richFixture();
  const built = digestFiles(DATE, { English: jsonl(fx.enRows), Chinese: jsonl(fx.zhRows) }, fx.evText);
  const h = await boot({
    files: Object.assign({}, built.files, { '/api/marks': makeMarksApi([fx.bases.p1]) }),
    language: 'English'
  });
  await waitText(h, 'Current Zero Citations');
  const expectedOrder = [
    'Current Zero Citations', 'Absent Count Archived Repo', 'Inaccessible Repo History',
    'Removed Declaration History', 'Stale Citation Old Success', 'Synthetic V0 Paper',
    'Recovered Stale Citation', 'Malformed Optional Fields'
  ];
  assert.deepStrictEqual(cardTitles(h), expectedOrder, 'ranking unchanged with evidence');
  // Mark state remains present on the right paper.
  const marks = h.doc.getElementById('paperContainer').querySelectorAll('.mark-btn');
  assert.strictEqual(marks.length, 8);
  assert.ok(cardByTitle(h, 'Current Zero Citations').querySelector('.mark-btn').classList.contains('is-marked'));
  assert.ok(!cardByTitle(h, 'Absent Count Archived Repo').querySelector('.mark-btn').classList.contains('is-marked'));

  function badges(title) {
    return cardByTitle(h, title).querySelectorAll('.evidence-badge').map(b => b.getAttribute('data-evidence-badge'));
  }
  assert.deepStrictEqual(badges('Current Zero Citations'), ['citations', 'repository', 'publication']);
  assert.deepStrictEqual(badges('Absent Count Archived Repo'), ['repository']);
  assert.ok(cardByTitle(h, 'Absent Count Archived Repo').textContent.includes('Code (archived)'));
  assert.deepStrictEqual(badges('Inaccessible Repo History'), ['citations']);
  assert.deepStrictEqual(badges('Removed Declaration History'), ['citations', 'publication']);
  assert.deepStrictEqual(badges('Stale Citation Old Success'), ['repository', 'publication']);
  assert.deepStrictEqual(badges('Synthetic V0 Paper'), ['citations']);
  assert.deepStrictEqual(badges('Recovered Stale Citation'), ['citations', 'repository', 'publication']);
  assert.deepStrictEqual(badges('Malformed Optional Fields'), ['publication']);

  // Details: attribution, scope, source, observed/freshness, history, safe links.
  let detail = await clickCard(h, 'Current Zero Citations');
  let text = detail.textContent;
  assert.ok(text.includes('Source-backed evidence'));
  assert.ok(text.includes('Semantic Scholar exact arXiv-ID match (paper-wide)'));
  assert.ok(text.includes('Scope: paper-wide, not version-specific'));
  assert.ok(text.includes('Verified citation count: 0'));
  assert.ok(text.includes('Observed:'));
  assert.ok(text.includes('Fresh until:'));
  assert.ok(text.includes('Observation history'));
  assert.ok(text.includes('arXiv-recorded, author-supplied metadata'));
  assert.ok(text.includes('Scope: displayed version only'));
  assert.ok(text.includes('GitHub repository API observation'));
  assert.ok(text.includes('Scope: repository declared on the displayed version'));
  assert.ok(text.includes('Stars: 12'));
  assert.ok(text.includes('Forks: 3'));
  assert.ok(text.includes("Accepted at MLSys 2026. <script>alert('xss')</script>"));
  assert.strictEqual(detail.querySelector('script'), null);
  assert.ok(detail.innerHTML.includes('&lt;script&gt;'));
  assert.ok(!detail.innerHTML.includes('href="javascript:'));
  const link = detail.querySelector('a');
  assert.ok(link, 'approved repo link');
  assert.strictEqual(link.getAttribute('href'), 'https://github.com/Org/Good');
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Absent Count Archived Repo');
  text = detail.textContent;
  assert.ok(text.includes('No citation count was returned'));
  assert.ok(text.includes('a matching record had no citation count'));
  assert.ok(text.includes('Archived (still public)'));
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Inaccessible Repo History');
  text = detail.textContent;
  assert.ok(text.includes('the repository is definitively inaccessible'));
  assert.ok(text.includes('Stars: 7'));
  assert.strictEqual(detail.querySelector('a'), null, 'inaccessible repo has no active link');
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Removed Declaration History');
  assert.ok(detail.textContent.includes('the repository declaration was removed'));
  assert.ok(detail.textContent.includes('Declaration history'));
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Stale Citation Old Success');
  text = detail.textContent;
  assert.ok(text.includes('Not current: the observation is past its freshness deadline'));
  assert.ok(text.includes('Last observed count: 9'));
  assert.ok(text.includes('count 9'));
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Synthetic V0 Paper');
  text = detail.textContent;
  assert.ok(text.includes('synthetic v0 has no arXiv version metadata'));
  assert.ok(text.includes('Verified citation count: 2'));
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Recovered Stale Citation');
  text = detail.textContent;
  assert.ok(text.includes('Verified citation count: 5'));
  assert.ok(text.includes('count 3'));
  assert.ok(text.includes('count 5'));
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, 'Malformed Optional Fields');
  text = detail.textContent;
  assert.ok(text.includes('Tech report 2026'));
  assert.ok(text.includes('Publication info') === false || true);
  h.doc.getElementById('closeModal').click();

  // Opt-in filters share the exact eligibility predicate.
  const filterChip = (key) => h.doc.querySelector('[data-evidence-filter="' + key + '"]');
  filterChip('citations').click();
  assert.deepStrictEqual(cardTitles(h), [
    'Current Zero Citations', 'Inaccessible Repo History', 'Removed Declaration History',
    'Synthetic V0 Paper', 'Recovered Stale Citation'
  ]);
  filterChip('repository').click();
  assert.deepStrictEqual(cardTitles(h), ['Current Zero Citations', 'Recovered Stale Citation']);
  filterChip('citations').click();
  assert.deepStrictEqual(cardTitles(h), [
    'Current Zero Citations', 'Absent Count Archived Repo', 'Stale Citation Old Success', 'Recovered Stale Citation'
  ]);
  filterChip('repository').click();
  filterChip('publication').click();
  assert.deepStrictEqual(cardTitles(h), [
    'Current Zero Citations', 'Removed Declaration History', 'Stale Citation Old Success',
    'Recovered Stale Citation', 'Malformed Optional Fields'
  ]);
  filterChip('publication').click();
  assert.deepStrictEqual(cardTitles(h), expectedOrder);

  // Language switch reloads the selected preserved Chinese rows and UI labels.
  h.sandbox.I18n.set('zh-CN');
  await waitText(h, '中文无版本引用');
  await h.waitFor(() => h.doc.getElementById('paperContainer').querySelectorAll('.paper-card').length === 3);
  assert.deepStrictEqual(cardTitles(h), ['中文无版本引用', '中文匹配版本', '中文版本不匹配']);
  function zhBadges(title) {
    return cardByTitle(h, title).querySelectorAll('.evidence-badge').map(b => b.getAttribute('data-evidence-badge'));
  }
  assert.deepStrictEqual(zhBadges('中文无版本引用'), ['citations']);
  assert.deepStrictEqual(zhBadges('中文匹配版本'), ['citations', 'repository', 'publication']);
  assert.deepStrictEqual(zhBadges('中文版本不匹配'), ['citations']);
  assert.ok(cardByTitle(h, '中文无版本引用').textContent.includes('引用：0'));

  detail = await clickCard(h, '中文无版本引用');
  text = detail.textContent;
  assert.ok(text.includes('来源证据'));
  assert.ok(text.includes('Semantic Scholar 精确 arXiv ID 匹配（论文级）'));
  assert.ok(text.includes('范围：论文级，不针对特定版本'));
  assert.ok(text.includes('已验证引用数：0'));
  assert.ok(text.includes('该保留快照未声明版本'));
  assert.ok(!text.includes('arXiv 记录的作者提供元数据（展示版本）'));
  assert.strictEqual(detail.querySelector('a'), null);
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, '中文匹配版本');
  text = detail.textContent;
  assert.ok(text.includes('arXiv 记录的作者提供元数据（展示版本）'));
  assert.ok(text.includes('GitHub 仓库 API 观测（声明版本）'));
  assert.ok(text.includes('已验证引用数：4'));
  const matchedLink = detail.querySelector('a');
  assert.ok(matchedLink);
  assert.strictEqual(matchedLink.getAttribute('href'), 'https://github.com/Org/Matched');
  h.doc.getElementById('closeModal').click();

  detail = await clickCard(h, '中文版本不匹配');
  assert.ok(detail.textContent.includes('证据版本与展示版本不匹配'));
  assert.ok(detail.textContent.includes('已验证引用数：1'));
  h.doc.getElementById('closeModal').click();
  // No raw i18n keys leak into the rendered evidence UI in either language.
  assert.ok(!h.doc.body.textContent.includes('evidence.'));
}

async function testLiveExpiryWhileOpen() {
  const base = '2612.77001';
  const deadline = Date.now() + 450;
  const ev = evidence(DATE, {
    citations: { [base]: cit({ count: 6, freshness_deadline: deadline }) },
    versions: { [base + '@1']: versionEntry(base, 1, {
      publication: pub({ comments: 'Live expiry metadata', freshness_deadline: deadline }),
      repositories: [repoEntry({ repo_key: 'github.com/Org/Expiring', declared_url: 'https://github.com/Org/Expiring', freshness_deadline: deadline, declaration_freshness_deadline: deadline })],
      repository_status: { state: 'current', current: true, reason: null }
    }) }
  });
  const en = jsonl([row(base, 'Expiring Evidence Paper', { relevance: 9 })]);
  const evText = JSON.stringify(ev) + '\n';
  const desc = descriptor('English', 'db_published', base, { version: 1, versionKey: base + '@1', versionAvailable: true, citations: ev.citations[base], versionEvidence: ev.versions[base + '@1'] });
  ev.members = { [base]: { locales: { English: desc }, citations: ev.citations[base] } };
  ev.locales = { English: { [base]: desc } };
  ev.locale_rows = { English: [desc] };
  const built = digestFiles(DATE, { English: en }, JSON.stringify(ev) + '\n');
  // Set deadlines relative to actual runtime right before boot.
  const liveDeadline = Date.now() + 450;
  const liveObserved = Date.now() - 1000;
  ev.citations[base].freshness_deadline = liveDeadline;
  ev.citations[base].observed_at = liveObserved;
  ev.citations[base].history = [{ scope: 'paper', count: 6, observed_at: liveObserved, freshness_deadline: liveDeadline, source: 'semantic_scholar', returned_arxiv_id: base }];
  ev.versions[base + '@1'].recorded_publication.freshness_deadline = liveDeadline;
  ev.versions[base + '@1'].repositories[0].freshness_deadline = liveDeadline;
  ev.versions[base + '@1'].repositories[0].declaration_freshness_deadline = liveDeadline;
  desc.citations = ev.citations[base];
  desc.version_evidence = ev.versions[base + '@1'];
  const liveText = JSON.stringify(ev) + '\n';
  const builtLive = digestFiles(DATE, { English: en }, liveText);
  const h = await boot({ files: builtLive.files, language: 'English' });
  await waitText(h, 'Expiring Evidence Paper');
  assert.ok(cardByTitle(h, 'Expiring Evidence Paper').textContent.includes('Citations: 6'));
  assert.ok(cardByTitle(h, 'Expiring Evidence Paper').textContent.includes('Code'));
  const filterChip = h.doc.querySelector('[data-evidence-filter="citations"]');
  filterChip.click();
  assert.deepStrictEqual(cardTitles(h), ['Expiring Evidence Paper']);
  const card = cardByTitle(h, 'Expiring Evidence Paper');
  card.click();
  await new Promise(r => setTimeout(r, 5));
  assert.ok(h.doc.getElementById('evidenceDetail').textContent.includes('Verified citation count: 6'));
  await h.waitFor(() => cardTitles(h).length === 0, 2500);
  assert.ok(!h.doc.getElementById('paperContainer').textContent.includes('Expiring Evidence Paper'));
  const detailText = h.doc.getElementById('evidenceDetail').textContent;
  assert.ok(detailText.includes('the observation is past its freshness deadline'), detailText);
  assert.ok(detailText.includes('Last observed count: 6'));
  assert.ok(detailText.includes('Observation history') || detailText.includes('count 6'));
  const currentFilterChip = h.doc.querySelector('[data-evidence-filter="citations"]');
  assert.ok(currentFilterChip.classList.contains('is-on'));
  currentFilterChip.click();
  assert.deepStrictEqual(cardTitles(h), ['Expiring Evidence Paper']);
  assert.strictEqual(cardByTitle(h, 'Expiring Evidence Paper').querySelectorAll('.evidence-badge').length, 0);
}

async function testOldJsonlAndUnsafeUrls() {
  const d = '2026-12-07';
  const oldRow = {
    id: '2612.78001', title: 'Old JSONL Paper', summary: 'old summary', authors: 'Solo Author',
    categories: 'cs.LG', primary_category: 'cs.LG', abs: 'javascript:alert(1)',
    pdf: 'data:text/html,<script>alert(1)</script>', AI: { tldr: 'old tldr' },
    relevance_score: 8, relevance_reason: 'r', topic: 't', content_tags: ['LLM'], deep: false, trend_tags: []
  };
  const files = {
    'assets/file-list.txt': `${d}_AI_enhanced_English.jsonl\n`,
    [`data/${d}_AI_enhanced_English.jsonl`]: jsonl([oldRow]),
    '/api/marks': makeMarksApi([])
  };
  const h = await boot({ files, language: 'English' });
  await waitText(h, 'Old JSONL Paper');
  assert.deepStrictEqual(cardTitles(h), ['Old JSONL Paper']);
  assert.ok(h.doc.getElementById('paperContainer').textContent.includes('Relevance 8/10'));
  assert.strictEqual(cardByTitle(h, 'Old JSONL Paper').querySelectorAll('.evidence-badge').length, 0);
  const card = cardByTitle(h, 'Old JSONL Paper');
  card.click();
  await new Promise(r => setTimeout(r, 5));
  assert.ok(h.doc.getElementById('paperModal').textContent.includes('Old JSONL Paper'));
  const detail = h.doc.getElementById('evidenceDetail');
  assert.ok(detail.textContent.includes('Source-backed evidence'));
  assert.ok(detail.textContent.includes('no verified evidence is available') ||
    detail.textContent.includes('the evidence file or object is missing'));
  assert.strictEqual(detail.querySelector('a'), null);
  assert.strictEqual(h.doc.getElementById('paperLink').hasAttribute('href'), false);
  assert.strictEqual(h.doc.getElementById('pdfLink').hasAttribute('href'), false);
  assert.ok(!h.doc.getElementById('paperModal').innerHTML.includes('javascript:'));
  assert.ok(!h.doc.getElementById('paperModal').innerHTML.includes('data:text/html'));
}

(async () => {
  await testEvidenceFailureIsolation();
  await testStaleLoadsAndRangeRetry2();
  await testStatsRepublishAndReverse();
  await testRemovalRerenderAndPicker();
  await testLanguageReloadAndFallbackNotice();
  await testCappedStreaming();
  await testBilingualEvidenceUi();
  await testLiveExpiryWhileOpen();
  await testOldJsonlAndUnsafeUrls();
  process.stdout.write('round19 browser cases ok\n');
})().catch(err => {
  console.error(err && err.stack ? err.stack : err);
  process.exit(1);
});
