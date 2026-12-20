'use strict';

const assert = require('assert/strict');
const fs = require('fs');
const path = require('path');
const { createHarness } = require('./round19_page_harness.js');

function clone(value) {
  return JSON.parse(JSON.stringify(value));
}

function jsonl(records) {
  return records.map((record) => JSON.stringify(record)).join('\n') + '\n';
}

function makeHarness(options) {
  const dates = options.dates || [];
  const files = {};
  files['assets/file-list.txt'] = dates
    .map((date) => `data/${date}_AI_enhanced_${options.languageName || 'English'}.jsonl`)
    .join('\n') + (dates.length ? '\n' : '');
  dates.forEach((date) => {
    files[`data/${date}_AI_enhanced_${options.languageName || 'English'}.jsonl`] =
      options.fileTexts[date] || '';
  });
  files['assets/trend-taxonomy.json'] = JSON.stringify({ sub: [] });

  const marks = new Map();
  (options.marksSeed || []).forEach((item) => marks.set(String(item.id), item));
  const savedPayloads = [];

  const harness = createHarness({
    localStorage: { arxiv_lang: options.language || 'en' },
    files
  });
  const originalFetch = harness.sandbox.fetch;
  harness.sandbox.fetch = async function (url, opts) {
    url = String(url);
    opts = opts || {};
    const method = String(opts.method || 'GET').toUpperCase();
    if (url === '/api/marks' || url.startsWith('/api/marks/')) {
      if (url === '/api/marks' && method === 'GET') {
        return harness.makeResponse({
          status: 200,
          bytes: JSON.stringify({ marks: Array.from(marks.values()) })
        });
      }
      if (method === 'PUT') {
        const id = decodeURIComponent(url.slice('/api/marks/'.length));
        const body = JSON.parse(opts.body || '{}');
        marks.set(id, Object.assign({ id, marked_at: Date.now() }, body));
        savedPayloads.push({ id, body });
        return harness.makeResponse({ status: 200, bytes: JSON.stringify({ ok: true }) });
      }
      if (method === 'DELETE') {
        const id = decodeURIComponent(url.slice('/api/marks/'.length));
        marks.delete(id);
        return harness.makeResponse({ status: 200, bytes: JSON.stringify({ ok: true }) });
      }
    }
    if (url.startsWith('/api/review')) {
      if (method === 'POST') {
        return harness.makeResponse({ status: 200, bytes: JSON.stringify({}) });
      }
      return harness.makeResponse({ status: 200, bytes: JSON.stringify({ results: {} }) });
    }
    return originalFetch(url, opts);
  };
  harness._marks = marks;
  harness._savedPayloads = savedPayloads;
  return harness;
}

async function bootPapers(options) {
  const harness = makeHarness(options);
  harness.fireDOMContentLoaded();
  await harness.waitFor(() => {
    if (!harness.sandbox.Router || harness.sandbox.Router.current !== 'papers') return false;
    const hasCards = harness.doc.querySelectorAll('.paper-card').length > 0;
    const empty = harness.doc.querySelectorAll('.empty-state').some((node) =>
      node.getAttribute('data-empty-state') != null
    );
    return hasCards || empty;
  }, 6000);
  return harness;
}

function cards(harness) {
  return harness.doc.querySelectorAll('.paper-card');
}

function cardIds(harness) {
  return cards(harness).map((card) => card.getAttribute('data-paper-id'));
}

function cardFor(harness, id) {
  return cards(harness).find((card) => card.getAttribute('data-paper-id') === String(id)) || null;
}

function badgesIn(node, selector) {
  return node ? node.querySelectorAll(selector) : [];
}

function basisOfCard(card) {
  const map = { organization: false, lab: false, author: false, project: false };
  badgesIn(card, '.verified-badge').forEach((badge) => {
    const key = badge.getAttribute('data-verified-basis');
    if (Object.prototype.hasOwnProperty.call(map, key)) map[key] = true;
  });
  return map;
}

function filterButton(harness, kind, key) {
  return harness.doc.querySelectorAll(kind === 'verified' ? '.verified-filter' : '.evidence-filter')
    .find((node) => node.getAttribute(kind === 'verified' ? 'data-verified-filter' : 'data-evidence-filter') === key);
}

function clickFilter(harness, kind, key) {
  const button = filterButton(harness, kind, key);
  assert.ok(button, `missing ${kind} filter ${key}`);
  button.click();
}

function setSearch(harness, text) {
  const input = harness.doc.getElementById('textSearchInput');
  input.value = text;
  input.dispatchEvent({ type: 'input' });
}

function clearSearch(harness) {
  harness.doc.getElementById('textSearchClear').click();
}

function matchedIds(harness) {
  return cards(harness)
    .filter((card) => card.querySelector('.match-badge'))
    .map((card) => card.getAttribute('data-paper-id'));
}

function openCardDetail(harness, id) {
  const card = cardFor(harness, id);
  assert.ok(card, `missing card ${id}`);
  card.click();
  assert.equal(harness.doc.getElementById('paperModal').hidden, false);
  return harness.doc.getElementById('modalBody');
}

function closeDetail(harness) {
  harness.doc.getElementById('closeModal').click();
}

function componentRows(modal) {
  return modal.querySelectorAll('.quality-components tbody tr').map((row) => ({
    component: row.getAttribute('data-component'),
    state: row.getAttribute('data-state'),
    text: row.textContent
  }));
}

async function switchLanguage(harness, language) {
  harness.sandbox.I18n.set(language);
  await harness.waitFor(() => harness.sandbox.I18n.get() === language &&
    harness.doc.querySelectorAll('.paper-card').length > 0, 6000);
}

async function waitForIds(harness, expected) {
  await harness.waitFor(() => cardIds(harness).join(',') === expected.join(','), 6000);
  assert.deepEqual(cardIds(harness), expected);
}

function parseTask5(scenario, harness) {
  const parsed = harness.sandbox.Curated.parseJsonl(scenario.task5_curated, '2026-12-10', {});
  assert.equal(parsed.recordKind, 'curated');
  assert.equal(parsed.rejected, 0);
  assert.deepEqual(Array.from(parsed, (paper) => paper.id), ['2605.10004', '2605.10005', '2605.10003']);
  assert.deepEqual(Array.from(parsed, (paper) => paper.relevance_score), [9, 10, 8]);
  assert.deepEqual(Array.from(parsed, (paper) => paper.serverIndex), [0, 1, 2]);
}

async function task5Scenario(scenario) {
  const harness = await bootPapers({
    dates: ['2026-12-10'],
    fileTexts: { '2026-12-10': scenario.task5_curated },
    language: 'en'
  });
  parseTask5(scenario, harness);

  const ids = ['2605.10004', '2605.10005', '2605.10003'];
  await waitForIds(harness, ids);
  assert.equal(harness.doc.getElementById('sortToggle').textContent, 'Quality');
  assert.equal(harness.doc.querySelectorAll('.trusted-tag').length, 0);
  assert.equal(harness.doc.querySelectorAll('.legacy-tag').length, 0);

  const badges = cards(harness).map((card) => card.querySelector('.quality-badge'));
  assert.equal(badges.length, 3);
  assert.match(badges[0].textContent, /#1/);
  assert.match(badges[0].textContent, /45\.5/);
  assert.equal(badges[0].getAttribute('data-quality-rank'), '1');
  assert.equal(badges[0].getAttribute('data-quality-score'), '45.5');
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.10004')),
    { organization: true, lab: false, author: false, project: true });
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.10005')),
    { organization: false, lab: false, author: true, project: false });
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.10003')),
    { organization: true, lab: false, author: true, project: false });
  assert.match(cardFor(harness, '2605.10004').querySelector('.relevance-badge').textContent, /9/);

  const verifiedFilters = harness.doc.querySelectorAll('.verified-filter');
  assert.equal(verifiedFilters.length, 4);
  assert.deepEqual(verifiedFilters.map((node) => node.getAttribute('data-verified-filter')),
    ['organization', 'lab', 'author', 'project']);
  assert.ok(verifiedFilters.some((node) => node.textContent === 'Organization / university'));
  const promote = harness.doc.querySelectorAll('[data-personalize-promote]')[0];
  assert.ok(promote);
  assert.equal(promote.getAttribute('aria-pressed'), 'false');

  let modal = openCardDetail(harness, '2605.10004');
  assert.equal(modal.querySelector('[data-work-id]').getAttribute('data-work-id'), '—');
  assert.match(modal.querySelector('[data-curated-matches]').textContent, /I1002/);
  assert.equal(modal.querySelectorAll('.trusted-section').length, 0);
  assert.equal(modal.querySelectorAll('.trusted-tag').length, 0);
  const rows = componentRows(modal);
  assert.equal(rows.length, 7);
  assert.deepEqual(rows.map((row) => row.component), [
    'relevance', 'engineering_innovation', 'experiment_credibility',
    'author_track_record', 'organization_lab', 'code_reproducibility', 'venue'
  ]);
  assert.equal(rows.find((row) => row.component === 'engineering_innovation').state, 'unknown');
  assert.equal(rows.find((row) => row.component === 'experiment_credibility').state, 'unknown');
  assert.match(modal.textContent, /Unknown/);
  closeDetail(harness);

  await switchLanguage(harness, 'zh-CN');
  await harness.waitFor(() => harness.doc.getElementById('sortToggle').textContent === '质量' &&
    cards(harness).some((card) => /第 1 名/.test(card.textContent)), 6000);
  assert.ok(filterButton(harness, 'verified', 'organization').textContent.includes('机构/高校'));
  assert.match(cardFor(harness, '2605.10004').querySelector('.quality-badge').textContent, /第 1 名/);
  modal = openCardDetail(harness, '2605.10004');
  assert.match(modal.textContent, /未知/);
  closeDetail(harness);

  await switchLanguage(harness, 'en');
  await harness.waitFor(() => harness.doc.getElementById('sortToggle').textContent === 'Quality', 6000);
  clickFilter(harness, 'verified', 'organization');
  assert.deepEqual(cardIds(harness), ['2605.10004', '2605.10003']);
  clickFilter(harness, 'verified', 'project');
  assert.deepEqual(cardIds(harness), ['2605.10004']);
  clickFilter(harness, 'verified', 'lab');
  assert.equal(cards(harness).length, 0);
  const empty = harness.doc.querySelectorAll('.empty-state')[0];
  assert.equal(empty.getAttribute('data-empty-state'), 'filtered');

  return { cards: 3, languages: ['en', 'zh-CN'], emptyState: 'filtered' };
}

function injectLegacyTrust(text, id) {
  const lines = text.trim().split('\n').filter(Boolean).map((line) => JSON.parse(line));
  const record = lines.find((item) => item.id === id);
  assert.ok(record, `missing record ${id} to inject legacy trust`);
  record.trusted_author_matches = ['Legacy Booster'];
  record.trusted_institution_matches = ['Legacy Organization'];
  record.base_relevance_score = 7;
  record.trusted_relevance_boost = 2;
  return lines.map((item) => JSON.stringify(item)).join('\n') + '\n';
}

function parsedRecord(harness, record) {
  const parsed = harness.sandbox.Curated.parseJsonl(JSON.stringify(record) + '\n', '2026-12-11', {});
  return parsed;
}

function negativeParseChecks(scenario, harness) {
  const C = harness.sandbox.Curated;
  const baseLines = scenario.publisher_dates['2026-12-11'].trim().split('\n').filter(Boolean);
  const base = JSON.parse(baseLines.find((line) => JSON.parse(line).id === '2605.90001'));
  const validInjected = injectLegacyTrust(JSON.stringify(base) + '\n', '2605.90001');
  const injectedParsed = C.parseJsonl(validInjected, '2026-12-11', {});
  assert.equal(injectedParsed.recordKind, 'curated');
  assert.equal(injectedParsed.length, 1);
  assert.equal(injectedParsed.rejected, 0);
  assert.equal(injectedParsed[0].trusted_author_matches, undefined);
  assert.equal(injectedParsed[0].trusted_institution_matches, undefined);
  assert.equal(injectedParsed[0].base_relevance_score, undefined);
  assert.equal(injectedParsed[0].trusted_relevance_boost, undefined);
  assert.deepEqual(
    Object.assign({}, C.verifiedBasis(injectedParsed[0])),
    { organization: true, lab: false, author: true, project: true }
  );
  assert.deepEqual(
    Object.assign({}, C.verifiedBasis({
      recordKind: 'legacy',
      trusted_author_matches: ['Legacy Booster'],
      trusted_institution_matches: ['Legacy Organization'],
      relevance_score: 10
    })),
    { organization: false, lab: false, author: false, project: false }
  );

  const cases = {
    unverified_status(record) {
      record.identity_resolution.identity_status = 'identity_unverified';
    },
    legacy_provenance(record) {
      record.identity_resolution.identity_provenance = 'legacy_unverified';
    },
    conflict(record) {
      record.identity_resolution.conflicts = ['affiliation_conflict'];
    },
    empty_endorsements(record) {
      record.identity_resolution.endorsements = [];
    },
    bogus_endorsement(record) {
      record.identity_resolution.endorsements = ['bogus'];
    },
    unbacked_endorsement(record) {
      record.identity_resolution.matched_organizations = [];
    },
    unverified_project_match(record) {
      record.identity_resolution.matched_projects[0].verified = false;
    },
    missing_rank(record) {
      delete record.quality_rank;
    },
    forged_tags(record) {
      record.quality_tags = record.quality_tags.concat(['verified_lab']);
    },
    false_curated(record) {
      record.curated = false;
    },
    missing_fingerprint(record) {
      record.identity_resolution.resolution_fingerprint = '';
    },
    forged_top_level_provenance(record) {
      record.identity_provenance = 'legacy_unverified';
    },
    forged_score(record) {
      record.quality_score = 99.0;
    }
  };
  Object.keys(cases).forEach((name) => {
    const record = clone(base);
    cases[name](record);
    const parsed = parsedRecord(harness, record);
    assert.equal(parsed.recordKind, 'curated', name);
    assert.equal(parsed.length, 0, `forged record ${name} was accepted`);
    assert.equal(parsed.rejected, 1, `forged record ${name} was not counted`);
  });

  const legacyRow = {
    id: 'legacy-row-in-curated', title: 'Legacy in curated', summary: 'old',
    authors: ['Old Author'], categories: ['cs.LG'], primary_category: 'cs.LG',
    relevance_score: 9, base_relevance_score: 7,
    trusted_author_matches: ['Legacy Booster'], trusted_institution_matches: []
  };
  const mixed = parsedRecord(harness, base);
  assert.equal(mixed.length, 1);
  const mixedFile = JSON.stringify(base) + '\n' + JSON.stringify(legacyRow) + '\n';
  const mixedParsed = C.parseJsonl(mixedFile, '2026-12-11', {});
  assert.equal(mixedParsed.recordKind, 'curated');
  assert.deepEqual(Array.from(mixedParsed, (paper) => paper.id), ['2605.90001']);
  assert.equal(mixedParsed.rejected, 1);

  const taskRawLines = scenario.task5_curated.trim().split('\n').map((line) => JSON.parse(line));
  const taskRecord = clone(taskRawLines[0]);
  taskRecord.identity.status = 'identity_unverified';
  const taskNegative = parsedRecord(harness, taskRecord);
  assert.equal(taskNegative.recordKind, 'curated');
  assert.equal(taskNegative.length, 0);
  assert.equal(taskNegative.rejected, 1);

  const emptyParsed = C.parseJsonl('', '2026-12-11', {});
  assert.equal(emptyParsed.recordKind, 'empty');
  assert.equal(emptyParsed.length, 0);
  const legacyOnly = C.parseJsonl(JSON.stringify(legacyRow) + '\n', '2026-12-11', {});
  assert.equal(legacyOnly.recordKind, 'legacy');
  assert.equal(legacyOnly.length, 1);
  assert.equal(legacyOnly[0].recordKind, 'legacy');

  const curatedA = { recordKind: 'curated', qualityRank: 2, qualityScore: 90, qualityCoverage: 0.5,
    relevance_score: 9, id: 'b', serverIndex: 0, date: '2026-12-10' };
  const curatedB = { recordKind: 'curated', qualityRank: 1, qualityScore: 10, qualityCoverage: 0.5,
    relevance_score: 10, id: 'a', serverIndex: 1, date: '2026-12-11' };
  assert.ok(C.compareDefaultOrder(curatedA, curatedB, false) > 0);
  assert.ok(C.compareDefaultOrder(curatedA, curatedB, true) < 0);
  assert.ok(C.compareDateOrder(curatedB, curatedA) < 0);
  const legacy = { recordKind: 'legacy', relevance_score: 8, serverIndex: 0, date: '2026-12-11' };
  assert.ok(C.compareDefaultOrder(legacy, curatedA, false) > 0);

  return { forgedCases: Object.keys(cases).length + 1, mixedAccepted: 1 };
}

async function publisherScenario(scenario) {
  const baseDay = injectLegacyTrust(scenario.publisher_dates['2026-12-11'], '2605.90001');
  const harness = await bootPapers({
    dates: ['2026-12-10', '2026-12-11'],
    fileTexts: {
      '2026-12-10': scenario.publisher_dates['2026-12-10'],
      '2026-12-11': baseDay
    },
    language: 'en'
  });
  const neg = negativeParseChecks(scenario, harness);

  await waitForIds(harness, ['2605.90001', '2605.90003']);
  assert.equal(harness.doc.getElementById('sortToggle').textContent, 'Quality');
  assert.equal(harness.doc.querySelectorAll('.trusted-tag').length, 0);

  harness.sandbox.Store.setRange('2026-12-10', '2026-12-11');
  await waitForIds(harness, ['2605.90001', '2605.90003', '2605.90002']);
  assert.equal(harness.doc.querySelectorAll('.legacy-tag').length, 0);
  const p2 = cardFor(harness, '2605.90002');
  assert.deepEqual(basisOfCard(p2), { organization: true, lab: false, author: true, project: false });
  assert.equal(badgesIn(p2, '.verified-badge[data-verified-basis="project"]').length, 0);
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.90001')),
    { organization: true, lab: false, author: true, project: true });

  setSearch(harness, 'Legacy Booster');
  await harness.waitFor(() => cards(harness).length === 3, 2000);
  await new Promise((resolve) => setTimeout(resolve, 180));
  assert.deepEqual(matchedIds(harness), []);
  clearSearch(harness);
  clearSearch(harness);

  setSearch(harness, 'Jane Researcher');
  await harness.waitFor(() => matchedIds(harness).join(',') === '2605.90002', 3000);
  await waitForIds(harness, ['2605.90001', '2605.90003', '2605.90002']);
  const promote = harness.doc.querySelectorAll('[data-personalize-promote]')[0];
  promote.click();
  await waitForIds(harness, ['2605.90002', '2605.90001', '2605.90003']);
  assert.equal(harness.doc.querySelectorAll('[data-personalize-promote]')[0].getAttribute('aria-pressed'), 'true');
  harness.doc.querySelectorAll('[data-personalize-promote]')[0].click();
  await waitForIds(harness, ['2605.90001', '2605.90003', '2605.90002']);
  clearSearch(harness);
  clearSearch(harness);

  setSearch(harness, 'FlashAttention');
  await harness.waitFor(() => matchedIds(harness).join(',') === '2605.90001', 3000);
  clearSearch(harness);
  clearSearch(harness);

  const sortToggle = harness.doc.getElementById('sortToggle');
  sortToggle.click();
  assert.equal(sortToggle.textContent, 'Relevance');
  assert.deepEqual(cardIds(harness), ['2605.90003', '2605.90001', '2605.90002']);
  sortToggle.click();
  assert.equal(sortToggle.textContent, 'Date');
  assert.deepEqual(cardIds(harness), ['2605.90001', '2605.90003', '2605.90002']);
  sortToggle.click();
  assert.equal(sortToggle.textContent, 'Quality');
  assert.deepEqual(cardIds(harness), ['2605.90001', '2605.90003', '2605.90002']);

  clickFilter(harness, 'verified', 'project');
  assert.deepEqual(cardIds(harness), ['2605.90001']);
  clickFilter(harness, 'verified', 'author');
  assert.deepEqual(cardIds(harness), ['2605.90001']);
  clickFilter(harness, 'verified', 'lab');
  assert.equal(cards(harness).length, 0);
  assert.equal(harness.doc.querySelectorAll('.empty-state')[0].getAttribute('data-empty-state'), 'filtered');
  clickFilter(harness, 'verified', 'lab');
  clickFilter(harness, 'verified', 'author');
  clickFilter(harness, 'verified', 'project');
  await waitForIds(harness, ['2605.90001', '2605.90003', '2605.90002']);

  let modal = openCardDetail(harness, '2605.90001');
  assert.equal(modal.querySelector('[data-work-id]').getAttribute('data-work-id'), 'W1');
  assert.match(modal.querySelector('[data-curated-matches]').textContent, /Tri Dao/);
  assert.match(modal.querySelector('[data-curated-matches]').textContent, /Princeton University/);
  assert.match(modal.querySelector('[data-curated-matches]').textContent, /FlashAttention/);
  assert.equal(modal.querySelectorAll('.trusted-section').length, 0);
  assert.equal(modal.textContent.includes('Legacy Booster'), false);
  assert.equal(componentRows(modal).length, 7);
  closeDetail(harness);

  modal = openCardDetail(harness, '2605.90002');
  assert.equal(modal.querySelector('[data-work-id]').getAttribute('data-work-id'), 'W1');
  const codeRow = componentRows(modal).find((row) => row.component === 'code_reproducibility');
  assert.equal(codeRow.state, 'inferred');
  assert.match(codeRow.text, /Inferred/);
  assert.equal(modal.querySelectorAll('.verified-badge[data-verified-basis="project"]').length, 0);
  assert.match(modal.querySelector('[data-curated-matches]').textContent, /Jane Researcher/);
  assert.equal(modal.textContent.includes('FlashAttention'), false);
  closeDetail(harness);

  return { multiDateOrder: cardIds(harness), ...neg };
}

function legacyRecords() {
  const row1 = {
    id: '2605.70001', version: 1, title: 'Legacy With Trust', summary: 'Historical summary one.',
    authors: ['Legacy Author'], categories: ['cs.LG'], primary_category: 'cs.LG',
    abs: 'https://arxiv.org/abs/2605.70001', pdf: 'https://arxiv.org/pdf/2605.70001',
    AI: { tldr: 'Old tldr one', motivation: '', method: '', result: '', conclusion: '' },
    relevance_score: 5, base_relevance_score: 4, trusted_relevance_boost: 1,
    trusted_author_matches: ['Legacy Booster'], trusted_institution_matches: ['Legacy Org'],
    relevance_reason: 'old', topic: 'legacy', content_tags: [], deep: false, trend_tags: []
  };
  const row2 = {
    id: '2605.70002', version: 1, title: 'Legacy Higher Relevance', summary: 'Historical summary two.',
    authors: ['Another Author'], categories: ['cs.LG'], primary_category: 'cs.LG',
    abs: 'https://arxiv.org/abs/2605.70002', pdf: 'https://arxiv.org/pdf/2605.70002',
    AI: { tldr: 'Old tldr two', motivation: '', method: '', result: '', conclusion: '' },
    relevance_score: 9, relevance_reason: 'old', topic: 'legacy', content_tags: [], deep: false, trend_tags: []
  };
  return [row1, row2];
}

async function legacyScenario() {
  const rows = legacyRecords();
  const text = jsonl(rows);
  const harness = await bootPapers({
    dates: ['2026-12-09'],
    fileTexts: { '2026-12-09': text },
    language: 'en'
  });
  await waitForIds(harness, ['2605.70002', '2605.70001']);
  assert.equal(harness.doc.querySelectorAll('.legacy-tag').length, 2);
  assert.equal(harness.doc.querySelectorAll('.quality-badge').length, 0);
  assert.equal(harness.doc.querySelectorAll('.verified-badge').length, 0);
  assert.equal(harness.doc.querySelectorAll('.trusted-tag').length, 1);

  const modal = openCardDetail(harness, '2605.70001');
  assert.equal(modal.querySelectorAll('.legacy-notice').length, 1);
  assert.equal(modal.querySelectorAll('.trusted-section').length, 1);
  assert.equal(modal.querySelectorAll('.curated-detail').length, 0);
  assert.equal(modal.querySelectorAll('.quality-components').length, 0);
  assert.equal(modal.querySelectorAll('.verified-badge').length, 0);
  closeDetail(harness);
  const parsed = harness.sandbox.Curated.parseJsonl(text, '2026-12-09', {});
  assert.equal(parsed.recordKind, 'legacy');
  assert.equal(parsed.length, 2);
  return { legacyOrder: cardIds(harness), legacyTagged: 2 };
}

async function emptyScenario(scenario) {
  const base = JSON.parse(scenario.task5_curated.trim().split('\n')[0]);
  base.curated = false;
  base.trusted_author_matches = ['Legacy Booster'];
  const forgedText = jsonl([base]);
  const harness = await bootPapers({
    dates: ['2026-12-08'],
    fileTexts: { '2026-12-08': forgedText },
    language: 'en'
  });
  await harness.waitFor(() => harness.doc.querySelectorAll('.empty-state').length > 0, 3000);
  const empty = harness.doc.querySelectorAll('.empty-state')[0];
  assert.equal(empty.getAttribute('data-empty-state'), 'curated');
  assert.equal(cards(harness).length, 0);
  const rejected = harness.doc.querySelectorAll('[data-rejected-count]');
  assert.ok(rejected.length >= 1);
  assert.equal(rejected[0].getAttribute('data-rejected-count'), '1');
  assert.equal(harness.doc.getElementById('paperContainer').textContent.includes('Institution Only'), false);

  const harness2 = await bootPapers({
    dates: ['2026-12-08'],
    fileTexts: { '2026-12-08': '' },
    language: 'en'
  });
  await harness2.waitFor(() => harness2.doc.querySelectorAll('.empty-state').length > 0, 3000);
  assert.equal(harness2.doc.querySelectorAll('.empty-state')[0].getAttribute('data-empty-state'), 'curated');
  assert.equal(cards(harness2).length, 0);
  return { emptyState: 'curated', rejectedHidden: 1 };
}

async function markedScenario(scenario) {
  const harness = await bootPapers({
    dates: ['2026-12-11'],
    fileTexts: { '2026-12-11': scenario.publisher_dates['2026-12-11'] },
    language: 'en',
    marksSeed: [
      {
        id: '2605.legacy1', marked_at: 10, title: 'Legacy Saved', summary: 'Old saved',
        url: 'https://arxiv.org/abs/2605.legacy1', date: '2026-12-01', relevance_score: 7
      },
      {
        id: '2605.forged1', marked_at: 20, title: 'Forged Saved', summary: 'Missing rank',
        url: 'https://arxiv.org/abs/2605.forged1', date: '2026-12-01', curated: true,
        recordKind: 'curated', quality_score: 99, quality_coverage: 0.5
      }
    ]
  });
  await waitForIds(harness, ['2605.90001', '2605.90003']);

  const markBtn = cardFor(harness, '2605.90001').querySelector('.mark-btn');
  assert.ok(markBtn);
  markBtn.click();
  await harness.waitFor(() => harness._marks.has('2605.90001') && harness._savedPayloads.length === 1, 3000);
  const saved = harness._savedPayloads[0];
  assert.equal(saved.id, '2605.90001');
  assert.equal(saved.body.curated, true);
  assert.equal(saved.body.recordKind, 'curated');
  assert.equal(saved.body.quality_rank, 1);
  assert.equal(saved.body.quality_score, 45.5);
  assert.equal(saved.body.quality_coverage, 0.5);
  assert.ok(Array.isArray(saved.body.quality_tags));

  await harness.navigate('marked');
  await harness.waitFor(() => harness.doc.querySelectorAll('#markedList .paper-ref').length === 3, 4000);
  const qualityBadges = harness.doc.querySelectorAll('#markedList .quality-badge');
  const legacyTags = harness.doc.querySelectorAll('#markedList .legacy-tag');
  assert.equal(qualityBadges.length, 1);
  assert.equal(legacyTags.length, 2);
  assert.match(qualityBadges[0].textContent, /#1/);
  const markedHtml = harness.doc.getElementById('markedList').textContent;
  assert.ok(markedHtml.includes('Legacy Saved'));
  assert.ok(markedHtml.includes('Forged Saved'));
  return { qualityBadges: qualityBadges.length, legacyTags: legacyTags.length };
}

async function statsScenario(scenario) {
  const taskLines = scenario.task5_curated.trim().split('\n').filter(Boolean);
  const forged = JSON.parse(taskLines[0]);
  forged.id = '2605.99991';
  forged.arxiv_id = '2605.99991';
  forged.title = 'Forged Stats Row';
  forged.identity.status = 'identity_unverified';
  const curatedText = taskLines.concat([JSON.stringify(forged)]).join('\n') + '\n';
  const legacy = {
    id: '2605.70009', version: 1, title: 'Legacy Stats Row', summary: 'A legacy statistical row.',
    authors: ['Stats Author'], categories: ['cs.LG'], primary_category: 'cs.LG',
    abs: 'https://arxiv.org/abs/2605.70009', pdf: null,
    AI: { tldr: 'Legacy stats', motivation: '', method: '', result: '', conclusion: '' },
    relevance_score: 5, trend_tags: [], content_tags: [], deep: false
  };
  const harness = makeHarness({
    dates: ['2026-12-10', '2026-12-11'],
    fileTexts: {
      '2026-12-10': curatedText,
      '2026-12-11': jsonl([legacy])
    },
    language: 'en'
  });
  harness.fireDOMContentLoaded();
  await harness.waitFor(() => harness.sandbox.Router && harness.sandbox.Router.current === 'papers', 4000);
  await harness.navigate('stats');
  await harness.waitFor(() => harness.doc.querySelector('.stats-summary') != null, 6000);
  const summary = harness.doc.querySelector('.stats-summary');
  assert.equal(summary.querySelector('[data-stats-curated]').getAttribute('data-stats-curated'), '3');
  assert.equal(summary.querySelector('[data-stats-legacy]').getAttribute('data-stats-legacy'), '1');
  assert.equal(summary.querySelector('[data-stats-rejected]').getAttribute('data-stats-rejected'), '1');
  assert.match(summary.textContent, /Curated 3/);
  assert.match(summary.textContent, /Legacy 1/);
  assert.match(summary.textContent, /Hidden invalid 1/);
  const tiles = harness.doc.querySelectorAll('.stat-tile-value').map((node) => node.textContent);
  assert.equal(tiles[0], '4');
  assert.equal(tiles[1], '3');
  const hostText = harness.doc.getElementById('papersList').textContent;
  assert.equal(hostText.includes('Forged Stats Row'), false);

  const emptyHarness = makeHarness({
    dates: ['2026-12-08'],
    fileTexts: { '2026-12-08': jsonl([forged]) },
    language: 'en'
  });
  emptyHarness.fireDOMContentLoaded();
  await emptyHarness.waitFor(() => emptyHarness.sandbox.Router && emptyHarness.sandbox.Router.current === 'papers', 4000);
  await emptyHarness.navigate('stats');
  await emptyHarness.waitFor(() => emptyHarness.doc.querySelector('.empty-state') != null, 6000);
  const empty = emptyHarness.doc.querySelector('.empty-state');
  assert.equal(empty.getAttribute('data-empty-state'), 'curated');
  assert.equal(emptyHarness.doc.getElementById('papersList').textContent.includes('Forged Stats Row'), false);
  assert.match(emptyHarness.doc.getElementById('papersList').textContent, /Hidden invalid 1/);

  return { curated: 3, legacy: 1, rejected: 1, total: 4, hit: 3 };
}

(async () => {
  const scenario = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const results = {};
  results.task5 = await task5Scenario(scenario);
  results.publisher = await publisherScenario(scenario);
  results.legacy = await legacyScenario(scenario);
  results.empty = await emptyScenario(scenario);
  results.marked = await markedScenario(scenario);
  results.stats = await statsScenario(scenario);
  process.stdout.write(JSON.stringify({ ok: true, results }));
})().catch((error) => {
  console.error(error && error.stack ? error.stack : String(error));
  process.exit(1);
});
