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
    localStorage: Object.assign({ arxiv_lang: options.language || 'en' }, options.localStorage || {}),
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
  const map = { university: false, company: false, lab: false, author: false, project: false };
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
    { university: true, company: false, lab: false, author: false, project: true });
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.10005')),
    { university: false, company: false, lab: false, author: true, project: false });
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.10003')),
    { university: true, company: false, lab: false, author: false, project: false });
  assert.match(cardFor(harness, '2605.10004').querySelector('.relevance-badge').textContent, /9/);

  const verifiedFilters = harness.doc.querySelectorAll('.verified-filter');
  assert.equal(verifiedFilters.length, 5);
  assert.deepEqual(verifiedFilters.map((node) => node.getAttribute('data-verified-filter')),
    ['university', 'company', 'lab', 'author', 'project']);
  assert.ok(verifiedFilters.some((node) => node.textContent === 'University / institute'));
  assert.ok(verifiedFilters.some((node) => node.textContent === 'Company'));
  assert.equal(harness.doc.querySelectorAll('[data-personalize-promote]').length, 0);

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
  assert.ok(filterButton(harness, 'verified', 'university').textContent.includes('高校/科研机构'));
  assert.ok(filterButton(harness, 'verified', 'company').textContent.includes('公司'));
  assert.match(cardFor(harness, '2605.10004').querySelector('.quality-badge').textContent, /第 1 名/);
  modal = openCardDetail(harness, '2605.10004');
  assert.match(modal.textContent, /未知/);
  closeDetail(harness);

  await switchLanguage(harness, 'en');
  await harness.waitFor(() => harness.doc.getElementById('sortToggle').textContent === 'Quality', 6000);
  clickFilter(harness, 'verified', 'university');
  assert.deepEqual(cardIds(harness), ['2605.10004', '2605.10003']);
  clickFilter(harness, 'verified', 'university');
  clickFilter(harness, 'verified', 'company');
  assert.equal(cards(harness).length, 0);
  clickFilter(harness, 'verified', 'company');
  clickFilter(harness, 'verified', 'project');
  assert.deepEqual(cardIds(harness), ['2605.10004']);
  clickFilter(harness, 'verified', 'lab');
  assert.equal(cards(harness).length, 0);
  const empty = harness.doc.querySelectorAll('.empty-state')[0];
  assert.equal(empty.getAttribute('data-empty-state'), 'filtered');

  return { cards: 3, languages: ['en', 'zh-CN'], emptyState: 'filtered' };
}

async function organizationSplitScenario(scenario) {
  const university = recordFromDate(scenario, '2026-12-10', '2605.90002');
  const company = clone(university);
  company.id = '2605.90004';
  company.arxiv_id = '2605.90004';
  company.title = 'Company Only Paper';
  company.identity_resolution.matched_organizations = [{
    openalex_id: 'I1001',
    name: 'NVIDIA',
    organization_type: 'company',
    position: 0,
    basis: 'work_authorship_institution_id'
  }];
  company.identity_resolution.endorsements = ['verified_organization'];
  company.registry_matches.organizations = ['NVIDIA'];
  company.quality_components.organization_lab.matched = ['I1001'];
  const harness = await bootPapers({
    dates: ['2026-12-10'],
    fileTexts: { '2026-12-10': jsonl([university, company]) },
    language: 'en'
  });
  await waitForIds(harness, ['2605.90002', '2605.90004']);
  assert.equal(cards(harness).length, 2);
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.90002')),
    { university: true, company: false, lab: false, author: false, project: false });
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.90004')),
    { university: false, company: true, lab: false, author: false, project: false });
  assert.ok(cardFor(harness, '2605.90002').querySelector('.verified-badge[data-verified-basis="university"]'));
  assert.ok(cardFor(harness, '2605.90004').querySelector('.verified-badge[data-verified-basis="company"]'));
  clickFilter(harness, 'verified', 'company');
  assert.deepEqual(cardIds(harness), ['2605.90004']);
  clickFilter(harness, 'verified', 'company');
  clickFilter(harness, 'verified', 'university');
  assert.deepEqual(cardIds(harness), ['2605.90002']);
  return { companyCards: 1, universityCards: 1 };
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

function unknownComponent(weight, source, reason) {
  return {
    weight: weight,
    state: 'unknown',
    value: null,
    effective_value: 0,
    contribution: 0,
    known: false,
    source: source,
    matched: [],
    reason: reason
  };
}

function knownComponent(weight, value, source, matched) {
  return {
    weight: weight,
    state: 'known',
    value: value,
    effective_value: value,
    contribution: Number((weight * value).toFixed(10)),
    known: true,
    source: source,
    matched: matched || [],
    reason: null
  };
}

function inferredComponent(weight, value, source, matched) {
  const effective = Math.min(value, 0.5) * 0.5;
  return {
    weight: weight,
    state: 'inferred',
    value: value,
    effective_value: effective,
    contribution: Number((weight * effective).toFixed(10)),
    known: false,
    source: source,
    matched: matched || [],
    reason: null
  };
}

function recomputeTaskRecord(record) {
  const order = ['relevance', 'engineering_innovation', 'experiment_credibility',
    'author_track_record', 'organization_lab', 'code_reproducibility', 'venue'];
  let knownWeight = 0;
  let contributionSum = 0;
  order.forEach((name) => {
    const comp = record.quality_components[name];
    contributionSum += comp.contribution;
    if (comp.state === 'known') knownWeight += comp.weight;
  });
  record.quality_coverage = knownWeight / 100;
  record.quality_score = Math.floor(contributionSum * 100 + 0.5 + 1e-9) / 100;
  const comps = record.quality_components;
  const tags = {};
  if (comps.author_track_record.state === 'known') {
    tags.verified_author = true;
    if (comps.author_track_record.value === 1) tags.trusted_author = true;
  }
  if (comps.organization_lab.state === 'known') {
    tags.verified_organization = true;
    if (comps.organization_lab.value === 1) tags.verified_lab = true;
  }
  if (comps.code_reproducibility.state === 'known') tags.verified_repo = true;
  if (comps.code_reproducibility.state === 'inferred') tags.declared_repo = true;
  if (comps.venue.state === 'known') tags.verified_venue = true;
  if (comps.engineering_innovation.state === 'unknown' &&
      comps.experiment_credibility.state === 'unknown') tags.abstract_only = true;
  if (order.some((name) => comps[name].state === 'inferred')) tags.inferred_evidence = true;
  record.quality_tags = Object.keys(tags).sort();
  return record;
}

function recordFromDate(scenario, date, id) {
  const lines = scenario.publisher_dates[date].trim().split('\n').filter(Boolean);
  return JSON.parse(lines.find((line) => JSON.parse(line).id === id));
}

function task5RecordById(scenario, id) {
  const lines = scenario.task5_curated.trim().split('\n').filter(Boolean);
  return JSON.parse(lines.find((line) => JSON.parse(line).id === id));
}

function negativeParseChecks(scenario, harness) {
  const C = harness.sandbox.Curated;
  const baseLines = scenario.publisher_dates['2026-12-11'].trim().split('\n').filter(Boolean);
  const base = JSON.parse(baseLines.find((line) => JSON.parse(line).id === '2605.90001'));
  const publisherDayOne = recordFromDate(scenario, '2026-12-10', '2605.90002');
  const publisherDayTwoP3 = recordFromDate(scenario, '2026-12-11', '2605.90003');
  const taskValid = task5RecordById(scenario, '2605.10004');
  const taskTierBBase = task5RecordById(scenario, '2605.10003');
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
    { university: true, company: false, lab: false, author: true, project: true }
  );
  assert.deepEqual(
    Object.assign({}, C.verifiedBasis({
      recordKind: 'legacy',
      trusted_author_matches: ['Legacy Booster'],
      trusted_institution_matches: ['Legacy Organization'],
      relevance_score: 10
    })),
    { university: false, company: false, lab: false, author: false, project: false }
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
    },
    forged_title_match(record) {
      record.identity_resolution.title_match = 'mismatch';
    },
    forged_confidence(record) {
      record.identity_resolution.confidence = 'unverified';
    },
    unsupported_author_component(record) {
      record.identity_resolution.matched_authors = [];
      record.identity_resolution.matched_projects = [];
      record.identity_resolution.endorsements = ['verified_university'];
      record.registry_matches.authors = [];
      record.registry_matches.projects = [];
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

  const p3Declared = clone(publisherDayTwoP3);
  p3Declared.identity_resolution.matched_projects = [{
    project_id: 'flash-attention',
    name: 'FlashAttention',
    basis: 'declared_repository_url',
    author_id: null,
    verified: true
  }];
  p3Declared.registry_matches.projects = ['FlashAttention'];
  const p2TierBQualifying = clone(publisherDayOne);
  p2TierBQualifying.identity_resolution.matched_authors[0].qualifying = true;
  const p1PrototypeProject = clone(base);
  p1PrototypeProject.registry_matches.projects = ['toString'];
  const p1PrototypeAuthor = clone(base);
  p1PrototypeAuthor.registry_matches.authors = ['toString'];
  const extraPublisherCases = [
    ['forged_verified_declared_project', p3Declared],
    ['forged_tier_b_qualifying', p2TierBQualifying],
    ['prototype_project_name', p1PrototypeProject],
    ['prototype_author_name', p1PrototypeAuthor]
  ];
  extraPublisherCases.forEach(([name, record]) => {
    const parsed = parsedRecord(harness, record);
    assert.equal(parsed.recordKind, 'curated', name);
    assert.equal(parsed.length, 0, `forged record ${name} was accepted`);
    assert.equal(parsed.rejected, 1, `forged record ${name} was not counted`);
  });

  function rejectTask5(name, record) {
    const parsed = parsedRecord(harness, record);
    assert.equal(parsed.recordKind, 'curated', name);
    assert.equal(parsed.length, 0, `forged task5 record ${name} was accepted`);
    assert.equal(parsed.rejected, 1, `forged task5 record ${name} was not counted`);
  }

  const taskTierBOnly = clone(taskTierBBase);
  taskTierBOnly.quality_components.organization_lab =
    unknownComponent(10, 'registry_identity', 'no_verified_affiliation');
  rejectTask5('tier_b_only', recomputeTaskRecord(taskTierBOnly));

  const taskZeroEndorsement = clone(taskTierBBase);
  taskZeroEndorsement.quality_components.author_track_record =
    unknownComponent(15, 'registry_identity', 'no_verified_author');
  taskZeroEndorsement.quality_components.organization_lab =
    unknownComponent(10, 'registry_identity', 'no_verified_affiliation');
  rejectTask5('zero_endorsement', recomputeTaskRecord(taskZeroEndorsement));

  const taskDeclaredOnly = clone(taskTierBBase);
  taskDeclaredOnly.quality_components.author_track_record =
    unknownComponent(15, 'registry_identity', 'no_verified_author');
  taskDeclaredOnly.quality_components.organization_lab =
    unknownComponent(10, 'registry_identity', 'no_verified_affiliation');
  taskDeclaredOnly.quality_components.code_reproducibility =
    inferredComponent(10, 0.5, 'repository_evidence', ['flash-attention']);
  rejectTask5('declared_url_only', recomputeTaskRecord(taskDeclaredOnly));

  const taskRepoOnly = clone(taskTierBBase);
  taskRepoOnly.quality_components.author_track_record =
    unknownComponent(15, 'registry_identity', 'no_verified_author');
  taskRepoOnly.quality_components.organization_lab =
    unknownComponent(10, 'registry_identity', 'no_verified_affiliation');
  taskRepoOnly.quality_components.code_reproducibility =
    knownComponent(10, 1, 'repository_evidence', ['flash-attention']);
  rejectTask5('repo_accessibility_only', recomputeTaskRecord(taskRepoOnly));

  const taskExclude = clone(taskValid);
  taskExclude.decision = 'EXCLUDE';
  rejectTask5('decision_exclude', taskExclude);

  const taskPrototypeEndorsement = clone(taskValid);
  taskPrototypeEndorsement.identity.endorsements = ['toString'];
  rejectTask5('task5_prototype_endorsement', taskPrototypeEndorsement);

  const taskUnbackedLab = clone(taskValid);
  taskUnbackedLab.identity.endorsements = ['verified_lab'];
  rejectTask5('task5_unbacked_lab_endorsement', taskUnbackedLab);

  const taskValidEndorsed = clone(taskValid);
  taskValidEndorsed.identity.endorsements = ['verified_organization'];
  const taskValidEndorsedParsed = parsedRecord(harness, taskValidEndorsed);
  assert.equal(taskValidEndorsedParsed.recordKind, 'curated');
  assert.equal(taskValidEndorsedParsed.length, 1);
  assert.equal(taskValidEndorsedParsed.rejected, 0);

  const taskInaccessible = clone(taskValid);
  taskInaccessible.quality_components.code_reproducibility =
    knownComponent(10, 0, 'repository_evidence', ['flash-attention']);
  const taskInaccessibleParsed = parsedRecord(harness, recomputeTaskRecord(taskInaccessible));
  assert.equal(taskInaccessibleParsed.recordKind, 'curated');
  assert.equal(taskInaccessibleParsed.length, 1);
  assert.deepEqual(
    Object.assign({}, C.verifiedBasis(taskInaccessibleParsed[0])),
    { university: true, company: false, lab: false, author: false, project: false }
  );

  assert.deepEqual(
    Object.assign({}, C.verifiedBasis({ curated: true, qualityTags: ['trusted_author'] })),
    { university: false, company: false, lab: false, author: false, project: false }
  );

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
  const relTieLow = { recordKind: 'curated', qualityRank: 1, qualityScore: 40, qualityCoverage: 0.5,
    relevance_score: 9, id: 'a', serverIndex: 0, date: '2026-12-10' };
  const relTieHigh = { recordKind: 'curated', qualityRank: 2, qualityScore: 45, qualityCoverage: 0.5,
    relevance_score: 9, id: 'b', serverIndex: 1, date: '2026-12-11' };
  assert.ok(C.compareRelevanceOrder(relTieLow, relTieHigh, false) < 0);
  assert.ok(C.compareRelevanceOrder(relTieLow, relTieHigh, true) > 0);
  const legacy = { recordKind: 'legacy', relevance_score: 8, serverIndex: 0, date: '2026-12-11' };
  assert.ok(C.compareDefaultOrder(legacy, curatedA, false) > 0);

  return {
    forgedCases: Object.keys(cases).length + extraPublisherCases.length + 1 + 7,
    mixedAccepted: 1
  };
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
  assert.deepEqual(basisOfCard(p2), { university: true, company: false, lab: false, author: false, project: false });
  assert.equal(badgesIn(p2, '.verified-badge[data-verified-basis="project"]').length, 0);
  assert.deepEqual(basisOfCard(cardFor(harness, '2605.90001')),
    { university: true, company: false, lab: false, author: true, project: true });

  async function expectFilteredSearch(query) {
    setSearch(harness, query);
    await harness.waitFor(() => cards(harness).length === 0 &&
      harness.doc.querySelectorAll('.empty-state').some((node) =>
        node.getAttribute('data-empty-state') === 'filtered'), 3000);
    clearSearch(harness);
    await waitForIds(harness, ['2605.90001', '2605.90003', '2605.90002']);
  }

  await expectFilteredSearch('Legacy Booster');
  await expectFilteredSearch('NoSuchPaperXYZ');

  setSearch(harness, 'FlashAttention');
  await waitForIds(harness, ['2605.90001']);
  assert.deepEqual(matchedIds(harness), ['2605.90001']);
  clearSearch(harness);
  await waitForIds(harness, ['2605.90001', '2605.90003', '2605.90002']);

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

  const sortToggle = harness.doc.getElementById('sortToggle');
  assert.equal(sortToggle.textContent, 'Relevance');
  sortToggle.click();
  assert.equal(sortToggle.textContent, 'Date');
  sortToggle.click();
  assert.equal(sortToggle.textContent, 'Relevance');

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
  return { legacyOrder: cardIds(harness), legacyTagged: 2, sortLabels: ['Relevance', 'Date', 'Relevance'] };
}

async function focusScenario(scenario) {
  const keywordHarness = await bootPapers({
    dates: ['2026-12-10', '2026-12-11'],
    fileTexts: scenario.publisher_dates,
    language: 'en',
    localStorage: { preferredKeywords: JSON.stringify(['Beta']) }
  });
  keywordHarness.sandbox.Store.setRange('2026-12-10', '2026-12-11');
  await waitForIds(keywordHarness, ['2605.90001', '2605.90003', '2605.90002']);
  await keywordHarness.waitFor(() => matchedIds(keywordHarness).join(',') === '2605.90002', 3000);
  assert.deepEqual(cardIds(keywordHarness), ['2605.90001', '2605.90003', '2605.90002']);
  const promote = () => keywordHarness.doc.querySelectorAll('[data-personalize-promote]')[0];
  assert.equal(promote().getAttribute('aria-pressed'), 'false');
  promote().click();
  await waitForIds(keywordHarness, ['2605.90002', '2605.90001', '2605.90003']);
  assert.equal(promote().getAttribute('aria-pressed'), 'true');
  promote().click();
  await waitForIds(keywordHarness, ['2605.90001', '2605.90003', '2605.90002']);
  assert.equal(promote().getAttribute('aria-pressed'), 'false');

  const scopeRows = [
    {
      id: '2605.81001', version: 1, title: 'Linear Kernels', summary: 'A systems paper.',
      authors: ['Alice Smith'], categories: ['cs.LG'], primary_category: 'cs.LG',
      abs: 'https://arxiv.org/abs/2605.81001', relevance_score: 9,
      AI: { tldr: 'Linear kernels', motivation: '', method: '', result: '', conclusion: '' },
      content_tags: [], trend_tags: [], deep: false
    },
    {
      id: '2605.81002', version: 1, title: 'Other Work', summary: 'Another paper.',
      authors: ['Lin Wei'], categories: ['cs.LG'], primary_category: 'cs.LG',
      abs: 'https://arxiv.org/abs/2605.81002', relevance_score: 5,
      AI: { tldr: 'Other work', motivation: '', method: '', result: '', conclusion: '' },
      content_tags: [], trend_tags: [], deep: false
    }
  ];
  const authorHarness = await bootPapers({
    dates: ['2026-12-09'],
    fileTexts: { '2026-12-09': jsonl(scopeRows) },
    language: 'en',
    localStorage: { preferredAuthors: JSON.stringify(['Lin']) }
  });
  await waitForIds(authorHarness, ['2605.81001', '2605.81002']);
  assert.deepEqual(matchedIds(authorHarness), ['2605.81002']);
  const authorPromote = () => authorHarness.doc.querySelectorAll('[data-personalize-promote]')[0];
  authorPromote().click();
  await waitForIds(authorHarness, ['2605.81002', '2605.81001']);
  authorPromote().click();
  await waitForIds(authorHarness, ['2605.81001', '2605.81002']);

  return {
    keywordMatched: ['2605.90002'],
    keywordOrderRestored: cardIds(keywordHarness),
    authorScopeMatched: ['2605.81002'],
    authorScopeOrderRestored: cardIds(authorHarness)
  };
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
      },
      {
        id: '2605.forged2', marked_at: 30, title: 'Fractional Rank Saved', summary: 'Bad rank',
        url: 'https://arxiv.org/abs/2605.forged2', date: '2026-12-01', curated: true,
        recordKind: 'curated', quality_rank: 1.5, quality_score: 99, quality_coverage: 0.5
      },
      {
        id: '2605.forged3', marked_at: 40, title: 'Wrong Kind Saved', summary: 'Bad kind',
        url: 'https://arxiv.org/abs/2605.forged3', date: '2026-12-01', curated: true,
        recordKind: 'legacy', quality_rank: 1, quality_score: 99, quality_coverage: 0.5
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

  harness.sandbox.Curated = undefined;
  await harness.navigate('marked');
  await harness.waitFor(() => harness.doc.querySelectorAll('#markedList .paper-ref').length === 5, 4000);
  const qualityBadges = harness.doc.querySelectorAll('#markedList .quality-badge');
  const legacyTags = harness.doc.querySelectorAll('#markedList .legacy-tag');
  assert.equal(qualityBadges.length, 1);
  assert.equal(legacyTags.length, 4);
  assert.match(qualityBadges[0].textContent, /#1/);
  const markedHtml = harness.doc.getElementById('markedList').textContent;
  assert.ok(markedHtml.includes('Legacy Saved'));
  assert.ok(markedHtml.includes('Forged Saved'));
  assert.ok(markedHtml.includes('Fractional Rank Saved'));
  assert.ok(markedHtml.includes('Wrong Kind Saved'));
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
  await emptyHarness.waitFor(() => emptyHarness.doc.querySelector('#papersList .empty-state') != null, 6000);
  const empty = emptyHarness.doc.querySelector('#papersList .empty-state');
  assert.equal(empty.getAttribute('data-empty-state'), 'curated');
  assert.equal(emptyHarness.doc.getElementById('papersList').textContent.includes('Forged Stats Row'), false);
  assert.match(emptyHarness.doc.getElementById('papersList').textContent, /Hidden invalid 1/);

  const mixedText = taskLines[0] + '\n' + JSON.stringify(legacy) + '\n';
  const mixedHarness = makeHarness({
    dates: ['2026-12-10'],
    fileTexts: { '2026-12-10': mixedText },
    language: 'en'
  });
  mixedHarness.fireDOMContentLoaded();
  await mixedHarness.waitFor(() => mixedHarness.sandbox.Router &&
    mixedHarness.sandbox.Router.current === 'papers', 4000);
  mixedHarness.sandbox.Curated = undefined;
  await mixedHarness.navigate('stats');
  await mixedHarness.waitFor(() => mixedHarness.doc.querySelector('#papersList .empty-state') != null, 6000);
  const mixedEmpty = mixedHarness.doc.querySelector('#papersList .empty-state');
  assert.equal(mixedEmpty.getAttribute('data-empty-state'), 'curated');
  assert.equal(mixedHarness.doc.getElementById('papersList').textContent.includes('Legacy Stats Row'), false);
  assert.match(mixedHarness.doc.getElementById('papersList').textContent, /Hidden invalid 2/);
  const mixedRejected = mixedHarness.doc.querySelector('#papersList [data-rejected-count]');
  assert.equal(mixedRejected.getAttribute('data-rejected-count'), '2');

  return { curated: 3, legacy: 1, rejected: 1, total: 4, hit: 3, fallbackRejected: 2 };
}

(async () => {
  const scenario = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const results = {};
  results.task5 = await task5Scenario(scenario);
  results.organizationSplit = await organizationSplitScenario(scenario);
  results.publisher = await publisherScenario(scenario);
  results.focus = await focusScenario(scenario);
  results.legacy = await legacyScenario(scenario);
  results.empty = await emptyScenario(scenario);
  results.marked = await markedScenario(scenario);
  results.stats = await statsScenario(scenario);
  process.stdout.write(JSON.stringify({ ok: true, results }));
})().catch((error) => {
  console.error(error && error.stack ? error.stack : String(error));
  process.exit(1);
});
