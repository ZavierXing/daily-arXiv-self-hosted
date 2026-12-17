'use strict';
const assert = require('assert');
const crypto = require('crypto');
const { createHarness } = require('./round19_page_harness.js');

const DATE = '2026-12-05';
const sha = (b) => crypto.createHash('sha256').update(Buffer.from(b)).digest('hex');
const utf8 = (s) => Buffer.from(String(s), 'utf8');

function row(id, title, opts) {
  opts = opts || {};
  return {
    id, version: opts.version === undefined ? 1 : opts.version,
    displayed_version: opts.version === undefined ? 1 : opts.version,
    title, summary: opts.summary || ('summary ' + title),
    authors: ['Alice'], categories: ['cs.LG'], primary_category: 'cs.LG',
    abs: 'https://arxiv.org/abs/' + id, pdf: 'https://arxiv.org/pdf/' + id,
    AI: { tldr: 'tldr', motivation: 'm', method: 'me', result: 'r', conclusion: 'c' },
    relevance_score: opts.relevance === undefined ? 1 : opts.relevance,
    relevance_reason: 'reason', topic: 'systems', content_tags: ['LLM'], deep: false, trend_tags: []
  };
}
function jsonl(rows) { return rows.map(r => JSON.stringify(r)).join('\n') + '\n'; }
function cit(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  return {
    scope: opts.scope === undefined ? 'paper' : opts.scope,
    source: opts.source === undefined ? 'semantic_scholar' : opts.source,
    state: opts.state || 'current',
    current: opts.current === undefined ? true : opts.current,
    count: opts.count === undefined ? 0 : opts.count,
    observed_at: opts.observed_at === undefined ? now - 1000 : opts.observed_at,
    freshness_deadline: opts.freshness_deadline === undefined ? now + 86400000 : opts.freshness_deadline,
    unavailable_reason: opts.reason === undefined ? null : opts.reason,
    reason: opts.reason === undefined ? null : opts.reason,
    history: opts.history || [], latest_attempt: null
  };
}
function backCitation(c, base) {
  if (!c || typeof c !== 'object' || c.state !== 'current' || c.current === false) return c;
  if (typeof c.count !== 'number' || !isFinite(c.count) || Math.floor(c.count) !== c.count || c.count < 0) return c;
  if (!Array.isArray(c.history)) c.history = [];
  if (!c.history.some(h => h && h.returned_arxiv_id === base &&
      h.count === c.count && h.observed_at === c.observed_at)) {
    c.history.push({
      scope: 'paper', count: c.count, observed_at: c.observed_at,
      freshness_deadline: c.freshness_deadline, source: 'semantic_scholar',
      returned_arxiv_id: base
    });
  }
  return c;
}
function pub(opts) {
  opts = opts || {};
  const now = opts.now || Date.now();
  return {
    scope: opts.scope === undefined ? 'version' : opts.scope,
    version: opts.version === undefined ? 1 : opts.version,
    source: opts.source === undefined ? 'arxiv' : opts.source,
    provenance: opts.provenance === undefined ? 'arxiv_recorded_author_supplied' : opts.provenance,
    identity_provenance: opts.identity_provenance === undefined ? 'verified_exact' : opts.identity_provenance,
    state: opts.state || 'current',
    current: opts.current === undefined ? true : opts.current,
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
  return {
    scope: opts.scope === undefined ? 'version' : opts.scope,
    facts_scope: opts.facts_scope === undefined ? 'repository' : opts.facts_scope,
    source: opts.source === undefined ? 'github' : opts.source,
    version: opts.version === undefined ? 1 : opts.version,
    repo_key: opts.repo_key === undefined ? 'org/good' : opts.repo_key,
    declared_url: opts.declared_url === undefined ? 'https://github.com/Org/Good' : opts.declared_url,
    declaration_state: opts.declaration_state === undefined ? 'current' : opts.declaration_state,
    declaration_provenance: opts.declaration_provenance === undefined ? 'verified_exact' : opts.declaration_provenance,
    state: opts.state || 'current',
    current: opts.current === undefined ? true : opts.current,
    accessible: opts.accessible === undefined ? true : opts.accessible,
    archived: opts.archived === true,
    stars: opts.stars === undefined ? 11 : opts.stars,
    forks: opts.forks === undefined ? 2 : opts.forks,
    pushed_at: opts.pushed_at === undefined ? '2026-12-01T12:00:00Z' : opts.pushed_at,
    observed_at: opts.observed_at === undefined ? now - 1000 : opts.observed_at,
    freshness_deadline: opts.freshness_deadline === undefined ? now + 86400000 : opts.freshness_deadline,
    declaration_observed_at: opts.declaration_observed_at === undefined ? now - 1000 : opts.declaration_observed_at,
    declaration_freshness_deadline: opts.declaration_freshness_deadline === undefined ? now + 86400000 : opts.declaration_freshness_deadline,
    unavailable_reason: opts.reason === undefined ? null : opts.reason,
    history: opts.history || [], declaration_history: opts.declaration_history || []
  };
}
function versionEntry(base, version, opts) {
  opts = opts || {};
  return {
    key: base + '@' + version, arxiv_id: base, paper_id: base, version,
    scope: 'version',
    recorded_publication: opts.publication === undefined ? pub({ comments: 'Default Publication' }) : opts.publication,
    repositories: opts.repositories === undefined ? [] : opts.repositories,
    repository_status: opts.repository_status === undefined
      ? { scope: 'version', source: 'github', version, state: 'unavailable', current: false, unavailable_reason: 'no_declared_repository', history: [] }
      : opts.repository_status
  };
}
function descriptor(locale, base, citations, ve) {
  return {
    locale, source: 'db_published', arxiv_id: base, id: base,
    version: 1, displayed_version: 1, version_key: base + '@1',
    version_available: true, version_unavailable_reason: null,
    citation_key: base, citations, citation_count: citations, version_evidence: ve
  };
}
function manifestFor(rowsByLocale, evidenceText) {
  const files = {};
  const summaries = {};
  for (const locale of ['English', 'Chinese']) {
    const text = jsonl(rowsByLocale[locale]);
    const digest = sha(utf8(text));
    summaries[locale] = { digest, provenance: 'db_published' };
    files['data/objects/' + digest] = text;
  }
  const evidenceDigest = sha(utf8(evidenceText));
  files['data/objects/' + evidenceDigest] = evidenceText;
  files['assets/file-list.txt'] = JSON.stringify({
    schema_version: 1,
    dates: { [DATE]: { summaries, evidence_digest: evidenceDigest } }
  });
  return files;
}
function claimBaseHistory(base, now) {
  return [
    { scope: 'paper', count: 7001, observed_at: now - 2000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: base },
    { scope: 'paper', count: 9999, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.99999' }
  ];
}
function validPubHistory(label, now, invalidLabel) {
  const out = [
    { scope: 'version', version: 1, observed_at: now - 3000, freshness_deadline: now + 86400000, source: 'arxiv', identity_provenance: 'verified_exact', comments: label, journal_ref: null, doi: null }
  ];
  if (invalidLabel) {
    out.push({ scope: 'version', version: 1, observed_at: now - 2500, freshness_deadline: now + 86400000, source: 'arxiv', comments: invalidLabel });
  }
  return out;
}
function validRepoHistory(stars, now, invalidStars) {
  const out = [
    { scope: 'version', version: 1, observed_at: now - 4000, freshness_deadline: now + 86400000, source: 'github', facts_scope: 'repository', fact_provenance: 'verified_exact', archived: false, stars, forks: 2, pushed_at: '2026-10-01T00:00:00Z' }
  ];
  if (invalidStars) {
    out.push({ scope: 'version', version: 1, observed_at: now - 3500, freshness_deadline: now + 86400000, source: 'github', fact_provenance: 'verified_exact', archived: false, stars: invalidStars, forks: 2, pushed_at: '2026-10-01T00:00:00Z' });
  }
  return out;
}
function paperTitle(def, locale) { return def.titles[locale]; }
function allTitles(papers, locale, predicate) {
  return papers.filter(predicate || (() => true))
    .slice().sort((a, b) => b.relevance - a.relevance)
    .map(p => paperTitle(p, locale));
}

function buildScenario(locale) {
  const now = Date.now();
  const papers = [];
  const citations = {};
  const versions = {};
  const locales = { English: {}, Chinese: {} };
  const members = {};
  const rows = [];
  function add(def) {
    papers.push(def);
    const base = def.base;
    if (!def.noCitationBacking && (def.citationBacked || (
      base !== '2612.75002' && base !== '2612.75003' &&
      base !== '2612.75004' && base !== '2612.75005'
    ))) backCitation(def.citation, base);
    const ve = def.versionEntry || versionEntry(base, 1, { publication: pub({ now, comments: 'Default Publication' }) });
    def.entry = { citations: def.citation, version: ve };
    citations[base] = def.citation;
    versions[base + '@1'] = ve;
    const enDesc = descriptor('English', base, def.citation, ve);
    const zhDesc = descriptor('Chinese', base, def.citation, ve);
    locales.English[base] = enDesc;
    locales.Chinese[base] = zhDesc;
    members[base] = { arxiv_id: base, retained: true, citations: def.citation, locales: { English: enDesc, Chinese: zhDesc } };
    rows.push(row(base, paperTitle(def, locale), { relevance: def.relevance }));
  }
  const validCitation = (count, opts) => cit(Object.assign({ now, count }, opts || {}));
  const validPub = (comments, opts) => pub(Object.assign({ now, comments }, opts || {}));
  const validRepo = (opts) => repoEntry(Object.assign({ now }, opts || {}));

  // 1: valid genuine zero with valid and invalid history siblings.
  add({
    base: '2612.75001', relevance: 20,
    titles: { English: 'Valid Zero All Fields', Chinese: '有效零值完整字段' },
    citation: validCitation(0, { history: claimBaseHistory('2612.75001', now) }),
    versionEntry: versionEntry('2612.75001', 1, {
      publication: pub({ now, comments: 'Valid Publication 1', history: validPubHistory('Valid Publication History 1', now, 'Invalid Pub History 1') }),
      repositories: [validRepo({ stars: 12, history: validRepoHistory(4321, now, 8765) })]
    }),
    expectedBadges: ['citations', 'repository', 'publication'],
    expectedLink: 'https://github.com/Org/Good'
  });
  // 2: citation wrong scope; valid history retained.
  add({
    base: '2612.75002', relevance: 19,
    titles: { English: 'Cit Wrong Scope', Chinese: '引用错误范围' },
    citation: validCitation(42, {
      scope: 'version',
      history: [{ scope: 'paper', count: 3003, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.75002' },
        { scope: 'paper', count: 8888, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.99998' }]
    }),
    versionEntry: versionEntry('2612.75002', 1, { publication: validPub('Valid Publication 2') }),
    expectedBadges: ['publication']
  });
  // 3: citation missing source; valid history retained.
  add({
    base: '2612.75003', relevance: 18,
    titles: { English: 'Cit Source Missing', Chinese: '引用缺少来源' },
    citation: (() => { const c = validCitation(42, { history: [{ scope: 'paper', count: 4004, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.75003' }, { scope: 'paper', count: 7777, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.99997' }] }); delete c.source; return c; })(),
    versionEntry: versionEntry('2612.75003', 1, { publication: validPub('Valid Publication 3') }),
    expectedBadges: ['publication']
  });
  // 4: contradictory current flag/state.
  add({
    base: '2612.75004', relevance: 17,
    titles: { English: 'Cit Contradictory Current', Chinese: '引用当前状态矛盾' },
    citation: validCitation(9, { current: false, state: 'current', history: [{ scope: 'paper', count: 5005, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.75004' }] }),
    versionEntry: versionEntry('2612.75004', 1, { publication: validPub('Valid Publication 4') }),
    expectedBadges: ['publication']
  });
  // 5: current citation missing count.
  add({
    base: '2612.75005', relevance: 16,
    titles: { English: 'Cit Missing Count', Chinese: '引用缺少计数' },
    citation: (() => { const c = validCitation(0, { history: [{ scope: 'paper', count: 6006, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.75005' }] }); delete c.count; return c; })(),
    versionEntry: versionEntry('2612.75005', 1, { publication: validPub('Valid Publication 5') }),
    expectedBadges: ['publication']
  });
  // 6: publication missing provenance; valid/invalid history.
  add({
    base: '2612.75006', relevance: 15,
    titles: { English: 'Pub Missing Provenance', Chinese: '发表信息缺 provenance' },
    citation: validCitation(6),
    versionEntry: versionEntry('2612.75006', 1, {
      publication: (() => { const p = pub({ now, comments: 'Hidden Publication 6', history: validPubHistory('Valid Pub History 6', now, 'Bad Pub History 6') }); delete p.provenance; return p; })()
    }),
    expectedBadges: ['citations']
  });
  // 7: publication legacy identity provenance on current claim.
  add({
    base: '2612.75007', relevance: 14,
    titles: { English: 'Pub Legacy Identity', Chinese: '发表信息旧身份来源' },
    citation: validCitation(7),
    versionEntry: versionEntry('2612.75007', 1, {
      publication: validPub('Hidden Publication 7', { identity_provenance: 'legacy_unverified' })
    }),
    expectedBadges: ['citations']
  });
  // 8: publication wrong scope.
  add({
    base: '2612.75008', relevance: 13,
    titles: { English: 'Pub Wrong Scope', Chinese: '发表信息错误范围' },
    citation: validCitation(8),
    versionEntry: versionEntry('2612.75008', 1, {
      publication: validPub('Hidden Publication 8', { scope: 'paper' })
    }),
    expectedBadges: ['citations']
  });
  // 9: publication wrong version.
  add({
    base: '2612.75009', relevance: 12,
    titles: { English: 'Pub Wrong Version', Chinese: '发表信息错误版本' },
    citation: validCitation(9),
    versionEntry: versionEntry('2612.75009', 1, {
      publication: validPub('Hidden Publication 9', { version: 2 })
    }),
    expectedBadges: ['citations']
  });
  // 10: publication missing freshness deadline.
  add({
    base: '2612.75010', relevance: 11,
    titles: { English: 'Pub Missing Deadline', Chinese: '发表信息缺截止时间' },
    citation: validCitation(10),
    versionEntry: versionEntry('2612.75010', 1, {
      publication: (() => { const p = validPub('Hidden Publication 10'); delete p.freshness_deadline; return p; })()
    }),
    expectedBadges: ['citations']
  });
  // 11: expired publication success.
  add({
    base: '2612.75011', relevance: 10,
    titles: { English: 'Pub Expired Success', Chinese: '发表信息已过期成功' },
    citation: validCitation(11),
    versionEntry: versionEntry('2612.75011', 1, {
      publication: validPub('Hidden Expired Publication 11', { observed_at: now - 10000, freshness_deadline: now - 5000 })
    }),
    expectedBadges: ['citations']
  });
  // 12: publication current without supporting field.
  add({
    base: '2612.75012', relevance: 9,
    titles: { English: 'Pub Missing Supporting', Chinese: '发表信息无支持字段' },
    citation: validCitation(12),
    versionEntry: versionEntry('2612.75012', 1, {
      publication: validPub(null, { journal_ref: null, doi: null })
    }),
    expectedBadges: ['citations']
  });
  // 13: repository missing facts_scope; history sibling validation.
  add({
    base: '2612.75013', relevance: 8,
    titles: { English: 'Repo Missing Facts Scope', Chinese: '仓库缺少事实范围' },
    citation: validCitation(13),
    versionEntry: versionEntry('2612.75013', 1, {
      publication: validPub('Valid Publication 13'),
      repositories: [(() => { const r = validRepo({ stars: 13, history: validRepoHistory(4322, now, 8766) }); delete r.facts_scope; return r; })()]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 14: repository missing declaration provenance.
  add({
    base: '2612.75014', relevance: 7,
    titles: { English: 'Repo Missing Declaration Provenance', Chinese: '仓库缺声明来源' },
    citation: validCitation(14),
    versionEntry: versionEntry('2612.75014', 1, {
      publication: validPub('Valid Publication 14'),
      repositories: [(() => { const r = validRepo({ stars: 14 }); delete r.declaration_provenance; return r; })()]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 15: repository legacy declaration provenance.
  add({
    base: '2612.75015', relevance: 6,
    titles: { English: 'Repo Legacy Declaration Provenance', Chinese: '仓库旧声明来源' },
    citation: validCitation(15),
    versionEntry: versionEntry('2612.75015', 1, {
      publication: validPub('Valid Publication 15'),
      repositories: [validRepo({ stars: 15, declaration_provenance: 'legacy_unverified' })]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 16: repository key/URL mismatch.
  add({
    base: '2612.75016', relevance: 5,
    titles: { English: 'Repo Mismatched URL', Chinese: '仓库键与地址不一致' },
    citation: validCitation(16),
    versionEntry: versionEntry('2612.75016', 1, {
      publication: validPub('Valid Publication 16'),
      repositories: [validRepo({ stars: 16, declared_url: 'https://github.com/Different/Repo' })]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 17: repository missing declaration deadline.
  add({
    base: '2612.75017', relevance: 4,
    titles: { English: 'Repo Missing Declaration Deadline', Chinese: '仓库缺声明截止时间' },
    citation: validCitation(17),
    versionEntry: versionEntry('2612.75017', 1, {
      publication: validPub('Valid Publication 17'),
      repositories: [(() => { const r = validRepo({ stars: 17 }); delete r.declaration_freshness_deadline; return r; })()]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 18: repository inaccessible.
  add({
    base: '2612.75018', relevance: 3,
    titles: { English: 'Repo Inaccessible', Chinese: '仓库不可访问' },
    citation: validCitation(18),
    versionEntry: versionEntry('2612.75018', 1, {
      publication: validPub('Valid Publication 18'),
      repositories: [validRepo({ stars: 18, state: 'inaccessible', current: false, accessible: false, reason: 'repository_inaccessible' })]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 19: repository declaration removed; declaration history shown.
  add({
    base: '2612.75019', relevance: 2,
    titles: { English: 'Repo Removed Declaration', Chinese: '仓库声明已移除' },
    citation: validCitation(19),
    versionEntry: versionEntry('2612.75019', 1, {
      publication: validPub('Valid Publication 19'),
      repositories: [validRepo({
        stars: 19, declaration_state: 'removed', current: false, accessible: false, reason: 'declaration_removed',
        declaration_history: [{ repo_key: 'org/good', declared_url: 'https://github.com/Org/Good', started_at: now - 90000, ended_at: now - 20000, active: false }]
      })]
    }),
    expectedBadges: ['citations', 'publication']
  });
  // 20: valid sibling retained beside invalid sibling.
  add({
    base: '2612.75020', relevance: 1,
    titles: { English: 'Repo Valid Sibling', Chinese: '仓库有效兄弟条目' },
    citation: validCitation(20),
    versionEntry: versionEntry('2612.75020', 1, {
      publication: validPub('Valid Publication 20'),
      repositories: [
        (() => { const r = validRepo({ stars: 1234, repo_key: 'org/bad', declared_url: 'https://github.com/Org/Bad' }); delete r.facts_scope; return r; })(),
        validRepo({ stars: 22, repo_key: 'org/good', declared_url: 'https://github.com/Org/Good' })
      ]
    }),
    expectedBadges: ['citations', 'repository', 'publication'],
    expectedLink: 'https://github.com/Org/Good'
  });

  // 21: malformed overlong returned version in citation history must drop history/current.
  add({
    base: '2612.75021', relevance: 0, noCitationBacking: true,
    titles: { English: 'Cit Malformed Returned ID', Chinese: '引用返回标识格式错误' },
    citation: validCitation(4242, {
      history: [{ scope: 'paper', count: 4242, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.75021v99999999999999999999' }]
    }),
    versionEntry: versionEntry('2612.75021', 1, { publication: validPub('Valid Publication 21') }),
    expectedBadges: ['publication']
  });
  // 22: current citation with only a mismatched returned identity history has no backing.
  add({
    base: '2612.75022', relevance: -1, noCitationBacking: true,
    titles: { English: 'Cit Mismatched Only History', Chinese: '引用历史返回标识不匹配' },
    citation: validCitation(4343, {
      history: [{ scope: 'paper', count: 4343, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.99996' }]
    }),
    versionEntry: versionEntry('2612.75022', 1, { publication: validPub('Valid Publication 22') }),
    expectedBadges: ['publication']
  });
  // 23: wrong-version publication envelope must not leak nested history/comments.
  add({
    base: '2612.75023', relevance: -2,
    titles: { English: 'Pub Wrong Version History Leak', Chinese: '发表错误版本历史泄漏' },
    citation: validCitation(23),
    versionEntry: versionEntry('2612.75023', 1, {
      publication: pub({ now, version: 2, comments: 'Hidden V2 Current Claim', history: validPubHistory('V2 History Leak', now) })
    }),
    expectedBadges: ['citations']
  });
  // 24: wrong-version repository identity envelope must hide history/key/facts/state.
  add({
    base: '2612.75024', relevance: -3,
    titles: { English: 'Repo Wrong Version History Leak', Chinese: '仓库错误版本历史泄漏' },
    citation: validCitation(24),
    versionEntry: versionEntry('2612.75024', 1, {
      publication: validPub('Valid Publication 24'),
      repositories: [repoEntry({
        now, version: 2, repo_key: 'org/v2-repo',
        declared_url: 'https://github.com/Org/V2-Repo',
        state: 'inaccessible', current: false, accessible: false,
        reason: 'repository_inaccessible', stars: 9999,
        history: validRepoHistory(9999, now)
      })]
    }),
    expectedBadges: ['citations', 'publication']
  });

  // 25: stale citation with mismatched-only history must not render count 7777.
  add({
    base: '2612.75025', relevance: -4, noCitationBacking: true,
    titles: { English: 'Cit Stale Unbacked Count', Chinese: '过期引用未背书计数' },
    citation: validCitation(7777, {
      state: 'stale', current: false,
      history: [{ scope: 'paper', count: 7777, observed_at: now - 1000, freshness_deadline: now + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.99999' }]
    }),
    versionEntry: versionEntry('2612.75025', 1, { publication: validPub('Valid Publication 25') }),
    expectedBadges: ['publication']
  });
  // 26: current citation with invalid deadline and mismatched-only history.
  add({
    base: '2612.75026', relevance: -5, noCitationBacking: true,
    titles: { English: 'Cit Current Bad Deadline', Chinese: '当前引用截止时间无效' },
    citation: validCitation(8888, {
      observed_at: now - 5000, freshness_deadline: now - 6000,
      history: [{ scope: 'paper', count: 8888, observed_at: now - 5000, freshness_deadline: now - 6000, source: 'semantic_scholar', returned_arxiv_id: '2612.99998' }]
    }),
    versionEntry: versionEntry('2612.75026', 1, { publication: validPub('Valid Publication 26') }),
    expectedBadges: ['publication']
  });
  // 27: unbacked current citation with no history.
  add({
    base: '2612.75027', relevance: -6, noCitationBacking: true,
    titles: { English: 'Cit Unbacked Current', Chinese: '未背书当前引用' },
    citation: validCitation(9999),
    versionEntry: versionEntry('2612.75027', 1, { publication: validPub('Valid Publication 27') }),
    expectedBadges: ['publication']
  });
  // 28: current publication with deadline before observation.
  add({
    base: '2612.75028', relevance: -7,
    titles: { English: 'Pub Bad Deadline Current', Chinese: '当前发表截止时间无效' },
    citation: validCitation(28),
    versionEntry: versionEntry('2612.75028', 1, {
      publication: validPub('Hidden Bad Deadline Publication 28', {
        observed_at: now - 5000, freshness_deadline: now - 6000
      })
    }),
    expectedBadges: ['citations']
  });
  // 29: empty repositories cannot inherit repository_status current.
  add({
    base: '2612.75029', relevance: -8,
    titles: { English: 'Repo Empty Current Status', Chinese: '仓库空列表当前状态' },
    citation: validCitation(29),
    versionEntry: versionEntry('2612.75029', 1, {
      publication: validPub('Valid Publication 29'),
      repositories: [],
      repository_status: {
        scope: 'version', source: 'github', version: 1,
        state: 'current', current: true, reason: null, declaration_history: []
      }
    }),
    expectedBadges: ['citations', 'publication']
  });

  const evidenceText = JSON.stringify({
    schema_version: 1, rule_version: 1, rule_name: 'eligibility_v1', as_of: now, date: DATE,
    citations, versions, version_evidence: versions, members, locales, locale_rows: { English: [], Chinese: [] }, counts: {}
  }) + '\n';
  const rowsByLocale = { English: [], Chinese: [] };
  for (const def of papers) {
    for (const loc of ['English', 'Chinese']) {
      rowsByLocale[loc].push(row(def.base, paperTitle(def, loc), { relevance: def.relevance }));
    }
  }
  return { papers, files: manifestFor(rowsByLocale, evidenceText) };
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
async function waitText(h, needle, timeout) {
  await h.waitFor(() => h.doc.body.textContent.includes(needle), timeout || 3000);
}
async function boot(files, locale) {
  const h = createHarness({
    files, language: locale,
    localStorage: { arxiv_lang: locale === 'Chinese' ? 'zh-CN' : 'en' }
  });
  h.fireDOMContentLoaded();
  await h.waitFor(() => h.sandbox.Router && h.sandbox.Router.current === 'papers');
  await new Promise(r => setTimeout(r, 35));
  return h;
}

function texts(locale) {
  if (locale === 'English') {
    return {
      zero: 'Verified citation count: 0',
      invalidField: 'an optional evidence field is malformed',
      matchedWithoutCount: 'No citation count was returned',
      matchedWithoutCountReason: 'a matching record had no citation count',
      unverifiedVersion: 'arXiv metadata provenance is unverified',
      freshnessUnknown: 'the observation has no freshness deadline',
      freshnessExpired: 'the observation is past its freshness deadline',
      noPublication: 'no recorded publication information',
      noDeployedRepo: 'no repository is declared for this version',
      missingReturnedId: 'provider response omitted the returned identifier',
      unverifiedDeclaration: 'repository declaration provenance is unverified',
      identityMismatch: 'does not match its approved canonical GitHub identity',
      inaccessible: 'the repository is definitively inaccessible',
      declarationRemoved: 'the repository declaration was removed',
      declarationHistory: 'Declaration history',
      stars: 'Stars: '
    };
  }
  return {
    zero: '已验证引用数：0',
    invalidField: '可选证据字段格式无效',
    matchedWithoutCount: '未返回引用数',
    matchedWithoutCountReason: '匹配记录没有引用数',
    unverifiedVersion: 'arXiv 元数据来源未验证',
    freshnessUnknown: '观测没有新鲜期截止时间',
    freshnessExpired: '观测已超过新鲜期',
    noPublication: '没有记录的发表信息',
    noDeployedRepo: '该版本未声明仓库',
    missingReturnedId: '提供方响应缺少返回标识',
    unverifiedDeclaration: '仓库声明来源未验证',
    identityMismatch: '仓库声明与其批准的 GitHub 规范标识不一致',
    inaccessible: '仓库已确定不可访问',
    declarationRemoved: '仓库声明已被移除',
    declarationHistory: '声明历史',
    stars: '星标：'
  };
}

function probeEvidence(h, locale, base, citation, versionEntry, now) {
  const sidecar = {
    schema_version: 1, rule_version: 1, rule_name: 'eligibility_v1',
    as_of: now, date: DATE,
    citations: { [base]: citation },
    versions: { [base + '@1']: versionEntry },
    version_evidence: { [base + '@1']: versionEntry },
    members: {}, locales: {}, locale_rows: { English: [], Chinese: [] }, counts: {}
  };
  const paper = row(base, 'probe', {});
  const prepared = h.sandbox.Evidence.prepare(paper, paper, {
    evidence: sidecar, language: locale, format: 'digest',
    date: DATE, provenance: 'db_published'
  });
  return h.sandbox.Evidence.evaluate({ evidenceData: prepared }, now);
}

async function runLocale(locale) {
  const t = texts(locale);
  const { papers, files } = buildScenario(locale);
  const h = await boot(files, locale);
  const firstTitle = paperTitle(papers[0], locale);
  await waitText(h, firstTitle);
  assert.deepStrictEqual(cardTitles(h), allTitles(papers, locale));
  for (const p of papers) {
    const title = paperTitle(p, locale);
    const card = cardByTitle(h, title);
    assert.ok(card, locale + ' missing card ' + title);
    assert.deepStrictEqual(badgesOf(card), p.expectedBadges, locale + ' badges ' + title);
  }

  // Filters use the same accepted current facts as badges.
  const citEligible = allTitles(papers, locale, p => p.expectedBadges.includes('citations'));
  const repoEligible = allTitles(papers, locale, p => p.expectedBadges.includes('repository'));
  const pubEligible = allTitles(papers, locale, p => p.expectedBadges.includes('publication'));
  const anyEligible = allTitles(papers, locale, p => p.expectedBadges.length > 0);
  for (const [key, expected] of [['citations', citEligible], ['repository', repoEligible], ['publication', pubEligible], ['any', anyEligible]]) {
    clickFilter(h, key);
    assert.deepStrictEqual(cardTitles(h), expected, locale + ' filter ' + key);
    clickFilter(h, key);
  }
  assert.deepStrictEqual(cardTitles(h), allTitles(papers, locale));

  const byBase = Object.fromEntries(papers.map(p => [p.base, p]));
  const open = async (base) => openDetail(h, paperTitle(byBase[base], locale));

  // Valid genuine zero, retained valid siblings/history, and approved link.
  let d = await open('2612.75001');
  assert.ok(d.textContent.includes(t.zero), locale + ' zero detail: ' + d.textContent);
  assert.ok(d.textContent.includes('7001'));
  assert.ok(!d.textContent.includes('9999'));
  assert.ok(d.textContent.includes('Valid Publication History 1'));
  assert.ok(!d.textContent.includes('Invalid Pub History 1'));
  assert.ok(d.textContent.includes(t.stars + '4321'));
  assert.ok(!d.textContent.includes(t.stars + '8765'));
  assert.deepStrictEqual(d.querySelectorAll('a').map(a => a.getAttribute('href')), ['https://github.com/Org/Good']);
  closeModal(h);

  // Invalid citation current claims are excluded while valid history survives.
  d = await open('2612.75002');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(d.textContent.includes('Valid Publication 2'));
  assert.ok(d.textContent.includes('3003'));
  assert.ok(!d.textContent.includes('8888'));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75003');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(d.textContent.includes('4004'));
  assert.ok(!d.textContent.includes('7777'));
  closeModal(h);

  d = await open('2612.75004');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(d.textContent.includes('5005'));
  closeModal(h);

  d = await open('2612.75005');
  assert.ok(d.textContent.includes(t.matchedWithoutCount));
  assert.ok(d.textContent.includes(t.matchedWithoutCountReason));
  assert.ok(d.textContent.includes('6006'));
  closeModal(h);

  // Publication field omissions/contradictions never expose current claims,
  // but a valid history sibling remains visible.
  d = await open('2612.75006');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(!d.textContent.includes('Hidden Publication 6'));
  assert.ok(d.textContent.includes('Valid Pub History 6'));
  assert.ok(!d.textContent.includes('Bad Pub History 6'));
  closeModal(h);

  d = await open('2612.75007');
  assert.ok(d.textContent.includes(t.unverifiedVersion));
  assert.ok(!d.textContent.includes('Hidden Publication 7'));
  closeModal(h);

  d = await open('2612.75008');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(!d.textContent.includes('Hidden Publication 8'));
  closeModal(h);

  d = await open('2612.75009');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(!d.textContent.includes('Hidden Publication 9'));
  closeModal(h);

  d = await open('2612.75010');
  assert.ok(d.textContent.includes(t.freshnessUnknown));
  assert.ok(!d.textContent.includes('Hidden Publication 10'));
  closeModal(h);

  d = await open('2612.75011');
  assert.ok(d.textContent.includes(t.freshnessExpired));
  assert.ok(!d.textContent.includes('Hidden Expired Publication 11'));
  closeModal(h);

  d = await open('2612.75012');
  assert.ok(d.textContent.includes(t.noPublication));
  closeModal(h);

  // Repository omissions/mismatches never qualify current claims or links;
  // valid history facts survive independently.
  d = await open('2612.75013');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  assert.ok(d.textContent.includes(t.stars + '4322'));
  assert.ok(!d.textContent.includes(t.stars + '8766'));
  closeModal(h);

  d = await open('2612.75014');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75015');
  assert.ok(d.textContent.includes(t.unverifiedDeclaration));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75016');
  assert.ok(d.textContent.includes(t.identityMismatch));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  assert.ok(!d.innerHTML.includes('Different/Repo'));
  closeModal(h);

  d = await open('2612.75017');
  assert.ok(d.textContent.includes(t.freshnessUnknown));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75018');
  assert.ok(d.textContent.includes(t.inaccessible));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75019');
  assert.ok(d.textContent.includes(t.declarationRemoved));
  assert.ok(d.textContent.includes(t.declarationHistory));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75020');
  assert.deepStrictEqual(d.querySelectorAll('a').map(a => a.getAttribute('href')), ['https://github.com/Org/Good']);
  assert.ok(d.textContent.includes(t.stars + '22'));
  assert.ok(!d.innerHTML.includes('Org/Bad'));
  closeModal(h);

  // Malformed overlong returned version and mismatched-only history must not
  // qualify current citations or retain malformed history counts.
  d = await open('2612.75021');
  assert.ok(d.textContent.includes(t.missingReturnedId));
  assert.ok(!d.textContent.includes('4242'));
  assert.ok(d.textContent.includes('Valid Publication 21'));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75022');
  assert.ok(d.textContent.includes(t.missingReturnedId));
  assert.ok(!d.textContent.includes('4343'));
  closeModal(h);

  // Wrong-version publication/repository envelopes must not leak their
  // comments, history, repository key, facts, links, or inaccessible state.
  d = await open('2612.75023');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(!d.textContent.includes('Hidden V2 Current Claim'));
  assert.ok(!d.textContent.includes('V2 History Leak'));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  d = await open('2612.75024');
  assert.ok(d.textContent.includes(t.invalidField));
  assert.ok(!d.innerHTML.includes('org/v2-repo'));
  assert.ok(!d.textContent.includes(t.stars + '9999'));
  assert.ok(!d.textContent.includes(t.inaccessible));
  assert.strictEqual(d.querySelectorAll('a').length, 0);
  closeModal(h);

  // Unbacked non-current/bad-deadline citation counts never render, and
  // rejected current claims evaluate unavailable without leaking dates.
  const probeNow = Date.now();
  const probePub = (base, comments, opts) => pub(Object.assign({ now: probeNow, comments }, opts || {}));
  d = await open('2612.75025');
  {
    const block = d.querySelector('[data-evidence="citations"]');
    assert.ok(!d.textContent.includes('7777'));
    assert.strictEqual(block.querySelectorAll('.evidence-time').length, 0);
    assert.ok(d.textContent.includes('Valid Publication 25'));
    assert.strictEqual(d.querySelectorAll('a').length, 0);
    const probed = probeEvidence(h, locale, '2612.75025',
      cit({
        now: probeNow, state: 'stale', current: false, count: 7777,
        history: [{ scope: 'paper', count: 7777, observed_at: probeNow - 1000, freshness_deadline: probeNow + 86400000, source: 'semantic_scholar', returned_arxiv_id: '2612.99999' }]
      }),
      versionEntry('2612.75025', 1, { publication: probePub('2612.75025', 'Valid Publication 25') }),
      probeNow
    );
    assert.strictEqual(probed.citation.state, 'stale');
    assert.strictEqual(probed.citation.current, false);
    assert.strictEqual(probed.citation.count, null);
    assert.strictEqual(probed.citation.observedAt, null);
    assert.strictEqual(probed.citation.freshnessDeadline, null);
  }
  closeModal(h);

  d = await open('2612.75026');
  {
    const block = d.querySelector('[data-evidence="citations"]');
    assert.ok(!d.textContent.includes('8888'));
    assert.strictEqual(block.querySelectorAll('.evidence-time').length, 0);
    assert.strictEqual(block.querySelector('[data-state]').getAttribute('data-state'), 'unavailable');
    assert.ok(d.textContent.includes('Valid Publication 26'));
    const probed = probeEvidence(h, locale, '2612.75026',
      cit({
        now: probeNow, count: 8888,
        observed_at: probeNow - 5000, freshness_deadline: probeNow - 6000,
        history: [{ scope: 'paper', count: 8888, observed_at: probeNow - 5000, freshness_deadline: probeNow - 6000, source: 'semantic_scholar', returned_arxiv_id: '2612.99998' }]
      }),
      versionEntry('2612.75026', 1, { publication: probePub('2612.75026', 'Valid Publication 26') }),
      probeNow
    );
    assert.strictEqual(probed.citation.state, 'unavailable');
    assert.strictEqual(probed.citation.current, false);
    assert.strictEqual(probed.citation.count, null);
    assert.strictEqual(probed.citation.observedAt, null);
    assert.strictEqual(probed.citation.freshnessDeadline, null);
  }
  closeModal(h);

  d = await open('2612.75027');
  {
    const block = d.querySelector('[data-evidence="citations"]');
    assert.ok(!d.textContent.includes('9999'));
    assert.strictEqual(block.querySelectorAll('.evidence-time').length, 0);
    assert.strictEqual(block.querySelector('[data-state]').getAttribute('data-state'), 'unavailable');
    assert.ok(d.textContent.includes('Valid Publication 27'));
    const probed = probeEvidence(h, locale, '2612.75027',
      cit({ now: probeNow, count: 9999 }),
      versionEntry('2612.75027', 1, { publication: probePub('2612.75027', 'Valid Publication 27') }),
      probeNow
    );
    assert.strictEqual(probed.citation.state, 'unavailable');
    assert.strictEqual(probed.citation.current, false);
    assert.strictEqual(probed.citation.count, null);
    assert.strictEqual(probed.citation.observedAt, null);
    assert.strictEqual(probed.citation.freshnessDeadline, null);
  }
  closeModal(h);

  d = await open('2612.75028');
  {
    const block = d.querySelector('[data-evidence="publication"]');
    assert.ok(block.textContent.includes(t.freshnessUnknown));
    assert.ok(!d.textContent.includes('Hidden Bad Deadline Publication 28'));
    assert.strictEqual(block.querySelectorAll('.evidence-time').length, 0);
    assert.strictEqual(block.querySelector('[data-state]').getAttribute('data-state'), 'unavailable');
    assert.strictEqual(d.querySelectorAll('a').length, 0);
    const probed = probeEvidence(h, locale, '2612.75028',
      cit({ now: probeNow, count: 28 }),
      versionEntry('2612.75028', 1, {
        publication: pub({ now: probeNow, comments: 'Hidden Bad Deadline Publication 28', observed_at: probeNow - 5000, freshness_deadline: probeNow - 6000 })
      }),
      probeNow
    );
    assert.strictEqual(probed.publication.state, 'unavailable');
    assert.strictEqual(probed.publication.current, false);
    assert.strictEqual(probed.publication.observedAt, null);
    assert.strictEqual(probed.publication.freshnessDeadline, null);
    assert.strictEqual(probed.publication.comments, null);
  }
  closeModal(h);

  d = await open('2612.75029');
  {
    const block = d.querySelector('[data-evidence="repositories"]');
    assert.ok(block.textContent.includes(t.noDeployedRepo));
    assert.strictEqual(block.querySelectorAll('.evidence-time').length, 0);
    assert.strictEqual(block.querySelector('[data-state]').getAttribute('data-state'), 'unavailable');
    assert.strictEqual(d.querySelectorAll('a').length, 0);
    const probed = probeEvidence(h, locale, '2612.75029',
      cit({ now: probeNow, count: 29 }),
      versionEntry('2612.75029', 1, {
        publication: probePub('2612.75029', 'Valid Publication 29'),
        repositories: [],
        repository_status: { scope: 'version', source: 'github', version: 1, state: 'current', current: true, reason: null, declaration_history: [] }
      }),
      probeNow
    );
    assert.strictEqual(probed.repository.state, 'unavailable');
    assert.strictEqual(probed.repository.eligible, false);
    assert.strictEqual(probed.repository.current, false);
    assert.strictEqual(probed.repository.entries.length, 0);
  }
  closeModal(h);
}

(async () => {
  await runLocale('English');
  await runLocale('Chinese');
  process.stdout.write('round21 browser cases ok\n');
})().catch(err => {
  console.error(err && err.stack ? err.stack : err);
  process.exit(1);
});
