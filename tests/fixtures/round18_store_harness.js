'use strict';
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const crypto = require('crypto');

const REPO = process.argv[2] || path.resolve(__dirname, '../..');

function sha256(bytes) {
  return crypto.createHash('sha256').update(Buffer.from(bytes)).digest('hex');
}
function bytesOf(value) {
  if (Buffer.isBuffer(value)) return new Uint8Array(value);
  if (typeof value === 'string') return new Uint8Array(Buffer.from(value, 'utf8'));
  return new Uint8Array(value);
}
function textOf(bytes) {
  return Buffer.from(bytes).toString('utf8');
}
function bytesToBuffer(bytes) {
  return Buffer.from(bytes);
}

class FakeStorage {
  constructor() { this._map = new Map(); }
  get length() { return this._map.size; }
  key(index) { return Array.from(this._map.keys())[index] || null; }
  getItem(key) { return this._map.has(key) ? this._map.get(key) : null; }
  setItem(key, value) { this._map.set(String(key), String(value)); }
  removeItem(key) { this._map.delete(String(key)); }
  clear() { this._map.clear(); }
}

function makeElement(tag, doc) {
  const el = {
    tagName: String(tag || 'DIV').toUpperCase(),
    children: [],
    parentNode: null,
    _innerHTML: '',
    textContent: '',
    className: '',
    hidden: false,
    value: '',
    disabled: false,
    href: '',
    style: {},
    dataset: {},
    _attrs: {},
    _listeners: {},
    isFragment: false
  };
  const classSet = new Set();
  el.classList = {
    add: function () {
      for (const c of arguments) classSet.add(c);
      el.className = Array.from(classSet).join(' ');
    },
    remove: function () {
      for (const c of arguments) classSet.delete(c);
      el.className = Array.from(classSet).join(' ');
    },
    toggle: function (name, force) {
      if (force === undefined) force = !classSet.has(name);
      if (force) classSet.add(name); else classSet.delete(name);
      el.className = Array.from(classSet).join(' ');
      return force;
    },
    contains: function (name) { return classSet.has(name); }
  };
  Object.defineProperty(el, 'innerHTML', {
    get: function () { return el._innerHTML; },
    set: function (value) {
      el._innerHTML = String(value == null ? '' : value);
      el.children = [];
    }
  });
  el.appendChild = function (node) {
    if (node && node.isFragment) {
      for (const child of node.children.slice()) el.appendChild(child);
      return node;
    }
    if (node) {
      node.parentNode = el;
      el.children.push(node);
    }
    return node;
  };
  el.remove = function () {
    if (el.parentNode && el.parentNode.children) {
      const idx = el.parentNode.children.indexOf(el);
      if (idx >= 0) el.parentNode.children.splice(idx, 1);
    }
  };
  el.addEventListener = function (event, fn) {
    (el._listeners[event] || (el._listeners[event] = [])).push(fn);
  };
  el.setAttribute = function (name, value) { el._attrs[name] = String(value); };
  el.getAttribute = function (name) { return el._attrs[name] || null; };
  el.querySelector = function (selector) {
    if (selector === '.mark-btn') return makeElement('button', doc);
    return null;
  };
  el.querySelectorAll = function () { return []; };
  el.closest = function () { return null; };
  el.scrollIntoView = function () {};
  return el;
}

function installDom(sandbox) {
  const elements = new Map();
  const doc = {
    body: makeElement('body', null),
    activeElement: makeElement('body', null),
    documentElement: makeElement('html', null),
    createElement: function (tag) { return makeElement(tag, doc); },
    createDocumentFragment: function () {
      const f = makeElement('fragment', doc);
      f.isFragment = true;
      return f;
    },
    createTextNode: function (text) {
      const n = makeElement('#text', doc);
      n.textContent = String(text);
      return n;
    },
    getElementById: function (id) {
      if (!elements.has(id)) elements.set(id, makeElement('div', doc));
      return elements.get(id);
    },
    querySelector: function (selector) {
      if (!elements.has(selector)) elements.set(selector, makeElement('div', doc));
      return elements.get(selector);
    },
    querySelectorAll: function () { return []; },
    addEventListener: function () {}
  };
  sandbox.document = doc;
  sandbox.IntersectionObserver = function (cb) {
    this.observe = function () {};
    this.unobserve = function () {};
  };
  sandbox.window = sandbox;
  sandbox.scrollTo = function () {};
  sandbox.addEventListener = function () {};
  sandbox.location = { hash: '#/papers', replace: function () {} };
  sandbox.setTimeout = setTimeout;
  sandbox.clearTimeout = clearTimeout;
  sandbox.console = console;
  sandbox.TextEncoder = TextEncoder;
  sandbox.TextDecoder = TextDecoder;
  sandbox.Uint8Array = Uint8Array;
  return { doc, elements };
}

function makeResponse(status, bodyBytes) {
  const bytes = bytesOf(bodyBytes || new Uint8Array(0));
  const copy = Uint8Array.from(bytes);
  return {
    ok: status >= 200 && status < 300,
    status: status,
    text: async function () { return textOf(copy); },
    arrayBuffer: async function () { return copy.buffer.slice(0); },
    json: async function () { return JSON.parse(textOf(copy)); }
  };
}

function makeSandbox(options) {
  const sandbox = {};
  installDom(sandbox);
  sandbox.localStorage = new FakeStorage();
  sandbox.sessionStorage = options.sessionStorage || new FakeStorage();
  sandbox.DATA_CONFIG = { getDataUrl: function (p) { return p; } };
  sandbox.I18n = {
    backendName: function () { return options.language || 'English'; },
    get: function () { return options.language === 'English' ? 'en' : 'zh'; },
    t: function (key, vars) { return key + (vars ? ' ' + JSON.stringify(vars) : ''); },
    contentTag: function (tag) { return tag; },
    category: function (cat) { return cat; }
  };
  sandbox.Router = { current: options.route || 'papers' };
  sandbox.TrendChart = { render: function () {} };
  sandbox.nlp = function (text) { return { match: function () { return { forEach: function () {} }; } }; };
  sandbox.Shell = { syncPickerTo: function () {} };
  sandbox.files = options.files || {};
  sandbox.fetchCalls = [];
  sandbox.fetch = async function (url, fetchOpts) {
    sandbox.fetchCalls.push({ url: url, opts: fetchOpts });
    const entry = sandbox.files[url];
    if (typeof entry === 'function') {
      const result = await entry();
      if (result === undefined || result === null) return makeResponse(404, new Uint8Array(0));
      return makeResponse(result.status || 200, result.bytes || result);
    }
    if (entry === undefined || entry === null) return makeResponse(404, new Uint8Array(0));
    if (entry.status && entry.status >= 400) {
      return makeResponse(entry.status, entry.bytes || new Uint8Array(0));
    }
    return makeResponse(200, entry.bytes !== undefined ? entry.bytes : entry);
  };
  vm.createContext(sandbox);
  return sandbox;
}

function loadStore(sandbox) {
  vm.runInContext(fs.readFileSync(path.join(REPO, 'js/store.js'), 'utf8'), sandbox, { filename: 'store.js' });
  return sandbox.Store;
}

function loadPages(sandbox) {
  const Store = loadStore(sandbox);
  vm.runInContext(fs.readFileSync(path.join(REPO, 'js/app.js'), 'utf8'), sandbox, { filename: 'app.js' });
  vm.runInContext(fs.readFileSync(path.join(REPO, 'js/statistic.js'), 'utf8'), sandbox, { filename: 'statistic.js' });
  return {
    Store,
    PapersView: sandbox.PapersView,
    StatsView: sandbox.StatsView,
    doc: sandbox.document,
    fetchCalls: sandbox.fetchCalls
  };
}

function digestManifest(entries) {
  return JSON.stringify({ schema_version: 1, dates: entries });
}
function summaryEntry(digest, evidenceDigest, provenance) {
  const entry = {
    summaries: {
      English: { digest: digest, provenance: provenance || 'db_published' }
    }
  };
  if (evidenceDigest) entry.evidence_digest = evidenceDigest;
  return entry;
}

function summaryRecord(title, summary, id) {
  return JSON.stringify({
    id: id || '2612.50001',
    version: 1,
    title: title,
    summary: summary,
    authors: ['Alice'],
    categories: ['cs.LG'],
    primary_category: 'cs.LG',
    abs: 'https://arxiv.org/abs/2612.50001',
    pdf: 'https://arxiv.org/pdf/2612.50001',
    AI: {
      tldr: summary,
      motivation: 'm',
      method: 'me',
      result: 'r',
      conclusion: 'c'
    },
    relevance_score: 9,
    relevance_reason: 'reason',
    topic: 'systems',
    content_tags: ['LLM'],
    deep: false,
    trend_tags: ['trend']
  }) + '\n';
}

function collectText(el) {
  let out = [];
  if (el._innerHTML) out.push(el._innerHTML);
  if (el.textContent) out.push(el.textContent);
  for (const child of el.children || []) out.push(collectText(child));
  return out.join('\n');
}

async function testStoreDigestAndCache() {
  const s1 = summaryRecord('Digest One', 'digest summary one');
  const e1 = JSON.stringify({ schema_version: 1, date: '2026-12-01', members: { '2612.50001': { citations: { count: 3 } } } });
  const d1 = sha256(bytesOf(s1));
  const de1 = sha256(bytesOf(e1));
  const manifest1 = digestManifest({ '2026-12-01': summaryEntry(d1, de1) });
  const session = new FakeStorage();
  session.setItem('arxiv_jsonl_v3_2026-12-01|English', summaryRecord('STALE', 'stale'));
  session.setItem('arxiv_obj_v1_' + d1, 'tampered cached text');
  const files = {
    'assets/file-list.txt': manifest1,
    ['data/objects/' + d1]: s1,
    ['data/objects/' + de1]: e1
  };
  const sandbox = makeSandbox({ files, language: 'English', sessionStorage: session });
  const Store = loadStore(sandbox);
  assert.strictEqual(Store.sha256Hex(s1), crypto.createHash('sha256').update(s1, 'utf8').digest('hex'));
  assert.strictEqual(Store.sha256Hex(new Uint8Array([0, 1, 2, 255])), crypto.createHash('sha256').update(Buffer.from([0, 1, 2, 255])).digest('hex'));
  await Store.loadAvailableDates();
  assert.deepStrictEqual(Array.from(Store.state.availableDates), ['2026-12-01']);
  assert.strictEqual(Store.state.manifestFormat, 'digest');
  const manifestCall = sandbox.fetchCalls.find(c => c.url === 'assets/file-list.txt');
  assert.strictEqual(manifestCall.opts.cache, 'no-store');
  const got = await Store.resolveDay('2026-12-01');
  assert.strictEqual(got.text, s1);
  assert.strictEqual(got.evidence.members['2612.50001'].citations.count, 3);
  assert.strictEqual(got.language, 'English');
  assert.strictEqual(got.summaryDigest, d1);
  assert.strictEqual(got.evidenceDigest, de1);
  assert.notStrictEqual(session.getItem('arxiv_obj_v1_' + d1), 'tampered cached text');
  const afterFirst = sandbox.fetchCalls.filter(c => c.url.indexOf('data/objects/') === 0).length;
  await Store.resolveDay('2026-12-01');
  assert.strictEqual(sandbox.fetchCalls.filter(c => c.url.indexOf('data/objects/') === 0).length, afterFirst, 'verified digest cache reused');
  const manifestCallsBefore = sandbox.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length;
  await Store.loadAvailableDates();
  assert.strictEqual(sandbox.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length, manifestCallsBefore + 1);
  // Same-date digest republish.
  const s2 = summaryRecord('Digest Two', 'digest summary two');
  const e2 = JSON.stringify({ schema_version: 1, date: '2026-12-01', members: { '2612.50001': { citations: { count: 9 } } } });
  const d2 = sha256(bytesOf(s2));
  const de2 = sha256(bytesOf(e2));
  sandbox.files['assets/file-list.txt'] = digestManifest({ '2026-12-01': summaryEntry(d2, de2) });
  sandbox.files['data/objects/' + d2] = s2;
  sandbox.files['data/objects/' + de2] = e2;
  await Store.loadAvailableDates();
  const republished = await Store.resolveDay('2026-12-01');
  assert.strictEqual(republished.text, s2);
  assert.strictEqual(republished.evidence.members['2612.50001'].citations.count, 9);
  assert.strictEqual(republished.summaryDigest, d2);
  // Date removal.
  sandbox.files['assets/file-list.txt'] = digestManifest({});
  await Store.loadAvailableDates();
  assert.strictEqual(Store.state.availableDates.length, 0);
  await assert.rejects(() => Store.resolveDay('2026-12-01'));
  assert.strictEqual((await Store.fetchRange(['2026-12-01'])).length, 0);
}

async function testStoreMismatchAndPruneRefresh() {
  const s1 = summaryRecord('Mismatch Target', 'summary');
  const d1 = sha256(bytesOf(s1));
  const wrong = summaryRecord('Wrong Bytes', 'wrong');
  const files = {
    'assets/file-list.txt': digestManifest({ '2026-12-01': summaryEntry(d1, null) }),
    ['data/objects/' + d1]: wrong
  };
  const sandbox = makeSandbox({ files, language: 'English' });
  const Store = loadStore(sandbox);
  await Store.loadAvailableDates();
  await assert.rejects(() => Store.resolveDay('2026-12-01'), /digest mismatch/);
  assert.strictEqual(sandbox.sessionStorage.getItem('arxiv_obj_v1_' + d1), null);
  const countAfterReject = sandbox.fetchCalls.filter(c => c.url.indexOf('data/objects/') === 0).length;
  await assert.rejects(() => Store.resolveDay('2026-12-01'), /digest mismatch/);
  assert.ok(sandbox.fetchCalls.filter(c => c.url.indexOf('data/objects/') === 0).length > countAfterReject, 'mismatched bytes are not cached');

  // Missing evidence object refreshes manifest once and resolves the whole pair.
  const oldSummary = summaryRecord('Old Pair Summary', 'old');
  const oldEvidence = JSON.stringify({ members: { old: true } });
  const oldDigest = sha256(bytesOf(oldSummary));
  const oldEvidenceDigest = sha256(bytesOf(oldEvidence));
  const newSummary = summaryRecord('New Pair Summary', 'new');
  const newEvidence = JSON.stringify({ members: { fresh: true } });
  const newDigest = sha256(bytesOf(newSummary));
  const newEvidenceDigest = sha256(bytesOf(newEvidence));
  const manifestOld = digestManifest({ '2026-12-01': summaryEntry(oldDigest, oldEvidenceDigest) });
  const manifestNew = digestManifest({ '2026-12-01': summaryEntry(newDigest, newEvidenceDigest) });
  let manifestFresh = false;
  const files2 = {
    'assets/file-list.txt': function () {
      if (!manifestFresh) return manifestOld;
      return manifestNew;
    },
    ['data/objects/' + oldDigest]: oldSummary,
    ['data/objects/' + newDigest]: newSummary,
    ['data/objects/' + newEvidenceDigest]: newEvidence
  };
  const sb2 = makeSandbox({ files: files2, language: 'English' });
  const Store2 = loadStore(sb2);
  await Store2.loadAvailableDates();
  manifestFresh = true;
  const refreshed = await Store2.resolveDay('2026-12-01');
  assert.strictEqual(refreshed.text, newSummary);
  assert.strictEqual(refreshed.evidence.members.fresh, true);
  assert.strictEqual(refreshed.summaryDigest, newDigest);
  assert.strictEqual(refreshed.evidenceDigest, newEvidenceDigest);
  assert.strictEqual(sb2.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length, 2);
  assert.strictEqual(sb2.fetchCalls.filter(c => c.url === 'data/objects/' + newDigest).length, 1);
  assert.strictEqual(sb2.fetchCalls.filter(c => c.url === 'data/objects/' + newEvidenceDigest).length, 1);
  assert.strictEqual(sb2.fetchCalls.filter(c => c.url === 'data/objects/' + oldEvidenceDigest).length >= 1, true);

  // Pruned summary object also refreshes once and resolves the fresh pair.
  let step3 = 0;
  const files3 = {
    'assets/file-list.txt': function () {
      step3 += 1;
      return step3 === 1 ? manifestOld : manifestNew;
    },
    ['data/objects/' + newDigest]: newSummary,
    ['data/objects/' + newEvidenceDigest]: newEvidence
  };
  const sb3 = makeSandbox({ files: files3, language: 'English' });
  const Store3 = loadStore(sb3);
  await Store3.loadAvailableDates();
  const pruned = await Store3.resolveDay('2026-12-01');
  assert.strictEqual(pruned.text, newSummary);
  assert.strictEqual(pruned.evidence.members.fresh, true);
  assert.strictEqual(sb3.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length, 2);
}

async function testStorePlaintextLanguageAndValidation() {
  const chinese = summaryRecord('中文摘要', '中文总结');
  const practiceEvidence = JSON.stringify({ members: { plain: true } });
  const files = {
    'assets/file-list.txt': '2026-12-01_AI_enhanced_Chinese.jsonl\n',
    'data/2026-12-01_AI_enhanced_Chinese.jsonl': chinese,
    'data/2026-12-01_AI_enhanced_Evidence.json': practiceEvidence
  };
  const session = new FakeStorage();
  session.setItem('arxiv_jsonl_v3_2026-12-01|English', 'STALE');
  const sb = makeSandbox({ files, language: 'English', sessionStorage: session });
  const Store = loadStore(sb);
  await Store.loadAvailableDates();
  await Store.loadAvailableDates();
  assert.strictEqual(sb.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length, 2);
  assert.strictEqual(sb.fetchCalls.find(c => c.url === 'assets/file-list.txt').opts.cache, 'no-store');
  const got = await Store.resolveDay('2026-12-01');
  assert.strictEqual(got.language, 'Chinese');
  assert.strictEqual(got.text, chinese);
  assert.strictEqual(got.evidence.members.plain, true);
  assert.strictEqual(got.format, 'plaintext');
  const summaryCall = sb.fetchCalls.find(c => c.url === 'data/2026-12-01_AI_enhanced_Chinese.jsonl');
  assert.strictEqual(summaryCall.opts.cache, 'no-store');
  assert.strictEqual(session.getItem('arxiv_obj_v1_' + sha256(bytesOf(chinese))), null);
  // Plaintext same-day republish is fetched fresh, not served from stale session.
  const chinese2 = summaryRecord('中文摘要二', '中文总结二');
  sb.files['data/2026-12-01_AI_enhanced_Chinese.jsonl'] = chinese2;
  const got2 = await Store.resolveDay('2026-12-01');
  assert.strictEqual(got2.text, chinese2);
  assert.ok(session.getItem('arxiv_jsonl_v3_2026-12-01|English') === 'STALE');

  // Invalid manifests are rejected and previous state is preserved.
  const validDates = Array.from(Store.state.availableDates);
  for (const bad of [
    '{"schema_version":2,"dates":{}}',
    '{"schema_version":1,"schema_version":1,"dates":{}}',
    '{"schema_version":1,"dates":{"2026-12-01":{"summaries":{}},"2026-12-01":{"summaries":{}}}}',
    '{"schema_version":1,"dates":{"2026-13-01":{"summaries":{"English":{"digest":"' + 'a'.repeat(64) + '","provenance":"db_published"}}}}}',
    '{"schema_version":1,"dates":{"2026-12-01":{"summaries":{"English":{"digest":"' + 'A'.repeat(64) + '","provenance":"db_published"}}}}}',
    '{"schema_version":1,"dates":{"2026-12-01":{"summaries":{"English":{"digest":"' + 'a'.repeat(64) + '","provenance":"db_published"}},"extra":1}}}',
    '{' + ' '.repeat(1048577) + '}'
  ]) {
    sb.files['assets/file-list.txt'] = bad;
    await assert.rejects(() => Store.loadAvailableDates());
    assert.deepStrictEqual(Array.from(Store.state.availableDates), validDates);
  }
  // Digest with invalid UTF-8 bytes verifies digest then rejects decode.
  const badBytes = new Uint8Array([0xff, 0xfe, 0x00]);
  const badDigest = sha256(badBytes);
  sb.files['assets/file-list.txt'] = digestManifest({ '2026-12-01': summaryEntry(badDigest, null) });
  sb.files['data/objects/' + badDigest] = badBytes;
  await Store.loadAvailableDates();
  await assert.rejects(() => Store.resolveDay('2026-12-01'), /UTF-8/);
}

async function testPagesPlaintextRepublishSwitchAndRemoval() {
  const date = '2026-12-01';
  const summary1 = summaryRecord('Legacy One', 'legacy summary');
  const files = {
    'assets/file-list.txt': date + '_AI_enhanced_English.jsonl\n',
    ['data/' + date + '_AI_enhanced_English.jsonl']: summary1
  };
  const sb = makeSandbox({ files, language: 'English', route: 'papers' });
  sb.sessionStorage.setItem('arxiv_jsonl_v3_' + date + '|English', summaryRecord('STALE SESSION', 'stale'));
  const pages = loadPages(sb);
  await pages.PapersView.init();
  const container = pages.doc.getElementById('paperContainer');
  assert.ok(collectText(container).indexOf('Legacy One') >= 0);
  assert.ok(collectText(container).indexOf('STALE SESSION') < 0);
  const manifestCalls = sb.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length;
  assert.ok(manifestCalls >= 1);

  // Same-day republish on plaintext appears after a page refresh.
  const summary2 = summaryRecord('Republished One', 'republished summary');
  sb.files['data/' + date + '_AI_enhanced_English.jsonl'] = summary2;
  await pages.PapersView.show();
  assert.ok(collectText(container).indexOf('Republished One') >= 0);
  assert.ok(collectText(container).indexOf('Legacy One') < 0);

  // Statistics page revalidates manifest and renders current data.
  sb.Router.current = 'stats';
  await pages.StatsView.init();
  const statsHost = pages.doc.getElementById('papersList');
  assert.ok(statsHost.innerHTML.indexOf('stats.') >= 0);
  const summary3 = summaryRecord('Stats Republished', 'stats summary');
  sb.files['data/' + date + '_AI_enhanced_English.jsonl'] = summary3;
  await pages.StatsView.show();
  assert.ok(sb.fetchCalls.some(c => c.url === 'assets/file-list.txt'));

  // Switch to digest delivery and republish; paper page resolves objects.
  const digestSummary = summaryRecord('Digest Page Title', 'digest page summary');
  const digestEvidence = JSON.stringify({ members: { '2612.50001': { citations: { count: 2 } } } });
  const d = sha256(bytesOf(digestSummary));
  const de = sha256(bytesOf(digestEvidence));
  sb.files['assets/file-list.txt'] = digestManifest({ [date]: summaryEntry(d, de) });
  sb.files['data/objects/' + d] = digestSummary;
  sb.files['data/objects/' + de] = digestEvidence;
  sb.Router.current = 'papers';
  await pages.PapersView.show();
  assert.ok(collectText(container).indexOf('Digest Page Title') >= 0);
  assert.ok(sb.fetchCalls.some(c => c.url === 'data/objects/' + d));
  assert.ok(sb.fetchCalls.some(c => c.url === 'data/objects/' + de));

  // Removed date clears the stale list.
  sb.files['assets/file-list.txt'] = digestManifest({});
  await pages.PapersView.show();
  const afterRemoval = collectText(container);
  assert.ok(afterRemoval.indexOf('Digest Page Title') < 0);
}

async function testPagesPrunedObjectRefresh() {
  const date = '2026-12-01';
  const firstSummary = summaryRecord('Pruned First', 'first');
  const secondSummary = summaryRecord('Refreshed Second', 'second');
  const secondEvidence = JSON.stringify({ members: { '2612.50001': { citations: { count: 8 } } } });
  const d1 = sha256(bytesOf(firstSummary));
  const d2 = sha256(bytesOf(secondSummary));
  const de2 = sha256(bytesOf(secondEvidence));
  const m1 = digestManifest({ [date]: summaryEntry(d1, null) });
  const m2 = digestManifest({ [date]: summaryEntry(d2, de2) });
  let manifestStep = 0;
  const files = {
    'assets/file-list.txt': function () {
      manifestStep += 1;
      return manifestStep <= 1 ? m1 : m2;
    },
    ['data/objects/' + d1]: { status: 404, bytes: '' },
    ['data/objects/' + d2]: secondSummary,
    ['data/objects/' + de2]: secondEvidence
  };
  const sb = makeSandbox({ files, language: 'English', route: 'papers' });
  const pages = loadPages(sb);
  // init calls loadAvailableDates (m1), then resolve hits missing d1 and refreshes (m2).
  await pages.PapersView.init();
  const container = pages.doc.getElementById('paperContainer');
  assert.ok(collectText(container).indexOf('Refreshed Second') >= 0);
  assert.strictEqual(sb.fetchCalls.filter(c => c.url === 'assets/file-list.txt').length, 2);
  assert.ok(sb.fetchCalls.some(c => c.url === 'data/objects/' + d2));
  assert.ok(sb.fetchCalls.some(c => c.url === 'data/objects/' + de2));
}

async function testPagesLanguageFallbackAndReverseSwitch() {
  const date = '2026-12-02';
  const zh = summaryRecord('中文页面标题', '中文页面摘要');
  const files = {
    'assets/file-list.txt': date + '_AI_enhanced_Chinese.jsonl\n',
    ['data/' + date + '_AI_enhanced_Chinese.jsonl']: zh
  };
  const sb = makeSandbox({ files, language: 'English', route: 'papers' });
  const pages = loadPages(sb);
  await pages.PapersView.init();
  const container = pages.doc.getElementById('paperContainer');
  assert.ok(collectText(container).indexOf('中文页面标题') >= 0);
  assert.ok(sb.fetchCalls.some(c => c.url === 'data/' + date + '_AI_enhanced_Chinese.jsonl'));
}

(async () => {
  await testStoreDigestAndCache();
  await testStoreMismatchAndPruneRefresh();
  await testStorePlaintextLanguageAndValidation();
  await testPagesPlaintextRepublishSwitchAndRemoval();
  await testPagesPrunedObjectRefresh();
  await testPagesLanguageFallbackAndReverseSwitch();
  process.stdout.write('store and pages ok\n');
})().catch((err) => {
  console.error(err && err.stack ? err.stack : err);
  process.exit(1);
});
