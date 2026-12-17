'use strict';
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { createHarness } = require('./round19_page_harness.js');

const dataDir = process.argv[2];
const assetsDir = process.argv[3];
const fixedNow = Number(process.argv[4] || Date.now());
if (!dataDir || !assetsDir) throw new Error('fixture dirs required');
const files = {};
const manifestPath = path.join(assetsDir, 'file-list.txt');
if (fs.existsSync(manifestPath)) files['assets/file-list.txt'] = fs.readFileSync(manifestPath);
const objectsDir = path.join(dataDir, 'objects');
if (fs.existsSync(objectsDir)) {
  for (const name of fs.readdirSync(objectsDir)) {
    if (/^[0-9a-f]{64}$/.test(name)) files['data/objects/' + name] = fs.readFileSync(path.join(objectsDir, name));
  }
}
const manifest = files['assets/file-list.txt'].toString('utf8');
assert.ok(manifest.trim().startsWith('{'), 'combined fixture must be cut over to digest manifest');
(async () => {
  const h = createHarness({ files, language: 'English', hash: '#/papers' });
  const RealDate = Date;
  h.sandbox.Date = class extends RealDate {
    constructor(...args) { if (args.length) super(...args); else super(fixedNow); }
    static now() { return fixedNow; }
  };
  h.fireDOMContentLoaded();
  await h.waitFor(() => h.sandbox.Router && h.sandbox.Router.current === 'papers');
  await h.waitFor(() => h.doc.getElementById('paperContainer').textContent.includes('Title for 2612.80001 v1'), 3000);
  const card = h.doc.getElementById('paperContainer').querySelector('.paper-card');
  assert.ok(card.textContent.includes('Citations: 7'), card.textContent);
  assert.ok(card.textContent.includes('Code'), card.textContent);
  assert.ok(card.textContent.includes('Publication info'), card.textContent);
  card.click();
  await new Promise(r => setTimeout(r, 5));
  const detail = h.doc.getElementById('evidenceDetail');
  assert.ok(detail);
  assert.ok(detail.textContent.includes('Semantic Scholar exact arXiv-ID match'));
  assert.ok(detail.textContent.includes('Verified citation count: 7'));
  assert.ok(detail.textContent.includes('Accepted at MLSys 2026'));
  const link = detail.querySelector('a');
  assert.ok(link);
  assert.strictEqual(link.getAttribute('href'), 'https://github.com/Org/Browser');
  // Preserved Chinese snapshot: paper-scoped citations only, no version overlay.
  h.sandbox.I18n.set('zh-CN');
  await h.waitFor(() => h.doc.body.textContent.includes('中文浏览器快照'), 3000);
  await h.waitFor(() => h.doc.getElementById('paperContainer').querySelectorAll('.paper-card').length === 1);
  const zhCard = h.doc.getElementById('paperContainer').querySelector('.paper-card');
  assert.ok(zhCard.textContent.includes('引用：7'), zhCard.textContent);
  assert.ok(!zhCard.textContent.includes('代码'));
  assert.ok(!zhCard.textContent.includes('发表信息'));
  zhCard.click();
  await new Promise(r => setTimeout(r, 5));
  const zhDetail = h.doc.getElementById('evidenceDetail');
  assert.ok(zhDetail.textContent.includes('该保留快照未声明版本'));
  assert.strictEqual(zhDetail.querySelector('a'), null);
  h.doc.getElementById('closeModal').click();
  // Statistics reads the cutover digest objects through the same real page.
  await h.sandbox.Router.navigate('stats');
  await h.waitFor(() => h.sandbox.Router.current === 'stats' &&
    h.doc.getElementById('papersList').querySelectorAll('.stat-tile').length === 4, 3000);
  await h.waitFor(() => h.doc.getElementById('papersList').querySelectorAll('.stat-tile')[0].textContent.includes('1'), 3000);
  process.stdout.write('combined browser fixture ok\n');
})().catch(e => { console.error(e && e.stack ? e.stack : e); process.exit(1); });
