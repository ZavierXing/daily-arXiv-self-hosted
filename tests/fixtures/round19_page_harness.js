'use strict';
/**
 * Real index.html / real router+shell DOM harness for Round 19 browser tests.
 * Loads every local <script src> referenced by index.html in document order.
 * Only third-party CDN globals (flatpickr, compromise nlp, d3) and network
 * fixtures are supplied by the test harness.
 */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const REPO = path.resolve(__dirname, '../..');

class FakeStorage {
  constructor(seed) {
    this._map = new Map();
    if (seed) for (const k of Object.keys(seed)) this._map.set(k, String(seed[k]));
  }
  get length() { return this._map.size; }
  key(i) { return Array.from(this._map.keys())[i] || null; }
  getItem(k) { return this._map.has(k) ? this._map.get(k) : null; }
  setItem(k, v) { this._map.set(String(k), String(v)); }
  removeItem(k) { this._map.delete(String(k)); }
  clear() { this._map.clear(); }
}

function kebab(name) {
  return String(name).replace(/[A-Z]/g, c => '-' + c.toLowerCase());
}
function camel(name) {
  return String(name).replace(/-([a-z])/g, (m, c) => c.toUpperCase());
}

const VOID_TAGS = new Set(['area','base','br','col','embed','hr','img','input','link','meta','param','source','track','wbr']);

function decodeEntities(s) {
  return String(s)
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&#39;/g, "'")
    .replace(/&amp;/g, '&')
    .replace(/&times;/g, '×').replace(/&copy;/g, '©').replace(/&nbsp;/g, ' ')
    .replace(/&#(\d+);/g, (m, n) => String.fromCodePoint(Number(n)))
    .replace(/&#x([0-9a-f]+);/gi, (m, n) => String.fromCodePoint(parseInt(n, 16)));
}
function encodeText(s) {
  return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}
function encodeAttr(s) {
  return encodeText(s).replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

function parseAttrs(raw) {
  const attrs = {};
  const re = /([A-Za-z_:][-A-Za-z0-9_:.]*)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`]+)))?/g;
  let m;
  while ((m = re.exec(raw))) {
    const name = m[1].toLowerCase();
    const val = m[2] !== undefined ? m[2] : (m[3] !== undefined ? m[3] : (m[4] !== undefined ? m[4] : ''));
    attrs[name] = decodeEntities(val);
  }
  return attrs;
}

function findTagEnd(html, start) {
  let quote = null;
  for (let i = start + 1; i < html.length; i++) {
    const ch = html[i];
    if (quote) {
      if (ch === quote) quote = null;
    } else if (ch === '"' || ch === "'") {
      quote = ch;
    } else if (ch === '>') {
      return i;
    }
  }
  return html.length - 1;
}

class Element {
  constructor(tag, doc) {
    this.tagName = String(tag || 'DIV').toUpperCase();
    this.ownerDocument = doc;
    this.children = [];
    this.parentNode = null;
    this._attrs = {};
    this._listeners = {};
    this._text = '';
    this._data = {};
    this.style = {};
    this.hidden = false;
    this.disabled = false;
    this.value = '';
    this.checked = false;
    this.dataset = new Proxy({}, {
      set: (target, key, val) => {
        this._data[kebab(key)] = String(val);
        this._attrs['data-' + kebab(key)] = String(val);
        return true;
      },
      get: (target, key) => {
        if (typeof key !== 'string') return undefined;
        if (key in this._data) return this._data[key];
        return this._attrs['data-' + kebab(key)];
      },
      has: (target, key) => (key in this._data) || (('data-' + kebab(key)) in this._attrs)
    });
    this.classList = {
      add: (...names) => {
        const s = new Set(this._classList());
        names.forEach(n => n && s.add(n));
        this.className = Array.from(s).join(' ');
      },
      remove: (...names) => {
        const s = new Set(this._classList());
        names.forEach(n => s.delete(n));
        this.className = Array.from(s).join(' ');
      },
      toggle: (name, force) => {
        const s = new Set(this._classList());
        if (force === undefined) force = !s.has(name);
        if (force) s.add(name); else s.delete(name);
        this.className = Array.from(s).join(' ');
        return !!force;
      },
      contains: (name) => this._classList().includes(name)
    };
  }
  _classList() { return String(this.className || '').split(/\s+/).filter(Boolean); }
  get className() { return this._attrs['class'] || ''; }
  set className(v) { this._attrs['class'] = String(v == null ? '' : v); }
  get id() { return this._attrs['id'] || ''; }
  set id(v) { this._attrs['id'] = String(v == null ? '' : v); }
  get href() { return this._attrs['href'] || ''; }
  set href(v) { this._attrs['href'] = String(v == null ? '' : v); }
  get title() { return this._attrs['title'] || ''; }
  set title(v) { this._attrs['title'] = String(v == null ? '' : v); }
  get type() { return this._attrs['type'] || ''; }
  set type(v) { this._attrs['type'] = String(v == null ? '' : v); }
  get textContent() {
    if (this.children.length === 0) return this._text;
    return this.children.map(c => c._kind === 'text' ? c.data : c.textContent).join('');
  }
  set textContent(v) {
    this.children = [];
    this._text = String(v == null ? '' : v);
    const node = new TextNode(this._text, this.ownerDocument);
    node.parentNode = this;
    if (this._text.length) this.children.push(node);
  }
  get innerHTML() {
    return this.children.map(c => c._kind === 'text' ? encodeText(c.data) : c.outerHTML).join('');
  }
  set innerHTML(v) {
    const raw = String(v == null ? '' : v);
    this.children = [];
    this._text = '';
    const nodes = parseFragment(raw, this.ownerDocument);
    for (const node of nodes) this.appendChild(node);
  }
  get outerHTML() {
    const tag = this.tagName.toLowerCase();
    const attrs = Object.keys(this._attrs).filter(k => this._attrs[k] !== null && this._attrs[k] !== undefined)
      .map(k => ' ' + k + '="' + encodeAttr(this._attrs[k]) + '"').join('');
    const hid = this.hidden && !('hidden' in this._attrs) ? ' hidden' : '';
    if (VOID_TAGS.has(tag)) return '<' + tag + attrs + hid + '>';
    return '<' + tag + attrs + hid + '>' + this.innerHTML + '</' + tag + '>';
  }
  setAttribute(name, value) {
    name = String(name).toLowerCase();
    this._attrs[name] = String(value);
    if (name === 'hidden') this.hidden = true;
    if (name.startsWith('data-')) this._data[name.slice(5)] = String(value);
    if (name === 'class') this._attrs['class'] = String(value);
  }
  getAttribute(name) {
    name = String(name).toLowerCase();
    if (name === 'id' && this.id) return this.id;
    if (name in this._attrs) return this._attrs[name];
    if (name.startsWith('data-') && name.slice(5) in this._data) return this._data[name.slice(5)];
    return null;
  }
  removeAttribute(name) {
    name = String(name).toLowerCase();
    delete this._attrs[name];
    if (name === 'hidden') this.hidden = false;
    if (name.startsWith('data-')) delete this._data[name.slice(5)];
  }
  hasAttribute(name) {
    name = String(name).toLowerCase();
    return name in this._attrs || (name.startsWith('data-') && name.slice(5) in this._data);
  }
  appendChild(node) {
    if (!node) return node;
    if (node._kind === 'fragment') {
      for (const child of node.children.slice()) this.appendChild(child);
      return node;
    }
    if (node.parentNode && node.parentNode.removeChild) node.parentNode.removeChild(node);
    node.parentNode = this;
    this.children.push(node);
    return node;
  }
  insertBefore(node, ref) {
    if (!ref) return this.appendChild(node);
    if (node._kind === 'fragment') {
      for (const child of node.children.slice()) this.insertBefore(child, ref);
      return node;
    }
    const i = this.children.indexOf(ref);
    if (i < 0) return this.appendChild(node);
    if (node.parentNode && node.parentNode.removeChild) node.parentNode.removeChild(node);
    node.parentNode = this;
    this.children.splice(i, 0, node);
    return node;
  }
  removeChild(node) {
    const i = this.children.indexOf(node);
    if (i >= 0) { this.children.splice(i, 1); node.parentNode = null; }
    return node;
  }
  replaceChild(newNode, oldNode) {
    const i = this.children.indexOf(oldNode);
    if (i < 0) return oldNode;
    if (newNode.parentNode && newNode.parentNode.removeChild) newNode.parentNode.removeChild(newNode);
    newNode.parentNode = this;
    this.children[i] = newNode;
    oldNode.parentNode = null;
    return oldNode;
  }
  remove() {
    if (this.parentNode) this.parentNode.removeChild(this);
  }
  addEventListener(type, fn) {
    (this._listeners[type] || (this._listeners[type] = [])).push(fn);
  }
  removeEventListener(type, fn) {
    this._listeners[type] = (this._listeners[type] || []).filter(f => f !== fn);
  }
  dispatchEvent(evt) {
    evt = evt || {};
    if (!evt.type) evt.type = 'event';
    if (!evt.target) evt.target = this;
    evt.currentTarget = this;
    if (!evt.preventDefault) evt.preventDefault = () => { evt.defaultPrevented = true; };
    if (!evt.stopPropagation) evt.stopPropagation = () => { evt._stopped = true; };
    for (const fn of (this._listeners[evt.type] || []).slice()) fn.call(this, evt);
    if (!evt._stopped && this.parentNode && this.parentNode.dispatchEvent) this.parentNode.dispatchEvent(evt);
    return !evt.defaultPrevented;
  }
  click() { this.dispatchEvent({ type: 'click', target: this }); }
  focus() { this.ownerDocument.activeElement = this; }
  select() {}
  scrollIntoView() {}
  get clientWidth() { return 0; }
  get offsetWidth() { return 0; }
  get childrenNodes() { return this.children; }
  closest(selector) {
    let cur = this;
    while (cur && cur._kind !== 'text') {
      if (matchesSelector(cur, selector)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  matches(selector) { return matchesSelector(this, selector); }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
  querySelectorAll(selector) { return queryAll(this, selector); }
}

class TextNode {
  constructor(data, doc) {
    this._kind = 'text';
    this.data = String(data);
    this.ownerDocument = doc;
    this.parentNode = null;
    this.children = [];
  }
  get textContent() { return this.data; }
  set textContent(v) { this.data = String(v); }
  get outerHTML() { return encodeText(this.data); }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  addEventListener() {}
}

function parseFragment(html, doc) {
  const root = new Element('root', doc);
  const stack = [root];
  let i = 0;
  const text = String(html == null ? '' : html);
  while (i < text.length) {
    if (text.startsWith('<!--', i)) {
      const end = text.indexOf('-->', i + 4);
      i = end < 0 ? text.length : end + 3;
      continue;
    }
    if (text[i] === '<') {
      if (text[i + 1] === '!' || text[i + 1] === '?') {
        const end = text.indexOf('>', i);
        i = end < 0 ? text.length : end + 1;
        continue;
      }
      const end = findTagEnd(text, i);
      const token = text.slice(i, end + 1);
      if (/^<\//.test(token)) {
        const name = token.replace(/^<\//, '').replace(/>$/, '').trim().toUpperCase();
        for (let k = stack.length - 1; k > 0; k--) {
          if (stack[k].tagName === name) { stack.length = k; break; }
        }
        i = end + 1;
        continue;
      }
      const selfClose = /\/\s*>$/.test(token);
      const inside = token.slice(1, token.length - (selfClose ? 2 : 1)).trim();
      const nm = /^([A-Za-z0-9:_-]+)/.exec(inside);
      const tag = nm ? nm[1] : 'div';
      const attrText = nm ? inside.slice(nm[0].length) : '';
      const el = new Element(tag, doc);
      const attrs = parseAttrs(attrText);
      for (const k of Object.keys(attrs)) el.setAttribute(k, attrs[k]);
      if (attrs.hidden !== undefined) el.hidden = true;
      stack[stack.length - 1].appendChild(el);
      i = end + 1;
      const lower = tag.toLowerCase();
      if ((lower === 'script' || lower === 'style') && !selfClose) {
        const re = new RegExp('</' + lower + '\\s*>', 'i');
        const rest = text.slice(i);
        const m = re.exec(rest);
        if (m) { el._text = rest.slice(0, m.index); i += m.index + m[0].length; }
        else { el._text = rest; i = text.length; }
      } else if (!selfClose && !VOID_TAGS.has(lower)) {
        stack.push(el);
      }
      continue;
    }
    const next = text.indexOf('<', i);
    const raw = text.slice(i, next < 0 ? text.length : next);
    const decoded = decodeEntities(raw);
    if (decoded.length) stack[stack.length - 1].appendChild(new TextNode(decoded, doc));
    i = next < 0 ? text.length : next;
  }
  return root.children.slice();
}

function splitSelectorGroups(selector) {
  const out = [];
  let cur = '';
  let bracket = 0;
  let quote = null;
  for (const ch of String(selector || '')) {
    if (quote) {
      cur += ch;
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'") { quote = ch; cur += ch; continue; }
    if (ch === '[') bracket++;
    if (ch === ']') bracket = Math.max(0, bracket - 1);
    if (ch === ',' && bracket === 0) { out.push(cur.trim()); cur = ''; }
    else cur += ch;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
}
function splitDescendant(sel) {
  const parts = [];
  let cur = '';
  let bracket = 0;
  let quote = null;
  for (const ch of sel) {
    if (quote) { cur += ch; if (ch === quote) quote = null; continue; }
    if (ch === '"' || ch === "'") { quote = ch; cur += ch; continue; }
    if (ch === '[') bracket++;
    if (ch === ']') bracket = Math.max(0, bracket - 1);
    if (/\s/.test(ch) && bracket === 0) {
      if (cur.trim()) parts.push(cur.trim());
      cur = '';
    } else cur += ch;
  }
  if (cur.trim()) parts.push(cur.trim());
  return parts;
}
function matchesCompound(el, compound) {
  if (!el || el._kind === 'text') return false;
  let rest = compound;
  const tag = /^([A-Za-z][A-Za-z0-9_-]*)/.exec(rest);
  if (tag) {
    if (el.tagName !== tag[1].toUpperCase()) return false;
    rest = rest.slice(tag[0].length);
  }
  let m;
  const tokenRe = /(#([A-Za-z0-9_-]+))|(\.([A-Za-z0-9_-]+))|(\[([A-Za-z0-9_:-]+)(?:=(["']?)([^"'\]]*)\7)?\])/g;
  let consumed = 0;
  while ((m = tokenRe.exec(rest))) {
    consumed += m[0].length;
    if (m[2] !== undefined) {
      if (el.id !== m[2]) return false;
    } else if (m[4] !== undefined) {
      if (!el.classList.contains(m[4])) return false;
    } else if (m[6] !== undefined) {
      const name = m[6].toLowerCase();
      if (!el.hasAttribute(name)) return false;
      if (m[7] !== undefined) {
        const expected = m[8];
        const actual = el.getAttribute(name);
        if (String(actual) !== expected) return false;
      }
    }
  }
  return consumed === rest.length;
}
function matchesSelector(el, selector) {
  return splitSelectorGroups(selector).some(group => {
    const parts = splitDescendant(group);
    if (!parts.length) return false;
    if (!matchesCompound(el, parts[parts.length - 1])) return false;
    let cur = el.parentNode;
    for (let p = parts.length - 2; p >= 0; p--) {
      let found = false;
      while (cur && cur._kind !== 'text' && cur.tagName !== '#ROOT') {
        if (matchesCompound(cur, parts[p])) { found = true; cur = cur.parentNode; break; }
        cur = cur.parentNode;
      }
      if (!found) return false;
    }
    return true;
  });
}
function queryAll(root, selector) {
  const out = [];
  const seen = new Set();
  const groups = splitSelectorGroups(selector);
  function walk(node) {
    for (const child of node.children || []) {
      if (child._kind === 'text') continue;
      for (const g of groups) {
        if (!seen.has(child) && matchesSelector(child, g)) {
          out.push(child); seen.add(child); break;
        }
      }
      walk(child);
    }
  }
  walk(root);
  return out;
}

function makeResponse(entry) {
  if (entry && entry.__rawResponse) return entry.__rawResponse;
  const status = (entry && typeof entry === 'object' && entry.status) ? entry.status : 200;
  if (entry && typeof entry === 'object' && entry.body) {
    return {
      ok: status >= 200 && status < 300,
      status,
      body: entry.body,
      text: async () => {
        const chunks = [];
        const reader = entry.body.getReader();
        try {
          while (true) {
            const step = await reader.read();
            if (step.done) break;
            chunks.push(Buffer.from(step.value));
          }
        } finally { try { reader.releaseLock && reader.releaseLock(); } catch (e) {} }
        return Buffer.concat(chunks).toString('utf8');
      },
      arrayBuffer: async () => {
        const b = Buffer.from(await this.text(), 'utf8');
        return b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength);
      },
      json: async function () { return JSON.parse(await this.text()); }
    };
  }
  const raw = (entry && typeof entry === 'object' && entry.bytes !== undefined) ? entry.bytes : (entry === undefined || entry === null ? '' : entry);
  const bytes = Buffer.isBuffer(raw) ? raw : (raw instanceof Uint8Array ? Buffer.from(raw) : Buffer.from(String(raw), 'utf8'));
  const copy = Buffer.from(bytes);
  return {
    ok: status >= 200 && status < 300,
    status,
    body: {
      getReader: () => {
        let sent = false;
        return {
          read: async () => {
            if (sent) return { done: true, value: undefined };
            sent = true;
            return { done: false, value: new Uint8Array(copy) };
          },
          cancel: async () => { if (entry && typeof entry === 'object' && entry.onCancel) entry.onCancel(); },
          releaseLock: () => {}
        };
      }
    },
    text: async () => copy.toString('utf8'),
    arrayBuffer: async () => copy.buffer.slice(copy.byteOffset, copy.byteOffset + copy.byteLength),
    json: async () => JSON.parse(copy.toString('utf8'))
  };
}

function createHarness(options) {
  options = options || {};
  const files = Object.assign({}, options.files || {});
  const calls = [];
  const timers = new Set();
  const windowListeners = {};
  const documentListeners = {};
  const fakeTimers = [];

  const sandbox = {};
  const doc = {
    readyState: 'loading',
    documentElement: null,
    head: null,
    body: null,
    activeElement: null,
    createElement: (tag) => new Element(tag, doc),
    createDocumentFragment: () => {
      const f = new Element('fragment', doc);
      f._kind = 'fragment';
      return f;
    },
    createTextNode: (text) => new TextNode(text, doc),
    getElementById: (id) => {
      let found = null;
      function walk(node) {
        if (found) return;
        for (const child of node.children || []) {
          if (child._kind === 'text') continue;
          if (child.id === id) { found = child; return; }
          walk(child);
        }
      }
      walk(doc.documentElement);
      return found;
    },
    querySelector: (sel) => doc.documentElement.querySelector(sel),
    querySelectorAll: (sel) => doc.documentElement.querySelectorAll(sel),
    addEventListener: (type, fn) => { (documentListeners[type] || (documentListeners[type] = [])).push(fn); },
    removeEventListener: (type, fn) => { documentListeners[type] = (documentListeners[type] || []).filter(f => f !== fn); },
    dispatchEvent: (evt) => {
      evt = evt || {};
      evt.target = evt.target || doc;
      for (const fn of (documentListeners[evt.type] || []).slice()) fn(evt);
      return true;
    }
  };
  sandbox.document = doc;
  sandbox.window = sandbox;
  sandbox.self = sandbox;
  sandbox.localStorage = new FakeStorage(options.localStorage);
  sandbox.sessionStorage = new FakeStorage();
  sandbox.TextEncoder = TextEncoder;
  sandbox.TextDecoder = TextDecoder;
  sandbox.Uint8Array = Uint8Array;
  sandbox.ArrayBuffer = ArrayBuffer;
  sandbox.URL = URL;
  sandbox.console = { log: () => {}, warn: (...a) => { if (options.verbose) console.warn(...a); }, error: (...a) => { if (options.verbose) console.error(...a); } };
  sandbox.navigator = { languages: ['en-US'], language: 'en-US', clipboard: null };
  sandbox.addEventListener = (type, fn) => { (windowListeners[type] || (windowListeners[type] = [])).push(fn); };
  sandbox.removeEventListener = (type, fn) => { windowListeners[type] = (windowListeners[type] || []).filter(f => f !== fn); };
  sandbox.dispatchEvent = (evt) => {
    evt = evt || {};
    evt.target = evt.target || sandbox;
    for (const fn of (windowListeners[evt.type] || []).slice()) fn(evt);
    return true;
  };
  sandbox.CustomEvent = function (type, init) {
    this.type = type;
    this.detail = init && init.detail;
  };
  sandbox.Event = sandbox.CustomEvent;
  sandbox.setTimeout = (fn, delay, ...args) => {
    const t = setTimeout(() => { timers.delete(t); fn(...args); }, delay);
    if (t.unref) t.unref();
    timers.add(t);
    return t;
  };
  sandbox.clearTimeout = (t) => { timers.delete(t); clearTimeout(t); };
  sandbox.requestAnimationFrame = (fn) => sandbox.setTimeout(fn, 0);
  sandbox.matchMedia = () => ({ matches: false, addEventListener: () => {}, addListener: () => {} });
  sandbox.scrollTo = () => {};
  sandbox.getComputedStyle = () => ({ getPropertyValue: () => '' });
  sandbox.alert = () => {};
  sandbox.confirm = () => true;
  sandbox.flatpickr = (input, cfg) => {
    const fp = {
      cfg, _enabled: (cfg.enable || []).slice(), _mode: cfg.mode, _dates: cfg.defaultDate,
      set(name, val) { if (name === 'enable') this._enabled = val.slice(); else this['_' + name] = val; },
      setDate(val) { this._dates = val; },
      clear() { this._dates = null; },
      destroy() {}
    };
    fakeTimers.push(fp);
    sandbox.__flatpickr = fp;
    return fp;
  };
  sandbox.nlp = () => ({ match: () => ({ forEach: () => {} }) });
  sandbox.IntersectionObserver = function (cb) {
    this.observe = () => {};
    this.unobserve = () => {};
    this.disconnect = () => {};
  };
  sandbox.MutationObserver = function (cb) {
    this.observe = () => {};
    this.disconnect = () => {};
  };
  const location = {
    _hash: options.hash || '#/papers',
    pathname: '/index.html',
    get hash() { return this._hash; },
    set hash(v) {
      const next = String(v);
      if (next === this._hash) return;
      this._hash = next;
      sandbox.dispatchEvent({ type: 'hashchange' });
    },
    replace(v) { this._hash = String(v); }
  };
  sandbox.location = location;
  sandbox.fetch = async (url, opts) => {
    calls.push({ url: String(url), opts: opts || {} });
    const entry = files[url];
    if (typeof entry === 'function') {
      const out = await entry(url, opts);
      if (out === undefined || out === null) return makeResponse({ status: 404, bytes: '' });
      return makeResponse(out);
    }
    if (entry === undefined || entry === null) return makeResponse({ status: 404, bytes: '' });
    return makeResponse(entry);
  };
  vm.createContext(sandbox);

  // Parse the real index.html into the fake DOM.
  const html = fs.readFileSync(path.join(REPO, 'index.html'), 'utf8');
  const parsed = parseFragment(html, doc);
  const htmlEl = parsed.find(n => n.tagName === 'HTML');
  doc.documentElement = htmlEl || new Element('html', doc);
  if (!htmlEl) doc.documentElement.children = parsed;
  doc.head = doc.documentElement.children.find(n => n.tagName === 'HEAD') || new Element('head', doc);
  doc.body = doc.documentElement.children.find(n => n.tagName === 'BODY') || new Element('body', doc);
  doc.activeElement = doc.body;

  // Execute every local application script from index.html in order; skip
  // third-party CDN/vendored libraries that the harness provides as stubs.
  const scripts = [];
  const scriptRe = /<script([^>]*)>([\s\S]*?)<\/script>/gi;
  let m;
  while ((m = scriptRe.exec(html))) {
    const attrs = parseAttrs(m[1]);
    if (attrs.src) {
      if (/^https?:\/\//i.test(attrs.src)) { scripts.push({ src: attrs.src, external: true }); continue; }
      const rel = attrs.src.split('?')[0];
      if (/(^|\/)vendor\//.test(rel)) { scripts.push({ src: rel, external: true, vendor: true }); continue; }
      const code = fs.readFileSync(path.join(REPO, rel), 'utf8');
      vm.runInContext(code, sandbox, { filename: rel });
      scripts.push({ src: rel, external: false });
    } else {
      const code = (m[2] || '').trim();
      if (code) vm.runInContext(code, sandbox, { filename: 'index.html' });
      scripts.push({ inline: true });
    }
  }

  function fireDOMContentLoaded() {
    doc.readyState = 'complete';
    doc.dispatchEvent({ type: 'DOMContentLoaded' });
  }
  async function waitFor(predicate, timeoutMs = 2000) {
    const deadline = Date.now() + (timeoutMs || 2000);
    while (true) {
      let ok = false;
      try { ok = !!predicate(); } catch (e) { ok = false; }
      if (ok) return true;
      if (Date.now() > deadline) throw new Error('waitFor timeout');
      await new Promise(r => setTimeout(r, 4));
    }
  }
  async function navigate(route) {
    location.hash = '#/' + route;
    await new Promise(r => setTimeout(r, 0));
    await waitFor(() => sandbox.Router && sandbox.Router.current === route);
  }
  function textOf(el) { return el ? el.textContent : ''; }
  function allText(el) { return el ? el.textContent : ''; }
  return {
    sandbox, doc, files, calls, timers, fakeTimers, location,
    scripts, fireDOMContentLoaded, waitFor, navigate, textOf, allText,
    makeResponse, Element, TextNode
  };
}

module.exports = { createHarness, makeResponse, FakeStorage, Element, TextNode };
