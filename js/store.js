/**
 * Store —— SPA 的共享数据层
 *
 * 每次加载/刷新都会重新验证发布清单(明文或 schema v1 摘要清单),并按一次
 * 捕获的不可变清单快照解析日期对应的总结与证据。摘要对象按内容寻址,先验证
 * 原始字节的 SHA-256 再解码或复用;所有响应体都通过共享的字节上限流读取,
 * 超限立即取消 reader 且不写缓存。可选证据损坏只降级证据,不隐藏已验证明细。
 */
(function (global) {
  'use strict';

  var listeners = {};
  var digestTextCache = Object.create(null);
  var digestSsPrefix = 'arxiv_obj_v1_';
  var legacySsPrefix = 'arxiv_jsonl_v3_';
  var SS_BUDGET = 24;
  var MAX_MANIFEST_BYTES = 1048576;
  var MAX_OBJECT_BYTES = 64 * 1024 * 1024;
  var manifestInFlight = null;

  var state = {
    availableDates: [],
    dateLanguageMap: new Map(),
    start: null,
    end: null,
    ready: false,
    revision: 0,
    manifestFormat: null,
    manifestRaw: null,
    manifestEntries: null
  };

  function on(evt, fn) {
    (listeners[evt] || (listeners[evt] = [])).push(fn);
    return function off() {
      listeners[evt] = (listeners[evt] || []).filter(function (f) { return f !== fn; });
    };
  }

  function emit(evt, payload) {
    (listeners[evt] || []).slice().forEach(function (fn) {
      try { fn(payload); } catch (e) { console.error('[store] ' + evt + ' 处理出错', e); }
    });
  }

  /* ---------------- 编码 / SHA-256 ---------------- */

  function utf8Bytes(value) {
    var str = String(value);
    if (typeof TextEncoder !== 'undefined') return new TextEncoder().encode(str);
    var out = [];
    for (var i = 0; i < str.length; i++) {
      var code = str.charCodeAt(i);
      if (code < 0x80) out.push(code);
      else if (code < 0x800) out.push(0xc0 | (code >> 6), 0x80 | (code & 63));
      else if (code >= 0xd800 && code <= 0xdbff && i + 1 < str.length) {
        var next = str.charCodeAt(++i);
        if (next >= 0xdc00 && next <= 0xdfff) {
          var cp = 0x10000 + ((code - 0xd800) << 10) + (next - 0xdc00);
          out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 63),
                   0x80 | ((cp >> 6) & 63), 0x80 | (cp & 63));
        } else {
          out.push(0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd);
        }
      } else if (code >= 0xd800 && code <= 0xdfff) {
        out.push(0xef, 0xbf, 0xbd);
      } else {
        out.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 63), 0x80 | (code & 63));
      }
    }
    return new Uint8Array(out);
  }

  function decodeUtf8Strict(bytes) {
    if (typeof TextDecoder !== 'undefined') {
      try {
        return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
      } catch (e) {
        throw new Error('invalid UTF-8 object bytes');
      }
    }
    var out = '';
    for (var i = 0; i < bytes.length; i++) {
      var b = bytes[i];
      if (b < 0x80) out += String.fromCharCode(b);
      else if (b >= 0xc2 && b < 0xe0) {
        if (++i >= bytes.length) throw new Error('invalid UTF-8 object bytes');
        var b2 = bytes[i];
        if ((b2 & 0xc0) !== 0x80) throw new Error('invalid UTF-8 object bytes');
        out += String.fromCharCode(((b & 31) << 6) | (b2 & 63));
      } else if (b >= 0xe0 && b < 0xf0) {
        if (i + 2 >= bytes.length) throw new Error('invalid UTF-8 object bytes');
        var c2 = bytes[++i], c3 = bytes[++i];
        if ((c2 & 0xc0) !== 0x80 || (c3 & 0xc0) !== 0x80) throw new Error('invalid UTF-8 object bytes');
        if (b === 0xe0 && c2 < 0xa0) throw new Error('invalid UTF-8 object bytes');
        if (b === 0xed && c2 >= 0xa0) throw new Error('invalid UTF-8 object bytes');
        out += String.fromCharCode(((b & 15) << 12) | ((c2 & 63) << 6) | (c3 & 63));
      } else if (b >= 0xf0 && b < 0xf5) {
        if (i + 3 >= bytes.length) throw new Error('invalid UTF-8 object bytes');
        var d2 = bytes[++i], d3 = bytes[++i], d4 = bytes[++i];
        if ((d2 & 0xc0) !== 0x80 || (d3 & 0xc0) !== 0x80 || (d4 & 0xc0) !== 0x80) {
          throw new Error('invalid UTF-8 object bytes');
        }
        if (b === 0xf0 && d2 < 0x90) throw new Error('invalid UTF-8 object bytes');
        if (b === 0xf4 && d2 >= 0x90) throw new Error('invalid UTF-8 object bytes');
        var cp = ((b & 7) << 18) | ((d2 & 63) << 12) | ((d3 & 63) << 6) | (d4 & 63);
        cp -= 0x10000;
        out += String.fromCharCode(0xd800 | (cp >> 10), 0xdc00 | (cp & 1023));
      } else {
        throw new Error('invalid UTF-8 object bytes');
      }
    }
    return out;
  }

  var SHA_K = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
  ];

  function rotr(x, n) { return (x >>> n) | (x << (32 - n)); }

  function sha256Hex(input) {
    var bytes = input instanceof Uint8Array ? input : utf8Bytes(input);
    var H = [
      0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
      0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19
    ];
    var len = bytes.length;
    var total = (((len + 9 + 63) >> 6) << 6);
    var msg = new Uint8Array(total);
    msg.set(bytes);
    msg[len] = 0x80;
    var hi = Math.floor(len / 0x20000000);
    var lo = (len * 8) >>> 0;
    msg[total - 8] = (hi >>> 24) & 255;
    msg[total - 7] = (hi >>> 16) & 255;
    msg[total - 6] = (hi >>> 8) & 255;
    msg[total - 5] = hi & 255;
    msg[total - 4] = (lo >>> 24) & 255;
    msg[total - 3] = (lo >>> 16) & 255;
    msg[total - 2] = (lo >>> 8) & 255;
    msg[total - 1] = lo & 255;
    var w = new Uint32Array(64);
    for (var off = 0; off < total; off += 64) {
      for (var i = 0; i < 16; i++) {
        var j = off + i * 4;
        w[i] = ((msg[j] << 24) | (msg[j + 1] << 16) | (msg[j + 2] << 8) | msg[j + 3]) >>> 0;
      }
      for (var k = 16; k < 64; k++) {
        var x = w[k - 15], y = w[k - 2];
        var s0 = (rotr(x, 7) ^ rotr(x, 18) ^ (x >>> 3)) >>> 0;
        var s1 = (rotr(y, 17) ^ rotr(y, 19) ^ (y >>> 10)) >>> 0;
        w[k] = (w[k - 16] + s0 + w[k - 7] + s1) >>> 0;
      }
      var a = H[0], b = H[1], c = H[2], d = H[3];
      var e = H[4], f = H[5], g = H[6], h = H[7];
      for (var t = 0; t < 64; t++) {
        var S1 = (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) >>> 0;
        var ch = ((e & f) ^ (~e & g)) >>> 0;
        var temp1 = (h + S1 + ch + SHA_K[t] + w[t]) >>> 0;
        var S0 = (rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) >>> 0;
        var maj = ((a & b) ^ (a & c) ^ (b & c)) >>> 0;
        var temp2 = (S0 + maj) >>> 0;
        h = g; g = f; f = e; e = (d + temp1) >>> 0;
        d = c; c = b; b = a; a = (temp1 + temp2) >>> 0;
      }
      H[0] = (H[0] + a) >>> 0;
      H[1] = (H[1] + b) >>> 0;
      H[2] = (H[2] + c) >>> 0;
      H[3] = (H[3] + d) >>> 0;
      H[4] = (H[4] + e) >>> 0;
      H[5] = (H[5] + f) >>> 0;
      H[6] = (H[6] + g) >>> 0;
      H[7] = (H[7] + h) >>> 0;
    }
    var hex = '';
    for (var n = 0; n < 8; n++) hex += ('00000000' + H[n].toString(16)).slice(-8);
    return hex;
  }

  /* ---------------- 语言 ---------------- */

  function preferredLanguage() {
    return (global.I18n ? I18n.backendName() : 'Chinese');
  }

  function chooseLanguageFor(locales, want) {
    if (!locales || !locales.length) return want || preferredLanguage();
    var preferred = want || preferredLanguage();
    if (locales.indexOf(preferred) >= 0) return preferred;
    return locales[0];
  }

  function chooseLanguage(locales) {
    return chooseLanguageFor(locales, preferredLanguage());
  }

  function languageForDate(date) {
    return chooseLanguage(state.dateLanguageMap.get(date));
  }

  function summaryLanguageMatches() {
    var want = preferredLanguage();
    return datesInRange().every(function (d) {
      var a = state.dateLanguageMap.get(d);
      return !a || a.indexOf(want) >= 0;
    });
  }

  /* ---------------- 清单解析 ---------------- */

  function isPlainObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
  }

  function isValidDate(dateStr) {
    if (typeof dateStr !== 'string' || !/^[0-9]{4}-[0-9]{2}-[0-9]{2}$/.test(dateStr)) return false;
    var y = Number(dateStr.slice(0, 4)), m = Number(dateStr.slice(5, 7)), d = Number(dateStr.slice(8, 10));
    if (m < 1 || m > 12 || d < 1 || d > 31) return false;
    var dt = new Date(Date.UTC(y, m - 1, d));
    return dt.getUTCFullYear() === y && dt.getUTCMonth() === m - 1 && dt.getUTCDate() === d;
  }

  function hasExactKeys(obj, expected) {
    var keys = Object.keys(obj);
    if (keys.length !== expected.length) return false;
    for (var i = 0; i < expected.length; i++) {
      if (keys.indexOf(expected[i]) < 0) return false;
    }
    return true;
  }

  function isDigest(value) {
    return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value);
  }

  function parseJsonStrict(text) {
    var pos = 0;
    var len = text.length;
    function fail() { throw new Error('invalid digest manifest JSON'); }
    function ws() {
      while (pos < len) {
        var ch = text.charAt(pos);
        if (ch === ' ' || ch === '\n' || ch === '\r' || ch === '\t') pos++;
        else break;
      }
    }
    function parseString() {
      if (text.charAt(pos) !== '"') fail();
      var start = pos++;
      while (pos < len) {
        var ch = text.charAt(pos++);
        if (ch === '\\') {
          if (pos >= len) fail();
          var esc = text.charAt(pos++);
          if (esc === 'u') {
            if (pos + 4 > len || !/^[0-9a-fA-F]{4}$/.test(text.slice(pos, pos + 4))) fail();
            pos += 4;
          } else if ('"\\/bfnrt'.indexOf(esc) < 0) {
            fail();
          }
        } else if (ch === '"') {
          try { return JSON.parse(text.slice(start, pos)); }
          catch (e) { fail(); }
        } else if (ch.charCodeAt(0) < 0x20) {
          fail();
        }
      }
      fail();
    }
    function parseValue() {
      ws();
      if (pos >= len) fail();
      var ch = text.charAt(pos);
      if (ch === '{') return parseObject();
      if (ch === '[') return parseArray();
      if (ch === '"') return parseString();
      if (text.slice(pos, pos + 4) === 'true') { pos += 4; return true; }
      if (text.slice(pos, pos + 5) === 'false') { pos += 5; return false; }
      if (text.slice(pos, pos + 4) === 'null') { pos += 4; return null; }
      var m = /^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/.exec(text.slice(pos));
      if (!m) fail();
      pos += m[0].length;
      var num = Number(m[0]);
      if (!isFinite(num)) fail();
      return num;
    }
    function parseObject() {
      pos++;
      var obj = {};
      ws();
      if (text.charAt(pos) === '}') { pos++; return obj; }
      while (true) {
        ws();
        var key = parseString();
        if (Object.prototype.hasOwnProperty.call(obj, key)) fail();
        ws();
        if (text.charAt(pos) !== ':') fail();
        pos++;
        obj[key] = parseValue();
        ws();
        if (text.charAt(pos) === ',') { pos++; continue; }
        if (text.charAt(pos) === '}') { pos++; return obj; }
        fail();
      }
    }
    function parseArray() {
      pos++;
      var arr = [];
      ws();
      if (text.charAt(pos) === ']') { pos++; return arr; }
      while (true) {
        arr.push(parseValue());
        ws();
        if (text.charAt(pos) === ',') { pos++; continue; }
        if (text.charAt(pos) === ']') { pos++; return arr; }
        fail();
      }
    }
    var value = parseValue();
    ws();
    if (pos !== len) fail();
    return value;
  }

  function parseDigestManifest(text) {
    var doc;
    try {
      doc = parseJsonStrict(text);
    } catch (e) {
      throw new Error('invalid digest manifest JSON');
    }
    if (!isPlainObject(doc) || !hasExactKeys(doc, ['schema_version', 'dates'])) {
      throw new Error('invalid digest manifest shape');
    }
    if (doc.schema_version !== 1 || !isPlainObject(doc.dates)) {
      throw new Error('invalid digest manifest version or dates');
    }
    var dateKeys = Object.keys(doc.dates);
    if (dateKeys.length > 100000) throw new Error('digest manifest too large');
    var localesMap = new Map();
    var entries = {};
    dateKeys.forEach(function (dateStr) {
      if (!isValidDate(dateStr)) throw new Error('invalid manifest date');
      var entry = doc.dates[dateStr];
      if (!isPlainObject(entry)) throw new Error('invalid digest manifest date entry');
      var entryKeys = Object.keys(entry);
      if (entryKeys.indexOf('summaries') < 0) throw new Error('missing summaries');
      for (var i = 0; i < entryKeys.length; i++) {
        if (entryKeys[i] !== 'summaries' && entryKeys[i] !== 'evidence_digest') {
          throw new Error('unexpected digest manifest field');
        }
      }
      if (!isPlainObject(entry.summaries)) throw new Error('invalid summaries');
      var localeKeys = Object.keys(entry.summaries);
      if (!localeKeys.length) throw new Error('empty summaries');
      var locales = [];
      var summaryOut = {};
      localeKeys.forEach(function (locale) {
        if (locale !== 'English' && locale !== 'Chinese') throw new Error('invalid manifest locale');
        var summary = entry.summaries[locale];
        if (!isPlainObject(summary) || !hasExactKeys(summary, ['digest', 'provenance'])) {
          throw new Error('invalid summary metadata');
        }
        if (!isDigest(summary.digest)) throw new Error('invalid summary digest');
        if (summary.provenance !== 'db_published' && summary.provenance !== 'preserved_snapshot') {
          throw new Error('invalid summary provenance');
        }
        locales.push(locale);
        summaryOut[locale] = { digest: summary.digest, provenance: summary.provenance };
      });
      locales.sort(function (a, b) { return a === 'English' ? -1 : (b === 'English' ? 1 : 0); });
      var ev = null;
      if (entryKeys.indexOf('evidence_digest') >= 0) {
        if (!isDigest(entry.evidence_digest)) throw new Error('invalid evidence digest');
        ev = entry.evidence_digest;
      }
      entries[dateStr] = { summaries: summaryOut, evidence_digest: ev };
      localesMap.set(dateStr, locales);
    });
    return { format: 'digest', dateLanguageMap: localesMap, entries: entries };
  }

  function parsePlaintextManifest(text) {
    var localesMap = new Map();
    var entries = {};
    var re = /^(?:data\/)?([0-9]{4}-[0-9]{2}-[0-9]{2})_AI_enhanced_(English|Chinese)\.jsonl$/;
    text.split(/\r?\n/).forEach(function (line) {
      var m = line.trim().match(re);
      if (!m || !isValidDate(m[1])) return;
      var dateStr = m[1], locale = m[2];
      if (!localesMap.has(dateStr)) {
        localesMap.set(dateStr, []);
        entries[dateStr] = { summaries: {}, evidence_digest: null };
      }
      var list = localesMap.get(dateStr);
      if (list.indexOf(locale) < 0) list.push(locale);
      entries[dateStr].summaries[locale] = { digest: null, provenance: null };
    });
    localesMap.forEach(function (list) {
      list.sort(function (a, b) { return a === 'English' ? -1 : (b === 'English' ? 1 : 0); });
    });
    return { format: 'plaintext', dateLanguageMap: localesMap, entries: entries };
  }

  function parseManifest(rawText) {
    var text = String(rawText == null ? '' : rawText);
    if (utf8Bytes(text).length > MAX_MANIFEST_BYTES) {
      throw new Error('manifest exceeds byte limit');
    }
    var trimmed = text.trim();
    if (!trimmed) {
      return parsePlaintextManifest('');
    }
    if (trimmed.charAt(0) === '{') return parseDigestManifest(trimmed);
    return parsePlaintextManifest(text);
  }

  function normalizeRange() {
    var dates = state.availableDates;
    if (!dates.length) {
      state.start = null;
      state.end = null;
      return;
    }
    if (!state.start || !state.end || state.start > state.end) {
      var last = dates[dates.length - 1];
      state.start = last;
      state.end = last;
      return;
    }
    var hasMember = dates.some(function (d) { return d >= state.start && d <= state.end; });
    if (!hasMember) {
      var newest = dates[dates.length - 1];
      state.start = newest;
      state.end = newest;
    }
  }

  function applyManifest(parsed, raw) {
    state.dateLanguageMap = parsed.dateLanguageMap;
    state.availableDates = Array.from(parsed.dateLanguageMap.keys()).sort();
    state.manifestFormat = parsed.format;
    state.manifestEntries = parsed.entries;
    state.manifestRaw = raw;
    state.ready = true;
    state.revision += 1;
    normalizeRange();
    emit('ready', state.availableDates.slice());
    emit('manifest', {
      revision: state.revision,
      format: state.manifestFormat,
      dates: state.availableDates.slice(),
      start: state.start,
      end: state.end
    });
  }

  /* ---------------- 不可变快照 ---------------- */

  function captureSnapshot() {
    return {
      format: state.manifestFormat,
      entries: state.manifestEntries,
      dateLanguageMap: state.dateLanguageMap,
      availableDates: state.availableDates.slice(),
      start: state.start,
      end: state.end,
      revision: state.revision,
      want: preferredLanguage(),
      ready: state.ready
    };
  }

  function rangeKeyFor(snapshot) {
    return (snapshot && snapshot.start ? snapshot.start : '') + '~' +
      (snapshot && snapshot.end ? snapshot.end : '');
  }

  function datesInSnapshot(snapshot) {
    if (!snapshot || !snapshot.availableDates || !snapshot.dateLanguageMap) return [];
    return snapshot.availableDates.filter(function (d) {
      return snapshot.dateLanguageMap.has(d) &&
        (!snapshot.start || d >= snapshot.start) &&
        (!snapshot.end || d <= snapshot.end);
    });
  }

  /* ---------------- 清单刷新 ---------------- */

  async function loadAvailableDates() {
    if (manifestInFlight) return manifestInFlight;
    var request = (async function () {
      var config = global.DATA_CONFIG || { getDataUrl: function (p) { return p; } };
      var url = config.getDataUrl('assets/file-list.txt');
      var res = await fetch(url, { cache: 'no-store' });
      if (!res || !res.ok) throw new Error('文件列表拉取失败: ' + (res && res.status));
      var bytes = await readCappedBytes(res, MAX_MANIFEST_BYTES, 'manifest');
      var raw;
      try {
        raw = decodeUtf8Strict(bytes);
      } catch (e) {
        var uerr = new Error('manifest invalid UTF-8');
        uerr.invalidUtf8 = true;
        throw uerr;
      }
      var parsed = parseManifest(raw);
      applyManifest(parsed, raw);
      return state.availableDates.slice();
    })();
    manifestInFlight = request;
    try {
      return await request;
    } finally {
      if (manifestInFlight === request) manifestInFlight = null;
    }
  }

  async function refreshSnapshotAfter(revision) {
    if (state.revision > revision) return captureSnapshot();
    await loadAvailableDates();
    return captureSnapshot();
  }

  /* ---------------- 受限响应体读取 ---------------- */

  function limitError(label) {
    var err = new Error(label + ' exceeds byte limit');
    err.byteLimit = true;
    return err;
  }

  function missingError(message, status) {
    var err = new Error(message);
    err.missingObject = true;
    err.status = status;
    return err;
  }

  function bytesFromChunk(value) {
    if (typeof value === 'string') return utf8Bytes(value);
    if (!value) return null;
    if (typeof ArrayBuffer !== 'undefined' && ArrayBuffer.isView && ArrayBuffer.isView(value)) {
      return new Uint8Array(value.buffer, value.byteOffset || 0, value.byteLength);
    }
    if (typeof value.byteLength === 'number') {
      try { return new Uint8Array(value); } catch (e) { return null; }
    }
    return null;
  }

  async function readCappedBytes(res, limit, label) {
    var body = res && res.body;
    if (body && typeof body.getReader === 'function') {
      var reader = body.getReader();
      var chunks = [];
      var total = 0;
      var cancelled = false;
      try {
        while (true) {
          var step = await reader.read();
          if (!step || step.done) break;
          var chunk = bytesFromChunk(step.value);
          if (!chunk) continue;
          total += chunk.byteLength;
          if (total > limit) {
            cancelled = true;
            try {
              var cancelPromise = reader.cancel('byte limit exceeded');
              if (cancelPromise && typeof cancelPromise.catch === 'function') {
                cancelPromise.catch(function () {});
              }
            } catch (e) {}
            throw limitError(label);
          }
          chunks.push(chunk);
        }
      } finally {
        try { if (reader.releaseLock) reader.releaseLock(); } catch (e) {}
        if (cancelled) {
          try { if (body.cancel && !body.locked) body.cancel(); } catch (e) {}
        }
      }
      var out = new Uint8Array(total);
      var offset = 0;
      for (var i = 0; i < chunks.length; i++) {
        out.set(chunks[i], offset);
        offset += chunks[i].byteLength;
      }
      return out;
    }
    if (res && typeof res.arrayBuffer === 'function') {
      var ab = await res.arrayBuffer();
      var bytes = new Uint8Array(ab);
      if (bytes.length > limit) throw limitError(label);
      return bytes;
    }
    if (res && typeof res.text === 'function') {
      var text = await res.text();
      var encoded = utf8Bytes(text);
      if (encoded.length > limit) throw limitError(label);
      return encoded;
    }
    throw missingError('missing response body', res && res.status);
  }

  function decodeStrictLabel(bytes, label) {
    try {
      return decodeUtf8Strict(bytes);
    } catch (e) {
      var err = new Error(label + ' invalid UTF-8');
      err.invalidUtf8 = true;
      throw err;
    }
  }

  /* ---------------- 摘要对象 / 缓存 ---------------- */

  function ssGetDigest(digest) {
    try {
      if (typeof sessionStorage === 'undefined') return null;
      return sessionStorage.getItem(digestSsPrefix + digest);
    } catch (e) { return null; }
  }

  function ssSetDigest(digest, value) {
    try {
      if (typeof sessionStorage === 'undefined') return;
      var prefix = digestSsPrefix;
      var keys = [];
      for (var i = 0; i < sessionStorage.length; i++) {
        var key = sessionStorage.key(i);
        if (key && key.indexOf(prefix) === 0) keys.push(key);
      }
      keys.sort();
      while (keys.length >= SS_BUDGET) sessionStorage.removeItem(keys.shift());
      sessionStorage.setItem(prefix + digest, value);
    } catch (e) { /* quota/privacy: memory cache still works */ }
  }

  function ssRemoveDigest(digest) {
    try {
      if (typeof sessionStorage !== 'undefined' && sessionStorage.removeItem) {
        sessionStorage.removeItem(digestSsPrefix + digest);
      }
    } catch (e) {}
  }

  async function fetchObjectBytes(url) {
    var res = await fetch(url, { cache: 'no-store' });
    if (!res || !res.ok) throw missingError('missing object: ' + url, res && res.status);
    return readCappedBytes(res, MAX_OBJECT_BYTES, 'object');
  }

  function cachedDigestText(digest, text) {
    try {
      if (sha256Hex(utf8Bytes(text)) === digest) return text;
    } catch (e) {}
    return null;
  }

  async function fetchVerifiedObject(digest) {
    if (!isDigest(digest)) throw new Error('invalid object digest');
    if (Object.prototype.hasOwnProperty.call(digestTextCache, digest)) {
      var mem = cachedDigestText(digest, digestTextCache[digest]);
      if (mem !== null) return mem;
      delete digestTextCache[digest];
    }
    var ss = ssGetDigest(digest);
    if (ss !== null) {
      var verifiedCached = cachedDigestText(digest, ss);
      if (verifiedCached !== null) {
        digestTextCache[digest] = verifiedCached;
        return verifiedCached;
      }
      ssRemoveDigest(digest);
    }
    var config = global.DATA_CONFIG || { getDataUrl: function (p) { return p; } };
    var url = config.getDataUrl('data/objects/' + digest);
    var bytes = await fetchObjectBytes(url);
    var actual = sha256Hex(bytes);
    if (actual !== digest) {
      delete digestTextCache[digest];
      ssRemoveDigest(digest);
      var mismatch = new Error('object digest mismatch: ' + digest);
      mismatch.digestMismatch = true;
      throw mismatch;
    }
    var text;
    try {
      text = decodeUtf8Strict(bytes);
    } catch (e) {
      delete digestTextCache[digest];
      ssRemoveDigest(digest);
      var uerr = new Error('invalid UTF-8 object bytes');
      uerr.invalidUtf8 = true;
      throw uerr;
    }
    digestTextCache[digest] = text;
    ssSetDigest(digest, text);
    return text;
  }

  async function fetchMutableText(url) {
    var res = await fetch(url, { cache: 'no-store' });
    if (!res || !res.ok) throw missingError('mutable file fetch failed: ' + url, res && res.status);
    var bytes = await readCappedBytes(res, MAX_OBJECT_BYTES, 'mutable file');
    return decodeStrictLabel(bytes, 'mutable file');
  }

  var EVIDENCE_PARSE_KEYS = { error: true };

  function parseEvidenceText(text) {
    if (text == null) return { error: 'evidence_missing', value: null };
    try {
      var parsed = parseJsonStrict(text);
      if (!isPlainObject(parsed)) return { error: 'invalid_evidence_shape', value: null };
      return { error: null, value: parsed };
    } catch (e) {
      return { error: 'invalid_evidence_json', value: null };
    }
  }

  function evidenceErrorReason(err) {
    if (!err) return 'unavailable';
    if (err.digestMismatch) return 'evidence_digest_mismatch';
    if (err.invalidUtf8) return 'evidence_invalid_utf8';
    if (err.byteLimit) return 'evidence_too_large';
    if (err.missingObject) return 'evidence_missing';
    return 'evidence_unavailable';
  }

  function refreshNeeded(cause, fallbackEntry) {
    var err = new Error('manifest refresh required');
    err.needsRefresh = true;
    err.missingObject = true;
    err.cause = cause;
    err.fallbackEntry = fallbackEntry || null;
    return err;
  }

  function makeResolvedEntry(date, snapshot, language, want, text, tv, evObject, evText, evReason, summaryDigest, evDigest, provenance) {
    return {
      date: date,
      dateStr: date,
      language: language,
      want: want,
      text: text,
      evidence: evObject,
      evidenceText: evText,
      evidenceUnavailable: evObject === null,
      evidenceUnavailableReason: evObject === null ? evReason : null,
      format: snapshot.format,
      summaryDigest: summaryDigest,
      evidenceDigest: evDigest,
      provenance: provenance,
      snapshotRevision: snapshot.revision
    };
  }

  /* ---------------- 日期解析(单一快照) ---------------- */

  async function resolveFromSnapshot(date, snapshot, allowRefresh) {
    var locales = snapshot.dateLanguageMap.get(date);
    if (!locales || !locales.length) {
      throw missingError('date absent from manifest: ' + date, 404);
    }
    var language = chooseLanguageFor(locales, snapshot.want);
    var want = snapshot.want || preferredLanguage();
    var evObject = null;
    var evText = null;
    var evReason = null;
    var evDigest = null;
    var provenance = null;
    var summaryDigest = null;

    if (snapshot.format === 'digest') {
      var entry = snapshot.entries && snapshot.entries[date];
      var summary = entry && entry.summaries ? entry.summaries[language] : null;
      if (!summary) throw missingError('locale absent from digest snapshot', 404);
      var summaryText;
      try {
        summaryText = await fetchVerifiedObject(summary.digest);
      } catch (err) {
        if (err && err.missingObject && allowRefresh) throw refreshNeeded(err);
        throw err;
      }
      summaryDigest = summary.digest;
      provenance = summary.provenance;
      evDigest = entry.evidence_digest || null;
      if (evDigest) {
        try {
          var text = await fetchVerifiedObject(evDigest);
          var parsedEv = parseEvidenceText(text);
          if (parsedEv.error) {
            evReason = parsedEv.error;
          } else {
            evText = text;
            evObject = parsedEv.value;
          }
        } catch (err2) {
          evReason = evidenceErrorReason(err2);
          if (err2 && err2.missingObject && allowRefresh) {
            throw refreshNeeded(err2, makeResolvedEntry(
              date, snapshot, language, want, summaryText, null,
              null, null, evReason, summaryDigest, evDigest, provenance
            ));
          }
        }
      } else {
        evReason = 'evidence_not_published';
      }
      return makeResolvedEntry(
        date, snapshot, language, want, summaryText, null,
        evObject, evText, evReason, summaryDigest, evDigest, provenance
      );
    }

    var config = global.DATA_CONFIG || { getDataUrl: function (p) { return p; } };
    var summaryUrl = config.getDataUrl('data/' + date + '_AI_enhanced_' + language + '.jsonl');
    var summaryBytes;
    try {
      summaryBytes = await fetchMutableText(summaryUrl);
    } catch (err3) {
      if (err3 && err3.missingObject && allowRefresh) throw refreshNeeded(err3);
      throw err3;
    }
    var evidenceUrl = config.getDataUrl('data/' + date + '_AI_enhanced_Evidence.json');
    try {
      var mutableEv = await fetchMutableText(evidenceUrl);
      var parsedMutable = parseEvidenceText(mutableEv);
      if (parsedMutable.error) {
        evReason = parsedMutable.error;
      } else {
        evText = mutableEv;
        evObject = parsedMutable.value;
      }
    } catch (err4) {
      evReason = evidenceErrorReason(err4);
      if (err4 && err4.missingObject && allowRefresh) {
        throw refreshNeeded(err4, makeResolvedEntry(
          date, snapshot, language, want, summaryBytes, null,
          null, null, evReason, null, null, null
        ));
      }
    }
    return makeResolvedEntry(
      date, snapshot, language, want, summaryBytes, null,
      evObject, evText, evReason, null, null, null
    );
  }

  async function resolveRangeAttempt(dates, snapshot, allowRefresh) {
    return Promise.all(dates.map(async function (date) {
      try {
        var entry = await resolveFromSnapshot(date, snapshot, allowRefresh);
        return { ok: true, date: date, entry: entry };
      } catch (err) {
        if (err && err.needsRefresh) {
          return {
            ok: false, date: date, needsRefresh: true,
            error: err.cause || err, fallback: err.fallbackEntry || null
          };
        }
        console.warn('[store] ' + date + ' 跳过:', err && err.message);
        return { ok: false, date: date, error: err };
      }
    }));
  }

  function sameDateList(a, b) {
    if (a.length !== b.length) return false;
    for (var i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
    return true;
  }

  async function fetchRange(dates, snapshot) {
    var snapshotInput = snapshot || captureSnapshot();
    var requested = Array.isArray(dates) ? dates.slice() : [];
    var originalMembership = datesInSnapshot(snapshotInput);
    var fullRange = sameDateList(requested, originalMembership);
    var result = await resolveRangeAttempt(requested, snapshotInput, true);
    var finalSnapshot = snapshotInput;
    var refreshFailed = false;
    if (result.some(function (r) { return !r.ok && r.needsRefresh; })) {
      var refreshed = null;
      try {
        refreshed = await refreshSnapshotAfter(snapshotInput.revision);
      } catch (refreshErr) {
        refreshFailed = true;
        console.warn('[store] manifest refresh failed; keeping verified summaries:', refreshErr && refreshErr.message);
        result = result.map(function (r) {
          if (r.ok) return r;
          if (r.needsRefresh && r.fallback) {
            return { ok: true, date: r.date, entry: r.fallback };
          }
          return r;
        });
      }
      if (!refreshFailed && refreshed) {
        finalSnapshot = refreshed;
        var nextDates = fullRange
          ? datesInSnapshot(finalSnapshot)
          : requested.filter(function (d) { return finalSnapshot.dateLanguageMap.has(d); });
        result = await resolveRangeAttempt(nextDates, finalSnapshot, false);
      }
    }
    var out = [];
    result.forEach(function (r) {
      if (r.ok) out.push(Object.assign({ date: r.date }, r.entry));
    });
    out.snapshot = finalSnapshot;
    out.revision = finalSnapshot.revision;
    out.want = finalSnapshot.want;
    out.rangeKey = rangeKeyFor(finalSnapshot);
    out.rangeStart = finalSnapshot.start;
    out.rangeEnd = finalSnapshot.end;
    out.refreshed = finalSnapshot.revision !== snapshotInput.revision;
    out.refreshFailed = refreshFailed;
    return out;
  }

  async function resolveDay(date) {
    if (!state.ready) await loadAvailableDates();
    var snapshot = captureSnapshot();
    try {
      return await resolveFromSnapshot(date, snapshot, true);
    } catch (err) {
      if (err && err.needsRefresh) {
        var refreshed;
        try {
          refreshed = await refreshSnapshotAfter(snapshot.revision);
        } catch (refreshErr) {
          if (err.fallbackEntry) return err.fallbackEntry;
          throw refreshErr;
        }
        return resolveFromSnapshot(date, refreshed, false);
      }
      throw err;
    }
  }

  async function fetchDay(date) {
    var resolved = await resolveDay(date);
    return resolved.text;
  }

  /* ---------------- 当前日期范围 ---------------- */

  function datesInRange() {
    return state.availableDates.filter(function (d) {
      return (!state.start || d >= state.start) && (!state.end || d <= state.end);
    });
  }

  function setRange(start, end, opts) {
    if (start && end && start > end) { var t = start; start = end; end = t; }
    if (state.start === start && state.end === end && !(opts && opts.force)) return;
    state.start = start;
    state.end = end;
    emit('rangechange', { start: start, end: end, dates: datesInRange() });
  }

  function presetRange(days) {
    var d = state.availableDates;
    if (!d.length) return null;
    var start = days === 0 ? d[0] : d[Math.max(0, d.length - days)];
    return { start: start, end: d[d.length - 1] };
  }

  global.Store = {
    on: on,
    emit: emit,
    state: state,
    loadAvailableDates: loadAvailableDates,
    refreshManifest: loadAvailableDates,
    parseManifest: parseManifest,
    fetchDay: fetchDay,
    resolveDay: resolveDay,
    fetchRange: fetchRange,
    resolveRange: fetchRange,
    datesInRange: datesInRange,
    datesInSnapshot: datesInSnapshot,
    captureSnapshot: captureSnapshot,
    rangeKey: rangeKeyFor,
    setRange: setRange,
    presetRange: presetRange,
    languageForDate: languageForDate,
    preferredLanguage: preferredLanguage,
    summaryLanguageMatches: summaryLanguageMatches,
    sha256Hex: function (value) {
      return sha256Hex(value instanceof Uint8Array ? value : utf8Bytes(value));
    }
  };
})(window);
