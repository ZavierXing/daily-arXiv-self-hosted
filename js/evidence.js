/**
 * Locale-neutral evidence validation and time-aware eligibility (task9b).
 *
 * Evidence payloads are untrusted optional JSON: each section/field is
 * validated independently so malformed optional facts never remove a paper or
 * drop its valid summary. Identity mirrors the server projection: citations
 * join by bounded base arXiv ID, version facts only by the exact displayed
 * version. One predicate supplies card badges, details, and opt-in filters.
 */
(function (global) {
  'use strict';

  var MAX_ID_LENGTH = 128;
  var MAX_VERSION_DIGITS = 9;
  var MAX_COMMENTS = 4096;
  var MAX_JOURNAL_REF = 2048;
  var MAX_DOI = 512;
  var MAX_DECLARED_URL = 2048;
  var BASE_AID_RE = /^(?:\d{4}\.\d{4,5}|[a-z-]+(?:\.[A-Z]{2})?\/\d{7})$/;

  function isObj(v) {
    return v !== null && typeof v === 'object' && !Array.isArray(v);
  }
  function isInt(v) {
    return typeof v === 'number' && isFinite(v) && Math.floor(v) === v;
  }
  function isNonNegInt(v) { return isInt(v) && v >= 0; }
  function isMs(v) { return isInt(v) && v >= 0; }
  function boundedString(v, max) {
    return typeof v === 'string' && v.length <= max ? v : null;
  }
  function nonEmptyString(v, max) {
    var s = boundedString(v, max);
    return s && s.trim() ? s : null;
  }
  function safeHttpUrl(value) {
    if (typeof value !== 'string') return null;
    var s = value.trim();
    if (!s || s.length > MAX_DECLARED_URL) return null;
    if (/[\u0000-\u0020<>"']/.test(s)) return null;
    if (!/^https?:\/\//i.test(s)) return null;
    try {
      var u = new URL(s);
      if (u.protocol !== 'http:' && u.protocol !== 'https:') return null;
      return u.href;
    } catch (e) {
      return /^https?:\/\/[A-Za-z0-9.-]+(?:[:][0-9]+)?(?:\/[^\s<>"']*)?$/i.test(s)
        ? s : null;
    }
  }
  function approvedRepoUrl(value) {
    var s = safeHttpUrl(value);
    if (!s) return null;
    try {
      var u = new URL(s);
      if (!/(^|\.)github\.com$/i.test(u.hostname)) return null;
      if (!/^\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\/?$/.test(u.pathname)) return null;
      return u.href;
    } catch (e) {
      if (!/^https?:\/\/(?:www\.)?github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+\/?$/i.test(s)) return null;
      return s;
    }
  }

  function parseVersionNumber(value) {
    if (typeof value === 'number') {
      if (!isNonNegInt(value) || value > 9007199254740991) return null;
      if (String(value).length > MAX_VERSION_DIGITS) return null;
      return value;
    }
    if (typeof value === 'string') {
      var t = value.trim();
      if (!/^v?[0-9]+$/.test(t)) return null;
      var digits = t.charAt(0) === 'v' ? t.slice(1) : t;
      if (!digits || digits.length > MAX_VERSION_DIGITS) return null;
      var n = Number(digits);
      if (!Number.isSafeInteger(n) || n < 0) return null;
      return n;
    }
    return null;
  }

  function splitRawId(rawId) {
    if (typeof rawId !== 'string') return { base: null, version: null, reason: 'invalid_identity' };
    var text = rawId.trim();
    if (!text || text.length > MAX_ID_LENGTH * 2) {
      return { base: null, version: null, reason: 'invalid_identity' };
    }
    if (/^https?:\/\//i.test(text)) {
      text = text.replace(/\/+$/, '').split('/').pop() || '';
    }
    var m = /^(.+?)v([0-9]+)$/.exec(text);
    if (m) {
      var base = m[1];
      if (!base || base.length > MAX_ID_LENGTH || !BASE_AID_RE.test(base)) {
        return { base: null, version: null, reason: 'invalid_identity' };
      }
      if (m[2].length > MAX_VERSION_DIGITS) {
        return { base: base, version: null, reason: 'invalid_explicit_version' };
      }
      var v = Number(m[2]);
      if (!Number.isSafeInteger(v) || v < 0) {
        return { base: base, version: null, reason: 'invalid_explicit_version' };
      }
      return { base: base, version: v, reason: null };
    }
    if (text.length > MAX_ID_LENGTH || !BASE_AID_RE.test(text)) {
      return { base: null, version: null, reason: 'invalid_identity' };
    }
    return { base: text, version: null, reason: null };
  }

  function decodeIdentity(rawId, suppliedVersions) {
    var split = splitRawId(rawId);
    if (!split.base) return { base: null, version: null, reason: split.reason };
    if (split.reason) return { base: split.base, version: null, reason: split.reason };
    var explicit = split.version;
    for (var i = 0; i < suppliedVersions.length; i++) {
      var raw = suppliedVersions[i];
      if (raw === null || raw === undefined) continue;
      var parsed = parseVersionNumber(raw);
      if (parsed === null) {
        return { base: split.base, version: null, reason: 'invalid_explicit_version' };
      }
      if (explicit !== null && explicit !== parsed) {
        return { base: split.base, version: null, reason: 'conflicting_version_identity' };
      }
      explicit = parsed;
    }
    return { base: split.base, version: explicit, reason: null };
  }

  function suppliedVersionsFrom(raw) {
    var out = [];
    if (!isObj(raw)) return out;
    var names = ['version', 'displayed_version', 'arxiv_version'];
    for (var i = 0; i < names.length; i++) {
      if (Object.prototype.hasOwnProperty.call(raw, names[i]) && raw[names[i]] != null) {
        out.push(raw[names[i]]);
      }
    }
    return out;
  }

  function sanitizeAttempt(raw) {
    if (!isObj(raw)) return null;
    return {
      outcome: nonEmptyString(raw.outcome, 128),
      attemptedAt: isMs(raw.attempted_at) ? raw.attempted_at : null,
      errorClass: nonEmptyString(raw.error_class, 128),
      nextRetryAt: isMs(raw.next_retry_at) ? raw.next_retry_at : null,
      noRecordUntil: isMs(raw.no_record_until) ? raw.no_record_until : null
    };
  }

  function sanitizeCitation(raw) {
    if (!isObj(raw)) return null;
    var state = nonEmptyString(raw.state, 32) || 'unavailable';
    var count = isNonNegInt(raw.count) ? raw.count : null;
    var history = [];
    if (Array.isArray(raw.history)) {
      raw.history.slice(0, 128).forEach(function (h) {
        if (!isObj(h)) return;
        var entry = {
          count: isNonNegInt(h.count) ? h.count : null,
          observedAt: isMs(h.observed_at) ? h.observed_at : null,
          freshnessDeadline: isMs(h.freshness_deadline) ? h.freshness_deadline : null,
          source: nonEmptyString(h.source, 128),
          sourceVersion: boundedString(h.source_version, 128),
          returnedArxivId: boundedString(h.returned_arxiv_id, MAX_ID_LENGTH)
        };
        if (entry.observedAt !== null || entry.count !== null) history.push(entry);
      });
    }
    return {
      state: state,
      current: raw.current === true && state === 'current',
      count: count,
      observedAt: isMs(raw.observed_at) ? raw.observed_at : null,
      freshnessDeadline: isMs(raw.freshness_deadline) ? raw.freshness_deadline : null,
      reason: nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128),
      latestAttempt: sanitizeAttempt(raw.latest_attempt),
      history: history,
      present: true
    };
  }

  function sanitizePublication(raw) {
    if (!isObj(raw)) {
      return {
        present: false, state: 'unavailable', current: false, observedAt: null,
        freshnessDeadline: null, reason: 'invalid_evidence_field', comments: null,
        journalRef: null, doi: null, history: [], latestAttempt: null
      };
    }
    var state = nonEmptyString(raw.state, 32) || 'unavailable';
    var history = [];
    if (Array.isArray(raw.history)) {
      raw.history.slice(0, 128).forEach(function (h) {
        if (!isObj(h)) return;
        var entry = {
          observedAt: isMs(h.observed_at) ? h.observed_at : null,
          freshnessDeadline: isMs(h.freshness_deadline) ? h.freshness_deadline : null,
          source: nonEmptyString(h.source, 128),
          sourceVersion: boundedString(h.source_version, 128),
          comments: boundedString(h.comments, MAX_COMMENTS),
          journalRef: boundedString(h.journal_ref, MAX_JOURNAL_REF),
          doi: boundedString(h.doi, MAX_DOI)
        };
        if (entry.observedAt !== null || entry.comments || entry.journalRef || entry.doi) history.push(entry);
      });
    }
    return {
      present: true,
      state: state,
      current: raw.current === true && state === 'current',
      observedAt: isMs(raw.observed_at) ? raw.observed_at : null,
      freshnessDeadline: isMs(raw.freshness_deadline) ? raw.freshness_deadline : null,
      reason: nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128),
      comments: boundedString(raw.comments, MAX_COMMENTS),
      journalRef: boundedString(raw.journal_ref, MAX_JOURNAL_REF),
      doi: boundedString(raw.doi, MAX_DOI),
      latestAttempt: sanitizeAttempt(raw.latest_attempt),
      history: history
    };
  }

  function sanitizeRepoObservation(raw) {
    if (!isObj(raw)) return null;
    var entry = {
      observedAt: isMs(raw.observed_at) ? raw.observed_at : null,
      freshnessDeadline: isMs(raw.freshness_deadline) ? raw.freshness_deadline : null,
      archived: raw.archived === true,
      stars: isNonNegInt(raw.stars) ? raw.stars : null,
      forks: isNonNegInt(raw.forks) ? raw.forks : null,
      pushedAt: typeof raw.pushed_at === 'string'
        ? boundedString(raw.pushed_at, 64)
        : (isMs(raw.pushed_at) ? raw.pushed_at : null),
      source: nonEmptyString(raw.source, 128),
      factsScope: boundedString(raw.facts_scope, 64),
      factProvenance: boundedString(raw.fact_provenance, 64)
    };
    if (entry.observedAt === null && entry.stars === null && entry.forks === null) return null;
    return entry;
  }

  function sanitizeDeclarationHistory(raw) {
    if (!isObj(raw)) return null;
    return {
      repoKey: boundedString(raw.repo_key, MAX_DECLARED_URL),
      declaredUrl: boundedString(raw.declared_url, MAX_DECLARED_URL),
      startedAt: isMs(raw.started_at) ? raw.started_at : (isMs(raw.declared_at) ? raw.declared_at : null),
      endedAt: isMs(raw.ended_at) ? raw.ended_at : null,
      active: raw.active === true,
      declarationProvenance: boundedString(raw.declaration_provenance, 64),
      definitiveOutcome: isObj(raw.definitive) && typeof raw.definitive.outcome === 'string'
        ? boundedString(raw.definitive.outcome, 64) : null
    };
  }

  function sanitizeRepositoryEntry(raw) {
    if (!isObj(raw)) return null;
    var state = nonEmptyString(raw.state, 32) || 'unavailable';
    var history = [];
    if (Array.isArray(raw.history)) {
      raw.history.slice(0, 128).forEach(function (h) {
        var obs = sanitizeRepoObservation(h);
        if (obs) history.push(obs);
      });
    }
    var declHistory = [];
    if (Array.isArray(raw.declaration_history)) {
      raw.declaration_history.slice(0, 128).forEach(function (h) {
        var d = sanitizeDeclarationHistory(h);
        if (d) declHistory.push(d);
      });
    }
    return {
      repoKey: nonEmptyString(raw.repo_key, MAX_DECLARED_URL),
      declaredUrl: boundedString(raw.declared_url, MAX_DECLARED_URL),
      state: state,
      current: raw.current === true && state === 'current',
      accessible: raw.accessible === true ? true : (raw.accessible === false ? false : null),
      archived: raw.archived === true,
      stars: isNonNegInt(raw.stars) ? raw.stars : null,
      forks: isNonNegInt(raw.forks) ? raw.forks : null,
      pushedAt: typeof raw.pushed_at === 'string'
        ? boundedString(raw.pushed_at, 64)
        : (isMs(raw.pushed_at) ? raw.pushed_at : null),
      observedAt: isMs(raw.observed_at) ? raw.observed_at : null,
      freshnessDeadline: isMs(raw.freshness_deadline) ? raw.freshness_deadline : null,
      declarationObservedAt: isMs(raw.declaration_observed_at) ? raw.declaration_observed_at : null,
      declarationFreshnessDeadline: isMs(raw.declaration_freshness_deadline)
        ? raw.declaration_freshness_deadline : null,
      reason: nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128),
      latestAttempt: sanitizeAttempt(raw.latest_attempt),
      history: history,
      declarationHistory: declHistory
    };
  }

  function sanitizeRepositoryStatus(raw) {
    if (!isObj(raw)) return null;
    var history = [];
    var rawHistory = Array.isArray(raw.declaration_history)
      ? raw.declaration_history : raw.history;
    if (Array.isArray(rawHistory)) {
      rawHistory.slice(0, 128).forEach(function (h) {
        var d = sanitizeDeclarationHistory(h);
        if (d) history.push(d);
      });
    }
    return {
      state: nonEmptyString(raw.state, 32) || 'unavailable',
      current: raw.current === true && raw.state === 'current',
      reason: nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128),
      nextFreshnessDeadline: isMs(raw.next_freshness_deadline) ? raw.next_freshness_deadline : null,
      declarationHistory: history
    };
  }

  function sanitizeVersionEntry(raw, expectedBase, expectedVersion) {
    if (!isObj(raw)) return null;
    if (typeof raw.arxiv_id === 'string' && raw.arxiv_id !== expectedBase) return null;
    if (typeof raw.paper_id === 'string' && raw.paper_id !== expectedBase) return null;
    if (raw.version !== undefined && raw.version !== null) {
      var parsedVersion = parseVersionNumber(raw.version);
      if (parsedVersion === null || parsedVersion !== expectedVersion) return null;
    }
    var repos = [];
    if (Array.isArray(raw.repositories)) {
      raw.repositories.slice(0, 64).forEach(function (r) {
        var entry = sanitizeRepositoryEntry(r);
        if (entry) repos.push(entry);
      });
    } else if (raw.repositories !== undefined && raw.repositories !== null) {
      repos = [];
    }
    return {
      present: true,
      publication: sanitizePublication(raw.recorded_publication),
      repositories: repos,
      repositoryStatus: sanitizeRepositoryStatus(raw.repository_status || raw.sources && raw.sources.github)
    };
  }

  function validDescriptor(raw, base, language, computedVersion, identityReason) {
    if (!isObj(raw)) return null;
    if (typeof raw.arxiv_id === 'string' && base && raw.arxiv_id !== base) return null;
    if (typeof raw.locale === 'string' && language && raw.locale !== language) return null;
    var dVersion = null;
    if (raw.version !== undefined && raw.version !== null) {
      dVersion = parseVersionNumber(raw.version);
      if (dVersion === null) return null;
    } else if (raw.displayed_version !== undefined && raw.displayed_version !== null) {
      dVersion = parseVersionNumber(raw.displayed_version);
      if (dVersion === null) return null;
    }
    if (identityReason === null && computedVersion !== null && dVersion !== null && dVersion !== computedVersion) {
      return { mismatch: true };
    }
    return {
      locale: typeof raw.locale === 'string' ? raw.locale : language,
      source: nonEmptyString(raw.source, 64),
      version: dVersion,
      displayedVersion: isNonNegInt(raw.displayed_version) ? raw.displayed_version : dVersion,
      versionAvailable: raw.version_available === true,
      versionUnavailableReason: nonEmptyString(raw.version_unavailable_reason, 128),
      versionKey: nonEmptyString(raw.version_key, MAX_ID_LENGTH + 16),
      citations: raw.citations,
      versionEvidence: raw.version_evidence
    };
  }

  function findDescriptor(sidecar, language, base, rawId, computedVersion, identityReason) {
    if (!isObj(sidecar) || !base || !language) return null;
    var candidates = [];
    var member = isObj(sidecar.members) && isObj(sidecar.members[base])
      ? sidecar.members[base] : null;
    if (member && isObj(member.locales) && isObj(member.locales[language])) {
      candidates.push(member.locales[language]);
    }
    if (isObj(sidecar.locales) && isObj(sidecar.locales[language]) &&
        isObj(sidecar.locales[language][base])) {
      candidates.push(sidecar.locales[language][base]);
    }
    if (isObj(sidecar.locale_rows) && Array.isArray(sidecar.locale_rows[language])) {
      sidecar.locale_rows[language].slice(0, 256).forEach(function (row) {
        if (!isObj(row)) return;
        if (row.arxiv_id !== base) return;
        if (rawId && typeof row.id === 'string' && row.id !== rawId) {
          // Still allow base-only id matches when raw id carries a version suffix.
          var split = splitRawId(rawId);
          if (!(split.base === base && row.id === base)) return;
        }
        candidates.push(row);
      });
    }
    var sawMismatch = false;
    for (var i = 0; i < candidates.length; i++) {
      var d = validDescriptor(candidates[i], base, language, computedVersion, identityReason);
      if (d && d.mismatch) { sawMismatch = true; continue; }
      if (d) return d;
    }
    return sawMismatch ? { mismatch: true } : null;
  }

  function firstCitation(candidates) {
    for (var i = 0; i < candidates.length; i++) {
      if (!isObj(candidates[i])) continue;
      var sanitized = sanitizeCitation(candidates[i]);
      if (sanitized) return sanitized;
    }
    return null;
  }

  function prepare(paper, raw, resolved) {
    var rawId = raw && typeof raw.id === 'string' ? raw.id : (typeof paper.id === 'string' ? paper.id : '');
    var identity = decodeIdentity(rawId, suppliedVersionsFrom(raw));
    var sidecar = resolved && isObj(resolved.evidence) ? resolved.evidence : null;
    var inline = raw && isObj(raw.evidence) ? raw.evidence : null;
    var evidenceReason = resolved && resolved.evidenceUnavailableReason
      ? String(resolved.evidenceUnavailableReason)
      : (!sidecar && !inline ? 'evidence_not_published' : null);
    var language = resolved && typeof resolved.language === 'string' ? resolved.language : null;
    var descriptor = findDescriptor(sidecar, language, identity.base, rawId,
      identity.version, identity.reason);
    var descriptorMismatch = !!(descriptor && descriptor.mismatch);
    if (descriptorMismatch) descriptor = null;

    var versionReason = null;
    var versionEntry = null;
    var expectedKey = null;
    if (!identity.base) {
      versionReason = 'invalid_identity';
    } else if (identity.reason) {
      versionReason = identity.reason;
    } else if (identity.version === null) {
      versionReason = 'no_explicit_version';
    } else if (identity.version === 0) {
      versionReason = 'no_arxiv_version';
    } else {
      expectedKey = identity.base + '@' + identity.version;
      if (descriptorMismatch) {
        versionReason = 'version_mismatch';
      } else if (descriptor && descriptor.versionAvailable === false) {
        versionReason = descriptor.versionUnavailableReason || 'version_unavailable';
      } else if (descriptor && descriptor.versionKey && descriptor.versionKey !== expectedKey) {
        versionReason = 'version_mismatch';
      } else {
        var candidates = [];
        if (descriptor && isObj(descriptor.versionEvidence)) candidates.push(descriptor.versionEvidence);
        if (sidecar && isObj(sidecar.versions) && isObj(sidecar.versions[expectedKey])) {
          candidates.push(sidecar.versions[expectedKey]);
        }
        if (sidecar && isObj(sidecar.version_evidence) && isObj(sidecar.version_evidence[expectedKey])) {
          candidates.push(sidecar.version_evidence[expectedKey]);
        }
        if (inline && isObj(inline.versions) && isObj(inline.versions[expectedKey])) {
          candidates.push(inline.versions[expectedKey]);
        }
        for (var v = 0; v < candidates.length; v++) {
          var checked = sanitizeVersionEntry(candidates[v], identity.base, identity.version);
          if (checked) { versionEntry = checked; break; }
        }
        if (!versionEntry) {
          versionReason = descriptor && descriptor.versionUnavailableReason
            ? descriptor.versionUnavailableReason : 'version_unavailable';
        }
      }
    }

    var citation = null;
    if (identity.base) {
      var citCandidates = [];
      if (descriptor && isObj(descriptor.citations)) citCandidates.push(descriptor.citations);
      if (sidecar && isObj(sidecar.citations)) citCandidates.push(sidecar.citations[identity.base]);
      if (sidecar && isObj(sidecar.members) && isObj(sidecar.members[identity.base])) {
        citCandidates.push(sidecar.members[identity.base].citations);
      }
      if (inline && isObj(inline.citations)) citCandidates.push(inline.citations[identity.base]);
      citation = firstCitation(citCandidates);
      if (!citation) {
        citation = {
          present: false, state: 'unavailable', current: false, count: null,
          observedAt: null, freshnessDeadline: null,
          reason: !sidecar && !inline ? (evidenceReason || 'evidence_not_published') : 'never_checked',
          latestAttempt: null, history: []
        };
      }
    } else {
      citation = {
        present: false, state: 'unavailable', current: false, count: null,
        observedAt: null, freshnessDeadline: null, reason: 'invalid_identity',
        latestAttempt: null, history: []
      };
    }

    return {
      rawId: rawId,
      base: identity.base,
      explicitVersion: identity.version,
      identityReason: identity.reason,
      language: language,
      versionReason: versionReason,
      versionEntry: versionEntry,
      citation: citation,
      descriptorSource: descriptor ? descriptor.source : null,
      evidenceReason: evidenceReason,
      fileMeta: {
        date: resolved && (resolved.dateStr || resolved.date) || (paper && paper.date) || null,
        language: language,
        format: resolved && resolved.format || null,
        provenance: resolved && resolved.provenance || null,
        summaryDigest: resolved && resolved.summaryDigest || null,
        evidenceDigest: resolved && resolved.evidenceDigest || null,
        snapshotRevision: resolved && resolved.snapshotRevision != null ? resolved.snapshotRevision : null,
        fileSource: descriptor ? descriptor.source : null
      }
    };
  }

  function currentCitation(cit, now) {
    var eligible = !!(cit && cit.present && cit.current && cit.count !== null &&
      typeof cit.freshnessDeadline === 'number' && now < cit.freshnessDeadline);
    var reason = null;
    if (!eligible) {
      if (!cit || !cit.present) reason = (cit && cit.reason) || 'evidence_not_published';
      else if (cit.current && cit.count === null) reason = cit.reason || 'matched_without_count';
      else if (cit.current && typeof cit.freshnessDeadline === 'number' && now >= cit.freshnessDeadline) reason = 'freshness_expired';
      else if (cit.current && typeof cit.freshnessDeadline !== 'number') reason = 'freshness_unknown';
      else reason = cit.reason || 'unavailable';
    }
    var next = eligible ? cit.freshnessDeadline : null;
    return {
      eligible: eligible,
      current: !!(cit && cit.current),
      count: cit ? cit.count : null,
      state: cit ? cit.state : 'unavailable',
      reason: reason,
      observedAt: cit ? cit.observedAt : null,
      freshnessDeadline: cit ? cit.freshnessDeadline : null,
      latestAttempt: cit ? cit.latestAttempt : null,
      history: cit ? cit.history : [],
      nextDeadline: next,
      present: !!(cit && cit.present)
    };
  }

  function evalPublication(pub, now) {
    if (!pub || !pub.present) {
      return {
        eligible: false, current: false, reason: (pub && pub.reason) || 'no_recorded_publication_info',
        state: 'unavailable', observedAt: null, freshnessDeadline: null, comments: null,
        journalRef: null, doi: null, history: pub ? pub.history : [], nextDeadline: null,
        present: false
      };
    }
    var eligible = !!(pub.current && typeof pub.freshnessDeadline === 'number' && now < pub.freshnessDeadline);
    var reason = null;
    if (!eligible) {
      if (pub.current && typeof pub.freshnessDeadline === 'number' && now >= pub.freshnessDeadline) reason = 'freshness_expired';
      else if (pub.current && typeof pub.freshnessDeadline !== 'number') reason = 'freshness_unknown';
      else reason = pub.reason || 'no_recorded_publication_info';
    }
    return {
      eligible: eligible,
      current: pub.current,
      reason: reason,
      state: eligible ? 'current' : (pub.state || 'unavailable'),
      observedAt: pub.observedAt,
      freshnessDeadline: pub.freshnessDeadline,
      comments: pub.comments,
      journalRef: pub.journalRef,
      doi: pub.doi,
      history: pub.history,
      nextDeadline: eligible ? pub.freshnessDeadline : null,
      present: true
    };
  }

  function evalRepositories(versionEntry, now) {
    if (!versionEntry) {
      return {
        eligible: false, current: false, reason: 'version_unavailable', entries: [],
        history: [], declarationHistory: [], nextDeadline: null
      };
    }
    var evaluated = [];
    var history = [];
    var declHistory = [];
    var nextDeadline = null;
    (versionEntry.repositories || []).forEach(function (entry) {
      var eligible = !!(entry.current && entry.accessible === true &&
        typeof entry.freshnessDeadline === 'number' && now < entry.freshnessDeadline &&
        (entry.declarationFreshnessDeadline === null || now < entry.declarationFreshnessDeadline));
      var reason = null;
      if (!eligible) {
        if (entry.state === 'inaccessible') reason = 'repository_inaccessible';
        else if (entry.current && typeof entry.freshnessDeadline === 'number' && now >= entry.freshnessDeadline) reason = 'freshness_expired';
        else if (entry.current && entry.declarationFreshnessDeadline !== null && now >= entry.declarationFreshnessDeadline) reason = 'declaration_freshness_expired';
        else if (entry.current && typeof entry.freshnessDeadline !== 'number') reason = 'freshness_unknown';
        else reason = entry.reason || 'repository_unavailable';
      }
      var deadlines = [];
      if (eligible) {
        deadlines.push(entry.freshnessDeadline);
        if (entry.declarationFreshnessDeadline !== null) deadlines.push(entry.declarationFreshnessDeadline);
        var minDeadline = Math.min.apply(Math, deadlines);
        if (nextDeadline === null || minDeadline < nextDeadline) nextDeadline = minDeadline;
      }
      evaluated.push({
        repoKey: entry.repoKey,
        declaredUrl: entry.declaredUrl,
        approvedUrl: approvedRepoUrl(entry.declaredUrl),
        state: entry.state,
        current: entry.current,
        eligible: eligible,
        accessible: entry.accessible,
        archived: entry.archived,
        stars: entry.stars,
        forks: entry.forks,
        pushedAt: entry.pushedAt,
        observedAt: entry.observedAt,
        freshnessDeadline: entry.freshnessDeadline,
        declarationFreshnessDeadline: entry.declarationFreshnessDeadline,
        reason: reason,
        history: entry.history,
        declarationHistory: entry.declarationHistory
      });
      entry.history.forEach(function (h) { history.push({ repoKey: entry.repoKey, entry: h }); });
      entry.declarationHistory.forEach(function (d) { declHistory.push(d); });
    });
    var status = versionEntry.repositoryStatus;
    if (status) {
      status.declarationHistory.forEach(function (d) { declHistory.push(d); });
    }
    var eligibleEntries = evaluated.filter(function (e) { return e.eligible; });
    var reason = null;
    if (!eligibleEntries.length) {
      var inaccessible = evaluated.find(function (e) { return e.state === 'inaccessible'; });
      if (inaccessible) reason = 'repository_inaccessible';
      else {
        var currentExpired = evaluated.find(function (e) { return e.current; });
        if (currentExpired) reason = currentExpired.reason;
        else if (status && status.reason) reason = status.reason;
        else if (evaluated.length) reason = evaluated[0].reason;
        else reason = 'no_declared_repository';
      }
    }
    return {
      eligible: eligibleEntries.length > 0,
      current: eligibleEntries.length > 0,
      reason: reason,
      state: eligibleEntries.length ? 'current' : (evaluated.some(function (e) { return e.state === 'inaccessible'; }) ? 'inaccessible' : (status ? status.state : 'unavailable')),
      entries: evaluated,
      eligibleEntries: eligibleEntries,
      history: history,
      declarationHistory: declHistory,
      nextDeadline: nextDeadline
    };
  }

  function evaluate(paper, nowMs) {
    var now = typeof nowMs === 'number' && isFinite(nowMs) ? nowMs : Date.now();
    var data = paper && paper.evidenceData;
    if (!data) {
      var unavailableCitation = currentCitation({
        present: false, current: false, reason: 'evidence_not_published', history: []
      }, now);
      return {
        citation: unavailableCitation,
        publication: evalPublication(null, now),
        repository: evalRepositories(null, now),
        versionReason: 'evidence_not_published',
        nextDeadline: null,
        anyEligible: false
      };
    }
    var citation = currentCitation(data.citation, now);
    var publication;
    var repository;
    if (data.versionReason) {
      publication = {
        eligible: false, current: false, reason: data.versionReason, state: 'unavailable',
        observedAt: null, freshnessDeadline: null, comments: null, journalRef: null,
        doi: null, history: [], nextDeadline: null, present: false
      };
      repository = {
        eligible: false, current: false, reason: data.versionReason, state: 'unavailable',
        entries: [], eligibleEntries: [], history: [], declarationHistory: [], nextDeadline: null
      };
    } else {
      publication = evalPublication(data.versionEntry && data.versionEntry.publication, now);
      repository = evalRepositories(data.versionEntry, now);
    }
    var deadlines = [citation.nextDeadline, publication.nextDeadline, repository.nextDeadline]
      .filter(function (d) { return typeof d === 'number' && d > now; });
    var nextDeadline = deadlines.length ? Math.min.apply(Math, deadlines) : null;
    return {
      citation: citation,
      publication: publication,
      repository: repository,
      versionReason: data.versionReason,
      nextDeadline: nextDeadline,
      anyEligible: citation.eligible || publication.eligible || repository.eligible
    };
  }

  function reasonKeys() {
    return [
      'current', 'unavailable', 'evidence_not_published', 'evidence_missing',
      'evidence_digest_mismatch', 'evidence_invalid_utf8', 'evidence_too_large',
      'invalid_evidence_json', 'invalid_evidence_shape', 'invalid_evidence_field',
      'invalid_identity', 'invalid_explicit_version', 'conflicting_version_identity',
      'no_explicit_version', 'no_arxiv_version', 'version_unavailable',
      'version_not_retained', 'version_mismatch', 'metadata_not_observed',
      'no_recorded_publication_info', 'freshness_expired', 'freshness_unknown',
      'declaration_removed', 'declaration_freshness_expired',
      'repository_inaccessible', 'repository_unavailable', 'unverified_repository_facts',
      'unverified_version_provenance', 'unverified_declaration_provenance',
      'unverified_repository_facts', 'no_declared_repository', 'never_checked',
      'matched_without_count', 'missing_returned_id', 'conflicting_id',
      'not_indexed', 'provider_unavailable', 'timeout', 'network_error',
      'server_error', 'malformed', 'protocol_error', 'rate_limited',
      'authorization_failure', 'observation_missing', 'declaration_missing',
      'subject_missing', 'no_record', 'stale'
    ];
  }

  global.Evidence = {
    prepare: prepare,
    evaluate: evaluate,
    safeHttpUrl: safeHttpUrl,
    approvedRepoUrl: approvedRepoUrl,
    parseVersionNumber: parseVersionNumber,
    decodeIdentity: decodeIdentity,
    reasonKeys: reasonKeys,
    _sanitizeCitation: sanitizeCitation,
    _sanitizeVersionEntry: sanitizeVersionEntry
  };
})(window);
