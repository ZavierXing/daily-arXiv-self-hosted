/**
 * Locale-neutral evidence validation and time-aware eligibility.
 *
 * Claims come only from the manifest-resolved date evidence payload. Optional
 * nested fields are validated independently against the emitted eligibility
 * contract so invalid facts never create badges/links or hide valid siblings.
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
  var REPO_OWNER_RE = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$/;
  var REPO_NAME_RE = /^[A-Za-z0-9._-]{1,100}$/;
  var VALID_STATES = { current: true, stale: true, unavailable: true, inaccessible: true };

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
  function hasText(v, max) {
    return typeof v === 'string' && v.length <= max && v.trim().length > 0;
  }

  function parseRepoIdentity(value, allowBare) {
    if (typeof value !== 'string') return null;
    var s = value.trim();
    if (!s || s.length > MAX_DECLARED_URL || /[\u0000-\u0020<>"']/.test(s)) return null;
    var owner = null, repo = null;
    if (allowBare && s.indexOf('/') > 0 && s.indexOf('://') < 0 &&
        !/^github\.com\//i.test(s) && !/^www\.github\.com\//i.test(s)) {
      var parts = s.split('/');
      if (parts.length !== 2) return null;
      owner = parts[0];
      repo = parts[1];
    } else {
      var raw = s;
      if (!/^https?:\/\//i.test(raw)) raw = 'https://' + raw;
      try {
        var u = new URL(raw);
        if (u.protocol !== 'http:' && u.protocol !== 'https:') return null;
        if (u.hostname.toLowerCase() !== 'github.com' && u.hostname.toLowerCase() !== 'www.github.com') return null;
        if (u.port || u.username || u.password || u.search || u.hash) return null;
        var segs = u.pathname.replace(/^\/+|\/+$/g, '').split('/');
        if (segs.length !== 2) return null;
        owner = decodeURIComponent(segs[0]);
        repo = decodeURIComponent(segs[1]);
      } catch (e) {
        var m = /^https?:\/\/(?:www\.)?github\.com\/([^\/?#\s]+)\/([^\/?#\s]+)\/?$/i.exec(s);
        if (!m) return null;
        owner = m[1]; repo = m[2];
      }
      if (repo.toLowerCase().slice(-4) === '.git') repo = repo.slice(0, -4);
    }
    if (!owner || !repo || !REPO_OWNER_RE.test(owner) || !REPO_NAME_RE.test(repo) ||
        repo === '.' || repo === '..' || repo.slice(-1) === '.') return null;
    return {
      key: (owner + '/' + repo).toLowerCase(),
      url: 'https://github.com/' + owner + '/' + repo
    };
  }

  function repoPair(repoKey, declaredUrl) {
    var keyIdentity = parseRepoIdentity(repoKey, true);
    if (!keyIdentity) return null;
    var urlIdentity = parseRepoIdentity(declaredUrl, false);
    if (!urlIdentity) return null;
    if (keyIdentity.key !== urlIdentity.key) return null;
    return urlIdentity;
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
    var identity = parseRepoIdentity(value, false);
    return identity ? identity.url : null;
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

  function normalizeReturnedBase(value) {
    if (typeof value !== 'string') return null;
    var text = value.trim();
    if (!text || text.length > MAX_ID_LENGTH || text.indexOf('://') >= 0 || /\s/.test(text)) return null;
    var split = splitRawId(text);
    if (!split.base || split.reason !== null) return null;
    return split.base;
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

  function sanitizeCitation(raw, expectedBase) {
    if (!isObj(raw) || !expectedBase) return null;
    var rawState = nonEmptyString(raw.state, 32) || 'unavailable';
    var currentFlag = raw.current === true;
    var stateConsistent = (currentFlag && rawState === 'current') ||
      (!currentFlag && rawState !== 'current');
    var hasReturned = Object.prototype.hasOwnProperty.call(raw, 'returned_arxiv_id');
    var returnedOk = !hasReturned ||
      normalizeReturnedBase(raw.returned_arxiv_id) === expectedBase;
    var envelopeOk = raw.scope === 'paper' &&
      raw.source === 'semantic_scholar' &&
      VALID_STATES[rawState] === true &&
      stateConsistent &&
      returnedOk;
    var history = [];
    if (Array.isArray(raw.history)) {
      raw.history.slice(0, 128).forEach(function (h) {
        if (!isObj(h)) return;
        if (h.scope !== 'paper' || h.source !== 'semantic_scholar') return;
        var returnedBase = normalizeReturnedBase(h.returned_arxiv_id);
        if (returnedBase === null || returnedBase !== expectedBase) return;
        var observed = isMs(h.observed_at) ? h.observed_at : null;
        var deadline = isMs(h.freshness_deadline) ? h.freshness_deadline : null;
        if (observed === null || deadline === null || deadline <= observed) return;
        if (!isNonNegInt(h.count)) return;
        history.push({
          count: h.count,
          observedAt: observed,
          freshnessDeadline: deadline,
          source: 'semantic_scholar',
          sourceVersion: boundedString(h.source_version, 128),
          returnedArxivId: h.returned_arxiv_id
        });
      });
    }
    var count = isNonNegInt(raw.count) ? raw.count : null;
    var observedAt = isMs(raw.observed_at) ? raw.observed_at : null;
    var deadline = isMs(raw.freshness_deadline) ? raw.freshness_deadline : null;
    var claimedCurrent = currentFlag && rawState === 'current';
    var returnedBacked = (hasReturned && returnedOk) || history.some(function (h) {
      return h.count === count && h.observedAt === observedAt;
    });
    var unbackedCount = count !== null && !returnedBacked;
    if (unbackedCount) count = null;
    if (!returnedBacked && history.length === 0) {
      observedAt = null;
      deadline = null;
    }
    var validCurrent = envelopeOk && claimedCurrent && count !== null &&
      observedAt !== null && deadline !== null && deadline > observedAt &&
      returnedBacked;
    var reason = nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128);
    var state = envelopeOk ? rawState : 'unavailable';
    if (!envelopeOk) {
      reason = 'invalid_evidence_field';
      count = null;
      observedAt = null;
      deadline = null;
    } else if (!validCurrent) {
      if (claimedCurrent && unbackedCount) reason = reason || 'missing_returned_id';
      else if (claimedCurrent && count === null) reason = reason || 'matched_without_count';
      else if (claimedCurrent && observedAt === null) reason = 'observation_missing';
      else if (claimedCurrent && (deadline === null || deadline <= observedAt)) reason = 'freshness_unknown';
      else if (claimedCurrent && !returnedBacked) reason = reason || 'missing_returned_id';
      else if (claimedCurrent) reason = reason || 'unavailable';
      else if (state === 'current' && raw.current !== false) reason = reason || 'invalid_evidence_field';
      else if (!reason) reason = 'unavailable';
    }
    if (claimedCurrent && !validCurrent) state = 'unavailable';
    return {
      state: state,
      current: validCurrent,
      count: count,
      observedAt: observedAt,
      freshnessDeadline: deadline,
      reason: validCurrent ? null : reason,
      latestAttempt: sanitizeAttempt(raw.latest_attempt),
      history: history,
      present: true
    };
  }

  function sanitizePublicationHistory(rawList, expectedVersion) {
    var history = [];
    if (!Array.isArray(rawList)) return history;
    rawList.slice(0, 128).forEach(function (h) {
      if (!isObj(h)) return;
      if (h.scope !== 'version' || h.source !== 'arxiv') return;
      if (!Object.prototype.hasOwnProperty.call(h, 'identity_provenance')) return;
      if (h.identity_provenance !== 'verified_exact' &&
          h.identity_provenance !== 'legacy_unverified' &&
          h.identity_provenance !== null) return;
      if (h.version !== undefined && parseVersionNumber(h.version) !== expectedVersion) return;
      var observed = isMs(h.observed_at) ? h.observed_at : null;
      var deadline = isMs(h.freshness_deadline) ? h.freshness_deadline : null;
      if (observed === null || deadline === null || deadline <= observed) return;
      var comments = hasText(h.comments, MAX_COMMENTS) ? h.comments : null;
      var journalRef = hasText(h.journal_ref, MAX_JOURNAL_REF) ? h.journal_ref : null;
      var doi = hasText(h.doi, MAX_DOI) ? h.doi : null;
      if (!comments && !journalRef && !doi) return;
      history.push({
        observedAt: observed,
        freshnessDeadline: deadline,
        source: 'arxiv',
        sourceVersion: boundedString(h.source_version, 128),
        comments: comments,
        journalRef: journalRef,
        doi: doi
      });
    });
    return history;
  }

  function sanitizePublication(raw, expectedVersion) {
    if (!isObj(raw)) {
      return {
        present: false, valid: false, state: 'unavailable', current: false,
        observedAt: null, freshnessDeadline: null, reason: 'invalid_evidence_field',
        comments: null, journalRef: null, doi: null, history: [], latestAttempt: null
      };
    }
    var identityEnvelopeOk = raw.scope === 'version' &&
      raw.source === 'arxiv' &&
      parseVersionNumber(raw.version) === expectedVersion;
    var state = nonEmptyString(raw.state, 32) || 'unavailable';
    var history = identityEnvelopeOk
      ? sanitizePublicationHistory(raw.history, expectedVersion) : [];
    var hasProvenance = Object.prototype.hasOwnProperty.call(raw, 'provenance');
    var hasIdentityProvenance = Object.prototype.hasOwnProperty.call(raw, 'identity_provenance');
    var identityProvenance = raw.identity_provenance;
    var provenanceOk = hasIdentityProvenance &&
      (identityProvenance === null ||
       identityProvenance === 'verified_exact' ||
       identityProvenance === 'legacy_unverified');
    var envelopeOk = identityEnvelopeOk &&
      hasProvenance && raw.provenance === 'arxiv_recorded_author_supplied' &&
      provenanceOk &&
      VALID_STATES[state] === true;
    var currentFlag = raw.current === true;
    var stateConsistent = (currentFlag && state === 'current') || (!currentFlag && state !== 'current');
    var comments = hasText(raw.comments, MAX_COMMENTS) ? raw.comments : null;
    var journalRef = hasText(raw.journal_ref, MAX_JOURNAL_REF) ? raw.journal_ref : null;
    var doi = hasText(raw.doi, MAX_DOI) ? raw.doi : null;
    var hasSupporting = !!(comments || journalRef || doi);
    var observedAt = isMs(raw.observed_at) ? raw.observed_at : null;
    var deadline = isMs(raw.freshness_deadline) ? raw.freshness_deadline : null;
    var reason = nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128);
    var current = false;
    if (!envelopeOk || !stateConsistent) {
      reason = 'invalid_evidence_field';
      state = 'unavailable';
      observedAt = null;
      deadline = null;
      comments = journalRef = doi = null;
    } else if (currentFlag) {
      if (identityProvenance !== 'verified_exact') {
        reason = identityProvenance === 'legacy_unverified'
          ? 'unverified_version_provenance' : 'invalid_evidence_field';
      } else if (!hasSupporting) {
        reason = 'no_recorded_publication_info';
      } else if (observedAt === null) {
        reason = 'observation_missing';
      } else if (deadline === null || deadline <= observedAt) {
        reason = 'freshness_unknown';
      } else {
        current = true;
        reason = null;
      }
    } else if (!reason) {
      if (identityProvenance === 'legacy_unverified') {
        reason = 'unverified_version_provenance';
      } else {
        reason = state === 'stale' ? 'freshness_expired' : 'unavailable';
      }
    }
    if (currentFlag && !current) {
      state = 'unavailable';
      if (
        observedAt === null || deadline === null || deadline <= observedAt
      ) {
        observedAt = null;
        deadline = null;
      }
    }
    var valid = envelopeOk && stateConsistent && (!currentFlag || current);
    return {
      present: true,
      valid: valid,
      state: state,
      current: current,
      observedAt: observedAt,
      freshnessDeadline: deadline,
      reason: reason,
      comments: envelopeOk ? comments : null,
      journalRef: envelopeOk ? journalRef : null,
      doi: envelopeOk ? doi : null,
      latestAttempt: sanitizeAttempt(raw.latest_attempt),
      history: history
    };
  }

  function sanitizeRepoHistory(rawList) {
    var history = [];
    if (!Array.isArray(rawList)) return history;
    rawList.slice(0, 128).forEach(function (h) {
      if (!isObj(h)) return;
      if (h.scope !== 'version' || h.source !== 'github') return;
      if (h.facts_scope !== 'repository') return;
      if (h.fact_provenance !== 'verified_exact' &&
          h.fact_provenance !== 'legacy_unverified' &&
          h.fact_provenance !== null) return;
      var observed = isMs(h.observed_at) ? h.observed_at : null;
      var deadline = isMs(h.freshness_deadline) ? h.freshness_deadline : null;
      if (observed === null || deadline === null || deadline <= observed) return;
      var pushed = typeof h.pushed_at === 'string'
        ? boundedString(h.pushed_at, 64)
        : (isMs(h.pushed_at) ? h.pushed_at : null);
      history.push({
        observedAt: observed,
        freshnessDeadline: deadline,
        archived: h.archived === true,
        stars: isNonNegInt(h.stars) ? h.stars : null,
        forks: isNonNegInt(h.forks) ? h.forks : null,
        pushedAt: pushed,
        source: 'github',
        factsScope: 'repository',
        factProvenance: boundedString(h.fact_provenance, 64)
      });
    });
    return history;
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

  function sanitizeRepositoryEntry(raw, expectedVersion) {
    if (!isObj(raw)) return null;
    if (raw.scope !== 'version' || raw.source !== 'github' ||
        parseVersionNumber(raw.version) !== expectedVersion) {
      return {
        repoKey: null, declaredUrl: null, approvedUrl: null, canonicalKey: null,
        validIdentity: false, declarationState: null, declarationProvenance: null,
        state: 'unavailable', current: false, accessible: null, archived: false,
        stars: null, forks: null, pushedAt: null, observedAt: null,
        freshnessDeadline: null, declarationObservedAt: null,
        declarationFreshnessDeadline: null, reason: 'invalid_evidence_field',
        invalidReason: 'invalid_evidence_field', latestAttempt: null,
        history: [], declarationHistory: []
      };
    }
    var state = nonEmptyString(raw.state, 32) || 'unavailable';
    var history = sanitizeRepoHistory(raw.history);
    var declHistory = [];
    if (Array.isArray(raw.declaration_history)) {
      raw.declaration_history.slice(0, 128).forEach(function (h) {
        var d = sanitizeDeclarationHistory(h);
        if (d) declHistory.push(d);
      });
    }
    var hasDeclarationProvenance = Object.prototype.hasOwnProperty.call(raw, 'declaration_provenance');
    var declarationProvenance = raw.declaration_provenance;
    var declarationProvenanceOk = hasDeclarationProvenance &&
      (declarationProvenance === null ||
       declarationProvenance === 'verified_exact' ||
       declarationProvenance === 'legacy_unverified');
    var factProvenance = raw.fact_provenance;
    var factProvenanceOk = factProvenance === undefined ||
      factProvenance === null ||
      factProvenance === 'verified_exact' ||
      factProvenance === 'legacy_unverified';
    var envelopeOk = raw.scope === 'version' &&
      raw.source === 'github' &&
      parseVersionNumber(raw.version) === expectedVersion &&
      raw.facts_scope === 'repository' &&
      (raw.declaration_state === 'current' || raw.declaration_state === 'removed') &&
      declarationProvenanceOk &&
      factProvenanceOk &&
      VALID_STATES[state] === true;
    var declarationCurrent = raw.declaration_state === 'current' &&
      declarationProvenance === 'verified_exact';
    var declarationRemoved = raw.declaration_state === 'removed';
    var identity = repoPair(raw.repo_key, raw.declared_url);
    var observedAt = isMs(raw.observed_at) ? raw.observed_at : null;
    var deadline = isMs(raw.freshness_deadline) ? raw.freshness_deadline : null;
    var declarationObservedAt = isMs(raw.declaration_observed_at) ? raw.declaration_observed_at : null;
    var declarationDeadline = isMs(raw.declaration_freshness_deadline) ? raw.declaration_freshness_deadline : null;
    var currentFlag = raw.current === true;
    var accessible = raw.accessible === true ? true : (raw.accessible === false ? false : null);
    var reason = nonEmptyString(raw.unavailable_reason, 128) || nonEmptyString(raw.reason, 128);
    var invalidReason = null;
    var current = false;
    if (!envelopeOk) {
      invalidReason = 'invalid_evidence_field';
      state = 'unavailable';
    } else if (declarationRemoved) {
      invalidReason = 'declaration_removed';
    } else if (!declarationCurrent) {
      invalidReason = raw.declaration_state === 'current'
        ? 'unverified_declaration_provenance'
        : 'invalid_evidence_field';
    } else if (factProvenance === 'legacy_unverified') {
      invalidReason = 'unverified_repository_facts';
    } else if (!identity) {
      invalidReason = 'repository_identity_mismatch';
    } else if (currentFlag && state !== 'current') {
      invalidReason = 'invalid_evidence_field';
    } else if (!currentFlag && state === 'current') {
      invalidReason = 'invalid_evidence_field';
    } else if (currentFlag) {
      if (accessible !== true) invalidReason = 'repository_inaccessible';
      else if (observedAt === null || declarationObservedAt === null) invalidReason = 'observation_missing';
      else if (deadline === null || deadline <= observedAt ||
               declarationDeadline === null || declarationDeadline <= declarationObservedAt) {
        invalidReason = 'freshness_unknown';
      } else {
        current = true;
      }
    } else if (!reason) {
      reason = state === 'inaccessible' ? 'repository_inaccessible'
        : (state === 'stale' ? 'freshness_expired' : 'repository_unavailable');
    }
    if (invalidReason) state = 'unavailable';
    return {
      repoKey: nonEmptyString(raw.repo_key, MAX_DECLARED_URL),
      declaredUrl: boundedString(raw.declared_url, MAX_DECLARED_URL),
      approvedUrl: identity ? identity.url : null,
      canonicalKey: identity ? identity.key : null,
      validIdentity: !!identity,
      declarationState: raw.declaration_state,
      declarationProvenance: raw.declaration_provenance,
      state: state,
      current: current,
      accessible: accessible,
      archived: raw.archived === true,
      stars: isNonNegInt(raw.stars) ? raw.stars : null,
      forks: isNonNegInt(raw.forks) ? raw.forks : null,
      pushedAt: typeof raw.pushed_at === 'string'
        ? boundedString(raw.pushed_at, 64)
        : (isMs(raw.pushed_at) ? raw.pushed_at : null),
      observedAt: observedAt,
      freshnessDeadline: deadline,
      declarationObservedAt: declarationObservedAt,
      declarationFreshnessDeadline: declarationDeadline,
      reason: invalidReason || reason,
      invalidReason: invalidReason,
      latestAttempt: sanitizeAttempt(raw.latest_attempt),
      history: history,
      declarationHistory: declHistory
    };
  }

  function sanitizeRepositoryStatus(raw, expectedVersion) {
    if (!isObj(raw)) return null;
    if (raw.scope !== undefined && raw.scope !== 'version') return null;
    if (raw.source !== undefined && raw.source !== 'github') return null;
    if (raw.version !== undefined && parseVersionNumber(raw.version) !== expectedVersion) return null;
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
    if (raw.scope !== 'version') return null;
    if (raw.arxiv_id !== expectedBase || raw.paper_id !== expectedBase) return null;
    if (parseVersionNumber(raw.version) !== expectedVersion) return null;
    var repos = [];
    if (Array.isArray(raw.repositories)) {
      raw.repositories.slice(0, 64).forEach(function (r) {
        var entry = sanitizeRepositoryEntry(r, expectedVersion);
        if (entry) repos.push(entry);
      });
    } else if (raw.repositories !== undefined && raw.repositories !== null) {
      repos = [];
    }
    return {
      present: true,
      publication: sanitizePublication(raw.recorded_publication, expectedVersion),
      repositories: repos,
      repositoryStatus: sanitizeRepositoryStatus(raw.repository_status, expectedVersion)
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

  function firstCitation(candidates, base) {
    for (var i = 0; i < candidates.length; i++) {
      if (!isObj(candidates[i])) continue;
      var sanitized = sanitizeCitation(candidates[i], base);
      if (sanitized) return sanitized;
    }
    return null;
  }

  function prepare(paper, raw, resolved) {
    var rawId = raw && typeof raw.id === 'string' ? raw.id : (typeof paper.id === 'string' ? paper.id : '');
    var identity = decodeIdentity(rawId, suppliedVersionsFrom(raw));
    var sidecar = resolved && isObj(resolved.evidence) ? resolved.evidence : null;
    var evidenceReason = resolved && resolved.evidenceUnavailableReason
      ? String(resolved.evidenceUnavailableReason)
      : (!sidecar ? 'evidence_not_published' : null);
    var language = resolved && typeof resolved.language === 'string' ? resolved.language : null;
    var descriptor = findDescriptor(sidecar, language, identity.base, rawId,
      identity.version, identity.reason);
    var descriptorMismatch = !!(descriptor && descriptor.mismatch);
    if (descriptorMismatch) descriptor = null;

    var versionReason = null;
    var versionEntry = null;
    if (!identity.base) {
      versionReason = 'invalid_identity';
    } else if (identity.reason) {
      versionReason = identity.reason;
    } else if (identity.version === null) {
      versionReason = 'no_explicit_version';
    } else if (identity.version === 0) {
      versionReason = 'no_arxiv_version';
    } else {
      var expectedKey = identity.base + '@' + identity.version;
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
      if (sidecar) {
        var citCandidates = [];
        if (descriptor && isObj(descriptor.citations)) citCandidates.push(descriptor.citations);
        if (isObj(sidecar.citations)) citCandidates.push(sidecar.citations[identity.base]);
        if (isObj(sidecar.members) && isObj(sidecar.members[identity.base])) {
          citCandidates.push(sidecar.members[identity.base].citations);
        }
        citation = firstCitation(citCandidates, identity.base);
      }
      if (!citation) {
        citation = {
          present: false, state: 'unavailable', current: false, count: null,
          observedAt: null, freshnessDeadline: null,
          reason: !sidecar ? (evidenceReason || 'evidence_not_published') : 'never_checked',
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
      nextDeadline: eligible ? cit.freshnessDeadline : null,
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
    var eligible = !!(pub.valid && pub.current && pub.observedAt !== null &&
      typeof pub.freshnessDeadline === 'number' && now < pub.freshnessDeadline);
    var reason = null;
    if (!eligible) {
      if (!pub.valid) reason = pub.reason || 'invalid_evidence_field';
      else if (pub.current && typeof pub.freshnessDeadline === 'number' && now >= pub.freshnessDeadline) reason = 'freshness_expired';
      else if (pub.current && typeof pub.freshnessDeadline !== 'number') reason = 'freshness_unknown';
      else reason = pub.reason || 'no_recorded_publication_info';
    }
    return {
      eligible: eligible,
      current: pub.current && !!pub.valid,
      reason: reason,
      state: eligible ? 'current' : (pub.valid && pub.state ? pub.state : 'unavailable'),
      observedAt: pub.observedAt,
      freshnessDeadline: pub.freshnessDeadline,
      comments: pub.valid && eligible ? pub.comments : null,
      journalRef: pub.valid && eligible ? pub.journalRef : null,
      doi: pub.valid && eligible ? pub.doi : null,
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
        entry.validIdentity && entry.declarationState === 'current' &&
        typeof entry.freshnessDeadline === 'number' &&
        typeof entry.declarationFreshnessDeadline === 'number' &&
        entry.observedAt !== null && entry.declarationObservedAt !== null &&
        now < entry.freshnessDeadline && now < entry.declarationFreshnessDeadline);
      var reason = null;
      if (!eligible) {
        if (entry.invalidReason) reason = entry.invalidReason;
        else if (entry.state === 'inaccessible') reason = 'repository_inaccessible';
        else if (entry.current && typeof entry.freshnessDeadline === 'number' && now >= entry.freshnessDeadline) reason = 'freshness_expired';
        else if (entry.current && typeof entry.declarationFreshnessDeadline === 'number' && now >= entry.declarationFreshnessDeadline) reason = 'declaration_freshness_expired';
        else reason = entry.reason || 'repository_unavailable';
      }
      if (eligible) {
        var minDeadline = Math.min(entry.freshnessDeadline, entry.declarationFreshnessDeadline);
        if (nextDeadline === null || minDeadline < nextDeadline) nextDeadline = minDeadline;
      }
      evaluated.push({
        repoKey: entry.repoKey,
        declaredUrl: entry.declaredUrl,
        approvedUrl: eligible ? entry.approvedUrl : null,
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
        invalidReason: entry.invalidReason,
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
    var hasInaccessible = evaluated.some(function (e) {
      return !e.invalidReason && e.state === 'inaccessible';
    });
    var allEntriesInvalid = evaluated.length > 0 && evaluated.every(function (e) {
      return !!e.invalidReason;
    });
    var reason = null;
    if (!eligibleEntries.length) {
      if (hasInaccessible) reason = 'repository_inaccessible';
      else {
        var invalid = evaluated.find(function (e) { return e.invalidReason; });
        var currentExpired = evaluated.find(function (e) { return e.current; });
        if (invalid) reason = invalid.reason;
        else if (currentExpired) reason = currentExpired.reason;
        else if (status && status.reason) reason = status.reason;
        else if (evaluated.length) reason = evaluated[0].reason;
        else reason = 'no_declared_repository';
      }
    }
    var aggregateState = 'unavailable';
    if (eligibleEntries.length) aggregateState = 'current';
    else if (hasInaccessible) aggregateState = 'inaccessible';
    else if (allEntriesInvalid) aggregateState = 'unavailable';
    else if (status && status.state && status.state !== 'current') {
      aggregateState = status.state;
    }
    return {
      eligible: eligibleEntries.length > 0,
      current: eligibleEntries.length > 0,
      reason: reason,
      state: aggregateState,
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
      return {
        citation: currentCitation({
          present: false, current: false, reason: 'evidence_not_published', history: []
        }, now),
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
      'repository_inaccessible', 'repository_unavailable', 'repository_identity_mismatch',
      'unverified_repository_facts', 'unverified_version_provenance',
      'unverified_declaration_provenance', 'no_declared_repository', 'never_checked',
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
