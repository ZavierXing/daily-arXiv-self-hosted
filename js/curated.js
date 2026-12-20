/**
 * Pure curated-record validation, field mapping, verified basis and ordering.
 *
 * Curated files are validated fail-closed: any row carrying a curated marker
 * must satisfy the additive contract or it is dropped. Files without curated
 * markers remain readable and are labeled as legacy records.
 */
(function (global) {
  'use strict';

  var QUALITY_RULE_VERSION = 'v1';
  var COMPONENT_ORDER = [
    'relevance',
    'engineering_innovation',
    'experiment_credibility',
    'author_track_record',
    'organization_lab',
    'code_reproducibility',
    'venue'
  ];
  var COMPONENT_WEIGHTS = {
    relevance: 25,
    engineering_innovation: 20,
    experiment_credibility: 15,
    author_track_record: 15,
    organization_lab: 10,
    code_reproducibility: 10,
    venue: 5
  };
  var QUALIFYING_ENDORSEMENTS = [
    'verified_tier_a_author',
    'verified_organization',
    'verified_university',
    'verified_lab',
    'verified_project_core_contributor'
  ];
  var QUALIFYING_ENDORSEMENT_SET = {
    verified_tier_a_author: true,
    verified_organization: true,
    verified_university: true,
    verified_lab: true,
    verified_project_core_contributor: true
  };
  var LEGACY_TRUST_FIELDS = [
    'base_relevance_score',
    'trusted_relevance_boost',
    'trusted_author_matches',
    'trusted_institution_matches'
  ];
  var CURATED_REQUIRED_FIELDS = [
    'curated',
    'quality_rank',
    'quality_score',
    'quality_coverage',
    'quality_rule_version',
    'quality_components',
    'quality_tags',
    'registry_matches',
    'identity_resolution',
    'registry_snapshot_id',
    'evidence_cutoff_ms',
    'input_fingerprint'
  ];
  var COMMON_CURATED_REQUIRED_FIELDS = [
    'curated',
    'quality_rank',
    'quality_score',
    'quality_coverage',
    'quality_rule_version',
    'quality_components',
    'quality_tags',
    'registry_snapshot_id',
    'evidence_cutoff_ms',
    'input_fingerprint'
  ];
  var IDENTITY_RESOLUTION_REQUIRED_FIELDS = [
    'identity_status',
    'method',
    'work_id',
    'provider',
    'title_match',
    'matched_authors',
    'matched_organizations',
    'matched_labs',
    'matched_projects',
    'ambiguous_authors',
    'conflicts',
    'endorsements',
    'confidence',
    'identity_provenance',
    'registry_snapshot_id',
    'evidence_cutoff_ms',
    'resolution_fingerprint',
    'metadata_observation_fingerprint'
  ];
  var CURATED_INDICATOR_KEYS = [
    'curated',
    'quality_rank',
    'quality_score',
    'quality_coverage',
    'quality_rule_version',
    'quality_components',
    'quality_tags',
    'registry_matches',
    'identity_resolution',
    'registry_snapshot_id',
    'evidence_cutoff_ms',
    'input_fingerprint',
    'identity'
  ];

  function isObj(v) {
    return v !== null && typeof v === 'object' && !Array.isArray(v);
  }
  function isNum(v) {
    return typeof v === 'number' && isFinite(v);
  }
  function isPosInt(v) {
    return isNum(v) && Math.floor(v) === v && v >= 1;
  }
  function isNonNegInt(v) {
    return isNum(v) && Math.floor(v) === v && v >= 0;
  }
  function isNonEmptyString(v) {
    return typeof v === 'string' && v.trim().length > 0;
  }
  function isStringArray(v) {
    return Array.isArray(v) && v.every(function (item) {
      return typeof item === 'string';
    });
  }
  function isNonEmptyStringArray(v) {
    return Array.isArray(v) && v.every(isNonEmptyString);
  }
  function hasOwn(obj, key) {
    return Object.prototype.hasOwnProperty.call(obj, key);
  }
  function hasIndicator(obj) {
    for (var i = 0; i < CURATED_INDICATOR_KEYS.length; i++) {
      if (hasOwn(obj, CURATED_INDICATOR_KEYS[i])) return true;
    }
    return false;
  }
  function cloneArray(arr) {
    return Array.isArray(arr) ? arr.slice() : [];
  }

  function expectedTags(components) {
    var tags = {};
    if (components.author_track_record.state === 'known') {
      tags.verified_author = true;
      if (components.author_track_record.value === 1) tags.trusted_author = true;
    }
    if (components.organization_lab.state === 'known') {
      tags.verified_organization = true;
      if (components.organization_lab.value === 1) tags.verified_lab = true;
    }
    if (components.code_reproducibility.state === 'known') {
      tags.verified_repo = true;
    }
    if (components.code_reproducibility.state === 'inferred') {
      tags.declared_repo = true;
    }
    if (components.venue.state === 'known') tags.verified_venue = true;
    if (components.engineering_innovation.state === 'unknown' &&
        components.experiment_credibility.state === 'unknown') {
      tags.abstract_only = true;
    }
    if (COMPONENT_ORDER.some(function (name) {
      return components[name].state === 'inferred';
    })) {
      tags.inferred_evidence = true;
    }
    return tags;
  }

  function validateComponent(name, comp) {
    if (!isObj(comp)) return false;
    var weight = COMPONENT_WEIGHTS[name];
    if (comp.weight !== weight) return false;
    if (comp.state !== 'known' && comp.state !== 'inferred' && comp.state !== 'unknown') {
      return false;
    }
    if (typeof comp.known !== 'boolean') return false;
    if (!isNum(comp.effective_value) || comp.effective_value < 0 || comp.effective_value > 1) {
      return false;
    }
    if (!isNum(comp.contribution) || comp.contribution < 0 || comp.contribution > weight + 1e-6) {
      return false;
    }
    if (comp.value !== null && (!isNum(comp.value) || comp.value < 0 || comp.value > 1)) {
      return false;
    }
    if (comp.state === 'known') {
      if (comp.known !== true || !isNum(comp.value) || Math.abs(comp.value - comp.effective_value) > 1e-9) {
        return false;
      }
    } else if (comp.state === 'inferred') {
      if (comp.known !== false || !isNum(comp.value)) return false;
      var expectedEffective = Math.min(comp.value, 0.5) * 0.5;
      if (Math.abs(comp.effective_value - expectedEffective) > 1e-9) return false;
    } else {
      if (comp.known !== false || comp.value !== null || comp.effective_value !== 0 || comp.contribution !== 0) {
        return false;
      }
    }
    if (Math.abs(comp.contribution - weight * comp.effective_value) > 1e-6) return false;
    if (typeof comp.source !== 'string') return false;
    if (!isStringArray(comp.matched)) return false;
    if (comp.reason !== null && typeof comp.reason !== 'string') return false;
    return true;
  }

  function validateComponents(components) {
    if (!isObj(components)) return false;
    var keys = Object.keys(components);
    if (keys.length !== COMPONENT_ORDER.length) return false;
    var knownWeight = 0;
    for (var i = 0; i < COMPONENT_ORDER.length; i++) {
      var name = COMPONENT_ORDER[i];
      if (!hasOwn(components, name) || !validateComponent(name, components[name])) {
        return false;
      }
      if (components[name].state === 'known') knownWeight += COMPONENT_WEIGHTS[name];
    }
    return knownWeight;
  }

  function validateQualityTags(tags, components) {
    if (!Array.isArray(tags) || !tags.length) return false;
    var seen = {};
    for (var i = 0; i < tags.length; i++) {
      if (!isNonEmptyString(tags[i]) || seen[tags[i]]) return false;
      seen[tags[i]] = true;
    }
    var expected = expectedTags(components);
    var actualKeys = Object.keys(seen);
    var expectedKeys = Object.keys(expected);
    if (actualKeys.length !== expectedKeys.length) return false;
    for (var j = 0; j < expectedKeys.length; j++) {
      if (!seen[expectedKeys[j]]) return false;
    }
    return true;
  }

  function validateRegistryMatches(matches) {
    if (!isObj(matches)) return false;
    var keys = ['authors', 'organizations', 'labs', 'projects'];
    for (var i = 0; i < keys.length; i++) {
      if (!isStringArray(matches[keys[i]])) return false;
    }
    return true;
  }

  function validAuthorObject(item) {
    return isObj(item) &&
      isNonEmptyString(item.author_id) &&
      isNonEmptyString(item.registry_name) &&
      isNonEmptyString(item.tier) &&
      typeof item.qualifying === 'boolean' &&
      isStringArray(item.project_ids) &&
      isNonNegInt(item.position);
  }

  function validOrganizationObject(item) {
    return isObj(item) &&
      isNonEmptyString(item.openalex_id) &&
      isNonEmptyString(item.name) &&
      isNonEmptyString(item.organization_type) &&
      isNonEmptyString(item.basis) &&
      isNonNegInt(item.position);
  }

  function validLabObject(item) {
    return isObj(item) &&
      isNonEmptyString(item.lab_id) &&
      isNonEmptyString(item.name) &&
      isNonEmptyString(item.organization_id) &&
      isNonEmptyString(item.basis) &&
      isNonNegInt(item.position);
  }

  function validProjectObject(item) {
    return isObj(item) &&
      isNonEmptyString(item.project_id) &&
      isNonEmptyString(item.name) &&
      isNonEmptyString(item.basis) &&
      typeof item.verified === 'boolean' &&
      (item.author_id === null || typeof item.author_id === 'string');
  }

  function endorsementBacked(token, resolution) {
    var authors = resolution.matched_authors;
    var orgs = resolution.matched_organizations;
    var labs = resolution.matched_labs;
    var projects = resolution.matched_projects;
    if (token === 'verified_tier_a_author') {
      return authors.some(function (item) {
        return item.tier === 'A' && item.qualifying === true;
      });
    }
    if (token === 'verified_organization') {
      return orgs.some(function (item) {
        return item.organization_type !== 'university';
      });
    }
    if (token === 'verified_university') {
      return orgs.some(function (item) {
        return item.organization_type === 'university';
      });
    }
    if (token === 'verified_lab') {
      return labs.length > 0;
    }
    if (token === 'verified_project_core_contributor') {
      return projects.some(function (project) {
        if (project.verified !== true || project.basis !== 'core_contributor' ||
            !isNonEmptyString(project.author_id)) {
          return false;
        }
        return authors.some(function (author) {
          return author.author_id === project.author_id &&
            author.qualifying === true &&
            author.project_ids.indexOf(project.project_id) >= 0;
        });
      });
    }
    return false;
  }

  function validatePublisherIdentity(record) {
    var res = record.identity_resolution;
    if (!isObj(res)) return false;
    for (var i = 0; i < IDENTITY_RESOLUTION_REQUIRED_FIELDS.length; i++) {
      if (!hasOwn(res, IDENTITY_RESOLUTION_REQUIRED_FIELDS[i])) return false;
    }
    if (res.identity_status !== 'identity_verified') return false;
    if (res.identity_provenance !== 'verified_exact') return false;
    if (!Array.isArray(res.conflicts) || res.conflicts.length !== 0) return false;
    if (!isNonEmptyString(res.method) || !isNonEmptyString(res.work_id) ||
        !isNonEmptyString(res.provider) || !isNonEmptyString(res.title_match) ||
        !isNonEmptyString(res.confidence)) {
      return false;
    }
    if (!Array.isArray(res.ambiguous_authors) || !res.ambiguous_authors.every(isNonEmptyString)) {
      return false;
    }
    var arrayFields = [
      ['matched_authors', validAuthorObject],
      ['matched_organizations', validOrganizationObject],
      ['matched_labs', validLabObject],
      ['matched_projects', validProjectObject]
    ];
    for (var j = 0; j < arrayFields.length; j++) {
      var field = arrayFields[j][0];
      var validator = arrayFields[j][1];
      if (!Array.isArray(res[field]) || !res[field].every(validator)) return false;
    }
    if (!Array.isArray(res.endorsements) || !res.endorsements.length) return false;
    var seen = {};
    for (var k = 0; k < res.endorsements.length; k++) {
      var token = res.endorsements[k];
      if (typeof token !== 'string' || !QUALIFYING_ENDORSEMENT_SET[token] || seen[token]) {
        return false;
      }
      seen[token] = true;
      if (!endorsementBacked(token, res)) return false;
    }
    if (!isNonEmptyString(res.resolution_fingerprint) ||
        !isNonEmptyString(res.metadata_observation_fingerprint)) {
      return false;
    }
    if (!isNonEmptyString(res.registry_snapshot_id) ||
        res.registry_snapshot_id !== record.registry_snapshot_id) {
      return false;
    }
    var cutoffOk = res.evidence_cutoff_ms === null || isNonNegInt(res.evidence_cutoff_ms);
    if (!cutoffOk || res.evidence_cutoff_ms !== record.evidence_cutoff_ms) return false;
    if (!validateRegistryMatches(record.registry_matches)) return false;
    var verifiedProjectNames = {};
    res.matched_projects.forEach(function (item) {
      if (item.verified === true) verifiedProjectNames[item.name] = true;
    });
    if (record.registry_matches.projects.some(function (name) {
      return !verifiedProjectNames[name];
    })) {
      return false;
    }
    var names = {
      authors: {},
      organizations: {},
      labs: {}
    };
    res.matched_authors.forEach(function (item) { names.authors[item.registry_name] = true; });
    res.matched_organizations.forEach(function (item) { names.organizations[item.name] = true; });
    res.matched_labs.forEach(function (item) { names.labs[item.name] = true; });
    if (record.registry_matches.authors.some(function (n) { return !names.authors[n]; }) ||
        record.registry_matches.organizations.some(function (n) { return !names.organizations[n]; }) ||
        record.registry_matches.labs.some(function (n) { return !names.labs[n]; })) {
      return false;
    }
    return true;
  }

  function validateTaskIdentity(record) {
    var identity = record.identity;
    if (!isObj(identity)) return false;
    var status = identity.status !== undefined ? identity.status : identity.identity_status;
    if (status !== 'identity_verified') return false;
    if (hasOwn(identity, 'identity_status') &&
        identity.identity_status !== 'identity_verified') return false;
    if (hasOwn(identity, 'identity_provenance') &&
        identity.identity_provenance !== 'verified_exact') return false;
    if (hasOwn(identity, 'conflicts') &&
        (!Array.isArray(identity.conflicts) || identity.conflicts.length !== 0)) {
      return false;
    }
    if (!isNonEmptyString(identity.resolution_fingerprint) ||
        !isNonEmptyString(identity.metadata_observation_fingerprint)) {
      return false;
    }
    if (!Array.isArray(identity.matched_entity_ids) ||
        !identity.matched_entity_ids.length ||
        !identity.matched_entity_ids.every(isNonEmptyString)) {
      return false;
    }
    if (hasOwn(identity, 'endorsements') &&
        (!Array.isArray(identity.endorsements) || !identity.endorsements.length ||
         identity.endorsements.some(function (token) {
           return typeof token !== 'string' || !QUALIFYING_ENDORSEMENT_SET[token];
         }))) {
      return false;
    }
    if (hasOwn(identity, 'registry_snapshot_id') &&
        identity.registry_snapshot_id !== record.registry_snapshot_id) {
      return false;
    }
    if (hasOwn(identity, 'evidence_cutoff_ms') &&
        identity.evidence_cutoff_ms !== record.evidence_cutoff_ms) {
      return false;
    }
    return true;
  }

  function validateCuratedRecord(record) {
    if (!isObj(record)) return false;
    if (record.curated !== true) return false;
    if (hasOwn(record, 'identity_provenance') &&
        record.identity_provenance !== 'verified_exact') {
      return false;
    }
    for (var i = 0; i < COMMON_CURATED_REQUIRED_FIELDS.length; i++) {
      if (!hasOwn(record, COMMON_CURATED_REQUIRED_FIELDS[i])) return false;
    }
    if (!isPosInt(record.quality_rank)) return false;
    if (!isNum(record.quality_score) || record.quality_score < 0 || record.quality_score > 100) {
      return false;
    }
    if (!isNum(record.quality_coverage) || record.quality_coverage < 0 || record.quality_coverage > 1) {
      return false;
    }
    if (record.quality_rule_version !== QUALITY_RULE_VERSION) return false;
    var knownWeight = validateComponents(record.quality_components);
    if (knownWeight === false) return false;
    if (Math.abs(record.quality_coverage - knownWeight / 100) > 1e-9) return false;
    var contributionSum = 0;
    for (var ci = 0; ci < COMPONENT_ORDER.length; ci++) {
      contributionSum += record.quality_components[COMPONENT_ORDER[ci]].contribution;
    }
    var computedScore = Math.floor(contributionSum * 100 + 0.5 + 1e-9) / 100;
    if (Math.abs(record.quality_score - computedScore) > 1e-6) return false;
    if (!validateQualityTags(record.quality_tags, record.quality_components)) return false;
    if (!isNonEmptyString(record.registry_snapshot_id)) return false;
    if (!isNonEmptyString(record.input_fingerprint)) return false;
    if (record.evidence_cutoff_ms !== null && !isNonNegInt(record.evidence_cutoff_ms)) {
      return false;
    }
    var id = isNonEmptyString(record.id) ? record.id :
      (isNonEmptyString(record.arxiv_id) ? record.arxiv_id : '');
    if (!isNonEmptyString(id)) return false;
    if (hasOwn(record, 'id') && hasOwn(record, 'arxiv_id') &&
        record.id !== record.arxiv_id) {
      return false;
    }
    if (typeof record.title !== 'string' || typeof record.summary !== 'string') return false;
    var hasPublisher = hasOwn(record, 'identity_resolution');
    var hasTask = hasOwn(record, 'identity');
    if (!hasPublisher && !hasTask) return false;
    if (hasPublisher && !validatePublisherIdentity(record)) return false;
    if (hasTask && !validateTaskIdentity(record)) return false;
    if (hasOwn(record, 'registry_matches') && !validateRegistryMatches(record.registry_matches)) {
      return false;
    }
    return true;
  }

  function mapPaper(record, date, resolved, kind, index) {
    var ai = isObj(record.AI) ? record.AI : {};
    var id = typeof record.id === 'string' && record.id ? record.id : record.arxiv_id;
    var cats = Array.isArray(record.categories) ? record.categories.slice()
      : (record.categories ? [record.categories] : []);
    var authors = Array.isArray(record.authors) ? record.authors.join(', ')
      : (typeof record.authors === 'string' ? record.authors : '');
    var summary = ai.tldr ? ai.tldr : (typeof record.summary === 'string' ? record.summary : '');
    var relevance = null;
    if (isNum(record.relevance_score)) relevance = record.relevance_score;
    else if (isNum(record.relevance)) relevance = record.relevance;
    var paper = {
      id: id,
      title: typeof record.title === 'string' ? record.title : '',
      url: record.abs || record.pdf || ('https://arxiv.org/abs/' + id),
      authors: authors,
      category: cats,
      primary: cats[0] || '',
      summary: summary,
      details: typeof record.summary === 'string' ? record.summary : '',
      motivation: ai.motivation || '',
      method: ai.method || '',
      result: ai.result || '',
      conclusion: ai.conclusion || '',
      relevance_score: relevance,
      relevance_reason: typeof record.relevance_reason === 'string' ? record.relevance_reason : '',
      topic: typeof record.topic === 'string' ? record.topic : '',
      content_tags: Array.isArray(record.content_tags) ? record.content_tags.slice() : [],
      trend_tags: Array.isArray(record.trend_tags) ? record.trend_tags.slice() : [],
      deep: record.deep === true,
      date: date || (typeof record.date === 'string' ? record.date : ''),
      recordKind: kind,
      curated: kind === 'curated',
      serverIndex: index
    };
    if (kind === 'curated') {
      paper.qualityRank = record.quality_rank;
      paper.qualityScore = record.quality_score;
      paper.qualityCoverage = record.quality_coverage;
      paper.qualityRuleVersion = record.quality_rule_version;
      paper.qualityComponents = record.quality_components;
      paper.qualityTags = cloneArray(record.quality_tags);
      paper.registryMatches = isObj(record.registry_matches) ? record.registry_matches : null;
      paper.identityResolution = isObj(record.identity_resolution) ? record.identity_resolution : null;
      paper.identity = isObj(record.identity) ? record.identity : null;
      paper.registrySnapshotId = record.registry_snapshot_id;
      paper.evidenceCutoffMs = record.evidence_cutoff_ms;
      paper.inputFingerprint = record.input_fingerprint;
      paper.quality_rank = paper.qualityRank;
      paper.quality_score = paper.qualityScore;
      paper.quality_coverage = paper.qualityCoverage;
      paper.quality_rule_version = paper.qualityRuleVersion;
      paper.quality_components = paper.qualityComponents;
      paper.quality_tags = paper.qualityTags;
      paper.registry_matches = paper.registryMatches;
      paper.identity_resolution = paper.identityResolution;
      paper.registry_snapshot_id = paper.registrySnapshotId;
      paper.evidence_cutoff_ms = paper.evidenceCutoffMs;
      paper.input_fingerprint = paper.inputFingerprint;
    } else {
      paper.base_relevance_score = isNum(record.base_relevance_score)
        ? record.base_relevance_score : undefined;
      paper.trusted_author_matches = Array.isArray(record.trusted_author_matches)
        ? record.trusted_author_matches.slice() : [];
      paper.trusted_institution_matches = Array.isArray(record.trusted_institution_matches)
        ? record.trusted_institution_matches.slice() : [];
      paper.trusted_relevance_boost = isNum(record.trusted_relevance_boost)
        ? record.trusted_relevance_boost : undefined;
    }
    if (global.Evidence && Evidence.prepare) {
      try {
        var meta = Object.assign({ dateStr: paper.date }, resolved || {});
        paper.evidenceData = Evidence.prepare(paper, record, meta);
      } catch (e) {
        paper.evidenceData = null;
      }
    }
    return paper;
  }

  function mapLegacy(record, date, resolved, index) {
    var ai = isObj(record.AI) ? record.AI : {};
    var cats = Array.isArray(record.categories) ? record.categories
      : (record.categories ? [record.categories] : []);
    var id = typeof record.id === 'string' ? record.id : record.arxiv_id;
    if (!cats.length && !(typeof id === 'string' && (record.title || record.summary || ai))) {
      return null;
    }
    return mapPaper(record, date, resolved, 'legacy', index);
  }

  var CURATED_LINE_RE = /"(?:curated|quality_rank|quality_score|quality_coverage|quality_rule_version|quality_components|quality_tags|registry_matches|identity_resolution|registry_snapshot_id|evidence_cutoff_ms|input_fingerprint|identity)"\s*:/;

  function parseJsonl(text, date, resolved) {
    var entries = [];
    var malformed = 0;
    var sawCurated = false;
    var lines = String(text == null ? '' : text).split(/\r?\n/);
    for (var i = 0; i < lines.length; i++) {
      var line = lines[i];
      if (!line.trim()) continue;
      var obj;
      try {
        obj = JSON.parse(line);
      } catch (e) {
        malformed += 1;
        if (CURATED_LINE_RE.test(line)) sawCurated = true;
        continue;
      }
      if (!isObj(obj)) {
        malformed += 1;
        if (CURATED_LINE_RE.test(line)) sawCurated = true;
        continue;
      }
      entries.push({ record: obj, index: i });
      if (hasIndicator(obj)) sawCurated = true;
    }
    var kind = sawCurated ? 'curated' : (entries.length ? 'legacy' : 'empty');
    var papers = [];
    var rejected = kind === 'curated' ? malformed : 0;
    for (var j = 0; j < entries.length; j++) {
      var item = entries[j];
      if (kind === 'curated') {
        if (!validateCuratedRecord(item.record)) {
          rejected += 1;
          continue;
        }
        papers.push(mapPaper(item.record, date, resolved, 'curated', item.index));
      } else {
        var legacy = mapLegacy(item.record, date, resolved, item.index);
        if (legacy) papers.push(legacy);
      }
    }
    papers.recordKind = kind;
    papers.hasCurated = kind === 'curated';
    papers.hasCuratedFile = kind === 'curated';
    papers.rejected = rejected;
    papers.dropped = rejected;
    papers.malformed = malformed;
    papers.curatedCount = kind === 'curated' ? papers.length : 0;
    papers.legacyCount = kind === 'legacy' ? papers.length : 0;
    return papers;
  }

  function recordKindOf(paper) {
    if (!paper) return 'legacy';
    if (paper.recordKind === 'curated') return 'curated';
    if (paper.curated === true) return 'curated';
    return 'legacy';
  }

  function identityResolutionOf(paper) {
    if (!paper) return null;
    return isObj(paper.identityResolution) ? paper.identityResolution
      : (isObj(paper.identity_resolution) ? paper.identity_resolution : null);
  }

  function qualityTagsOf(paper) {
    if (!paper) return [];
    if (Array.isArray(paper.qualityTags)) return paper.qualityTags;
    if (Array.isArray(paper.quality_tags)) return paper.quality_tags;
    return [];
  }

  function identityVerified(paper, resolution) {
    if (resolution) {
      if (resolution.identity_status !== 'identity_verified') return false;
      if (resolution.identity_provenance !== 'verified_exact') return false;
      if (!Array.isArray(resolution.conflicts) || resolution.conflicts.length !== 0) {
        return false;
      }
      if (!Array.isArray(resolution.endorsements) || !resolution.endorsements.length) {
        return false;
      }
      if (resolution.endorsements.some(function (token) {
        return typeof token !== 'string' || !QUALIFYING_ENDORSEMENT_SET[token];
      })) {
        return false;
      }
      return true;
    }
    var identity = isObj(paper.identity) ? paper.identity
      : (isObj(paper.identity_resolution) ? paper.identity_resolution : null);
    if (identity) {
      if (identity.status !== undefined && identity.status !== 'identity_verified') return false;
      if (identity.identity_status !== undefined &&
          identity.identity_status !== 'identity_verified') return false;
      if (identity.identity_provenance !== undefined &&
          identity.identity_provenance !== 'verified_exact') return false;
      if (Array.isArray(identity.conflicts) && identity.conflicts.length !== 0) return false;
    }
    return true;
  }

  function verifiedBasis(paper) {
    var basis = { organization: false, lab: false, author: false, project: false };
    if (!paper || recordKindOf(paper) !== 'curated') return basis;
    var resolution = identityResolutionOf(paper);
    if (resolution) {
      if (!identityVerified(paper, resolution)) return basis;
      var authors = Array.isArray(resolution.matched_authors) ? resolution.matched_authors : [];
      var orgs = Array.isArray(resolution.matched_organizations) ? resolution.matched_organizations : [];
      var labs = Array.isArray(resolution.matched_labs) ? resolution.matched_labs : [];
      var projects = Array.isArray(resolution.matched_projects) ? resolution.matched_projects : [];
      basis.author = authors.some(function (item) {
        return isObj(item) && isNonEmptyString(item.author_id);
      });
      basis.organization = orgs.some(function (item) {
        return isObj(item) && isNonEmptyString(item.openalex_id);
      });
      basis.lab = labs.some(function (item) {
        return isObj(item) && isNonEmptyString(item.lab_id);
      });
      basis.project = projects.some(function (item) {
        return isObj(item) && item.verified === true && isNonEmptyString(item.project_id);
      });
      return basis;
    }
    if (!identityVerified(paper, null)) return basis;
    var tags = qualityTagsOf(paper);
    basis.author = tags.indexOf('verified_author') >= 0;
    basis.organization = tags.indexOf('verified_organization') >= 0;
    basis.lab = tags.indexOf('verified_lab') >= 0;
    basis.project = tags.indexOf('verified_repo') >= 0 &&
      tags.indexOf('declared_repo') < 0;
    return basis;
  }

  function verifiedNames(paper) {
    var out = [];
    if (!paper || recordKindOf(paper) !== 'curated') return out;
    var resolution = identityResolutionOf(paper);
    if (resolution && identityVerified(paper, resolution)) {
      if (Array.isArray(resolution.matched_authors)) {
        resolution.matched_authors.forEach(function (item) {
          if (item && isNonEmptyString(item.registry_name)) out.push(item.registry_name);
        });
      }
      if (Array.isArray(resolution.matched_organizations)) {
        resolution.matched_organizations.forEach(function (item) {
          if (item && isNonEmptyString(item.name)) out.push(item.name);
        });
      }
      if (Array.isArray(resolution.matched_labs)) {
        resolution.matched_labs.forEach(function (item) {
          if (item && isNonEmptyString(item.name)) out.push(item.name);
        });
      }
      if (Array.isArray(resolution.matched_projects)) {
        resolution.matched_projects.forEach(function (item) {
          if (item && item.verified === true && isNonEmptyString(item.name)) out.push(item.name);
        });
      }
    } else {
      var identity = isObj(paper.identity) ? paper.identity : null;
      if (identity && Array.isArray(identity.matched_entity_ids)) {
        identity.matched_entity_ids.forEach(function (item) {
          if (isNonEmptyString(item)) out.push(item);
        });
      }
    }
    return out;
  }

  function isCuratedMark(mark) {
    if (!isObj(mark) || mark.curated !== true) return false;
    if (mark.recordKind !== undefined && mark.recordKind !== 'curated') return false;
    if (!isPosInt(mark.quality_rank)) return false;
    if (!isNum(mark.quality_score) || mark.quality_score < 0 || mark.quality_score > 100) {
      return false;
    }
    if (!isNum(mark.quality_coverage) || mark.quality_coverage < 0 || mark.quality_coverage > 1) {
      return false;
    }
    return true;
  }

  function idxOf(paper) {
    return isNum(paper.serverIndex) ? paper.serverIndex : Number.MAX_SAFE_INTEGER;
  }
  function rankOf(paper) {
    var value = paper.qualityRank;
    if (value === undefined) value = paper.quality_rank;
    return isPosInt(value) ? value : Number.MAX_SAFE_INTEGER;
  }
  function scoreOf(paper) {
    var value = paper.qualityScore;
    if (value === undefined) value = paper.quality_score;
    return isNum(value) ? value : -Infinity;
  }
  function coverageOf(paper) {
    var value = paper.qualityCoverage;
    if (value === undefined) value = paper.quality_coverage;
    return isNum(value) ? value : -Infinity;
  }
  function relevanceOf(paper) {
    if (isNum(paper.relevance_score)) return paper.relevance_score;
    if (isNum(paper.relevance)) return paper.relevance;
    return null;
  }
  function idOf(paper) {
    return String(paper.id || paper.arxiv_id || '');
  }
  function nameCmp(a, b) {
    return a < b ? -1 : (a > b ? 1 : 0);
  }
  function idxCmp(a, b) {
    var ia = idxOf(a), ib = idxOf(b);
    return ia < ib ? -1 : (ia > ib ? 1 : 0);
  }
  function relevanceCmp(a, b) {
    var ra = relevanceOf(a), rb = relevanceOf(b);
    if (ra === null && rb !== null) return 1;
    if (ra !== null && rb === null) return -1;
    if (ra !== null && rb !== null && ra !== rb) return rb - ra;
    return 0;
  }

  function compareLegacy(a, b) {
    var rel = relevanceCmp(a, b);
    if (rel !== 0) return rel;
    return idxCmp(a, b);
  }

  function compareCuratedAggregate(a, b) {
    var sa = scoreOf(a), sb = scoreOf(b);
    if (sa !== sb) return sb > sa ? 1 : -1;
    var ca = coverageOf(a), cb = coverageOf(b);
    if (ca !== cb) return cb > ca ? 1 : -1;
    var rel = relevanceCmp(a, b);
    if (rel !== 0) return rel;
    var id = nameCmp(idOf(a), idOf(b));
    if (id !== 0) return id;
    return idxCmp(a, b);
  }

  function compareDefaultOrder(a, b, multiDate) {
    var aggregate;
    if (multiDate === undefined) {
      aggregate = !!(a && b && a.date && b.date && String(a.date) !== String(b.date));
    } else if (multiDate && typeof multiDate === 'object') {
      aggregate = !!(multiDate.multiDate || multiDate.multi || multiDate.aggregate);
    } else {
      aggregate = !!multiDate;
    }
    var ca = recordKindOf(a) === 'curated';
    var cb = recordKindOf(b) === 'curated';
    if (ca !== cb) return ca ? -1 : 1;
    if (!ca) return compareLegacy(a, b);
    if (aggregate) return compareCuratedAggregate(a, b);
    var ra = rankOf(a), rb = rankOf(b);
    if (ra !== rb) return ra < rb ? -1 : 1;
    return idxCmp(a, b);
  }

  function compareDateOrder(a, b) {
    var da = a && a.date ? String(a.date) : '';
    var db = b && b.date ? String(b.date) : '';
    if (da !== db) return da < db ? 1 : -1;
    return compareDefaultOrder(a, b, false);
  }

  function compareRelevanceOrder(a, b) {
    var ca = recordKindOf(a) === 'curated';
    var cb = recordKindOf(b) === 'curated';
    if (ca !== cb) return ca ? -1 : 1;
    var rel = relevanceCmp(a, b);
    if (rel !== 0) return rel;
    if (ca) return compareDefaultOrder(a, b, false);
    return idxCmp(a, b);
  }

  global.Curated = {
    QUALITY_RULE_VERSION: QUALITY_RULE_VERSION,
    COMPONENT_ORDER: COMPONENT_ORDER,
    QUALITY_COMPONENT_ORDER: COMPONENT_ORDER,
    COMPONENT_WEIGHTS: COMPONENT_WEIGHTS,
    QUALITY_WEIGHTS: COMPONENT_WEIGHTS,
    QUALIFYING_ENDORSEMENTS: QUALIFYING_ENDORSEMENTS,
    QUALIFYING_ENDORSEMENT_SET: QUALIFYING_ENDORSEMENT_SET,
    LEGACY_TRUST_FIELDS: LEGACY_TRUST_FIELDS,
    CURATED_REQUIRED_FIELDS: CURATED_REQUIRED_FIELDS,
    COMMON_CURATED_REQUIRED_FIELDS: COMMON_CURATED_REQUIRED_FIELDS,
    IDENTITY_RESOLUTION_REQUIRED_FIELDS: IDENTITY_RESOLUTION_REQUIRED_FIELDS,
    CURATED_INDICATOR_KEYS: CURATED_INDICATOR_KEYS,
    validateCuratedRecord: validateCuratedRecord,
    parseJsonl: parseJsonl,
    verifiedBasis: verifiedBasis,
    verifiedNames: verifiedNames,
    isCuratedMark: isCuratedMark,
    compareDefaultOrder: compareDefaultOrder,
    compareDateOrder: compareDateOrder,
    compareRelevanceOrder: compareRelevanceOrder
  };
})(window);
