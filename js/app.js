/**
 * 论文视图 —— SPA 的默认视图
 *
 * 与旧版的区别:
 *  - 不再自己管日期。可用日期、当前范围、jsonl 原文缓存都归 Store,
 *    换视图再换回来不会重新下载。
 *  - 不再自举(没有 DOMContentLoaded),由 Router 在首次进入时调用 init()。
 *  - 筛选行移到顶栏下方的 subbar,搜索框常驻(旧版藏在放大镜后面,
 *    多一次点击才能搜,而搜索是这个页面最高频的动作)。
 */
(function (global) {
  'use strict';

  var t = I18n.t;   // 不用全局 t:compromise.js 会覆盖它

  var state = {
    papersByCategory: {},   // 类别 -> 论文数组
    allPapers: [],
    category: 'all',
    sort: 'quality',        // 'quality' | 'relevance' | 'date'
    search: '',
    userKeywords: [],
    activeKeywords: [],
    userAuthors: [],
    activeAuthors: [],
    visible: [],            // 当前排序后的完整列表,详情页左右翻页依赖它
    shown: 0,               // 已经渲染进 DOM 的条数
    index: 0,
    current: null,      // 详情弹层当前展示的论文,一键审稿用它取 id/date
    renderedRange: null,
    renderedRevision: null,
    renderedWant: null,
    hasCuratedFile: false,
    rejectedUnverifiedCount: 0,
    hasMultipleDates: false,
    promoteFocus: false,
    verifiedFilters: { university: false, company: false, lab: false, author: false, project: false },
    evidenceFilters: { repository: false, publication: false, trusted: false, any: false },
    evidenceTimer: null
  };

  var PAGE = 60;
  var rangeSeq = 0;            // 一屏批次。日期范围拉到 14 天就是 5000+ 篇,
                            // 一次性建 DOM 会让搜索每敲一个键都卡住

  var el = {};

  /* ================================================================ 工具 */

  function esc(s) {
    return String(s == null ? '' : s)
      .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  }

  function escRe(s) { return String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); }

  /** 先转义再插高亮标签,顺序反了就是 XSS。 */
  function highlight(text, terms, cls) {
    var out = esc(text);
    if (!terms || !terms.length) return out;
    terms.filter(Boolean).forEach(function (term) {
      var re = new RegExp('(' + escRe(esc(term)) + ')', 'gi');
      out = out.replace(re, '<mark class="' + (cls || 'highlight-match') + '">$1</mark>');
    });
    return out;
  }

  function fmtDate(d) { return esc(d || ''); }

  function haystack(p) {
    var names = global.Curated && Curated.verifiedNames ? Curated.verifiedNames(p) : [];
    return [p.title, p.authors, (p.category || []).join(' '), p.summary, p.details,
            p.motivation, p.method, p.result, p.conclusion, names.join(' ')].join(' ').toLowerCase();
  }

  function score(p) {
    return typeof p.relevance_score === 'number' ? p.relevance_score : -1;
  }

  function recordKindOf(p) {
    if (!p) return 'legacy';
    if (p.recordKind === 'curated' || p.curated === true) return 'curated';
    return 'legacy';
  }

  function isCuratedPaper(p) {
    return recordKindOf(p) === 'curated';
  }

  function verifiedBasisOf(p) {
    if (!global.Curated || !Curated.verifiedBasis) {
      return { university: false, company: false, lab: false, author: false, project: false };
    }
    return Curated.verifiedBasis(p);
  }

  function verifiedBasisAny(p) {
    var basis = verifiedBasisOf(p);
    return !!(basis.university || basis.company || basis.lab || basis.author || basis.project);
  }

  function basisLabel(key) {
    return t('curated.filter.' + key);
  }

  function qualityBadgeHtml(p) {
    if (!isCuratedPaper(p)) return '';
    var rank = p.qualityRank;
    var scoreValue = p.qualityScore;
    var coverage = p.qualityCoverage;
    if (typeof rank !== 'number' || typeof scoreValue !== 'number') return '';
    var scoreText = scoreValue.toFixed(1).replace(/\.0$/, '');
    var covText = typeof coverage === 'number'
      ? Math.round(coverage * 100) + '%' : '—';
    return '<span class="quality-badge" data-quality-rank="' + esc(rank) +
      '" data-quality-score="' + esc(scoreValue) + '" data-quality-coverage="' + esc(coverage) +
      '" title="' + esc(t('curated.qualityBadgeTitle', { rank: rank, score: scoreText, coverage: covText })) + '">' +
      esc(t('curated.qualityBadge', { rank: rank, score: scoreText, coverage: covText })) + '</span>';
  }

  function verifiedBadgesHtml(p) {
    if (!isCuratedPaper(p)) return '';
    var basis = verifiedBasisOf(p);
    return ['university', 'company', 'lab', 'author', 'project'].filter(function (key) {
      return basis[key] === true;
    }).map(function (key) {
      return '<span class="verified-badge" data-verified-basis="' + key + '">' +
        esc(basisLabel(key)) + '</span>';
    }).join('');
  }

  function legacyTagHtml(p) {
    if (isCuratedPaper(p)) return '';
    return '<span class="legacy-tag" data-legacy-tag="true">' + esc(t('legacy.tag')) + '</span>';
  }

  /* ============================================================ 来源证据 */

  function reasonLabel(reason) {
    if (!reason) return t('evidence.reason.unavailable');
    var key = 'evidence.reason.' + reason;
    var text = t(key);
    return text === key ? t('evidence.reason.unavailable') : text;
  }

  function formatMs(ms) {
    if (typeof ms !== 'number' || !isFinite(ms)) return '—';
    try {
      return new Date(ms).toISOString().replace('T', ' ').replace(/\.\d{3}Z$/, ' UTC');
    } catch (e) { return '—'; }
  }

  function safeHref(url) {
    return global.Evidence && Evidence.safeHttpUrl ? Evidence.safeHttpUrl(url) : null;
  }

  function evidenceTimeHtml(observedAt, freshnessDeadline) {
    var parts = [];
    if (typeof observedAt === 'number') parts.push(t('evidence.observedAt', { time: formatMs(observedAt) }));
    if (typeof freshnessDeadline === 'number') parts.push(t('evidence.freshUntil', { time: formatMs(freshnessDeadline) }));
    return parts.length ? '<p class="evidence-time">' + esc(parts.join(' · ')) + '</p>' : '';
  }

  function evidenceBadgesHtml(p, now) {
    if (!global.Evidence) return '';
    var ev = Evidence.evaluate(p, now);
    var out = '';
    if (ev.repository.eligible) {
      var archived = ev.repository.eligibleEntries.some(function (e) { return e.archived; });
      out += '<span class="evidence-badge evidence-badge-repository" data-evidence-badge="repository" ' +
        'title="' + esc(t('evidence.attribution.github') + ' · ' + t('evidence.scope.declaration')) + '">' +
        esc(t(archived ? 'evidence.badge.repositoryArchived' : 'evidence.badge.repository')) + '</span>';
    }
    if (ev.publication.eligible) {
      out += '<span class="evidence-badge evidence-badge-publication" data-evidence-badge="publication" ' +
        'title="' + esc(t('evidence.attribution.arxiv_recorded') + ' · ' + t('evidence.scope.version')) + '">' +
        esc(t('evidence.badge.publication')) + '</span>';
    }
    return out;
  }

  function publicationHistoryHtml(history) {
    if (!history || !history.length) return '';
    var items = history.slice(0, 32).map(function (h) {
      var parts = [];
      if (h.comments) parts.push(t('evidence.release.comments') + ': ' + h.comments);
      if (h.journalRef) parts.push(t('evidence.release.journalRef') + ': ' + h.journalRef);
      if (h.doi) parts.push(t('evidence.release.doi') + ': ' + h.doi);
      var text = parts.join(' · ') || t('evidence.currentState');
      var extra = typeof h.freshnessDeadline === 'number' ? ' · ' + t('evidence.freshUntil', { time: formatMs(h.freshnessDeadline) }) : '';
      return '<li>' + esc(t('evidence.historyEntryPublication', { time: formatMs(h.observedAt), text: text }) + extra) + '</li>';
    }).join('');
    return '<div class="evidence-history"><h5>' + esc(t('evidence.history')) + '</h5><ul>' + items + '</ul></div>';
  }

  function repoFactsText(entry) {
    var parts = [];
    if (entry.archived) parts.push(t('evidence.archivedFact'));
    if (entry.stars !== null && entry.stars !== undefined) parts.push(t('evidence.facts.stars', { count: entry.stars }));
    if (entry.forks !== null && entry.forks !== undefined) parts.push(t('evidence.facts.forks', { count: entry.forks }));
    if (typeof entry.pushedAt === 'string' && entry.pushedAt) parts.push(t('evidence.facts.pushed', { time: entry.pushedAt }));
    else if (typeof entry.pushedAt === 'number') parts.push(t('evidence.facts.pushed', { time: formatMs(entry.pushedAt) }));
    return parts.join(' · ');
  }

  function repositoryHistoryHtml(repository) {
    if (!repository.history || !repository.history.length) return '';
    var items = repository.history.slice(0, 48).map(function (item) {
      var h = item.entry;
      var facts = repoFactsText(h) || t('evidence.factsRecorded');
      var extra = typeof h.freshnessDeadline === 'number' ? ' · ' + t('evidence.freshUntil', { time: formatMs(h.freshnessDeadline) }) : '';
      var prefix = item.repoKey ? ' [' + item.repoKey + ']' : '';
      return '<li>' + esc(t('evidence.historyEntryRepository', { time: formatMs(h.observedAt), facts: facts }) + extra + prefix) + '</li>';
    }).join('');
    return '<div class="evidence-history"><h5>' + esc(t('evidence.history')) + '</h5><ul>' + items + '</ul></div>';
  }

  function declarationHistoryHtml(repository) {
    if (!repository.declarationHistory || !repository.declarationHistory.length) return '';
    var seen = {};
    var items = repository.declarationHistory.slice(0, 48).map(function (d) {
      var key = [d.repoKey, d.startedAt, d.endedAt, d.declaredUrl].join('|');
      if (seen[key]) return '';
      seen[key] = true;
      var range = d.endedAt === null
        ? t('evidence.declarationActive', { time: formatMs(d.startedAt) })
        : t('evidence.declarationEnded', { time: '', start: formatMs(d.startedAt), end: formatMs(d.endedAt) });
      var url = d.declaredUrl ? ' · ' + d.declaredUrl : '';
      return '<li>' + esc(range + url) + '</li>';
    }).filter(Boolean).join('');
    return items ? '<div class="evidence-history"><h5>' + esc(t('evidence.declarationHistory')) + '</h5><ul>' + items + '</ul></div>' : '';
  }

  function evidenceDetailHtml(p, now) {
    if (!global.Evidence) return '';
    var ev = Evidence.evaluate(p, now);
    var d = p.evidenceData || {};
    var meta = '';
    var fm = d.fileMeta || {};
    if (fm.language || fm.provenance) {
      meta += '<p class="evidence-file-meta">' + esc(t('evidence.fileMeta', {
        language: fm.language ? t('lang.' + fm.language) : '—',
        provenance: fm.provenance ? t('evidence.provenance.' + fm.provenance) : '—'
      })) + '</p>';
    }
    if (d.evidenceReason) {
      meta += '<p class="evidence-unavailable" data-state="unavailable" data-reason="' + esc(d.evidenceReason) + '">' +
        esc(t('evidence.fileUnavailable', { reason: reasonLabel(d.evidenceReason) })) + '</p>';
    }

    var ver = '';
    if (d.versionReason || ev.versionReason) {
      var vr = d.versionReason || ev.versionReason;
      ver = '<div class="evidence-block" data-evidence="version"><h5>' + esc(t('evidence.scope.version')) + '</h5>' +
        '<p class="evidence-unavailable" data-state="unavailable" data-reason="' + esc(vr) + '">' +
        esc(t('evidence.unavailableState')) + ' · ' + esc(reasonLabel(vr)) + '</p></div>';
    } else {
      var pub = ev.publication;
      var pubHtml = '<div class="evidence-block" data-evidence="publication"><h5>' + esc(t('evidence.recordedPublication')) + '</h5>' +
        '<p class="evidence-attribution">' + esc(t('evidence.attribution.arxiv_recorded')) + ' · ' + esc(t('evidence.scope.version')) + '</p>';
      if (pub.eligible) {
        pubHtml += '<p class="evidence-current" data-state="current">' + esc(t('evidence.currentState')) + '</p>';
        if (pub.comments) pubHtml += '<p class="evidence-source-text"><strong>' + esc(t('evidence.release.comments')) + ':</strong> ' + esc(pub.comments) + '</p>';
        if (pub.journalRef) pubHtml += '<p class="evidence-source-text"><strong>' + esc(t('evidence.release.journalRef')) + ':</strong> ' + esc(pub.journalRef) + '</p>';
        if (pub.doi) pubHtml += '<p class="evidence-source-text"><strong>' + esc(t('evidence.release.doi')) + ':</strong> ' + esc(pub.doi) + '</p>';
      } else {
        var pubReason = reasonLabel(pub.reason || 'unavailable');
        var pubState = pub.current
          ? t('evidence.notCurrent', { reason: pubReason })
          : (t('evidence.unavailableState') + ' · ' + pubReason);
        pubHtml += '<p class="evidence-unavailable" data-state="' + (pub.current ? 'stale' : 'unavailable') + '" data-reason="' + esc(pub.reason || 'unavailable') + '">' +
          esc(pubState) + '</p>';
      }
      pubHtml += evidenceTimeHtml(pub.observedAt, pub.freshnessDeadline) + publicationHistoryHtml(pub.history) + '</div>';

      var repo = ev.repository;
      var repoHtml = '<div class="evidence-block" data-evidence="repositories"><h5>' + esc(t('evidence.repositories')) + '</h5>' +
        '<p class="evidence-attribution">' + esc(t('evidence.attribution.github')) + ' · ' + esc(t('evidence.scope.declaration')) + '</p>';
      if (repo.eligible) {
        repo.eligibleEntries.forEach(function (r) {
          var label = r.repoKey || r.declaredUrl || '—';
          if (r.approvedUrl) {
            repoHtml += '<p class="evidence-repo-link"><a href="' + esc(r.approvedUrl) + '" target="_blank" rel="noopener">' + esc(label) + '</a></p>';
          } else {
            repoHtml += '<p class="evidence-repo-text">' + esc(label) + '</p>';
          }
          if (r.archived) repoHtml += '<p class="evidence-archived">' + esc(t('evidence.archivedFact')) + '</p>';
          var facts = repoFactsText(r);
          if (facts) repoHtml += '<p class="evidence-facts">' + esc(facts) + '</p>';
          repoHtml += evidenceTimeHtml(r.observedAt, r.freshnessDeadline);
        });
      } else {
        var repoReason = reasonLabel(repo.reason || 'unavailable');
        var repoWasCurrent = repo.entries.some(function (r) { return r.current; });
        var repoState = repoWasCurrent
          ? t('evidence.notCurrent', { reason: repoReason })
          : (t('evidence.unavailableState') + ' · ' + repoReason);
        repoHtml += '<p class="evidence-unavailable" data-state="' + (repoWasCurrent ? 'stale' : 'unavailable') + '" data-reason="' + esc(repo.reason || 'unavailable') + '">' +
          esc(repoState) + '</p>';
        repo.entries.forEach(function (r) {
          var label = r.repoKey || r.declaredUrl;
          if (!label) return;
          repoHtml += '<p class="evidence-repo-text">' + esc(label) + (r.reason ? ' · ' + esc(reasonLabel(r.reason)) : '') + '</p>';
        });
      }
      repoHtml += repositoryHistoryHtml(repo) + declarationHistoryHtml(repo) + '</div>';
      ver = pubHtml + repoHtml;
    }
    return '<div id="evidenceDetail" class="evidence-section"><h4>' + esc(t('evidence.title')) + '</h4>' +
      meta + ver + '</div>';
  }

  function refreshOpenDetailEvidence() {
    if (!state.current) return;
    var host = document.getElementById('evidenceDetail');
    if (!host) return;
    var wrap = host.parentNode;
    if (wrap) wrap.innerHTML = evidenceDetailHtml(state.current, Date.now());
  }

  function clearEvidenceTimer() {
    if (state.evidenceTimer !== null) {
      clearTimeout(state.evidenceTimer);
      state.evidenceTimer = null;
    }
  }

  function scheduleEvidenceExpiry(now) {
    clearEvidenceTimer();
    if (!global.Evidence) return;
    var next = null;
    state.allPapers.forEach(function (p) {
      var ev = Evidence.evaluate(p, now);
      if (typeof ev.nextDeadline === 'number' && ev.nextDeadline > now &&
          (next === null || ev.nextDeadline < next)) {
        next = ev.nextDeadline;
      }
    });
    if (next === null) return;
    var delay = Math.max(1, Math.min(2147483647, next - now + 5));
    state.evidenceTimer = setTimeout(function () {
      state.evidenceTimer = null;
      render();
      refreshOpenDetailEvidence();
    }, delay);
  }

  function trustedMatches(p) {
    return {
      authors: Array.isArray(p.trusted_author_matches)
        ? p.trusted_author_matches.filter(function (x) { return typeof x === 'string' && x; })
        : [],
      institutions: Array.isArray(p.trusted_institution_matches)
        ? p.trusted_institution_matches.filter(function (x) { return typeof x === 'string' && x; })
        : []
    };
  }

  function trustedBacked(p) {
    var m = trustedMatches(p);
    return m.authors.length > 0 || m.institutions.length > 0;
  }

  function trustedBadgeHtml(p) {
    if (!trustedBacked(p)) return '';
    var m = trustedMatches(p);
    var names = m.authors.concat(m.institutions).join(', ');
    return '<span class="category-tag trusted-tag" data-trusted-tag="true" title="' +
      esc(names) + '">' + esc(t('trusted.badge')) + '</span>';
  }

  function trustedDetailHtml(p) {
    if (!trustedBacked(p)) return '';
    var m = trustedMatches(p);
    var parts = [];
    if (m.authors.length) {
      parts.push('<p data-trusted-authors="true"><strong>' + esc(t('trusted.authors')) +
        ':</strong> ' + esc(m.authors.join(', ')) + '</p>');
    }
    if (m.institutions.length) {
      parts.push('<p data-trusted-institutions="true"><strong>' + esc(t('trusted.institutions')) +
        ':</strong> ' + esc(m.institutions.join(', ')) + '</p>');
    }
    if (typeof p.base_relevance_score === 'number' && typeof p.relevance_score === 'number' &&
        p.relevance_score !== p.base_relevance_score) {
      parts.push('<p class="hint" data-trusted-boost="true">' +
        esc(t('trusted.boost', { base: p.base_relevance_score, final: p.relevance_score })) + '</p>');
    }
    return '<div class="paper-section trusted-section" style="margin-top:16px" data-trusted-section="true">' +
      '<h4>' + esc(t('trusted.detailTitle')) + '</h4>' + parts.join('') + '</div>';
  }

  function anyVerifiedFilterActive() {
    return Object.keys(state.verifiedFilters).some(function (k) { return state.verifiedFilters[k]; });
  }

  function anyEvidenceFilterActive() {
    return Object.keys(state.evidenceFilters).some(function (k) { return state.evidenceFilters[k]; }) ||
      anyVerifiedFilterActive();
  }

  function evidenceFilterMatches(p, now) {
    if (!anyEvidenceFilterActive()) return true;
    var ev = null;
    var needsEvidence = ['repository', 'publication', 'any'].some(function (key) {
      return state.evidenceFilters[key];
    });
    if (needsEvidence) {
      if (!global.Evidence) return false;
      ev = Evidence.evaluate(p, now);
    }
    var evidenceOk = Object.keys(state.evidenceFilters).every(function (key) {
      if (!state.evidenceFilters[key]) return true;
      if (key === 'repository') return ev.repository.eligible;
      if (key === 'publication') return ev.publication.eligible;
      if (key === 'trusted') {
        return isCuratedPaper(p) ? verifiedBasisAny(p) : trustedBacked(p);
      }
      if (key === 'any') return ev.publication.eligible || ev.repository.eligible;
      return true;
    });
    if (!evidenceOk) return false;
    var basis = null;
    return Object.keys(state.verifiedFilters).every(function (key) {
      if (!state.verifiedFilters[key]) return true;
      if (!isCuratedPaper(p)) return false;
      if (!basis) basis = verifiedBasisOf(p);
      return basis[key] === true;
    });
  }

  /* ============================================================ 数据解析 */

  function parseCuratedFile(text, date, resolved) {
    if (!global.Curated || !Curated.parseJsonl) return [];
    return Curated.parseJsonl(text, date, resolved);
  }

  function metricNumber(value) {
    if (typeof value !== 'number' || !isFinite(value)) return '—';
    return String(Math.round(value * 10000) / 10000);
  }

  function matchedListHtml(titleKey, items) {
    if (!items || !items.length) return '';
    return '<div class="curated-match-group"><strong>' + esc(t(titleKey)) + ':</strong> ' +
      items.map(function (item) { return esc(item); }).join(', ') + '</div>';
  }

  function curatedDetailHtml(p) {
    if (!isCuratedPaper(p)) return '';
    var res = p.identityResolution || p.identity_resolution || null;
    var identity = p.identity || null;
    var workId = res && res.work_id ? res.work_id : (p.workId || '—');
    var basis = verifiedBasisOf(p);
    var rank = p.qualityRank != null ? p.qualityRank : p.quality_rank;
    var scoreValue = p.qualityScore != null ? p.qualityScore : p.quality_score;
    var coverage = p.qualityCoverage != null ? p.qualityCoverage : p.quality_coverage;
    var rule = p.qualityRuleVersion || p.quality_rule_version || '';
    var tags = Array.isArray(p.qualityTags) ? p.qualityTags : (p.quality_tags || []);
    var components = p.qualityComponents || p.quality_components || {};

    var out = '<div class="paper-section curated-detail" data-curated-detail="true">' +
      '<h4>' + esc(t('curated.detailTitle')) + '</h4>' +
      '<p class="curated-quality-summary">' + esc(t('curated.qualitySummary', {
        rank: rank != null ? rank : '—',
        score: metricNumber(scoreValue),
        coverage: typeof coverage === 'number' ? Math.round(coverage * 100) + '%' : '—'
      })) + '</p>' +
      '<p class="hint">' + esc(t('curated.ruleVersion', { version: rule || '—' })) + '</p>';

    var badges = ['university', 'company', 'lab', 'author', 'project'].filter(function (key) {
      return basis[key] === true;
    }).map(function (key) {
      return '<span class="verified-badge" data-verified-basis="' + key + '">' +
        esc(basisLabel(key)) + '</span>';
    }).join('');
    if (badges) out += '<div class="paper-card-categories curated-verified-badges">' + badges + '</div>';

    if (tags.length) {
      out += '<div class="paper-card-categories curated-tags">' + tags.map(function (tag) {
        var key = 'curated.tag.' + tag;
        var label = t(key);
        return '<span class="category-tag" data-quality-tag="' + esc(tag) + '">' +
          esc(label === key ? tag : label) + '</span>';
      }).join('') + '</div>';
    }

    out += '<div class="curated-matches" data-curated-matches="true">' +
      '<p class="curated-work-id" data-work-id="' + esc(workId) + '"><strong>' +
      esc(t('curated.workId')) + ':</strong> ' + esc(workId) + '</p>';

    var matchGroups = '';
    if (res) {
      if (Array.isArray(res.matched_authors)) {
        matchGroups += matchedListHtml('curated.matched.authors', res.matched_authors.map(function (item) {
          return item && item.registry_name
            ? item.registry_name + (item.author_id ? ' (' + item.author_id + ')' : '')
            : '';
        }).filter(Boolean));
      }
      if (Array.isArray(res.matched_organizations)) {
        matchGroups += matchedListHtml('curated.matched.organizations', res.matched_organizations.map(function (item) {
          return item && item.name
            ? item.name + (item.openalex_id ? ' (' + item.openalex_id + ')' : '')
            : '';
        }).filter(Boolean));
      }
      if (Array.isArray(res.matched_labs)) {
        matchGroups += matchedListHtml('curated.matched.labs', res.matched_labs.map(function (item) {
          return item && item.name
            ? item.name + (item.lab_id ? ' (' + item.lab_id + ')' : '')
            : '';
        }).filter(Boolean));
      }
      if (Array.isArray(res.matched_projects)) {
        var matchedAuthors = Array.isArray(res.matched_authors) ? res.matched_authors : [];
        matchGroups += matchedListHtml('curated.matched.projects', res.matched_projects.filter(function (item) {
          if (global.Curated && Curated.isVerifiedProjectMatch) {
            return Curated.isVerifiedProjectMatch(item, matchedAuthors);
          }
          return item && item.verified === true;
        }).map(function (item) {
          return item.name + (item.project_id ? ' (' + item.project_id + ')' : '');
        }));
      }
    } else if (identity && Array.isArray(identity.matched_entity_ids)) {
      matchGroups += matchedListHtml('curated.entityIds', identity.matched_entity_ids);
    }
    if (matchGroups) {
      out += '<h5>' + esc(t('curated.verifiedMatches')) + '</h5>' + matchGroups;
    }
    var resFp = res && res.resolution_fingerprint
      ? res.resolution_fingerprint : (identity && identity.resolution_fingerprint || '');
    var metaFp = res && res.metadata_observation_fingerprint
      ? res.metadata_observation_fingerprint : (identity && identity.metadata_observation_fingerprint || '');
    if (resFp || metaFp) {
      out += '<div class="curated-fingerprints">' +
        (resFp ? '<p><strong>' + esc(t('curated.resolutionFingerprint')) + ':</strong> ' + esc(resFp) + '</p>' : '') +
        (metaFp ? '<p><strong>' + esc(t('curated.metadataFingerprint')) + ':</strong> ' + esc(metaFp) + '</p>' : '') +
        '</div>';
    }
    out += '</div>';

    out += '<h5>' + esc(t('curated.componentsTitle')) + '</h5>' +
      '<div class="quality-components-wrap"><table class="quality-components">' +
      '<thead><tr>' +
        '<th>' + esc(t('curated.componentColumn')) + '</th>' +
        '<th>' + esc(t('curated.weight')) + '</th>' +
        '<th>' + esc(t('curated.state')) + '</th>' +
        '<th>' + esc(t('curated.value')) + '</th>' +
        '<th>' + esc(t('curated.effective')) + '</th>' +
        '<th>' + esc(t('curated.contribution')) + '</th>' +
      '</tr></thead><tbody>';

    var order = (global.Curated && Curated.COMPONENT_ORDER) || [
      'relevance', 'engineering_innovation', 'experiment_credibility',
      'author_track_record', 'organization_lab', 'code_reproducibility', 'venue'
    ];
    order.forEach(function (name) {
      var comp = components && components[name] ? components[name] : null;
      var stateName = comp && comp.state ? comp.state : 'unknown';
      var stateLabel = t('curated.state.' + stateName);
      var reason = comp && comp.reason ? comp.reason : '';
      out += '<tr data-component="' + esc(name) + '" data-state="' + esc(stateName) + '">' +
        '<td>' + esc(t('curated.component.' + name)) + '</td>' +
        '<td>' + esc(comp && comp.weight != null ? comp.weight : '—') + '</td>' +
        '<td><span class="component-state component-state-' + esc(stateName) + '">' + esc(stateLabel) + '</span></td>' +
        '<td>' + (stateName === 'unknown' ? '—' : esc(comp ? metricNumber(comp.value) : '—')) + '</td>' +
        '<td>' + esc(comp ? metricNumber(comp.effective_value) : '—') + '</td>' +
        '<td>' + esc(comp ? metricNumber(comp.contribution) : '—') +
          (reason ? ' <span class="hint" title="' + esc(reason) + '">· ' + esc(t('curated.reason.' + reason) === 'curated.reason.' + reason ? reason : t('curated.reason.' + reason)) + '</span>' : '') +
        '</td></tr>';
    });
    out += '</tbody></table></div></div>';
    return out;
  }

  function legacyNoticeHtml(p) {
    if (isCuratedPaper(p)) return '';
    return '<div class="paper-section legacy-notice" data-legacy-notice="true">' +
      '<h4>' + esc(t('legacy.tag')) + '</h4><p>' + esc(t('legacy.notice')) + '</p></div>';
  }

  /* ============================================================ 筛选渲染 */

  function loadPrefs() {
    try {
      state.userKeywords = JSON.parse(localStorage.getItem('preferredKeywords') || '[]');
      state.userAuthors = JSON.parse(localStorage.getItem('preferredAuthors') || '[]');
    } catch (e) {
      state.userKeywords = []; state.userAuthors = [];
    }
    // 默认全部激活:用户既然在设置里填了,就是想让它们生效
    state.activeKeywords = state.userKeywords.slice();
    state.activeAuthors = state.userAuthors.slice();
  }

  function renderFilterChips() {
    var box = el.filterTags;
    box.innerHTML = '';
    var slot = document.querySelector('.subbar-slot[data-for="papers-filters"]');
    var has = state.userKeywords.length || state.userAuthors.length;
    if (slot) slot.hidden = false;

    if (has) {
      var label = document.createElement('span');
      label.className = 'subbar-label';
      label.textContent = t('papers.myFocus');
      box.appendChild(label);

      state.userKeywords.forEach(function (k) {
        box.appendChild(chip(k, state.activeKeywords.indexOf(k) >= 0, function () {
          toggleIn(state.activeKeywords, k); renderFilterChips(); render();
        }));
      });
      state.userAuthors.forEach(function (a) {
        box.appendChild(chip(a, state.activeAuthors.indexOf(a) >= 0, function () {
          toggleIn(state.activeAuthors, a); renderFilterChips(); render();
        }, 'chip-author'));
      });

      var promote = chip(t('papers.promoteFocus'), !!state.promoteFocus, function () {
        state.promoteFocus = !state.promoteFocus;
        renderFilterChips();
        render();
      }, 'promote-focus');
      promote.setAttribute('data-personalize-promote', 'true');
      box.appendChild(promote);
    }

    var vLabel = document.createElement('span');
    vLabel.className = 'subbar-label verified-filter-label';
    vLabel.textContent = t('curated.filtersLabel');
    box.appendChild(vLabel);
    ['university', 'company', 'lab', 'author', 'project'].forEach(function (key) {
      var on = !!state.verifiedFilters[key];
      var b = chip(basisLabel(key), on, function () {
        state.verifiedFilters[key] = !state.verifiedFilters[key];
        renderFilterChips();
        render();
      }, 'verified-filter');
      b.dataset.verifiedFilter = key;
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
      box.appendChild(b);
    });

    var evLabel = document.createElement('span');
    evLabel.className = 'subbar-label evidence-filter-label';
    evLabel.textContent = t('evidence.filtersLabel');
    box.appendChild(evLabel);
    ['repository', 'publication', 'trusted', 'any'].forEach(function (key) {
      var on = !!state.evidenceFilters[key];
      var b = chip(t('evidence.filter.' + key), on, function () {
        state.evidenceFilters[key] = !state.evidenceFilters[key];
        renderFilterChips();
        render();
      }, 'evidence-filter');
      b.dataset.evidenceFilter = key;
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
      box.appendChild(b);
    });

    if (state.rejectedUnverifiedCount > 0) {
      var rejected = document.createElement('span');
      rejected.className = 'subbar-note subbar-warn rejected-note';
      rejected.dataset.rejectedCount = String(state.rejectedUnverifiedCount);
      rejected.textContent = t('papers.rejectedNotice', { n: state.rejectedUnverifiedCount });
      box.appendChild(rejected);
    }
  }

  function chip(text, on, onClick, extra) {
    var b = document.createElement('button');
    b.type = 'button';
    b.className = 'chip' + (on ? ' is-on' : '') + (extra ? ' ' + extra : '');
    b.textContent = text;
    b.setAttribute('aria-pressed', on ? 'true' : 'false');
    b.addEventListener('click', onClick);
    return b;
  }

  function toggleIn(arr, v) {
    var i = arr.indexOf(v);
    if (i >= 0) arr.splice(i, 1); else arr.push(v);
  }

  function renderCategoryChips() {
    var counts = {};
    state.allPapers.forEach(function (p) {
      (p.content_tags || []).forEach(function (tag) {
        counts[tag] = (counts[tag] || 0) + 1;
      });
    });
    var tags = Object.keys(counts).sort(function (a, b) { return counts[b] - counts[a]; });

    el.categoryFilter.innerHTML = '';
    el.categoryFilter.appendChild(mkCat('all', t('papers.all'), state.allPapers.length));
    tags.forEach(function (tag) {
      el.categoryFilter.appendChild(mkCat(tag, I18n.contentTag(tag), counts[tag]));
    });
  }

  function mkCat(key, label, count) {
    var b = document.createElement('button');
    b.type = 'button';
    b.className = 'chip' + (state.category === key ? ' is-on' : '');
    b.dataset.category = key;
    b.appendChild(document.createTextNode(label));
    var n = document.createElement('span');
    n.className = 'chip-count';
    n.textContent = count;
    b.appendChild(n);
    b.addEventListener('click', function () {
      state.category = key;
      renderCategoryChips();
      render();
    });
    return b;
  }

  /* ============================================================ 列表渲染 */

  function render() {
    var now = Date.now();
    var papers = state.category === 'all'
      ? state.allPapers.slice()
      : state.allPapers.filter(function (p) {
          return (p.content_tags || []).indexOf(state.category) >= 0;
        });
    if (anyEvidenceFilterActive()) {
      papers = papers.filter(function (p) { return evidenceFilterMatches(p, now); });
    }

    papers.forEach(function (p) { p.isMatched = false; });

    // 基准序:精选默认沿用服务端质量序；日期/相关度排序仅在显式切换后生效。
    if (state.sort === 'date') {
      papers.sort(function (a, b) {
        return global.Curated && Curated.compareDateOrder
          ? Curated.compareDateOrder(a, b)
          : (a.date < b.date ? 1 : (a.date > b.date ? -1 : score(b) - score(a)));
      });
    } else if (state.sort === 'relevance') {
      papers.sort(function (a, b) {
        return global.Curated && Curated.compareRelevanceOrder
          ? Curated.compareRelevanceOrder(a, b, state.hasMultipleDates)
          : score(b) - score(a);
      });
    } else {
      papers.sort(function (a, b) {
        return global.Curated && Curated.compareDefaultOrder
          ? Curated.compareDefaultOrder(a, b, state.hasMultipleDates)
          : score(b) - score(a);
      });
    }

    var q = state.search.trim().toLowerCase();
    if (q) {
      papers = papers.filter(function (p) {
        return haystack(p).indexOf(q) >= 0;
      });
      papers.forEach(function (p) { p.isMatched = true; });
    } else if (state.activeKeywords.length || state.activeAuthors.length) {
      papers.forEach(function (p) {
        var text = ((p.title || '') + ' ' + (p.summary || '')).toLowerCase();
        var authorNames = global.Curated && Curated.verifiedAuthorNames
          ? Curated.verifiedAuthorNames(p).join(' ') : '';
        var authorText = ((p.authors || '') + ' ' + authorNames).toLowerCase();
        p.isMatched =
          state.activeKeywords.some(function (k) { return text.indexOf(k.toLowerCase()) >= 0; }) ||
          state.activeAuthors.some(function (a) { return authorText.indexOf(a.toLowerCase()) >= 0; });
      });
    }
    // 匹配优先只在显式开启时重排；默认保留基准序并只标记命中项。
    if (state.promoteFocus && (q || state.activeKeywords.length || state.activeAuthors.length)) {
      papers.sort(function (a, b) { return (b.isMatched ? 1 : 0) - (a.isMatched ? 1 : 0); });
    }

    state.visible = papers;
    state.shown = 0;

    var c = el.container;
    c.innerHTML = '';
    if (!papers.length) {
      clearEvidenceTimer();
      var emptyState = state.allPapers.length ? 'filtered' : 'curated';
      var emptyKey = state.allPapers.length ? 'papers.emptyFiltered' : 'papers.emptyCurated';
      var hint = state.rejectedUnverifiedCount > 0
        ? '<p class="hint" data-rejected-count="' + state.rejectedUnverifiedCount + '">' +
          esc(t('papers.rejectedNotice', { n: state.rejectedUnverifiedCount })) + '</p>'
        : '';
      c.innerHTML = '<div class="empty-state" data-empty-state="' + emptyState + '"><p>' +
        esc(t(emptyKey)) + '</p>' + hint + '</div>';
      updateCount();
      return;
    }
    appendPage(now);
    updateCount();
    scheduleEvidenceExpiry(now);
  }

  /** 追加下一批卡片。滚动到底部时由 IntersectionObserver 触发。 */
  function appendPage(now) {
    var q = state.search.trim().toLowerCase();
    var kwTerms = q ? [q] : state.activeKeywords;
    var auTerms = q ? [q] : state.activeAuthors;
    var evidenceNow = typeof now === 'number' ? now : Date.now();

    var end = Math.min(state.shown + PAGE, state.visible.length);
    var frag = document.createDocumentFragment();
    for (var i = state.shown; i < end; i++) {
      frag.appendChild(card(state.visible[i], i, kwTerms, auTerms, evidenceNow));
    }
    state.shown = end;

    var sentinel = document.getElementById('loadMoreSentinel');
    if (sentinel) sentinel.remove();

    el.container.appendChild(frag);

    if (state.shown < state.visible.length) {
      var s = document.createElement('div');
      s.id = 'loadMoreSentinel';
      s.className = 'load-more';
      s.textContent = t('papers.loadMore', { shown: state.shown, total: state.visible.length });
      el.container.appendChild(s);
      observer.observe(s);
    }
    if (global.Marks) refreshMarks();
  }

  function updateCount() {
    var n = document.getElementById('paperCount');
    if (n) n.textContent = t('papers.count', { n: state.visible.length });
  }

  // rootMargin 提前 600px 触发,滚到底之前下一批就已经就位
  var observer = new IntersectionObserver(function (entries) {
    entries.forEach(function (e) {
      if (e.isIntersecting) { observer.unobserve(e.target); appendPage(); }
    });
  }, { rootMargin: '600px' });

  function card(p, i, kwTerms, auTerms, now) {
    var d = document.createElement('article');
    d.className = 'paper-card';
    var cardNow = typeof now === 'number' ? now : Date.now();
    var kind = recordKindOf(p);
    d.dataset.paperId = p.id;
    d.dataset.recordKind = kind;
    if (kind === 'curated' && p.qualityRank != null) d.dataset.qualityRank = String(p.qualityRank);

    var badge = '';
    if (typeof p.relevance_score === 'number') {
      var s = p.relevance_score;
      var cls = s >= 8 ? 'rel-high' : (s >= 6 ? 'rel-mid' : 'rel-low');
      badge = '<span class="relevance-badge ' + cls + '" title="' + esc(p.relevance_reason || t('papers.relevanceTitle')) + '">'
            + t('papers.relevance', { score: s }) + (p.deep ? ' ★' : '')
            + (p.topic ? ' · ' + esc(p.topic) : '') + '</span>';
    }
    var curationBadges = kind === 'curated'
      ? qualityBadgeHtml(p) + verifiedBadgesHtml(p)
      : legacyTagHtml(p) + trustedBadgeHtml(p);

    d.innerHTML =
      (p.isMatched ? '<div class="match-badge" title="' + esc(t('papers.matched')) + '"></div>' : '') +
      '<div class="paper-card-index">' + (i + 1) + '</div>' +
      '<div class="paper-card-header">' +
        '<h3 class="paper-card-title">' + highlight(p.title, kwTerms) + '</h3>' +
        '<p class="paper-card-authors" title="' + esc(p.authors) + '">' + highlight(p.authors, auTerms) + '</p>' +
        '<div class="paper-card-categories">' + curationBadges + badge +
          (p.content_tags || []).map(function (tag) {
            return '<span class="category-tag">' + esc(I18n.contentTag(tag)) + '</span>';
          }).join('') +
        '</div>' +
        '<div class="paper-card-evidence">' + evidenceBadgesHtml(p, cardNow) + '</div>' +
      '</div>' +
      '<div class="paper-card-body">' +
        '<p class="paper-card-summary">' + highlight(p.summary, kwTerms) + '</p>' +
        '<div class="paper-card-footer">' +
          '<div class="footer-left">' + markBtnHtml(p) +
            '<span class="paper-card-date">' + fmtDate(p.date) + '</span>' +
          '</div>' +
          '<span class="paper-card-link">' + esc(t('papers.details')) + '</span>' +
        '</div>' +
      '</div>';

    d.addEventListener('click', function (e) {
      if (e.target.closest('.mark-btn')) return;
      state.index = i;
      openDetail(p, i);
    });
    wireMark(d.querySelector('.mark-btn'), p);
    return d;
  }

  var STAR = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 2l3.09 6.26L22 9.27l-5 4.87 1.18 6.88L12 17.77l-6.18 3.25L7 14.14 2 9.27l6.91-1.01L12 2z"/></svg>';

  function markBtnHtml(p) {
    var on = global.Marks && Marks.isMarked(p.id);
    return '<button class="mark-btn' + (on ? ' is-marked' : '') + '" data-id="' + esc(p.id) +
           '" type="button" title="' + esc(t('papers.mark')) + '" aria-label="' + esc(t('papers.markLabel')) + '">' + STAR + '</button>';
  }

  function markMetadata(p) {
    var kind = recordKindOf(p);
    var meta = {
      title: p.title,
      url: p.url,
      authors: p.authors,
      date: p.date,
      summary: p.summary,
      relevance_score: typeof p.relevance_score === 'number' ? p.relevance_score : null,
      recordKind: kind,
      curated: kind === 'curated'
    };
    if (kind === 'curated') {
      meta.quality_rank = p.qualityRank;
      meta.quality_score = p.qualityScore;
      meta.quality_coverage = p.qualityCoverage;
      meta.quality_rule_version = p.qualityRuleVersion;
      meta.quality_tags = Array.isArray(p.qualityTags) ? p.qualityTags.slice() : [];
    }
    return meta;
  }

  function wireMark(btn, p) {
    if (!btn || !global.Marks) return;
    btn.addEventListener('click', function (e) {
      e.stopPropagation();
      Marks.toggle(p.id, markMetadata(p));
    });
  }

  function refreshMarks() {
    document.querySelectorAll('.mark-btn').forEach(function (b) {
      b.classList.toggle('is-marked', Marks.isMarked(b.getAttribute('data-id')));
    });
    var c = document.getElementById('markedCount');
    if (c) {
      var n = Marks.count();
      c.textContent = n;
      c.setAttribute('data-zero', n === 0 ? 'true' : 'false');
    }
  }

  /* ============================================================ 详情弹层 */

  function openDetail(p, i) {
    state.index = i;
    var q = state.search.trim();
    var kw = q ? [q] : state.activeKeywords;
    var au = q ? [q] : state.activeAuthors;

    document.getElementById('modalTitle').innerHTML = highlight(p.title, kw);

    var sections = [
      [t('detail.motivation'), p.motivation], [t('detail.method'), p.method],
      [t('detail.result'), p.result], [t('detail.conclusion'), p.conclusion]
    ].filter(function (s) { return s[1]; })
     .map(function (s) {
       return '<div class="paper-section"><h4>' + s[0] + '</h4><p>' + highlight(s[1], kw) + '</p></div>';
     }).join('');

    var meta = '<p class="hint">' + highlight(p.authors, au) + '</p>' +
               '<div class="paper-card-categories" style="margin:10px 0 16px">' +
               p.category.map(function (c) { return '<span class="category-tag">' + esc(c) + '</span>'; }).join('') +
               '<span class="category-tag">' + fmtDate(p.date) + '</span></div>';

    var detailNow = Date.now();
    var curationSection = isCuratedPaper(p)
      ? curatedDetailHtml(p)
      : legacyNoticeHtml(p) + trustedDetailHtml(p);
    document.getElementById('modalBody').innerHTML =
      meta +
      '<div class="paper-section"><h4>' + esc(t('detail.tldr')) + '</h4><p>' + highlight(p.summary, kw) + '</p></div>' +
      '<div class="paper-sections" style="margin-top:16px">' + sections + '</div>' +
      (p.details ? '<div class="paper-section" style="margin-top:16px"><h4>' + esc(t('detail.abstract')) + '</h4>' +
                   '<p class="original-abstract">' + highlight(p.details, kw) + '</p></div>' : '') +
      curationSection +
      '<div class="paper-section evidence-wrap" style="margin-top:16px">' + evidenceDetailHtml(p, detailNow) + '</div>';

    var paperSafe = safeHref(p.url);
    var pdfSafe = safeHref(String(p.url || '').replace('/abs/', '/pdf/'));
    var htmlSafe = safeHref(String(p.url || '').replace('/abs/', '/html/'));
    var paperLink = document.getElementById('paperLink');
    var pdfLink = document.getElementById('pdfLink');
    var htmlLink = document.getElementById('htmlLink');
    if (paperSafe) paperLink.href = paperSafe; else paperLink.removeAttribute('href');
    if (pdfSafe) pdfLink.href = pdfSafe; else pdfLink.removeAttribute('href');
    if (htmlSafe) htmlLink.href = htmlSafe; else htmlLink.removeAttribute('href');
    document.getElementById('paperPosition').textContent = (i + 1) + ' / ' + state.visible.length;

    state.current = p;
    resetReviewPanel();
    restoreReview(p);

    var m = document.getElementById('paperModal');
    m.hidden = false;
    document.body.style.overflow = 'hidden';
    document.getElementById('modalBody').scrollTop = 0;
  }

  function closeDetail() {
    var modal = document.getElementById('paperModal');
    if (modal) modal.hidden = true;
    document.body.style.overflow = '';
  }

  function clearDetailState() {
    state.current = null;
    state.index = 0;
    reviewToken += 1;
    closeDetail();
    resetReviewPanel();
    setReviewButtons(false, null);
    var modalBody = document.getElementById('modalBody');
    if (modalBody) modalBody.innerHTML = '';
    var modalTitle = document.getElementById('modalTitle');
    if (modalTitle) modalTitle.innerHTML = '';
  }

  function step(delta) {
    if (!state.current || !state.visible.length) return;
    var n = state.visible.length;
    state.index = (state.index + delta + n) % n;
    openDetail(state.visible[state.index], state.index);
  }

  function randomPaper() {
    if (!state.current || !state.visible.length) return;
    var i = Math.floor(Math.random() * state.visible.length);
    openDetail(state.visible[i], i);
  }

  /* ============================================================ 一键审稿 */

  function modeName(m) { return t('review.' + m); }
  var MODE_RANK = { quick: 1, normal: 2, deep: 3 };   // 同一篇有多份时,显示最深的那份
  var reviewBusy = false;
  var reviewCache = {};        // id -> { quick|normal|deep: 结果 }
  var reviewToken = 0;         // 防竞态:快速连点切换论文时,晚到的响应不能覆盖新论文

  /**
   * 打开详情时恢复已有的审稿结果。
   * 先用内存缓存立即渲染(切来切去不闪),再向后端要一次只读缓存 ——
   * 后者让结果能跨刷新、跨设备保留(审稿结果本来就落在服务端磁盘上)。
   */
  function restoreReview(p) {
    var token = ++reviewToken;

    var local = reviewCache[p.id];
    if (local) showBest(local);

    fetch('/api/review?id=' + encodeURIComponent(p.id))
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (d) {
        if (!d || token !== reviewToken) return;      // 已经切到别的论文了
        if (!d.results || !Object.keys(d.results).length) return;
        reviewCache[p.id] = d.results;
        showBest(d.results);
      })
      .catch(function () { /* 后端不可用就只用内存缓存,不打扰用户 */ });
  }

  function showBest(byMode) {
    var modes = Object.keys(byMode);
    if (!modes.length) return;
    modes.sort(function (a, b) { return MODE_RANK[b] - MODE_RANK[a]; });
    var best = byMode[modes[0]];
    renderReview(reviewPanel(), best);
    setReviewButtons(false, best.mode);
  }

  function reviewPanel() {
    var body = document.getElementById('modalBody');
    var el = document.getElementById('reviewPanel');
    if (!el) {
      el = document.createElement('div');
      el.id = 'reviewPanel';
      el.className = 'review-panel';
      body.appendChild(el);
    }
    return el;
  }

  function resetReviewPanel() {
    var el = document.getElementById('reviewPanel');
    if (el) el.remove();
    setReviewButtons(false, null);
  }

  function setReviewButtons(disabled, activeMode) {
    document.querySelectorAll('[data-review-mode]').forEach(function (b) {
      b.disabled = disabled;
      if (activeMode !== undefined) b.classList.toggle('is-on', b.dataset.reviewMode === activeMode);
    });
  }

  async function runReview(mode) {
    if (reviewBusy || !state.current) return;
    var p = state.current;
    var token = reviewToken;      // 记下发起时的论文,响应回来要比对
    reviewBusy = true;
    setReviewButtons(true);

    var panel = reviewPanel();
    panel.innerHTML = '';
    var status = document.createElement('div');
    status.className = 'review-status';
    status.innerHTML = '<span class="loading-spinner"></span>';
    status.appendChild(document.createTextNode(
      t('review.running', { mode: modeName(mode) }) +
      (mode === 'deep' ? t('review.runningDeep') : '')));
    panel.appendChild(status);
    panel.scrollIntoView({ block: 'nearest', behavior: 'smooth' });

    try {
      // 只发 id / date / mode —— 标题和摘要由后端从本机数据里查,
      // 不从这里传,免得把 prompt 的控制权交到前端(乃至任何能构造请求的人)手上。
      var res = await fetch('/api/review', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        // lang 也发过去:审稿意见要用当前界面语言写。它同样是白名单枚举。
        body: JSON.stringify({ id: p.id, date: p.date, mode: mode, lang: I18n.get() })
      });
      var data = await res.json().catch(function () { return {}; });
      if (!res.ok) throw new Error(data.error || ('HTTP ' + res.status));
      if (token !== reviewToken) {           // 审稿期间用户切走了:结果入缓存但不渲染
        if (!reviewCache[p.id]) reviewCache[p.id] = {};
        reviewCache[p.id][mode] = data;
        return;
      }
      if (!reviewCache[p.id]) reviewCache[p.id] = {};
      reviewCache[p.id][mode] = data;
      renderReview(panel, data);
      setReviewButtons(false, mode);
    } catch (e) {
      panel.innerHTML = '';
      var err = document.createElement('div');
      err.className = 'review-status is-error';
      err.textContent = t('review.failed') + e.message;
      panel.appendChild(err);
    } finally {
      reviewBusy = false;
      document.querySelectorAll('[data-review-mode]').forEach(function (b) { b.disabled = false; });
    }
  }

  /** 后端只回结构化字段,这里负责转成 HTML。文本一律走 textContent,不拼 innerHTML。 */
  function renderReview(panel, d) {
    var s = d.sections || {};
    panel.innerHTML = '';

    var head = document.createElement('div');
    head.className = 'review-head';
    var venue = document.createElement('span');
    venue.className = 'review-venue';
    venue.textContent = d.venue || t('review.unknownVenue');
    head.appendChild(venue);
    var meta = document.createElement('span');
    meta.className = 'review-meta';
    meta.textContent = modeName(d.mode) + ' · ' + (d.model || '') +
                       (d.cached ? t('review.cached') : (d.elapsed ? ' · ' + d.elapsed + 's' : ''));
    head.appendChild(meta);
    panel.appendChild(head);

    var verdict = document.createElement('div');
    verdict.className = 'review-verdict';
    verdict.appendChild(box(t('review.recommend'),
      s.recommend ? t('review.rec.' + s.recommend) : '—', recClass(s.recommend)));
    verdict.appendChild(box(t('review.rating'), s.rating != null ? s.rating + ' / 10' : '—', ''));
    verdict.appendChild(box(t('review.confidence'), s.confidence != null ? s.confidence + ' / 5' : '—', ''));
    panel.appendChild(verdict);

    if (s.summary) panel.appendChild(para(t('review.summary'), s.summary));
    panel.appendChild(list(t('review.strengths'), s.strengths));
    panel.appendChild(list(t('review.weaknesses'), s.weaknesses, true));
    panel.appendChild(list(t('review.detailed'), s.detailed));
    panel.appendChild(list(t('review.questions'), s.questions));
  }

  function recClass(r) {
    if (r === 'accept') return 'v-accept';
    if (r === 'reject') return 'v-reject';
    if (r === 'minor' || r === 'major') return 'v-revise';
    return '';
  }

  function box(label, value, cls) {
    var d = document.createElement('div');
    d.className = 'verdict-box';
    var l = document.createElement('div'); l.className = 'verdict-label'; l.textContent = label;
    var v = document.createElement('div'); v.className = 'verdict-value ' + (cls || ''); v.textContent = value;
    d.appendChild(l); d.appendChild(v);
    return d;
  }

  function para(title, text) {
    var sec = document.createElement('div');
    sec.className = 'review-section';
    var h = document.createElement('h4'); h.textContent = title;
    var p = document.createElement('p'); p.textContent = text;
    sec.appendChild(h); sec.appendChild(p);
    return sec;
  }

  function list(title, items, weak) {
    var sec = document.createElement('div');
    sec.className = 'review-section' + (weak ? ' is-weak' : '');
    if (!items || !items.length) { sec.hidden = true; return sec; }
    var h = document.createElement('h4'); h.textContent = title;
    var ul = document.createElement('ul');
    items.forEach(function (item) {
      var li = document.createElement('li');
      li.textContent = item;
      ul.appendChild(li);
    });
    sec.appendChild(h); sec.appendChild(ul);
    return sec;
  }

  /* ================================================================ 加载 */

  function resetViewForEmpty(messageKey, snapshot, emptyState) {
    clearDetailState();
    state.allPapers = [];
    state.papersByCategory = {};
    state.visible = [];
    state.shown = 0;
    state.index = 0;
    state.category = 'all';
    clearEvidenceTimer();
    if (el.container) {
      el.container.classList.remove('is-refetching');
      var hint = state.rejectedUnverifiedCount > 0
        ? '<p class="hint" data-rejected-count="' + state.rejectedUnverifiedCount + '">' +
          esc(t('papers.rejectedNotice', { n: state.rejectedUnverifiedCount })) + '</p>'
        : '';
      el.container.innerHTML = '<div class="empty-state" data-empty-state="' +
        esc(emptyState || 'curated') + '"><p>' + esc(t(messageKey)) + '</p>' + hint + '</div>';
    }
    if (snapshot) {
      state.renderedRange = Store.rangeKey(snapshot);
      state.renderedRevision = snapshot.revision;
      state.renderedWant = snapshot.want;
    }
    paintLangNotice([], snapshot && snapshot.want);
    if (el.categoryFilter) renderCategoryChips();
    if (el.filterTags) renderFilterChips();
    paintSortToggle();
    updateCount();
  }

  async function loadRange(refreshManifest) {
    var requestId = ++rangeSeq;
    if (refreshManifest !== false) {
      try {
        await Store.loadAvailableDates();
      } catch (e) {
        if (requestId === rangeSeq) {
          if (el.container) el.container.classList.remove('is-refetching');
        }
        throw e;
      }
    }
    var snapshot = Store.captureSnapshot();
    var dates = Store.datesInSnapshot(snapshot);
    if (requestId !== rangeSeq) return;
    if (!dates.length) {
      state.hasCuratedFile = false;
      state.rejectedUnverifiedCount = 0;
      state.hasMultipleDates = false;
      resetViewForEmpty('papers.emptyDates', snapshot, 'curated');
      return;
    }
    // 保留上一屏并降透明度,不用骨架屏 —— 骨架屏会让布局跳一下
    el.container.classList.add('is-refetching');
    var files;
    try {
      files = await Store.fetchRange(dates, snapshot);
    } catch (e) {
      if (requestId === rangeSeq) el.container.classList.remove('is-refetching');
      console.error('[papers] load failed', e);
      return;
    }
    if (requestId !== rangeSeq) return;

    state.hasCuratedFile = false;
    state.rejectedUnverifiedCount = 0;
    var all = [];
    files.forEach(function (f) {
      var parsed = parseCuratedFile(f.text, f.date, f);
      if (parsed && (parsed.recordKind === 'curated' || parsed.hasCurated)) {
        state.hasCuratedFile = true;
      }
      if (parsed) state.rejectedUnverifiedCount += (parsed.rejected || parsed.dropped || 0);
      all = all.concat(parsed || []);
    });
    var dateSet = {};
    all.forEach(function (p) { if (p.date) dateSet[p.date] = true; });
    state.hasMultipleDates = Object.keys(dateSet).length > 1;

    if (!all.length) {
      resetViewForEmpty('papers.emptyCurated', files.snapshot || snapshot, 'curated');
      if (el.filterTags) renderFilterChips();
      return;
    }
    // A successful nonempty reload replaces the whole list and may have
    // changed the summary/evidence for the same ID or locale; never leave an
    // old modal selection actionable against the new snapshot.
    clearDetailState();
    state.allPapers = all;
    state.papersByCategory = {};
    all.forEach(function (p) {
      (p.content_tags || []).forEach(function (tag) {
        (state.papersByCategory[tag] || (state.papersByCategory[tag] = [])).push(p);
      });
    });
    if (state.category !== 'all' && !state.papersByCategory[state.category]) state.category = 'all';

    var finalSnap = files.snapshot || snapshot;
    state.renderedRange = files.rangeKey || Store.rangeKey(finalSnap);
    state.renderedRevision = files.revision != null ? files.revision : finalSnap.revision;
    state.renderedWant = files.want || finalSnap.want;
    el.container.classList.remove('is-refetching');
    paintLangNotice(files, files.want || finalSnap.want);
    renderFilterChips();
    renderCategoryChips();
    render();
    paintSortToggle();
  }

  /**
   * 总结的语言是每日流水线生成时定的,不是界面语言能改的。
   * 两者不一致时明确说一句,免得用户以为切了语言总结没跟着变是 bug。
   */
  function paintLangNotice(entries, want) {
    var note = document.getElementById('summaryLangNote');
    var list = Array.isArray(entries) ? entries : [];
    var preferred = want || I18n.backendName();
    var fallback = null;
    if (list.length) {
      var mismatch = list.filter(function (e) { return e && e.language && e.language !== preferred; });
      if (mismatch.length) fallback = mismatch[0].language;
      else if (!list.some(function (e) { return e && e.language; })) fallback = null;
    }
    if (!fallback) { if (note) note.remove(); return; }

    var slot = document.querySelector('.subbar-slot[data-for="papers"]');
    if (!note) {
      note = document.createElement('span');
      note.id = 'summaryLangNote';
      note.className = 'subbar-note subbar-warn';
      if (slot) slot.appendChild(note);
    }
    note.textContent = t('papers.langNotice', {
      have: t('lang.' + fallback), want: t('lang.' + preferred)
    });
  }

  /* ================================================================ 视图 */

  function hasCuratedPapers() {
    return state.hasCuratedFile || state.allPapers.some(isCuratedPaper);
  }

  function sortModes() {
    return hasCuratedPapers() ? ['quality', 'relevance', 'date'] : ['quality', 'date'];
  }

  function sortLabelKey() {
    if (state.sort === 'relevance') return 'papers.sortRelevance';
    if (state.sort === 'date') return 'papers.sortDate';
    return hasCuratedPapers() ? 'papers.sortQuality' : 'papers.sortRelevance';
  }

  function paintSortToggle() {
    if (!el.sortToggle) return;
    el.sortToggle.textContent = t(sortLabelKey());
    el.sortToggle.setAttribute('title', t('papers.sortTitle'));
    el.sortToggle.dataset.sort = state.sort;
  }

  async function init() {
    el.container = document.getElementById('paperContainer');
    el.categoryFilter = document.getElementById('categoryFilter');
    el.filterTags = document.getElementById('filterTags');
    el.search = document.getElementById('textSearchInput');
    el.searchClear = document.getElementById('textSearchClear');
    el.sortToggle = document.getElementById('sortToggle');

    loadPrefs();
    paintSortToggle();
    renderFilterChips();

    var searchTimer = null;
    el.search.addEventListener('input', function () {
      state.search = el.search.value;
      el.searchClear.hidden = !state.search;
      clearTimeout(searchTimer);
      searchTimer = setTimeout(render, 140);   // 打字时不要每个键都全量重排
    });
    el.searchClear.addEventListener('click', function () {
      clearTimeout(searchTimer);
      searchTimer = null;
      el.search.value = ''; state.search = '';
      el.searchClear.hidden = true; render(); el.search.focus();
    });

    el.sortToggle.addEventListener('click', function () {
      var modes = sortModes();
      var effective = state.sort;
      if (modes.indexOf(effective) === -1) {
        effective = hasCuratedPapers() ? 'relevance' : 'quality';
      }
      var idx = modes.indexOf(effective);
      state.sort = modes[(idx + 1) % modes.length];
      paintSortToggle();
      render();
    });

    document.querySelectorAll('[data-review-mode]').forEach(function (b) {
      b.addEventListener('click', function () { runReview(b.dataset.reviewMode); });
    });

    document.getElementById('closeModal').addEventListener('click', closeDetail);
    document.getElementById('paperModal').addEventListener('click', function (e) {
      if (e.target.id === 'paperModal') closeDetail();
    });

    document.addEventListener('keydown', function (e) {
      var open = !document.getElementById('paperModal').hidden;
      var typing = /^(INPUT|TEXTAREA)$/.test(document.activeElement.tagName) ||
                   document.activeElement.isContentEditable;
      if (e.key === 'Escape' && open) { closeDetail(); return; }
      if (!open || typing) {
        // 列表页按 / 直接聚焦搜索,这是列表页最高频的动作
        if (e.key === '/' && !typing && Router.current === 'papers') {
          e.preventDefault(); el.search.focus();
        }
        if (!open) return;
      }
      if (e.key === 'ArrowLeft') { e.preventDefault(); step(-1); }
      else if (e.key === 'ArrowRight') { e.preventDefault(); step(1); }
      else if (e.key === ' ') { e.preventDefault(); randomPaper(); }
    });

    if (global.Marks) {
      Marks.onChange(refreshMarks);
      Marks.load();
    }

    Store.on('rangechange', function () {
      if (Router.current === 'papers') loadRange(false);
      else state.renderedRange = null;   // 不在前台就标脏,回来再补
    });

    await loadRange();
  }

  async function show() {
    // 设置页可能改过关键词/作者,回到列表要跟着变
    var before = state.userKeywords.join('|') + '#' + state.userAuthors.join('|');
    loadPrefs();
    var after = state.userKeywords.join('|') + '#' + state.userAuthors.join('|');
    if (before !== after) { renderFilterChips(); render(); }

    await Store.loadAvailableDates();
    var snapshot = Store.captureSnapshot();
    if (state.renderedRange !== Store.rangeKey(snapshot) ||
        state.renderedRevision !== snapshot.revision ||
        state.renderedWant !== snapshot.want) {
      await loadRange(false);
    }
  }

  /** 换语言后整块重画并重新解析当前语言的摘要/证据。 */
  async function rerender() {
    paintSortToggle();
    renderFilterChips();
    if (!el.container) return;
    await loadRange(false);
  }

  global.PapersView = { init: init, show: show, render: render, rerender: rerender };
})(window);
