"""Evidence coverage, provider health, and maintenance reporting for collectors."""

from __future__ import annotations

import sqlite3
from typing import Any, Mapping, Sequence

from acquisition.arxiv import _read_attempt_state
from quality.models import (
    GITHUB_SOURCE,
    KNOWN_PROVIDERS,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import get_provider_state, provider_wait_until
from quality.snapshot import project_paper_evidence_snapshot
from quality.worker_state import (
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_STATUS_TERMINAL,
    WORK_STATUSES,
)

_SOURCE_CLAIM_KEYS = {
    SOURCE_CITATION: "citation",
    SOURCE_ARXIV: "publication",
    SOURCE_REPOSITORY: "repository",
}


def redact_text(value: Any, secrets: Sequence[str], limit: int = 1000) -> str:
    text = str(value)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[REDACTED]")
    return text[:limit]


def provider_snapshot(
    conn: sqlite3.Connection, config: Any, now_ms: int
) -> dict[str, Any]:
    states: list[dict[str, Any]] = []
    waits: list[dict[str, Any]] = []
    pauses: list[dict[str, Any]] = []
    configured_map = {
        SEMANTIC_SCHOLAR_SOURCE: bool(config.semantic_config.api_key),
        GITHUB_SOURCE: bool(config.github_config.token),
        "arxiv": True,
    }
    for provider in sorted(KNOWN_PROVIDERS):
        state = get_provider_state(conn, provider)
        requires_credential = provider in (
            SEMANTIC_SCHOLAR_SOURCE,
            GITHUB_SOURCE,
        )
        configured = bool(configured_map.get(provider, True))
        credential = (
            "not_required"
            if not requires_credential
            else ("configured" if configured else "missing")
        )
        wait_until = provider_wait_until(conn, provider, now_ms)
        paused_until = state.paused_until if state is not None else None
        arxiv_cooldown_until: int | None = None
        if provider == "arxiv":
            arxiv_state = _read_attempt_state(conn)
            cooldown = arxiv_state.get("cooldown_until_ms")
            if (
                isinstance(cooldown, int)
                and not isinstance(cooldown, bool)
                and cooldown > now_ms
            ):
                arxiv_cooldown_until = int(cooldown)
        active_pauses = [
            int(value)
            for value in (paused_until, arxiv_cooldown_until)
            if value is not None and int(value) > now_ms
        ]
        active_paused_until = max(active_pauses) if active_pauses else None
        if arxiv_cooldown_until is not None:
            wait_until = max(
                int(wait_until) if wait_until is not None else 0,
                arxiv_cooldown_until,
            )
        paused = active_paused_until is not None
        if paused:
            status = "paused"
        elif requires_credential and not configured:
            status = "missing_credential"
        elif state is None:
            status = "unknown"
        elif state.health == "paused":
            status = "degraded"
        else:
            status = state.health
        if paused:
            health = "paused"
        elif state is not None:
            health = "degraded" if state.health == "paused" else state.health
        elif status == "missing_credential":
            health = "missing_credential"
        else:
            health = "unknown"
        item = {
            "provider": provider,
            "configured": configured,
            "credential": credential,
            "health": health,
            "status": status,
            "paused_until": (
                active_paused_until
                if active_paused_until is not None
                else paused_until
            ),
            "retry_at": state.retry_at if state is not None else None,
            "wait_until": wait_until,
            "last_attempt_at": state.last_attempt_at if state is not None else None,
            "last_success_at": state.last_success_at if state is not None else None,
            "last_outcome": state.last_outcome if state is not None else None,
            "last_error_class": (
                state.last_error_class if state is not None else None
            ),
        }
        states.append(item)
        if wait_until is not None:
            waits.append({"provider": provider, "until_ms": int(wait_until)})
        if paused:
            pauses.append(
                {
                    "provider": provider,
                    "paused_until": active_paused_until,
                    "last_outcome": state.last_outcome if state is not None else None,
                    "last_error_class": (
                        state.last_error_class if state is not None else None
                    ),
                }
            )
    return {"providers": states, "waits": waits, "pauses": pauses}


def _evidence_bucket(event: Mapping[str, Any], *, source: str) -> tuple[str, str | None]:
    reason = event.get("unavailable_reason") or event.get("reason")
    state = event.get("state")
    latest_attempt = event.get("latest_attempt")
    if event.get("current") is True and state == "current":
        return "current", None
    if state == "stale" or reason == "freshness_expired":
        return "stale", reason or "freshness_expired"
    if source == "publication":
        if reason == "metadata_not_observed" and latest_attempt is None:
            return "unchecked", reason
        if reason == "no_arxiv_version":
            return "unavailable", reason
        if event.get("observed_at") is None and latest_attempt is None:
            return "unchecked", reason or "never_checked"
    elif source == "citation":
        if reason == "never_checked" or (
            event.get("observed_at") is None and latest_attempt is None
        ):
            return "unchecked", reason or "never_checked"
    elif source == "repository":
        if reason in ("never_checked", "metadata_not_observed"):
            return "unchecked", reason or "never_checked"
    return "unavailable", reason or "unavailable"


def _empty_counts() -> dict[str, int]:
    return {"total": 0, "current": 0, "stale": 0, "unavailable": 0, "unchecked": 0}


def _add_bucket(counts: dict[str, int], bucket: str) -> None:
    counts["total"] += 1
    counts[bucket] = counts.get(bucket, 0) + 1


def _coverage_for_target(
    conn: sqlite3.Connection, target: Any, now_ms: int
) -> dict[str, Any]:
    by_source: dict[str, dict[str, int]] = {
        "citation": _empty_counts(),
        "publication": _empty_counts(),
        "repository": _empty_counts(),
    }
    statuses: dict[str, dict[str, Any]] = {}
    version = target.arxiv_version
    if version is None:
        version = target.displayed_version if target.displayed_version is not None else 0
    try:
        snapshot = project_paper_evidence_snapshot(
            conn, arxiv_id=target.arxiv_id, version=int(version or 0), now_ms=now_ms
        )
    except Exception as exc:
        snapshot = {}
        statuses["error"] = {"state": "unavailable", "reason": "snapshot_failed"}
        _ = exc
    jobs = set(target.job_kinds)
    if "citation" in jobs and snapshot:
        event = snapshot.get("citation_count") or {}
        bucket, reason = _evidence_bucket(event, source="citation")
        _add_bucket(by_source["citation"], bucket)
        statuses["citation"] = {
            "state": bucket,
            "reason": reason,
            "current": bool(event.get("current") is True and bucket == "current"),
            "observed_at": event.get("observed_at"),
            "freshness_deadline": event.get("freshness_deadline"),
            "latest_attempt": event.get("latest_attempt"),
        }
    if "version" in jobs and snapshot and target.arxiv_version and target.arxiv_version > 0:
        publication = snapshot.get("recorded_publication") or {}
        bucket, reason = _evidence_bucket(publication, source="publication")
        _add_bucket(by_source["publication"], bucket)
        statuses["publication"] = {
            "state": bucket,
            "reason": reason,
            "current": bool(publication.get("current") is True and bucket == "current"),
            "observed_at": publication.get("observed_at"),
            "freshness_deadline": publication.get("freshness_deadline"),
        }
        repo_status = snapshot.get("repository_status") or {}
        repos = snapshot.get("repositories")
        if not isinstance(repos, list):
            repos = []
        repo_bucket, repo_reason = _evidence_bucket(
            repo_status, source="repository"
        )
        if repo_status.get("state") == "inaccessible":
            repo_bucket = "unavailable"
            repo_reason = repo_status.get("unavailable_reason") or "repository_inaccessible"
        _add_bucket(by_source["repository"], repo_bucket)
        current_repos = [
            entry
            for entry in repos
            if isinstance(entry, Mapping) and entry.get("current") is True
        ]
        observed_values = [
            int(entry["observed_at"])
            for entry in current_repos
            if isinstance(entry.get("observed_at"), int)
            and not isinstance(entry.get("observed_at"), bool)
        ]
        deadline_values = [
            int(entry["freshness_deadline"])
            for entry in current_repos
            if isinstance(entry.get("freshness_deadline"), int)
            and not isinstance(entry.get("freshness_deadline"), bool)
        ]
        declaration_deadlines = [
            int(entry["declaration_freshness_deadline"])
            for entry in current_repos
            if isinstance(entry.get("declaration_freshness_deadline"), int)
            and not isinstance(entry.get("declaration_freshness_deadline"), bool)
        ]
        statuses["repository"] = {
            "state": repo_bucket,
            "reason": repo_reason,
            "current": bool(repo_status.get("current") is True and repo_bucket == "current"),
            "observed_at": max(observed_values) if observed_values else None,
            "freshness_deadline": min(deadline_values) if deadline_values else None,
            "declaration_freshness_deadline": (
                min(declaration_deadlines) if declaration_deadlines else None
            ),
            "latest_attempt": repo_status.get("latest_attempt"),
        }
    total = _empty_counts()
    for counts in by_source.values():
        for key in total:
            total[key] += counts.get(key, 0)
    return {
        "counts": total,
        "by_source": by_source,
        "statuses": statuses,
    }


def _job_reason(target_statuses: Mapping[str, Any], source: str) -> str | None:
    key = _SOURCE_CLAIM_KEYS[source]
    status = target_statuses.get(key)
    if isinstance(status, Mapping):
        reason = status.get("reason")
        if isinstance(reason, str) and reason:
            return reason
    return None


def build_report(
    conn: sqlite3.Connection,
    states: Sequence[Any],
    run_results: Sequence[Any],
    *,
    config: Any,
    now_ms: int,
    resumed_target_set: bool,
    expiry: Mapping[str, Any],
    cleanup: Mapping[str, Any],
    providers: Mapping[str, Any],
    errors: Sequence[str],
    primary_run_id: str,
    selector: Mapping[str, Any] | None = None,
    pass_budgets: Mapping[str, Mapping[str, int]] | None = None,
) -> dict[str, Any]:
    targets: list[dict[str, Any]] = []
    coverage_total = _empty_counts()
    coverage_by_source = {
        "citation": _empty_counts(),
        "publication": _empty_counts(),
        "repository": _empty_counts(),
    }
    status_counts = {status: 0 for status in sorted(WORK_STATUSES)}
    outcome_counts: dict[str, int] = {}
    items_total = 0
    retry_times: list[int] = []
    budgets: dict[str, dict[str, int]] = {}
    for state in states:
        by_position: dict[int, list[Any]] = {}
        for item in state.items:
            by_position.setdefault(int(item.target_position), []).append(item)
        for target in state.target_set.targets:
            coverage = _coverage_for_target(conn, target, now_ms)
            for source_name, counts in coverage["by_source"].items():
                for key in coverage_total:
                    coverage_by_source[source_name][key] += counts.get(key, 0)
                    coverage_total[key] += counts.get(key, 0)
            jobs = sorted(
                by_position.get(int(target.position), []), key=lambda i: i.work_id
            )
            job_entries: list[dict[str, Any]] = []
            for item in jobs:
                status_info = coverage["statuses"].get(
                    _SOURCE_CLAIM_KEYS[item.source], {}
                )
                job_entries.append(
                    {
                        "work_id": item.work_id,
                        "source": item.source,
                        "provider": item.provider,
                        "status": item.status,
                        "last_outcome": item.last_outcome,
                        "error_class": item.error_class,
                        "reason": (
                            status_info.get("reason")
                            if isinstance(status_info, Mapping)
                            else None
                        ),
                        "evidence_state": (
                            status_info.get("state")
                            if isinstance(status_info, Mapping)
                            else None
                        ),
                        "attempt_count": int(item.attempt_count),
                        "next_retry_at": item.next_retry_at,
                        "lease_expires_at_ms": item.lease_expires_at_ms,
                    }
                )
            target_entry = {
                "position": int(target.position),
                "run_id": state.run_id,
                "arxiv_id": target.arxiv_id,
                "source": target.source,
                "requested_version": target.requested_version,
                "displayed_version": target.displayed_version,
                "arxiv_version": target.arxiv_version,
                "outcome": target.outcome,
                "reason": target.reason,
                "paper_scoped": target.paper_scoped,
                "version_scoped": target.version_scoped,
                "job_kinds": list(target.job_kinds),
                "evidence": coverage["statuses"],
                "jobs": job_entries,
            }
            targets.append(target_entry)
        for item in state.items:
            items_total += 1
            status_counts[item.status] = status_counts.get(item.status, 0) + 1
            if item.last_outcome is not None:
                outcome_counts[item.last_outcome] = (
                    outcome_counts.get(item.last_outcome, 0) + 1
                )
            if item.next_retry_at is not None:
                retry_times.append(int(item.next_retry_at))
        for provider, budget in state.budgets.items():
            existing = budgets.get(provider)
            if existing is None:
                budgets[provider] = {
                    "limit": int(budget.limit),
                    "used": int(budget.used),
                    "remaining": max(0, int(budget.limit) - int(budget.used)),
                }
            else:
                existing["limit"] += int(budget.limit)
                existing["used"] += int(budget.used)
                existing["remaining"] += max(
                    0, int(budget.limit) - int(budget.used)
                )
    if pass_budgets is not None:
        budgets = {
            str(provider): {
                "limit": int(values.get("limit", 0)),
                "used": int(values.get("used", 0)),
                "remaining": max(
                    0,
                    int(values.get("limit", 0)) - int(values.get("used", 0)),
                ),
            }
            for provider, values in pass_budgets.items()
        }
    terminal = status_counts.get(WORK_STATUS_TERMINAL, 0)
    retry_markers = [
        int(state.earliest_retry_at_ms)
        for state in states
        if getattr(state, "earliest_retry_at_ms", None) is not None
    ]
    earliest_retry = (
        min(retry_markers)
        if retry_markers
        else (min(retry_times) if retry_times else None)
    )
    backlog = {
        "work_count": items_total,
        "status_counts": status_counts,
        "outcome_counts": dict(sorted(outcome_counts.items())),
        "next_retry_at": min(retry_times) if retry_times else None,
        "earliest_retry_at_ms": earliest_retry,
        "remaining_items": max(0, items_total - terminal),
        "budgets": budgets,
    }
    job_completion = {
        "work_count": items_total,
        "terminal_items": terminal,
        "incomplete_items": max(0, items_total - terminal),
        "status_counts": dict(status_counts),
        "outcome_counts": dict(sorted(outcome_counts.items())),
        "coverage_ratio": (terminal / items_total) if items_total else 1.0,
    }
    stale_coverage = {
        "as_of_ms": int(now_ms),
        "targets": len(targets),
        "current": coverage_total["current"],
        "stale": coverage_total["stale"],
        "unavailable": coverage_total["unavailable"],
        "unchecked": coverage_total["unchecked"],
        "total": coverage_total["total"],
        "coverage_ratio": (
            coverage_total["current"] / coverage_total["total"]
            if coverage_total["total"]
            else 1.0
        ),
        "by_source": coverage_by_source,
    }
    maintenance_errors = [
        error
        for error in errors
        if error.startswith("expiry_transition_failed:")
        or error.startswith("cleanup_failed:")
    ]
    maintenance_ok = not maintenance_errors
    provider_list = list(providers.get("providers", []))
    degraded = any(
        item.get("status") not in ("ok", "healthy")
        for item in provider_list
    )
    run_summary = {
        "claimed_count": sum(int(getattr(r, "claimed_count", 0)) for r in run_results),
        "settled_count": sum(int(getattr(r, "settled_count", 0)) for r in run_results),
        "discarded_count": sum(
            int(getattr(r, "discarded_count", 0)) for r in run_results
        ),
    }
    return {
        "ok": maintenance_ok,
        "enabled": bool(config.enabled),
        "status": (
            "maintenance_failed"
            if not maintenance_ok
            else ("degraded" if degraded else "ok")
        ),
        "execution_ok": True,
        "maintenance_ok": maintenance_ok,
        "maintenance_status": "ok" if maintenance_ok else "failed",
        "run_id": primary_run_id,
        "now_ms": int(now_ms),
        "resumed_target_set": bool(resumed_target_set),
        "selector": dict(selector) if selector is not None else None,
        "target_mode": states[0].target_set.mode if states else "displayed",
        "targets": targets,
        "backlog": backlog,
        "job_completion": job_completion,
        "stale_coverage": stale_coverage,
        "evidence_coverage": stale_coverage,
        "provider_states": provider_list,
        "provider_health": {
            item.get("provider"): item.get("status") for item in provider_list
        },
        "waits": list(providers.get("waits", [])),
        "provider_pauses": list(providers.get("pauses", [])),
        "expiry": dict(expiry),
        "cleanup": dict(cleanup),
        "run": run_summary,
        "runs": [
            {"run_id": state.run_id, "work_count": len(state.items)}
            for state in states
        ],
        "errors": [redact_text(error, config._secrets) for error in errors],
        "credentials": {
            "semantic_scholar_configured": bool(
                config.semantic_config.api_key
            ),
            "github_configured": bool(config.github_config.token),
        },
    }


__all__ = [
    "build_report",
    "provider_snapshot",
    "redact_text",
]
