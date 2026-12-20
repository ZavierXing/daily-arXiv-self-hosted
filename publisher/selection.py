"""Read-only displayed-record selection and explicit target resolution."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, Sequence

from storage.config import (
    LEGACY_IMPORT_PROFILE,
    get_analysis_profile,
    get_publish_legacy_profiles,
)
from storage.db import read_tx

PUBLISH_DECISION_SET = frozenset({"INCLUDE", "UNCERTAIN", "EXCLUDE"})
_CATEGORY_RE = re.compile(r"\A[A-Za-z0-9-]+\.[A-Za-z0-9-]+\Z")


def publish_excluded_categories() -> tuple[str, ...]:
    raw = os.environ.get("PUBLISH_EXCLUDED_CATEGORIES", "")
    categories = tuple(
        dict.fromkeys(part.strip() for part in raw.split(",") if part.strip())
    )
    invalid = [category for category in categories if not _CATEGORY_RE.match(category)]
    if invalid:
        raise ValueError(
            "PUBLISH_EXCLUDED_CATEGORIES must be comma-separated arXiv categories, "
            f"got {raw!r}"
        )
    return categories


def publish_decisions() -> tuple[str, ...]:
    raw = os.environ.get("PUBLISH_DECISIONS", "INCLUDE,UNCERTAIN")
    decisions = tuple(
        dict.fromkeys(
            part.strip().upper() for part in raw.split(",") if part.strip()
        )
    )
    invalid = [decision for decision in decisions if decision not in PUBLISH_DECISION_SET]
    if not decisions or invalid:
        raise ValueError(
            "PUBLISH_DECISIONS must be a comma-separated subset of "
            f"{sorted(PUBLISH_DECISION_SET)}, got {raw!r}"
        )
    return decisions


def _validate_legacy_profiles(profiles: Sequence[str]) -> tuple[str, ...]:
    normalized = tuple(str(profile) for profile in profiles)
    if LEGACY_IMPORT_PROFILE in normalized:
        idx = normalized.index(LEGACY_IMPORT_PROFILE)
        if idx != len(normalized) - 1:
            raise ValueError(
                f"Invalid legacy profile priority {list(normalized)!r}: "
                f"{LEGACY_IMPORT_PROFILE!r} must be last"
            )
    return normalized


@dataclass(frozen=True)
class SelectionContext:
    current_profile: str
    legacy_profiles: tuple[str, ...]
    decisions: tuple[str, ...]
    excluded_categories: tuple[str, ...]

    def params(self, *, paper_date: str | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {
            "current_profile": self.current_profile,
            "legacy_profiles_json": json.dumps(list(self.legacy_profiles)),
        }
        if paper_date is not None:
            params["paper_date"] = paper_date
        return params


def resolve_selection_context(
    *,
    current_profile: str | None = None,
    legacy_profiles: Sequence[str] | None = None,
    decisions: Sequence[str] | None = None,
    excluded_categories: Sequence[str] | None = None,
) -> SelectionContext:
    resolved_current = (
        current_profile
        or os.environ.get("PUBLISH_PROFILE", "").strip()
        or get_analysis_profile()
    )
    if not isinstance(resolved_current, str) or not resolved_current.strip():
        raise ValueError("current profile must be a non-empty string")
    raw_legacy = (
        list(legacy_profiles)
        if legacy_profiles is not None
        else get_publish_legacy_profiles()
    )
    resolved_legacy = _validate_legacy_profiles(raw_legacy)
    if decisions is None:
        resolved_decisions = publish_decisions()
    else:
        resolved_decisions = tuple(
            dict.fromkeys(str(item).strip().upper() for item in decisions if str(item).strip())
        )
        if not resolved_decisions or any(
            item not in PUBLISH_DECISION_SET for item in resolved_decisions
        ):
            raise ValueError(
                f"Invalid publication decisions: {list(resolved_decisions)!r}"
            )
    if excluded_categories is None:
        resolved_excluded = publish_excluded_categories()
    else:
        resolved_excluded = tuple(
            dict.fromkeys(str(item).strip() for item in excluded_categories if str(item).strip())
        )
        invalid = [
            category
            for category in resolved_excluded
            if not _CATEGORY_RE.match(category)
        ]
        if invalid:
            raise ValueError(
                f"Invalid excluded publication categories: {list(resolved_excluded)!r}"
            )
    return SelectionContext(
        current_profile=resolved_current,
        legacy_profiles=resolved_legacy,
        decisions=resolved_decisions,
        excluded_categories=resolved_excluded,
    )


def build_appendix_c_sql(
    *,
    pushdown_date: bool = False,
    decision_filter: bool = True,
    decisions: tuple[str, ...] | None = None,
    excluded_categories: tuple[str, ...] | None = None,
    context: SelectionContext | None = None,
) -> str:
    """Return Appendix C selection SQL with optional indexed date pushdown in candidates."""
    if context is not None:
        if decisions is None:
            decisions = context.decisions
        if excluded_categories is None:
            excluded_categories = context.excluded_categories
    if decision_filter:
        chosen = decisions or publish_decisions()
        decision_clause = "\n  AND x.decision IN (" + ",".join(
            f"'{decision}'" for decision in chosen
        ) + ")"
    else:
        decision_clause = ""
    if pushdown_date:
        where_clause = (
            "WHERE p.paper_date = :paper_date\n"
            "      AND (\n"
            "          r.analysis_profile = :current_profile\n"
            "          OR r.analysis_profile IN (\n"
            "               SELECT value FROM json_each(:legacy_profiles_json)\n"
            "          )\n"
            "      )"
        )
    else:
        where_clause = (
            "WHERE (\n"
            "          r.analysis_profile = :current_profile\n"
            "          OR r.analysis_profile IN (\n"
            "               SELECT value FROM json_each(:legacy_profiles_json)\n"
            "          )\n"
            "      )"
        )
    excluded = (
        excluded_categories
        if excluded_categories is not None
        else publish_excluded_categories()
    )
    if excluded:
        where_clause += "\n      AND p.primary_category NOT IN (" + ",".join(
            f"'{category}'" for category in excluded
        ) + ")"
    return f"""
WITH candidates AS (
    SELECT
        r.arxiv_id,
        r.version,
        r.analysis_profile,
        r.decision,
        r.relevance,
        r.payload_json,
        r.updated_at,
        p.paper_date,
        p.categories_json,
        p.primary_category,
        p.abs_url AS abs,
        p.pdf_url AS pdf,
        CASE WHEN r.analysis_profile = :current_profile THEN 1 ELSE 0 END AS is_current,
        CASE
            WHEN r.analysis_profile = :current_profile THEN 0
            ELSE 1 + lp.key
        END AS profile_rank
    FROM papers p
    JOIN analysis_results r
      ON r.arxiv_id = p.arxiv_id
    LEFT JOIN json_each(:legacy_profiles_json) lp
           ON lp.value = r.analysis_profile
    {where_clause}
),
ranked AS (
    SELECT
        c.*,
        ROW_NUMBER() OVER (
            PARTITION BY c.arxiv_id
            ORDER BY
                c.is_current DESC,
                CASE WHEN c.is_current = 1 THEN c.version END DESC,
                CASE WHEN c.is_current = 0 THEN c.version END DESC,
                c.profile_rank ASC,
                c.updated_at DESC,
                c.analysis_profile ASC
        ) AS rn
    FROM candidates c
)
SELECT
    x.arxiv_id,
    x.paper_date,
    pv.version,
    pv.title,
    pv.summary,
    pv.authors_json,
    x.categories_json,
    x.primary_category,
    x.abs,
    x.pdf,
    x.payload_json,
    x.decision,
    x.relevance,
    x.relevance,
    x.analysis_profile,
    x.updated_at
FROM ranked x
JOIN paper_versions pv
  ON pv.arxiv_id = x.arxiv_id
 AND pv.version = x.version
WHERE x.rn = 1{decision_clause}
ORDER BY x.paper_date, x.relevance DESC, x.arxiv_id
"""


def iter_displayed_records(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    paper_date: str | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield the displayed records using the shared read-only selection query."""
    sql = build_appendix_c_sql(
        pushdown_date=paper_date is not None,
        decision_filter=True,
        decisions=context.decisions,
        excluded_categories=context.excluded_categories,
        context=context,
    )
    cursor = conn.execute(sql, context.params(paper_date=paper_date))
    for row in cursor:
        yield dict(row)


def select_displayed_records(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    paper_date: str | None = None,
) -> list[dict[str, Any]]:
    return list(iter_displayed_records(conn, context, paper_date=paper_date))


def iter_pre_gate_evidence_records(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    paper_date: str | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield latest retained paper versions for pre-gate evidence collection."""
    if not isinstance(context, SelectionContext):
        raise ValueError("context must be a SelectionContext")
    if paper_date is not None and not isinstance(paper_date, str):
        raise ValueError("paper_date must be a string or None")
    params: dict[str, Any] = {}
    where: list[str] = []
    if paper_date is not None:
        where.append("p.paper_date = :paper_date")
        params["paper_date"] = paper_date
    if context.excluded_categories:
        placeholders: list[str] = []
        for index, category in enumerate(context.excluded_categories):
            key = f"excluded_{index}"
            placeholders.append(f":{key}")
            params[key] = category
        where.append(
            "p.primary_category NOT IN (" + ",".join(placeholders) + ")"
        )
    where_sql = ("WHERE " + " AND ".join(where) + "\n") if where else ""
    sql = f"""
SELECT
    p.arxiv_id,
    p.paper_date,
    pv.version,
    pv.title,
    pv.summary,
    pv.authors_json,
    p.categories_json,
    p.primary_category,
    p.abs_url AS abs,
    p.pdf_url AS pdf
FROM papers p
JOIN paper_versions pv
  ON pv.arxiv_id = p.arxiv_id
 AND pv.version = p.latest_version
{where_sql}ORDER BY p.paper_date ASC, p.arxiv_id ASC
"""
    cursor = conn.execute(sql, params)
    for row in cursor:
        yield dict(row)


def select_pre_gate_evidence_records(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    paper_date: str | None = None,
) -> list[dict[str, Any]]:
    return list(
        iter_pre_gate_evidence_records(
            conn, context, paper_date=paper_date
        )
    )


@dataclass(frozen=True)
class TargetResolution:
    outcome: str
    arxiv_id: str
    paper_exists: bool
    version_exists: bool
    paper_date: str | None
    requested_version: int | None
    displayed_version: int | None
    displayed_record: dict[str, Any] | None
    arxiv_version: int | None
    arxiv_outcome: str | None
    paper_scoped: bool
    version_scoped: bool


def _retained_paper(
    conn: sqlite3.Connection, arxiv_id: str
) -> dict[str, Any] | None:
    row = conn.execute(
        """SELECT arxiv_id, paper_date, latest_version
           FROM papers WHERE arxiv_id=?""",
        (arxiv_id,),
    ).fetchone()
    return dict(row) if row is not None else None


def _displayed_record_for_paper(
    conn: sqlite3.Connection,
    context: SelectionContext,
    arxiv_id: str,
    *,
    paper_date: str | None,
) -> dict[str, Any] | None:
    if paper_date is not None:
        for record in iter_displayed_records(
            conn, context, paper_date=paper_date
        ):
            if record["arxiv_id"] == arxiv_id:
                return record
        return None
    # Restrict the shared selection to the requested retained date when available.
    return next(
        (
            record
            for record in iter_displayed_records(conn, context)
            if record["arxiv_id"] == arxiv_id
        ),
        None,
    )


def _resolution_for_displayed(
    *,
    arxiv_id: str,
    paper_date: str | None,
    record: dict[str, Any],
    requested_version: int | None,
) -> TargetResolution:
    displayed_version = int(record["version"])
    arxiv_version = displayed_version if displayed_version > 0 else None
    return TargetResolution(
        outcome="displayed",
        arxiv_id=arxiv_id,
        paper_exists=True,
        version_exists=True,
        paper_date=record["paper_date"],
        requested_version=requested_version,
        displayed_version=displayed_version,
        displayed_record=record,
        arxiv_version=arxiv_version,
        arxiv_outcome=(
            "resolved" if arxiv_version is not None else "no_arxiv_version"
        ),
        paper_scoped=True,
        version_scoped=arxiv_version is not None,
    )


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Use one read snapshot across retention, version, and display checks."""
    if conn.in_transaction:
        yield conn
        return
    with read_tx(conn):
        yield conn


def _resolve_paper_target_in_snapshot(
    conn: sqlite3.Connection,
    arxiv_id: str,
    context: SelectionContext,
) -> TargetResolution:
    paper = _retained_paper(conn, arxiv_id)
    if paper is None:
        return TargetResolution(
            outcome="missing_paper",
            arxiv_id=arxiv_id,
            paper_exists=False,
            version_exists=False,
            paper_date=None,
            requested_version=None,
            displayed_version=None,
            displayed_record=None,
            arxiv_version=None,
            arxiv_outcome=None,
            paper_scoped=False,
            version_scoped=False,
        )
    record = _displayed_record_for_paper(
        conn, context, arxiv_id, paper_date=paper["paper_date"]
    )
    if record is not None:
        return _resolution_for_displayed(
            arxiv_id=arxiv_id,
            paper_date=paper["paper_date"],
            record=record,
            requested_version=None,
        )
    return TargetResolution(
        outcome="no_display_record",
        arxiv_id=arxiv_id,
        paper_exists=True,
        version_exists=False,
        paper_date=paper["paper_date"],
        requested_version=None,
        displayed_version=None,
        displayed_record=None,
        arxiv_version=None,
        arxiv_outcome=None,
        paper_scoped=True,
        version_scoped=False,
    )


def resolve_paper_target(
    conn: sqlite3.Connection,
    arxiv_id: str,
    context: SelectionContext,
) -> TargetResolution:
    """Resolve an explicit retained paper id from one consistent read snapshot."""
    with _read_snapshot(conn):
        return _resolve_paper_target_in_snapshot(conn, arxiv_id, context)


def _resolve_version_target_in_snapshot(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    context: SelectionContext,
) -> TargetResolution:
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise ValueError(f"version must be a non-negative integer, got {version!r}")
    paper = _retained_paper(conn, arxiv_id)
    if paper is None:
        return TargetResolution(
            outcome="missing_paper",
            arxiv_id=arxiv_id,
            paper_exists=False,
            version_exists=False,
            paper_date=None,
            requested_version=version,
            displayed_version=None,
            displayed_record=None,
            arxiv_version=None,
            arxiv_outcome=None,
            paper_scoped=False,
            version_scoped=False,
        )
    retained_version = conn.execute(
        """SELECT version FROM paper_versions
           WHERE arxiv_id=? AND version=?""",
        (arxiv_id, version),
    ).fetchone()
    if retained_version is None:
        return TargetResolution(
            outcome="missing_version",
            arxiv_id=arxiv_id,
            paper_exists=True,
            version_exists=False,
            paper_date=paper["paper_date"],
            requested_version=version,
            displayed_version=None,
            displayed_record=None,
            arxiv_version=None,
            arxiv_outcome=None,
            paper_scoped=False,
            version_scoped=False,
        )
    record = _displayed_record_for_paper(
        conn, context, arxiv_id, paper_date=paper["paper_date"]
    )
    displayed_version = int(record["version"]) if record is not None else None
    if record is not None and displayed_version == version:
        return _resolution_for_displayed(
            arxiv_id=arxiv_id,
            paper_date=paper["paper_date"],
            record=record,
            requested_version=version,
        )
    arxiv_version = version if version > 0 else None
    return TargetResolution(
        outcome="stored_not_displayed",
        arxiv_id=arxiv_id,
        paper_exists=True,
        version_exists=True,
        paper_date=paper["paper_date"],
        requested_version=version,
        displayed_version=displayed_version,
        displayed_record=None,
        arxiv_version=arxiv_version,
        arxiv_outcome=(
            "resolved" if arxiv_version is not None else "no_arxiv_version"
        ),
        paper_scoped=True,
        version_scoped=arxiv_version is not None,
    )


def resolve_version_target(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    context: SelectionContext,
) -> TargetResolution:
    """Resolve an explicit retained paper version from one consistent read snapshot."""
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise ValueError(f"version must be a non-negative integer, got {version!r}")
    with _read_snapshot(conn):
        return _resolve_version_target_in_snapshot(conn, arxiv_id, version, context)


def resolve_target(
    conn: sqlite3.Connection,
    arxiv_id: str,
    context: SelectionContext,
    *,
    version: int | None = None,
) -> TargetResolution:
    if version is None:
        return resolve_paper_target(conn, arxiv_id, context)
    return resolve_version_target(conn, arxiv_id, version, context)
