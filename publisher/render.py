"""Shared guarded date renderer for summary and locale-neutral evidence bytes."""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

from publisher.selection import SelectionContext, select_displayed_records
from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.projection import (
    _parse_preserved_rows,
    project_date_evidence,
)
from storage.db import read_tx
from storage.schema import dumps_json_strict, is_valid_date_str

EVIDENCE_FILENAME_SUFFIX = "_AI_enhanced_Evidence.json"
_EVIDENCE_FILENAME_RE = re.compile(
    r"\A(?P<date>\d{4}-\d{2}-\d{2})_AI_enhanced_Evidence\.json\Z"
)


def evidence_filename_for_date(paper_date: str) -> str:
    if not isinstance(paper_date, str) or not is_valid_date_str(paper_date):
        raise ValueError(f"invalid paper date: {paper_date!r}")
    return f"{paper_date}{EVIDENCE_FILENAME_SUFFIX}"


def parse_evidence_filename(filename: str) -> str | None:
    match = _EVIDENCE_FILENAME_RE.match(str(filename))
    if match is None or not is_valid_date_str(match.group("date")):
        return None
    return match.group("date")


def _preserved_locale(path: Path) -> str:
    name = Path(path).name
    if name.endswith("_AI_enhanced_English.jsonl"):
        return "English"
    return "Chinese"


def preserved_membership_from_paths(paths: list[Path]) -> dict[str, Any]:
    papers: dict[str, dict[str, list[int]]] = {}
    for path in paths:
        locale = _preserved_locale(path)
        for row in _parse_preserved_rows(locale, path):
            base = str(row["arxiv_id"])
            entry = papers.setdefault(
                base, {"displayed_versions": [], "preserved_versions": []}
            )
            explicit = row.get("explicit_version")
            if explicit is not None and row.get("version_conflict_reason") is None:
                versions = set(entry["preserved_versions"])
                versions.add(int(explicit))
                entry["preserved_versions"] = sorted(versions)
    return {"papers": papers}


def merge_membership_sources(
    displayed_rows: list[Mapping[str, Any]],
    preserved_paths: list[Path],
) -> dict[str, Any]:
    papers: dict[str, dict[str, list[int]]] = {}
    for row in displayed_rows:
        base = str(row["arxiv_id"])
        version = int(row["version"])
        entry = papers.setdefault(
            base, {"displayed_versions": [], "preserved_versions": []}
        )
        versions = set(entry["displayed_versions"])
        versions.add(version)
        entry["displayed_versions"] = sorted(versions)
    preserved = preserved_membership_from_paths(preserved_paths)
    for base, entry in preserved["papers"].items():
        target = papers.setdefault(
            base, {"displayed_versions": [], "preserved_versions": []}
        )
        target["preserved_versions"] = sorted(
            set(target["preserved_versions"]) | set(entry["preserved_versions"])
        )
    return {"papers": papers}


def membership_from_evidence(evidence: Mapping[str, Any]) -> dict[str, Any]:
    papers: dict[str, dict[str, list[int]]] = {}
    for base, member in evidence.get("members", {}).items():
        displayed: set[int] = set()
        preserved: set[int] = set()
        any_member = False
        for descriptor in member.get("locale_rows", []):
            if not isinstance(descriptor, Mapping):
                continue
            any_member = True
            version = descriptor.get("version")
            if descriptor.get("source") == "db_published":
                if isinstance(version, int) and not isinstance(version, bool):
                    displayed.add(int(version))
            elif descriptor.get("source") == "preserved_snapshot":
                if isinstance(version, int) and not isinstance(version, bool):
                    preserved.add(int(version))
        if any_member:
            papers[str(base)] = {
                "displayed_versions": sorted(displayed),
                "preserved_versions": sorted(preserved),
            }
    return {"papers": papers}



def legacy_manifest_membership(
    preserved_zh: list[str],
    preserved_en: list[str],
    data_dir: Path,
    *,
    preserved_en_snapshot_names: set[str] | None = None,
) -> dict[str, Any]:
    """Build candidate membership for every summary listed in the legacy manifest."""
    dates: dict[str, dict[str, dict[str, set[int]]]] = {}
    snapshot_en = preserved_en_snapshot_names or set()

    def add_row(date_str: str, row: Mapping[str, Any], *, displayed: bool) -> None:
        base = str(row["arxiv_id"])
        papers = dates.setdefault(date_str, {})
        entry = papers.setdefault(
            base, {"displayed_versions": set(), "preserved_versions": set()}
        )
        explicit = row.get("explicit_version")
        if (
            isinstance(explicit, int)
            and not isinstance(explicit, bool)
            and row.get("version_conflict_reason") is None
        ):
            if displayed:
                entry["displayed_versions"].add(int(explicit))
            else:
                entry["preserved_versions"].add(int(explicit))

    for name in preserved_zh:
        path = Path(data_dir) / name
        date_str = path.name[:10]
        if not is_valid_date_str(date_str):
            continue
        for row in _parse_preserved_rows("Chinese", path):
            add_row(date_str, row, displayed=False)
    for name in preserved_en:
        path = Path(data_dir) / name
        date_str = path.name[:10]
        if not is_valid_date_str(date_str):
            continue
        for row in _parse_preserved_rows("English", path):
            add_row(
                date_str,
                row,
                displayed=name not in snapshot_en,
            )
    out: dict[str, Any] = {}
    for date_str, papers in dates.items():
        out[date_str] = {
            "papers": {
                base: {
                    "displayed_versions": sorted(entry["displayed_versions"]),
                    "preserved_versions": sorted(entry["preserved_versions"]),
                }
                for base, entry in papers.items()
            }
        }
    return out


def membership_covers_rows(
    membership: Mapping[str, Any],
    *,
    paper_date: str,
    rows: list[Mapping[str, Any]],
    preserved_paths: list[Path],
) -> bool:
    """Check every selected row version and preserved explicit version is indexed."""
    entry = membership.get(paper_date)
    if entry is None:
        if rows or preserved_paths:
            return False
        return True
    papers = entry.get("papers", {})
    for row in rows:
        base = str(row["arxiv_id"])
        version = int(row["version"])
        paper = papers.get(base)
        if paper is None or version not in paper.get("displayed_versions", ()):
            return False
    for path in preserved_paths:
        for preserved in _parse_preserved_rows(_preserved_locale(path), path):
            base = str(preserved["arxiv_id"])
            paper = papers.get(base)
            if paper is None:
                return False
            explicit = preserved.get("explicit_version")
            if (
                explicit is not None
                and preserved.get("version_conflict_reason") is None
                and int(explicit) not in paper.get("preserved_versions", ())
            ):
                return False
    return True


@dataclass(frozen=True)
class RenderedDate:
    paper_date: str
    rows: tuple[dict[str, Any], ...]
    rows_written: int
    summary_bytes: bytes
    evidence_bytes: bytes
    evidence: dict[str, Any]
    membership: dict[str, Any]
    summary_filename: str
    evidence_filename: str
    should_write_summary: bool
    should_write_evidence: bool


def _strip_legacy_citations(value: Any) -> None:
    """Remove legacy citation fields from publication evidence recursively."""
    if isinstance(value, dict):
        for key in ("citations", "citation_key", "citation_count"):
            value.pop(key, None)
        for child in value.values():
            _strip_legacy_citations(child)
    elif isinstance(value, list):
        for child in value:
            _strip_legacy_citations(child)


def render_date_publication(
    conn: sqlite3.Connection,
    *,
    paper_date: str,
    selection_context: SelectionContext,
    preserved_paths: list[Path] | tuple[Path, ...] = (),
    as_of_ms: int,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    rows: list[dict[str, Any]] | None = None,
    formatter: Callable[..., dict[str, Any]] | None = None,
) -> RenderedDate:
    """Render one date's summary rows and locale-neutral evidence from one snapshot."""
    if not isinstance(paper_date, str) or not is_valid_date_str(paper_date):
        raise ValueError(f"invalid paper date: {paper_date!r}")
    paths = [Path(path) for path in preserved_paths]
    if formatter is None:
        from publisher.publisher import format_jsonl_record as formatter

    def build() -> RenderedDate:
        selected_rows = (
            list(rows)
            if rows is not None
            else select_displayed_records(
                conn, selection_context, paper_date=paper_date
            )
        )
        evidence = project_date_evidence(
            conn,
            paper_date,
            selection_context=selection_context,
            preserved_files=paths,
            now_ms=int(as_of_ms),
            policy=policy,
            displayed_rows=selected_rows,
        )
        _strip_legacy_citations(evidence)
        summary_lines: list[str] = []
        for row in selected_rows:
            curated_payload = (
                row.get("_curated_payload") if isinstance(row, Mapping) else None
            )
            if curated_payload is not None:
                record = formatter(
                    row, evidence=evidence, curated_payload=curated_payload
                )
            else:
                record = formatter(row, evidence=evidence)
            summary_lines.append(dumps_json_strict(record) + "\n")
        summary_bytes = "".join(summary_lines).encode("utf-8")
        evidence_bytes = (dumps_json_strict(evidence) + "\n").encode("utf-8")
        membership = membership_from_evidence(evidence)
        should_write_summary = bool(selected_rows)
        should_write_evidence = bool(
            evidence.get("members") or paths
        )
        return RenderedDate(
            paper_date=paper_date,
            rows=tuple(selected_rows),
            rows_written=len(selected_rows),
            summary_bytes=summary_bytes,
            evidence_bytes=evidence_bytes,
            evidence=evidence,
            membership=membership,
            summary_filename=f"{paper_date}_AI_enhanced_English.jsonl",
            evidence_filename=evidence_filename_for_date(paper_date),
            should_write_summary=should_write_summary,
            should_write_evidence=should_write_evidence,
        )

    if conn.in_transaction:
        return build()
    with read_tx(conn):
        return build()
