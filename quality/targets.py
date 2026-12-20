"""Resumable, bounded quality target selection persisted in v5 schema_meta rows."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, Mapping, Sequence

from publisher.selection import (
    SelectionContext,
    iter_displayed_records,
    iter_pre_gate_evidence_records,
    resolve_target,
)
from quality.models import MAX_ARXIV_ID_LENGTH, MAX_ARXIV_VERSION_DIGITS
from quality.outcomes import parse_provider_arxiv_id
from storage.db import read_tx, write_tx
from storage.schema import (
    dumps_json_strict,
    is_valid_date_str,
    parse_json_strict,
)

TARGET_SET_NAMESPACE = "quality_target_set_v1"
TARGET_SET_META_KEY = f"{TARGET_SET_NAMESPACE}:meta"
TARGET_SET_RECORD_PREFIX = f"{TARGET_SET_NAMESPACE}:target:"
TARGET_SET_FORMAT_VERSION = 1
MAX_TARGET_SET_SIZE = 200

TARGET_SOURCE_DISPLAYED = "displayed"
TARGET_SOURCE_EXPLICIT_PAPER = "explicit_paper"
TARGET_SOURCE_EXPLICIT_VERSION = "explicit_version"
TARGET_SOURCE_PRE_GATE = "pre_gate"
TARGET_POLICY_DISPLAYED = "displayed"
TARGET_POLICY_PRE_GATE = "pre_gate"
TARGET_POLICIES = frozenset({TARGET_POLICY_DISPLAYED, TARGET_POLICY_PRE_GATE})
TARGET_MODES = frozenset({"displayed", "explicit", "pre_gate"})
TARGET_SOURCES = frozenset(
    {
        TARGET_SOURCE_DISPLAYED,
        TARGET_SOURCE_EXPLICIT_PAPER,
        TARGET_SOURCE_EXPLICIT_VERSION,
        TARGET_SOURCE_PRE_GATE,
    }
)

TARGET_OUTCOMES = frozenset(
    {
        "displayed",
        "pre_gate",
        "no_display_record",
        "stored_not_displayed",
        "missing_paper",
        "missing_version",
    }
)
TARGET_REASONS = frozenset(TARGET_OUTCOMES | {"no_arxiv_version"})
TARGET_JOB_CITATION = "citation"
TARGET_JOB_VERSION = "version"
TARGET_JOB_KINDS = frozenset({TARGET_JOB_CITATION, TARGET_JOB_VERSION})

_RECORD_FIELDS = frozenset(
    {
        "position",
        "source",
        "arxiv_id",
        "requested_version",
        "paper_date",
        "displayed_version",
        "arxiv_version",
        "outcome",
        "reason",
        "arxiv_outcome",
        "paper_exists",
        "version_exists",
        "paper_scoped",
        "version_scoped",
        "job_kinds",
    }
)


class TargetSetError(ValueError):
    """Raised for invalid target requests or corrupt persisted target rows."""


class TargetSetLimitError(TargetSetError):
    """Raised when a target request or selection exceeds the bounded run size."""


@dataclass(frozen=True)
class TargetRequest:
    arxiv_id: str
    version: int | None = None


@dataclass(frozen=True)
class TargetRecord:
    position: int
    source: str
    arxiv_id: str
    requested_version: int | None
    paper_date: str | None
    displayed_version: int | None
    arxiv_version: int | None
    outcome: str
    reason: str
    arxiv_outcome: str | None
    paper_exists: bool
    version_exists: bool
    paper_scoped: bool
    version_scoped: bool
    job_kinds: tuple[str, ...]


@dataclass(frozen=True)
class TargetSet:
    mode: str
    targets: tuple[TargetRecord, ...]


def _validate_max_targets(max_targets: int) -> int:
    if (
        isinstance(max_targets, bool)
        or not isinstance(max_targets, int)
        or max_targets <= 0
        or max_targets > MAX_TARGET_SET_SIZE
    ):
        raise TargetSetError(
            f"max_targets must be an integer in 1..{MAX_TARGET_SET_SIZE}"
        )
    return int(max_targets)


def _validate_version_value(
    value: Any, *, field_name: str, minimum: int
) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value < minimum
        or value >= 10**MAX_ARXIV_VERSION_DIGITS
    ):
        raise TargetSetError(f"invalid {field_name}: {value!r}")
    return int(value)


def _canonical_base_id(raw: Any) -> str:
    if not isinstance(raw, str):
        raise TargetSetError("target arXiv identifier must be a string")
    parsed = parse_provider_arxiv_id(raw)
    if parsed is None or parsed[2]:
        raise TargetSetError(f"invalid base arXiv identifier: {raw!r}")
    base = parsed[0]
    if len(base) > MAX_ARXIV_ID_LENGTH:
        raise TargetSetError(f"invalid base arXiv identifier: {raw!r}")
    return base


def _parse_target_string(raw: str) -> TargetRequest:
    text = raw.strip()
    if not text:
        raise TargetSetError("target request must be non-empty")
    if "@" in text:
        if text.count("@") != 1:
            raise TargetSetError(f"invalid target request: {raw!r}")
        raw_id, raw_version = text.split("@", 1)
        if not raw_version or not raw_version.isascii() or not raw_version.isdigit():
            raise TargetSetError(f"invalid target version: {raw!r}")
        if len(raw_version) > MAX_ARXIV_VERSION_DIGITS:
            raise TargetSetError(f"invalid target version: {raw!r}")
        version = _validate_version_value(
            int(raw_version), field_name="target version", minimum=0
        )
        return TargetRequest(arxiv_id=_canonical_base_id(raw_id), version=version)
    return TargetRequest(arxiv_id=_canonical_base_id(text), version=None)


def _normalize_target_request(item: Any) -> TargetRequest:
    if isinstance(item, TargetRequest):
        base = _canonical_base_id(item.arxiv_id)
        version = (
            None
            if item.version is None
            else _validate_version_value(
                item.version, field_name="target version", minimum=0
            )
        )
        return TargetRequest(arxiv_id=base, version=version)
    if isinstance(item, str):
        return _parse_target_string(item)
    if isinstance(item, (tuple, list)):
        if len(item) != 2:
            raise TargetSetError("target tuple/list must be (arxiv_id, version)")
        raw_id, raw_version = item
        version = (
            None
            if raw_version is None
            else _validate_version_value(
                raw_version, field_name="target version", minimum=0
            )
        )
        return TargetRequest(arxiv_id=_canonical_base_id(raw_id), version=version)
    if isinstance(item, Mapping):
        raw_id = item.get("arxiv_id")
        raw_version = item.get("version")
        if raw_version is None and "version" in item and item["version"] is not None:
            raise TargetSetError("invalid target version")
        version = (
            None
            if raw_version is None
            else _validate_version_value(
                raw_version, field_name="target version", minimum=0
            )
        )
        return TargetRequest(arxiv_id=_canonical_base_id(raw_id), version=version)
    raise TargetSetError(f"unsupported target request: {item!r}")


def _normalize_explicit_targets(
    targets: Sequence[Any], *, max_targets: int
) -> tuple[TargetRequest, ...]:
    if isinstance(targets, (bytes, bytearray)):
        raise TargetSetError("explicit targets must be a sequence of target requests")
    if isinstance(targets, str):
        items_iter: Any = iter((targets,))
        declared_len: int | None = 1
    else:
        try:
            declared_len = len(targets)  # type: ignore[arg-type]
        except TypeError:
            declared_len = None
        if declared_len is not None:
            if isinstance(declared_len, bool) or not isinstance(declared_len, int):
                raise TargetSetError("invalid explicit target sequence length")
            if declared_len > max_targets:
                raise TargetSetLimitError(
                    f"target request count {declared_len} exceeds {max_targets}"
                )
        try:
            items_iter = iter(targets)  # type: ignore[arg-type]
        except TypeError as exc:
            raise TargetSetError("explicit targets must be a sequence") from exc
    normalized: list[TargetRequest] = []
    seen: set[tuple[str, int | None]] = set()
    for item in items_iter:
        if len(normalized) >= max_targets:
            raise TargetSetLimitError(
                f"target request count exceeds {max_targets}"
            )
        request = _normalize_target_request(item)
        key = (request.arxiv_id, request.version)
        if key in seen:
            raise TargetSetError(
                f"duplicate target request: {request.arxiv_id}"
                + (
                    "" if request.version is None else f"@{request.version}"
                )
            )
        seen.add(key)
        normalized.append(request)
    if not normalized:
        raise TargetSetError("explicit targets must contain at least one target")
    return tuple(normalized)


def _job_kinds(*, paper_scoped: bool, version_scoped: bool) -> tuple[str, ...]:
    del paper_scoped
    jobs: list[str] = []
    if version_scoped:
        jobs.append(TARGET_JOB_VERSION)
    return tuple(jobs)


def _reason_for(outcome: str, arxiv_outcome: str | None) -> str:
    if arxiv_outcome == "no_arxiv_version":
        return "no_arxiv_version"
    return outcome


def _displayed_target(position: int, record: Mapping[str, Any]) -> TargetRecord:
    displayed_version = _validate_version_value(
        int(record["version"]), field_name="displayed_version", minimum=0
    )
    arxiv_version = displayed_version if displayed_version > 0 else None
    arxiv_outcome = (
        "resolved" if arxiv_version is not None else "no_arxiv_version"
    )
    paper_scoped = True
    version_scoped = arxiv_version is not None
    return TargetRecord(
        position=position,
        source=TARGET_SOURCE_DISPLAYED,
        arxiv_id=str(record["arxiv_id"]),
        requested_version=None,
        paper_date=record.get("paper_date"),
        displayed_version=displayed_version,
        arxiv_version=arxiv_version,
        outcome="displayed",
        reason=_reason_for("displayed", arxiv_outcome),
        arxiv_outcome=arxiv_outcome,
        paper_exists=True,
        version_exists=True,
        paper_scoped=paper_scoped,
        version_scoped=version_scoped,
        job_kinds=_job_kinds(
            paper_scoped=paper_scoped, version_scoped=version_scoped
        ),
    )


def _pre_gate_target(position: int, record: Mapping[str, Any]) -> TargetRecord:
    version = _validate_version_value(
        int(record["version"]), field_name="version", minimum=0
    )
    arxiv_version = version if version > 0 else None
    arxiv_outcome = "resolved" if arxiv_version is not None else "no_arxiv_version"
    return TargetRecord(
        position=position,
        source=TARGET_SOURCE_PRE_GATE,
        arxiv_id=str(record["arxiv_id"]),
        requested_version=None,
        paper_date=record.get("paper_date"),
        displayed_version=None,
        arxiv_version=arxiv_version,
        outcome="pre_gate",
        reason=_reason_for("pre_gate", arxiv_outcome),
        arxiv_outcome=arxiv_outcome,
        paper_exists=True,
        version_exists=True,
        paper_scoped=True,
        version_scoped=arxiv_version is not None,
        job_kinds=_job_kinds(
            paper_scoped=True,
            version_scoped=arxiv_version is not None,
        ),
    )


def _explicit_target(
    position: int, request: TargetRequest, resolution: Any
) -> TargetRecord:
    source = (
        TARGET_SOURCE_EXPLICIT_VERSION
        if request.version is not None
        else TARGET_SOURCE_EXPLICIT_PAPER
    )
    reason = _reason_for(str(resolution.outcome), resolution.arxiv_outcome)
    return TargetRecord(
        position=position,
        source=source,
        arxiv_id=str(resolution.arxiv_id),
        requested_version=request.version,
        paper_date=resolution.paper_date,
        displayed_version=resolution.displayed_version,
        arxiv_version=resolution.arxiv_version,
        outcome=str(resolution.outcome),
        reason=reason,
        arxiv_outcome=resolution.arxiv_outcome,
        paper_exists=bool(resolution.paper_exists),
        version_exists=bool(resolution.version_exists),
        paper_scoped=bool(resolution.paper_scoped),
        version_scoped=bool(resolution.version_scoped),
        job_kinds=_job_kinds(
            paper_scoped=bool(resolution.paper_scoped),
            version_scoped=bool(resolution.version_scoped),
        ),
    )


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    with read_tx(conn):
        yield conn


@contextmanager
def _atomic_write(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    with write_tx(conn):
        yield conn


def build_displayed_target_set(
    records: Sequence[Mapping[str, Any]],
) -> TargetSet:
    """Build a displayed target set from ordered displayed-record mappings."""
    records_list = list(records)
    if len(records_list) > MAX_TARGET_SET_SIZE:
        raise TargetSetLimitError(
            f"displayed selection exceeds {MAX_TARGET_SET_SIZE} targets"
        )
    return TargetSet(
        mode="displayed",
        targets=tuple(
            _displayed_target(position, record)
            for position, record in enumerate(records_list)
        ),
    )


def build_pre_gate_target_set(
    records: Sequence[Mapping[str, Any]],
) -> TargetSet:
    """Build a pre-gate target set from ordered retained-record mappings."""
    records_list = list(records)
    if len(records_list) > MAX_TARGET_SET_SIZE:
        raise TargetSetLimitError(
            f"pre_gate selection exceeds {MAX_TARGET_SET_SIZE} targets"
        )
    return TargetSet(
        mode="pre_gate",
        targets=tuple(
            _pre_gate_target(position, record)
            for position, record in enumerate(records_list)
        ),
    )


def build_target_set(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    targets: Sequence[Any] | None = None,
    paper_date: str | None = None,
    max_targets: int = MAX_TARGET_SET_SIZE,
    policy: str = TARGET_POLICY_DISPLAYED,
) -> TargetSet:
    """Resolve one ordered bounded target set from the shared publisher contract."""
    limit = _validate_max_targets(max_targets)
    if policy not in TARGET_POLICIES:
        raise TargetSetError(f"invalid target policy: {policy!r}")
    if not isinstance(context, SelectionContext):
        raise TargetSetError("context must be a SelectionContext")
    if paper_date is not None:
        if not isinstance(paper_date, str) or not is_valid_date_str(paper_date):
            raise TargetSetError(f"invalid paper_date: {paper_date!r}")
        if targets is not None:
            raise TargetSetError("paper_date is only valid for the displayed selector")
    if targets is not None and policy != TARGET_POLICY_DISPLAYED:
        raise TargetSetError(
            "policy is only valid when explicit targets are not supplied"
        )

    if targets is None:
        if policy == TARGET_POLICY_PRE_GATE:
            records = []
            with _read_snapshot(conn):
                for record in iter_pre_gate_evidence_records(
                    conn, context, paper_date=paper_date
                ):
                    if len(records) >= limit:
                        raise TargetSetLimitError(
                            f"pre_gate selection exceeds {limit} targets"
                        )
                    records.append(_pre_gate_target(len(records), record))
            if not records:
                return TargetSet(mode="pre_gate", targets=())
            return TargetSet(mode="pre_gate", targets=tuple(records))
        records = []
        with _read_snapshot(conn):
            for record in iter_displayed_records(
                conn, context, paper_date=paper_date
            ):
                if len(records) >= limit:
                    raise TargetSetLimitError(
                        f"displayed selection exceeds {limit} targets"
                    )
                records.append(_displayed_target(len(records), record))
        if not records:
            return TargetSet(mode="displayed", targets=())
        return TargetSet(mode="displayed", targets=tuple(records))

    requests = _normalize_explicit_targets(targets, max_targets=limit)
    records = []
    with _read_snapshot(conn):
        for position, request in enumerate(requests):
            resolution = resolve_target(
                conn,
                request.arxiv_id,
                context,
                version=request.version,
            )
            records.append(_explicit_target(position, request, resolution))
    return TargetSet(mode="explicit", targets=tuple(records))


def _record_to_dict(record: TargetRecord) -> dict[str, Any]:
    return {
        "position": record.position,
        "source": record.source,
        "arxiv_id": record.arxiv_id,
        "requested_version": record.requested_version,
        "paper_date": record.paper_date,
        "displayed_version": record.displayed_version,
        "arxiv_version": record.arxiv_version,
        "outcome": record.outcome,
        "reason": record.reason,
        "arxiv_outcome": record.arxiv_outcome,
        "paper_exists": record.paper_exists,
        "version_exists": record.version_exists,
        "paper_scoped": record.paper_scoped,
        "version_scoped": record.version_scoped,
        "job_kinds": list(record.job_kinds),
    }


def _validate_record_semantics(record: TargetRecord, *, mode: str) -> None:
    source = record.source
    outcome = record.outcome
    if mode == "displayed":
        if source != TARGET_SOURCE_DISPLAYED:
            raise TargetSetError("displayed target set contains non-displayed target")
    elif mode == "pre_gate":
        if source != TARGET_SOURCE_PRE_GATE:
            raise TargetSetError("pre_gate target set contains non-pre_gate target")
    else:
        if source == TARGET_SOURCE_DISPLAYED:
            raise TargetSetError("explicit target set contains displayed target")
        if source == TARGET_SOURCE_PRE_GATE:
            raise TargetSetError("explicit target set contains pre_gate target")
    if source != TARGET_SOURCE_EXPLICIT_VERSION and record.requested_version is not None:
        raise TargetSetError("corrupt persisted target version request")
    if source == TARGET_SOURCE_EXPLICIT_VERSION and record.requested_version is None:
        raise TargetSetError("corrupt persisted target version request")

    if source == TARGET_SOURCE_DISPLAYED:
        if outcome != "displayed":
            raise TargetSetError("displayed target must have displayed outcome")
        if record.requested_version is not None:
            raise TargetSetError("displayed target cannot request a version")
        if not record.paper_exists or not record.version_exists:
            raise TargetSetError("displayed target must exist")
        if not record.paper_scoped:
            raise TargetSetError("displayed target must be paper-scoped")
        if record.displayed_version is None or record.paper_date is None:
            raise TargetSetError("displayed target missing identity/date")
        expected_version = (
            record.displayed_version if record.displayed_version > 0 else None
        )
    elif source == TARGET_SOURCE_PRE_GATE:
        if outcome != "pre_gate":
            raise TargetSetError("pre_gate target must have pre_gate outcome")
        if record.outcome == "pre_gate" and mode != "pre_gate":
            raise TargetSetError("pre_gate target outside pre_gate mode")
        if record.requested_version is not None or record.displayed_version is not None:
            raise TargetSetError("pre_gate target cannot request or display a version")
        if (
            not record.paper_exists
            or not record.version_exists
            or not record.paper_scoped
            or record.paper_date is None
        ):
            raise TargetSetError("invalid pre_gate target identity/date")
        expected_version = record.arxiv_version
    elif source == TARGET_SOURCE_EXPLICIT_PAPER:
        if outcome not in ("displayed", "no_display_record", "missing_paper"):
            raise TargetSetError("invalid explicit-paper target outcome")
        if outcome == "displayed":
            if (
                not record.paper_exists
                or not record.version_exists
                or not record.paper_scoped
                or record.displayed_version is None
                or record.paper_date is None
            ):
                raise TargetSetError("invalid displayed explicit-paper target")
            expected_version = (
                record.displayed_version if record.displayed_version > 0 else None
            )
        elif outcome == "no_display_record":
            if (
                not record.paper_exists
                or record.version_exists
                or not record.paper_scoped
                or record.displayed_version is not None
                or record.arxiv_version is not None
                or record.arxiv_outcome is not None
                or record.paper_date is None
            ):
                raise TargetSetError("invalid no_display_record target")
            expected_version = None
        else:
            if (
                record.paper_exists
                or record.version_exists
                or record.paper_scoped
                or record.displayed_version is not None
                or record.arxiv_version is not None
                or record.arxiv_outcome is not None
                or record.paper_date is not None
            ):
                raise TargetSetError("invalid missing_paper target")
            expected_version = None
    else:
        if outcome not in (
            "displayed",
            "stored_not_displayed",
            "missing_version",
            "missing_paper",
        ):
            raise TargetSetError("invalid explicit-version target outcome")
        if outcome == "displayed":
            if (
                not record.paper_exists
                or not record.version_exists
                or not record.paper_scoped
                or record.displayed_version is None
                or record.paper_date is None
                or record.displayed_version != record.requested_version
            ):
                raise TargetSetError("invalid displayed explicit-version target")
            expected_version = (
                record.displayed_version if record.displayed_version > 0 else None
            )
        elif outcome == "stored_not_displayed":
            if (
                not record.paper_exists
                or not record.version_exists
                or not record.paper_scoped
                or record.paper_date is None
                or (
                    record.displayed_version is not None
                    and record.displayed_version == record.requested_version
                )
            ):
                raise TargetSetError("invalid stored_not_displayed target")
            assert record.requested_version is not None
            expected_version = (
                record.requested_version if record.requested_version > 0 else None
            )
        elif outcome == "missing_version":
            if (
                not record.paper_exists
                or record.version_exists
                or record.paper_scoped
                or record.displayed_version is not None
                or record.arxiv_version is not None
                or record.arxiv_outcome is not None
                or record.paper_date is None
            ):
                raise TargetSetError("invalid missing_version target")
            expected_version = None
        else:
            if (
                record.paper_exists
                or record.version_exists
                or record.paper_scoped
                or record.displayed_version is not None
                or record.arxiv_version is not None
                or record.arxiv_outcome is not None
                or record.paper_date is not None
            ):
                raise TargetSetError("invalid missing_paper target")
            expected_version = None

    if record.arxiv_version != expected_version:
        raise TargetSetError("target arxiv_version contradicts resolved identity")
    expected_arxiv_outcome = (
        "resolved"
        if expected_version is not None
        else (
            "no_arxiv_version"
            if outcome in ("displayed", "stored_not_displayed", "pre_gate")
            else None
        )
    )
    if record.arxiv_outcome != expected_arxiv_outcome:
        raise TargetSetError("target arxiv_outcome contradicts resolved identity")
    expected_reason = (
        "no_arxiv_version" if expected_arxiv_outcome == "no_arxiv_version" else outcome
    )
    if record.reason != expected_reason:
        raise TargetSetError("target reason contradicts outcome")
    if record.version_scoped != (expected_version is not None):
        raise TargetSetError("target version scope contradicts resolved identity")
    if record.paper_scoped != (
        outcome in ("displayed", "pre_gate", "no_display_record", "stored_not_displayed")
    ):
        raise TargetSetError("target paper scope contradicts outcome")
    if record.version_scoped and not record.paper_scoped:
        raise TargetSetError("version-scoped target must be paper-scoped")
    expected_jobs = _job_kinds(
        paper_scoped=record.paper_scoped,
        version_scoped=record.version_scoped,
    )
    legacy_jobs = (
        ((TARGET_JOB_CITATION, TARGET_JOB_VERSION) if record.version_scoped else (TARGET_JOB_CITATION,))
        if record.paper_scoped
        else ()
    )
    if record.job_kinds != expected_jobs and record.job_kinds != legacy_jobs:
        raise TargetSetError("target job_kinds contradict scope")
    if not record.version_exists and outcome in (
        "displayed",
        "pre_gate",
        "stored_not_displayed",
    ):
        raise TargetSetError("target version existence contradicts outcome")
    if record.version_exists and outcome not in (
        "displayed",
        "pre_gate",
        "stored_not_displayed",
    ):
        raise TargetSetError("target version existence contradicts outcome")
    if record.paper_exists and outcome == "missing_paper":
        raise TargetSetError("target paper existence contradicts outcome")
    if not record.paper_exists and outcome != "missing_paper":
        raise TargetSetError("target paper existence contradicts outcome")


def _record_from_dict(
    raw: Any, *, position: int, mode: str
) -> TargetRecord:
    if not isinstance(raw, Mapping) or set(raw.keys()) != _RECORD_FIELDS:
        raise TargetSetError("corrupt persisted target record shape")
    if (
        isinstance(raw["position"], bool)
        or not isinstance(raw["position"], int)
        or raw["position"] != position
    ):
        raise TargetSetError("corrupt persisted target position")
    source = raw["source"]
    if not isinstance(source, str) or source not in TARGET_SOURCES:
        raise TargetSetError("corrupt persisted target source")
    arxiv_id = _canonical_base_id(raw["arxiv_id"])
    requested_version = raw["requested_version"]
    if requested_version is not None:
        requested_version = _validate_version_value(
            requested_version, field_name="requested_version", minimum=0
        )
    paper_date = raw["paper_date"]
    if paper_date is not None and (
        not isinstance(paper_date, str) or not is_valid_date_str(paper_date)
    ):
        raise TargetSetError("corrupt persisted target paper_date")
    displayed_version = raw["displayed_version"]
    if displayed_version is not None:
        displayed_version = _validate_version_value(
            displayed_version, field_name="displayed_version", minimum=0
        )
    arxiv_version = raw["arxiv_version"]
    if arxiv_version is not None:
        arxiv_version = _validate_version_value(
            arxiv_version, field_name="arxiv_version", minimum=1
        )
    outcome = raw["outcome"]
    reason = raw["reason"]
    arxiv_outcome = raw["arxiv_outcome"]
    if not isinstance(outcome, str) or outcome not in TARGET_OUTCOMES:
        raise TargetSetError("corrupt persisted target outcome")
    if not isinstance(reason, str) or reason not in TARGET_REASONS:
        raise TargetSetError("corrupt persisted target reason")
    if arxiv_outcome is not None and (
        not isinstance(arxiv_outcome, str)
        or arxiv_outcome not in ("resolved", "no_arxiv_version")
    ):
        raise TargetSetError("corrupt persisted target arxiv_outcome")
    booleans: dict[str, bool] = {}
    for field in (
        "paper_exists",
        "version_exists",
        "paper_scoped",
        "version_scoped",
    ):
        value = raw[field]
        if not isinstance(value, bool):
            raise TargetSetError(f"corrupt persisted target {field}")
        booleans[field] = value
    job_kinds_raw = raw["job_kinds"]
    if not isinstance(job_kinds_raw, list) or any(
        not isinstance(item, str) or item not in TARGET_JOB_KINDS
        for item in job_kinds_raw
    ):
        raise TargetSetError("corrupt persisted target job_kinds")
    job_kinds = tuple(job_kinds_raw)
    expected_jobs = _job_kinds(
        paper_scoped=booleans["paper_scoped"],
        version_scoped=booleans["version_scoped"],
    )
    legacy_jobs = (
        ((TARGET_JOB_CITATION, TARGET_JOB_VERSION) if booleans["version_scoped"] else (TARGET_JOB_CITATION,))
        if booleans["paper_scoped"]
        else ()
    )
    if (
        job_kinds not in (expected_jobs, legacy_jobs)
        or len(set(job_kinds)) != len(job_kinds)
    ):
        raise TargetSetError("corrupt persisted target job_kinds")
    record = TargetRecord(
        position=position,
        source=source,
        arxiv_id=arxiv_id,
        requested_version=requested_version,
        paper_date=paper_date,
        displayed_version=displayed_version,
        arxiv_version=arxiv_version,
        outcome=outcome,
        reason=reason,
        arxiv_outcome=arxiv_outcome,
        paper_exists=booleans["paper_exists"],
        version_exists=booleans["version_exists"],
        paper_scoped=booleans["paper_scoped"],
        version_scoped=booleans["version_scoped"],
        job_kinds=job_kinds,
    )
    _validate_record_semantics(record, mode=mode)
    return record


def _validated_target_set(
    target_set: TargetSet, *, max_targets: int
) -> TargetSet:
    if not isinstance(target_set, TargetSet):
        raise TargetSetError("target_set must be a TargetSet")
    if target_set.mode not in TARGET_MODES:
        raise TargetSetError("target set mode is unsupported")
    if not isinstance(target_set.targets, tuple):
        raise TargetSetError("target set targets must be a tuple")
    if len(target_set.targets) > max_targets:
        raise TargetSetLimitError(
            f"target set count {len(target_set.targets)} exceeds {max_targets}"
        )
    if target_set.mode == "explicit" and not target_set.targets:
        raise TargetSetError("explicit target set must contain at least one target")
    validated: list[TargetRecord] = []
    seen: set[tuple[str, int | None]] = set()
    for position, record in enumerate(target_set.targets):
        if not isinstance(record, TargetRecord):
            raise TargetSetError("target set contains invalid record")
        validated_record = _record_from_dict(
            _record_to_dict(record), position=position, mode=target_set.mode
        )
        key = (validated_record.arxiv_id, validated_record.requested_version)
        if key in seen:
            raise TargetSetError("target set contains duplicate ordered target")
        seen.add(key)
        validated.append(validated_record)
    return TargetSet(mode=target_set.mode, targets=tuple(validated))


def _record_key(position: int) -> str:
    return f"{TARGET_SET_RECORD_PREFIX}{position:06d}"


def persist_target_set(
    conn: sqlite3.Connection,
    target_set: TargetSet,
    *,
    max_targets: int = MAX_TARGET_SET_SIZE,
) -> TargetSet:
    """Atomically replace the persisted ordered target set in schema_meta rows."""
    limit = _validate_max_targets(max_targets)
    validated = _validated_target_set(target_set, max_targets=limit)
    meta = {
        "version": TARGET_SET_FORMAT_VERSION,
        "mode": validated.mode,
        "count": len(validated.targets),
    }
    namespace_prefix = f"{TARGET_SET_NAMESPACE}:"
    with _atomic_write(conn):
        conn.execute(
            "DELETE FROM schema_meta WHERE substr(key, 1, ?) = ?",
            (len(namespace_prefix), namespace_prefix),
        )
        conn.execute(
            "INSERT INTO schema_meta(key, value) VALUES (?, ?)",
            (TARGET_SET_META_KEY, dumps_json_strict(meta)),
        )
        for record in validated.targets:
            conn.execute(
                "INSERT INTO schema_meta(key, value) VALUES (?, ?)",
                (
                    _record_key(record.position),
                    dumps_json_strict(_record_to_dict(record)),
                ),
            )
    return validated


def create_target_set(
    conn: sqlite3.Connection,
    context: SelectionContext,
    *,
    targets: Sequence[Any] | None = None,
    paper_date: str | None = None,
    max_targets: int = MAX_TARGET_SET_SIZE,
    policy: str = TARGET_POLICY_DISPLAYED,
) -> TargetSet:
    """Build and atomically persist one ordered target set without core writes."""
    targets_built = build_target_set(
        conn,
        context,
        targets=targets,
        paper_date=paper_date,
        max_targets=max_targets,
        policy=policy,
    )
    return persist_target_set(conn, targets_built, max_targets=max_targets)


def load_target_set(conn: sqlite3.Connection) -> TargetSet | None:
    """Load and strictly validate the last persisted target set."""
    with _read_snapshot(conn):
        meta_row = conn.execute(
            "SELECT value FROM schema_meta WHERE key=?",
            (TARGET_SET_META_KEY,),
        ).fetchone()
        if meta_row is None:
            stray = conn.execute(
                "SELECT 1 FROM schema_meta WHERE substr(key, 1, ?) = ? LIMIT 1",
                (
                    len(TARGET_SET_RECORD_PREFIX),
                    TARGET_SET_RECORD_PREFIX,
                ),
            ).fetchone()
            if stray is not None:
                raise TargetSetError("target records exist without metadata")
            return None
        try:
            meta = parse_json_strict(str(meta_row["value"]))
        except Exception as exc:
            raise TargetSetError("corrupt persisted target metadata") from exc
        if not isinstance(meta, Mapping) or set(meta.keys()) != {
            "version",
            "mode",
            "count",
        }:
            raise TargetSetError("corrupt persisted target metadata")
        if meta["version"] != TARGET_SET_FORMAT_VERSION:
            raise TargetSetError("unsupported persisted target set version")
        mode = meta["mode"]
        if mode not in TARGET_MODES:
            raise TargetSetError("corrupt persisted target mode")
        count = meta["count"]
        if (
            isinstance(count, bool)
            or not isinstance(count, int)
            or count < 0
            or count > MAX_TARGET_SET_SIZE
        ):
            raise TargetSetError("corrupt persisted target count")
        if mode == "explicit" and count == 0:
            raise TargetSetError("corrupt persisted explicit target count")
        rows = conn.execute(
            """SELECT key, value FROM schema_meta
               WHERE substr(key, 1, ?) = ?
               ORDER BY key ASC""",
            (len(TARGET_SET_RECORD_PREFIX), TARGET_SET_RECORD_PREFIX),
        ).fetchall()
        if len(rows) != count:
            raise TargetSetError("persisted target row count mismatch")
        records: list[TargetRecord] = []
        seen: set[tuple[str, int | None]] = set()
        for position, row in enumerate(rows):
            if str(row["key"]) != _record_key(position):
                raise TargetSetError("persisted target positions are not contiguous")
            try:
                raw = parse_json_strict(str(row["value"]))
            except Exception as exc:
                raise TargetSetError("corrupt persisted target record") from exc
            record = _record_from_dict(raw, position=position, mode=mode)
            key = (record.arxiv_id, record.requested_version)
            if key in seen:
                raise TargetSetError("duplicate persisted ordered target")
            seen.add(key)
            records.append(record)
        return TargetSet(mode=mode, targets=tuple(records))


TARGET_SET_SNAPSHOT_VERSION = 1


def serialize_target_set(
    target_set: TargetSet,
    *,
    max_targets: int = MAX_TARGET_SET_SIZE,
) -> dict[str, Any]:
    """Return a strict JSON-ready copy of a validated ordered target set."""
    limit = _validate_max_targets(max_targets)
    validated = _validated_target_set(target_set, max_targets=limit)
    return {
        "format_version": TARGET_SET_SNAPSHOT_VERSION,
        "mode": validated.mode,
        "targets": [_record_to_dict(record) for record in validated.targets],
    }


def deserialize_target_set(
    raw: Any,
    *,
    max_targets: int = MAX_TARGET_SET_SIZE,
) -> TargetSet:
    """Validate and reconstruct an immutable target-set snapshot."""
    limit = _validate_max_targets(max_targets)
    if not isinstance(raw, Mapping) or set(raw.keys()) != {
        "format_version",
        "mode",
        "targets",
    }:
        raise TargetSetError("corrupt target set snapshot shape")
    version = raw["format_version"]
    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version != TARGET_SET_SNAPSHOT_VERSION
    ):
        raise TargetSetError("unsupported target set snapshot version")
    mode = raw["mode"]
    if mode not in TARGET_MODES:
        raise TargetSetError("corrupt target set snapshot mode")
    raw_targets = raw["targets"]
    if not isinstance(raw_targets, list):
        raise TargetSetError("corrupt target set snapshot targets")
    if len(raw_targets) > limit:
        raise TargetSetLimitError(
            f"target set snapshot count {len(raw_targets)} exceeds {limit}"
        )
    if mode == "explicit" and not raw_targets:
        raise TargetSetError("explicit target set snapshot cannot be empty")
    records: list[TargetRecord] = []
    seen: set[tuple[str, int | None]] = set()
    for position, item in enumerate(raw_targets):
        record = _record_from_dict(item, position=position, mode=mode)
        key = (record.arxiv_id, record.requested_version)
        if key in seen:
            raise TargetSetError("duplicate target in persisted snapshot")
        seen.add(key)
        records.append(record)
    return TargetSet(mode=mode, targets=tuple(records))
