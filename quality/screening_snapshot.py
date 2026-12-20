"""Read-only offline v6 snapshot report and authorization manifest builder."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import quote

from quality.authorization import (
    AuthorizationManifestError,
    build_authorization_manifest,
    load_current_verified_metadata,
    load_current_verified_observations,
    validate_authorization_current,
)
from quality.identity import (
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    AnalysisAuthorization,
    AnalysisCandidate,
    IdentityContractError,
    IdentityResolution,
    MatchedAuthor,
    MatchedLab,
    MatchedOrganization,
    MatchedProject,
    PaperMetadata,
    PreAnalysisEligibility,
    PROVIDER_OPENALEX,
    RecallDecision,
    WorkObservation,
    metadata_observation_fingerprint,
    pre_analysis_eligible,
    recall_candidate,
    select_publication_winner,
)
from quality.identity_models import AUTHORIZATION_STATE_ACTIVE
from quality.identity_worker_payload import (
    IdentityWorkerError,
    _deserialize_work_observations,
)
from quality.registry import RegistryBundle, RegistryError, load_registry_bundle
from quality.scoring import (
    QUALITY_RULE_VERSION,
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_DECLARED,
    RepositoryEvidence,
    ScoringInput,
    ScoringInputError,
    VENUE_TABLE_VERSION,
    load_venue_table,
    project_quality,
    quality_sort_key,
)
from quality.screening import (
    ANALYSIS_DECISIONS,
    CURATED_RECORD_SCHEMA_VERSION,
    FINAL_OUTCOMES,
    LOOKUP_PROVIDER_OPENALEX,
    LOOKUP_STATUS_FOUND,
    LOOKUP_STATUS_NOT_FOUND,
    MANIFEST_SCHEMA_VERSION,
    OUTCOME_CONFLICT,
    OUTCOME_ELIGIBLE,
    OUTCOME_INELIGIBLE,
    OUTCOME_UNVERIFIED,
    REPORT_SCHEMA_VERSION,
    ScreeningInputError,
    ScreeningRun,
    _final_outcome,
    _hash_canonical,
    _identity_payload,
    _input_protected_identities,
    _validate_run_arguments,
    _write_outputs_safely,
)
from storage.schema import (
    compute_content_hash,
    is_valid_arxiv_id,
    is_valid_date_str,
    parse_arxiv_id_version,
)

LOOKUP_STATUS_UNRESOLVED = "unresolved"
LOOKUP_STATUS_INCOMPLETE = "incomplete"
LOOKUP_STATUS_MISMATCHED = "mismatched"
LOOKUP_STATUSES = (
    LOOKUP_STATUS_FOUND,
    LOOKUP_STATUS_NOT_FOUND,
    LOOKUP_STATUS_INCOMPLETE,
    LOOKUP_STATUS_MISMATCHED,
    "unavailable",
    LOOKUP_STATUS_UNRESOLVED,
)
JOB_STATUSES = (
    "PENDING",
    "PROCESSING",
    "SUCCEEDED",
    "RETRY_WAIT",
    "DEFERRED_QUOTA",
    "FAILED",
    "SUPERSEDED",
)
_REQUIRED_TABLES = frozenset(
    {
        "schema_meta",
        "papers",
        "paper_versions",
        "analysis_jobs",
        "analysis_results",
        "quality_arxiv_metadata_observations",
        "quality_repository_declarations",
        "quality_repository_associations",
        "quality_repository_association_observations",
        "quality_repository_observations",
        "quality_identity_observations",
        "quality_identity_resolutions",
    }
)
_SNAPSHOT_TARGET_SCHEMA = "6"
_MAX_SAMPLE_REQUEST = 1000


def _reject_constant(token: str) -> None:
    raise ValueError(f"non-standard JSON constant {token!r}")


def _reject_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _strict_json(raw: Any, *, code: str, field: str) -> Any:
    if not isinstance(raw, str):
        raise ScreeningInputError(code, f"{field} must be JSON text")
    try:
        return json.loads(
            raw,
            object_pairs_hook=_reject_pairs,
            parse_constant=_reject_constant,
        )
    except (TypeError, ValueError) as exc:
        raise ScreeningInputError(code, f"{field} is malformed JSON: {exc}") from exc


def _snapshot_digest(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
    except OSError as exc:
        raise ScreeningInputError(
            "invalid_snapshot", f"cannot read snapshot {path}: {exc}"
        ) from exc
    return digest.hexdigest()


def _assert_snapshot_self_contained(path: Path) -> None:
    for suffix in ("-wal", "-journal"):
        sidecar = Path(str(path) + suffix)
        try:
            info = sidecar.stat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise ScreeningInputError(
                "invalid_snapshot", f"cannot inspect snapshot sidecar {sidecar}: {exc}"
            ) from exc
        if info.st_size > 0:
            raise ScreeningInputError(
                "snapshot_not_self_contained",
                f"snapshot has pending {suffix} data ({sidecar.name}); create a "
                "standalone SQLite backup (for example with sqlite3 .backup) after "
                "closing or checkpointing the source connection",
            )


def _open_snapshot(path: Path) -> sqlite3.Connection:
    if not path.exists():
        raise ScreeningInputError("missing_snapshot", f"snapshot not found: {path}")
    if not path.is_file():
        raise ScreeningInputError("missing_snapshot", f"snapshot is not a file: {path}")
    uri = f"file:{quote(str(path.resolve()))}?mode=ro&immutable=1"
    try:
        connection = sqlite3.connect(uri, uri=True, isolation_level=None)
    except sqlite3.Error as exc:
        raise ScreeningInputError("invalid_snapshot", f"cannot open snapshot: {exc}") from exc
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        tables = {
            str(row["name"])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if not _REQUIRED_TABLES.issubset(tables):
            missing = sorted(_REQUIRED_TABLES - tables)
            raise ScreeningInputError(
                "unsupported_snapshot_schema",
                f"snapshot lacks required tables: {', '.join(missing)}",
            )
        marker = connection.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()
        if marker is None or str(marker["value"]) != _SNAPSHOT_TARGET_SCHEMA:
            raise ScreeningInputError(
                "unsupported_snapshot_schema",
                "offline snapshot must declare v6 target schema",
            )
    except ScreeningInputError:
        try:
            connection.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        connection.close()
        raise
    except sqlite3.Error as exc:
        try:
            connection.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        connection.close()
        raise ScreeningInputError("invalid_snapshot", f"invalid snapshot: {exc}") from exc
    return connection


def _placeholders(items: Sequence[Any]) -> str:
    return ",".join("?" for _ in items)


def _parse_categories(raw: Any, arxiv_id: str) -> tuple[str, ...]:
    parsed = _strict_json(raw, code="inconsistent_snapshot", field=f"{arxiv_id}.categories_json")
    if not isinstance(parsed, list) or any(
        not isinstance(value, str) or not value.strip() for value in parsed
    ):
        raise ScreeningInputError(
            "inconsistent_snapshot", f"{arxiv_id} categories_json must be a list of strings"
        )
    return tuple(dict.fromkeys(parsed))


def _parse_metadata_authors(raw: Any, context: str) -> tuple[str, ...]:
    parsed = _strict_json(raw, code="malformed_snapshot_metadata", field=context)
    if not isinstance(parsed, list) or any(not isinstance(value, str) for value in parsed):
        raise ScreeningInputError(
            "malformed_snapshot_metadata", f"{context} must be a list of strings"
        )
    return tuple(parsed)


def _identity_from_payload(payload: Any, *, context: str) -> IdentityResolution:
    if not isinstance(payload, Mapping):
        raise ScreeningInputError("invalid_snapshot_resolution", f"{context} must be an object")

    def list_of_dicts(key: str) -> list[Mapping[str, Any]]:
        value = payload.get(key)
        if not isinstance(value, list) or any(not isinstance(item, Mapping) for item in value):
            raise ScreeningInputError(
                "invalid_snapshot_resolution", f"{context}.{key} must be a list of objects"
            )
        return list(value)

    def text_list(key: str) -> tuple[str, ...]:
        value = payload.get(key)
        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
            raise ScreeningInputError(
                "invalid_snapshot_resolution", f"{context}.{key} must be a list of strings"
            )
        return tuple(value)

    def int_list(key: str) -> tuple[int, ...]:
        value = payload.get(key)
        if not isinstance(value, list) or any(
            isinstance(item, bool) or not isinstance(item, int) for item in value
        ):
            raise ScreeningInputError(
                "invalid_snapshot_resolution", f"{context}.{key} must be a list of integers"
            )
        return tuple(value)

    try:
        authors = tuple(
            MatchedAuthor(
                author_id=str(item["author_id"]),
                registry_name=str(item["registry_name"]),
                position=int(item["position"]),
                metadata_name=str(item["metadata_name"]),
                work_name=str(item["work_name"]),
                tier=str(item["tier"]),
                project_ids=tuple(str(v) for v in item.get("project_ids", [])),
                qualifying=bool(item["qualifying"]),
            )
            for item in list_of_dicts("matched_authors")
        )
        organizations = tuple(
            MatchedOrganization(
                openalex_id=str(item["openalex_id"]),
                name=str(item["name"]),
                organization_type=str(item["organization_type"]),
                position=int(item["position"]),
                basis=str(item["basis"]),
            )
            for item in list_of_dicts("matched_organizations")
        )
        labs = tuple(
            MatchedLab(
                lab_id=str(item["lab_id"]),
                name=str(item["name"]),
                organization_id=str(item["organization_id"]),
                position=int(item["position"]),
                basis=str(item["basis"]),
            )
            for item in list_of_dicts("matched_labs")
        )
        projects = tuple(
            MatchedProject(
                project_id=str(item["project_id"]),
                name=str(item["name"]),
                basis=str(item["basis"]),
                author_id=item.get("author_id"),
                verified=bool(item["verified"]),
            )
            for item in list_of_dicts("matched_projects")
        )
        cutoff = payload.get("evidence_cutoff_ms")
        if isinstance(cutoff, bool) or (cutoff is not None and not isinstance(cutoff, int)):
            raise ValueError("evidence_cutoff_ms must be integer or null")
        return IdentityResolution(
            arxiv_id=str(payload["arxiv_id"]),
            version=int(payload["version"]),
            identity_status=str(payload["identity_status"]),
            method=payload.get("method"),
            work_id=payload.get("work_id"),
            provider=payload.get("provider"),
            title_match=payload.get("title_match"),
            matched_authors=authors,
            matched_organizations=organizations,
            matched_labs=labs,
            matched_projects=projects,
            ambiguous_authors=text_list("ambiguous_authors"),
            conflicts=text_list("conflicts"),
            reasons=text_list("reasons"),
            endorsements=text_list("endorsements"),
            relied_on_author_ids=text_list("relied_on_author_ids"),
            relied_on_author_positions=int_list("relied_on_author_positions"),
            relied_on_organization_ids=text_list("relied_on_organization_ids"),
            relied_on_lab_ids=text_list("relied_on_lab_ids"),
            relied_on_project_ids=text_list("relied_on_project_ids"),
            supplemental_status=str(payload["supplemental_status"]),
            unresolved_entities=text_list("unresolved_entities"),
            confidence=str(payload["confidence"]),
            ambiguity_state=str(payload["ambiguity_state"]),
            identity_provenance=str(payload["identity_provenance"]),
            registry_snapshot_id=str(payload["registry_snapshot_id"]),
            evidence_cutoff_ms=cutoff,
            resolution_fingerprint=str(payload["resolution_fingerprint"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ScreeningInputError(
            "invalid_snapshot_resolution", f"{context} is invalid: {exc}"
        ) from exc


@dataclass(frozen=True)
class _SnapshotAnalysisResult:
    analysis_profile: str
    decision: str
    relevance: int | float | None
    updated_at: int
    revision: int | float | str


@dataclass(frozen=True)
class _SnapshotVersion:
    version: int
    metadata: PaperMetadata | None
    metadata_fingerprint: str | None
    metadata_row: Mapping[str, Any] | None
    identity: IdentityResolution | None
    eligible: bool
    eligibility_reasons: tuple[str, ...]
    resolution_fingerprint: str | None
    resolution_observed_at: int | None
    resolution_id: int | None
    lookup_status: str
    lookup_observation_id: int | str | None
    lookup_observed_at: int | None
    lookup_works: int
    work_observations: tuple[WorkObservation, ...]
    recall: RecallDecision
    repositories: tuple[RepositoryEvidence, ...]
    repository_declarations: tuple[dict[str, Any], ...]
    repository_observations: tuple[dict[str, Any], ...]
    analysis_results: tuple[_SnapshotAnalysisResult, ...]
    final_outcome: str
    rejection_reasons: tuple[str, ...]
    authorization: AnalysisAuthorization | None
    observed_evidence: bool
    categories: tuple[str, ...] = ()
    lookup_outcome_status: str | None = None
    lookup_outcome_reason: str | None = None
    lookup_unavailable_reason: str | None = None
    attempts: tuple[dict[str, Any], ...] = ()
    persisted_resolution_fingerprint: str | None = None


@dataclass(frozen=True)
class _SnapshotPaper:
    arxiv_id: str
    paper_date: str
    latest_version: int
    categories: tuple[str, ...]
    versions: tuple[_SnapshotVersion, ...]
    jobs: tuple[dict[str, Any], ...]


def _json_safe_metadata_row(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {
        "observation_id": row["observation_id"],
        "observed_at": row["observed_at"],
        "source": row["source"],
        "source_version": row["source_version"],
        "fetch_token": row["fetch_token"],
        "revision": row["revision"],
        "identity_provenance": row["identity_provenance"],
        "comments": row["comments"],
        "journal_ref": row["journal_ref"],
        "doi": row["doi"],
    }


def _classify_lookup_observation(
    obs_row: sqlite3.Row | None,
    *,
    metadata: PaperMetadata | None,
    metadata_fp: str | None,
    arxiv_id: str,
    version: int,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "status": LOOKUP_STATUS_UNRESOLVED,
        "outcome_status": None,
        "outcome_reason": None,
        "works": 0,
        "observation_id": int(obs_row["observation_id"]) if obs_row is not None else None,
        "observed_at": int(obs_row["observed_at"]) if obs_row is not None else None,
        "unavailable_reason": None,
        "binding_valid": False,
    }
    if obs_row is None:
        return result
    context = f"identity observation {obs_row['observation_id']}"

    def malformed(message: str) -> ScreeningInputError:
        return ScreeningInputError(
            "malformed_snapshot_identity_observation", f"{context} {message}"
        )

    payload = _strict_json(
        obs_row["normalized_payload_json"],
        code="malformed_snapshot_identity_observation",
        field=context,
    )
    if not isinstance(payload, dict):
        raise malformed("must be a JSON object")
    for field in ("metadata_observation_fingerprint", "metadata_observation_id", "metadata_doi"):
        if field not in payload:
            raise malformed(f"missing {field}")
    fp_value = payload.get("metadata_observation_fingerprint")
    if not isinstance(fp_value, str) or not fp_value.startswith("sha256:"):
        raise malformed("metadata_observation_fingerprint is invalid")
    if payload.get("metadata_doi") is not None and not isinstance(payload.get("metadata_doi"), str):
        raise malformed("metadata_doi is invalid")
    if obs_row["provider"] != PROVIDER_OPENALEX:
        result["status"] = "unavailable"
        result["unavailable_reason"] = "provider_unsupported"
        return result
    if obs_row["identity_provenance"] != "verified_exact":
        result["status"] = "unavailable"
        result["unavailable_reason"] = "observation_not_verified_exact"
        return result
    try:
        observations = _deserialize_work_observations(
            payload,
            row_id=int(obs_row["observation_id"]),
            row_observed_at=int(obs_row["observed_at"]),
            row_fetch_token=int(obs_row["fetch_token"]),
            row_source_version=str(obs_row["source_version"]),
            row_provenance=str(obs_row["identity_provenance"]),
            expected_arxiv_id=arxiv_id,
            expected_version=version,
        )
    except (IdentityWorkerError, TypeError, ValueError) as exc:
        raise malformed(f"envelope is invalid: {exc}") from exc
    outcome_status = str(payload["outcome_status"])
    outcome_reason = payload.get("outcome_reason")
    result["outcome_status"] = outcome_status
    result["outcome_reason"] = outcome_reason if isinstance(outcome_reason, str) else None
    result["works"] = len(observations)
    if metadata is None or metadata_fp is None:
        result["status"] = "unavailable"
        result["unavailable_reason"] = "metadata_unavailable"
        return result
    if (
        payload.get("metadata_observation_fingerprint") != metadata_fp
        or payload.get("metadata_observation_id") != metadata.observation_id
        or payload.get("metadata_doi") != metadata.doi
        or payload.get("requested_arxiv_id") != metadata.arxiv_id
        or payload.get("requested_version") != metadata.version
    ):
        result["status"] = "unavailable"
        result["unavailable_reason"] = "observation_metadata_mismatch"
        return result
    result["binding_valid"] = True
    status_map = {
        "found": LOOKUP_STATUS_FOUND,
        "multiple": LOOKUP_STATUS_FOUND,
        "not_found": LOOKUP_STATUS_NOT_FOUND,
        "partial": LOOKUP_STATUS_INCOMPLETE,
        "mismatched": LOOKUP_STATUS_MISMATCHED,
    }
    result["status"] = status_map.get(outcome_status, "unavailable")
    if result["status"] == "unavailable":
        result["unavailable_reason"] = "unknown_outcome"
        result["binding_valid"] = False
    return result


def _load_snapshot_papers(
    conn: sqlite3.Connection,
    *,
    start_date: str,
    end_date: str,
    profile: str,
    cutoff_ms: int,
    registry: RegistryBundle,
    report_id: str,
    batch_id: str,
) -> tuple[list[_SnapshotPaper], dict[str, Any]]:
    paper_rows = conn.execute(
        """SELECT arxiv_id, paper_date, latest_version, categories_json
           FROM papers
           WHERE paper_date >= ? AND paper_date < ?
           ORDER BY arxiv_id""",
        (start_date, end_date),
    ).fetchall()
    paper_ids = [str(row["arxiv_id"]) for row in paper_rows]
    paper_categories: dict[str, tuple[str, ...]] = {}
    paper_latest: dict[str, int] = {}
    seen_papers: set[str] = set()
    category_occurrences: dict[str, int] = {}
    for row in paper_rows:
        arxiv_id = str(row["arxiv_id"])
        if arxiv_id in seen_papers:
            raise ScreeningInputError("inconsistent_snapshot", f"duplicate paper {arxiv_id}")
        seen_papers.add(arxiv_id)
        base, _, has_explicit = parse_arxiv_id_version(arxiv_id)
        if has_explicit or base != arxiv_id or not is_valid_arxiv_id(arxiv_id):
            raise ScreeningInputError(
                "inconsistent_snapshot", f"non-canonical arXiv id {arxiv_id!r}"
            )
        if not is_valid_date_str(str(row["paper_date"])):
            raise ScreeningInputError(
                "inconsistent_snapshot", f"invalid paper date for {arxiv_id}"
            )
        categories = _parse_categories(row["categories_json"], arxiv_id)
        paper_categories[arxiv_id] = categories
        for category in categories:
            category_occurrences[category] = category_occurrences.get(category, 0) + 1
        latest_version = row["latest_version"]
        if (
            isinstance(latest_version, bool)
            or not isinstance(latest_version, int)
            or latest_version < 1
        ):
            raise ScreeningInputError(
                "inconsistent_snapshot", f"invalid latest_version for {arxiv_id}"
            )
        paper_latest[arxiv_id] = latest_version

    versions_by_paper: dict[str, list[sqlite3.Row]] = {aid: [] for aid in paper_ids}
    if paper_ids:
        version_rows = conn.execute(
            f"""SELECT arxiv_id, version, title, summary, authors_json, content_hash,
                       content_source
                FROM paper_versions
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                ORDER BY arxiv_id, version""",
            tuple(paper_ids),
        ).fetchall()
        for row in version_rows:
            versions_by_paper[str(row["arxiv_id"])].append(row)
    for arxiv_id in paper_ids:
        rows = versions_by_paper[arxiv_id]
        if not rows:
            raise ScreeningInputError(
                "inconsistent_snapshot", f"paper {arxiv_id} has no versions"
            )
        seen_versions: set[int] = set()
        for row in rows:
            version = row["version"]
            if isinstance(version, bool) or not isinstance(version, int) or version < 1:
                raise ScreeningInputError(
                    "inconsistent_snapshot", f"invalid version for {arxiv_id}"
                )
            if version in seen_versions:
                raise ScreeningInputError(
                    "inconsistent_snapshot", f"duplicate version for {arxiv_id}"
                )
            seen_versions.add(version)
            if not isinstance(row["title"], str) or not isinstance(row["summary"], str):
                raise ScreeningInputError(
                    "malformed_snapshot_metadata", f"invalid title/summary for {arxiv_id}"
                )
            _parse_metadata_authors(
                row["authors_json"], f"{arxiv_id} v{version}.authors_json"
            )
            if not isinstance(row["content_hash"], str) or not row["content_hash"]:
                raise ScreeningInputError(
                    "malformed_snapshot_metadata", f"invalid content_hash for {arxiv_id}"
                )
        if max(seen_versions) != paper_latest[arxiv_id]:
            raise ScreeningInputError(
                "inconsistent_snapshot",
                f"latest_version mismatch for {arxiv_id}",
            )

    jobs_by_paper: dict[str, list[dict[str, Any]]] = {aid: [] for aid in paper_ids}
    job_status_counts = {status: 0 for status in JOB_STATUSES}
    job_profile_counts: dict[str, int] = {}
    job_identities: list[dict[str, Any]] = []
    if paper_ids:
        job_rows = conn.execute(
            f"""SELECT job_id, arxiv_id, version, analysis_profile, status,
                       attempt_count, max_attempts, created_at, completed_at
                FROM analysis_jobs
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                ORDER BY job_id""",
            tuple(paper_ids),
        ).fetchall()
        seen_job_keys: set[tuple[str, int, str]] = set()
        for row in job_rows:
            arxiv_id = str(row["arxiv_id"])
            version = row["version"]
            profile_name = row["analysis_profile"]
            status = str(row["status"])
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or not isinstance(profile_name, str)
                or not profile_name.strip()
                or status not in job_status_counts
            ):
                raise ScreeningInputError("inconsistent_snapshot", "malformed analysis job")
            version_set = {int(r["version"]) for r in versions_by_paper[arxiv_id]}
            if int(version) not in version_set:
                raise ScreeningInputError(
                    "inconsistent_snapshot",
                    f"job {row['job_id']} references missing version {arxiv_id} v{version}",
                )
            key = (arxiv_id, int(version), profile_name)
            if key in seen_job_keys:
                raise ScreeningInputError(
                    "inconsistent_snapshot", f"duplicate job identity {key!r}"
                )
            seen_job_keys.add(key)
            job = {
                "job_id": int(row["job_id"]),
                "arxiv_id": arxiv_id,
                "version": int(version),
                "analysis_profile": profile_name,
                "status": status,
                "attempt_count": int(row["attempt_count"]),
                "max_attempts": int(row["max_attempts"]),
                "created_at": int(row["created_at"]),
                "completed_at": row["completed_at"],
            }
            jobs_by_paper[arxiv_id].append(job)
            job_identities.append(job)
            job_status_counts[status] += 1
            job_profile_counts[profile_name] = job_profile_counts.get(profile_name, 0) + 1
        if len(job_rows) != sum(job_status_counts.values()):
            raise ScreeningInputError(
                "inconsistent_snapshot", "job status totals do not reconcile"
            )
        if len(job_identities) != len(seen_job_keys):
            raise ScreeningInputError(
                "inconsistent_snapshot", "job identity totals do not reconcile"
            )

    results_by_version: dict[tuple[str, int], list[_SnapshotAnalysisResult]] = {}
    result_total = 0
    if paper_ids:
        result_rows = conn.execute(
            f"""SELECT arxiv_id, version, analysis_profile, input_hash,
                       prompt_version, decision, relevance, payload_json,
                       created_at, updated_at
                FROM analysis_results
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                ORDER BY arxiv_id, version, analysis_profile""",
            tuple(paper_ids),
        ).fetchall()
        for row in result_rows:
            arxiv_id = str(row["arxiv_id"])
            version = row["version"]
            version_set = {int(r["version"]) for r in versions_by_paper[arxiv_id]}
            if isinstance(version, bool) or not isinstance(version, int) or version not in version_set:
                raise ScreeningInputError(
                    "inconsistent_snapshot", f"result references missing version for {arxiv_id}"
                )
            decision = str(row["decision"])
            if decision not in ANALYSIS_DECISIONS:
                raise ScreeningInputError("inconsistent_snapshot", "invalid analysis decision")
            if not isinstance(row["analysis_profile"], str) or not row["analysis_profile"].strip():
                raise ScreeningInputError("inconsistent_snapshot", "invalid analysis profile")
            relevance = row["relevance"]
            if relevance is not None and (
                isinstance(relevance, bool) or not isinstance(relevance, (int, float))
            ):
                raise ScreeningInputError("inconsistent_snapshot", "invalid relevance")
            _strict_json(
                row["payload_json"],
                code="inconsistent_snapshot",
                field=f"analysis_results[{row['arxiv_id']}]",
            )
            result_total += 1
            results_by_version.setdefault((arxiv_id, int(version)), []).append(
                _SnapshotAnalysisResult(
                    analysis_profile=str(row["analysis_profile"]),
                    decision=decision,
                    relevance=relevance,
                    updated_at=int(row["updated_at"]),
                    revision=int(row["updated_at"]),
                )
            )

    metadata_by_version: dict[tuple[str, int], sqlite3.Row] = {}
    metadata_total = 0
    if paper_ids:
        metadata_rows = conn.execute(
            f"""SELECT observation_id, arxiv_id, version, comments, journal_ref,
                       doi, observed_at, source, source_version, fetch_token,
                       revision, identity_provenance
                FROM quality_arxiv_metadata_observations
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                  AND observed_at <= ?
                ORDER BY arxiv_id, version, fetch_token DESC, observation_id DESC""",
            (*paper_ids, int(cutoff_ms)),
        ).fetchall()
        metadata_total = len(metadata_rows)
        for row in metadata_rows:
            key = (str(row["arxiv_id"]), int(row["version"]))
            if key not in metadata_by_version:
                metadata_by_version[key] = row

    declarations_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    declarations_total = 0
    if paper_ids:
        declaration_rows = conn.execute(
            f"""SELECT d.declaration_id, d.arxiv_id, d.version, d.observation_id,
                       d.repo_key, d.declared_url, d.declared_at,
                       d.declaration_provenance, mo.observed_at AS metadata_observed_at
                FROM quality_repository_declarations d
                JOIN quality_arxiv_metadata_observations mo
                  ON mo.observation_id = d.observation_id
                WHERE d.arxiv_id IN ({_placeholders(paper_ids)})
                  AND mo.observed_at <= ?
                  AND d.declared_at <= ?
                ORDER BY d.declaration_id""",
            (*paper_ids, int(cutoff_ms), int(cutoff_ms)),
        ).fetchall()
        declarations_total = len(declaration_rows)
        for row in declaration_rows:
            key = (str(row["arxiv_id"]), int(row["version"]))
            declarations_by_version.setdefault(key, []).append(
                {
                    "declaration_id": int(row["declaration_id"]),
                    "observation_id": int(row["observation_id"]),
                    "repo_key": str(row["repo_key"]),
                    "declared_url": str(row["declared_url"]),
                    "declared_at": int(row["declared_at"]),
                    "declaration_provenance": str(row["declaration_provenance"]),
                    "metadata_observed_at": int(row["metadata_observed_at"]),
                }
            )

    observations_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    repository_observations_total = 0
    if paper_ids:
        repo_rows = conn.execute(
            f"""SELECT DISTINCT a.arxiv_id, a.version, a.association_id,
                       o.observation_id, o.repo_key, o.canonical_url,
                       o.archived, o.stars, o.forks, o.pushed_at,
                       o.observed_at, o.source, o.source_version,
                       o.fact_provenance
                FROM quality_repository_associations a
                JOIN quality_repository_association_observations ao
                  ON ao.association_id = a.association_id
                JOIN quality_repository_observations o
                  ON o.observation_id = ao.observation_id
                WHERE a.arxiv_id IN ({_placeholders(paper_ids)})
                  AND o.observed_at <= ?
                  AND a.started_at <= ?
                  AND ao.linked_at <= ?
                ORDER BY o.observation_id""",
            (*paper_ids, int(cutoff_ms), int(cutoff_ms), int(cutoff_ms)),
        ).fetchall()
        seen_repo_observation_keys: set[tuple[str, int, int]] = set()
        for row in repo_rows:
            repo_key_tuple = (
                str(row["arxiv_id"]),
                int(row["version"]),
                int(row["observation_id"]),
            )
            if repo_key_tuple in seen_repo_observation_keys:
                continue
            seen_repo_observation_keys.add(repo_key_tuple)
            observations_by_version.setdefault(
                (str(row["arxiv_id"]), int(row["version"])), []
            ).append(
                {
                    "association_id": int(row["association_id"]),
                    "observation_id": int(row["observation_id"]),
                    "repo_key": str(row["repo_key"]),
                    "canonical_url": str(row["canonical_url"]),
                    "archived": bool(row["archived"]),
                    "stars": row["stars"],
                    "forks": row["forks"],
                    "pushed_at": row["pushed_at"],
                    "observed_at": int(row["observed_at"]),
                    "source": str(row["source"]),
                    "source_version": str(row["source_version"]),
                    "fact_provenance": str(row["fact_provenance"]),
                }
            )
        repository_observations_total = len(seen_repo_observation_keys)

    identity_obs_by_version: dict[tuple[str, int], sqlite3.Row] = {}
    identity_obs_total = 0
    if paper_ids:
        identity_rows = conn.execute(
            f"""SELECT observation_id, arxiv_id, version, provider, fetch_token,
                       observed_at, source, source_version, identity_provenance,
                       normalized_payload_json
                FROM quality_identity_observations
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                  AND observed_at <= ?
                ORDER BY arxiv_id, version, fetch_token DESC, observation_id DESC""",
            (*paper_ids, int(cutoff_ms)),
        ).fetchall()
        identity_obs_total = len(identity_rows)
        for row in identity_rows:
            key = (str(row["arxiv_id"]), int(row["version"]))
            if key not in identity_obs_by_version and row["provider"] == PROVIDER_OPENALEX:
                identity_obs_by_version[key] = row

    resolutions_by_version: dict[tuple[str, int], sqlite3.Row] = {}
    resolutions_total = 0
    if paper_ids:
        resolution_rows = conn.execute(
            f"""SELECT * FROM quality_identity_resolutions
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                  AND observed_at <= ?
                ORDER BY arxiv_id, version, resolution_id DESC""",
            (*paper_ids, int(cutoff_ms)),
        ).fetchall()
        resolutions_total = len(resolution_rows)
        for row in resolution_rows:
            key = (str(row["arxiv_id"]), int(row["version"]))
            if key not in resolutions_by_version:
                resolutions_by_version[key] = row

    all_identity_rows: list[sqlite3.Row] = []
    if paper_ids:
        all_identity_rows = conn.execute(
            f"""SELECT observation_id, arxiv_id, version, provider, fetch_token,
                       observed_at, source, source_version, identity_provenance,
                       normalized_payload_json
                FROM quality_identity_observations
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                  AND observed_at <= ?
                ORDER BY observation_id""",
            (*paper_ids, int(cutoff_ms)),
        ).fetchall()
    obs_tokens_by_version: dict[tuple[str, int, str, int], int] = {}
    obs_token_versions: dict[tuple[str, int], set[tuple[str, int]]] = {}
    for row in all_identity_rows:
        token = int(row["fetch_token"])
        provider_name = str(row["provider"])
        version_key = (str(row["arxiv_id"]), int(row["version"]))
        obs_tokens_by_version[
            (version_key[0], version_key[1], provider_name, token)
        ] = int(row["observation_id"])
        obs_token_versions.setdefault((provider_name, token), set()).add(version_key)

    candidate_attempts_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    candidate_token_versions: dict[tuple[str, int], set[tuple[str, int]]] = {}
    candidate_attempt_rows_total = 0
    candidate_attempts_total = 0
    candidate_outcome_counts: dict[str, int] = {}
    failed_attempts_without_observation = 0
    pre_request_attempts_without_token = 0
    if paper_ids:
        attempt_rows = conn.execute(
            f"""SELECT provider, arxiv_id, version, metadata_observation_fingerprint,
                       attempts, last_fetch_token, last_outcome, last_error_class,
                       last_attempt_at, retry_at, terminal, updated_at
                FROM quality_identity_candidate_attempts
                WHERE arxiv_id IN ({_placeholders(paper_ids)})
                  AND (last_attempt_at IS NULL OR last_attempt_at <= ?)
                ORDER BY arxiv_id, version, updated_at, metadata_observation_fingerprint""",
            (*paper_ids, int(cutoff_ms)),
        ).fetchall()
        candidate_attempt_rows_total = len(attempt_rows)
        for row in attempt_rows:
            arxiv_id = str(row["arxiv_id"])
            version = int(row["version"])
            key = (arxiv_id, version)
            token = row["last_fetch_token"]
            mapped_observation_id = (
                obs_tokens_by_version.get(
                    (arxiv_id, version, str(row["provider"]), int(token))
                )
                if token is not None
                else None
            )
            if token is None:
                attribution = "no_provider_token"
                pre_request_attempts_without_token += 1
            elif mapped_observation_id is not None:
                attribution = "mapped_observation"
            else:
                attribution = "unmapped_token"
                failed_attempts_without_observation += 1
            if token is not None:
                candidate_token_versions.setdefault(
                    (str(row["provider"]), int(token)), set()
                ).add(key)
            outcome = row["last_outcome"]
            if isinstance(outcome, str):
                candidate_outcome_counts[outcome] = (
                    candidate_outcome_counts.get(outcome, 0) + 1
                )
            candidate_attempts_total += int(row["attempts"])
            candidate_attempts_by_version.setdefault(key, []).append(
                {
                    "source": "candidate_attempt",
                    "provider": str(row["provider"]),
                    "metadata_observation_fingerprint": str(
                        row["metadata_observation_fingerprint"]
                    ),
                    "attempts": int(row["attempts"]),
                    "last_fetch_token": token,
                    "last_outcome": outcome,
                    "last_error_class": row["last_error_class"],
                    "last_attempt_at": row["last_attempt_at"],
                    "retry_at": row["retry_at"],
                    "terminal": bool(row["terminal"]),
                    "updated_at": int(row["updated_at"]),
                    "mapped_observation_id": mapped_observation_id,
                    "attribution": attribution,
                }
            )

    provider_attempts_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    provider_attempt_rows_total = 0
    provider_attempts_attributed = 0
    failed_provider_attempts_without_observation = 0
    unattributed_provider_tokens: list[int] = []
    unattributed_provider_attempts: list[dict[str, Any]] = []
    provider_attempt_rows = conn.execute(
        """SELECT provider, fetch_token, outcome, error_class, received_at,
                  pause_until, retry_at, revision
           FROM quality_identity_provider_attempts
           WHERE received_at <= ?
           ORDER BY received_at, fetch_token""",
        (int(cutoff_ms),),
    ).fetchall()
    provider_attempt_rows_total = len(provider_attempt_rows)
    for row in provider_attempt_rows:
        provider_name = str(row["provider"])
        token = int(row["fetch_token"])
        versions = obs_token_versions.get((provider_name, token), set()) | candidate_token_versions.get((provider_name, token), set())
        if len(versions) != 1:
            reason = "no_matching_attempt_context" if not versions else "ambiguous_provider_token"
            unattributed_provider_tokens.append(token)
            unattributed_provider_attempts.append(
                {
                    "provider": provider_name,
                    "fetch_token": token,
                    "outcome": str(row["outcome"]),
                    "received_at": int(row["received_at"]),
                    "reason": reason,
                }
            )
            continue
        provider_attempts_attributed += 1
        version_key = next(iter(versions))
        mapped_obs = obs_tokens_by_version.get(
            (version_key[0], version_key[1], provider_name, token)
        )
        if mapped_obs is None:
            failed_provider_attempts_without_observation += 1
        provider_attempts_by_version.setdefault(version_key, []).append(
            {
                "source": "provider_attempt",
                "provider": provider_name,
                "fetch_token": token,
                "outcome": str(row["outcome"]),
                "error_class": row["error_class"],
                "received_at": int(row["received_at"]),
                "pause_until": row["pause_until"],
                "retry_at": row["retry_at"],
                "revision": int(row["revision"]),
                "mapped_observation_id": mapped_obs,
            }
        )

    snapshot_papers: list[_SnapshotPaper] = []
    evidence_counts = {
        "metadata_observations_scoped": metadata_total,
        "identity_observations_scoped": identity_obs_total,
        "resolutions_scoped": resolutions_total,
        "repository_declarations_scoped": declarations_total,
        "repository_observations_scoped": repository_observations_total,
        "analysis_results_scoped": result_total,
        "candidate_attempt_rows_scoped": candidate_attempt_rows_total,
        "candidate_attempts_scoped": candidate_attempts_total,
        "provider_attempts_scoped": provider_attempt_rows_total,
        "provider_attempts_attributed": provider_attempts_attributed,
        "provider_attempts_unattributed": len(unattributed_provider_tokens),
        "failed_attempts_without_observation": failed_attempts_without_observation,
        "failed_provider_attempts_without_observation": (
            failed_provider_attempts_without_observation
        ),
        "pre_request_attempts_without_token": pre_request_attempts_without_token,
    }
    for paper_row in paper_rows:
        arxiv_id = str(paper_row["arxiv_id"])
        version_entries: list[_SnapshotVersion] = []
        for version_row in versions_by_paper[arxiv_id]:
            version = int(version_row["version"])
            key = (arxiv_id, version)
            categories = paper_categories[arxiv_id]
            metadata_row = metadata_by_version.get(key)
            metadata: PaperMetadata | None = None
            metadata_fp: str | None = None
            unavailable_reason: str | None = None
            if metadata_row is None:
                unavailable_reason = "metadata_unavailable"
            else:
                authors = _parse_metadata_authors(
                    version_row["authors_json"],
                    f"{arxiv_id} v{version}.authors_json",
                )
                try:
                    candidate_metadata = PaperMetadata(
                        arxiv_id=arxiv_id,
                        version=version,
                        title=str(version_row["title"]),
                        summary=str(version_row["summary"]),
                        authors=authors,
                        content_hash=str(version_row["content_hash"]),
                        comments=metadata_row["comments"],
                        journal_ref=metadata_row["journal_ref"],
                        doi=metadata_row["doi"],
                        observation_id=metadata_row["observation_id"],
                        source=str(metadata_row["source"]),
                        source_version=str(metadata_row["source_version"]),
                        fetch_token=metadata_row["fetch_token"],
                        revision=metadata_row["revision"],
                        observed_at=metadata_row["observed_at"],
                        identity_provenance=str(metadata_row["identity_provenance"]),
                    )
                    computed_fp = metadata_observation_fingerprint(candidate_metadata)
                except (IdentityContractError, TypeError, ValueError) as exc:
                    raise ScreeningInputError(
                        "malformed_snapshot_metadata",
                        f"{arxiv_id} v{version}: {exc}",
                    ) from exc
                if (
                    candidate_metadata.source == "arxiv"
                    and candidate_metadata.identity_provenance
                    == "verified_exact"
                ):
                    metadata = candidate_metadata
                    metadata_fp = computed_fp
                else:
                    unavailable_reason = "metadata_not_verified_exact"

            obs_row = identity_obs_by_version.get(key)
            lookup = _classify_lookup_observation(
                obs_row,
                metadata=metadata,
                metadata_fp=metadata_fp,
                arxiv_id=arxiv_id,
                version=version,
            )
            lookup_status = str(lookup["status"])
            lookup_works = int(lookup["works"])
            lookup_observation_id = lookup["observation_id"]
            lookup_observed_at = lookup["observed_at"]
            version_attempts = tuple(
                list(candidate_attempts_by_version.get(key, ()))
                + list(provider_attempts_by_version.get(key, ()))
            )

            identity: IdentityResolution | None = None
            eligible = False
            eligibility_reasons: list[str] = []
            resolution_fp: str | None = None
            resolution_observed_at: int | None = None
            resolution_id_value: int | None = None
            persisted_resolution_fp: str | None = None
            work_observations: tuple[WorkObservation, ...] = ()
            authorization: AnalysisAuthorization | None = None
            resolution_row = resolutions_by_version.get(key)
            if metadata is not None and metadata_fp is not None and resolution_row is not None:
                resolution_id_value = int(resolution_row["resolution_id"])
                resolution_observed_at = int(resolution_row["observed_at"])
                persisted_resolution_fp = str(resolution_row["resolution_fingerprint"])
                resolution_fp = persisted_resolution_fp
                resolution_payload = _strict_json(
                    resolution_row["resolution_json"],
                    code="invalid_snapshot_resolution",
                    field=f"resolution {resolution_id_value}",
                )
                identity = _identity_from_payload(
                    resolution_payload,
                    context=f"resolution {resolution_id_value}",
                )
                if (
                    identity.arxiv_id != arxiv_id
                    or identity.version != version
                    or identity.resolution_fingerprint != resolution_fp
                ):
                    raise ScreeningInputError(
                        "invalid_snapshot_resolution",
                        f"resolution {resolution_id_value} payload binding mismatch",
                    )
                auth = AnalysisAuthorization(
                    batch_id=batch_id,
                    report_id=report_id,
                    arxiv_id=arxiv_id,
                    version=version,
                    analysis_profile=profile,
                    resolution_fingerprint=resolution_fp,
                    metadata_observation_fingerprint=str(
                        resolution_row["metadata_observation_fingerprint"]
                    ),
                    registry_snapshot_id=str(resolution_row["registry_snapshot_id"]),
                    identity_rule_version=str(resolution_row["identity_rule_version"]),
                    eligibility_rule_version=str(
                        resolution_row["eligibility_rule_version"]
                    ),
                    state=AUTHORIZATION_STATE_ACTIVE,
                    expires_at_ms=None,
                )
                ok, reason = validate_authorization_current(
                    conn,
                    auth,
                    now_ms=cutoff_ms,
                    active_registry_snapshot_id=registry.snapshot_id,
                    expected_resolution_id=resolution_id_value,
                    registry=registry,
                    as_of_ms=cutoff_ms,
                )
                stored_reasons_payload = _strict_json(
                    resolution_row["eligibility_reasons_json"],
                    code="invalid_snapshot_resolution",
                    field=f"resolution {resolution_id_value} reasons",
                )
                if not isinstance(stored_reasons_payload, list) or any(
                    not isinstance(item, str) for item in stored_reasons_payload
                ):
                    raise ScreeningInputError(
                        "invalid_snapshot_resolution",
                        f"resolution {resolution_id_value} reasons are malformed",
                    )
                eligibility_reasons = list(stored_reasons_payload)
                if ok:
                    try:
                        derived_observations = load_current_verified_observations(
                            conn,
                            metadata,
                            auth.metadata_observation_fingerprint,
                            as_of_ms=cutoff_ms,
                        )
                    except Exception:
                        derived_observations = None
                    if derived_observations is None:
                        ok = False
                        reason = "resolution_evidence_unavailable"
                        derived_observations = ()
                    else:
                        work_observations = tuple(derived_observations)
                        try:
                            derived = pre_analysis_eligible(
                                metadata,
                                registry,
                                work_observations,
                                evidence_cutoff_ms=cutoff_ms,
                            )
                        except IdentityContractError as exc:
                            raise ScreeningInputError(
                                "identity_evaluation_failed",
                                f"{arxiv_id} v{version}: {exc}",
                            ) from exc
                        identity = derived.identity
                        resolution_fp = derived.resolution_fingerprint
                        if not derived.eligible:
                            ok = False
                            reason = "resolution_not_eligible"
                            eligible = False
                            eligibility_reasons = list(derived.reasons)
                        else:
                            eligible = True
                            eligibility_reasons = []
                            authorization = auth
                if not ok:
                    eligible = False
                    if reason and reason not in eligibility_reasons:
                        eligibility_reasons.append(reason)
                eligibility_reasons = sorted(set(eligibility_reasons))
            elif metadata is None:
                eligibility_reasons = [unavailable_reason or "metadata_unavailable"]
            else:
                eligibility_reasons = ["resolution_missing"]

            if metadata is not None:
                try:
                    recall = recall_candidate(metadata, registry)
                except IdentityContractError as exc:
                    raise ScreeningInputError(
                        "identity_evaluation_failed",
                        f"{arxiv_id} v{version}: {exc}",
                    ) from exc
            else:
                recall = RecallDecision(False, (), (), ())

            repositories_evidence: list[RepositoryEvidence] = []
            projects = list(registry.projects)
            declarations = tuple(declarations_by_version.get(key, ()))
            raw_repo_observations = tuple(observations_by_version.get(key, ()))
            seen_repo_project: set[tuple[str, str]] = set()
            for declaration in declarations:
                repo_key = declaration["repo_key"].strip().lower()
                url = declaration["declared_url"].strip().lower()
                for project in projects:
                    if repo_key == project.repo.strip().lower() or url in {
                        item.strip().lower() for item in project.urls
                    }:
                        evidence = RepositoryEvidence(
                            project_id=project.project_id,
                            state=REPOSITORY_DECLARED,
                            verified=False,
                            observed_at=declaration["declared_at"],
                        )
                        marker = (project.project_id, REPOSITORY_DECLARED)
                        if marker not in seen_repo_project:
                            seen_repo_project.add(marker)
                            repositories_evidence.append(evidence)
            for observation in raw_repo_observations:
                if observation["fact_provenance"] != "verified_exact":
                    continue
                repo_key = observation["repo_key"].strip().lower()
                url = observation["canonical_url"].strip().lower()
                state = (
                    REPOSITORY_ARCHIVED
                    if observation["archived"]
                    else REPOSITORY_ACCESSIBLE
                )
                for project in projects:
                    if repo_key == project.repo.strip().lower() or url in {
                        item.strip().lower() for item in project.urls
                    }:
                        marker = (project.project_id, state)
                        if marker not in seen_repo_project:
                            seen_repo_project.add(marker)
                            repositories_evidence.append(
                                RepositoryEvidence(
                                    project_id=project.project_id,
                                    state=state,
                                    verified=True,
                                    observed_at=observation["observed_at"],
                                )
                            )

            if identity is not None:
                eligibility_obj = PreAnalysisEligibility(
                    eligible=eligible,
                    reasons=tuple(eligibility_reasons),
                    resolution_fingerprint=resolution_fp or "",
                    metadata_observation_fingerprint=metadata_fp or "",
                    registry_snapshot_id=str(resolution_row["registry_snapshot_id"])
                    if resolution_row is not None
                    else registry.snapshot_id,
                    identity=identity,
                )
                outcome, rejection = _final_outcome(identity, eligibility_obj)
            else:
                outcome = OUTCOME_UNVERIFIED
                rejection = tuple(eligibility_reasons)
            observed_evidence = bool(lookup["binding_valid"])
            version_entries.append(
                _SnapshotVersion(
                    version=version,
                    metadata=metadata,
                    metadata_fingerprint=metadata_fp,
                    metadata_row=_json_safe_metadata_row(metadata_row),
                    identity=identity,
                    eligible=eligible,
                    eligibility_reasons=tuple(eligibility_reasons),
                    resolution_fingerprint=resolution_fp,
                    resolution_observed_at=resolution_observed_at,
                    resolution_id=resolution_id_value,
                    lookup_status=lookup_status,
                    lookup_observation_id=lookup_observation_id,
                    lookup_observed_at=lookup_observed_at,
                    lookup_works=lookup_works,
                    work_observations=work_observations,
                    recall=recall,
                    repositories=tuple(repositories_evidence),
                    repository_declarations=declarations,
                    repository_observations=raw_repo_observations,
                    analysis_results=tuple(
                        results_by_version.get(key, ())
                    ),
                    final_outcome=outcome,
                    rejection_reasons=rejection,
                    authorization=authorization,
                    observed_evidence=observed_evidence,
                    categories=categories,
                    lookup_outcome_status=lookup["outcome_status"],
                    lookup_outcome_reason=lookup["outcome_reason"],
                    lookup_unavailable_reason=lookup["unavailable_reason"],
                    attempts=version_attempts,
                    persisted_resolution_fingerprint=persisted_resolution_fp,
                )
            )
        snapshot_papers.append(
            _SnapshotPaper(
                arxiv_id=arxiv_id,
                paper_date=str(paper_row["paper_date"]),
                latest_version=paper_latest[arxiv_id],
                categories=paper_categories[arxiv_id],
                versions=tuple(version_entries),
                jobs=tuple(jobs_by_paper[arxiv_id]),
            )
        )
    reconciliation = {
        "papers": {
            "distinct_papers": len(snapshot_papers),
            "versions": sum(len(p.versions) for p in snapshot_papers),
            "categories": {key: category_occurrences[key] for key in sorted(category_occurrences)},
        },
        "jobs": {
            "total": len(job_identities),
            "status_counts": dict(job_status_counts),
            "profile_counts": {
                key: job_profile_counts[key] for key in sorted(job_profile_counts)
            },
            "latest_version_jobs": sum(
                1
                for job in job_identities
                if job["version"]
                == next(p.latest_version for p in snapshot_papers if p.arxiv_id == job["arxiv_id"])
            ),
            "identities": job_identities,
        },
        "results": {"total": result_total},
        "evidence": evidence_counts,
        "attempts": {
            "candidate_attempt_rows": candidate_attempt_rows_total,
            "candidate_attempts_total": candidate_attempts_total,
            "candidate_outcomes": {
                key: candidate_outcome_counts[key]
                for key in sorted(candidate_outcome_counts)
            },
            "failed_attempts_without_observation": failed_attempts_without_observation,
            "failed_provider_attempts_without_observation": (
                failed_provider_attempts_without_observation
            ),
            "pre_request_attempts_without_token": pre_request_attempts_without_token,
            "provider_attempts_total": provider_attempt_rows_total,
            "provider_attempts_attributed": provider_attempts_attributed,
            "provider_attempts_unattributed": len(unattributed_provider_tokens),
            "unattributed_provider_tokens": sorted(unattributed_provider_tokens),
            "unattributed_provider_attempts": unattributed_provider_attempts,
        },
    }
    return snapshot_papers, reconciliation


def screen_snapshot(
    snapshot_path: str | Path,
    registry_path: str | Path,
    *,
    start_date: str,
    end_date: str,
    profile: str,
    cutoff_ms: int,
    output_dir: str | Path,
    legacy_profiles: Sequence[str] = (),
    report_id: str | None = None,
    batch_id: str | None = None,
    non_candidate_sample_size: int = 20,
) -> ScreeningRun:
    """Build a deterministic offline report and authorization manifest from v6 snapshot."""
    cutoff, legacy = _validate_run_arguments(
        start_date=start_date,
        end_date=end_date,
        profile=profile,
        cutoff_ms=cutoff_ms,
        legacy_profiles=legacy_profiles,
        output_dir=output_dir,
        report_id=report_id,
        batch_id=batch_id,
    )
    if (
        isinstance(non_candidate_sample_size, bool)
        or not isinstance(non_candidate_sample_size, int)
        or non_candidate_sample_size < 0
        or non_candidate_sample_size > _MAX_SAMPLE_REQUEST
    ):
        raise ScreeningInputError(
            "invalid_sample_size", "non_candidate_sample_size must be 0..1000"
        )
    try:
        registry = load_registry_bundle(Path(registry_path))
    except RegistryError as exc:
        raise ScreeningInputError("invalid_registry", str(exc)) from exc
    venue_table = load_venue_table()
    snapshot_file = Path(snapshot_path)
    if not snapshot_file.exists():
        raise ScreeningInputError("missing_snapshot", f"snapshot not found: {snapshot_file}")
    if not snapshot_file.is_file():
        raise ScreeningInputError("missing_snapshot", f"snapshot is not a file: {snapshot_file}")
    _assert_snapshot_self_contained(snapshot_file)
    digest_before = _snapshot_digest(snapshot_file)
    protected_inputs = _input_protected_identities(snapshot_file, registry_path)
    run_key = _hash_canonical(
        {
            "snapshot_digest": f"sha256:{digest_before}",
            "snapshot_schema_version": int(_SNAPSHOT_TARGET_SCHEMA),
            "start_date": start_date,
            "end_date": end_date,
            "profile": profile,
            "legacy_profiles": list(legacy),
            "cutoff_ms": cutoff,
            "registry_snapshot_id": registry.snapshot_id,
            "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
            "eligibility_rule_version": PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            "quality_rule_version": QUALITY_RULE_VERSION,
            "venue_table_version": venue_table.table_version,
            "venue_table_digest": venue_table.digest,
        }
    )
    run_hash = run_key.split(":", 1)[1][:16]
    resolved_report_id = report_id or f"report-v1-{run_hash}"
    resolved_batch_id = batch_id or f"batch-v1-{run_hash}"
    source = {
        "source_kind": "offline_sqlite_snapshot",
        "snapshot_id": f"sha256:{digest_before}",
        "snapshot_digest": f"sha256:{digest_before}",
        "snapshot_schema_version": int(_SNAPSHOT_TARGET_SCHEMA),
        "date_interval": {"start": start_date, "end": end_date, "half_open": True},
        "profile": profile,
        "legacy_profiles": list(legacy),
        "cutoff_ms": cutoff,
        "registry_snapshot_id": registry.snapshot_id,
        "registry_schema_version": registry.schema_version,
        "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
        "eligibility_rule_version": PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
        "quality_rule_version": QUALITY_RULE_VERSION,
        "venue_table_version": venue_table.table_version,
        "venue_table_digest": venue_table.digest,
    }

    connection = _open_snapshot(snapshot_file)
    try:
        try:
            snapshot_papers, reconciliation = _load_snapshot_papers(
                connection,
                start_date=start_date,
                end_date=end_date,
                profile=profile,
                cutoff_ms=cutoff,
                registry=registry,
                report_id=resolved_report_id,
                batch_id=resolved_batch_id,
            )
        except sqlite3.Error as exc:
            raise ScreeningInputError("invalid_snapshot", f"snapshot query failed: {exc}") from exc
    finally:
        try:
            connection.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        connection.close()
    digest_after = _snapshot_digest(snapshot_file)
    if digest_after != digest_before:
        raise ScreeningInputError("snapshot_changed", "snapshot changed while reading")
    _assert_snapshot_self_contained(snapshot_file)

    outcome_counts = {outcome: 0 for outcome in FINAL_OUTCOMES}
    recall_signal_counts: dict[str, int] = {}
    lookup_status_counts = {status: 0 for status in LOOKUP_STATUSES}
    identity_status_counts: dict[str, int] = {}
    counts_total_versions = 0
    counts_recalled = 0
    counts_eligible = 0
    counts_analyzed_papers = 0
    observed_non_candidates: list[dict[str, Any]] = []
    versions_with_identity_evidence = 0
    manifest_authorizations: list[AnalysisAuthorization] = []
    paper_reports: list[dict[str, Any]] = []
    curated_pending: list[tuple[Any, dict[str, Any], _SnapshotPaper, Any, _SnapshotVersion, _SnapshotAnalysisResult]] = []

    for paper in snapshot_papers:
        contexts: dict[int, _SnapshotVersion] = {}
        version_reports: list[dict[str, Any]] = []
        metadata_by_version: dict[tuple[str, int], PaperMetadata] = {}
        observations_by_version: dict[tuple[str, int], tuple[WorkObservation, ...]] = {}
        candidates: list[AnalysisCandidate] = []
        revision_map: dict[tuple[int, str], int | float | str] = {}
        result_map: dict[tuple[int, str], _SnapshotAnalysisResult] = {}
        for version in paper.versions:
            counts_total_versions += 1
            contexts[version.version] = version
            if version.observed_evidence:
                versions_with_identity_evidence += 1
            if version.metadata is not None:
                metadata_by_version[(paper.arxiv_id, version.version)] = version.metadata
                observations_by_version[(paper.arxiv_id, version.version)] = (
                    version.work_observations
                )
            for result in version.analysis_results:
                candidates.append(
                    AnalysisCandidate(
                        arxiv_id=paper.arxiv_id,
                        version=version.version,
                        analysis_profile=result.analysis_profile,
                        decision=result.decision,
                        relevance=result.relevance,
                        updated_at=result.updated_at,
                    )
                )
                revision_map[(version.version, result.analysis_profile)] = result.revision
                result_map[(version.version, result.analysis_profile)] = result
            outcome_counts[version.final_outcome] += 1
            lookup_status_counts[version.lookup_status] += 1
            if version.identity is not None:
                identity_status_counts[version.identity.identity_status] = (
                    identity_status_counts.get(version.identity.identity_status, 0) + 1
                )
            for signal in version.recall.reasons:
                recall_signal_counts[signal] = recall_signal_counts.get(signal, 0) + 1
            if version.recall.is_candidate:
                counts_recalled += 1
            if version.eligible:
                counts_eligible += 1
                if version.authorization is None:
                    raise ScreeningInputError(
                        "inconsistent_snapshot",
                        f"eligible version {paper.arxiv_id} v{version.version} lacks authorization",
                    )
                manifest_authorizations.append(version.authorization)
            if (
                version.metadata is not None
                and not version.recall.is_candidate
                and version.observed_evidence
            ):
                sufficient_label = (
                    version.lookup_status in (LOOKUP_STATUS_FOUND, LOOKUP_STATUS_NOT_FOUND)
                    and version.lookup_outcome_status
                    in (LOOKUP_STATUS_FOUND, LOOKUP_STATUS_NOT_FOUND)
                )
                observed_non_candidates.append(
                    {
                        "arxiv_id": paper.arxiv_id,
                        "version": version.version,
                        "paper_date": paper.paper_date,
                        "lookup_status": version.lookup_status,
                        "outcome_status": version.lookup_outcome_status,
                        "evidence_status": (
                            version.lookup_outcome_status or version.lookup_status
                        ),
                        "sufficient_label": sufficient_label,
                        "final_outcome": version.final_outcome,
                        "identity_status": (
                            version.identity.identity_status
                            if version.identity is not None
                            else None
                        ),
                    }
                )
            version_reports.append(
                {
                    "version": version.version,
                    "metadata_observation": version.metadata_row,
                    "lookup": {
                        "provider": LOOKUP_PROVIDER_OPENALEX,
                        "status": version.lookup_status,
                        "outcome_status": version.lookup_outcome_status,
                        "outcome_reason": version.lookup_outcome_reason,
                        "unavailable_reason": version.lookup_unavailable_reason,
                        "observation_id": version.lookup_observation_id,
                        "observed_at": version.lookup_observed_at,
                        "works": version.lookup_works,
                        "attempted": bool(
                            version.attempts
                            or version.lookup_observation_id is not None
                        ),
                        "attempt_records": len(version.attempts),
                    },
                    "recall": {
                        "is_candidate": version.recall.is_candidate,
                        "reasons": list(version.recall.reasons),
                        "author_candidate_ids": list(
                            version.recall.author_candidate_ids
                        ),
                        "project_candidate_ids": list(
                            version.recall.project_candidate_ids
                        ),
                    },
                    "identity": (
                        _identity_payload(version.identity)
                        if version.identity is not None
                        else None
                    ),
                    "eligibility": {
                        "pre_analysis_eligible": version.eligible,
                        "reasons": list(version.eligibility_reasons),
                        "resolution_fingerprint": version.resolution_fingerprint,
                        "metadata_observation_fingerprint": version.metadata_fingerprint,
                        "registry_snapshot_id": (
                            version.identity.registry_snapshot_id
                            if version.identity is not None
                            else None
                        ),
                        "resolution_id": version.resolution_id,
                        "resolution_observed_at": version.resolution_observed_at,
                        "persisted_resolution_fingerprint": (
                            version.persisted_resolution_fingerprint
                        ),
                    },
                    "attempts": [dict(item) for item in version.attempts],
                    "repository_declarations": list(version.repository_declarations),
                    "repository_observations": list(version.repository_observations),
                    "analysis_results": [
                        {
                            "analysis_profile": item.analysis_profile,
                            "decision": item.decision,
                            "relevance": item.relevance,
                            "updated_at": item.updated_at,
                            "revision": item.revision,
                        }
                        for item in version.analysis_results
                    ],
                    "final_outcome": version.final_outcome,
                    "rejection_reasons": list(version.rejection_reasons),
                    "manifest_member": version.eligible,
                }
            )

        if any(version.analysis_results for version in paper.versions):
            counts_analyzed_papers += 1
        winner = select_publication_winner(
            candidates,
            current_profile=profile,
            legacy_profiles=legacy,
        )
        winner_payload = None
        if winner is not None:
            result = result_map[(winner.version, winner.analysis_profile)]
            winner_payload = {
                "arxiv_id": winner.arxiv_id,
                "version": winner.version,
                "analysis_profile": winner.analysis_profile,
                "decision": winner.decision,
                "relevance": winner.relevance,
                "updated_at": winner.updated_at,
                "analysis_revision": result.revision,
            }
        publication_reasons: set[str] = set()
        publishable = False
        winner_context = contexts[winner.version] if winner is not None else None
        if winner is None:
            publication_reasons.add("no_candidates")
        else:
            if winner.decision != "INCLUDE":
                publication_reasons.add("decision_not_include")
            if winner.decision not in ("INCLUDE",):
                publication_reasons.add("decision_not_configured")
            if winner_context is None or not winner_context.eligible:
                if winner_context is None or winner_context.identity is None:
                    publication_reasons.add("winner_evidence_missing")
                else:
                    publication_reasons.update(
                        winner_context.eligibility_reasons
                        or ("pre_analysis_ineligible",)
                    )
            elif (
                winner_context.metadata is None
                or winner_context.identity is None
            ):
                publication_reasons.add("winner_evidence_missing")
            elif winner.decision == "INCLUDE":
                publishable = True
        publication_report: dict[str, Any] = {
            "winner": winner_payload,
            "curated": publishable,
            "reasons": sorted(publication_reasons),
            "quality": None,
            "quality_rank": None,
        }
        if publishable and winner is not None and winner_context is not None:
            result = result_map[(winner.version, winner.analysis_profile)]
            projection_cutoff = cutoff
            try:
                projection = project_quality(
                    ScoringInput(
                        arxiv_id=paper.arxiv_id,
                        version=winner.version,
                        analysis_profile=winner.analysis_profile,
                        analysis_revision=result.revision,
                        relevance=winner.relevance,
                        decision=winner.decision,
                        identity=winner_context.identity,
                        repositories=winner_context.repositories,
                        venues=(),
                        evidence_cutoff_ms=projection_cutoff,
                    ),
                    registry,
                )
            except ScoringInputError as exc:
                raise ScreeningInputError(
                    "projection_failed",
                    f"{paper.arxiv_id} v{winner.version}: {exc}",
                ) from exc
            publication_report["quality"] = projection.to_dict()
            curated_pending.append(
                (projection, publication_report, paper, winner, winner_context, result)
            )
        paper_reports.append(
            {
                "arxiv_id": paper.arxiv_id,
                "paper_date": paper.paper_date,
                "latest_version": paper.latest_version,
                "categories": list(paper.categories),
                "jobs": list(paper.jobs),
                "versions": version_reports,
                "publication": publication_report,
            }
        )

    curated_pending.sort(key=lambda item: quality_sort_key(item[0]))
    curated_records: list[dict[str, Any]] = []
    for rank, (
        projection,
        publication_report,
        paper,
        winner,
        winner_context,
        result,
    ) in enumerate(curated_pending, start=1):
        publication_report["quality_rank"] = rank
        record = {
            "schema_version": CURATED_RECORD_SCHEMA_VERSION,
            "report_id": resolved_report_id,
            "batch_id": resolved_batch_id,
            "id": paper.arxiv_id,
            "arxiv_id": paper.arxiv_id,
            "version": winner.version,
            "date": paper.paper_date,
            "title": winner_context.metadata.title if winner_context.metadata else "",
            "summary": winner_context.metadata.summary if winner_context.metadata else "",
            "authors": (
                list(winner_context.metadata.authors)
                if winner_context.metadata is not None
                else []
            ),
            "analysis_profile": winner.analysis_profile,
            "analysis_revision": result.revision,
            "decision": winner.decision,
            "relevance": winner.relevance,
            "curated": True,
            "quality_rank": rank,
            "quality_score": projection.quality_score,
            "quality_coverage": projection.quality_coverage,
            "quality_rule_version": projection.quality_rule_version,
            "quality_components": projection.to_dict()["quality_components"],
            "quality_tags": list(projection.quality_tags),
            "registry_snapshot_id": registry.snapshot_id,
            "evidence_cutoff_ms": cutoff,
            "input_fingerprint": projection.input_fingerprint,
            "identity": {
                "status": winner_context.identity.identity_status,
                "evidence_cutoff_ms": winner_context.identity.evidence_cutoff_ms,
                "resolution_fingerprint": (
                    winner_context.identity.resolution_fingerprint
                ),
                "metadata_observation_fingerprint": winner_context.metadata_fingerprint,
                "matched_entity_ids": list(
                    winner_context.identity.matched_entity_ids
                ),
            },
        }
        curated_records.append(record)

    manifest_authorizations.sort(key=lambda item: (item.arxiv_id, item.version))
    try:
        manifest = build_authorization_manifest(
            batch_id=resolved_batch_id,
            report_id=resolved_report_id,
            source=source,
            entries=manifest_authorizations,
        )
    except AuthorizationManifestError as exc:
        raise ScreeningInputError(
            "manifest_generation_failed", str(exc)
        ) from exc
    sample_limit = non_candidate_sample_size
    observed_non_candidates.sort(key=lambda item: (item["arxiv_id"], item["version"]))
    sample = observed_non_candidates[:sample_limit]
    sample_available = bool(observed_non_candidates) and sample_limit > 0
    if sample_limit == 0:
        sample_reason = "sample_disabled"
    elif versions_with_identity_evidence == 0:
        sample_reason = "no_observed_evidence"
    elif not observed_non_candidates:
        sample_reason = "no_observed_non_candidates"
    elif len(sample) < sample_limit:
        sample_reason = "insufficient_observed_non_candidates"
    elif any(not item["sufficient_label"] for item in sample):
        sample_reason = "insufficient_labeled_evidence"
    else:
        sample_reason = None
    recall_estimate_available = (
        sample_available
        and len(sample) >= sample_limit
        and all(item["sufficient_label"] for item in sample)
    )
    non_candidate_sample = {
        "available": sample_available,
        "recall_estimate_available": recall_estimate_available,
        "requested": sample_limit,
        "denominator_versions": counts_total_versions,
        "versions_with_identity_evidence": versions_with_identity_evidence,
        "observed_non_candidates": len(observed_non_candidates),
        "sampled": len(sample),
        "labeled_sampled": sum(1 for item in sample if item["sufficient_label"]),
        "shortfall": max(0, sample_limit - len(sample)),
        "reason": sample_reason,
        "sample": sample,
    }
    totals_ok = (
        sum(outcome_counts.values()) == counts_total_versions
        and sum(lookup_status_counts.values()) == counts_total_versions
        and len(manifest["entries"]) == counts_eligible
        and reconciliation["jobs"]["total"]
        == sum(reconciliation["jobs"]["status_counts"].values())
    )
    if not totals_ok:
        raise ScreeningInputError(
            "inconsistent_snapshot", "report totals failed reconciliation"
        )
    all_versions = [v for p in snapshot_papers for v in p.versions]
    evidence_availability = {
        "denominator_versions": counts_total_versions,
        "versions_with_verified_metadata": sum(
            1 for v in all_versions if v.metadata is not None
        ),
        "versions_with_resolution": sum(
            1 for v in all_versions if v.resolution_id is not None
        ),
        "versions_with_identity_evidence": versions_with_identity_evidence,
        "lookup_found": lookup_status_counts[LOOKUP_STATUS_FOUND],
        "lookup_not_found": lookup_status_counts[LOOKUP_STATUS_NOT_FOUND],
        "lookup_incomplete": lookup_status_counts[LOOKUP_STATUS_INCOMPLETE],
        "lookup_mismatched": lookup_status_counts[LOOKUP_STATUS_MISMATCHED],
        "lookup_unavailable": lookup_status_counts["unavailable"],
        "lookup_unresolved": lookup_status_counts[LOOKUP_STATUS_UNRESOLVED],
        "pre_analysis_eligible_versions": counts_eligible,
        "not_manifest_versions": counts_total_versions - counts_eligible,
        "manifest_entries": len(manifest["entries"]),
        "non_candidate_sample_requested": non_candidate_sample["requested"],
        "non_candidate_sample_sampled": non_candidate_sample["sampled"],
        "non_candidate_sample_shortfall": non_candidate_sample["shortfall"],
    }
    report = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "report_id": resolved_report_id,
        "batch_id": resolved_batch_id,
        "source": source,
        "reconciliation": {
            **reconciliation,
            "validation": {
                "versions": counts_total_versions,
                "latest_versions_present": len(snapshot_papers),
                "final_outcomes_total": sum(outcome_counts.values()),
                "lookup_total": sum(lookup_status_counts.values()),
                "eligible_versions": counts_eligible,
                "manifest_entries": len(manifest["entries"]),
                "jobs_total": reconciliation["jobs"]["total"],
                "job_status_total": sum(
                    reconciliation["jobs"]["status_counts"].values()
                ),
                "snapshot_unmodified": digest_before == digest_after,
                "consistent": totals_ok,
            },
        },
        "evidence_availability": evidence_availability,
        "counts": {
            "papers": len(paper_reports),
            "versions": counts_total_versions,
            "recalled_versions": counts_recalled,
            "pre_analysis_eligible_versions": counts_eligible,
            "manifest_entries": len(manifest["entries"]),
            "analyzed_papers": counts_analyzed_papers,
            "curated_records": len(curated_records),
            "final_outcome_counts": {
                outcome: outcome_counts[outcome] for outcome in FINAL_OUTCOMES
            },
            "recall_signal_counts": {
                reason: recall_signal_counts[reason]
                for reason in sorted(recall_signal_counts)
            },
            "lookup_status_counts": dict(lookup_status_counts),
            "identity_status_counts": {
                status: identity_status_counts[status]
                for status in sorted(identity_status_counts)
            },
            "job_status_counts": dict(reconciliation["jobs"]["status_counts"]),
        },
        "non_candidate_sample": non_candidate_sample,
        "papers": paper_reports,
    }
    report_path = Path(output_dir) / "report.json"
    manifest_path = Path(output_dir) / "manifest.json"
    curated_path = Path(output_dir) / "curated.jsonl"
    report_text = (
        json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
        + "\n"
    )
    manifest_text = (
        json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
        + "\n"
    )
    curated_text = "".join(
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        + "\n"
        for record in curated_records
    )
    _assert_snapshot_self_contained(snapshot_file)
    if _snapshot_digest(snapshot_file) != digest_before:
        raise ScreeningInputError("snapshot_changed", "snapshot changed before output")
    _write_outputs_safely(
        output_dir,
        {
            "report.json": report_text,
            "manifest.json": manifest_text,
            "curated.jsonl": curated_text,
        },
        protected_inputs,
    )
    return ScreeningRun(
        report=report,
        manifest=manifest,
        curated_records=tuple(curated_records),
        report_path=report_path,
        manifest_path=manifest_path,
        curated_path=curated_path,
    )


__all__ = ["LOOKUP_STATUS_UNRESOLVED", "screen_snapshot"]
