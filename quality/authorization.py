"""Authorization manifest v1 validation, transactional application, and freshness checks."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from quality.identity import pre_analysis_eligible
from quality.identity_models import (
    AUTHORIZATION_STATE_ACTIVE,
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    IDENTITY_RESOLUTION_RULE_VERSION,
    IDENTITY_STATUS_VERIFIED,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    PROVIDER_SEMANTIC_SCHOLAR,
    QUALIFYING_ENDORSEMENTS,
    AnalysisAuthorization,
    IdentityContractError,
    PaperMetadata,
    canonical_arxiv_identity,
    metadata_observation_fingerprint,
)
from quality.identity_storage import (
    IdentityStorageError,
    persist_authorization_batch,
    revoke_authorization_batch,
)
from quality.identity_worker_payload import (
    IdentityWorkerError,
    _deserialize_semantic_scholar_observations,
    _deserialize_work_observations,
)
from quality.models import MAX_MANIFEST_JSON_DEPTH
from quality.registry import RegistryBundle, load_registry_bundle
from storage.schema import dumps_json_strict

AUTHORIZATION_MANIFEST_SCHEMA_VERSION = 1
MANIFEST_ID_PREFIX = "manifest-v1-"
MAX_AUTHORIZATION_MANIFEST_BYTES = 1024 * 1024
MAX_MANIFEST_ENTRIES = 10000
_FINGERPRINT_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")
_MANIFEST_ID_RE = re.compile(r"\Amanifest-v1-[0-9a-f]{16}\Z")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_MANIFEST_KEYS = frozenset(
    {"schema_version", "batch_id", "report_id", "source", "entries", "manifest_id"}
)
_ENTRY_REQUIRED_KEYS = frozenset(
    {
        "batch_id",
        "report_id",
        "arxiv_id",
        "version",
        "analysis_profile",
        "resolution_fingerprint",
        "metadata_observation_fingerprint",
        "registry_snapshot_id",
        "identity_rule_version",
        "eligibility_rule_version",
        "state",
    }
)
_ENTRY_ALLOWED_KEYS = _ENTRY_REQUIRED_KEYS | {"expires_at_ms"}


class AuthorizationManifestError(IdentityStorageError):
    """Rejected authorization manifest or freshness validation."""


@dataclass(frozen=True)
class AuthorizationManifest:
    schema_version: int
    batch_id: str
    report_id: str
    source: Mapping[str, Any]
    entries: tuple[AnalysisAuthorization, ...]
    manifest_id: str
    entry_expiry_present: tuple[bool, ...] = ()


def _json_depth_exceeds(value: Any, maximum: int) -> bool:
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        current, depth = stack.pop()
        if depth > maximum:
            return True
        if isinstance(current, Mapping):
            stack.extend((child, depth + 1) for child in current.values())
        elif isinstance(current, list):
            stack.extend((child, depth + 1) for child in current)
    return False


def _strict_json_loads(raw: str) -> Any:
    def reject_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key {key!r}")
            result[key] = value
        return result

    def reject_constant(token: str) -> Any:
        raise ValueError(f"invalid JSON constant {token!r}")

    try:
        parsed = json.loads(
            raw,
            object_pairs_hook=reject_pairs,
            parse_constant=reject_constant,
        )
    except RecursionError as exc:
        raise ValueError("JSON nesting exceeds limit") from exc
    if _json_depth_exceeds(parsed, MAX_MANIFEST_JSON_DEPTH):
        raise ValueError("JSON nesting exceeds limit")
    return parsed


def _hash_canonical(payload: Mapping[str, Any]) -> str:
    try:
        data = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise AuthorizationManifestError(
            "invalid_manifest", "manifest must be strict JSON"
        ) from exc
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def resolve_active_registry(
    registry: RegistryBundle | str | os.PathLike[str] | None = None,
    *,
    registry_path: str | os.PathLike[str] | None = None,
    active_registry_snapshot_id: str | None = None,
) -> tuple[RegistryBundle | None, str | None]:
    """Resolve the independently trusted active registry and optional snapshot pin."""
    bundle: RegistryBundle | None = None
    effective_path = registry_path
    if isinstance(registry, RegistryBundle):
        if effective_path is not None:
            return None, "active_registry_unavailable"
        bundle = registry
    elif registry is not None:
        if effective_path is not None:
            return None, "active_registry_unavailable"
        effective_path = registry  # type: ignore[assignment]
    if bundle is None:
        if effective_path is None:
            return None, "active_registry_unavailable"
        try:
            bundle = load_registry_bundle(Path(effective_path))
        except Exception:
            return None, "active_registry_unavailable"
    if active_registry_snapshot_id is not None:
        if (
            not isinstance(active_registry_snapshot_id, str)
            or not _FINGERPRINT_RE.fullmatch(active_registry_snapshot_id)
        ):
            return None, "active_registry_unavailable"
        if bundle.snapshot_id != active_registry_snapshot_id:
            return None, "active_registry_mismatch"
    return bundle, None


def _require_text(value: Any, code: str, field: str) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > 512
        or _CONTROL_RE.search(value)
    ):
        raise AuthorizationManifestError(code, f"{field} must be a bounded non-empty string")
    return value


def _require_int(value: Any, code: str, field: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise AuthorizationManifestError(code, f"{field} must be an integer >= {minimum}")
    return int(value)


def _require_fingerprint(value: Any, code: str, field: str) -> str:
    if not isinstance(value, str) or not _FINGERPRINT_RE.fullmatch(value):
        raise AuthorizationManifestError(code, f"{field} must be a sha256 fingerprint")
    return value


def _coerce_manifest_payload(source: Any) -> Mapping[str, Any]:
    if isinstance(source, Mapping):
        payload = source
    elif isinstance(source, (bytes, bytearray, str, os.PathLike)):
        if isinstance(source, os.PathLike):
            path = Path(source)
            try:
                if path.stat().st_size > MAX_AUTHORIZATION_MANIFEST_BYTES:
                    raise AuthorizationManifestError(
                        "manifest_too_large", "manifest exceeds byte ceiling"
                    )
                raw_bytes = path.read_bytes()
            except AuthorizationManifestError:
                raise
            except OSError as exc:
                raise AuthorizationManifestError(
                    "invalid_manifest_source", f"cannot read manifest: {exc}"
                ) from exc
        elif isinstance(source, (bytes, bytearray)):
            raw_bytes = bytes(source)
        else:
            raw_bytes = source.encode("utf-8")
        if len(raw_bytes) > MAX_AUTHORIZATION_MANIFEST_BYTES:
            raise AuthorizationManifestError(
                "manifest_too_large", "manifest exceeds byte ceiling"
            )
        try:
            raw_text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise AuthorizationManifestError(
                "invalid_manifest", "manifest must be UTF-8"
            ) from exc
        try:
            payload = _strict_json_loads(raw_text)
        except (TypeError, ValueError, RecursionError) as exc:
            raise AuthorizationManifestError(
                "invalid_manifest", f"manifest JSON is invalid: {exc}"
            ) from exc
    else:
        raise AuthorizationManifestError(
            "invalid_manifest_source", "manifest must be a mapping, JSON text, bytes, or path"
        )
    if not isinstance(payload, Mapping):
        raise AuthorizationManifestError("invalid_manifest", "manifest must be a JSON object")
    if isinstance(source, Mapping):
        try:
            encoded = json.dumps(
                payload,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        except (TypeError, ValueError, RecursionError) as exc:
            raise AuthorizationManifestError(
                "invalid_manifest", "manifest must be strict JSON"
            ) from exc
        if len(encoded) > MAX_AUTHORIZATION_MANIFEST_BYTES:
            raise AuthorizationManifestError(
                "manifest_too_large", "manifest exceeds byte ceiling"
            )
    if _json_depth_exceeds(payload, MAX_MANIFEST_JSON_DEPTH):
        raise AuthorizationManifestError(
            "invalid_manifest", "manifest exceeds nesting limit"
        )
    return payload


def _parse_entry(
    raw: Any, *, batch_id: str, report_id: str
) -> AnalysisAuthorization:
    if not isinstance(raw, Mapping):
        raise AuthorizationManifestError("invalid_manifest_entry", "entry must be an object")
    keys = set(raw.keys())
    if not _ENTRY_REQUIRED_KEYS.issubset(keys) or not keys.issubset(_ENTRY_ALLOWED_KEYS):
        raise AuthorizationManifestError(
            "invalid_manifest_entry", "entry fields do not match manifest v1"
        )
    entry_batch = _require_text(raw["batch_id"], "invalid_manifest_entry", "batch_id")
    entry_report = _require_text(raw["report_id"], "invalid_manifest_entry", "report_id")
    if entry_batch != batch_id or entry_report != report_id:
        raise AuthorizationManifestError(
            "invalid_manifest_entry", "entry batch/report disagrees with manifest"
        )
    raw_arxiv = raw["arxiv_id"]
    version = _require_int(raw["version"], "invalid_manifest_entry", "version", minimum=1)
    if not isinstance(raw_arxiv, str) or not raw_arxiv.strip():
        raise AuthorizationManifestError("invalid_manifest_entry", "invalid arxiv_id")
    try:
        base, canonical_version = canonical_arxiv_identity(raw_arxiv, version)
    except IdentityContractError as exc:
        raise AuthorizationManifestError("invalid_manifest_entry", str(exc)) from exc
    if base != raw_arxiv or canonical_version != version:
        raise AuthorizationManifestError(
            "invalid_manifest_entry", "entry must use canonical base/version"
        )
    profile = _require_text(
        raw["analysis_profile"], "invalid_manifest_entry", "analysis_profile"
    )
    resolution_fp = _require_fingerprint(
        raw["resolution_fingerprint"],
        "invalid_manifest_entry",
        "resolution_fingerprint",
    )
    metadata_fp = _require_fingerprint(
        raw["metadata_observation_fingerprint"],
        "invalid_manifest_entry",
        "metadata_observation_fingerprint",
    )
    registry_id = _require_fingerprint(
        raw["registry_snapshot_id"], "invalid_manifest_entry", "registry_snapshot_id"
    )
    identity_rule = _require_text(
        raw["identity_rule_version"],
        "invalid_manifest_entry",
        "identity_rule_version",
    )
    eligibility_rule = _require_text(
        raw["eligibility_rule_version"],
        "invalid_manifest_entry",
        "eligibility_rule_version",
    )
    if raw["state"] != AUTHORIZATION_STATE_ACTIVE:
        raise AuthorizationManifestError(
            "authorization_not_active", "manifest entries must be active"
        )
    expires_raw = raw.get("expires_at_ms")
    expires = (
        None
        if expires_raw is None
        else _require_int(
            expires_raw, "invalid_manifest_entry", "expires_at_ms", minimum=0
        )
    )
    return AnalysisAuthorization(
        batch_id=entry_batch,
        report_id=entry_report,
        arxiv_id=base,
        version=version,
        analysis_profile=profile,
        resolution_fingerprint=resolution_fp,
        metadata_observation_fingerprint=metadata_fp,
        registry_snapshot_id=registry_id,
        identity_rule_version=identity_rule,
        eligibility_rule_version=eligibility_rule,
        state=AUTHORIZATION_STATE_ACTIVE,
        expires_at_ms=expires,
    )


def parse_authorization_manifest(source: Any) -> AuthorizationManifest:
    """Validate and normalize an immutable manifest v1 document."""
    if isinstance(source, AuthorizationManifest):
        if source.entry_expiry_present and len(source.entry_expiry_present) != len(
            source.entries
        ):
            raise AuthorizationManifestError(
                "invalid_manifest_entry", "entry expiry presence does not match entries"
            )
        presence = (
            source.entry_expiry_present
            if source.entry_expiry_present
            else tuple(True for _ in source.entries)
        )
        reconstructed_entries = []
        for entry, has_expiry in zip(source.entries, presence):
            if not has_expiry and entry.expires_at_ms is not None:
                raise AuthorizationManifestError(
                    "invalid_manifest_entry",
                    "omitted expires_at_ms must still have no value",
                )
            reconstructed_entries.append(
                _authorization_to_dict(entry, include_expires=has_expiry)
            )
        source = {
            "schema_version": source.schema_version,
            "batch_id": source.batch_id,
            "report_id": source.report_id,
            "source": source.source,
            "entries": reconstructed_entries,
            "manifest_id": source.manifest_id,
        }
    payload = _coerce_manifest_payload(source)
    try:
        json.dumps(payload, allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise AuthorizationManifestError(
            "invalid_manifest", "manifest must be strict JSON"
        ) from exc
    if set(payload.keys()) != _MANIFEST_KEYS:
        raise AuthorizationManifestError(
            "invalid_manifest", "manifest fields do not match manifest v1"
        )
    schema_version = payload["schema_version"]
    if (
        isinstance(schema_version, bool)
        or not isinstance(schema_version, int)
        or schema_version != AUTHORIZATION_MANIFEST_SCHEMA_VERSION
    ):
        raise AuthorizationManifestError(
            "unsupported_manifest_version", "unsupported authorization manifest version"
        )
    batch_id = _require_text(payload["batch_id"], "invalid_manifest", "batch_id")
    report_id = _require_text(payload["report_id"], "invalid_manifest", "report_id")
    source_label = payload["source"]
    if not isinstance(source_label, Mapping):
        raise AuthorizationManifestError(
            "invalid_manifest", "manifest source must be an object"
        )
    entries_raw = payload["entries"]
    if not isinstance(entries_raw, list):
        raise AuthorizationManifestError("invalid_manifest", "manifest entries must be a list")
    if len(entries_raw) > MAX_MANIFEST_ENTRIES:
        raise AuthorizationManifestError("manifest_too_large", "too many manifest entries")
    manifest_id = payload["manifest_id"]
    if not isinstance(manifest_id, str) or not _MANIFEST_ID_RE.fullmatch(manifest_id):
        raise AuthorizationManifestError("invalid_manifest_id", "invalid manifest id")
    base_payload = {key: value for key, value in payload.items() if key != "manifest_id"}
    expected_id = MANIFEST_ID_PREFIX + _hash_canonical(base_payload).split(":", 1)[1][:16]
    if manifest_id != expected_id:
        raise AuthorizationManifestError(
            "manifest_digest_mismatch", "manifest id does not match canonical contents"
        )
    entries_list: list[AnalysisAuthorization] = []
    expiry_presence: list[bool] = []
    seen: set[tuple[str, int, str]] = set()
    for raw_entry in entries_raw:
        entry = _parse_entry(raw_entry, batch_id=batch_id, report_id=report_id)
        key = (entry.arxiv_id, entry.version, entry.analysis_profile)
        if key in seen:
            raise AuthorizationManifestError(
                "duplicate_manifest_entry", "duplicate authorization member in manifest"
            )
        seen.add(key)
        entries_list.append(entry)
        expiry_presence.append("expires_at_ms" in raw_entry)
    source_dict = dict(source_label)
    snap_marker = source_dict.get("registry_snapshot_id")
    if snap_marker is not None:
        marker_fp = _require_fingerprint(
            snap_marker, "manifest_source_mismatch", "source.registry_snapshot_id"
        )
        if any(entry.registry_snapshot_id != marker_fp for entry in entries_list):
            raise AuthorizationManifestError(
                "manifest_source_mismatch", "entry registry snapshot disagrees with source"
            )
    for field, attr in (
        ("identity_rule_version", "identity_rule_version"),
        ("eligibility_rule_version", "eligibility_rule_version"),
    ):
        marker = source_dict.get(field)
        if marker is not None:
            marker_text = _require_text(marker, "manifest_source_mismatch", f"source.{field}")
            if any(getattr(entry, attr) != marker_text for entry in entries_list):
                raise AuthorizationManifestError(
                    "manifest_source_mismatch", f"entry {field} disagrees with source"
                )
    profile_marker = source_dict.get("profile")
    if profile_marker is not None:
        profile_text = _require_text(
            profile_marker, "manifest_source_mismatch", "source.profile"
        )
        if any(entry.analysis_profile != profile_text for entry in entries_list):
            raise AuthorizationManifestError(
                "manifest_source_mismatch", "entry profile disagrees with source"
            )
    return AuthorizationManifest(
        schema_version=schema_version,
        batch_id=batch_id,
        report_id=report_id,
        source=source_dict,
        entries=tuple(entries_list),
        manifest_id=manifest_id,
        entry_expiry_present=tuple(expiry_presence),
    )


def _authorization_to_dict(
    authorization: AnalysisAuthorization, *, include_expires: bool = True
) -> dict[str, Any]:
    result = {
        "batch_id": authorization.batch_id,
        "report_id": authorization.report_id,
        "arxiv_id": authorization.arxiv_id,
        "version": authorization.version,
        "analysis_profile": authorization.analysis_profile,
        "resolution_fingerprint": authorization.resolution_fingerprint,
        "metadata_observation_fingerprint": (
            authorization.metadata_observation_fingerprint
        ),
        "registry_snapshot_id": authorization.registry_snapshot_id,
        "identity_rule_version": authorization.identity_rule_version,
        "eligibility_rule_version": authorization.eligibility_rule_version,
        "state": authorization.state,
    }
    if include_expires:
        result["expires_at_ms"] = authorization.expires_at_ms
    return result


def build_authorization_manifest(
    *,
    batch_id: str,
    report_id: str,
    source: Mapping[str, Any] | None,
    entries: Sequence[AnalysisAuthorization],
) -> dict[str, Any]:
    """Build a canonical manifest v1 document from authorization objects."""
    if isinstance(entries, (str, bytes, bytearray)) or not isinstance(entries, Sequence):
        raise AuthorizationManifestError("invalid_manifest", "entries must be a sequence")
    entry_dicts = []
    for entry in entries:
        if not isinstance(entry, AnalysisAuthorization):
            raise AuthorizationManifestError(
                "invalid_manifest_entry", "entries must be AnalysisAuthorization values"
            )
        entry_dicts.append(_authorization_to_dict(entry))
    base_payload: dict[str, Any] = {
        "schema_version": AUTHORIZATION_MANIFEST_SCHEMA_VERSION,
        "batch_id": batch_id,
        "report_id": report_id,
        "source": dict(source or {}),
        "entries": entry_dicts,
    }
    manifest_id = MANIFEST_ID_PREFIX + _hash_canonical(base_payload).split(":", 1)[1][:16]
    manifest = {"manifest_id": manifest_id, **base_payload}
    parse_authorization_manifest(manifest)
    return manifest


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _resolve_now(now_ms: int | None) -> int:
    if now_ms is None:
        return _default_now_ms()
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        raise AuthorizationManifestError(
            "invalid_timestamp", "now_ms must be a non-negative integer"
        )
    return now_ms


def load_current_verified_metadata(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    as_of_ms: int | None = None,
) -> PaperMetadata | None:
    """Load the latest arXiv metadata observation only when it is verified exact."""
    sql = """SELECT pv.title, pv.summary, pv.authors_json, pv.content_hash,
                  mo.observation_id, mo.comments, mo.journal_ref, mo.doi,
                  mo.observed_at, mo.source, mo.source_version, mo.fetch_token,
                  mo.revision, mo.identity_provenance
           FROM paper_versions pv
           JOIN quality_arxiv_metadata_observations mo
             ON mo.arxiv_id = pv.arxiv_id AND mo.version = pv.version
           WHERE pv.arxiv_id=? AND pv.version=?
             AND mo.source='arxiv'
             AND mo.observation_id = (
                 SELECT o2.observation_id
                 FROM quality_arxiv_metadata_observations o2
                 WHERE o2.arxiv_id=pv.arxiv_id AND o2.version=pv.version
                   AND o2.source='arxiv'"""
    params: list[object] = [arxiv_id, int(version)]
    if as_of_ms is not None:
        sql += " AND o2.observed_at <= ?"
        params.append(int(as_of_ms))
    sql += """ ORDER BY o2.fetch_token DESC, o2.observation_id DESC
                 LIMIT 1
             )
           LIMIT 1"""
    row = conn.execute(sql, tuple(params)).fetchone()
    if row is None:
        return None
    if row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return None
    if row["source"] != "arxiv":
        return None
    try:
        authors = _strict_json_loads(str(row["authors_json"]))
    except (TypeError, ValueError):
        return None
    if not isinstance(authors, list) or any(not isinstance(a, str) for a in authors):
        return None
    try:
        return PaperMetadata(
            arxiv_id=str(arxiv_id),
            version=int(version),
            title=str(row["title"]),
            summary=str(row["summary"]),
            authors=tuple(authors),
            content_hash=str(row["content_hash"]),
            comments=row["comments"],
            journal_ref=row["journal_ref"],
            doi=row["doi"],
            observation_id=row["observation_id"],
            source=str(row["source"]),
            source_version=str(row["source_version"]),
            fetch_token=row["fetch_token"],
            revision=row["revision"],
            observed_at=row["observed_at"],
            identity_provenance=str(row["identity_provenance"]),
        )
    except (IdentityContractError, TypeError, ValueError):
        return None


def _load_latest_verified_semantic_scholar_observations(
    conn: sqlite3.Connection,
    metadata: PaperMetadata,
    expected_metadata_fingerprint: str,
    *,
    as_of_ms: int | None = None,
) -> tuple[Any, ...]:
    sql = """SELECT observation_id, fetch_token, observed_at, source_version,
                  identity_provenance, normalized_payload_json
           FROM quality_identity_observations
           WHERE arxiv_id=? AND version=? AND provider=?"""
    params: list[object] = [
        metadata.arxiv_id,
        metadata.version,
        PROVIDER_SEMANTIC_SCHOLAR,
    ]
    if as_of_ms is not None:
        sql += " AND observed_at <= ?"
        params.append(int(as_of_ms))
    sql += " ORDER BY fetch_token DESC, observation_id DESC LIMIT 1"
    row = conn.execute(sql, tuple(params)).fetchone()
    if row is None:
        return ()
    if row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return ()
    try:
        payload = _strict_json_loads(str(row["normalized_payload_json"]))
    except (TypeError, ValueError, RecursionError):
        return ()
    if not isinstance(payload, dict):
        return ()
    if payload.get("metadata_observation_fingerprint") != expected_metadata_fingerprint:
        return ()
    if payload.get("metadata_observation_id") != metadata.observation_id:
        return ()
    try:
        return _deserialize_semantic_scholar_observations(
            payload,
            row_id=int(row["observation_id"]),
            row_observed_at=int(row["observed_at"]),
            row_fetch_token=int(row["fetch_token"]),
            row_source_version=str(row["source_version"]),
            row_provenance=str(row["identity_provenance"]),
            expected_arxiv_id=metadata.arxiv_id,
            expected_version=metadata.version,
        )
    except (IdentityWorkerError, TypeError, ValueError, RecursionError):
        return ()


def _load_latest_verified_observations(
    conn: sqlite3.Connection,
    metadata: PaperMetadata,
    expected_metadata_fingerprint: str,
    *,
    as_of_ms: int | None = None,
) -> tuple[Any, ...] | None:
    sql = """SELECT observation_id, fetch_token, observed_at, source_version,
                  identity_provenance, normalized_payload_json
           FROM quality_identity_observations
           WHERE arxiv_id=? AND version=? AND provider='openalex'"""
    params: list[object] = [metadata.arxiv_id, metadata.version]
    if as_of_ms is not None:
        sql += " AND observed_at <= ?"
        params.append(int(as_of_ms))
    sql += " ORDER BY fetch_token DESC, observation_id DESC LIMIT 1"
    row = conn.execute(sql, tuple(params)).fetchone()
    if row is None:
        return None
    if row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return None
    try:
        payload = _strict_json_loads(str(row["normalized_payload_json"]))
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("metadata_observation_fingerprint") != expected_metadata_fingerprint:
        return None
    if payload.get("metadata_observation_id") != metadata.observation_id:
        return None
    if payload.get("metadata_doi") != metadata.doi:
        return None
    if payload.get("requested_arxiv_id") != metadata.arxiv_id:
        return None
    if payload.get("requested_version") != metadata.version:
        return None
    try:
        openalex_observations = _deserialize_work_observations(
            payload,
            row_id=int(row["observation_id"]),
            row_observed_at=int(row["observed_at"]),
            row_fetch_token=int(row["fetch_token"]),
            row_source_version=str(row["source_version"]),
            row_provenance=str(row["identity_provenance"]),
            expected_arxiv_id=metadata.arxiv_id,
            expected_version=metadata.version,
        )
    except (IdentityWorkerError, TypeError, ValueError):
        return None
    supplemental = _load_latest_verified_semantic_scholar_observations(
        conn,
        metadata,
        expected_metadata_fingerprint,
        as_of_ms=as_of_ms,
    )
    return (*openalex_observations, *supplemental)


def load_current_verified_observations(
    conn: sqlite3.Connection,
    metadata: PaperMetadata,
    expected_metadata_fingerprint: str,
    *,
    as_of_ms: int | None = None,
) -> tuple[Any, ...] | None:
    """Public wrapper for reconstructing verified provider Work observations."""
    return _load_latest_verified_observations(
        conn,
        metadata,
        expected_metadata_fingerprint,
        as_of_ms=as_of_ms,
    )


def _load_latest_resolution(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    as_of_ms: int | None = None,
) -> sqlite3.Row | None:
    sql = """SELECT * FROM quality_identity_resolutions
             WHERE arxiv_id=? AND version=?"""
    params: list[object] = [arxiv_id, int(version)]
    if as_of_ms is not None:
        sql += " AND observed_at <= ?"
        params.append(int(as_of_ms))
    sql += " ORDER BY resolution_id DESC LIMIT 1"
    return conn.execute(sql, tuple(params)).fetchone()


def _validate_resolution_row(
    row: sqlite3.Row,
    *,
    arxiv_id: str,
    version: int,
    resolution_fingerprint: str,
    metadata_fingerprint: str,
    registry_snapshot_id: str,
    identity_rule_version: str,
    eligibility_rule_version: str,
    expected_resolution_id: int | None,
    active_registry_snapshot_id: str | None,
) -> tuple[bool, str | None]:
    if expected_resolution_id is not None and int(row["resolution_id"]) != expected_resolution_id:
        return False, "stale_resolution"
    if row["arxiv_id"] != arxiv_id or int(row["version"]) != version:
        return False, "resolution_identity_mismatch"
    if row["identity_rule_version"] != identity_rule_version:
        return False, "rule_version_changed"
    if row["eligibility_rule_version"] != eligibility_rule_version:
        return False, "rule_version_changed"
    if identity_rule_version != IDENTITY_RESOLUTION_RULE_VERSION:
        return False, "rule_version_changed"
    if eligibility_rule_version != PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION:
        return False, "rule_version_changed"
    if row["registry_snapshot_id"] != registry_snapshot_id:
        return False, "registry_snapshot_changed"
    if (
        active_registry_snapshot_id is not None
        and row["registry_snapshot_id"] != active_registry_snapshot_id
    ):
        return False, "active_registry_mismatch"
    if row["resolution_fingerprint"] != resolution_fingerprint:
        return False, "resolution_fingerprint_mismatch"
    if row["metadata_observation_fingerprint"] != metadata_fingerprint:
        return False, "metadata_fingerprint_mismatch"
    if (
        row["identity_status"] != IDENTITY_STATUS_VERIFIED
        or row["identity_provenance"] != IDENTITY_PROVENANCE_VERIFIED_EXACT
        or int(row["pre_analysis_eligible"]) != 1
    ):
        return False, "resolution_not_eligible"
    try:
        conflicts = _strict_json_loads(str(row["conflicts_json"]))
        reasons = _strict_json_loads(str(row["eligibility_reasons_json"]))
        resolution_payload = _strict_json_loads(str(row["resolution_json"]))
    except (TypeError, ValueError):
        return False, "invalid_resolution_payload"
    if conflicts != [] or reasons != []:
        return False, "resolution_not_eligible"
    if not isinstance(resolution_payload, dict):
        return False, "invalid_resolution_payload"
    binding_checks = (
        (resolution_payload.get("arxiv_id"), arxiv_id),
        (resolution_payload.get("version"), version),
        (
            resolution_payload.get("resolution_fingerprint"),
            resolution_fingerprint,
        ),
        (
            resolution_payload.get("registry_snapshot_id"),
            registry_snapshot_id,
        ),
        (resolution_payload.get("identity_status"), IDENTITY_STATUS_VERIFIED),
        (
            resolution_payload.get("identity_provenance"),
            IDENTITY_PROVENANCE_VERIFIED_EXACT,
        ),
        (resolution_payload.get("conflicts"), []),
    )
    if any(actual != expected for actual, expected in binding_checks):
        return False, "resolution_payload_binding_mismatch"
    cutoff = row["evidence_cutoff_ms"]
    if isinstance(cutoff, bool) or (
        cutoff is not None and not isinstance(cutoff, int)
    ):
        return False, "invalid_resolution_payload"
    if resolution_payload.get("evidence_cutoff_ms") != cutoff:
        return False, "resolution_payload_binding_mismatch"
    endorsements = resolution_payload.get("endorsements")
    if (
        not isinstance(endorsements, list)
        or not endorsements
        or any(
            not isinstance(token, str) or token not in QUALIFYING_ENDORSEMENTS
            for token in endorsements
        )
    ):
        return False, "resolution_endorsement_invalid"
    return True, None


def validate_authorization_current(
    conn: sqlite3.Connection,
    authorization: AnalysisAuthorization,
    *,
    now_ms: int,
    active_registry_snapshot_id: str | None = None,
    expected_resolution_id: int | None = None,
    registry: RegistryBundle | str | os.PathLike[str] | None = None,
    registry_path: str | os.PathLike[str] | None = None,
    as_of_ms: int | None = None,
) -> tuple[bool, str | None]:
    """Validate one approval against current metadata, evidence, and latest resolution."""
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        return False, "invalid_timestamp"
    if not isinstance(authorization, AnalysisAuthorization):
        return False, "invalid_authorization"
    for field in (
        "resolution_fingerprint",
        "metadata_observation_fingerprint",
        "registry_snapshot_id",
    ):
        value = getattr(authorization, field)
        if not isinstance(value, str) or not _FINGERPRINT_RE.fullmatch(value):
            return False, "invalid_authorization"
    if authorization.state != AUTHORIZATION_STATE_ACTIVE:
        return False, "authorization_not_active"
    if (
        authorization.identity_rule_version != IDENTITY_RESOLUTION_RULE_VERSION
        or authorization.eligibility_rule_version
        != PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION
    ):
        return False, "rule_version_changed"
    bundle, registry_reason = resolve_active_registry(
        registry,
        registry_path=registry_path,
        active_registry_snapshot_id=active_registry_snapshot_id,
    )
    if bundle is None:
        return False, registry_reason or "active_registry_unavailable"
    if authorization.registry_snapshot_id != bundle.snapshot_id:
        return False, "active_registry_mismatch"
    if authorization.expires_at_ms is not None:
        if (
            isinstance(authorization.expires_at_ms, bool)
            or not isinstance(authorization.expires_at_ms, int)
        ):
            return False, "invalid_authorization"
        if now_ms >= authorization.expires_at_ms:
            return False, "authorization_expired"
    try:
        base, version = canonical_arxiv_identity(
            authorization.arxiv_id, authorization.version
        )
    except IdentityContractError:
        return False, "invalid_authorization"
    if base != authorization.arxiv_id or version != authorization.version:
        return False, "invalid_authorization"
    metadata = load_current_verified_metadata(
        conn, base, version, as_of_ms=as_of_ms
    )
    if metadata is None:
        return False, "metadata_unverified_or_missing"
    try:
        current_metadata_fp = metadata_observation_fingerprint(metadata)
    except IdentityContractError:
        return False, "metadata_fingerprint_invalid"
    if current_metadata_fp != authorization.metadata_observation_fingerprint:
        return False, "metadata_fingerprint_mismatch"
    latest = _load_latest_resolution(conn, base, version, as_of_ms=as_of_ms)
    if latest is None:
        return False, "resolution_missing"
    ok, reason = _validate_resolution_row(
        latest,
        arxiv_id=base,
        version=version,
        resolution_fingerprint=authorization.resolution_fingerprint,
        metadata_fingerprint=authorization.metadata_observation_fingerprint,
        registry_snapshot_id=bundle.snapshot_id,
        identity_rule_version=authorization.identity_rule_version,
        eligibility_rule_version=authorization.eligibility_rule_version,
        expected_resolution_id=expected_resolution_id,
        active_registry_snapshot_id=bundle.snapshot_id,
    )
    if not ok:
        return False, reason
    observations = _load_latest_verified_observations(
        conn,
        metadata,
        authorization.metadata_observation_fingerprint,
        as_of_ms=as_of_ms,
    )
    if observations is None:
        return False, "resolution_evidence_unavailable"
    try:
        derived = pre_analysis_eligible(
            metadata,
            bundle,
            observations,
            evidence_cutoff_ms=latest["evidence_cutoff_ms"],
        )
    except (IdentityContractError, TypeError, ValueError):
        return False, "resolution_evidence_invalid"
    if (
        not derived.eligible
        or derived.resolution_fingerprint != latest["resolution_fingerprint"]
        or derived.metadata_observation_fingerprint
        != authorization.metadata_observation_fingerprint
        or derived.registry_snapshot_id != bundle.snapshot_id
    ):
        return False, "resolution_evidence_mismatch"
    try:
        stored_payload = _strict_json_loads(str(latest["resolution_json"]))
        derived_payload = json.loads(dumps_json_strict(asdict(derived.identity)))
    except (IdentityContractError, TypeError, ValueError):
        return False, "resolution_evidence_invalid"
    if not isinstance(stored_payload, dict) or stored_payload != derived_payload:
        return False, "resolution_evidence_mismatch"
    return True, None


def apply_authorization_manifest(
    conn: sqlite3.Connection,
    manifest: Any,
    *,
    now_ms: int | None = None,
    active_registry_snapshot_id: str | None = None,
    registry: RegistryBundle | str | os.PathLike[str] | None = None,
    registry_path: str | os.PathLike[str] | None = None,
) -> dict[str, int]:
    """Validate manifest v1 against current evidence and apply it transactionally."""
    parsed = parse_authorization_manifest(manifest)
    now = _resolve_now(now_ms)
    if active_registry_snapshot_id is not None:
        _require_fingerprint(
            active_registry_snapshot_id,
            "invalid_registry_snapshot",
            "active_registry_snapshot_id",
        )
    bundle, registry_reason = resolve_active_registry(
        registry,
        registry_path=registry_path,
        active_registry_snapshot_id=active_registry_snapshot_id,
    )
    if bundle is None:
        raise AuthorizationManifestError(
            registry_reason or "active_registry_unavailable",
            "trusted active registry is required to apply authorizations",
        )
    from storage.db import write_tx

    if not parsed.entries:
        source_snapshot = parsed.source.get("registry_snapshot_id")
        if source_snapshot is not None and source_snapshot != bundle.snapshot_id:
            raise AuthorizationManifestError(
                "active_registry_mismatch",
                "manifest source registry snapshot differs from active registry",
            )
        with write_tx(conn):
            existing_batch = conn.execute(
                "SELECT * FROM quality_authorization_batches WHERE batch_id=?",
                (parsed.batch_id,),
            ).fetchone()
            if existing_batch is not None:
                if existing_batch["state"] != "active":
                    raise IdentityStorageError(
                        "batch_revoked", "batch is not active"
                    )
                if (
                    existing_batch["report_id"] != parsed.report_id
                    or existing_batch["registry_snapshot_id"] != bundle.snapshot_id
                ):
                    raise IdentityStorageError(
                        "batch_conflict", "existing batch metadata does not match"
                    )
                members = conn.execute(
                    "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id=?",
                    (parsed.batch_id,),
                ).fetchone()[0]
                if int(members) != 0:
                    raise IdentityStorageError(
                        "batch_member_mismatch",
                        "authorization batch replay must contain the exact existing member set",
                    )
        return {"members_inserted": 0, "members_total": 0}
    first = parsed.entries[0]
    with write_tx(conn):
        for entry in parsed.entries:
            if (
                entry.registry_snapshot_id != first.registry_snapshot_id
                or entry.identity_rule_version != first.identity_rule_version
                or entry.eligibility_rule_version != first.eligibility_rule_version
                or entry.batch_id != parsed.batch_id
                or entry.report_id != parsed.report_id
            ):
                raise AuthorizationManifestError(
                    "manifest_mixed_batch", "entries disagree on batch registry or rules"
                )
            ok, reason = validate_authorization_current(
                conn,
                entry,
                now_ms=now,
                active_registry_snapshot_id=bundle.snapshot_id,
                registry=bundle,
            )
            if not ok:
                raise AuthorizationManifestError(
                    "authorization_not_current",
                    f"{entry.arxiv_id} v{entry.version} {entry.analysis_profile}: {reason}",
                )
        return persist_authorization_batch(
            conn,
            batch_id=parsed.batch_id,
            report_id=parsed.report_id,
            registry_snapshot_id=first.registry_snapshot_id,
            identity_rule_version=first.identity_rule_version,
            eligibility_rule_version=first.eligibility_rule_version,
            authorizations=list(parsed.entries),
            now_ms=now,
        )


def revoke_authorization_manifest(
    conn: sqlite3.Connection,
    target: Any,
    *,
    now_ms: int | None = None,
) -> int:
    """Revoke an authorization batch transactionally by manifest or batch id."""
    now = _resolve_now(now_ms)
    if isinstance(target, str) and not target.lstrip().startswith("{"):
        try:
            target_path = Path(target)
            is_file = target_path.is_file()
        except OSError:
            is_file = False
        if not is_file:
            batch_id = _require_text(target, "invalid_batch", "batch_id")
            return revoke_authorization_batch(conn, batch_id, now_ms=now)
        target = target_path
    parsed = parse_authorization_manifest(target)
    return revoke_authorization_batch(conn, parsed.batch_id, now_ms=now)


def check_claim_authorization(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    analysis_profile: str,
    now_ms: int,
    active_registry_snapshot_id: str | None = None,
    registry: RegistryBundle | str | os.PathLike[str] | None = None,
    registry_path: str | os.PathLike[str] | None = None,
) -> tuple[bool, str | None]:
    """Revalidate any active exact approval for one consumer job at claim time."""
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        return False, "invalid_timestamp"
    bundle, registry_reason = resolve_active_registry(
        registry,
        registry_path=registry_path,
        active_registry_snapshot_id=active_registry_snapshot_id,
    )
    if bundle is None:
        return False, registry_reason or "active_registry_unavailable"
    rows = conn.execute(
        """SELECT m.*, b.state AS batch_state
           FROM quality_authorization_members m
           JOIN quality_authorization_batches b
             ON b.batch_id = m.batch_id
            AND b.report_id = m.report_id
            AND b.registry_snapshot_id = m.registry_snapshot_id
            AND b.identity_rule_version = m.identity_rule_version
            AND b.eligibility_rule_version = m.eligibility_rule_version
           WHERE m.arxiv_id=? AND m.version=? AND m.analysis_profile=?
             AND m.state='active' AND b.state='active'
           ORDER BY (m.expires_at_ms IS NULL) DESC, m.expires_at_ms DESC,
                    m.updated_at DESC, m.batch_id DESC""",
        (arxiv_id, int(version), analysis_profile),
    ).fetchall()
    if not rows:
        return False, "no_active_approval"
    last_reason = "authorization_invalid"
    for member in rows:
        if int(member["pre_analysis_eligible"]) != 1:
            last_reason = "authorization_member_ineligible"
            continue
        auth = AnalysisAuthorization(
            batch_id=str(member["batch_id"]),
            report_id=str(member["report_id"]),
            arxiv_id=str(member["arxiv_id"]),
            version=int(member["version"]),
            analysis_profile=str(member["analysis_profile"]),
            resolution_fingerprint=str(member["resolution_fingerprint"]),
            metadata_observation_fingerprint=str(
                member["metadata_observation_fingerprint"]
            ),
            registry_snapshot_id=str(member["registry_snapshot_id"]),
            identity_rule_version=str(member["identity_rule_version"]),
            eligibility_rule_version=str(member["eligibility_rule_version"]),
            state=AUTHORIZATION_STATE_ACTIVE,
            expires_at_ms=member["expires_at_ms"],
        )
        ok, reason = validate_authorization_current(
            conn,
            auth,
            now_ms=now_ms,
            active_registry_snapshot_id=bundle.snapshot_id,
            expected_resolution_id=int(member["resolution_id"]),
            registry=bundle,
        )
        if ok:
            return True, None
        last_reason = reason or "authorization_invalid"
    return False, last_reason


__all__ = [
    "AUTHORIZATION_MANIFEST_SCHEMA_VERSION",
    "AuthorizationManifest",
    "AuthorizationManifestError",
    "MANIFEST_ID_PREFIX",
    "apply_authorization_manifest",
    "build_authorization_manifest",
    "check_claim_authorization",
    "load_current_verified_metadata",
    "load_current_verified_observations",
    "parse_authorization_manifest",
    "resolve_active_registry",
    "revoke_authorization_manifest",
    "validate_authorization_current",
]
