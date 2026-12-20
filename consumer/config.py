"""Consumer runtime configuration loading and lease-timing validation."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

from storage.config import (
    DEFAULT_HEARTBEAT_SAFETY_MARGIN_SECONDS,
    DEFAULT_JOB_LEASE_SECONDS,
    DEFAULT_LEASE_HEARTBEAT_SECONDS,
    DEFAULT_MAX_JOB_ATTEMPTS,
    DEFAULT_PROMPT_VERSION,
    ConfigError,
    capture_profile_snapshot,
    get_max_job_attempts,
    validate_lease_config,
)

DEFAULT_HEARTBEAT_BUSY_RETRY_SECONDS = 2.0
DEFAULT_LLM_BATCH_SIZE = 5
DEFAULT_MAX_JOB_ATTEMPTS = DEFAULT_MAX_JOB_ATTEMPTS
DEFAULT_RETRY_BASE_SECONDS = 60
DEFAULT_RETRY_MAX_SECONDS = 900
HEARTBEAT_SQLITE_TIMEOUT_SECONDS = 5.0


class ConsumerConfigError(ValueError):
    """Raised when consumer lease or queue configuration violates safety constraints."""


def _parse_int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ConsumerConfigError(f"Invalid integer for {name}={raw!r}") from exc


def _parse_float_env(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw.strip())
    except ValueError as exc:
        raise ConsumerConfigError(f"Invalid float for {name}={raw!r}") from exc


def _parse_bool_env(names: tuple[str, ...], default: bool) -> bool:
    for name in names:
        raw = os.environ.get(name)
        if raw is None or not raw.strip():
            continue
        text = raw.strip().lower()
        if text in ("1", "true", "yes", "on"):
            return True
        if text in ("0", "false", "no", "off"):
            return False
        raise ConsumerConfigError(f"Invalid boolean for {name}={raw!r}")
    return default


def _parse_optional_positive_int(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return None
    try:
        val = int(raw.strip())
    except ValueError as exc:
        raise ConsumerConfigError(
            f"Invalid {name}={raw!r}; expected positive integer or unset/empty"
        ) from exc
    if val <= 0:
        raise ConsumerConfigError(
            f"Invalid {name}={val}; expected strictly positive integer (> 0)"
        )
    return val


def _parse_optional_non_negative_zero_disabled_int(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return None
    try:
        val = int(raw.strip())
    except ValueError as exc:
        raise ConsumerConfigError(
            f"Invalid {name}={raw!r}; expected non-negative integer or unset/empty"
        ) from exc
    if val < 0:
        raise ConsumerConfigError(
            f"Invalid {name}={val}; expected integer >= 0 (0 disables limit)"
        )
    return None if val == 0 else val


@dataclass(frozen=True)
class ConsumerConfig:
    analysis_profile: str
    focus_text: str = ""
    focus_hash: str = ""
    prompt_version: str = DEFAULT_PROMPT_VERSION
    job_lease_seconds: int = DEFAULT_JOB_LEASE_SECONDS
    lease_heartbeat_seconds: int = DEFAULT_LEASE_HEARTBEAT_SECONDS
    heartbeat_safety_margin_seconds: int = DEFAULT_HEARTBEAT_SAFETY_MARGIN_SECONDS
    heartbeat_busy_retry_seconds: float = DEFAULT_HEARTBEAT_BUSY_RETRY_SECONDS
    llm_batch_size: int = DEFAULT_LLM_BATCH_SIZE
    max_job_attempts: int = DEFAULT_MAX_JOB_ATTEMPTS
    max_papers_per_trigger: int | None = None
    max_runtime_seconds: int | None = None
    retry_base_seconds: int = DEFAULT_RETRY_BASE_SECONDS
    retry_max_seconds: int = DEFAULT_RETRY_MAX_SECONDS
    authorization_enforcement: bool = False
    authorization_registry_path: str | None = None
    authorization_registry_snapshot_id: str | None = None
    publish_dirty_dates: bool = True


def load_consumer_config(
    *,
    focus_path: str | os.PathLike[str] | None = None,
    job_lease_seconds: int | None = None,
    lease_heartbeat_seconds: int | None = None,
    heartbeat_safety_margin_seconds: int | None = None,
    heartbeat_busy_retry_seconds: float | None = None,
    llm_batch_size: int | None = None,
    max_job_attempts: int | None = None,
    max_papers_per_trigger: int | None = None,
    max_runtime_seconds: int | None = None,
    authorization_enforcement: bool | None = None,
    authorization_registry_path: str | os.PathLike[str] | None = None,
    authorization_registry_snapshot_id: str | None = None,
    publish_dirty_dates: bool | None = None,
) -> ConsumerConfig:
    """Load and strictly validate consumer configuration via storage.config helpers."""
    try:
        snap = capture_profile_snapshot(focus_path)
        lease_s, hb_s, margin_s = validate_lease_config(
            job_lease_seconds=job_lease_seconds,
            lease_heartbeat_seconds=lease_heartbeat_seconds,
            heartbeat_safety_margin_seconds=heartbeat_safety_margin_seconds,
        )
    except ConfigError as exc:
        raise ConsumerConfigError(str(exc)) from exc

    busy_s = (
        heartbeat_busy_retry_seconds
        if heartbeat_busy_retry_seconds is not None
        else _parse_float_env("HEARTBEAT_BUSY_RETRY_SECONDS", DEFAULT_HEARTBEAT_BUSY_RETRY_SECONDS)
    )
    if busy_s <= 0:
        raise ConsumerConfigError(
            f"HEARTBEAT_BUSY_RETRY_SECONDS must be > 0, got {busy_s}"
        )

    batch_sz = (
        llm_batch_size
        if llm_batch_size is not None
        else _parse_int_env("LLM_BATCH_SIZE", DEFAULT_LLM_BATCH_SIZE)
    )
    if batch_sz <= 0:
        raise ConsumerConfigError(f"LLM_BATCH_SIZE must be > 0, got {batch_sz}")

    try:
        max_att = (
            int(max_job_attempts)
            if max_job_attempts is not None
            else get_max_job_attempts()
        )
    except ConfigError as exc:
        raise ConsumerConfigError(str(exc)) from exc
    if max_att <= 0:
        raise ConsumerConfigError(f"MAX_JOB_ATTEMPTS must be > 0, got {max_att}")

    max_papers = (
        max_papers_per_trigger
        if max_papers_per_trigger is not None
        else _parse_optional_positive_int("MAX_PAPERS_PER_TRIGGER")
    )
    if max_papers is not None and max_papers <= 0:
        raise ConsumerConfigError(f"MAX_PAPERS_PER_TRIGGER must be > 0, got {max_papers}")

    if max_runtime_seconds is not None:
        val_rt = int(max_runtime_seconds)
        if val_rt < 0:
            raise ConsumerConfigError(
                f"CONSUMER_MAX_RUNTIME_SECONDS must be >= 0, got {val_rt}"
            )
        max_runtime: int | None = None if val_rt == 0 else val_rt
    else:
        max_runtime = _parse_optional_non_negative_zero_disabled_int(
            "CONSUMER_MAX_RUNTIME_SECONDS"
        )

    retry_base = _parse_int_env("RETRY_BASE_SECONDS", DEFAULT_RETRY_BASE_SECONDS)
    retry_max = _parse_int_env("RETRY_MAX_SECONDS", DEFAULT_RETRY_MAX_SECONDS)
    if retry_base <= 0 or retry_max < retry_base:
        raise ConsumerConfigError(
            f"Invalid retry bounds: RETRY_BASE_SECONDS={retry_base}, RETRY_MAX_SECONDS={retry_max}"
        )

    if authorization_enforcement is None:
        auth_enabled = _parse_bool_env(
            (
                "QUALITY_AUTHORIZATION_ENFORCEMENT",
                "QUALITY_AUTHORIZATION_ENFORCED",
                "CONSUMER_AUTHORIZATION_ENFORCEMENT",
            ),
            False,
        )
    elif isinstance(authorization_enforcement, bool):
        auth_enabled = authorization_enforcement
    else:
        raise ConsumerConfigError("authorization_enforcement must be boolean")

    if authorization_registry_path is None:
        raw_registry_path = (
            os.environ.get("QUALITY_AUTHORIZATION_REGISTRY_DIR", "").strip()
            or os.environ.get("QUALITY_RANKING_REGISTRY_DIR", "").strip()
        )
        auth_registry_path = raw_registry_path or None
    else:
        auth_registry_path = str(authorization_registry_path).strip() or None
    if auth_enabled and auth_registry_path is None:
        raise ConsumerConfigError(
            "authorization enforcement requires QUALITY_AUTHORIZATION_REGISTRY_DIR or QUALITY_RANKING_REGISTRY_DIR"
        )

    if authorization_registry_snapshot_id is None:
        raw_snapshot = os.environ.get(
            "QUALITY_AUTHORIZATION_REGISTRY_SNAPSHOT_ID", ""
        ).strip()
        auth_snapshot = raw_snapshot or None
    else:
        auth_snapshot = str(authorization_registry_snapshot_id).strip() or None
    if auth_snapshot is not None and not re.fullmatch(
        r"sha256:[0-9a-f]{64}", auth_snapshot
    ):
        raise ConsumerConfigError(
            "authorization_registry_snapshot_id must be a sha256 fingerprint"
        )

    if publish_dirty_dates is None:
        dirty_dates_enabled = _parse_bool_env(
            ("CONSUMER_PUBLISH_DIRTY_DATES",), True
        )
    elif isinstance(publish_dirty_dates, bool):
        dirty_dates_enabled = publish_dirty_dates
    else:
        raise ConsumerConfigError("publish_dirty_dates must be boolean")

    return ConsumerConfig(
        analysis_profile=snap.analysis_profile,
        focus_text=snap.focus_text,
        focus_hash=snap.focus_hash,
        prompt_version=snap.prompt_version,
        job_lease_seconds=lease_s,
        lease_heartbeat_seconds=hb_s,
        heartbeat_safety_margin_seconds=margin_s,
        heartbeat_busy_retry_seconds=busy_s,
        llm_batch_size=batch_sz,
        max_job_attempts=max_att,
        max_papers_per_trigger=max_papers,
        max_runtime_seconds=max_runtime,
        retry_base_seconds=retry_base,
        retry_max_seconds=retry_max,
        authorization_enforcement=auth_enabled,
        authorization_registry_path=auth_registry_path,
        authorization_registry_snapshot_id=auth_snapshot,
        publish_dirty_dates=dirty_dates_enabled,
    )
