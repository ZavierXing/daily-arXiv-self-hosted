"""Central configuration and validation helpers."""

from __future__ import annotations

import hashlib
import logging
import os
import warnings
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)


class ConfigError(RuntimeError):
    """Raised when required configuration or invariant checks fail."""


REPO_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_BASE_ANALYSIS_PROFILE = "engineering_en_v2_markers"
DEFAULT_PROMPT_VERSION = "structured-en-v3"
LEGACY_IMPORT_PROFILE = "legacy_import_v1"

DEFAULT_JOB_LEASE_SECONDS = 2400
DEFAULT_LEASE_HEARTBEAT_SECONDS = 300
DEFAULT_HEARTBEAT_SAFETY_MARGIN_SECONDS = 600
DEFAULT_MAX_JOB_ATTEMPTS = 3
DEFAULT_OBJECT_GRACE_MS = 7 * 24 * 60 * 60 * 1000


def get_object_grace_ms(environ: dict[str, str] | None = None) -> int:
    env = os.environ if environ is None else environ
    raw = env.get("PUBLISH_OBJECT_GRACE_MS", "").strip()
    if not raw:
        return DEFAULT_OBJECT_GRACE_MS
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(
            f"PUBLISH_OBJECT_GRACE_MS must be a non-negative integer, got {raw!r}"
        ) from exc
    if value < 0:
        raise ConfigError(
            f"PUBLISH_OBJECT_GRACE_MS must be a non-negative integer, got {raw!r}"
        )
    return value


def get_repo_root() -> Path:
    return REPO_ROOT


def get_store_dir(store_dir: str | os.PathLike[str] | None = None) -> Path:
    if store_dir is not None:
        return Path(store_dir).resolve()
    env_dir = os.environ.get("ARXIV_STORE_DIR", "").strip()
    if env_dir:
        return Path(env_dir).resolve()
    return (REPO_ROOT / "var").resolve()


def get_db_path(
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
) -> Path:
    if db_path is not None:
        return Path(db_path).resolve()
    return (get_store_dir(store_dir) / "store.sqlite3").resolve()


def get_data_dir(data_dir: str | os.PathLike[str] | None = None) -> Path:
    if data_dir is not None:
        return Path(data_dir).resolve()
    env_dir = os.environ.get("DATA_DIR", "").strip()
    if env_dir:
        return Path(env_dir).resolve()
    return (REPO_ROOT / "data").resolve()


def get_assets_dir(assets_dir: str | os.PathLike[str] | None = None) -> Path:
    if assets_dir is not None:
        return Path(assets_dir).resolve()
    env_dir = os.environ.get("ASSETS_DIR", "").strip()
    if env_dir:
        return Path(env_dir).resolve()
    return (REPO_ROOT / "assets").resolve()


def get_lock_path(
    lock_name: str,
    store_dir: str | os.PathLike[str] | None = None,
) -> Path:
    name = lock_name if lock_name.endswith(".lock") else f"{lock_name}.lock"
    return get_store_dir(store_dir) / name


def resolve_research_focus_path(
    focus_path: str | os.PathLike[str] | None = None,
) -> Path:
    if focus_path is not None:
        p = Path(focus_path)
        if not p.is_file():
            raise ConfigError(f"Research focus file not found: {p}")
        return p.resolve()

    env_path = os.environ.get("RESEARCH_FOCUS_PATH", "").strip()
    if env_path:
        p = Path(env_path)
        if not p.is_file():
            raise ConfigError(f"RESEARCH_FOCUS_PATH does not exist: {p}")
        return p.resolve()

    default_focus = REPO_ROOT / "ai" / "research_focus.txt"
    if default_focus.is_file():
        return default_focus.resolve()

    example_focus = REPO_ROOT / "ai" / "research_focus.example.txt"
    if example_focus.is_file():
        return example_focus.resolve()

    raise ConfigError("No research_focus.txt or RESEARCH_FOCUS_PATH configured")


@dataclass(frozen=True)
class ProfileSnapshot:
    """Immutable startup snapshot of normalized research focus, prompt version, and profile."""

    analysis_profile: str
    base_profile: str
    prompt_version: str
    focus_text: str
    focus_hash: str


def load_normalized_research_focus(
    focus_path: str | os.PathLike[str] | None = None,
) -> str:
    p = resolve_research_focus_path(focus_path)
    raw = p.read_text(encoding="utf-8")
    normalized = raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        raise ConfigError(f"Research focus file is empty: {p}")
    return normalized


def compute_research_focus_hash(
    focus_path: str | os.PathLike[str] | None = None,
) -> str:
    normalized = load_normalized_research_focus(focus_path)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:32]


def capture_profile_snapshot(
    focus_path: str | os.PathLike[str] | None = None,
) -> ProfileSnapshot:
    """Read research focus once, compute hash/profile, and validate ANALYSIS_PROFILE override."""
    base = os.environ.get("BASE_ANALYSIS_PROFILE", DEFAULT_BASE_ANALYSIS_PROFILE).strip()
    prompt_ver = os.environ.get("PROMPT_VERSION", DEFAULT_PROMPT_VERSION).strip()
    if not base or not prompt_ver:
        raise ConfigError("BASE_ANALYSIS_PROFILE and PROMPT_VERSION must be non-empty")

    focus_text = load_normalized_research_focus(focus_path)
    focus_hash = hashlib.sha256(focus_text.encode("utf-8")).hexdigest()[:32]
    computed = f"{base}__p{prompt_ver}__f{focus_hash}"

    manual = os.environ.get("ANALYSIS_PROFILE", "").strip()
    if manual and manual != computed:
        raise ConfigError(
            f"ANALYSIS_PROFILE override {manual!r} does not match computed {computed!r}"
        )
    return ProfileSnapshot(
        analysis_profile=computed,
        base_profile=base,
        prompt_version=prompt_ver,
        focus_text=focus_text,
        focus_hash=focus_hash,
    )


def get_analysis_profile(
    focus_path: str | os.PathLike[str] | None = None,
) -> str:
    return capture_profile_snapshot(focus_path).analysis_profile


def get_publish_legacy_profiles(raw_value: str | None = None) -> list[str]:
    if raw_value is None:
        raw_value = os.environ.get("PUBLISH_LEGACY_PROFILES", LEGACY_IMPORT_PROFILE)

    seen: set[str] = set()
    profiles: list[str] = []
    for item in raw_value.split(","):
        p = item.strip()
        if p and p not in seen:
            seen.add(p)
            profiles.append(p)

    if not profiles:
        return [LEGACY_IMPORT_PROFILE]

    if LEGACY_IMPORT_PROFILE in profiles:
        idx = profiles.index(LEGACY_IMPORT_PROFILE)
        if idx != len(profiles) - 1:
            raise ConfigError(
                f"Invalid PUBLISH_LEGACY_PROFILES order {profiles!r}: "
                f"{LEGACY_IMPORT_PROFILE!r} must be last so newer historical profiles take precedence"
            )
    return profiles


def prepend_publish_legacy_profile(
    old_profile: str, raw_value: str | None = None
) -> list[str]:
    """Prepend and deduplicate a prior profile ahead of existing PUBLISH_LEGACY_PROFILES."""
    candidate = str(old_profile or "").strip()
    if not candidate:
        raise ConfigError("old_profile must be non-empty when updating PUBLISH_LEGACY_PROFILES")
    existing = get_publish_legacy_profiles(raw_value)
    updated = [candidate] + [p for p in existing if p != candidate]
    if LEGACY_IMPORT_PROFILE in updated:
        idx = updated.index(LEGACY_IMPORT_PROFILE)
        if idx != len(updated) - 1:
            raise ConfigError(
                f"Invalid PUBLISH_LEGACY_PROFILES order {updated!r}: "
                f"{LEGACY_IMPORT_PROFILE!r} must be last so newer historical profiles take precedence"
            )
    return updated


def get_max_job_attempts(default: int = DEFAULT_MAX_JOB_ATTEMPTS) -> int:
    """Resolve MAX_JOB_ATTEMPTS (> 0), mapping deprecated MAX_JOB_RETRIES with warning."""
    raw = os.environ.get("MAX_JOB_ATTEMPTS")
    if raw is not None and raw.strip():
        name = "MAX_JOB_ATTEMPTS"
        raw_val = raw.strip()
    else:
        legacy_raw = os.environ.get("MAX_JOB_RETRIES")
        if legacy_raw is not None and legacy_raw.strip():
            msg = "MAX_JOB_RETRIES is deprecated; use MAX_JOB_ATTEMPTS instead"
            warnings.warn(msg, DeprecationWarning, stacklevel=2)
            logger.warning(msg)
            name = "MAX_JOB_RETRIES"
            raw_val = legacy_raw.strip()
        else:
            return default
    try:
        val = int(raw_val)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw_val!r}") from exc
    if val <= 0:
        raise ConfigError(f"{name} must be > 0, got {val}")
    return val


def _parse_positive_int_env(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if val <= 0:
        raise ConfigError(f"{name} must be > 0, got {val}")
    return val


def validate_lease_config(
    *,
    job_lease_seconds: int | None = None,
    lease_heartbeat_seconds: int | None = None,
    heartbeat_safety_margin_seconds: int | None = None,
) -> tuple[int, int, int]:
    lease = (
        int(job_lease_seconds)
        if job_lease_seconds is not None
        else _parse_positive_int_env("JOB_LEASE_SECONDS", DEFAULT_JOB_LEASE_SECONDS)
    )
    heartbeat = (
        int(lease_heartbeat_seconds)
        if lease_heartbeat_seconds is not None
        else _parse_positive_int_env("LEASE_HEARTBEAT_SECONDS", DEFAULT_LEASE_HEARTBEAT_SECONDS)
    )
    margin = (
        int(heartbeat_safety_margin_seconds)
        if heartbeat_safety_margin_seconds is not None
        else _parse_positive_int_env(
            "HEARTBEAT_SAFETY_MARGIN_SECONDS", DEFAULT_HEARTBEAT_SAFETY_MARGIN_SECONDS
        )
    )

    if lease <= 0 or heartbeat <= 0 or margin <= 0:
        raise ConfigError(
            f"Invalid lease config: lease={lease}, heartbeat={heartbeat}, margin={margin} must all be > 0"
        )
    if heartbeat * 3 >= lease:
        raise ConfigError(
            f"Invalid lease config: LEASE_HEARTBEAT_SECONDS * 3 ({heartbeat * 3}) "
            f"must be < JOB_LEASE_SECONDS ({lease})"
        )
    if margin < 2 * heartbeat:
        raise ConfigError(
            f"Invalid lease config: HEARTBEAT_SAFETY_MARGIN_SECONDS ({margin}) "
            f"must be >= 2 * LEASE_HEARTBEAT_SECONDS ({2 * heartbeat})"
        )
    if lease - margin <= heartbeat:
        raise ConfigError(
            f"Invalid lease config: JOB_LEASE_SECONDS - HEARTBEAT_SAFETY_MARGIN_SECONDS "
            f"({lease - margin}) must be > LEASE_HEARTBEAT_SECONDS ({heartbeat})"
        )
    return lease, heartbeat, margin
