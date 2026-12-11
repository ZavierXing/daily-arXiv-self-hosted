"""Strict LLM harness driver (Codex/OpenCode), marker-only prompt/parser, and canonical input hashing."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Sequence

from consumer.heartbeat import spawn_session_process, terminate_process_group
from storage.config import (
    ConfigError,
    ProfileSnapshot,
    capture_profile_snapshot,
    get_store_dir,
)
from storage.db import apply_busy_timeout, remaining_budget_ms, write_tx
from storage.locks import (
    BoundedIOTimeoutError,
    LockAcquisitionError,
    file_lock,
    open_confined_private_subdir,
    resolve_confined_store_subpath,
    run_io_bounded,
    write_confined_file,
)
from storage.schema import dumps_json_strict

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from consumer.heartbeat import LeaseHeartbeat

DEFAULT_CODEX_MODEL = "gpt-6-luna"
DEFAULT_CODEX_REASONING_EFFORT = "max"
DEFAULT_OPENCODE_MODEL = "opencode-go/deepseek-v4.1-flash"
DEFAULT_OPENCODE_REASONING_EFFORT = "high"
DEFAULT_OPENCODE_AGENT = "arxiv-summary"
DEFAULT_LLM_CALL_TIMEOUT = 1800
MAX_LLM_CALL_TIMEOUT = 1800
DEFAULT_CODEX_PROVIDER_ID = "openai_no_retry"
FORBIDDEN_BUILTIN_PROVIDERS = frozenset({"openai", "oss", "azure"})
_PROVIDER_ID_RE = re.compile(r"\A[A-Za-z0-9_-]+\Z")
_SUPPORTED_HARNESSES = ("codex", "opencode")

REQUIRED_PAYLOAD_MARKERS: tuple[str, ...] = (
    "TLDR",
    "MOTIVATION",
    "METHOD",
    "RESULT",
    "CONCLUSION",
    "RELEVANCE",
    "TOPICS",
    "CORE_PROBLEM",
    "APPROACH",
    "PERFORMANCE",
    "ENGINEERING_VALUE",
    "RELEVANCE_REASON",
)
REQUIRED_ALL_MARKERS: tuple[str, ...] = ("DECISION", "CONTENT") + REQUIRED_PAYLOAD_MARKERS
VALID_DECISIONS = frozenset({"INCLUDE", "EXCLUDE", "UNCERTAIN"})
CONTENT_TAGS: tuple[str, ...] = ("TRAINING", "INFERENCE", "RL", "KERNEL", "AGENT")
VALID_CONTENT_TAGS = frozenset(CONTENT_TAGS)

_MARKER_LINE_RE = re.compile(r"(?m)^[ \t]*@@([A-Za-z0-9_ -]+)@@[ \t]*(.*)$")
_ITEM_TAG_RE = re.compile(r"\AITEM\s+(-?\d+)\Z")
_STATUS_IN_JSON_EVENT_RE = re.compile(r"\bstatus(?::|\s)+(\d{3})\b")
_CODEX_CONTEXT_WINDOW_DIAG = "codex ran out of room in the model's context window"
_CODEX_MAX_OUTPUT_TOKENS_DIAG = "incomplete response returned, reason: max_output_tokens"
_LIMIT_REACHED_RE = re.compile(r"\blimit\s+reached\b", re.IGNORECASE)
_EXPLICIT_QUOTA_RE = re.compile(r"\b(?:quota|usage[_\s]+limit)\b", re.IGNORECASE)
_PRE_SEND_TRANSPORT_RE = re.compile(
    r"dns error|failed to lookup address|name or service not known|connection refused|"
    r"tls handshake|certificate verify failed|invalid peer certificate|could not connect|"
    r"before sending|before delivery",
    re.IGNORECASE,
)
_POST_SEND_STREAM_RE = re.compile(
    r"stream disconnected|error decoding response body|"
    r"unexpected eof(?:\s+while reading|\s+during response|\s+on response)|"
    r"response stream|sse stream",
    re.IGNORECASE,
)

_stats_lock = threading.Lock()
_stats: dict[str, int] = {"calls": 0}


class PreSpawnAbortError(RuntimeError):
    """Raised before process spawn when launch fencing, budget, or launch write rejects execution."""

    def __init__(self, message: str, *, error_class: str = "pre_launch_fence") -> None:
        super().__init__(message)
        self.error_class = error_class


class PreSpawnRuntimeDeadlineError(PreSpawnAbortError):
    """Raised when the configured runtime budget expires right before process spawn."""

    def __init__(self, message: str = "Runtime budget exceeded at Codex spawn boundary") -> None:
        super().__init__(message, error_class="runtime_budget_exceeded")


class CodexConfigError(ConfigError):
    """Raised when strict LLM harness configuration or profile validation fails."""


class MarkerParseError(ValueError):
    """Raised when Codex marker output violates the strict 12+1 marker schema."""


class CodexError(RuntimeError):
    """Structured error raised on LLM harness failure without falling back or retrying."""

    def __init__(
        self,
        message: str,
        *,
        error_class: str,
        account_level: bool,
        pre_send: bool = False,
        status_code: int | None = None,
        error_code: str | None = None,
        retry_after_raw: str | None = None,
        returncode: int | None = None,
        connectivity_proved: bool | None = None,
    ) -> None:
        super().__init__(message)
        self.error_class = error_class
        self.account_level = account_level
        self.pre_send = pre_send
        self.status_code = status_code
        self.error_code = error_code
        self.retry_after_raw = retry_after_raw
        self.returncode = returncode
        if connectivity_proved is not None:
            self.connectivity_proved = bool(connectivity_proved)
        elif pre_send or error_class in ("network_pre_send", "heartbeat_lost", "timeout"):
            self.connectivity_proved = False
        else:
            self.connectivity_proved = status_code is not None or error_class in (
                "quota_exhausted",
                "suspected_quota",
                "rate_limited",
                "batch_context_limit",
                "batch_output_limit",
                "paper_context_limit",
                "paper_output_limit",
                "network_post_send",
            )


@dataclass(frozen=True)
class CodexConfig:
    provider: str
    cli_path: str
    codex_home: str
    model: str
    reasoning_effort: str
    timeout_seconds: int
    provider_id: str = DEFAULT_CODEX_PROVIDER_ID
    requires_openai_auth: bool = True
    env_key: str | None = None
    model_spec: str = ""
    agent: str = ""

    @property
    def harness(self) -> str:
        """Return the configured harness name (`codex` or `opencode`)."""
        return self.provider


@dataclass(frozen=True)
class ParsedPaperAnalysis:
    item_index: int
    decision: str
    relevance: int
    topics: list[str]
    content_tags: list[str]
    tldr: str
    motivation: str
    method: str
    result: str
    conclusion: str
    core_problem: str
    approach: str
    performance: str
    engineering_value: str
    relevance_reason: str

    def to_payload_dict(self) -> dict[str, Any]:
        return {
            "tldr": self.tldr,
            "motivation": self.motivation,
            "method": self.method,
            "result": self.result,
            "conclusion": self.conclusion,
            "relevance": self.relevance,
            "topics": list(self.topics),
            "content_tags": list(self.content_tags),
            "topic": "; ".join(self.topics),
            "trend_tags": list(self.topics),
            "deep": False,
            "core_problem": self.core_problem,
            "approach": self.approach,
            "performance": self.performance,
            "engineering_value": self.engineering_value,
            "relevance_reason": self.relevance_reason,
        }

    def to_payload_json(self) -> str:
        return dumps_json_strict(self.to_payload_dict())


def _validate_codex_home_provider(
    codex_home: Path, *, provider_id: str, expected_model: str, expected_effort: str
) -> tuple[bool, str | None]:
    """Validate custom zero-retry OpenAI provider profile inside CODEX_HOME/config.toml."""
    cfg_path = codex_home / "config.toml"
    if not cfg_path.is_file():
        raise CodexConfigError(
            f"CODEX_HOME missing config.toml for custom zero-retry provider {provider_id!r}: {cfg_path}"
        )
    try:
        data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise CodexConfigError(f"Invalid TOML in {cfg_path}: {exc}") from exc

    top_model = data.get("model")
    if top_model is not None and str(top_model).strip() != expected_model:
        raise CodexConfigError(
            f"{cfg_path} model={top_model!r} does not match required {expected_model!r}"
        )
    top_effort = data.get("model_reasoning_effort")
    if top_effort is not None and str(top_effort).strip().lower() != expected_effort:
        raise CodexConfigError(
            f"{cfg_path} model_reasoning_effort={top_effort!r} does not match required {expected_effort!r}"
        )
    top_prov = data.get("model_provider")
    if top_prov is not None and str(top_prov).strip() != provider_id:
        raise CodexConfigError(
            f"{cfg_path} model_provider={top_prov!r} does not match required custom provider {provider_id!r}"
        )

    providers = data.get("model_providers")
    if not isinstance(providers, dict) or not isinstance(providers.get(provider_id), dict):
        raise CodexConfigError(
            f"{cfg_path} must define [model_providers.{provider_id}] with zero retries"
        )
    prov_tbl = providers[provider_id]

    wire_api = str(prov_tbl.get("wire_api") or "").strip().lower()
    if wire_api != "responses":
        raise CodexConfigError(
            f"[model_providers.{provider_id}].wire_api must be 'responses', got {prov_tbl.get('wire_api')!r}"
        )

    for retry_key in ("request_max_retries", "stream_max_retries"):
        val = prov_tbl.get(retry_key)
        if isinstance(val, bool) or val != 0:
            raise CodexConfigError(
                f"[model_providers.{provider_id}].{retry_key} must be 0, got {val!r}"
            )

    req_auth = prov_tbl.get("requires_openai_auth")
    env_key_raw = prov_tbl.get("env_key")
    env_key = str(env_key_raw).strip() if isinstance(env_key_raw, str) and env_key_raw.strip() else None

    if req_auth is True and env_key is None:
        return True, None
    if env_key is not None and req_auth is not True:
        return False, env_key
    raise CodexConfigError(
        f"[model_providers.{provider_id}] must set requires_openai_auth = true "
        f"(or env_key for local fixtures), got requires_openai_auth={req_auth!r}, env_key={env_key_raw!r}"
    )


def _read_llm_timeout() -> int:
    raw_timeout = os.environ.get("LLM_CALL_TIMEOUT", "").strip()
    if not raw_timeout:
        return DEFAULT_LLM_CALL_TIMEOUT
    try:
        timeout_s = int(raw_timeout)
    except ValueError as exc:
        raise CodexConfigError(f"Invalid LLM_CALL_TIMEOUT={raw_timeout!r}") from exc
    if timeout_s <= 0 or timeout_s > MAX_LLM_CALL_TIMEOUT:
        raise CodexConfigError(
            f"LLM_CALL_TIMEOUT must be in 1..{MAX_LLM_CALL_TIMEOUT}, got {timeout_s}"
        )
    return timeout_s


def _read_harness() -> str:
    harness = os.environ.get("LLM_HARNESS", "").strip().lower()
    legacy = os.environ.get("LLM_PROVIDER", "").strip().lower()
    if harness and legacy and harness != legacy:
        raise CodexConfigError(
            f"LLM_HARNESS={harness!r} conflicts with LLM_PROVIDER={legacy!r}"
        )
    chosen = harness or legacy or "codex"
    if chosen not in _SUPPORTED_HARNESSES:
        raise CodexConfigError(
            "Unsupported LLM_HARNESS/LLM_PROVIDER="
            f"{chosen!r}; expected one of {', '.join(_SUPPORTED_HARNESSES)}"
        )
    return chosen


def _read_codex_model_effort() -> tuple[str, str]:
    model = (
        os.environ.get("LLM_MODEL")
        or os.environ.get("CODEX_MODEL")
        or DEFAULT_CODEX_MODEL
    ).strip()
    if not model:
        raise CodexConfigError("CODEX_MODEL/LLM_MODEL must be non-empty")
    effort = (
        os.environ.get("LLM_EFFORT")
        or os.environ.get("CODEX_REASONING_EFFORT")
        or DEFAULT_CODEX_REASONING_EFFORT
    ).strip().lower()
    if not effort:
        raise CodexConfigError("CODEX_REASONING_EFFORT/LLM_EFFORT must be non-empty")
    return model, effort


def _read_opencode_model_effort() -> tuple[str, str, str]:
    raw_model = (
        os.environ.get("LLM_MODEL")
        or os.environ.get("OPENCODE_MODEL")
        or DEFAULT_OPENCODE_MODEL
    ).strip()
    if not raw_model:
        raise CodexConfigError("LLM_MODEL must be non-empty for opencode")
    explicit_effort = (
        os.environ.get("LLM_EFFORT") or os.environ.get("OPENCODE_EFFORT") or ""
    ).strip().lower()
    base, sep, variant = raw_model.partition("#")
    base = base.strip()
    variant = variant.strip()
    if not base:
        raise CodexConfigError("LLM_MODEL must include a model name for opencode")
    if sep and explicit_effort and variant and explicit_effort != variant:
        raise CodexConfigError(
            f"LLM_EFFORT={explicit_effort!r} conflicts with model variant #{variant}"
        )
    effort = explicit_effort or variant or DEFAULT_OPENCODE_REASONING_EFFORT
    if not effort:
        raise CodexConfigError("LLM_EFFORT must be non-empty for opencode")
    return base, effort, f"{base}#{effort}"


def _resolve_opencode_cli() -> Path:
    raw_cli = os.environ.get("OPENCODE_CLI_PATH", "").strip()
    if not raw_cli:
        raw_cli = shutil.which("opencode") or ""
    if not raw_cli:
        raise CodexConfigError(
            "OPENCODE_CLI_PATH must point to an absolute executable file "
            "(or opencode must be on PATH)"
        )
    cli_input = Path(raw_cli)
    if not cli_input.is_absolute():
        raise CodexConfigError(
            f"OPENCODE_CLI_PATH must be an absolute path, got {raw_cli!r}"
        )
    cli_p = cli_input.resolve()
    if not cli_p.is_file() or not os.access(cli_p, os.X_OK):
        raise CodexConfigError(
            f"OPENCODE_CLI_PATH does not point to an executable file: {raw_cli!r}"
        )
    return cli_p


def load_llm_config() -> CodexConfig:
    """Validate the configured LLM harness and its pinned CLI/profile."""
    harness = _read_harness()
    timeout_s = _read_llm_timeout()

    if harness == "opencode":
        cli_p = _resolve_opencode_cli()
        model, effort, model_spec = _read_opencode_model_effort()
        agent = (
            os.environ.get("OPENCODE_AGENT", DEFAULT_OPENCODE_AGENT).strip()
            or DEFAULT_OPENCODE_AGENT
        )
        return CodexConfig(
            provider="opencode",
            cli_path=str(cli_p),
            codex_home="",
            model=model,
            reasoning_effort=effort,
            timeout_seconds=timeout_s,
            provider_id="",
            requires_openai_auth=False,
            env_key=None,
            model_spec=model_spec,
            agent=agent,
        )

    raw_cli = os.environ.get("CODEX_CLI_PATH", "").strip()
    if not raw_cli:
        raise CodexConfigError("CODEX_CLI_PATH must be explicitly pinned")
    cli_input = Path(raw_cli)
    if not cli_input.is_absolute():
        raise CodexConfigError(
            f"CODEX_CLI_PATH must be an absolute path, got {raw_cli!r}"
        )
    cli_p = cli_input.resolve()
    if not cli_p.is_file() or not os.access(cli_p, os.X_OK):
        raise CodexConfigError(
            f"CODEX_CLI_PATH does not point to an executable file: {raw_cli!r}"
        )

    raw_home = os.environ.get("CODEX_HOME", "").strip()
    if not raw_home:
        raise CodexConfigError("CODEX_HOME must be set to an absolute directory")
    home_input = Path(raw_home)
    if not home_input.is_absolute():
        raise CodexConfigError(
            f"CODEX_HOME must be an absolute path, got {raw_home!r}"
        )
    home_p = home_input.resolve()
    if not home_p.is_dir():
        raise CodexConfigError(
            f"CODEX_HOME does not point to an existing directory: {raw_home!r}"
        )

    model, effort = _read_codex_model_effort()
    provider_id = os.environ.get("CODEX_MODEL_PROVIDER", DEFAULT_CODEX_PROVIDER_ID).strip()
    if not provider_id or not _PROVIDER_ID_RE.match(provider_id):
        raise CodexConfigError(f"Invalid CODEX_MODEL_PROVIDER={provider_id!r}")
    if provider_id.lower() in FORBIDDEN_BUILTIN_PROVIDERS:
        raise CodexConfigError(
            f"CODEX_MODEL_PROVIDER={provider_id!r} is forbidden because built-in providers ignore retry overrides; "
            f"use custom provider profile e.g. {DEFAULT_CODEX_PROVIDER_ID!r}"
        )

    requires_openai_auth, env_key = _validate_codex_home_provider(
        home_p,
        provider_id=provider_id,
        expected_model=model,
        expected_effort=effort,
    )

    return CodexConfig(
        provider="codex",
        cli_path=str(cli_p),
        codex_home=str(home_p),
        model=model,
        reasoning_effort=effort,
        timeout_seconds=timeout_s,
        provider_id=provider_id,
        requires_openai_auth=requires_openai_auth,
        env_key=env_key,
        model_spec="",
    )


def load_codex_config() -> CodexConfig:
    """Backward-compatible alias for :func:`load_llm_config`."""
    return load_llm_config()


def validate_startup_profile_and_focus(
    focus_path: str | os.PathLike[str] | None = None,
) -> tuple[str, str, str]:
    """Capture one normalized focus snapshot and return (profile, focus_text, focus_hash)."""
    snap: ProfileSnapshot = capture_profile_snapshot(focus_path)
    return snap.analysis_profile, snap.focus_text, snap.focus_hash


def compute_analysis_input_hash(
    *,
    title: str,
    summary: str,
    research_focus_hash: str,
    prompt_version: str,
) -> str:
    """Compute canonical SHA-256 input hash covering title, abstract, focus hash, and prompt version."""
    canonical = dumps_json_strict(
        {
            "prompt_version": prompt_version,
            "research_focus_hash": research_focus_hash,
            "summary": summary,
            "title": title,
        }
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_analysis_prompt(
    papers: Sequence[dict[str, Any]],
    *,
    focus_text: str,
) -> str:
    """Build English marker-only prompt solely from SQLite title/abstract and normalized focus."""
    if not papers:
        raise ValueError("build_analysis_prompt() requires at least one paper")
    if not focus_text or not focus_text.strip():
        raise ValueError("build_analysis_prompt() requires non-empty focus_text")

    blocks: list[str] = []
    for idx, p in enumerate(papers):
        title = str(p.get("title") or "").strip()
        summary = str(p.get("summary") or "").strip()
        if not title or not summary:
            raise ValueError(f"Paper at item {idx} missing title or summary")
        blocks.append(
            f"ITEM {idx}\n"
            f"Title: {title}\n"
            f"Abstract: {summary}"
        )

    items_section = "\n\n".join(blocks)
    n_items = len(papers)
    return (
        "You are an engineering-oriented AI/systems research analyst.\n"
        "Analyze each paper below strictly from its Title and Abstract against the Research Focus.\n"
        "Write every field in clear English. Do not invent metrics absent from the Abstract.\n"
        "Output ONLY the marker blocks below for items 0 through "
        f"{n_items - 1}, with no markdown code fences or extra commentary.\n"
        "Every marker line is mandatory for every item; never omit @@TOPICS@@ or any other "
        "marker. @@TOPICS@@ must contain at least one non-empty semicolon-separated English "
        "tag. @@CONTENT@@ must contain exactly one primary content tag: TRAINING, INFERENCE, "
        "RL, KERNEL, or AGENT. Choose the paper's primary contribution: use RL for RL "
        "post-training/rollout systems even when they also involve inference or kernels; "
        "use INFERENCE for serving/inference optimizations; use KERNEL only when kernel, "
        "compiler, or operator optimization is the primary contribution; use AGENT when "
        "agent-driven optimization is primary; use TRAINING for training systems. Use NONE "
        "alone only for an excluded paper that matches none of them. Every marker must be "
        "non-empty; if the Abstract gives no numeric performance data, write `N/A` for "
        "@@PERFORMANCE@@.\n\n"
        "<RESEARCH_FOCUS>\n"
        f"{focus_text.strip()}\n"
        "</RESEARCH_FOCUS>\n\n"
        "<PAPERS>\n"
        f"{items_section}\n"
        "</PAPERS>\n\n"
        "Required format per item (replace <i> with 0.."
        f"{n_items - 1}):\n"
        "@@ITEM <i>@@\n"
        "@@RELEVANCE@@ <integer 0-10>\n"
        "@@DECISION@@ <INCLUDE|EXCLUDE|UNCERTAIN>\n"
        "@@CONTENT@@ <exactly one: TRAINING|INFERENCE|RL|KERNEL|AGENT|NONE>\n"
        "@@TOPICS@@ <semicolon-separated English topic tags>\n"
        "@@TLDR@@ <one-sentence summary>\n"
        "@@MOTIVATION@@ <research motivation>\n"
        "@@METHOD@@ <technical method>\n"
        "@@RESULT@@ <key findings/results>\n"
        "@@CONCLUSION@@ <conclusions>\n"
        "@@CORE_PROBLEM@@ <core engineering problem>\n"
        "@@APPROACH@@ <concise engineering approach>\n"
        "@@PERFORMANCE@@ <reported metrics or N/A>\n"
        "@@ENGINEERING_VALUE@@ <practical engineering value>\n"
        "@@RELEVANCE_REASON@@ <why it matches or misses the Research Focus>\n"
    )


def parse_analysis_markers(
    raw_text: str, *, expected_count: int
) -> list[ParsedPaperAnalysis]:
    """Strictly parse @@ITEM 0..N-1@@ and all 12+1 non-empty markers."""
    if expected_count <= 0:
        raise ValueError("expected_count must be > 0")
    if not raw_text or not raw_text.strip():
        raise MarkerParseError("Empty analysis output")

    matches = list(_MARKER_LINE_RE.finditer(raw_text))
    if not matches:
        raise MarkerParseError("No marker headers found in output")

    preamble = raw_text[: matches[0].start()].strip()
    if preamble:
        raise MarkerParseError(f"Unexpected text before @@ITEM 0@@: {preamble[:120]!r}")

    items_raw: dict[int, dict[str, str]] = {}
    current_item: int | None = None

    for idx, m in enumerate(matches):
        tag = m.group(1).strip()
        first_rest = m.group(2).strip()
        body_end = matches[idx + 1].start() if idx + 1 < len(matches) else len(raw_text)
        rest_block = raw_text[m.end() : body_end]
        value_parts = [first_rest, rest_block.strip()]
        value = "\n".join(part for part in value_parts if part).strip()

        item_m = _ITEM_TAG_RE.match(tag)
        if item_m:
            if value:
                raise MarkerParseError(
                    f"Unexpected trailing text on @@{tag}@@ header: {value[:80]!r}"
                )
            item_num = int(item_m.group(1))
            if item_num < 0 or item_num >= expected_count:
                raise MarkerParseError(
                    f"Out-of-range item index @@ITEM {item_num}@@ (expected 0..{expected_count - 1})"
                )
            if item_num in items_raw:
                raise MarkerParseError(f"Duplicate item header @@ITEM {item_num}@@")
            if item_num != len(items_raw):
                raise MarkerParseError(
                    f"Out-of-order item header @@ITEM {item_num}@@ (expected @@ITEM {len(items_raw)}@@)"
                )
            current_item = item_num
            items_raw[item_num] = {}
            continue

        if current_item is None:
            raise MarkerParseError(f"Marker @@{tag}@@ appeared before @@ITEM 0@@")
        if tag not in REQUIRED_ALL_MARKERS:
            raise MarkerParseError(f"Unknown marker @@{tag}@@ in item {current_item}")
        if tag in items_raw[current_item]:
            raise MarkerParseError(
                f"Duplicate marker @@{tag}@@ in item {current_item}"
            )
        if not value:
            raise MarkerParseError(
                f"Empty value for marker @@{tag}@@ in item {current_item}"
            )
        items_raw[current_item][tag] = value

    if len(items_raw) != expected_count:
        raise MarkerParseError(
            f"Expected {expected_count} items, parsed {len(items_raw)}"
        )

    results: list[ParsedPaperAnalysis] = []
    for i in range(expected_count):
        fields = items_raw[i]
        missing = [k for k in REQUIRED_ALL_MARKERS if k not in fields]
        if missing:
            raise MarkerParseError(
                f"Item {i} missing required markers: {', '.join(missing)}"
            )

        dec = fields["DECISION"].strip()
        if dec not in VALID_DECISIONS:
            raise MarkerParseError(
                f"Item {i} invalid @@DECISION@@={dec!r}; expected INCLUDE|EXCLUDE|UNCERTAIN"
            )

        rel_str = fields["RELEVANCE"].strip()
        if not re.fullmatch(r"-?\d+", rel_str):
            raise MarkerParseError(
                f"Item {i} invalid integer @@RELEVANCE@@={rel_str!r}"
            )
        rel_val = int(rel_str)
        if rel_val < 0 or rel_val > 10:
            raise MarkerParseError(
                f"Item {i} @@RELEVANCE@@={rel_val} out of range 0..10"
            )

        topics = [t.strip() for t in fields["TOPICS"].split(";") if t.strip()]
        if not topics:
            raise MarkerParseError(f"Item {i} @@TOPICS@@ yielded no non-empty tags")

        content_tags = [
            tag.strip().upper()
            for tag in re.split(r"[;,]", fields["CONTENT"])
            if tag.strip()
        ]
        if content_tags == ["NONE"]:
            content_tags = []
        elif "NONE" in content_tags:
            raise MarkerParseError(
                f"Item {i} @@CONTENT@@ must use NONE alone, got {fields['CONTENT']!r}"
            )
        invalid_content = [
            tag for tag in content_tags if tag not in VALID_CONTENT_TAGS
        ]
        if invalid_content:
            raise MarkerParseError(
                f"Item {i} unknown @@CONTENT@@ tag(s): {', '.join(invalid_content)}"
            )
        if len(content_tags) != 1:
            raise MarkerParseError(
                f"Item {i} @@CONTENT@@ must contain exactly one primary tag, got "
                f"{fields['CONTENT']!r}"
            )
        if dec in ("INCLUDE", "UNCERTAIN") and not content_tags:
            raise MarkerParseError(
                f"Item {i} @@CONTENT@@ requires one of "
                f"{', '.join(CONTENT_TAGS)} for an included paper"
            )

        results.append(
            ParsedPaperAnalysis(
                item_index=i,
                decision=dec,
                relevance=rel_val,
                topics=topics,
                content_tags=content_tags,
                tldr=fields["TLDR"],
                motivation=fields["MOTIVATION"],
                method=fields["METHOD"],
                result=fields["RESULT"],
                conclusion=fields["CONCLUSION"],
                core_problem=fields["CORE_PROBLEM"],
                approach=fields["APPROACH"],
                performance=fields["PERFORMANCE"],
                engineering_value=fields["ENGINEERING_VALUE"],
                relevance_reason=fields["RELEVANCE_REASON"],
            )
        )
    return results


def _build_explicit_codex_env(cfg: CodexConfig) -> dict[str, str]:
    """Build deterministic environment for Codex CLI without leaking claude settings."""
    env: dict[str, str] = {}
    for key in (
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TMPDIR",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "NO_PROXY",
        "no_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "http_proxy",
        "https_proxy",
        "OPENAI_API_KEY",
    ):
        val = os.environ.get(key)
        if val is not None:
            env[key] = val
    if cfg.env_key and cfg.env_key in os.environ:
        env[cfg.env_key] = os.environ[cfg.env_key]
    extra_env_var = os.environ.get("CODEX_PROVIDER_ENV_KEY", "").strip()
    if extra_env_var and extra_env_var in os.environ:
        env[extra_env_var] = os.environ[extra_env_var]
    env["CODEX_HOME"] = cfg.codex_home
    return env


def _build_explicit_opencode_env(cfg: CodexConfig) -> dict[str, str]:
    """Build deterministic environment for OpenCode without leaking Codex settings."""
    env: dict[str, str] = {}
    for key in (
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TMPDIR",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "NO_PROXY",
        "no_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "http_proxy",
        "https_proxy",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
        "OPENCODE_CONFIG",
    ):
        val = os.environ.get(key)
        if val is not None:
            env[key] = val
    return env


def _try_parse_nested_error_json(msg: str) -> dict[str, Any] | None:
    stripped = msg.strip()
    if not (stripped.startswith("{") and stripped.endswith("}")):
        return None
    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    inner = parsed.get("error")
    return inner if isinstance(inner, dict) else parsed


def _classify_json_events(
    stdout_text: str, *, returncode: int, item_count: int = 1
) -> CodexError:
    """Classify structured --json event output into a CodexError without scraping free-form stderr."""
    events: list[dict[str, Any]] = []
    for raw_line in stdout_text.splitlines():
        line = raw_line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            events.append(obj)

    err_msg = ""
    status_code: int | None = None
    error_code: str | None = None
    retry_after_raw: str | None = None
    pre_send = False

    def _scan_fields(src: dict[str, Any]) -> None:
        nonlocal status_code, error_code, retry_after_raw, pre_send
        sc = src.get("status_code") if src.get("status_code") is not None else src.get("status")
        if isinstance(sc, int) and not isinstance(sc, bool):
            status_code = sc
        elif isinstance(sc, str) and sc.isdigit():
            status_code = int(sc)
        ec = src.get("code") or src.get("error_code")
        if isinstance(ec, str) and ec.strip():
            error_code = ec.strip()
        ra = src.get("retry_after")
        if ra is not None and str(ra).strip() != "":
            retry_after_raw = str(ra).strip()
        if src.get("pre_send") is True:
            pre_send = True

    for ev in events:
        if ev.get("type") not in ("error", "turn.failed"):
            continue
        err_obj = ev.get("error") if isinstance(ev.get("error"), dict) else ev
        msg_candidate = str(err_obj.get("message") or ev.get("message") or "").strip()
        if msg_candidate:
            err_msg = msg_candidate
            nested = _try_parse_nested_error_json(msg_candidate)
            if nested is not None:
                _scan_fields(nested)
        _scan_fields(ev)
        if err_obj is not ev:
            _scan_fields(err_obj)

    if error_code is None:
        lower_msg = err_msg.lower()
        if _CODEX_CONTEXT_WINDOW_DIAG in lower_msg:
            error_code = "context_length_exceeded"
        elif _CODEX_MAX_OUTPUT_TOKENS_DIAG in lower_msg:
            error_code = "max_tokens_exceeded"

    if status_code is None and err_msg:
        m_st = _STATUS_IN_JSON_EVENT_RE.search(err_msg)
        if m_st:
            status_code = int(m_st.group(1))

    diag = err_msg or f"Codex CLI exited with rc={returncode}"

    if "Missing environment variable:" in err_msg:
        return CodexError(
            diag,
            error_class="auth",
            account_level=True,
            pre_send=True,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=False,
        )

    if error_code in ("insufficient_quota", "quota_exhausted", "usage_limit_reached"):
        return CodexError(
            diag,
            error_class="quota_exhausted",
            account_level=True,
            pre_send=False,
            status_code=status_code or 429,
            error_code=error_code,
            retry_after_raw=retry_after_raw,
            returncode=returncode,
            connectivity_proved=True,
        )

    if error_code in ("invalid_api_key", "unauthorized", "authentication_failed") or status_code in (401, 403):
        return CodexError(
            diag,
            error_class="auth",
            account_level=True,
            pre_send=pre_send,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=(status_code is not None and not pre_send),
        )

    if status_code == 429 or error_code == "rate_limit_exceeded":
        return CodexError(
            diag,
            error_class="rate_limited",
            account_level=True,
            pre_send=False,
            status_code=429,
            error_code=error_code,
            retry_after_raw=retry_after_raw,
            returncode=returncode,
            connectivity_proved=True,
        )

    if status_code in (502, 503, 504) or error_code == "service_unavailable":
        return CodexError(
            diag,
            error_class="service_unavailable",
            account_level=True,
            pre_send=pre_send,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=(status_code is not None and not pre_send),
        )

    if error_code == "context_length_exceeded":
        err_cls = "batch_context_limit" if item_count > 1 else "paper_context_limit"
        return CodexError(
            diag,
            error_class=err_cls,
            account_level=False,
            pre_send=False,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=True,
        )

    if error_code == "max_tokens_exceeded":
        err_cls = "batch_output_limit" if item_count > 1 else "paper_output_limit"
        return CodexError(
            diag,
            error_class=err_cls,
            account_level=False,
            pre_send=False,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=True,
        )

    if (
        pre_send
        or error_code in ("network_pre_send", "dns_error", "connect_error", "tls_error")
        or (
            status_code is None
            and _PRE_SEND_TRANSPORT_RE.search(err_msg)
            and not _POST_SEND_STREAM_RE.search(err_msg)
        )
    ):
        return CodexError(
            diag,
            error_class="network_pre_send",
            account_level=True,
            pre_send=True,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=False,
        )

    if error_code in ("network_post_send", "stream_disconnected") or _POST_SEND_STREAM_RE.search(err_msg):
        return CodexError(
            diag,
            error_class="network_post_send",
            account_level=False,
            pre_send=False,
            status_code=status_code,
            error_code=error_code,
            returncode=returncode,
            connectivity_proved=True,
        )

    if error_code == "suspected_quota" or (
        error_code is None
        and status_code is None
        and _LIMIT_REACHED_RE.search(err_msg)
        and not _EXPLICIT_QUOTA_RE.search(err_msg)
    ):
        return CodexError(
            diag,
            error_class="suspected_quota",
            account_level=True,
            pre_send=False,
            status_code=status_code,
            error_code=error_code,
            retry_after_raw=retry_after_raw,
            returncode=returncode,
            connectivity_proved=True,
        )

    return CodexError(
        diag,
        error_class="unknown",
        account_level=False,
        pre_send=False,
        status_code=status_code,
        error_code=error_code,
        returncode=returncode,
        connectivity_proved=(status_code is not None and not pre_send),
    )


def _opencode_text_and_error(
    stdout_text: str,
) -> tuple[str, dict[str, Any] | None]:
    """Extract assistant text and the first error from an OpenCode JSON event stream."""
    texts: list[str] = []
    error: dict[str, Any] | None = None
    for raw_line in stdout_text.splitlines():
        line = raw_line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        typ = obj.get("type")
        part = obj.get("part") if isinstance(obj.get("part"), dict) else {}
        if typ == "text":
            text = part.get("text") if part else obj.get("text")
            if isinstance(text, str) and text:
                texts.append(text)
        elif typ == "error":
            err = obj.get("error")
            if isinstance(err, dict):
                error = dict(err)
            else:
                error = {"message": str(obj.get("message") or "OpenCode error")}
        elif typ == "step_finish":
            reason = str(part.get("reason") or "")
            if reason in ("error", "aborted", "cancelled") and error is None:
                error = {
                    "type": f"step.{reason}",
                    "message": f"OpenCode step ended with {reason}",
                }
    return "\n".join(text for text in texts if text).strip(), error


def _classify_opencode_error(
    error: dict[str, Any] | None,
    *,
    returncode: int,
    item_count: int = 1,
) -> CodexError:
    """Map an OpenCode event-stream error onto the shared typed error taxonomy."""
    err = error or {}
    message = str(err.get("message") or "").strip()
    error_type = str(err.get("type") or "").strip()
    haystack = f"{error_type} {message}".lower()

    status_code: int | None = None
    for candidate in re.findall(r"\b(?:status|http)\s*[:=]?\s*(\d{3})\b", haystack):
        status_code = int(candidate)
        break
    if status_code is None:
        explicit = re.search(r"\b(429|401|403|500|502|503|504)\b", haystack)
        if explicit:
            status_code = int(explicit.group(1))

    diag = message or f"OpenCode CLI exited with rc={returncode}"
    error_code = error_type or None

    def make(
        error_class: str,
        *,
        account_level: bool,
        pre_send: bool = False,
        status: int | None = None,
        retry_after_raw: str | None = None,
    ) -> CodexError:
        return CodexError(
            diag,
            error_class=error_class,
            account_level=account_level,
            pre_send=pre_send,
            status_code=status,
            error_code=error_code,
            retry_after_raw=retry_after_raw,
            returncode=returncode,
            connectivity_proved=(
                None
                if pre_send
                else (status is not None or error_class in ("rate_limited", "quota_exhausted", "suspected_quota"))
            ),
        )

    if any(word in haystack for word in ("quota", "usage limit", "usage_limit", "insufficient_quota", "credit")):
        return make("quota_exhausted", account_level=True, status=status_code or 429)
    if any(word in haystack for word in ("rate limit", "rate_limit", "too many requests", " 429", "status 429")):
        return make("rate_limited", account_level=True, status=status_code or 429)
    if any(
        word in haystack
        for word in (
            "unauthorized",
            "forbidden",
            "invalid api key",
            "authentication",
            "agent not found",
            "model unavailable",
            "model not found",
            "no-route",
            "no route",
        )
    ) or status_code in (401, 403):
        return make("auth", account_level=True, pre_send=True, status=status_code)
    if "context" in haystack and any(word in haystack for word in ("length", "window", "too many tokens", "input")):
        err_cls = "batch_context_limit" if item_count > 1 else "paper_context_limit"
        return make(err_cls, account_level=False, status=status_code)
    if any(word in haystack for word in ("max output", "max_output", "max tokens", "max_tokens", "output token")):
        err_cls = "batch_output_limit" if item_count > 1 else "paper_output_limit"
        return make(err_cls, account_level=False, status=status_code)
    if any(word in haystack for word in ("timeout", "timed out")):
        return make("timeout", account_level=False)
    if any(word in haystack for word in ("dns", "connection", "network", "econn", "fetch failed", "socket")):
        return make("network_pre_send", account_level=True, pre_send=True)
    if status_code in (500, 502, 503, 504) or any(
        word in haystack for word in ("service unavailable", "overloaded", "internal server error")
    ):
        return make("service_unavailable", account_level=True, status=status_code)
    return make("unknown", account_level=False, status=status_code)


def _codex_output_tempdir(
    store_dir: str | os.PathLike[str] | None = None,
) -> Path:
    """Put abandoned Codex output where Retention's orphan scan can collect it."""
    if store_dir is not None:
        store_path = Path(store_dir).resolve()
    else:
        store_env = os.environ.get("ARXIV_STORE_DIR", "").strip()
        if not store_env:
            return Path(tempfile.gettempdir())
        store_path = Path(store_env).resolve()
    if not store_path.is_dir():
        return Path(tempfile.gettempdir())
    try:
        with open_confined_private_subdir(
            store_path, "llm_responses", create=True
        ) as (path, _fd):
            return path
    except Exception:
        return Path(tempfile.gettempdir())


def _create_codex_output_file(
    store_dir: str | os.PathLike[str] | None = None,
) -> str:
    fd, out_path = tempfile.mkstemp(
        prefix="codex-out-", suffix=".txt", dir=str(_codex_output_tempdir(store_dir))
    )
    os.close(fd)
    return out_path


def run_codex_exec(
    prompt: str,
    *,
    config: CodexConfig | None = None,
    timeout: int | None = None,
    cwd: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    heartbeat: LeaseHeartbeat | None = None,
    item_count: int = 1,
    runtime_deadline_exceeded_fn: Callable[[], bool] | None = None,
    pre_spawn_deadline_mono: float | None = None,
    model_hard_deadline_mono: float | None = None,
    post_call_deadline_fn: Callable[[], float | None] | None = None,
    reap_deadline_fn: Callable[[float], float | None] | None = None,
    on_spawn: Callable[[], None] | None = None,
    pre_spawn_commit_fn: Callable[[], None] | None = None,
    pre_spawn_verify_fn: Callable[[], None] | None = None,
    owner_expired_fn: Callable[[], bool] | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> str:
    """Invoke the configured LLM harness exactly once with zero internal retries."""
    cfg = config if config is not None else load_llm_config()
    eff_timeout = int(timeout) if timeout is not None else cfg.timeout_seconds
    if eff_timeout <= 0 or eff_timeout > MAX_LLM_CALL_TIMEOUT:
        raise CodexConfigError(
            f"LLM harness timeout must be in 1..{MAX_LLM_CALL_TIMEOUT}s, got {eff_timeout}"
        )
    if cfg.harness == "opencode":
        return _run_opencode_exec(
            prompt,
            config=cfg,
            timeout=eff_timeout,
            cwd=cwd,
            store_dir=store_dir,
            heartbeat=heartbeat,
            item_count=item_count,
            runtime_deadline_exceeded_fn=runtime_deadline_exceeded_fn,
            pre_spawn_deadline_mono=pre_spawn_deadline_mono,
            model_hard_deadline_mono=model_hard_deadline_mono,
            post_call_deadline_fn=post_call_deadline_fn,
            reap_deadline_fn=reap_deadline_fn,
            on_spawn=on_spawn,
            pre_spawn_commit_fn=pre_spawn_commit_fn,
            pre_spawn_verify_fn=pre_spawn_verify_fn,
            owner_expired_fn=owner_expired_fn,
            mono_fn=mono_fn,
        )
    if cfg.requires_openai_auth:
        auth_file = Path(cfg.codex_home) / "auth.json"
        if not auth_file.is_file() and not os.environ.get("OPENAI_API_KEY", "").strip():
            raise CodexError(
                f"Missing OpenAI credentials in CODEX_HOME={cfg.codex_home} (no auth.json or OPENAI_API_KEY)",
                error_class="auth",
                account_level=True,
                pre_send=True,
            )
    work_dir = str(cwd) if cwd is not None else str(Path(__file__).resolve().parent.parent)

    prep_state: dict[str, Any] = {"path": None, "cancelled": False}

    def _prepare_output() -> str:
        path = _create_codex_output_file(store_dir)
        if prep_state["cancelled"]:
            try:
                os.unlink(path)
            except OSError:
                pass
            raise BoundedIOTimeoutError("Codex output preparation cancelled")
        prep_state["path"] = path
        return path

    def _cancel_output_prep() -> None:
        prep_state["cancelled"] = True
        path = prep_state["path"]
        if path:
            try:
                os.unlink(path)
            except OSError:
                pass

    prep_deadline = pre_spawn_deadline_mono
    if model_hard_deadline_mono is not None:
        prep_deadline = (
            float(model_hard_deadline_mono)
            if prep_deadline is None
            else min(float(prep_deadline), float(model_hard_deadline_mono))
        )
    if prep_deadline is not None:
        try:
            out_path = run_io_bounded(
                _prepare_output,
                deadline_mono=prep_deadline,
                mono_fn=mono_fn,
                op_name="prepare_codex_output",
                on_timeout=lambda _handle: _cancel_output_prep(),
            )
        except BoundedIOTimeoutError as exc:
            runtime_exceeded = (
                runtime_deadline_exceeded_fn is not None
                and bool(runtime_deadline_exceeded_fn())
            )
            raise PreSpawnAbortError(
                f"Codex output preparation exceeded the pre-spawn deadline: {exc}",
                error_class=(
                    "runtime_budget_exceeded" if runtime_exceeded else "codex_busy"
                ),
            ) from exc
    else:
        out_path = _prepare_output()
    proc: subprocess.Popen[Any] | None = None
    pgid: int | None = None

    def _resolve_post_call_deadline() -> float | None:
        cands: list[float] = []
        if model_hard_deadline_mono is not None:
            cands.append(float(model_hard_deadline_mono))
        if post_call_deadline_fn is not None:
            dl_val = post_call_deadline_fn()
            if dl_val is not None:
                cands.append(float(dl_val))
        return min(cands) if cands else None

    try:
        args = [
            cfg.cli_path,
            "exec",
            "--skip-git-repo-check",
            "--ephemeral",
            "--json",
            "--sandbox",
            "read-only",
            "--color",
            "never",
            "-m",
            cfg.model,
            "-c",
            f'model_reasoning_effort="{cfg.reasoning_effort}"',
            "-c",
            f'model_provider="{cfg.provider_id}"',
            "-c",
            f'model_providers.{cfg.provider_id}.wire_api="responses"',
            "-c",
            f"model_providers.{cfg.provider_id}.request_max_retries=0",
            "-c",
            f"model_providers.{cfg.provider_id}.stream_max_retries=0",
        ]
        if cfg.requires_openai_auth:
            args.extend(
                ["-c", f"model_providers.{cfg.provider_id}.requires_openai_auth=true"]
            )
        args.extend(["-o", out_path, "-"])
        env = _build_explicit_codex_env(cfg)

        def _check_spawn_gates(phase: str) -> float:
            if heartbeat is not None and (heartbeat.heartbeat_lost or not heartbeat.check_safety_deadline()):
                if hasattr(heartbeat, "record_pre_launch_abort"):
                    heartbeat.record_pre_launch_abort(
                        heartbeat.lost_reason or f"Lease safety gate blocked Codex spawn ({phase})",
                        error_class="heartbeat_lost",
                    )
                raise CodexError(
                    f"Lease safety gate blocked Codex spawn: {heartbeat.lost_reason}",
                    error_class="heartbeat_lost",
                    account_level=False,
                    pre_send=True,
                )
            if runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn():
                raise PreSpawnRuntimeDeadlineError(
                    f"Runtime budget exceeded at Codex spawn boundary ({phase})"
                )
            now_m = float(mono_fn())
            if pre_spawn_deadline_mono is not None and (float(pre_spawn_deadline_mono) - now_m) <= 0:
                raise PreSpawnAbortError(
                    f"Pre-spawn stage deadline expired before Codex spawn ({phase})",
                    error_class="codex_busy",
                )
            eff_comm = float(eff_timeout)
            if model_hard_deadline_mono is not None:
                rem_model = float(model_hard_deadline_mono) - now_m
                if rem_model <= 0:
                    raise PreSpawnAbortError(
                        f"Model deadline expired before Codex spawn ({phase})",
                        error_class="codex_busy",
                    )
                eff_comm = min(float(eff_timeout), rem_model)
            if phase == "pre_spawn" and owner_expired_fn is not None and owner_expired_fn():
                raise PreSpawnAbortError(
                    "Owner lease or reservation expired at Codex spawn boundary",
                    error_class="pre_launch_fence",
                )
            return eff_comm

        _check_spawn_gates("pre_commit")
        if pre_spawn_commit_fn is not None:
            pre_spawn_commit_fn()
        if pre_spawn_verify_fn is not None:
            pre_spawn_verify_fn()
        eff_comm_timeout = _check_spawn_gates("pre_spawn")

        child_reaped = False
        abnormal_exit = True

        def _reap_child_once(*, kill_group: bool) -> None:
            nonlocal child_reaped
            if child_reaped or proc is None:
                return
            child_reaped = True
            if heartbeat is not None:
                heartbeat.unregister_process(proc)
            if kill_group or proc.poll() is None:
                reap_dl = reap_deadline_fn(time.monotonic()) if reap_deadline_fn is not None else None
                terminate_process_group(proc, pgid=pgid, deadline_mono=reap_dl)
            else:
                try:
                    proc.wait(timeout=0.05)
                except Exception:
                    pass

        try:
            proc, pgid = spawn_session_process(
                args,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
                cwd=work_dir,
            )
        except OSError as exc:
            raise CodexError(
                f"Failed to spawn Codex CLI {cfg.cli_path!r}: {exc}",
                error_class="service_unavailable",
                account_level=True,
                pre_send=True,
            ) from exc

        if on_spawn is not None:
            on_spawn()
        if heartbeat is not None:
            heartbeat.register_process(proc, pgid=pgid)

        try:
            stdout_text, _stderr_text = proc.communicate(input=prompt, timeout=eff_comm_timeout)
        except subprocess.TimeoutExpired as exc:
            _reap_child_once(kill_group=True)
            if heartbeat is not None and heartbeat.heartbeat_lost:
                raise CodexError(
                    f"Lease lost during Codex execution: {heartbeat.lost_reason}",
                    error_class="heartbeat_lost",
                    account_level=False,
                    pre_send=False,
                ) from exc
            raise CodexError(
                f"Codex CLI timed out after {eff_timeout}s",
                error_class="timeout",
                account_level=False,
                pre_send=False,
            ) from exc

        if heartbeat is not None and heartbeat.heartbeat_lost:
            raise CodexError(
                f"Lease lost during Codex execution: {heartbeat.lost_reason}",
                error_class="heartbeat_lost",
                account_level=False,
                pre_send=False,
            )

        if proc.returncode != 0:
            raise _classify_json_events(
                stdout_text or "",
                returncode=int(proc.returncode),
                item_count=item_count,
            )

        read_dl = _resolve_post_call_deadline()
        try:
            output_text = run_io_bounded(
                lambda: Path(out_path).read_text(encoding="utf-8").strip(),
                deadline_mono=read_dl,
                mono_fn=mono_fn,
                op_name="read_codex_output",
            )
        except BoundedIOTimeoutError as exc:
            raise CodexError(
                f"Reading Codex output file timed out: {exc}",
                error_class="timeout",
                account_level=False,
                pre_send=False,
            ) from exc
        except OSError as exc:
            raise CodexError(
                f"Failed to read Codex output file {out_path}: {exc}",
                error_class="unknown",
                account_level=False,
            ) from exc

        if not output_text:
            classified = _classify_json_events(
                stdout_text or "",
                returncode=int(proc.returncode),
                item_count=item_count,
            )
            if classified.error_class != "unknown" or "Codex CLI exited" not in str(classified):
                raise classified
            raise CodexError(
                "Codex CLI returned exit 0 with empty output",
                error_class="unknown",
                account_level=False,
            )

        abnormal_exit = False
        with _stats_lock:
            _stats["calls"] += 1
        return output_text
    finally:
        if proc is not None:
            _reap_child_once(kill_group=abnormal_exit)
            for pipe in (proc.stdin, proc.stdout, proc.stderr):
                if pipe is not None:
                    try:
                        pipe.close()
                    except Exception:
                        pass
        def _unlink_out() -> None:
            try:
                os.unlink(out_path)
            except OSError:
                pass

        try:
            cleanup_dl = _resolve_post_call_deadline()
            if proc is None:
                no_spawn_deadline = (
                    pre_spawn_deadline_mono
                    if pre_spawn_deadline_mono is not None
                    else model_hard_deadline_mono
                )
                if no_spawn_deadline is not None:
                    no_spawn_deadline = float(no_spawn_deadline)
                    cleanup_dl = (
                        no_spawn_deadline
                        if cleanup_dl is None
                        else min(float(cleanup_dl), no_spawn_deadline)
                    )
            if cleanup_dl is not None:
                rem_cleanup = float(cleanup_dl) - float(mono_fn())
                if rem_cleanup <= 0.05:
                    try:
                        threading.Thread(
                            target=_unlink_out,
                            name="codex-out-unlink",
                            daemon=True,
                        ).start()
                    except Exception:
                        logger.warning(
                            "Could not start Codex output cleanup; leaving %s for retention",
                            out_path,
                        )
                else:
                    try:
                        run_io_bounded(
                            _unlink_out,
                            deadline_mono=cleanup_dl,
                            mono_fn=mono_fn,
                            op_name="unlink_codex_output",
                        )
                    except BoundedIOTimeoutError:
                        pass
                    except Exception as exc:
                        logger.warning(
                            "Could not start Codex output cleanup for %s; "
                            "leaving it for retention: %s",
                            out_path,
                            exc,
                        )
            else:
                _unlink_out()
        except Exception:
            logger.warning(
                "Failed to clean up Codex output file %s",
                out_path,
                exc_info=True,
            )


def _run_opencode_exec(
    prompt: str,
    *,
    config: CodexConfig,
    timeout: int,
    cwd: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    heartbeat: LeaseHeartbeat | None = None,
    item_count: int = 1,
    runtime_deadline_exceeded_fn: Callable[[], bool] | None = None,
    pre_spawn_deadline_mono: float | None = None,
    model_hard_deadline_mono: float | None = None,
    post_call_deadline_fn: Callable[[], float | None] | None = None,
    reap_deadline_fn: Callable[[float], float | None] | None = None,
    on_spawn: Callable[[], None] | None = None,
    pre_spawn_commit_fn: Callable[[], None] | None = None,
    pre_spawn_verify_fn: Callable[[], None] | None = None,
    owner_expired_fn: Callable[[], bool] | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> str:
    """Invoke the pinned OpenCode CLI once and parse its JSON event stream."""
    del store_dir  # OpenCode writes its own session data; no Codex output temp file.
    work_dir = str(cwd) if cwd is not None else str(Path(__file__).resolve().parent.parent)

    def _check_spawn_gates(phase: str) -> float:
        if heartbeat is not None and (
            heartbeat.heartbeat_lost or not heartbeat.check_safety_deadline()
        ):
            if hasattr(heartbeat, "record_pre_launch_abort"):
                heartbeat.record_pre_launch_abort(
                    heartbeat.lost_reason
                    or f"Lease safety gate blocked OpenCode spawn ({phase})",
                    error_class="heartbeat_lost",
                )
            raise CodexError(
                f"Lease safety gate blocked OpenCode spawn: {heartbeat.lost_reason}",
                error_class="heartbeat_lost",
                account_level=False,
                pre_send=True,
            )
        if runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn():
            raise PreSpawnRuntimeDeadlineError(
                f"Runtime budget exceeded at OpenCode spawn boundary ({phase})"
            )
        now_m = float(mono_fn())
        if pre_spawn_deadline_mono is not None and (
            float(pre_spawn_deadline_mono) - now_m
        ) <= 0:
            raise PreSpawnAbortError(
                f"Pre-spawn stage deadline expired before OpenCode spawn ({phase})",
                error_class="codex_busy",
            )
        eff_comm = float(timeout)
        if model_hard_deadline_mono is not None:
            rem_model = float(model_hard_deadline_mono) - now_m
            if rem_model <= 0:
                raise PreSpawnAbortError(
                    f"Model deadline expired before OpenCode spawn ({phase})",
                    error_class="codex_busy",
                )
            eff_comm = min(eff_comm, rem_model)
        if phase == "pre_spawn" and owner_expired_fn is not None and owner_expired_fn():
            raise PreSpawnAbortError(
                "Owner lease or reservation expired at OpenCode spawn boundary",
                error_class="pre_launch_fence",
            )
        return eff_comm

    _check_spawn_gates("pre_commit")
    if pre_spawn_commit_fn is not None:
        pre_spawn_commit_fn()
    if pre_spawn_verify_fn is not None:
        pre_spawn_verify_fn()
    eff_comm_timeout = _check_spawn_gates("pre_spawn")

    args = [
        config.cli_path,
        "run",
        "--standalone",
        "--format",
        "json",
        "--model",
        config.model_spec or config.model,
        "--archived",
        "--title",
        "arxiv-llm",
    ]
    if config.agent:
        args.extend(["--agent", config.agent])
    env = _build_explicit_opencode_env(config)

    proc: subprocess.Popen[Any] | None = None
    pgid: int | None = None
    child_reaped = False

    def _reap_child_once(*, kill_group: bool) -> None:
        nonlocal child_reaped
        if child_reaped or proc is None:
            return
        child_reaped = True
        if heartbeat is not None:
            heartbeat.unregister_process(proc)
        if kill_group or proc.poll() is None:
            reap_dl = (
                reap_deadline_fn(time.monotonic())
                if reap_deadline_fn is not None
                else None
            )
            terminate_process_group(proc, pgid=pgid, deadline_mono=reap_dl)
        else:
            try:
                proc.wait(timeout=0.05)
            except Exception:
                pass

    try:
        try:
            proc, pgid = spawn_session_process(
                args,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
                cwd=work_dir,
            )
        except OSError as exc:
            raise CodexError(
                f"Failed to spawn OpenCode CLI {config.cli_path!r}: {exc}",
                error_class="service_unavailable",
                account_level=True,
                pre_send=True,
            ) from exc

        if on_spawn is not None:
            on_spawn()
        if heartbeat is not None:
            heartbeat.register_process(proc, pgid=pgid)

        try:
            stdout_text, _stderr_text = proc.communicate(
                input=prompt, timeout=eff_comm_timeout
            )
        except subprocess.TimeoutExpired as exc:
            _reap_child_once(kill_group=True)
            if heartbeat is not None and heartbeat.heartbeat_lost:
                raise CodexError(
                    f"Lease lost during OpenCode execution: {heartbeat.lost_reason}",
                    error_class="heartbeat_lost",
                    account_level=False,
                    pre_send=False,
                ) from exc
            raise CodexError(
                f"OpenCode CLI timed out after {timeout}s",
                error_class="timeout",
                account_level=False,
                pre_send=False,
            ) from exc

        if heartbeat is not None and heartbeat.heartbeat_lost:
            raise CodexError(
                f"Lease lost during OpenCode execution: {heartbeat.lost_reason}",
                error_class="heartbeat_lost",
                account_level=False,
                pre_send=False,
            )

        output_text, event_error = _opencode_text_and_error(stdout_text or "")
        if event_error is not None:
            raise _classify_opencode_error(
                event_error,
                returncode=int(proc.returncode or 0),
                item_count=item_count,
            )
        if proc.returncode != 0:
            raise _classify_opencode_error(
                None,
                returncode=int(proc.returncode),
                item_count=item_count,
            )
        if not output_text:
            raise CodexError(
                "OpenCode CLI returned exit 0 with empty output",
                error_class="unknown",
                account_level=False,
            )
        with _stats_lock:
            _stats["calls"] += 1
        return output_text
    finally:
        if proc is not None:
            _reap_child_once(kill_group=False)
            for pipe in (proc.stdin, proc.stdout, proc.stderr):
                if pipe is not None:
                    try:
                        pipe.close()
                    except Exception:
                        pass


_LLM_RESPONSES_DIR = "llm_responses"
_SAFE_RESPONSE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


class AccountCooldownError(RuntimeError):
    """Base error raised when account quota or rate-limit cooldown prevents claiming/calling."""

    def __init__(self, message: str, *, resume_at: int) -> None:
        super().__init__(message)
        self.resume_at = int(resume_at)


class QuotaPausedError(AccountCooldownError):
    """Raised when consumer_state.quota_resume_at is still in the future."""

    def __init__(self, resume_at: int) -> None:
        super().__init__(f"Codex account quota paused until {resume_at}", resume_at=resume_at)


class RateLimitedError(AccountCooldownError):
    """Raised when consumer_state.rate_limit_until is still in the future."""

    def __init__(self, retry_at: int) -> None:
        super().__init__(f"Codex account rate-limited until {retry_at}", resume_at=retry_at)


def resolve_confined_response_path(
    store_dir: str | os.PathLike[str], rel_path: str
) -> Path:
    """Resolve rel_path strictly inside non-symlink ARXIV_STORE_DIR/llm_responses/."""
    return resolve_confined_store_subpath(store_dir, _LLM_RESPONSES_DIR, rel_path)


def persist_raw_llm_response(
    store_dir: str | os.PathLike[str],
    *,
    key_prefix: str,
    raw_text: str,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> str:
    """Atomically save raw Codex response inside confined ARXIV_STORE_DIR/llm_responses/ and return relative path."""
    safe_stem = _SAFE_RESPONSE_NAME_RE.sub("_", str(key_prefix or "resp")).strip("._") or "resp"
    rel_name = f"{safe_stem}-{secrets.token_hex(4)}.txt"
    write_confined_file(
        store_dir,
        _LLM_RESPONSES_DIR,
        rel_name,
        raw_text.encode("utf-8"),
        dir_mode=0o700,
        file_mode=0o600,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
    )
    return rel_name


def _default_session_now_ms() -> int:
    return int(time.time() * 1000)


class CodexAccountSession:
    """Shared context manager holding codex-account.lock, recovering journal, and guarding single CLI calls."""

    def __init__(
        self,
        c: sqlite3.Connection,
        *,
        store_dir: str | os.PathLike[str] | None = None,
        lock_timeout: float | None = 5.0,
        busy_timeout_ms: int | None = None,
        deadline_mono: float | None = None,
        now_ms_fn: Callable[[], int] = _default_session_now_ms,
        pending_jobs: Sequence[Any] = (),
        recover_fn: Callable[[sqlite3.Connection, int], int] | None = None,
    ) -> None:
        self._conn = c
        self._store_dir = get_store_dir(store_dir)
        self._lock_timeout = lock_timeout
        self._busy_timeout_ms = busy_timeout_ms
        self._deadline_mono = deadline_mono
        self._now_ms_fn = now_ms_fn
        self._pending_jobs = tuple(pending_jobs)
        self._recover_fn = recover_fn
        self._lock_cm: Any = None
        self.session_token: str = uuid.uuid4().hex
        self.is_active = False
        self._has_run = False
        self.last_response_path: str | None = None
        self.last_call_seq: int | None = None
        self.recovered_outcomes: int = 0

    @property
    def store_dir(self) -> Path:
        return self._store_dir

    def __enter__(self) -> CodexAccountSession:
        from consumer.queue import (
            await_inflight_account_handoffs,
            bind_account_session_in_tx,
            recover_pending_account_outcomes,
            release_unstarted_sibling_jobs,
        )
        from storage.locks import BoundedIOTimeoutError

        lock_stage_deadline = self._deadline_mono
        eff_lock_timeout = self._lock_timeout
        if lock_stage_deadline is None and eff_lock_timeout is not None:
            lock_stage_deadline = time.monotonic() + float(eff_lock_timeout)
        if lock_stage_deadline is not None:
            rem_lock = lock_stage_deadline - time.monotonic()
            if rem_lock <= 0:
                raise LockAcquisitionError("Codex account-lock stage budget exhausted before lock wait")
            eff_lock_timeout = (
                rem_lock if eff_lock_timeout is None else min(float(eff_lock_timeout), rem_lock)
            )

        cm = file_lock("codex-account", store_dir=self._store_dir, timeout=eff_lock_timeout)
        cm.__enter__()
        self._lock_cm = cm
        self._has_run = False
        self.session_token = uuid.uuid4().hex
        prev_busy: int | None = None
        try:
            if lock_stage_deadline is not None and (lock_stage_deadline - time.monotonic()) <= 0:
                raise LockAcquisitionError("Codex account-lock stage budget exhausted after lock acquire")
            try:
                await_inflight_account_handoffs(
                    self._store_dir,
                    deadline_mono=lock_stage_deadline,
                )
            except BoundedIOTimeoutError as exc:
                raise LockAcquisitionError(
                    f"Pending account durability handoff unresolved before Codex launch: {exc}"
                ) from exc
            prev_busy = int(self._conn.execute("PRAGMA busy_timeout").fetchone()[0])
            eff_busy_cap = self._busy_timeout_ms if self._busy_timeout_ms is not None else prev_busy
            apply_busy_timeout(self._conn, self._deadline_mono, cap_ms=eff_busy_cap)
            now_ms = int(self._now_ms_fn())
            try:
                if self._recover_fn is not None:
                    self.recovered_outcomes = int(self._recover_fn(self._conn, now_ms) or 0)
                else:
                    self.recovered_outcomes = int(
                        recover_pending_account_outcomes(
                            self._conn,
                            now_ms=now_ms,
                            expired_only=False,
                            store_dir=self._store_dir,
                            deadline_mono=self._deadline_mono,
                            busy_cap_ms=eff_busy_cap,
                        )
                        or 0
                    )
            except BoundedIOTimeoutError as exc:
                raise LockAcquisitionError(
                    f"Bounded account intake recovery timed out: {exc}"
                ) from exc
            apply_busy_timeout(self._conn, self._deadline_mono, cap_ms=eff_busy_cap)
            state = self._conn.execute(
                "SELECT quota_resume_at, rate_limit_until FROM consumer_state WHERE id = 1"
            ).fetchone()
            if state is not None:
                q_res = state["quota_resume_at"]
                r_lim = state["rate_limit_until"]
                if q_res is not None and int(q_res) > now_ms:
                    if self._pending_jobs:
                        release_unstarted_sibling_jobs(
                            self._conn,
                            self._pending_jobs,
                            outcome="quota_exhausted",
                            last_error=f"Codex account quota paused until {q_res}",
                            retry_at=int(q_res),
                        )
                    raise QuotaPausedError(int(q_res))
                if r_lim is not None and int(r_lim) > now_ms:
                    if self._pending_jobs:
                        release_unstarted_sibling_jobs(
                            self._conn,
                            self._pending_jobs,
                            outcome="rate_limited",
                            last_error=f"Codex account rate-limited until {r_lim}",
                            retry_at=int(r_lim),
                        )
                    raise RateLimitedError(int(r_lim))
            with write_tx(
                self._conn,
                deadline_mono=self._deadline_mono,
                busy_cap_ms=eff_busy_cap,
            ):
                bind_account_session_in_tx(self._conn, session_token=self.session_token)
            self.is_active = True
            return self
        except BaseException:
            self.is_active = False
            self._lock_cm = None
            cm.__exit__(None, None, None)
            raise
        finally:
            if prev_busy is not None:
                try:
                    self._conn.execute(f"PRAGMA busy_timeout={prev_busy}")
                except sqlite3.Error:
                    pass

    def save_optional_response_artifact(
        self,
        raw_text: str,
        *,
        attempt_ids: Sequence[int],
        key_prefix: str | None = None,
        deadline_mono: float | None = None,
    ) -> str | None:
        """Persist optional raw LLM response artifact and attach path to attempts without affecting call outcome."""
        from consumer.queue import attach_attempt_response_path

        att_list = [int(a) for a in attempt_ids]
        if not att_list:
            return None
        try:
            if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
                raise TimeoutError("Post-call completion budget exhausted before raw response archival")
            rel_path = persist_raw_llm_response(
                self._store_dir,
                key_prefix=(key_prefix or f"att-{att_list[0]}"),
                raw_text=raw_text,
                deadline_mono=deadline_mono,
            )
            self.last_response_path = rel_path
            attach_attempt_response_path(
                self._conn,
                att_list,
                response_path=rel_path,
                store_dir=self._store_dir,
                deadline_mono=deadline_mono,
                busy_cap_ms=self._busy_timeout_ms,
            )
            return rel_path
        except Exception as exc:
            self.last_response_path = None
            logger.warning(
                "Optional raw LLM response archival failed (attempt_ids=%s): %s; continuing with CLI disposition",
                att_list,
                exc,
            )
            return None

    def run(
        self,
        prompt: str,
        *,
        config: CodexConfig | None = None,
        timeout: int | None = None,
        cwd: str | os.PathLike[str] | None = None,
        heartbeat: LeaseHeartbeat | None = None,
        item_count: int = 1,
        save_response_prefix: str | None = None,
        attempt_ids: Sequence[int] = (),
        expected_batch_id: str | None = None,
        expected_source: str | None = None,
        expected_jobs: Sequence[Any] | None = None,
        expected_request_id: str | None = None,
        pre_spawn_deadline_mono: float | None = None,
        model_hard_deadline_mono: float | None = None,
        post_call_deadline_fn: Callable[[], float] | None = None,
        reap_deadline_fn: Callable[[float], float | None] | None = None,
        runtime_deadline_exceeded_fn: Callable[[], bool] | None = None,
        runtime_mono_fn: Callable[[], float] = time.monotonic,
        on_spawn: Callable[[], None] | None = None,
        save_response: bool = True,
    ) -> str:
        """Execute at most one journaled Codex CLI call inside this active codex-account.lock session."""
        from consumer.queue import (
            mark_session_batch_launched_in_tx,
            read_batch_call_seq_readonly,
        )

        if not self.is_active:
            raise RuntimeError("CodexAccountSession.run() called outside an active codex_session()")
        if self._has_run:
            raise RuntimeError(
                "CodexAccountSession.run() allows at most one CLI invocation per codex-account.lock acquisition"
            )
        if self._conn.in_transaction:
            raise RuntimeError(
                "CodexAccountSession.run() cannot launch while caller SQLite transaction is uncommitted"
            )
        if expected_source not in ("consumer", "api_review"):
            raise ValueError(
                f"CodexAccountSession.run() requires explicit expected_source ('consumer'|'api_review'), got {expected_source!r}"
            )
        if expected_source == "consumer" and expected_jobs is None:
            raise ValueError("CodexAccountSession.run() requires expected_jobs for consumer calls")
        if expected_source == "api_review" and not (
            expected_request_id is not None and str(expected_request_id).strip()
        ):
            raise ValueError("CodexAccountSession.run() requires non-empty expected_request_id for api_review calls")

        att_list = [int(a) for a in attempt_ids]
        if not att_list:
            raise ValueError("CodexAccountSession.run() requires non-empty committed attempt_ids")
        if len(att_list) != len(set(att_list)):
            raise ValueError("CodexAccountSession.run() received duplicate attempt_ids")

        ph = ",".join("?" for _ in att_list)
        query_sql = f"""SELECT attempt_id, batch_id, source, job_id, arxiv_id, worker_id, lease_token, run_id,
                               started_at, outcome, consumed_at, response_path
                        FROM llm_attempts
                        WHERE attempt_id IN ({ph})"""

        db_file = ""
        check_now_ms = int(self._now_ms_fn())
        binding_row: sqlite3.Row | None = None
        call_seq_ro: int | None = None
        job_rows_by_id: dict[int, sqlite3.Row | None] = {}
        inflight_row: sqlite3.Row | None = None

        def _clamp_conn(qconn: sqlite3.Connection, cap_ms: int) -> None:
            if pre_spawn_deadline_mono is not None:
                apply_busy_timeout(
                    qconn,
                    pre_spawn_deadline_mono,
                    cap_ms=cap_ms,
                    mono_fn=runtime_mono_fn,
                )

        def _read_validation_state(
            qconn: sqlite3.Connection, *, cap_ms: int
        ) -> tuple[list[sqlite3.Row], int, sqlite3.Row | None, int | None]:
            _clamp_conn(qconn, cap_ms)
            q_rows = qconn.execute(query_sql, tuple(att_list)).fetchall()
            q_batches = {str(r["batch_id"] or "").strip() for r in q_rows}
            q_bid = next(iter(q_batches)) if len(q_batches) == 1 else ""
            if q_bid:
                _clamp_conn(qconn, cap_ms)
                q_total = int(
                    qconn.execute(
                        "SELECT COUNT(*) FROM llm_attempts WHERE batch_id = ?",
                        (q_bid,),
                    ).fetchone()[0]
                )
            else:
                q_total = -1
            _clamp_conn(qconn, cap_ms)
            q_bind = qconn.execute(
                "SELECT value FROM schema_meta WHERE key = 'codex_account_session_binding'"
            ).fetchone()
            if q_bid:
                _clamp_conn(qconn, cap_ms)
                q_seq = read_batch_call_seq_readonly(qconn, batch_id=q_bid)
            else:
                q_seq = None
            return q_rows, q_total, q_bind, q_seq

        try:
            _clamp_conn(self._conn, self._busy_timeout_ms)
            for db_row in self._conn.execute("PRAGMA database_list").fetchall():
                name = db_row["name"] if isinstance(db_row, sqlite3.Row) else db_row[1]
                fpath = db_row["file"] if isinstance(db_row, sqlite3.Row) else db_row[2]
                if name == "main" and fpath:
                    db_file = str(fpath)
                    break

            if db_file:
                ro_uri = f"{Path(db_file).resolve().as_uri()}?mode=ro"
                ro_timeout = 1.0
                if pre_spawn_deadline_mono is not None:
                    rem_ro = pre_spawn_deadline_mono - float(runtime_mono_fn())
                    if rem_ro <= 0:
                        raise PreSpawnAbortError(
                            "Pre-spawn stage budget exhausted before committed validation",
                            error_class="runtime_budget_exceeded"
                            if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                            else "codex_busy",
                        )
                    ro_timeout = min(1.0, max(0.01, rem_ro))
                ro_cap_ms = max(1, int(ro_timeout * 1000))
                ro_conn = sqlite3.connect(ro_uri, uri=True, timeout=ro_timeout)
                ro_conn.row_factory = sqlite3.Row
                try:
                    rows, batch_total, binding_row, call_seq_ro = _read_validation_state(
                        ro_conn, cap_ms=ro_cap_ms
                    )
                    check_now_ms = int(self._now_ms_fn())
                    if expected_source == "consumer":
                        for r in rows:
                            if r["job_id"] is not None:
                                _clamp_conn(ro_conn, ro_cap_ms)
                                jid = int(r["job_id"])
                                job_rows_by_id[jid] = ro_conn.execute(
                                    "SELECT status, worker_id, lease_token, lease_until, run_id FROM analysis_jobs WHERE job_id = ?",
                                    (jid,),
                                ).fetchone()
                                check_now_ms = int(self._now_ms_fn())
                    else:
                        _clamp_conn(ro_conn, ro_cap_ms)
                        inflight_row = ro_conn.execute(
                            "SELECT request_id, arxiv_id, expires_at FROM review_inflight WHERE request_id = ?",
                            (str(expected_request_id),),
                        ).fetchone()
                        check_now_ms = int(self._now_ms_fn())
                finally:
                    ro_conn.close()
                check_now_ms = int(self._now_ms_fn())
            else:
                rows, batch_total, binding_row, call_seq_ro = _read_validation_state(
                    self._conn, cap_ms=self._busy_timeout_ms
                )
                check_now_ms = int(self._now_ms_fn())
                if expected_source == "consumer":
                    for r in rows:
                        if r["job_id"] is not None:
                            _clamp_conn(self._conn, self._busy_timeout_ms)
                            jid = int(r["job_id"])
                            job_rows_by_id[jid] = self._conn.execute(
                                "SELECT status, worker_id, lease_token, lease_until, run_id FROM analysis_jobs WHERE job_id = ?",
                                (jid,),
                            ).fetchone()
                            check_now_ms = int(self._now_ms_fn())
                else:
                    _clamp_conn(self._conn, self._busy_timeout_ms)
                    inflight_row = self._conn.execute(
                        "SELECT request_id, arxiv_id, expires_at FROM review_inflight WHERE request_id = ?",
                        (str(expected_request_id),),
                    ).fetchone()
                    check_now_ms = int(self._now_ms_fn())
        except PreSpawnAbortError:
            raise
        except LockAcquisitionError as exc:
            raise PreSpawnAbortError(
                f"Pre-spawn stage budget exhausted during committed validation: {exc}",
                error_class="runtime_budget_exceeded"
                if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                else "codex_busy",
            ) from exc
        except sqlite3.DatabaseError as exc:
            err_cls = (
                "runtime_budget_exceeded"
                if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                else "pre_launch_store_busy"
            )
            raise PreSpawnAbortError(
                f"Committed validation read failed before Codex launch: {exc}",
                error_class=err_cls,
            ) from exc

        if len(rows) != len(att_list):
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() requires committed open llm_attempts rows "
                f"(expected {len(att_list)}, found {len(rows)})"
            )
        open_rows = [
            r
            for r in rows
            if r["outcome"] is None and r["consumed_at"] is None and r["response_path"] is None
        ]
        if len(open_rows) != len(att_list):
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() requires committed open llm_attempts rows "
                f"(expected {len(att_list)}, found {len(open_rows)} open)"
            )

        batches = {str(r["batch_id"] or "").strip() for r in rows}
        if len(batches) != 1 or not next(iter(batches)):
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() requires attempts from exactly one committed batch, got {sorted(batches)!r}"
            )
        batch_id = next(iter(batches))
        if batch_total != len(att_list):
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() requires all {batch_total} attempt(s) of batch {batch_id!r}, got {len(att_list)}"
            )
        if expected_batch_id is not None and batch_id != str(expected_batch_id).strip():
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() batch mismatch: expected {expected_batch_id!r}, got {batch_id!r}"
            )

        sources = {str(r["source"] or "").strip() for r in rows}
        if len(sources) != 1 or next(iter(sources)) not in ("consumer", "api_review"):
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() requires single valid source ('consumer'|'api_review'), got {sorted(sources)!r}"
            )
        source = next(iter(sources))
        if source != expected_source:
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() source mismatch: expected {expected_source!r}, got {source!r}"
            )

        binding_data: dict[str, Any] | None = None
        if binding_row is not None:
            try:
                parsed_b = json.loads(str(binding_row["value"]))
                if isinstance(parsed_b, dict):
                    binding_data = parsed_b
            except Exception:
                binding_data = None
        if (
            not binding_data
            or str(binding_data.get("session_token") or "") != self.session_token
            or str(binding_data.get("bound_batch_id") or "") != batch_id
            or bool(binding_data.get("launched", False))
        ):
            raise PreSpawnAbortError(
                f"CodexAccountSession.run() refuses batch {batch_id!r} not freshly bound to the active lock acquisition"
            )

        if source == "consumer":
            assert expected_jobs is not None
            exp_tuples = {
                (int(j.job_id), str(j.worker_id), int(j.lease_token), str(j.run_id))
                for j in expected_jobs
            }
            got_tuples = {
                (
                    int(r["job_id"]) if r["job_id"] is not None else -1,
                    str(r["worker_id"] or ""),
                    int(r["lease_token"]) if r["lease_token"] is not None else -1,
                    str(r["run_id"] or ""),
                )
                for r in rows
            }
            if len(exp_tuples) != len(expected_jobs) or got_tuples != exp_tuples:
                raise PreSpawnAbortError(
                    "CodexAccountSession.run() consumer attempt ownership mismatch against expected_jobs"
                )
            for r in rows:
                if r["job_id"] is None:
                    raise PreSpawnAbortError("Consumer attempt missing job_id")
                j_row = job_rows_by_id.get(int(r["job_id"]))
                if (
                    j_row is None
                    or j_row["status"] != "PROCESSING"
                    or j_row["worker_id"] != r["worker_id"]
                    or j_row["lease_token"] != r["lease_token"]
                    or j_row["run_id"] != r["run_id"]
                    or j_row["lease_until"] is None
                    or int(j_row["lease_until"]) < check_now_ms
                ):
                    raise PreSpawnAbortError(
                        f"CodexAccountSession.run() consumer job {r['job_id']} live lease/ownership fence failed"
                    )
        else:
            exp_req = str(expected_request_id)
            for r in rows:
                if r["run_id"] != exp_req or r["worker_id"] != exp_req:
                    raise PreSpawnAbortError(
                        f"CodexAccountSession.run() Review request_id mismatch: expected {exp_req!r}, got {(r['run_id'], r['worker_id'])!r}"
                    )
                if (
                    inflight_row is None
                    or inflight_row["request_id"] != exp_req
                    or inflight_row["arxiv_id"] != r["arxiv_id"]
                    or int(inflight_row["expires_at"]) < check_now_ms
                ):
                    raise PreSpawnAbortError(
                        f"CodexAccountSession.run() Review reservation expired or does not match request_id {exp_req!r}"
                    )

        self.last_call_seq = call_seq_ro

        if pre_spawn_deadline_mono is not None and (pre_spawn_deadline_mono - float(runtime_mono_fn())) <= 0:
            raise PreSpawnAbortError(
                "Pre-spawn stage budget exhausted before Codex launch",
                error_class="runtime_budget_exceeded"
                if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                else "codex_busy",
            )
        if runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn():
            raise PreSpawnRuntimeDeadlineError("Runtime budget exceeded before Codex launch")

        committed_owner_deadline_ms: list[int | None] = [None]

        def _commit_launch_marker() -> None:
            if runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn():
                raise PreSpawnRuntimeDeadlineError("Runtime budget exceeded before launch marker")
            if pre_spawn_deadline_mono is not None and (pre_spawn_deadline_mono - float(runtime_mono_fn())) <= 0:
                raise PreSpawnAbortError(
                    "Pre-spawn stage budget exhausted before launch marker",
                    error_class="codex_busy",
                )
            try:
                marker_info: dict[str, int] | int | None = None
                with write_tx(
                    self._conn,
                    deadline_mono=pre_spawn_deadline_mono,
                    busy_cap_ms=self._busy_timeout_ms,
                    mono_fn=runtime_mono_fn,
                ):
                    marker_info = mark_session_batch_launched_in_tx(
                        self._conn,
                        session_token=self.session_token,
                        batch_id=batch_id,
                        attempt_ids=att_list,
                        source=source,
                        expected_jobs=expected_jobs,
                        expected_request_id=expected_request_id,
                        now_ms_fn=self._now_ms_fn,
                    )
                self._has_run = True
                if isinstance(marker_info, dict) and "owner_deadline_ms" in marker_info:
                    committed_owner_deadline_ms[0] = int(marker_info["owner_deadline_ms"])
            except PreSpawnAbortError:
                raise
            except sqlite3.DatabaseError as exc:
                err_cls = (
                    "runtime_budget_exceeded"
                    if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                    else "pre_launch_store_busy"
                )
                raise PreSpawnAbortError(
                    f"Launch-marker write failed before Codex spawn: {exc}",
                    error_class=err_cls,
                ) from exc
            except LockAcquisitionError as exc:
                raise PreSpawnAbortError(str(exc), error_class="codex_busy") from exc
            except RuntimeError as exc:
                raise PreSpawnAbortError(str(exc), error_class="pre_launch_fence") from exc

        def _record_owner_deadline(dl_ms: int) -> None:
            if committed_owner_deadline_ms[0] is None or int(dl_ms) < int(committed_owner_deadline_ms[0]):
                committed_owner_deadline_ms[0] = int(dl_ms)

        def _assert_owner_not_expired(msg: str) -> int:
            now_sample = int(self._now_ms_fn())
            if (
                committed_owner_deadline_ms[0] is not None
                and now_sample > int(committed_owner_deadline_ms[0])
            ):
                raise PreSpawnAbortError(msg, error_class="pre_launch_fence")
            return now_sample

        def _owner_expired() -> bool:
            if committed_owner_deadline_ms[0] is None:
                return False
            return int(self._now_ms_fn()) > int(committed_owner_deadline_ms[0])

        def _verify_owner_post_commit() -> None:
            """Revalidate committed attempts and owner expiry on fresh wall samples after COMMIT."""
            _assert_owner_not_expired(
                "Owner lease or reservation expired after launch-marker commit before Codex spawn"
            )

            def _check_conn(qconn: sqlite3.Connection, cap_ms: int) -> None:
                _clamp_conn(qconn, cap_ms)
                post_rows = qconn.execute(query_sql, tuple(att_list)).fetchall()
                _assert_owner_not_expired(
                    "Owner lease or reservation expired during post-commit attempt verification"
                )
                if (
                    len(post_rows) != len(att_list)
                    or any(
                        str(r["batch_id"] or "") != batch_id
                        or str(r["source"] or "") != source
                        or r["outcome"] is not None
                        or r["consumed_at"] is not None
                        or r["response_path"] is not None
                        for r in post_rows
                    )
                ):
                    raise PreSpawnAbortError(
                        "Attempts are no longer open after launch-marker commit",
                        error_class="pre_launch_fence",
                    )
                _clamp_conn(qconn, cap_ms)
                post_bind_row = qconn.execute(
                    "SELECT value FROM schema_meta WHERE key = 'codex_account_session_binding'"
                ).fetchone()
                _assert_owner_not_expired(
                    "Owner lease or reservation expired during post-commit binding verification"
                )
                try:
                    post_bind = json.loads(str(post_bind_row["value"])) if post_bind_row is not None else None
                except Exception:
                    post_bind = None
                if (
                    not isinstance(post_bind, dict)
                    or str(post_bind.get("session_token") or "") != self.session_token
                    or str(post_bind.get("bound_batch_id") or "") != batch_id
                    or not bool(post_bind.get("launched", False))
                ):
                    raise PreSpawnAbortError(
                        "Session launch binding lost after launch-marker commit",
                        error_class="pre_launch_fence",
                    )
                if source == "consumer":
                    for r in post_rows:
                        if r["job_id"] is None:
                            raise PreSpawnAbortError(
                                "Consumer attempt missing job_id after launch-marker commit",
                                error_class="pre_launch_fence",
                            )
                        _clamp_conn(qconn, cap_ms)
                        j_row = qconn.execute(
                            "SELECT status, worker_id, lease_token, lease_until, run_id FROM analysis_jobs WHERE job_id = ?",
                            (int(r["job_id"]),),
                        ).fetchone()
                        if (
                            j_row is None
                            or j_row["status"] != "PROCESSING"
                            or j_row["worker_id"] != r["worker_id"]
                            or j_row["lease_token"] != r["lease_token"]
                            or j_row["run_id"] != r["run_id"]
                            or j_row["lease_until"] is None
                        ):
                            raise PreSpawnAbortError(
                                f"Consumer lease expired or lost after launch-marker commit for job {r['job_id']}",
                                error_class="pre_launch_fence",
                            )
                        _record_owner_deadline(int(j_row["lease_until"]))
                        spawn_now_ms = _assert_owner_not_expired(
                            f"Consumer lease expired or lost after launch-marker commit for job {r['job_id']}"
                        )
                        if int(j_row["lease_until"]) < spawn_now_ms:
                            raise PreSpawnAbortError(
                                f"Consumer lease expired or lost after launch-marker commit for job {r['job_id']}",
                                error_class="pre_launch_fence",
                            )
                else:
                    exp_req = str(expected_request_id)
                    _clamp_conn(qconn, cap_ms)
                    inf_row = qconn.execute(
                        "SELECT request_id, arxiv_id, expires_at FROM review_inflight WHERE request_id = ?",
                        (exp_req,),
                    ).fetchone()
                    if inf_row is None or inf_row["expires_at"] is None:
                        raise PreSpawnAbortError(
                            f"Review reservation expired or lost after launch-marker commit for request_id {exp_req!r}",
                            error_class="pre_launch_fence",
                        )
                    _record_owner_deadline(int(inf_row["expires_at"]))
                    spawn_now_ms = _assert_owner_not_expired(
                        f"Review reservation expired or lost after launch-marker commit for request_id {exp_req!r}"
                    )
                    for r in post_rows:
                        if (
                            str(r["run_id"] or "") != exp_req
                            or str(r["worker_id"] or "") != exp_req
                            or inf_row["request_id"] != exp_req
                            or inf_row["arxiv_id"] != r["arxiv_id"]
                            or int(inf_row["expires_at"]) < spawn_now_ms
                        ):
                            raise PreSpawnAbortError(
                                f"Review reservation expired or lost after launch-marker commit for request_id {exp_req!r}",
                                error_class="pre_launch_fence",
                            )

            try:
                if db_file:
                    ro_uri = f"{Path(db_file).resolve().as_uri()}?mode=ro"
                    ro_timeout = 1.0
                    if pre_spawn_deadline_mono is not None:
                        rem_ro = pre_spawn_deadline_mono - float(runtime_mono_fn())
                        if rem_ro <= 0:
                            raise PreSpawnAbortError(
                                "Pre-spawn stage budget exhausted after launch-marker commit",
                                error_class="runtime_budget_exceeded"
                                if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                                else "codex_busy",
                            )
                        ro_timeout = min(1.0, max(0.01, rem_ro))
                    ro_conn = sqlite3.connect(ro_uri, uri=True, timeout=ro_timeout)
                    ro_conn.row_factory = sqlite3.Row
                    try:
                        _check_conn(ro_conn, max(1, int(ro_timeout * 1000)))
                    finally:
                        ro_conn.close()
                else:
                    _check_conn(self._conn, self._busy_timeout_ms)
                _assert_owner_not_expired(
                    "Owner lease or reservation expired after post-commit verification before Codex spawn"
                )
            except PreSpawnAbortError:
                raise
            except LockAcquisitionError as exc:
                raise PreSpawnAbortError(
                    f"Pre-spawn stage budget exhausted during post-commit verify: {exc}",
                    error_class="runtime_budget_exceeded"
                    if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                    else "codex_busy",
                ) from exc
            except sqlite3.DatabaseError as exc:
                err_cls = (
                    "runtime_budget_exceeded"
                    if (runtime_deadline_exceeded_fn is not None and runtime_deadline_exceeded_fn())
                    else "pre_launch_store_busy"
                )
                raise PreSpawnAbortError(
                    f"Post-commit ownership verification read failed before Codex launch: {exc}",
                    error_class=err_cls,
                ) from exc

        raw_text = run_codex_exec(
            prompt,
            config=config,
            timeout=timeout,
            cwd=cwd,
            store_dir=self._store_dir,
            heartbeat=heartbeat,
            item_count=item_count,
            runtime_deadline_exceeded_fn=runtime_deadline_exceeded_fn,
            pre_spawn_deadline_mono=pre_spawn_deadline_mono,
            model_hard_deadline_mono=model_hard_deadline_mono,
            post_call_deadline_fn=post_call_deadline_fn,
            reap_deadline_fn=reap_deadline_fn,
            on_spawn=on_spawn,
            pre_spawn_commit_fn=_commit_launch_marker,
            pre_spawn_verify_fn=_verify_owner_post_commit,
            owner_expired_fn=_owner_expired,
            mono_fn=runtime_mono_fn,
        )
        if save_response:
            post_deadline = post_call_deadline_fn() if post_call_deadline_fn is not None else None
            self.save_optional_response_artifact(
                raw_text,
                attempt_ids=att_list,
                key_prefix=(save_response_prefix or f"att-{att_list[0]}"),
                deadline_mono=post_deadline,
            )
        return raw_text

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.is_active = False
        self._has_run = False
        cm = self._lock_cm
        self._lock_cm = None
        if cm is not None:
            cm.__exit__(exc_type, exc, tb)
        return False


def codex_session(
    c: sqlite3.Connection,
    *,
    store_dir: str | os.PathLike[str] | None = None,
    lock_timeout: float | None = 5.0,
    busy_timeout_ms: int | None = None,
    deadline_mono: float | None = None,
    now_ms_fn: Callable[[], int] = _default_session_now_ms,
    pending_jobs: Sequence[Any] = (),
    recover_fn: Callable[[sqlite3.Connection, int], int] | None = None,
) -> CodexAccountSession:
    """Return the shared account-lock context manager wrapping recover -> cooldown check -> single CLI run."""
    return CodexAccountSession(
        c,
        store_dir=store_dir,
        lock_timeout=lock_timeout,
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
        now_ms_fn=now_ms_fn,
        pending_jobs=pending_jobs,
        recover_fn=recover_fn,
    )


def stats() -> dict[str, int]:
    with _stats_lock:
        return dict(_stats)


def describe() -> str:
    cfg = load_llm_config()
    model = cfg.model_spec or cfg.model
    return f"{cfg.harness}(model={model}, reasoning={cfg.reasoning_effort})"
