"""Tests for strict Codex CLI driver, 12+1 marker parser, profile backfill, and Consumer CLI wiring."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Sequence

import pytest

from ai.llm import (
    REQUIRED_ALL_MARKERS,
    CodexConfigError,
    CodexError,
    MarkerParseError,
    build_analysis_prompt,
    compute_analysis_input_hash,
    load_codex_config,
    parse_analysis_markers,
    run_codex_exec,
    validate_startup_profile_and_focus,
)
from consumer.config import load_consumer_config
from consumer.consumer import JobSuccessOutput, main as consumer_main, run_consumer_once
from producer.enqueue_profile_backfill import BackfillError, enqueue_profile_backfill
from publisher.publisher import format_jsonl_record
from storage.config import ConfigError, DEFAULT_PROMPT_VERSION, get_analysis_profile
from storage.db import conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database


def _make_item_block(idx: int, *, performance: str = "1.8x throughput over baseline") -> str:
    return (
        f"@@ITEM {idx}@@\n"
        "@@RELEVANCE@@ 8\n"
        "@@DECISION@@ INCLUDE\n"
        "@@CONTENT@@ TRAINING\n"
        "@@TOPICS@@ distributed training; fault tolerance\n"
        f"@@TLDR@@ Paper {idx} improves checkpoint recovery.\n"
        f"@@MOTIVATION@@ Reduce GPU idle time during failures for item {idx}.\n"
        "@@METHOD@@ Asynchronous sharded state snapshots.\n"
        "@@RESULT@@ Cuts recovery overhead by 45%.\n"
        "@@CONCLUSION@@ Practical for large clusters.\n"
        "@@CORE_PROBLEM@@ Checkpoint stalls on node loss.\n"
        "@@APPROACH@@ Pipelined CPU-host staging.\n"
        f"@@PERFORMANCE@@ {performance}\n"
        "@@ENGINEERING_VALUE@@ High drop-in applicability.\n"
        "@@RELEVANCE_REASON@@ Directly addresses fault-tolerant distributed ML.\n"
    )


def _write_fake_codex(path: Path, script_body: str) -> Path:
    path.write_text("#!" + sys.executable + "\n" + script_body, encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _setup_codex_home(
    codex_home: Path,
    *,
    provider_id: str = "openai_no_retry",
    wire_api: str = "responses",
    request_max_retries: int = 0,
    stream_max_retries: int = 0,
    requires_openai_auth: bool = True,
    env_key: str | None = None,
    base_url: str | None = None,
    write_auth_json: bool = True,
    model: str = "gpt-6-luna",
    effort: str = "max",
) -> Path:
    codex_home.mkdir(parents=True, exist_ok=True)
    lines = [
        f'model = "{model}"',
        f'model_reasoning_effort = "{effort}"',
        f'model_provider = "{provider_id}"',
        "",
        f"[model_providers.{provider_id}]",
        'name = "OpenAI Zero Retry"',
        f'wire_api = "{wire_api}"',
        f"request_max_retries = {request_max_retries}",
        f"stream_max_retries = {stream_max_retries}",
    ]
    if base_url is not None:
        lines.append(f'base_url = "{base_url}"')
    if requires_openai_auth:
        lines.append("requires_openai_auth = true")
    if env_key is not None:
        lines.append(f'env_key = "{env_key}"')
    (codex_home / "config.toml").write_text("\n".join(lines) + "\n", encoding="utf-8")
    if write_auth_json:
        (codex_home / "auth.json").write_text(
            '{"tokens": {"access_token": "fixture-token"}}', encoding="utf-8"
        )
    return codex_home


def test_codex_config_validation_and_startup_profile(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_home = _setup_codex_home(tmp_path / "codex_home")
    fake_bin = _write_fake_codex(tmp_path / "codex", "import sys; sys.exit(0)\n")

    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1800")

    cfg = load_codex_config()
    assert cfg.provider == "codex"
    assert cfg.model == "gpt-6-luna"
    assert cfg.reasoning_effort == "max"
    assert cfg.timeout_seconds == 1800
    assert cfg.provider_id == "openai_no_retry"
    assert Path(cfg.cli_path).is_absolute()
    assert Path(cfg.codex_home).is_absolute()

    # Rejects non-codex provider, bare/non-exec CLI, relative/missing CODEX_HOME, non-Luna/Max, >1800s timeout, built-in/retry provider
    monkeypatch.setenv("LLM_PROVIDER", "claude")
    with pytest.raises(CodexConfigError, match="LLM_PROVIDER"):
        load_codex_config()
    monkeypatch.setenv("LLM_PROVIDER", "codex")

    monkeypatch.delenv("CODEX_CLI_PATH", raising=False)
    with pytest.raises(CodexConfigError, match="CODEX_CLI_PATH"):
        load_codex_config()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CODEX_CLI_PATH", "codex")
    with pytest.raises(CodexConfigError, match="absolute"):
        load_codex_config()
    non_exec = tmp_path / "non_exec"
    non_exec.write_text("x", encoding="utf-8")
    os.chmod(non_exec, stat.S_IRUSR)
    monkeypatch.setenv("CODEX_CLI_PATH", str(non_exec))
    with pytest.raises(CodexConfigError, match="executable"):
        load_codex_config()
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))

    monkeypatch.setenv("CODEX_HOME", "codex_home")
    with pytest.raises(CodexConfigError, match="absolute"):
        load_codex_config()
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "missing_home"))
    with pytest.raises(CodexConfigError, match="CODEX_HOME"):
        load_codex_config()
    monkeypatch.setenv("CODEX_HOME", str(codex_home))

    # Model and effort are configurable when CODEX_HOME/config.toml agrees.
    custom_home = _setup_codex_home(
        tmp_path / "codex_home_custom", model="gpt-5-mini", effort="medium"
    )
    monkeypatch.setenv("CODEX_HOME", str(custom_home))
    monkeypatch.setenv("LLM_MODEL", "gpt-5-mini")
    monkeypatch.setenv("LLM_EFFORT", "medium")
    custom_cfg = load_codex_config()
    assert custom_cfg.model == "gpt-5-mini"
    assert custom_cfg.reasoning_effort == "medium"

    # A CODEX_HOME profile that disagrees with the requested model is still rejected.
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.delenv("LLM_MODEL", raising=False)
    monkeypatch.delenv("LLM_EFFORT", raising=False)
    with pytest.raises(CodexConfigError, match="does not match"):
        load_codex_config()
    monkeypatch.delenv("CODEX_MODEL", raising=False)
    monkeypatch.setenv("CODEX_HOME", str(codex_home))

    for bad_to in ("0", "1801", "-5"):
        monkeypatch.setenv("LLM_CALL_TIMEOUT", bad_to)
        with pytest.raises(CodexConfigError, match="LLM_CALL_TIMEOUT"):
            load_codex_config()
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1800")

    monkeypatch.setenv("CODEX_MODEL_PROVIDER", "openai")
    with pytest.raises(CodexConfigError, match="forbidden"):
        load_codex_config()
    monkeypatch.delenv("CODEX_MODEL_PROVIDER", raising=False)

    bad_home = _setup_codex_home(tmp_path / "bad_retries_home", request_max_retries=2)
    monkeypatch.setenv("CODEX_HOME", str(bad_home))
    with pytest.raises(CodexConfigError, match="request_max_retries"):
        load_codex_config()
    monkeypatch.setenv("CODEX_HOME", str(codex_home))

    # Profile validation matches computed profile and rejects manual mismatch
    prof, focus_text, focus_hash = validate_startup_profile_and_focus(isolated_env["focus_file"])
    assert prof.endswith(f"_f{focus_hash}")
    assert "Systems for ML" in focus_text
    monkeypatch.setenv("ANALYSIS_PROFILE", "wrong_override")
    with pytest.raises(ConfigError, match="ANALYSIS_PROFILE"):
        validate_startup_profile_and_focus(isolated_env["focus_file"])


def test_prompt_canonical_hash_and_strict_marker_parser(
    isolated_env: dict[str, Path],
) -> None:
    _, focus_text, focus_hash = validate_startup_profile_and_focus(isolated_env["focus_file"])
    prompt = build_analysis_prompt(
        [{"title": "Cluster Title", "summary": "Abstract body"}],
        focus_text=focus_text,
    )
    assert "Cluster Title" in prompt
    assert "Abstract body" in prompt
    assert "cs.LG" not in prompt

    h1 = compute_analysis_input_hash(
        title="T", summary="S", research_focus_hash=focus_hash, prompt_version="structured-en-v2"
    )
    h2 = compute_analysis_input_hash(
        title="T", summary="S2", research_focus_hash=focus_hash, prompt_version="structured-en-v2"
    )
    h3 = compute_analysis_input_hash(
        title="T", summary="S", research_focus_hash="other" + focus_hash[5:], prompt_version="structured-en-v2"
    )
    assert h1 != h2 and h1 != h3

    raw_two = _make_item_block(0, performance="N/A") + "\n" + _make_item_block(1)
    parsed = parse_analysis_markers(raw_two, expected_count=2)
    assert len(parsed) == 2
    assert parsed[0].performance == "N/A"
    assert parsed[0].topics == ["distributed training", "fault tolerance"]

    # Payload JSON round-trips through Publisher formatter cleanly
    formatted = format_jsonl_record(
        {
            "arxiv_id": "2612.00001",
            "title": "Cluster Title",
            "summary": "Abstract body",
            "authors_json": '["Alice"]',
            "categories_json": '["cs.LG"]',
            "primary_category": "cs.LG",
            "abs": "https://arxiv.org/abs/2612.00001",
            "pdf": "https://arxiv.org/pdf/2612.00001",
            "payload_json": parsed[0].to_payload_json(),
            "relevance": parsed[0].relevance,
        }
    )
    assert formatted["AI"]["tldr"] == parsed[0].tldr
    assert formatted["relevance_score"] == 8
    assert formatted["trend_tags"] == ["distributed training", "fault tolerance"]

    # Negative parser checks: drop each required marker, duplicate item, 4/5 items, relevance=11, empty performance
    valid_one = _make_item_block(0)
    for marker in REQUIRED_ALL_MARKERS:
        dropped = "\n".join(ln for ln in valid_one.splitlines() if not ln.startswith(f"@@{marker}@@"))
        with pytest.raises(MarkerParseError):
            parse_analysis_markers(dropped, expected_count=1)

    with pytest.raises(MarkerParseError, match="Duplicate item"):
        parse_analysis_markers(valid_one + "\n" + valid_one, expected_count=2)

    four_of_five = "\n".join(_make_item_block(i) for i in range(4))
    with pytest.raises(MarkerParseError, match="Expected 5 items"):
        parse_analysis_markers(four_of_five, expected_count=5)

    with pytest.raises(MarkerParseError, match="out of range 0..10"):
        parse_analysis_markers(valid_one.replace("@@RELEVANCE@@ 8", "@@RELEVANCE@@ 11"), expected_count=1)

    with pytest.raises(MarkerParseError, match="invalid integer"):
        parse_analysis_markers(valid_one.replace("@@RELEVANCE@@ 8", "@@RELEVANCE@@ 8.5"), expected_count=1)

    with pytest.raises(MarkerParseError, match="Empty value"):
        parse_analysis_markers(
            valid_one.replace("@@PERFORMANCE@@ 1.8x throughput over baseline", "@@PERFORMANCE@@ "),
            expected_count=1,
        )

    with pytest.raises(MarkerParseError, match="DECISION"):
        parse_analysis_markers(valid_one.replace("@@DECISION@@ INCLUDE", "@@DECISION@@ MAYBE"), expected_count=1)

    with pytest.raises(MarkerParseError, match="exactly one"):
        parse_analysis_markers(
            valid_one.replace("@@CONTENT@@ TRAINING", "@@CONTENT@@ TRAINING;INFERENCE"),
            expected_count=1,
        )

    with pytest.raises(MarkerParseError, match="Unknown marker"):
        parse_analysis_markers(valid_one + "@@EXTRA@@ junk\n", expected_count=1)


def test_run_codex_exec_zero_retries_no_rc_nonzero_text_and_structured_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_home = _setup_codex_home(tmp_path / "codex_home")
    calls_log = tmp_path / "calls.txt"
    mode_file = tmp_path / "mode.txt"

    fake_bin = _write_fake_codex(
        tmp_path / "codex",
        f"""
import json, os, subprocess, sys, time
from pathlib import Path

with open({str(calls_log)!r}, "a", encoding="utf-8") as f:
    f.write("call\\n")

args = sys.argv[1:]
assert "--ephemeral" in args and "--json" in args
assert 'model_provider="openai_no_retry"' in args
assert 'model_providers.openai_no_retry.wire_api="responses"' in args
assert "model_providers.openai_no_retry.request_max_retries=0" in args
assert "model_providers.openai_no_retry.stream_max_retries=0" in args
assert "model_providers.openai_no_retry.requires_openai_auth=true" in args
assert os.environ.get("CODEX_HOME") == {str(codex_home.resolve())!r}
assert os.getpgid(os.getpid()) == os.getpid()  # spawned in its own session!

out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
prompt = sys.stdin.read()

if mode == "ok":
    Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
elif mode == "rc1_with_text":
    Path(out_path).write_text("MUST_NOT_BE_ACCEPTED", encoding="utf-8")
    print(json.dumps({{"type": "error", "message": "unexpected status 503 Service Unavailable: overloaded"}}))
    print(json.dumps({{"type": "turn.failed", "error": {{"message": "unexpected status 503 Service Unavailable: overloaded"}}}}))
    sys.exit(1)
elif mode == "429":
    print(json.dumps({{"type": "error", "message": "exceeded retry limit, last status: 429 Too Many Requests"}}))
    sys.exit(1)
elif mode == "401":
    print(json.dumps({{"type": "error", "message": "unexpected status 401 Unauthorized: bad key"}}))
    sys.exit(1)
elif mode == "missing_cred":
    print(json.dumps({{"type": "error", "message": "Missing environment variable: `OPENAI_API_KEY`."}}))
    sys.exit(1)
elif mode == "quota_json":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "insufficient_quota", "status": 429, "message": "quota exhausted"}}}}))
    sys.exit(1)
elif mode == "ctx_limit":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "context_length_exceeded", "message": "too long"}}}}))
    sys.exit(1)
elif mode == "cli_ctx_diag":
    print(json.dumps({{"type": "error", "message": "Codex ran out of room in the model's context window. Start a new thread or clear earlier history before retrying."}}))
    sys.exit(1)
elif mode == "nested_max_tok":
    print(json.dumps({{"type": "turn.failed", "error": {{"message": json.dumps({{"error": {{"message": "max tokens exceeded", "type": "invalid_request_error", "code": "max_tokens_exceeded"}}}})}}}}))
    sys.exit(1)
elif mode == "retry_after_zero":
    print(json.dumps({{"type": "error", "status_code": 429, "retry_after": 0, "message": "rate limit zero"}}))
    sys.exit(1)
elif mode == "dns_presend":
    print(json.dumps({{"type": "error", "message": "dns error: failed to lookup address information"}}))
    sys.exit(1)
elif mode == "ambig_transport":
    print(json.dumps({{"type": "error", "message": "transport error: connection reset by peer"}}))
    sys.exit(1)
elif mode == "timeout":
    time.sleep(10)
""",
    )

    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    mode_file.write_text("ok", encoding="utf-8")
    assert run_codex_exec("hello prompt") == "VALID_TEXT"
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 1

    # Nonzero exit MUST NOT accept out_path text AND MUST NOT retry (calls_log increments by 1 only!)
    mode_file.write_text("rc1_with_text", encoding="utf-8")
    with pytest.raises(CodexError) as exc_503:
        run_codex_exec("hello prompt")
    assert exc_503.value.error_class == "service_unavailable"
    assert exc_503.value.account_level is True
    assert exc_503.value.status_code == 503
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 2

    for mode_name, exp_cls, exp_acct, exp_presend, item_cnt in (
        ("429", "rate_limited", True, False, 1),
        ("401", "auth", True, False, 1),
        ("missing_cred", "auth", True, True, 1),
        ("quota_json", "quota_exhausted", True, False, 1),
        ("ctx_limit", "batch_context_limit", False, False, 2),
        ("ctx_limit", "paper_context_limit", False, False, 1),
        ("cli_ctx_diag", "batch_context_limit", False, False, 5),
        ("cli_ctx_diag", "paper_context_limit", False, False, 1),
        ("nested_max_tok", "batch_output_limit", False, False, 5),
        ("nested_max_tok", "paper_output_limit", False, False, 1),
        ("dns_presend", "network_pre_send", True, True, 1),
        ("ambig_transport", "unknown", False, False, 1),
    ):
        mode_file.write_text(mode_name, encoding="utf-8")
        with pytest.raises(CodexError) as exc_info:
            run_codex_exec("p", item_count=item_cnt)
        assert exc_info.value.error_class == exp_cls
        assert exc_info.value.account_level is exp_acct
        assert exc_info.value.pre_send is exp_presend

    mode_file.write_text("retry_after_zero", encoding="utf-8")
    with pytest.raises(CodexError) as exc_ra0:
        run_codex_exec("p")
    assert exc_ra0.value.error_class == "rate_limited"
    assert exc_ra0.value.retry_after_raw == "0"

    # Timeout kills session process group and raises timeout error
    mode_file.write_text("timeout", encoding="utf-8")
    t0 = time.monotonic()
    with pytest.raises(CodexError) as exc_to:
        run_codex_exec("p", timeout=1)
    assert exc_to.value.error_class == "timeout"
    assert time.monotonic() - t0 < 4.0

    # Explicit timeout > 1800 is rejected before spawn
    with pytest.raises(CodexConfigError, match="1800"):
        run_codex_exec("p", timeout=1801)

    # Missing auth.json and OPENAI_API_KEY under requires_openai_auth fails pre-send with 0 launches
    (codex_home / "auth.json").unlink()
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    calls_before = len(calls_log.read_text(encoding="utf-8").splitlines())
    with pytest.raises(CodexError) as exc_noauth:
        run_codex_exec("p")
    assert exc_noauth.value.error_class == "auth"
    assert exc_noauth.value.pre_send is True
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == calls_before


def test_opencode_harness_config_exec_and_error_taxonomy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls_log = tmp_path / "calls.txt"
    mode_file = tmp_path / "mode.txt"
    item_block = _make_item_block(0)

    fake_bin = _write_fake_codex(
        tmp_path / "opencode",
        f"""
import json, os, sys, time
from pathlib import Path

ITEM = {item_block!r}

with open({str(calls_log)!r}, "a", encoding="utf-8") as f:
    f.write("call\\n")

args = sys.argv[1:]
assert args[:1] == ["run"], args
assert "--standalone" in args
assert "--format" in args and args[args.index("--format") + 1] == "json"
assert "--archived" in args
model = args[args.index("--model") + 1]
assert model == "opencode-go/deepseek-v4.1-flash#high", model
agent = args[args.index("--agent") + 1]
assert agent == "arxiv-summary", agent
prompt = sys.stdin.read()
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()

if mode == "ok":
    print(json.dumps(dict(type="text", part=dict(type="text", text=ITEM))))
    print(json.dumps(dict(type="step_finish", part=dict(reason="stop"))))
    sys.exit(0)
elif mode == "rate_429":
    print(json.dumps(dict(type="error", error=dict(type="provider.rate-limit", message="429 Too Many Requests"))))
    sys.exit(0)
elif mode == "model_missing":
    print(json.dumps(dict(type="error", error=dict(type="provider.no-route", message="Model unavailable: opencode-go/nope"))))
    sys.exit(0)
elif mode == "ctx":
    print(json.dumps(dict(type="error", error=dict(type="provider.error", message="context length exceeded"))))
    sys.exit(0)
elif mode == "timeout":
    time.sleep(10)
""",
    )

    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    monkeypatch.setenv("LLM_HARNESS", "opencode")
    monkeypatch.setenv("OPENCODE_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("LLM_MODEL", "opencode-go/deepseek-v4.1-flash")
    monkeypatch.setenv("LLM_EFFORT", "high")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1800")

    cfg = load_codex_config()
    assert cfg.harness == "opencode"
    assert cfg.provider == "opencode"
    assert cfg.cli_path == str(fake_bin.resolve())
    assert cfg.model == "opencode-go/deepseek-v4.1-flash"
    assert cfg.model_spec == "opencode-go/deepseek-v4.1-flash#high"
    assert cfg.reasoning_effort == "high"
    assert cfg.agent == "arxiv-summary"
    assert cfg.requires_openai_auth is False

    # Without an explicit effort, OpenCode defaults to high.
    monkeypatch.delenv("LLM_EFFORT", raising=False)
    cfg_default = load_codex_config()
    assert cfg_default.reasoning_effort == "high"
    assert cfg_default.model_spec == "opencode-go/deepseek-v4.1-flash#high"
    monkeypatch.setenv("LLM_EFFORT", "high")

    mode_file.write_text("ok", encoding="utf-8")
    raw = run_codex_exec("summarize one paper")
    assert parse_analysis_markers(raw, expected_count=1)[0].decision == "INCLUDE"
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 1

    for mode_name, exp_cls, exp_acct in (
        ("rate_429", "rate_limited", True),
        ("model_missing", "auth", True),
        ("ctx", "paper_context_limit", False),
    ):
        mode_file.write_text(mode_name, encoding="utf-8")
        with pytest.raises(CodexError) as exc_info:
            run_codex_exec("p", config=cfg)
        assert exc_info.value.error_class == exp_cls
        assert exc_info.value.account_level is exp_acct

    mode_file.write_text("timeout", encoding="utf-8")
    t0 = time.monotonic()
    with pytest.raises(CodexError) as exc_to:
        run_codex_exec("p", config=cfg, timeout=1)
    assert exc_to.value.error_class == "timeout"
    assert time.monotonic() - t0 < 4.0

    # A model-local variant wins when no explicit effort is set.
    monkeypatch.setenv("LLM_MODEL", "opencode-go/deepseek-v4.1-flash#high")
    monkeypatch.delenv("LLM_EFFORT", raising=False)
    cfg_variant = load_codex_config()
    assert cfg_variant.reasoning_effort == "high"
    assert cfg_variant.model_spec == "opencode-go/deepseek-v4.1-flash#high"

    # Explicit effort and model variant must agree.
    monkeypatch.setenv("LLM_EFFORT", "max")
    with pytest.raises(CodexConfigError, match="conflicts"):
        load_codex_config()

    monkeypatch.setenv("LLM_HARNESS", "claude")
    with pytest.raises(CodexConfigError, match="LLM_HARNESS"):
        load_codex_config()
    monkeypatch.setenv("LLM_HARNESS", "opencode")

    monkeypatch.setenv("OPENCODE_CLI_PATH", "opencode")
    with pytest.raises(CodexConfigError, match="absolute"):
        load_codex_config()


def test_profile_backfill_dry_run_date_range_reset_and_lock_isolation(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            # 12 papers across 2026-12-01..2026-12-05
            for i in range(12):
                aid = f"2612.{10000 + i:05d}"
                pdate = f"2026-12-0{(i % 5) + 1}"
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, ?, 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
                    (aid, pdate),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, 'Title', 'Summary', '["A"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
                    (aid, f"hash_{i}"),
                )
            # Paper 0 already has analysis_results for current profile -> skip
            c.execute(
                """INSERT INTO analysis_results (
                    arxiv_id, version, analysis_profile, input_hash, prompt_version,
                    decision, relevance, payload_json, created_at, updated_at
                ) VALUES ('2612.10000', 1, ?, 'ih', 'p1', 'INCLUDE', 8, '{}', 1000, 1000)""",
                (prof,),
            )
            # Paper 1 has PENDING job -> skip
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.10001', 1, ?, 'PENDING', 1000)",
                (prof,),
            )
            # Paper 2 has FAILED job (no result) -> reset to PENDING
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, attempt_count, last_error, created_at) "
                "VALUES ('2612.10002', 1, ?, 'FAILED', 3, 'old_err', 1000)",
                (prof,),
            )
            # Paper 3 has SUPERSEDED job (no result) -> reset to PENDING
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, attempt_count, created_at) "
                "VALUES ('2612.10003', 1, ?, 'SUPERSEDED', 1, 1000)",
                (prof,),
            )
    finally:
        c.close()

    # Hold publish.lock concurrently in a separate thread: backfill acquires ONLY producer.lock and MUST NOT block!
    import threading

    pub_held = threading.Event()
    pub_release = threading.Event()
    pub_err: list[Exception] = []

    def _hold_publish_lock() -> None:
        try:
            with file_lock("publish", store_dir=store_dir):
                pub_held.set()
                pub_release.wait(timeout=15.0)
        except Exception as exc:
            pub_err.append(exc)
            pub_held.set()

    t_pub = threading.Thread(target=_hold_publish_lock, daemon=True)
    t_pub.start()
    assert pub_held.wait(timeout=3.0)
    try:
        dry_rep = enqueue_profile_backfill(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            from_date="2026-12-01",
            to_date="2026-12-05",
            batch_size=3,
            dry_run=True,
        )
        assert dry_rep.scanned == 12
        assert dry_rep.would_insert == 8
        assert dry_rep.would_reset == 2
        assert dry_rep.skipped == 2
        assert dry_rep.inserted == 0
        assert dry_rep.reset == 0

        # Dry-run made zero writes
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 3
        finally:
            c.close()

        # Filtered date range (2026-12-03..2026-12-04) inserts only matching dates
        sub_rep = enqueue_profile_backfill(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            from_date="2026-12-03",
            to_date="2026-12-04",
            batch_size=2,
            dry_run=False,
        )
        assert sub_rep.scanned == 4  # papers 2,3,7,8 (dates 03 and 04)
        assert sub_rep.inserted == 2
        assert sub_rep.reset == 2

        # Full backfill finishes remaining dates and resets nothing extra
        full_rep = enqueue_profile_backfill(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            batch_size=4,
            dry_run=False,
        )
        assert full_rep.scanned == 12
        assert full_rep.inserted == 6
        assert full_rep.reset == 0
        assert full_rep.skipped == 6

        # Idempotent repeat run inserts/resets zero
        repeat_rep = enqueue_profile_backfill(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            dry_run=False,
        )
        assert repeat_rep.inserted == 0 and repeat_rep.reset == 0 and repeat_rep.skipped == 12
    finally:
        pub_release.set()
        t_pub.join(timeout=3.0)
    assert not pub_err

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2 = c.execute(
            "SELECT status, attempt_count, last_error, lease_token FROM analysis_jobs WHERE arxiv_id='2612.10002'"
        ).fetchone()
        assert (j2["status"], j2["attempt_count"], j2["last_error"], j2["lease_token"]) == ("PENDING", 0, None, 1)
    finally:
        c.close()

    with pytest.raises(BackfillError, match="from-date"):
        enqueue_profile_backfill(
            db_path=db_path,
            store_dir=store_dir,
            from_date="2026-12-05",
            to_date="2026-12-01",
        )

    # CLI subprocess check: valid dry-run exit 0 and mismatched ANALYSIS_PROFILE abort exit 2
    repo_root = Path(__file__).resolve().parent.parent
    env_cli = os.environ.copy()
    env_cli["ARXIV_STORE_DIR"] = str(store_dir)
    env_cli["RESEARCH_FOCUS_PATH"] = str(isolated_env["focus_file"])
    p_dry = subprocess.run(
        [
            sys.executable,
            "-m",
            "producer.enqueue_profile_backfill",
            "--current-profile",
            "--dry-run",
            "--db-path",
            str(db_path),
            "--store-dir",
            str(store_dir),
            "--focus-path",
            str(isolated_env["focus_file"]),
        ],
        cwd=str(repo_root),
        env=env_cli,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_dry.returncode == 0, p_dry.stderr
    assert json.loads(p_dry.stdout)["scanned"] == 12

    env_bad = dict(env_cli)
    env_bad["ANALYSIS_PROFILE"] = "wrong_profile_override"
    p_bad = subprocess.run(
        [
            sys.executable,
            "-m",
            "producer.enqueue_profile_backfill",
            "--current-profile",
            "--dry-run",
            "--db-path",
            str(db_path),
            "--store-dir",
            str(store_dir),
        ],
        cwd=str(repo_root),
        env=env_bad,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_bad.returncode == 2


def test_profile_backfill_targets_explicit_arxiv_ids(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for idx, aid in enumerate(("2612.20001", "2612.20002", "2612.20003")):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-10', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
                    (aid,),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, 'Title', 'Summary', '["A"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
                    (aid, f"hash_{idx}"),
                )
    finally:
        c.close()

    rep = enqueue_profile_backfill(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        arxiv_ids=["2612.20002", "2612.99999"],
        dry_run=False,
    )
    assert rep.scanned == 1
    assert rep.inserted == 1
    assert rep.skipped == 0

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        jobs = [
            (str(row["arxiv_id"]), str(row["status"]))
            for row in c.execute(
                "SELECT arxiv_id, status FROM analysis_jobs WHERE analysis_profile=? ORDER BY arxiv_id",
                (prof,),
            )
        ]
    finally:
        c.close()
    assert jobs == [("2612.20002", "PENDING")]


def test_observe_arxiv_ids_writes_sidecars_and_detects_category_gain(
    tmp_path: Path,
) -> None:
    from scripts.observe_arxiv_ids import observe_ids

    out_dir = tmp_path / "monitor"
    xml1 = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<feed xmlns="http://www.w3.org/2005/Atom" xmlns:arxiv="http://arxiv.org/schemas/atom">'
        b'<entry><id>http://arxiv.org/abs/2612.11430v1</id>'
        b'<published>2026-12-07T16:33:31Z</published>'
        b'<updated>2026-12-07T16:33:31Z</updated>'
        b'<arxiv:primary_category term="cs.NI"/>'
        b'<category term="cs.NI"/></entry></feed>'
    )
    xml2 = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<feed xmlns="http://www.w3.org/2005/Atom" xmlns:arxiv="http://arxiv.org/schemas/atom">'
        b'<entry><id>http://arxiv.org/abs/2612.11430v1</id>'
        b'<published>2026-12-07T16:33:31Z</published>'
        b'<updated>2026-12-08T01:05:00Z</updated>'
        b'<arxiv:primary_category term="cs.NI"/>'
        b'<category term="cs.NI"/><category term="cs.LG"/></entry></feed>'
    )
    r1 = observe_ids(["2612.11430v1"], out_dir=out_dir, fetch_fn=lambda _u: xml1)
    assert r1["category_diffs"] == []
    assert Path(r1["files"][0]["xml"]).is_file()
    assert Path(r1["files"][0]["json"]).is_file()
    time.sleep(1.05)  # distinct second timestamp for second sidecar filename
    r2 = observe_ids(["2612.11430"], out_dir=out_dir, fetch_fn=lambda _u: xml2)
    assert len(r2["category_diffs"]) == 1
    assert r2["category_diffs"][0]["gained_categories"] == ["cs.LG"]


def test_consumer_main_end_to_end_via_fake_codex_cli_and_error_guards(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    codex_home = _setup_codex_home(tmp_path / "codex_home")
    mode_file = tmp_path / "cli_mode.txt"
    mode_file.write_text("ok", encoding="utf-8")

    fake_cli = _write_fake_codex(
        tmp_path / "codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "ok":
    Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
elif mode == "auth":
    print(json.dumps({{"type": "error", "message": "unexpected status 401 Unauthorized: bad token"}}))
    sys.exit(1)
""",
    )

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2612.90001', '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json, content_hash,
                    content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2612.90001', 1, 'SQLite Title Only', 'SQLite Abstract Only', '["Bob"]', 'ch1', 'arxiv_api', 1000, 1000, 1000)"""
            )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.90001', 1, ?, 'PENDING', 1000)",
                (prof,),
            )
    finally:
        c.close()

    repo_root = Path(__file__).resolve().parent.parent
    env = os.environ.copy()
    env["ARXIV_STORE_DIR"] = str(store_dir)
    env["DATA_DIR"] = str(isolated_env["data_dir"])
    env["ASSETS_DIR"] = str(isolated_env["assets_dir"])
    env["RESEARCH_FOCUS_PATH"] = str(isolated_env["focus_file"])
    env["LLM_PROVIDER"] = "codex"
    env["CODEX_CLI_PATH"] = str(fake_cli)
    env["CODEX_HOME"] = str(codex_home)
    env["CODEX_MODEL"] = "gpt-6-luna"
    env["CODEX_REASONING_EFFORT"] = "max"

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "consumer.consumer",
            "--once",
            "--db-path",
            str(db_path),
            "--store-dir",
            str(store_dir),
            "--focus-path",
            str(isolated_env["focus_file"]),
        ],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    rep_json = json.loads(proc.stdout)
    assert rep_json["jobs_succeeded"] == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.90001'").fetchone()[0] == "SUCCEEDED"
        att_row = c.execute(
            "SELECT outcome, response_path FROM llm_attempts WHERE arxiv_id='2612.90001'"
        ).fetchone()
        assert att_row["outcome"] == "success"
        assert att_row["response_path"] and not Path(att_row["response_path"]).is_absolute()
        saved_resp = store_dir / "llm_responses" / att_row["response_path"]
        assert saved_resp.is_file() and "@@ITEM 0@@" in saved_resp.read_text(encoding="utf-8")
        res = c.execute("SELECT decision, relevance, payload_json FROM analysis_results WHERE arxiv_id='2612.90001'").fetchone()
        assert res["decision"] == "INCLUDE" and res["relevance"] == 8
        assert json.loads(res["payload_json"])["tldr"] == "Paper 0 improves checkpoint recovery."
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date='2026-12-08'").fetchone()[0] == 0
        published_file = isolated_env["data_dir"] / "2026-12-08_AI_enhanced_English.jsonl"
        assert published_file.is_file() and "2612.90001" in published_file.read_text(encoding="utf-8")
        assert (isolated_env["assets_dir"] / "file-list.txt").read_text(encoding="utf-8").splitlines() == [
            "2026-12-08_AI_enhanced_English.jsonl"
        ]

        # Test auth failure rolls back attempt_count & exits 3 cleanly without stranding PROCESSING
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2612.90002', '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json, content_hash,
                    content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2612.90002', 1, 'Auth Title', 'Auth Abs', '["Bob"]', 'ch2', 'arxiv_api', 1000, 1000, 1000)"""
            )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.90002', 1, ?, 'PENDING', 1000)",
                (prof,),
            )
    finally:
        c.close()

    mode_file.write_text("auth", encoding="utf-8")
    proc_auth = subprocess.run(
        [
            sys.executable,
            "-m",
            "consumer.consumer",
            "--once",
            "--db-path",
            str(db_path),
            "--store-dir",
            str(store_dir),
            "--focus-path",
            str(isolated_env["focus_file"]),
        ],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc_auth.returncode == 3, proc_auth.stderr
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j_auth = c.execute(
            "SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id='2612.90002'"
        ).fetchone()
        assert (j_auth["status"], j_auth["attempt_count"], j_auth["error_class"]) == ("PENDING", 0, "auth")
    finally:
        c.close()

    # Test omitted job from custom runner transitions to RETRY_WAIT instead of stranding in PROCESSING
    rep_omit = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        runner=lambda _jobs, _hb: [],
    )
    assert rep_omit.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.90002'").fetchone()[0] == "RETRY_WAIT"
    finally:
        c.close()


def test_real_codex_cli_loopback_zero_retries_and_missing_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B17: Verify real installed codex 0.174.0 issues <=1 POST on 503/429/broken-stream and 0 on missing creds."""
    real_codex = Path("/home/ubuntu/.bun/bin/codex")
    if not real_codex.is_file() or not os.access(real_codex, os.X_OK):
        pytest.skip("Real codex CLI not installed at /home/ubuntu/.bun/bin/codex")

    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(real_codex))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "30")

    for case, exp_posts, exp_cls, exp_acct, exp_presend in (
        ("503", 1, "service_unavailable", True, False),
        ("429", 1, "rate_limited", True, False),
        ("broken_stream", 1, "network_post_send", False, False),
        ("missing_env_cred", 0, "auth", True, True),
        ("missing_openai_auth", 0, "auth", True, True),
    ):
        posts = [0]

        class _LoopHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                posts[0] += 1
                if case == "broken_stream":
                    body = b'event: response.created\ndata: {"type":"response.created","response":{"id":"r1"}}\n\n'
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(body) + 500))
                    self.end_headers()
                    self.wfile.write(body)
                    self.wfile.flush()
                    return
                status = 503 if case == "503" else 429
                body = json.dumps({"error": {"message": f"fixture {case}", "code": f"code_{case}"}}).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: object) -> None:
                pass

        srv = HTTPServer(("127.0.0.1", 0), _LoopHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            home = _setup_codex_home(
                tmp_path / f"home_{case}",
                requires_openai_auth=(case == "missing_openai_auth"),
                env_key=(None if case == "missing_openai_auth" else "CODEX_FIXTURE_TOKEN"),
                base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                write_auth_json=False,
            )
            monkeypatch.setenv("CODEX_HOME", str(home))
            if case in ("missing_env_cred", "missing_openai_auth"):
                monkeypatch.delenv("CODEX_FIXTURE_TOKEN", raising=False)
                monkeypatch.delenv("OPENAI_API_KEY", raising=False)
            else:
                monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "fixture-dummy")

            with pytest.raises(CodexError) as exc_info:
                run_codex_exec("Reply OK")
            assert posts[0] == exp_posts, (
                f"case={case} expected {exp_posts} POSTs, got {posts[0]}: "
                f"{exc_info.value!r}"
            )
            assert exc_info.value.error_class == exp_cls
            assert exc_info.value.account_level is exp_acct
            assert exc_info.value.pre_send is exp_presend
        finally:
            srv.shutdown()
            srv.server_close()

    # Refused loopback port on pinned 0.174.0 times out with ambiguous transport (0 POSTs, timeout, pre_send=False)
    import socket

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    dead_port = sock.getsockname()[1]
    try:
        dead_home = _setup_codex_home(
            tmp_path / "home_dead_port",
            requires_openai_auth=False,
            env_key="CODEX_FIXTURE_TOKEN",
            base_url=f"http://127.0.0.1:{dead_port}/v1",
            write_auth_json=False,
        )
        monkeypatch.setenv("CODEX_HOME", str(dead_home))
        monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "fixture-dummy")
        with pytest.raises(CodexError) as exc_dead:
            run_codex_exec("Reply OK", timeout=2)
        assert exc_dead.value.error_class == "timeout"
        assert exc_dead.value.account_level is False
        assert exc_dead.value.pre_send is False
    finally:
        sock.close()


def test_backfill_cold_baseline_dry_run_partial_failure_and_1000_papers(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify cold/baseline dry-run creates zero files, partial batch failure reports committed counts, and 1000-paper gate."""
    from producer.enqueue_profile_backfill import BackfillPartialFailureError

    repo_root = Path(__file__).resolve().parent.parent

    # 1. Cold directory --dry-run creates ZERO files and exits 2
    cold_store = tmp_path / "cold_store"
    env_cold = os.environ.copy()
    env_cold["ARXIV_STORE_DIR"] = str(cold_store)
    env_cold["RESEARCH_FOCUS_PATH"] = str(isolated_env["focus_file"])
    p_cold = subprocess.run(
        [
            sys.executable,
            "-m",
            "producer.enqueue_profile_backfill",
            "--current-profile",
            "--dry-run",
            "--store-dir",
            str(cold_store),
        ],
        cwd=str(repo_root),
        env=env_cold,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_cold.returncode == 2
    assert not cold_store.exists()

    # 2. Unmigrated baseline DB --dry-run leaves bytes untouched, creates zero lock files, and exits 2
    base_store = tmp_path / "base_store"
    base_store.mkdir()
    base_db = base_store / "store.sqlite3"
    bc = sqlite3.connect(str(base_db))
    bc.execute("CREATE TABLE marks (user TEXT, id TEXT, marked_at INTEGER, PRIMARY KEY(user, id))")
    bc.commit()
    bc.close()
    raw_before = base_db.read_bytes()

    p_base = subprocess.run(
        [
            sys.executable,
            "-m",
            "producer.enqueue_profile_backfill",
            "--current-profile",
            "--dry-run",
            "--db-path",
            str(base_db),
            "--store-dir",
            str(base_store),
        ],
        cwd=str(repo_root),
        env=env_cold,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_base.returncode == 2
    assert base_db.read_bytes() == raw_before
    assert sorted(p.name for p in base_store.iterdir()) == ["store.sqlite3"]

    # 3. 1,000-paper retained acceptance + partial-failure recovery on initialized DB
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for i in range(1000):
                aid = f"2612.{20000 + i:05d}"
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
                    (aid,),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, 'T', 'S', '["A"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
                    (aid, f"h_{i}"),
                )
            # Trigger that fails when inserting the 3rd batch (after 400 inserts across batch_size=200)
            c.execute(
                """CREATE TRIGGER _fault_batch3 BEFORE INSERT ON analysis_jobs
                   WHEN NEW.arxiv_id = '2612.20400'
                   BEGIN
                       SELECT RAISE(ABORT, 'injected_batch3_fault');
                   END"""
            )
    finally:
        c.close()

    # Initialized --dry-run runs via read-only snapshot under producer.lock and leaves 0 jobs
    dry_1k = enqueue_profile_backfill(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        batch_size=200,
        dry_run=True,
    )
    assert dry_1k.scanned == 1000
    assert dry_1k.would_insert == 1000
    assert dry_1k.batches == 5

    # Partial failure on batch 3 reports committed 400 inserts across 2 batches and failed_batch=3
    with pytest.raises(BackfillPartialFailureError) as exc_part:
        enqueue_profile_backfill(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            batch_size=200,
            dry_run=False,
        )
    assert exc_part.value.batch_index == 3
    assert exc_part.value.report.inserted == 400
    assert exc_part.value.report.batches == 2
    assert exc_part.value.report.failed_batch == 3

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 400
        with write_tx(c):
            c.execute("DROP TRIGGER _fault_batch3")
    finally:
        c.close()

    # Retry finishes the remaining 600 cleanly; repeat run inserts/resets 0
    finish_rep = enqueue_profile_backfill(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        batch_size=200,
        dry_run=False,
    )
    assert finish_rep.scanned == 1000
    assert finish_rep.inserted == 600
    assert finish_rep.skipped == 400
    assert finish_rep.batches == 5

    repeat_rep = enqueue_profile_backfill(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        batch_size=200,
        dry_run=False,
    )
    assert repeat_rep.inserted == 0 and repeat_rep.reset == 0 and repeat_rep.skipped == 1000


def test_b18_durable_cooldowns_429_quota_and_second_trigger_zero_claims(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B18: 429 and quota set durable consumer_state cooldowns and block a second trigger from claiming/calling CLI."""
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    codex_home = _setup_codex_home(tmp_path / "codex_home")
    calls_log = tmp_path / "calls.txt"
    mode_file = tmp_path / "mode.txt"
    mode_file.write_text("429", encoding="utf-8")

    fake_cli = _write_fake_codex(
        tmp_path / "codex",
        f"""
import json, sys
from pathlib import Path
with open({str(calls_log)!r}, "a", encoding="utf-8") as f:
    f.write("call\\n")
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "429":
    print(json.dumps({{"type": "error", "message": "exceeded retry limit, last status: 429 Too Many Requests"}}))
    sys.exit(1)
elif mode == "quota":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "insufficient_quota", "status": 429, "message": "quota exhausted"}}}}))
    sys.exit(1)
""",
    )

    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for idx, aid in enumerate(("2612.91001", "2612.91002"), start=1):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
                    (aid,),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, 'T', 'S', '["A"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
                    (aid, f"ch_{idx}"),
                )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.91001', 1, ?, 'PENDING', 1000)",
                (prof,),
            )
    finally:
        c.close()

    # Trigger 1: 429 rolls back job to RETRY_WAIT (attempt_count=0) and sets >=900s rate_limit_until
    t_before = int(time.time() * 1000)
    rep1 = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep1.status == "account_error_rate_limited"
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j1 = c.execute(
            "SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.91001'"
        ).fetchone()
        assert j1["status"] == "RETRY_WAIT"
        assert j1["attempt_count"] == 0
        assert j1["next_retry_at"] >= t_before + 900_000
        st = c.execute("SELECT quota_resume_at, rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert st["quota_resume_at"] is None
        assert st["rate_limit_until"] == j1["next_retry_at"]
        assert st["next_run_at"] == st["rate_limit_until"]
        att = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE arxiv_id='2612.91001'").fetchone()
        assert att["outcome"] == "rate_limited" and att["consumed_at"] is not None

        # Add a fresh eligible PENDING job and run Trigger 2 during cooldown -> 0 claims, 0 CLI launches!
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.91002', 1, ?, 'PENDING', 1001)",
                (prof,),
            )
    finally:
        c.close()

    rep2 = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep2.status == "paused_rate_limit"
    assert rep2.claimed == 0
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 1

    # Clear rate_limit_until and test explicit quota -> DEFERRED_QUOTA + 5h10m quota_resume_at
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until = NULL, next_run_at = NULL WHERE id=1")
    finally:
        c.close()

    mode_file.write_text("quota", encoding="utf-8")
    t_q = int(time.time() * 1000)
    rep_q1 = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_q1.status == "account_error_quota_exhausted"
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 2

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2 = c.execute(
            "SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.91002'"
        ).fetchone()
        assert j2["status"] == "DEFERRED_QUOTA" and j2["attempt_count"] == 0
        st_q = c.execute("SELECT quota_resume_at FROM consumer_state WHERE id=1").fetchone()
        assert st_q["quota_resume_at"] >= t_q + 18_600_000 - 5_000
    finally:
        c.close()

    rep_q2 = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_q2.status == "paused_quota"
    assert rep_q2.claimed == 0
    assert len(calls_log.read_text(encoding="utf-8").splitlines()) == 2


def test_b19_focus_edit_during_startup_and_between_batches_uses_snapshot(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B19: Edits to research_focus.txt during startup or between batches never mix profiles/hashes in one trigger."""
    import consumer.consumer as cc

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    focus_file = isolated_env["focus_file"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    old_prof, old_focus_text, old_focus_hash = validate_startup_profile_and_focus(focus_file)
    codex_home = _setup_codex_home(tmp_path / "codex_home")
    prompts_seen: list[str] = []

    fake_cli = _write_fake_codex(
        tmp_path / "codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
prompt = sys.stdin.read()
with open({str(tmp_path / 'prompts.jsonl')!r}, "a", encoding="utf-8") as f:
    f.write(json.dumps(prompt) + "\\n")
# Edit focus BETWEEN Batch 1 and Batch 2!
Path({str(focus_file)!r}).write_text("EDITED FOCUS BETWEEN BATCHES\\n", encoding="utf-8")
Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )

    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_BATCH_SIZE", "1")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for idx, aid in enumerate(("2612.92001", "2612.92002"), start=1):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
                    (aid,),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, ?, ?, '["A"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
                    (aid, f"Title {idx}", f"Summary {idx}", f"ch_{idx}"),
                )
                c.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                    "VALUES (?, 1, ?, 'PENDING', ?)",
                    (aid, old_prof, 1000 + idx),
                )
    finally:
        c.close()

    # Also edit focus DURING startup recovery!
    real_startup = cc.prepare_consumer_startup

    def _startup_with_focus_edit(conn_arg, *, current_profile: str, now_ms: int, **kw):
        res = real_startup(conn_arg, current_profile=current_profile, now_ms=now_ms, **kw)
        focus_file.write_text("EDITED FOCUS DURING STARTUP\n", encoding="utf-8")
        return res

    monkeypatch.setattr(cc, "prepare_consumer_startup", _startup_with_focus_edit)
    rep = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=focus_file)
    assert rep.jobs_succeeded == 2

    prompts_seen = [
        json.loads(line)
        for line in (tmp_path / "prompts.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(prompts_seen) == 2
    for pr in prompts_seen:
        assert old_focus_text in pr
        assert "EDITED FOCUS" not in pr

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        rows = c.execute(
            "SELECT arxiv_id, analysis_profile, input_hash FROM analysis_results ORDER BY arxiv_id"
        ).fetchall()
        assert len(rows) == 2
        for idx, r in enumerate(rows, start=1):
            assert r["analysis_profile"] == old_prof
            expected_ih = compute_analysis_input_hash(
                title=f"Title {idx}",
                summary=f"Summary {idx}",
                research_focus_hash=old_focus_hash,
                prompt_version=DEFAULT_PROMPT_VERSION,
            )
            assert r["input_hash"] == expected_ih
    finally:
        c.close()

    # A NEW trigger picks up the edited focus & new profile
    new_prof, new_focus_text, new_focus_hash = validate_startup_profile_and_focus(focus_file)
    assert new_prof != old_prof
    assert "EDITED FOCUS BETWEEN BATCHES" in new_focus_text
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.92001', 1, ?, 'PENDING', 2000)",
                (new_prof,),
            )
    finally:
        c.close()
    monkeypatch.undo()
    monkeypatch.setenv("ARXIV_STORE_DIR", str(store_dir))
    monkeypatch.setenv("DATA_DIR", str(isolated_env["data_dir"]))
    monkeypatch.setenv("ASSETS_DIR", str(isolated_env["assets_dir"]))
    monkeypatch.setenv("RESEARCH_FOCUS_PATH", str(focus_file))
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    rep_new = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=focus_file)
    assert rep_new.jobs_succeeded == 1
    prompts_after = [
        json.loads(line)
        for line in (tmp_path / "prompts.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert "EDITED FOCUS BETWEEN BATCHES" in prompts_after[-1]


def test_b20_legacy_cron_scripts_and_api_review_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B20: Legacy cron scripts work without PYTHONPATH and baseline API Review adapter works via ai/llm_legacy.py."""
    repo_root = Path(__file__).resolve().parent.parent
    clean_env = os.environ.copy()
    clean_env.pop("PYTHONPATH", None)

    for script_rel in ("ai/local_enhance.py", "ai/trend_tagger.py"):
        p_help = subprocess.run(
            [sys.executable, script_rel, "--help"],
            cwd=str(repo_root),
            env=clean_env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert p_help.returncode == 0, f"{script_rel} --help failed: {p_help.stderr}"

    stub_claude = _write_fake_codex(
        tmp_path / "claude",
        """
import json, sys
print(json.dumps({"is_error": False, "result": "CLAUDE_LEGACY_OK", "total_cost_usd": 0.01}))
""",
    )
    stub_codex = _write_fake_codex(
        tmp_path / "codex",
        """
import sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("CODEX_LEGACY_OK", encoding="utf-8")
""",
    )

    from ai import llm_legacy
    from deploy.api import server as api_server

    assert not hasattr(api_server, "ask")  # cut over from legacy adapter to codex_session()

    monkeypatch.setenv("LLM_PROVIDER", "claude")
    monkeypatch.setenv("CLAUDE_BIN", str(stub_claude))
    monkeypatch.setenv("LLM_RETRIES", "1")
    assert llm_legacy.generate("prompt", tier="fast", timeout=30) == "CLAUDE_LEGACY_OK"
    assert llm_legacy.generate_or_none("prompt", tier="fast", timeout=30) == "CLAUDE_LEGACY_OK"

    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_BIN", str(stub_codex))
    assert llm_legacy.generate("prompt", tier="deep", timeout=30) == "CODEX_LEGACY_OK"


def _seed_paper_row(
    c: sqlite3.Connection,
    arxiv_id: str,
    *,
    title: str = "Valid Title",
    summary: str = "Valid Abstract",
    paper_date: str = "2026-12-08",
    profile: str,
    created_at: int = 1000,
) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                first_seen_at, latest_version_first_seen_at, latest_version,
                categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
            ) VALUES (?, ?, 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)""",
            (arxiv_id, paper_date),
        )
        c.execute(
            """INSERT INTO paper_versions (
                arxiv_id, version, title, summary, authors_json, content_hash,
                content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
            ) VALUES (?, 1, ?, ?, '["Author"]', ?, 'arxiv_api', 1000, 1000, 1000)""",
            (arxiv_id, title, summary, f"ch_{arxiv_id}"),
        )
        c.execute(
            "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
            "VALUES (?, 1, ?, 'PENDING', ?)",
            (arxiv_id, profile, created_at),
        )


def test_b22_transport_phase_and_exponential_retry_delays(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B22: Distinguish pre-send rollback vs post-send/timeout/json attempt charges with exponential delays."""
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    # 1. Real codex 0.174.0 broken SSE -> network_post_send, attempt_count=1, exponential >=60s retry delay
    real_codex = Path("/home/ubuntu/.bun/bin/codex")
    if real_codex.is_file() and os.access(real_codex, os.X_OK):
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
            monkeypatch.delenv(k, raising=False)
        monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")

        class _BrokenSSE(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = b'event: response.created\ndata: {"type":"response.created","response":{"id":"r1"}}\n\n'
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body) + 500))
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()

            def log_message(self, *args: object) -> None:
                pass

        srv = HTTPServer(("127.0.0.1", 0), _BrokenSSE)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            real_home = _setup_codex_home(
                tmp_path / "real_sse_home",
                requires_openai_auth=False,
                env_key="CODEX_FIXTURE_TOKEN",
                base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                write_auth_json=False,
            )
            monkeypatch.setenv("LLM_PROVIDER", "codex")
            monkeypatch.setenv("CODEX_CLI_PATH", str(real_codex))
            monkeypatch.setenv("CODEX_HOME", str(real_home))
            monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
            monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
            monkeypatch.setenv("LLM_CALL_TIMEOUT", "15")
            monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "dummy")

            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                _seed_paper_row(c, "2612.93001", profile=prof, created_at=100)
            finally:
                c.close()

            t0 = int(time.time() * 1000)
            rep_sse = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
            assert rep_sse.jobs_retried == 1
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                j = c.execute(
                    "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93001'"
                ).fetchone()
                assert (j["status"], j["attempt_count"], j["error_class"]) == ("RETRY_WAIT", 1, "network_post_send")
                assert j["next_retry_at"] >= t0 + 60_000 - 1_000
            finally:
                c.close()
        finally:
            srv.shutdown()
            srv.server_close()

    # Refused loopback port on pinned 0.174.0 times out with ambiguous transport (0 POSTs, timeout, pre_send=False)
    import socket

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    dead_port = sock.getsockname()[1]
    try:
        dead_home = _setup_codex_home(
            tmp_path / "home_dead_port",
            requires_openai_auth=False,
            env_key="CODEX_FIXTURE_TOKEN",
            base_url=f"http://127.0.0.1:{dead_port}/v1",
            write_auth_json=False,
        )
        monkeypatch.setenv("CODEX_HOME", str(dead_home))
        monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "fixture-dummy")
        with pytest.raises(CodexError) as exc_dead:
            run_codex_exec("Reply OK", timeout=2)
        assert exc_dead.value.error_class == "timeout"
        assert exc_dead.value.account_level is False
        assert exc_dead.value.pre_send is False
    finally:
        sock.close()

    # 2. Durable independent consecutive pre_send streak (60s -> 120s -> 240s -> 480s -> 900s default ceiling),
    #    idempotent SIGKILL recovery on journal retry_at, streak reset on connectivity call, plus timeout/json delays.
    codex_home = _setup_codex_home(tmp_path / "fake_b22_home")
    mode_file = tmp_path / "b22_mode.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "codex_b22",
        f"""
import json, sys, time
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "pre_send":
    print(json.dumps({{"type": "error", "message": "dns error: failed to lookup address before sending"}}))
    sys.exit(1)
elif mode == "timeout":
    time.sleep(10)
elif mode == "bad_json":
    Path(out_path).write_text("UNSTRUCTURED_BROKEN_OUTPUT", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
elif mode == "ok":
    Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1")

    cfg_default = load_consumer_config(focus_path=isolated_env["focus_file"])
    assert cfg_default.retry_max_seconds == 900

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper_row(c, "2612.93002", profile=prof, created_at=200)
        _seed_paper_row(c, "2612.93003", profile=prof, created_at=300)
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93001'",
                (10_000_000_000_000,),
            )
            c.execute(
                "UPDATE analysis_jobs SET status='DEFERRED_QUOTA', next_retry_at=? WHERE arxiv_id='2612.93003'",
                (10_000_000_000_000,),
            )
    finally:
        c.close()

    # Fresh job hits 5 consecutive pre_send failures: 60s -> 120s -> 240s -> 480s -> 900s (15-min ceiling), attempt_count stays 0!
    mode_file.write_text("pre_send", encoding="utf-8")
    clock_ms = int(time.time() * 1000)
    for expected_delay_s in (60, 120, 240, 480, 900):
        cur_now = clock_ms
        rep_pre = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            focus_path=isolated_env["focus_file"],
            now_ms_fn=lambda n=cur_now: n,
        )
        assert rep_pre.status == "account_error_network_pre_send"
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            j2 = c.execute(
                "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'"
            ).fetchone()
            assert (j2["status"], j2["attempt_count"], j2["error_class"]) == ("RETRY_WAIT", 0, "network_pre_send")
            assert j2["next_retry_at"] == cur_now + expected_delay_s * 1000
            st_row = c.execute("SELECT next_run_at FROM consumer_state WHERE id=1").fetchone()
            assert st_row["next_run_at"] <= cur_now + expected_delay_s * 1000
        finally:
            c.close()
        clock_ms = cur_now + expected_delay_s * 1000 + 1

    # Persisted pre_send retry_at survives SIGKILL before finalize_account_error and recovers idempotently at streak tier (900s)
    from consumer.queue import ClaimedJob, persist_attempt_outcome, record_consumer_attempts, recover_pending_account_outcomes
    from storage.locks import file_lock
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_row = c.execute("SELECT job_id, version, analysis_profile FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=1, worker_id='wk_s', lease_token=11, lease_until=? WHERE job_id=?",
                (clock_ms + 60_000, j2_row["job_id"]),
            )
        cj = ClaimedJob(
            job_id=j2_row["job_id"], arxiv_id="2612.93002", version=j2_row["version"],
            analysis_profile=j2_row["analysis_profile"], attempt_count=1, max_attempts=3,
            lease_token=11, lease_until=clock_ms + 60_000, worker_id="wk_s", run_id="rs", created_at=200,
        )
        amap = record_consumer_attempts(c, jobs=[cj], batch_id="b_presend_crash", now_ms=clock_ms)
        from consumer.queue import compute_account_error_retry_at
        expected_crash_retry = compute_account_error_retry_at(
            "network_pre_send", now_ms=clock_ms, conn=c, exclude_batch_id="b_presend_crash"
        )
        assert expected_crash_retry == clock_ms + 900_000
        persist_attempt_outcome(
            c, [amap[cj.job_id]], error_class="network_pre_send", retry_at=expected_crash_retry, now_ms=clock_ms
        )
        with file_lock("codex-account", store_dir=store_dir):
            assert recover_pending_account_outcomes(c, now_ms=clock_ms + 50, expired_only=False) == 1
            assert recover_pending_account_outcomes(c, now_ms=clock_ms + 60, expired_only=False) == 0  # idempotent!
        j2_rec = c.execute("SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE job_id=?", (cj.job_id,)).fetchone()
        assert (j2_rec["status"], j2_rec["attempt_count"], j2_rec["next_retry_at"]) == ("RETRY_WAIT", 0, expected_crash_retry)

        # Hold 2612.93002 and wake 2612.93003 for timeout -> bad_json -> ok connectivity reset -> 60s pre_send
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93002'", (10_000_000_000_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93003'")
    finally:
        c.close()

    # timeout consumes 1 attempt (60s), bad_json consumes 2nd attempt (120s)
    mode_file.write_text("timeout", encoding="utf-8")
    t_to = int(time.time() * 1000)
    rep_to = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_to.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j3 = c.execute(
            "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93003'"
        ).fetchone()
        assert (j3["status"], j3["attempt_count"], j3["error_class"]) == ("RETRY_WAIT", 1, "timeout")
        assert j3["next_retry_at"] >= t_to + 60_000 - 2_000
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93003'", (int(time.time() * 1000) - 10,))
    finally:
        c.close()

    mode_file.write_text("bad_json", encoding="utf-8")
    t_js = int(time.time() * 1000)
    rep_js = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_js.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j3b = c.execute(
            "SELECT status, attempt_count, error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93003'"
        ).fetchone()
        assert (j3b["status"], j3b["attempt_count"], j3b["error_class"]) == ("RETRY_WAIT", 2, "json")
        assert j3b["next_retry_at"] >= t_js + 120_000 - 1_000
        # Connectivity was proved by bad_json! Next pre_send on fresh 2612.93002 must reset to 60s!
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET next_retry_at=? WHERE arxiv_id='2612.93003'", (10_000_000_000_000,))
            c.execute("UPDATE analysis_jobs SET next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()

    mode_file.write_text("pre_send", encoding="utf-8")
    reset_now = int(time.time() * 1000)
    rep_reset = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: reset_now
    )
    assert rep_reset.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_res = c.execute(
            "SELECT attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'"
        ).fetchone()
        assert j2_res["attempt_count"] == 0
        assert j2_res["next_retry_at"] == reset_now + 60_000
    finally:
        c.close()

    # HTTP 503 proves server connectivity and resets the streak -> 60s -> 60s (503) -> 60s (next pre_send),
    # whereas local pre-spawn OSError (connectivity_proved=False) does NOT reset the streak (60s -> spawn_503 -> 120s)!
    t_503 = reset_now + 60_001
    rep_http503 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_503,
        runner=lambda _j, _hb: (_ for _ in ()).throw(
            CodexError("unexpected status 503 Service Unavailable", error_class="service_unavailable", account_level=True, status_code=503)
        ),
    )
    assert rep_http503.status == "account_error_service_unavailable"
    t_after503 = t_503 + 60_001
    rep_after503 = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_after503,
    )
    assert rep_after503.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_http = c.execute("SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        assert j2_http["next_retry_at"] == t_after503 + 60_000
    finally:
        c.close()

    # Now streak == 1; local pre_send spawn failure leaves streak at 1 -> next pre_send schedules 120s!
    t_spawn = t_after503 + 60_001
    rep_spawn = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_spawn,
        runner=lambda _j, _hb: (_ for _ in ()).throw(
            CodexError("Failed to spawn Codex CLI", error_class="service_unavailable", account_level=True, pre_send=True)
        ),
    )
    assert rep_spawn.status == "account_error_service_unavailable"
    t_after_spawn = t_spawn + 60_001
    rep_after_spawn = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_after_spawn,
    )
    assert rep_after_spawn.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_sp = c.execute("SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        assert j2_sp["next_retry_at"] == t_after_spawn + 120_000
    finally:
        c.close()

    # Ambiguous "limit reached" without explicit quota semantics enters suspected_quota (60s probe),
    # then explicit quota confirms 5h10m OR ordinary 429 falls back to 900s rate_limited!
    probe_cli = _write_fake_codex(
        tmp_path / "codex_probe",
        f"""
import json, sys
from pathlib import Path
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "suspected":
    print(json.dumps({{"type": "error", "message": "Temporary limit reached, please try again soon"}}))
    sys.exit(1)
elif mode == "confirm_quota":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "insufficient_quota", "status": 429, "message": "quota exhausted"}}}}))
    sys.exit(1)
elif mode == "fallback_429":
    print(json.dumps({{"type": "error", "message": "exceeded retry limit, last status: 429 Too Many Requests"}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("CODEX_CLI_PATH", str(probe_cli))
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=? WHERE id=1", (t_after_spawn + 10_000_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()

    mode_file.write_text("suspected", encoding="utf-8")
    t_sus = t_after_spawn + 200_000
    rep_sus = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_sus)
    assert rep_sus.status == "account_error_suspected_quota"
    assert rep_sus.cooldown_resume_at == t_sus + 60_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st_sus = c.execute("SELECT quota_resume_at, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert (st_sus["quota_resume_at"], st_sus["next_run_at"]) == (t_sus + 60_000, t_sus + 60_000)
        j_sus = c.execute("SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002'").fetchone()
        assert (j_sus["status"], j_sus["attempt_count"], j_sus["next_retry_at"]) == ("DEFERRED_QUOTA", 0, t_sus + 60_000)
    finally:
        c.close()

    # Probe 1: 61s later confirms ordinary 429 -> rate_limited (900s)
    mode_file.write_text("fallback_429", encoding="utf-8")
    t_p1 = t_sus + 61_000
    rep_fb = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_p1)
    assert rep_fb.status == "account_error_rate_limited"
    assert rep_fb.cooldown_resume_at == t_p1 + 900_000

    # Reset and Probe 2: suspected_quota -> 61s later confirms explicit quota_exhausted -> 5h10m
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=? WHERE id=1", (t_p1 + 10_000_000,))
            c.execute("UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()
    mode_file.write_text("suspected", encoding="utf-8")
    rep_sus2 = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_p1 + 1000)
    assert rep_sus2.status == "account_error_suspected_quota"
    mode_file.write_text("confirm_quota", encoding="utf-8")
    t_p2 = t_p1 + 62_000
    rep_q = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_p2)
    assert rep_q.status == "account_error_quota_exhausted"
    assert rep_q.cooldown_resume_at == t_p2 + 18_600_000

    # B22: 1) Superseded response (v1 -> v2 while v1 runner is active inside codex-account.lock) MUST STILL reset streak!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET quota_exhausted_at=NULL, quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=? WHERE id=1", (t_p2 + 10_000,))
            c.execute("INSERT INTO schema_meta (key, value) VALUES ('consumer_pre_send_streak', '1') ON CONFLICT (key) DO UPDATE SET value='1'")
            c.execute("UPDATE analysis_jobs SET status='PENDING', attempt_count=0, next_retry_at=NULL WHERE arxiv_id='2612.93002'")
    finally:
        c.close()

    def _runner_supersede_v1(jobs_in: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        c_sup = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c_sup):
                c_sup.execute("UPDATE papers SET latest_version=2 WHERE arxiv_id='2612.93002'")
                c_sup.execute(
                    """INSERT INTO paper_versions (
                           arxiv_id, version, title, summary, authors_json, content_hash,
                           content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                       ) VALUES ('2612.93002', 2, 'Title v2', 'Summary v2', '["Bob"]', 'ch_sup_v2', 'arxiv_api', ?, ?, ?)""",
                    (t_p2 + 20_000, t_p2 + 20_000, t_p2 + 20_000),
                )
                c_sup.execute(
                    "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) VALUES ('2612.93002', 2, ?, 'PENDING', ?)",
                    (jobs_in[0].analysis_profile, t_p2 + 20_000),
                )
        finally:
            c_sup.close()
        return [
            JobSuccessOutput(
                job_id=jobs_in[0].job_id,
                input_hash="ih_v1",
                prompt_version=load_consumer_config(focus_path=isolated_env["focus_file"]).prompt_version,
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"v1","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
        ]

    t_sup = t_p2 + 30_000
    rep_sup = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=1),
        runner=_runner_supersede_v1,
        now_ms_fn=lambda: t_sup,
    )
    assert rep_sup.jobs_superseded == 1 and rep_sup.jobs_succeeded == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "0"
    finally:
        c.close()

    # Next pre_send on v2 must calculate 60s (NOT 120s)!
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    mode_file.write_text("pre_send", encoding="utf-8")
    t_v2_pre = t_sup + 5000
    rep_v2_pre = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t_v2_pre
    )
    assert rep_v2_pre.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j_v2 = c.execute(
            "SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93002' AND version=2"
        ).fetchone()
        assert j_v2["next_retry_at"] == t_v2_pre + 60_000
    finally:
        c.close()

    # B22: 2) Older post-lock complete_job() MUST NOT overwrite a later codex-account.lock holder's pre_send failure!
    import consumer.consumer as cc_mod
    from ai.llm import codex_session
    from consumer.queue import finalize_account_error, persist_attempt_outcome

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL WHERE id=1")
            c.execute("UPDATE analysis_jobs SET status='PENDING', attempt_count=0, next_retry_at=NULL WHERE arxiv_id='2612.93002' AND version=2")
    finally:
        c.close()

    orig_fin_sub = cc_mod._finalize_subcall_outputs
    interleaved_once = {"done": False}
    t_inter = t_v2_pre + 100_000

    def _interleave_review_pre_send_before_complete(c_conn, **kwargs):
        if not interleaved_once["done"]:
            interleaved_once["done"] = True
            # Another caller acquires codex-account.lock AFTER batch 1 released it and hits network_pre_send!
            c_other = conn(db_path=db_path, store_dir=store_dir)
            try:
                with codex_session(c_other, store_dir=store_dir, now_ms_fn=lambda: t_inter + 500):
                    with write_tx(c_other):
                        cur_r = c_other.execute(
                            """INSERT INTO llm_attempts (
                                   batch_id, source, job_id, arxiv_id, version, analysis_profile,
                                   run_id, worker_id, lease_token, started_at
                               ) VALUES ('rev_inter', 'api_review', NULL, '2612.93002', 2, 'review', 'req_int', 'req_int', NULL, ?)
                               RETURNING attempt_id""",
                            (t_inter + 500,),
                        ).fetchone()
                        rev_aid = int(cur_r["attempt_id"])
                    persist_attempt_outcome(
                        c_other, [rev_aid], error_class="network_pre_send", retry_at=t_inter + 60_500, now_ms=t_inter + 500, connectivity_proved=False
                    )
                    finalize_account_error(
                        c_other, error_class="network_pre_send", last_error="pre_send", jobs=(), attempt_ids=[rev_aid], retry_at=t_inter + 60_500, now_ms=t_inter + 500, schedule_source="api_review", connectivity_proved=False
                    )
            finally:
                c_other.close()
        return orig_fin_sub(c_conn, **kwargs)

    monkeypatch.setattr(cc_mod, "_finalize_subcall_outputs", _interleave_review_pre_send_before_complete)
    rep_int = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        now_ms_fn=lambda: t_inter,
        runner=lambda js, _hb: [
            JobSuccessOutput(
                job_id=js[0].job_id,
                input_hash="ih_v2",
                prompt_version=load_consumer_config(focus_path=isolated_env["focus_file"]).prompt_version,
                decision="INCLUDE",
                relevance=9,
                payload_json='{"tldr":"v2","motivation":"m","method":"m","result":"r","conclusion":"c"}',
            )
        ],
    )
    monkeypatch.undo()
    assert rep_int.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Older Consumer's complete_job MUST NOT wipe Review's newer streak=1 back to 0!
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "1"
    finally:
        c.close()


def test_b23_mixed_legacy_import_empty_abstract_isolated_without_attempt(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B23: Legacy row lacking summary fails explicitly with 0 llm_attempts while valid neighbor completes."""
    from storage.legacy_import import import_legacy_jsonl

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    legacy_file = isolated_env["data_dir"] / "2026-12-07_AI_enhanced_English.jsonl"
    legacy_rows = [
        {
            "id": "2612.94001",
            "title": "Paper Missing Abstract",
            "summary": "",
            "authors": ["Alice"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "AI": {"tldr": "t", "motivation": "m", "method": "me", "result": "r", "conclusion": "c"},
            "relevance_score": 7,
        },
        {
            "id": "2612.94002",
            "title": "Paper With Abstract",
            "summary": "A concrete abstract with measured 2x speedup.",
            "authors": ["Bob"],
            "categories": ["cs.LG"],
            "primary_category": "cs.LG",
            "AI": {"tldr": "t", "motivation": "m", "method": "me", "result": "r", "conclusion": "c"},
            "relevance_score": 8,
        },
    ]
    legacy_file.write_text("\n".join(json.dumps(r) for r in legacy_rows) + "\n", encoding="utf-8")
    imp = import_legacy_jsonl(data_dir=isolated_env["data_dir"], db_path=db_path, store_dir=store_dir)
    assert imp.papers_inserted == 2

    # Switch focus -> backfill queues both under current profile
    isolated_env["focus_file"].write_text("Updated Focus For Backfill\n", encoding="utf-8")
    bf = enqueue_profile_backfill(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"]
    )
    assert bf.inserted == 2

    codex_home = _setup_codex_home(tmp_path / "codex_home")
    prompts_file = tmp_path / "b23_prompts.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "codex_b23",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
prompt = sys.stdin.read()
Path({str(prompts_file)!r}).write_text(prompt, encoding="utf-8")
assert "Paper Missing Abstract" not in prompt
assert "Paper With Abstract" in prompt
assert "ITEM 0" in prompt and "ITEM 1" not in prompt
Path(out_path).write_text({repr(_make_item_block(0))}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    rep = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep.status == "completed"
    assert rep.jobs_failed == 1
    assert rep.jobs_succeeded == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j_bad = c.execute(
            "SELECT status, error_class FROM analysis_jobs WHERE arxiv_id='2612.94001'"
        ).fetchone()
        assert (j_bad["status"], j_bad["error_class"]) == ("FAILED", "invalid_input")
        assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE arxiv_id='2612.94001'").fetchone()[0] == 0

        j_ok = c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.94002'").fetchone()
        assert j_ok["status"] == "SUCCEEDED"
        att_ok = c.execute("SELECT outcome, consumed_at FROM llm_attempts WHERE arxiv_id='2612.94002'").fetchone()
        assert att_ok["outcome"] == "success" and att_ok["consumed_at"] is not None
    finally:
        c.close()

    # All-invalid batch makes 0 CLI launches and leaves 0 llm_attempts
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        prof = get_analysis_profile(isolated_env["focus_file"])
        _seed_paper_row(c, "2612.94003", title="No Abs", summary="", profile=prof, created_at=2000)
    finally:
        c.close()
    prompts_file.unlink()
    rep_all_bad = run_consumer_once(db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"])
    assert rep_all_bad.jobs_failed == 1
    assert not prompts_file.exists()
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE arxiv_id='2612.94003'").fetchone()[0] == 0
    finally:
        c.close()


def test_task10_max_papers_batch_split_cooldown_and_crash_recovery(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """task10: MAX_PAPERS_PER_TRIGGER (7->5+2), 5->2+3 split to depth 3, inter-batch cooldown, and missing outcome IS NULL recovery."""
    from consumer.queue import ClaimedJob, recover_expired_leases

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    # 1. MAX_PAPERS_PER_TRIGGER=7 (5+2) + recursive split 5 -> 2+3 -> (2 succeeds, 3 splits 1+2)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(9):
            _seed_paper_row(c, f"2612.9500{i}", profile=prof, created_at=1000 + i)
    finally:
        c.close()

    call_batches: list[list[str]] = []

    def _split_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        aids = [j.arxiv_id for j in jobs]
        call_batches.append(aids)
        if len(jobs) == 5 and aids[0] == "2612.95000":
            raise CodexError("too many tokens", error_class="batch_context_limit", account_level=False)
        if len(jobs) == 3:
            raise CodexError("output limit", error_class="batch_output_limit", account_level=False)
        if len(jobs) == 1 and aids[0] == "2612.95002":
            raise CodexError("single item output limit", error_class="batch_output_limit", account_level=False)
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ]

    cfg_7 = load_consumer_config(
        focus_path=isolated_env["focus_file"],
        llm_batch_size=5,
        max_papers_per_trigger=7,
    )
    rep_7 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_7, runner=_split_runner)
    assert rep_7.claimed == 7
    assert rep_7.jobs_succeeded == 6
    assert rep_7.jobs_failed == 1  # 2612.95002 became paper_output_limit FAILED
    # Calls: 5 -> split (2, 3) -> 3 split (1, 2) -> next claim (2) = 7 unique papers!
    assert call_batches == [
        ["2612.95000", "2612.95001", "2612.95002", "2612.95003", "2612.95004"],
        ["2612.95000", "2612.95001"],
        ["2612.95002", "2612.95003", "2612.95004"],
        ["2612.95002"],
        ["2612.95003", "2612.95004"],
        ["2612.95005", "2612.95006"],
    ]

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # 2612.95002 failed with paper_output_limit; 95007 & 95008 remained PENDING due to cap=7
        assert c.execute("SELECT status, error_class FROM analysis_jobs WHERE arxiv_id='2612.95002'").fetchone()[:] == ("FAILED", "paper_output_limit")
        assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id='2612.95007'").fetchone()[0] == "PENDING"
        # B0 split attempts closed as terminal batch_context_limit; winning B1 attempt closed as success
        outcomes_0 = [
            r[0] for r in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id='2612.95000' ORDER BY attempt_id").fetchall()
        ]
        assert outcomes_0 == ["batch_context_limit", "success"]
        # Unique batch_ids per actual call
        batch_ids_2 = [
            r[0] for r in c.execute("SELECT batch_id FROM llm_attempts WHERE arxiv_id='2612.95003' ORDER BY attempt_id").fetchall()
        ]
        assert len(batch_ids_2) == 3 and len(set(batch_ids_2)) == 3
    finally:
        c.close()

    # 2. Depth-3 cap conversion (8 -> 4 -> 2 -> 1 at depth 3 -> paper_context_limit FAILED)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(8):
            _seed_paper_row(c, f"2612.9600{i}", profile=prof, created_at=2000 + i)
    finally:
        c.close()

    cfg_10 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=8, max_papers_per_trigger=10)
    rep_depth = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_10,
        runner=lambda _j, _hb: (_ for _ in ()).throw(
            CodexError("still too big", error_class="batch_context_limit", account_level=False)
        ),
    )
    assert rep_depth.jobs_failed == 8

    # 3. B1 succeeds, interleaved API writes rate_limit_until before B2 enters ConsumerAccountSession -> B1 SUCCEEDED, B2 released with 0 attempts!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.9700{i}", profile=prof, created_at=3000 + i)
    finally:
        c.close()

    interleave_calls: list[list[str]] = []

    def _b1_ok_then_api_cooldown(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        aids = [j.arxiv_id for j in jobs]
        interleave_calls.append(aids)
        if len(jobs) == 5:
            raise CodexError("split me", error_class="batch_context_limit", account_level=False)
        assert len(jobs) == 2
        # Simulate API Review acquiring codex-account.lock after B1 finishes and writing rate_limit_until
        c_api = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c_api):
                c_api.execute("INSERT OR IGNORE INTO consumer_state (id) VALUES (1)")
                c_api.execute(
                    "UPDATE consumer_state SET rate_limit_until=?, next_run_at=? WHERE id=1",
                    (int(time.time() * 1000) + 600_000, int(time.time() * 1000) + 600_000),
                )
        finally:
            c_api.close()
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=9,
                payload_json='{"tldr":"b1_ok"}',
            )
            for j in jobs
        ]

    cfg_5 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5, max_papers_per_trigger=30)
    rep_inter = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_b1_ok_then_api_cooldown)
    assert rep_inter.status == "paused_rate_limit"
    assert rep_inter.jobs_succeeded == 2
    assert interleave_calls == [
        ["2612.97000", "2612.97001", "2612.97002", "2612.97003", "2612.97004"],
        ["2612.97000", "2612.97001"],
    ]  # B2 NEVER entered runner!

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9700{i}",)).fetchone()[0] == "SUCCEEDED"
        for i in (2, 3, 4):
            r = c.execute(
                "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9700{i}",)
            ).fetchone()
            assert (r["status"], r["attempt_count"]) == ("RETRY_WAIT", 0)
    finally:
        c.close()

    # 4. B1 succeeds, B2 hits quota -> B1 stays SUCCEEDED, B2 rolls back without consuming attempt;
    #    plus missing outcome IS NULL recovery releases unstarted siblings with 0 attempts consumed!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        now_ms = int(time.time() * 1000)
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=?, quota_resume_at=NULL WHERE id=1", (now_ms + 600_000,))
            # Unstarted sibling 2612.97002 (at attempt_count=3, max_attempts=3, NO outcome IS NULL row!)
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3, worker_id='w_sigkill', lease_token=7, lease_until=? "
                "WHERE arxiv_id='2612.97002'",
                (now_ms - 10,),
            )
            # Active crashed job 2612.97003 (at attempt_count=3, max_attempts=3, WITH outcome IS NULL row!)
            c.execute(
                "UPDATE analysis_jobs SET status='PROCESSING', attempt_count=3, max_attempts=3, worker_id='w_sigkill', lease_token=8, lease_until=? "
                "WHERE arxiv_id='2612.97003'",
                (now_ms - 10,),
            )
            j3_id = c.execute("SELECT job_id FROM analysis_jobs WHERE arxiv_id='2612.97003'").fetchone()[0]
            c.execute(
                """INSERT INTO llm_attempts (
                    batch_id, source, job_id, arxiv_id, version, analysis_profile,
                    run_id, worker_id, lease_token, started_at
                ) VALUES ('b_crash', 'consumer', ?, '2612.97003', 1, ?, 'r_sig', 'w_sigkill', 8, 900)""",
                (j3_id, prof),
            )
        recover_expired_leases(c, current_profile=prof, now_ms=now_ms)
        r_unstarted = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.97002'").fetchone()
        assert (r_unstarted["status"], r_unstarted["attempt_count"]) == ("RETRY_WAIT", 2)  # NOT FAILED!
        r_crashed = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id='2612.97003'").fetchone()
        assert (r_crashed["status"], r_crashed["attempt_count"]) == ("FAILED", 3)

        # 5. B1 succeeds and B2 hits quota_exhausted -> B1 stays SUCCEEDED with B1 attempt_id, B2 rolls back DEFERRED_QUOTA (0 attempts)
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL, next_run_at=NULL WHERE id=1")
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.9800{i}", profile=prof, created_at=4000 + i)
    finally:
        c.close()

    def _b1_ok_b2_quota(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        if len(jobs) == 5:
            raise CodexError("split 5->2+3", error_class="batch_context_limit", account_level=False)
        if len(jobs) == 2:
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash=f"ih_{j.arxiv_id}",
                    prompt_version="structured-en-v2",
                    decision="INCLUDE",
                    relevance=9,
                    payload_json='{"tldr":"b1_ok"}',
                )
                for j in jobs
            ]
        raise CodexError("quota exhausted", error_class="quota_exhausted", account_level=True)

    rep_qsplit = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_b1_ok_b2_quota)
    assert rep_qsplit.status == "account_error_quota_exhausted"
    assert rep_qsplit.jobs_succeeded == 2
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9800{i}",)).fetchone()[0] == "SUCCEEDED"
        for i in (2, 3, 4):
            r = c.execute(
                "SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9800{i}",)
            ).fetchone()
            assert (r["status"], r["attempt_count"]) == ("DEFERRED_QUOTA", 0)

        # 6. MAX_PAPERS_PER_TRIGGER=10 and 30 caps
        with write_tx(c):
            c.execute("UPDATE consumer_state SET rate_limit_until=NULL, quota_resume_at=NULL, next_run_at=NULL WHERE id=1")
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(35):
            _seed_paper_row(c, f"2612.{99000 + i:05d}", profile=prof, created_at=5000 + i)
    finally:
        c.close()

    def _ok_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ]

    cfg_cap10 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5, max_papers_per_trigger=10)
    assert run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_cap10, runner=_ok_runner).claimed == 10
    # Remaining 25 < 30, so cap 30 claims all 25; test explicit 30 on 32 papers
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(32):
            _seed_paper_row(c, f"2612.{99100 + i:05d}", profile=prof, created_at=6000 + i)
    finally:
        c.close()
    cfg_cap30 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5, max_papers_per_trigger=30)
    assert run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_cap30, runner=_ok_runner).claimed == 30

    # 7. Real SIGKILL before B2's inter-batch cooldown release commits -> next startup recovers B2 with 0 attempts consumed!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.9950{i}", profile=prof, created_at=7000 + i)
    finally:
        c.close()

    repo_root = Path(__file__).resolve().parent.parent
    sigkill_script = tmp_path / "b2_sigkill_probe.py"
    sigkill_script.write_text(
        (
            "import os, signal, sys, time\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "import consumer.queue as cq\n"
            "import consumer.consumer as cc\n"
            "from ai.llm import CodexError\n"
            "from consumer.config import load_consumer_config\n"
            "from consumer.consumer import JobSuccessOutput, run_consumer_once\n"
            "from storage.db import conn, write_tx\n"
            "def _kill_on_release(*a, **kw):\n"
            "    os.kill(os.getpid(), signal.SIGKILL)\n"
            "cc.release_unstarted_sibling_jobs = _kill_on_release\n"
            "cq.release_unstarted_sibling_jobs = _kill_on_release\n"
            "def _runner(jobs, _hb):\n"
            "    if len(jobs) == 5:\n"
            "        raise CodexError('split', error_class='batch_context_limit', account_level=False)\n"
            "    c_api = conn(db_path=sys.argv[1], store_dir=sys.argv[2])\n"
            "    with write_tx(c_api):\n"
            "        c_api.execute('INSERT OR IGNORE INTO consumer_state (id) VALUES (1)')\n"
            "        c_api.execute('UPDATE consumer_state SET rate_limit_until=? WHERE id=1', (int(time.time()*1000) + 600_000,))\n"
            "    c_api.close()\n"
            "    return [JobSuccessOutput(job_id=j.job_id, input_hash=f'ih_{j.arxiv_id}', prompt_version='structured-en-v2', decision='INCLUDE', relevance=8, payload_json='{\"tldr\":\"ok\"}') for j in jobs]\n"
            "cfg = load_consumer_config(focus_path=sys.argv[3], llm_batch_size=5, job_lease_seconds=4, lease_heartbeat_seconds=1, heartbeat_safety_margin_seconds=2)\n"
            "run_consumer_once(db_path=sys.argv[1], store_dir=sys.argv[2], config=cfg, runner=_runner)\n"
        ),
        encoding="utf-8",
    )
    p_kill = subprocess.run(
        [sys.executable, str(sigkill_script), str(db_path), str(store_dir), str(isolated_env["focus_file"])],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_kill.returncode == -9  # SIGKILLed right before release commit!

    # Wait briefly past the 4s lease, then run next Consumer startup recovery
    time.sleep(4.2)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # B1 already committed SUCCEEDED; B2 stayed PROCESSING with 0 open outcome IS NULL rows
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='SUCCEEDED'").fetchone()[0] == 2
        assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='PROCESSING'").fetchone()[0] == 3
    finally:
        c.close()

    rep_rec = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_ok_runner)
    assert rep_rec.status == "paused_rate_limit"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (2, 3, 4):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.9950{i}",)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("RETRY_WAIT", 0)
    finally:
        c.close()


def test_b24_real_codex_limit_split_5_to_2_3_and_singleton(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B24: Real codex 0.174.0 HTTP 400 context/max_tokens triggers 5->2+3 splitting, singleton FAILED audit, and unrelated 400 unknown."""
    real_codex = Path("/home/ubuntu/.bun/bin/codex")
    if not real_codex.is_file() or not os.access(real_codex, os.X_OK):
        pytest.skip("Real codex CLI not installed at /home/ubuntu/.bun/bin/codex")

    import re
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")

    state: dict[str, Any] = {"mode": "context_length_exceeded", "post_sizes": []}

    def _extract_prompt_item_indices(raw_body: bytes) -> list[int]:
        payload = json.loads(raw_body.decode("utf-8"))
        texts: list[str] = []
        for entry in payload.get("input", []):
            if isinstance(entry, dict) and entry.get("role") == "user":
                for part in entry.get("content", []):
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        texts.append(part["text"])
        joined = "\n".join(texts)
        found = [int(m) for m in re.findall(r"(?m)^ITEM (\d+)\nTitle:", joined)]
        return found

    def _send_sse_markers(handler: BaseHTTPRequestHandler, count: int) -> None:
        text = "\n\n".join(_make_item_block(i) for i in range(count))
        item_obj = {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        }
        events = [
            ("response.created", {"type": "response.created", "response": {"id": "resp_1", "status": "in_progress"}}),
            ("response.output_item.added", {"type": "response.output_item.added", "output_index": 0, "item": item_obj}),
            ("response.output_text.delta", {"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": text}),
            ("response.output_item.done", {"type": "response.output_item.done", "output_index": 0, "item": item_obj}),
            (
                "response.completed",
                {
                    "type": "response.completed",
                    "response": {
                        "id": "resp_1",
                        "status": "completed",
                        "output": [item_obj],
                        "usage": {"input_tokens": 10, "output_tokens": 20, "total_tokens": 30},
                    },
                },
            ),
        ]
        sse_bytes = "".join(
            f"event: {ev_name}\ndata: {json.dumps(ev_payload)}\n\n" for ev_name, ev_payload in events
        ).encode("utf-8")
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Content-Length", str(len(sse_bytes)))
        handler.end_headers()
        handler.wfile.write(sse_bytes)
        handler.wfile.flush()

    def _send_sse_incomplete_max_output_tokens(handler: BaseHTTPRequestHandler) -> None:
        item_obj = {
            "id": "msg_inc",
            "type": "message",
            "role": "assistant",
            "status": "incomplete",
            "content": [{"type": "output_text", "text": "@@ITEM 0@@\n", "annotations": []}],
        }
        events = [
            ("response.created", {"type": "response.created", "response": {"id": "resp_inc", "status": "in_progress"}}),
            ("response.output_item.added", {"type": "response.output_item.added", "output_index": 0, "item": item_obj}),
            (
                "response.incomplete",
                {
                    "type": "response.incomplete",
                    "response": {
                        "id": "resp_inc",
                        "status": "incomplete",
                        "incomplete_details": {"reason": "max_output_tokens"},
                        "output": [item_obj],
                    },
                },
            ),
        ]
        sse_bytes = "".join(
            f"event: {ev_name}\ndata: {json.dumps(ev_payload)}\n\n" for ev_name, ev_payload in events
        ).encode("utf-8")
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Content-Length", str(len(sse_bytes)))
        handler.end_headers()
        handler.wfile.write(sse_bytes)
        handler.wfile.flush()

    class _LimitHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            raw_len = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(raw_len)
            indices = _extract_prompt_item_indices(raw_body)
            n = len(indices)
            state["post_sizes"].append(n)
            m = state["mode"]
            fail_singleton = bool(state.get("fail_singleton", False))
            if n >= 5 or fail_singleton:
                if m == "sse_max_output_tokens":
                    _send_sse_incomplete_max_output_tokens(self)
                    return
                if m == "context_length_exceeded":
                    body = json.dumps(
                        {"error": {"message": "context limit exceeded", "type": "invalid_request_error", "code": "context_length_exceeded"}}
                    ).encode()
                elif m == "max_tokens_exceeded":
                    body = json.dumps(
                        {"error": {"message": "max tokens exceeded", "type": "invalid_request_error", "code": "max_tokens_exceeded"}}
                    ).encode()
                else:
                    body = json.dumps(
                        {"error": {"message": "bad request", "type": "invalid_request_error", "code": "invalid_request_error"}}
                    ).encode()
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            _send_sse_markers(self, n)

        def log_message(self, *args: object) -> None:
            pass

    srv = HTTPServer(("127.0.0.1", 0), _LimitHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        real_home = _setup_codex_home(
            tmp_path / "b24_real_home",
            requires_openai_auth=False,
            env_key="CODEX_FIXTURE_TOKEN",
            base_url=f"http://127.0.0.1:{srv.server_port}/v1",
            write_auth_json=False,
        )
        monkeypatch.setenv("LLM_PROVIDER", "codex")
        monkeypatch.setenv("CODEX_CLI_PATH", str(real_codex))
        monkeypatch.setenv("CODEX_HOME", str(real_home))
        monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
        monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
        monkeypatch.setenv("LLM_CALL_TIMEOUT", "30")
        monkeypatch.setenv("CODEX_FIXTURE_TOKEN", "dummy")

        db_path = isolated_env["db_path"]
        store_dir = isolated_env["store_dir"]
        initialize_database(db_path=db_path, store_dir=store_dir)
        prof = get_analysis_profile(isolated_env["focus_file"])
        cfg = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5)

        for idx, (limit_mode, exp_parent_cls) in enumerate(
            (
                ("context_length_exceeded", "batch_context_limit"),
                ("max_tokens_exceeded", "batch_output_limit"),
                ("sse_max_output_tokens", "batch_output_limit"),
            )
        ):
            state["mode"] = limit_mode
            state["fail_singleton"] = False
            state["post_sizes"] = []

            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                with write_tx(c):
                    c.execute("DELETE FROM publisher_dirty_dates")
                    c.execute("DELETE FROM llm_attempts")
                    c.execute("DELETE FROM analysis_results")
                    c.execute("DELETE FROM analysis_jobs")
                    c.execute("DELETE FROM paper_versions")
                    c.execute("DELETE FROM papers")
                for i in range(5):
                    _seed_paper_row(c, f"2612.{81000 + idx * 10 + i:05d}", profile=prof, created_at=100 + i)
            finally:
                c.close()

            rep = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)
            assert rep.status == "completed"
            assert rep.jobs_succeeded == 5
            assert state["post_sizes"] == [5, 2, 3]

            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                assert c.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status='SUCCEEDED'").fetchone()[0] == 5
                assert c.execute("SELECT COUNT(*) FROM analysis_results").fetchone()[0] == 5
                bids = [r[0] for r in c.execute("SELECT DISTINCT batch_id FROM llm_attempts ORDER BY batch_id").fetchall()]
                assert len(bids) == 3
                parent_rows = c.execute(
                    "SELECT outcome, consumed_at FROM llm_attempts WHERE error_class = ?",
                    (exp_parent_cls,),
                ).fetchall()
                assert len(parent_rows) == 5 and all(r["outcome"] == exp_parent_cls and r["consumed_at"] is not None for r in parent_rows)
                child_rows = c.execute(
                    "SELECT outcome, consumed_at FROM llm_attempts WHERE outcome = 'success'"
                ).fetchall()
                assert len(child_rows) == 5 and all(r["consumed_at"] is not None for r in child_rows)
            finally:
                c.close()

        # Singleton limits (context + output) vs unrelated 400 invalid_request_error -> unknown RETRY_WAIT
        state["fail_singleton"] = True
        for sing_mode, exp_status, exp_cls, aid in (
            ("context_length_exceeded", "FAILED", "paper_context_limit", "2612.81101"),
            ("max_tokens_exceeded", "FAILED", "paper_output_limit", "2612.81102"),
            ("sse_max_output_tokens", "FAILED", "paper_output_limit", "2612.81104"),
            ("invalid_request_error", "RETRY_WAIT", "unknown", "2612.81103"),
        ):
            state["mode"] = sing_mode
            state["post_sizes"] = []
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                with write_tx(c):
                    c.execute("DELETE FROM llm_attempts")
                    c.execute("DELETE FROM analysis_jobs")
                    c.execute("DELETE FROM paper_versions")
                    c.execute("DELETE FROM papers")
                _seed_paper_row(c, aid, profile=prof, created_at=900)
            finally:
                c.close()

            rep_s = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg)
            assert state["post_sizes"] == [1]
            c = conn(db_path=db_path, store_dir=store_dir)
            try:
                j = c.execute(
                    "SELECT status, error_class, attempt_count FROM analysis_jobs WHERE arxiv_id=?",
                    (aid,),
                ).fetchone()
                assert (j["status"], j["error_class"], j["attempt_count"]) == (exp_status, exp_cls, 1)
                att = c.execute(
                    "SELECT outcome, error_class, finished_at, outcome_at, consumed_at FROM llm_attempts WHERE arxiv_id=?",
                    (aid,),
                ).fetchone()
                assert att["outcome"] == exp_cls and att["error_class"] == exp_cls
                assert att["finished_at"] is not None and att["outcome_at"] is not None and att["consumed_at"] is not None
            finally:
                c.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_b25_child_runner_exception_depth_ceiling_and_cap_validation(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B25 & Mainline Gap #1: Child runner exception leaves siblings uncharged; multi-paper depth leaf releases without FAILED; cap validation."""
    from consumer.config import ConsumerConfigError
    from consumer.consumer import ConsumerRuntimeError
    from consumer.queue import ClaimedJob

    # 1. MAX_PAPERS_PER_TRIGGER unset/empty = unlimited; 0/neg/nonint fail startup
    for unset_val in (None, ""):
        if unset_val is None:
            monkeypatch.delenv("MAX_PAPERS_PER_TRIGGER", raising=False)
        else:
            monkeypatch.setenv("MAX_PAPERS_PER_TRIGGER", unset_val)
        assert load_consumer_config(focus_path=isolated_env["focus_file"]).max_papers_per_trigger is None
    for bad_val in ("0", "-1", "-5", "abc", "1.5"):
        monkeypatch.setenv("MAX_PAPERS_PER_TRIGGER", bad_val)
        with pytest.raises(ConsumerConfigError):
            load_consumer_config(focus_path=isolated_env["focus_file"])
    monkeypatch.delenv("MAX_PAPERS_PER_TRIGGER", raising=False)

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])

    # 2. B25: 5 -> 2+3 where 2-paper child raises RuntimeError at MAX_JOB_ATTEMPTS=3 (pre-loaded attempt_count=2)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(5):
            _seed_paper_row(c, f"2612.8200{i}", profile=prof, created_at=100 + i)
        with write_tx(c):
            c.execute("UPDATE analysis_jobs SET attempt_count=2, max_attempts=3")
    finally:
        c.close()

    calls: list[list[str]] = []

    def _child_raises(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        calls.append([j.arxiv_id for j in jobs])
        if len(jobs) == 5:
            raise CodexError("split 5", error_class="batch_context_limit", account_level=False)
        if len(jobs) == 2:
            raise RuntimeError("unexpected boom in 2-paper child")
        raise AssertionError("Uncalled 3-paper sibling MUST NOT run")

    cfg_5 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5)
    with pytest.raises(ConsumerRuntimeError, match="unexpected boom"):
        run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_5, runner=_child_raises)
    assert [len(b) for b in calls] == [5, 2]

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            r = c.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8200{i}",)).fetchone()
            assert (r["status"], r["attempt_count"], r["error_class"]) == ("FAILED", 3, "unknown")
            atts = [x[0] for x in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id=? ORDER BY attempt_id", (f"2612.8200{i}",)).fetchall()]
            assert atts == ["batch_context_limit", "unknown"]
        for i in (2, 3, 4):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8200{i}",)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("PENDING", 2)
            atts = [x[0] for x in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id=? ORDER BY attempt_id", (f"2612.8200{i}",)).fetchall()]
            assert atts == ["batch_context_limit"]  # 0 new attempt rows!
    finally:
        c.close()

    # Siblings remain eligible on next trigger and succeed cleanly!
    rep_sib = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=cfg_5,
        runner=lambda jobs, _hb: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ],
    )
    assert rep_sib.claimed == 3 and rep_sib.jobs_succeeded == 3

    # 3. Depth-3 multi-paper leaf (LLM_BATCH_SIZE=16: 16 -> 8+8 -> 4+4 -> 2+2 leaves) + mixed nested outcomes
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(16):
            _seed_paper_row(c, f"2612.{83000 + i:05d}", profile=prof, created_at=200 + i)
    finally:
        c.close()

    cfg_16 = load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=16)
    leaf_sizes: list[int] = []

    def _depth_leaf_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        leaf_sizes.append(len(jobs))
        aids = [j.arxiv_id for j in jobs]
        if len(jobs) == 2 and aids == ["2612.83000", "2612.83001"]:
            # First 2-paper depth-3 leaf succeeds cleanly while remaining 2-paper leaves stay blocked
            return [
                JobSuccessOutput(
                    job_id=j.job_id,
                    input_hash=f"ih_{j.arxiv_id}",
                    prompt_version="structured-en-v2",
                    decision="INCLUDE",
                    relevance=8,
                    payload_json='{"tldr":"ok"}',
                )
                for j in jobs
            ]
        raise CodexError("too large at depth", error_class="batch_context_limit", account_level=False)

    rep_16 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_16, runner=_depth_leaf_runner)
    assert rep_16.status == "completed"
    assert rep_16.jobs_succeeded == 2
    assert rep_16.jobs_failed == 0
    assert leaf_sizes.count(2) == 8

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in range(2, 16):
            r = c.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id=?", (f"2612.{83000 + i:05d}",)).fetchone()
            assert (r["status"], r["attempt_count"], r["error_class"]) == ("PENDING", 0, "split_depth_limit")
            atts = [x[0] for x in c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id=?", (f"2612.{83000 + i:05d}",)).fetchall()]
            assert len(atts) == 4 and all(x == "batch_context_limit" for x in atts)
    finally:
        c.close()

    # 4. Unlimited MAX_PAPERS_PER_TRIGGER processes >30 papers in a single trigger
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(34):
            _seed_paper_row(c, f"2612.{84000 + i:05d}", profile=prof, created_at=300 + i)
    finally:
        c.close()

    rep_unlim = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=10),
        runner=lambda jobs, _hb: [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ],
    )
    assert rep_unlim.claimed == 34 and rep_unlim.jobs_succeeded == 34


def test_task10_split_sibling_sigkill_before_and_after_expiry_with_lock_contention(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    """Gap #2: Durable fenced sibling release on SIGKILL after child-1 503/quota recovers before AND after expiry, plus release-tx fault & account lock."""
    from consumer.queue import ClaimedJob

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])
    repo_root = Path(__file__).resolve().parent.parent

    def _ok_runner(jobs: Sequence[ClaimedJob], _hb) -> list[JobSuccessOutput]:
        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=f"ih_{j.arxiv_id}",
                prompt_version="structured-en-v2",
                decision="INCLUDE",
                relevance=8,
                payload_json='{"tldr":"ok"}',
            )
            for j in jobs
        ]

    # Part A & B: 5 -> 2+3, child 1 hits 503 (immediate recovery BEFORE lease expiry) and quota_exhausted (recovery AFTER expiry)
    for err_cls, exp_status, wait_expiry in (
        ("service_unavailable", "RETRY_WAIT", False),
        ("quota_exhausted", "DEFERRED_QUOTA", True),
    ):
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            with write_tx(c):
                c.execute("DELETE FROM consumer_state")
                c.execute("DELETE FROM llm_attempts")
                c.execute("DELETE FROM analysis_results")
                c.execute("DELETE FROM analysis_jobs")
                c.execute("DELETE FROM paper_versions")
                c.execute("DELETE FROM papers")
            for i in range(5):
                _seed_paper_row(c, f"2612.{85000 + i:05d}", profile=prof, created_at=100 + i)
        finally:
            c.close()

        kill_script = tmp_path / f"kill_{err_cls}.py"
        kill_script.write_text(
            (
                "import os, signal, sys\n"
                f"sys.path.insert(0, {str(repo_root)!r})\n"
                "import consumer.queue as cq\n"
                "from ai.llm import CodexError\n"
                "from consumer.config import load_consumer_config\n"
                "from consumer.consumer import run_consumer_once\n"
                "def _kill_finalize(*a, **kw):\n"
                "    os.kill(os.getpid(), signal.SIGKILL)\n"
                "cq.finalize_account_error = _kill_finalize\n"
                "def _runner(jobs, _hb):\n"
                "    if len(jobs) == 5:\n"
                "        raise CodexError('split 5', error_class='batch_context_limit', account_level=False)\n"
                f"    raise CodexError('acct {err_cls}', error_class={err_cls!r}, account_level=True)\n"
                "cfg = load_consumer_config(focus_path=sys.argv[3], llm_batch_size=5, job_lease_seconds=4, lease_heartbeat_seconds=1, heartbeat_safety_margin_seconds=2)\n"
                "run_consumer_once(db_path=sys.argv[1], store_dir=sys.argv[2], config=cfg, runner=_runner)\n"
            ),
            encoding="utf-8",
        )
        p = subprocess.run(
            [sys.executable, str(kill_script), str(db_path), str(store_dir), str(isolated_env["focus_file"])],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert p.returncode == -9

        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            # persist_attempt_outcome wrote child 1 (2 rows) AND consumer_sibling_release (3 rows) in 1 tx!
            assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE source='consumer' AND outcome=?", (err_cls,)).fetchone()[0] == 2
            sib_rows = c.execute("SELECT outcome, retry_at, consumed_at FROM llm_attempts WHERE source='consumer_sibling_release'").fetchall()
            assert len(sib_rows) == 3 and all(r["outcome"] == err_cls and r["retry_at"] is not None and r["consumed_at"] is None for r in sib_rows)
            persisted_retry_at = int(sib_rows[0]["retry_at"])
        finally:
            c.close()

        if wait_expiry:
            time.sleep(4.2)

        rep_next = run_consumer_once(
            db_path=db_path,
            store_dir=store_dir,
            config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5),
            runner=_ok_runner,
        )
        # Immediately BEFORE expiry (service_unavailable -> future RETRY_WAIT = idle, 0 jobs claimed) and AFTER expiry (quota -> paused_quota):
        assert rep_next.claimed == 0
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            for i in range(5):
                r = c.execute(
                    "SELECT status, attempt_count, next_retry_at FROM analysis_jobs WHERE arxiv_id=?",
                    (f"2612.{85000 + i:05d}",),
                ).fetchone()
                assert (r["status"], r["attempt_count"], r["next_retry_at"]) == (exp_status, 0, persisted_retry_at)
            assert c.execute("SELECT COUNT(*) FROM llm_attempts WHERE consumed_at IS NULL AND outcome IS NOT NULL").fetchone()[0] == 0
        finally:
            c.close()

    # Part C: Fault injection INSIDE release_unstarted_sibling_jobs write transaction before COMMIT + second codex-account.lock holder between child calls!
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute("DELETE FROM consumer_state")
            c.execute("DELETE FROM llm_attempts")
            c.execute("DELETE FROM analysis_results")
            c.execute("DELETE FROM analysis_jobs")
            c.execute("DELETE FROM paper_versions")
            c.execute("DELETE FROM papers")
        for i in range(5):
            _seed_paper_row(c, f"2612.8600{i}", profile=prof, created_at=500 + i)
    finally:
        c.close()

    contend_script = tmp_path / "contend_account_lock.py"
    contend_script.write_text(
        (
            "import sys, time\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "from storage.db import conn, write_tx\n"
            "from storage.locks import file_lock\n"
            "with file_lock('codex-account', store_dir=sys.argv[2], blocking=False):\n"
            "    ca = conn(db_path=sys.argv[1], store_dir=sys.argv[2])\n"
            "    with write_tx(ca):\n"
            "        ca.execute('INSERT OR IGNORE INTO consumer_state (id) VALUES (1)')\n"
            "        ca.execute('UPDATE consumer_state SET rate_limit_until=? WHERE id=1', (int(time.time()*1000)+600_000,))\n"
            "    ca.close()\n"
        ),
        encoding="utf-8",
    )

    lock_fault_script = tmp_path / "kill_inside_release_tx.py"
    lock_fault_script.write_text(
        (
            "import os, signal, sqlite3, subprocess, sys, time\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "import consumer.consumer as cc\n"
            "import consumer.queue as cq\n"
            "from ai.llm import CodexError\n"
            "from consumer.config import load_consumer_config\n"
            "from consumer.consumer import ConsumerAccountSession, JobSuccessOutput, run_consumer_once\n"
            "orig_release = cq.release_unstarted_sibling_jobs\n"
            "class _KillBeforeCommitConn:\n"
            "    def __init__(self, inner):\n"
            "        self._inner = inner\n"
            "    def __getattr__(self, name):\n"
            "        return getattr(self._inner, name)\n"
            "    def execute(self, sql, params=()):\n"
            "        if str(sql).strip().upper() == 'COMMIT':\n"
            "            os.kill(os.getpid(), signal.SIGKILL)\n"
            "        return self._inner.execute(sql, params)\n"
            "def _wrapped_release(c, jobs, **kw):\n"
            "    return orig_release(_KillBeforeCommitConn(c), jobs, **kw)\n"
            "cq.release_unstarted_sibling_jobs = _wrapped_release\n"
            "cc.release_unstarted_sibling_jobs = _wrapped_release\n"
            "enter_n = [0]\n"
            "orig_enter = ConsumerAccountSession.__enter__\n"
            "def _wait_contender_enter(self):\n"
            "    enter_n[0] += 1\n"
            "    if enter_n[0] == 3:\n"
            f"        subprocess.run([sys.executable, {str(contend_script)!r}, sys.argv[1], sys.argv[2]], check=True, timeout=10)\n"
            "    return orig_enter(self)\n"
            "ConsumerAccountSession.__enter__ = _wait_contender_enter\n"
            "def _runner(jobs, _hb):\n"
            "    if len(jobs) == 5:\n"
            "        raise CodexError('split 5', error_class='batch_context_limit', account_level=False)\n"
            "    return [JobSuccessOutput(job_id=j.job_id, input_hash=f'ih_{j.arxiv_id}', prompt_version='structured-en-v2', decision='INCLUDE', relevance=8, payload_json='{\"tldr\":\"ok\"}') for j in jobs]\n"
            "cfg = load_consumer_config(focus_path=sys.argv[3], llm_batch_size=5, job_lease_seconds=4, lease_heartbeat_seconds=1, heartbeat_safety_margin_seconds=2)\n"
            "run_consumer_once(db_path=sys.argv[1], store_dir=sys.argv[2], config=cfg, runner=_runner)\n"
        ),
        encoding="utf-8",
    )
    p_rel = subprocess.run(
        [sys.executable, str(lock_fault_script), str(db_path), str(store_dir), str(isolated_env["focus_file"])],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert p_rel.returncode == -9
    time.sleep(4.2)
    rep_after = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=load_consumer_config(focus_path=isolated_env["focus_file"], llm_batch_size=5),
        runner=_ok_runner,
    )
    assert rep_after.status == "paused_rate_limit" and rep_after.claimed == 0
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for i in (0, 1):
            assert c.execute("SELECT status FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8600{i}",)).fetchone()[0] == "SUCCEEDED"
        for i in (2, 3, 4):
            r = c.execute("SELECT status, attempt_count FROM analysis_jobs WHERE arxiv_id=?", (f"2612.8600{i}",)).fetchone()
            assert (r["status"], r["attempt_count"]) == ("RETRY_WAIT", 0)
    finally:
        c.close()


def test_max_job_attempts_and_deprecated_alias_across_producer_backfill_and_consumer(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Gap #1: MAX_JOB_ATTEMPTS & deprecated MAX_JOB_RETRIES wire into Producer, Backfill, and Consumer while preserving stored limits."""
    import threading
    from datetime import datetime, timezone
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from urllib.parse import parse_qs, urlparse
    import arxiv
    from producer.producer import run_producer
    from consumer.consumer import JobFailureOutput
    from consumer.queue import ClaimedJob

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    orig_focus = isolated_env["focus_file"].read_text(encoding="utf-8")
    prof = get_analysis_profile(isolated_env["focus_file"])

    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")

    # 1. Deprecated MAX_JOB_RETRIES=2 emits DeprecationWarning and sets max_attempts=2 on Producer enqueue
    monkeypatch.delenv("MAX_JOB_ATTEMPTS", raising=False)
    monkeypatch.setenv("MAX_JOB_RETRIES", "2")
    monkeypatch.setenv("CATEGORIES", "cs.LG")
    monkeypatch.setenv("ARXIV_UPDATE_STRATEGY", "sort_fallback")

    now_dt = datetime.now(timezone.utc)
    iso_now = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    single_atom = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<feed xmlns="http://www.w3.org/2005/Atom"\n'
        '      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"\n'
        '      xmlns:arxiv="http://arxiv.org/schemas/atom">\n'
        "  <title>arXiv Query</title>\n"
        "  <opensearch:totalResults>1</opensearch:totalResults>\n"
        "  <opensearch:startIndex>0</opensearch:startIndex>\n"
        "  <opensearch:itemsPerPage>200</opensearch:itemsPerPage>\n"
        "  <entry>\n"
        "    <id>http://arxiv.org/abs/2612.87001v1</id>\n"
        f"    <updated>{iso_now}</updated>\n"
        f"    <published>{iso_now}</published>\n"
        "    <title>Title 2612.87001</title>\n"
        "    <summary>Summary 2612.87001</summary>\n"
        "    <author><name>Alice</name></author>\n"
        '    <arxiv:primary_category xmlns:arxiv="http://arxiv.org/schemas/atom" term="cs.LG" scheme="http://arxiv.org/schemas/atom"/>\n'
        '    <category term="cs.LG" scheme="http://arxiv.org/schemas/atom"/>\n'
        '    <link href="http://arxiv.org/abs/2612.87001v1" rel="alternate" type="text/html"/>\n'
        "  </entry>\n"
        "</feed>\n"
    ).encode("utf-8")
    empty_atom = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<feed xmlns="http://www.w3.org/2005/Atom"\n'
        '      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"\n'
        '      xmlns:arxiv="http://arxiv.org/schemas/atom">\n'
        "  <title>arXiv Query</title>\n"
        "  <opensearch:totalResults>0</opensearch:totalResults>\n"
        "  <opensearch:startIndex>0</opensearch:startIndex>\n"
        "  <opensearch:itemsPerPage>200</opensearch:itemsPerPage>\n"
        "</feed>\n"
    ).encode("utf-8")

    class _AtomHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            qs = parse_qs(urlparse(self.path).query)
            q = qs.get("search_query", [""])[0]
            body = single_atom if "submittedDate" in q else empty_atom
            self.send_response(200)
            self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            pass

    srv = HTTPServer(("127.0.0.1", 0), _AtomHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        class _LocalArxivClient(arxiv.Client):
            def _format_url(self, search: arxiv.Search, start: int, page_size: int) -> str:
                base = super()._format_url(search, start, page_size)
                return f"http://127.0.0.1:{srv.server_port}/api/query?" + urlparse(base).query

        with pytest.warns(DeprecationWarning, match="MAX_JOB_RETRIES"):
            rep_p = run_producer(
                db_path=db_path,
                store_dir=store_dir,
                focus_path=isolated_env["focus_file"],
                client_factory=lambda _cfg: _LocalArxivClient(page_size=200, delay_seconds=0.0, num_retries=1),
            )
        assert rep_p.jobs_enqueued == 1
    finally:
        srv.shutdown()
        srv.server_close()

    # 2. Switch focus & set MAX_JOB_ATTEMPTS=4 (overrides MAX_JOB_RETRIES=2) -> backfill sets 4 on new job,
    #    while Producer's previously stored job keeps max_attempts=2!
    isolated_env["focus_file"].write_text("Second focus for backfill\n", encoding="utf-8")
    monkeypatch.setenv("MAX_JOB_ATTEMPTS", "4")
    bf = enqueue_profile_backfill(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"]
    )
    assert bf.inserted == 1

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        rows = c.execute(
            "SELECT analysis_profile, max_attempts FROM analysis_jobs WHERE arxiv_id='2612.87001' ORDER BY job_id"
        ).fetchall()
        assert [(r["analysis_profile"], r["max_attempts"]) for r in rows] == [(prof, 2), (get_analysis_profile(isolated_env["focus_file"]), 4)]
        with write_tx(c):
            # Mark newer-profile job SUCCEEDED so only older-profile doesn't run; actually revert focus back to original prof to test stored max_attempts=2!
            c.execute("DELETE FROM analysis_jobs WHERE max_attempts=4")
    finally:
        c.close()

    # Revert focus back to original -> Consumer fails 2612.87001 (max_attempts=2) at attempt 2 EVEN IF MAX_JOB_ATTEMPTS=4 in env!
    isolated_env["focus_file"].write_text(orig_focus, encoding="utf-8")

    def _fail_twice(_jobs: Sequence[ClaimedJob], _hb) -> list[JobFailureOutput]:
        return [
            JobFailureOutput(
                job_id=j.job_id,
                error_class="timeout",
                last_error="timed out",
                next_retry_at=int(time.time() * 1000) - 10,
            )
            for j in _jobs
        ]

    cfg_env4 = load_consumer_config(focus_path=isolated_env["focus_file"])
    assert cfg_env4.max_job_attempts == 4
    r1 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_env4, runner=_fail_twice)
    assert r1.jobs_retried == 1
    r2 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_env4, runner=_fail_twice)
    assert r2.jobs_failed == 1
    assert r2.jobs_retried == 0
    r3 = run_consumer_once(db_path=db_path, store_dir=store_dir, config=cfg_env4, runner=_fail_twice)
    assert r3.claimed == 0 and r3.status == "idle"


def test_b28_status_precedence_fresh_baseline_and_repeated_ambiguity(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B28: Structured 429/401/503 beat text fallback; fresh baseline schedules +60s probe; repeated ambiguity falls back to rate_limited."""
    import email.utils
    from ai.llm import _classify_json_events
    from consumer.consumer import ConsumerReport, run_consumer_once
    from consumer.config import load_consumer_config
    from storage.config import get_analysis_profile
    from storage.db import conn, write_tx
    from storage.migrate import initialize_database

    # 1. Classification precedence: structured status/code beats ambiguous "Rate limit reached" wording
    ev_429 = json.dumps(
        {
            "type": "turn.failed",
            "error": {
                "status": 429,
                "retry_after": "86400",
                "message": "Rate limit reached for requests",
            },
        }
    )
    e429 = _classify_json_events(ev_429, returncode=1)
    assert (e429.error_class, e429.status_code, e429.retry_after_raw) == ("rate_limited", 429, "86400")

    ev_429_zero = json.dumps(
        {
            "type": "turn.failed",
            "error": {"status": 429, "retry_after": "0", "message": "Rate limit reached"},
        }
    )
    e429z = _classify_json_events(ev_429_zero, returncode=1)
    assert (e429z.error_class, e429z.retry_after_raw) == ("rate_limited", "0")

    fut_http_date = email.utils.formatdate(time.time() + 86_400, usegmt=True)
    ev_429_dt = json.dumps(
        {
            "type": "turn.failed",
            "error": {"status": 429, "retry_after": fut_http_date, "message": "Rate limit reached"},
        }
    )
    assert _classify_json_events(ev_429_dt, returncode=1).error_class == "rate_limited"

    ev_401 = json.dumps(
        {"type": "error", "status": 401, "message": "Rate limit reached auth mismatch"}
    )
    assert _classify_json_events(ev_401, returncode=1).error_class == "auth"

    ev_503 = json.dumps(
        {"type": "error", "status": 503, "message": "Rate limit reached backend unavailable"}
    )
    assert _classify_json_events(ev_503, returncode=1).error_class == "service_unavailable"

    # Untyped ambiguous "limit reached" without status/code enters suspected_quota
    ev_amb = json.dumps({"type": "error", "message": "Temporary limit reached, try again shortly"})
    assert _classify_json_events(ev_amb, returncode=1).error_class == "suspected_quota"

    # 2. Fresh baseline (next_run_at=NULL) + repeated ambiguity after restart
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    prof = get_analysis_profile(isolated_env["focus_file"])
    codex_home = _setup_codex_home(tmp_path / "b28_codex_home")
    mode_file = tmp_path / "b28_mode.txt"
    mode_file.write_text("ambiguous", encoding="utf-8")
    fake_cli = _write_fake_codex(
        tmp_path / "b28_codex",
        f"""
import json, sys
from pathlib import Path
m = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if m == "ambiguous":
    print(json.dumps({{"type": "error", "message": "Temporary limit reached, please wait"}}))
    sys.exit(1)
elif m == "ambiguous_with_ra_0":
    print(json.dumps({{"type": "turn.failed", "error": {{"status": 429, "retry_after": "0", "message": "Rate limit reached"}}}}))
    sys.exit(1)
elif m == "quota":
    print(json.dumps({{"type": "turn.failed", "error": {{"code": "insufficient_quota", "status": 429, "message": "Quota exhausted"}}}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # Ensure fresh consumer_state has next_run_at=NULL
        st0 = c.execute("SELECT next_run_at, last_run_finished_at FROM consumer_state WHERE id=1").fetchone()
        assert st0 is not None and st0["next_run_at"] is None and st0["last_run_finished_at"] is None
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                    arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                    first_seen_at, latest_version_first_seen_at, latest_version,
                    categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                ) VALUES ('2612.98001', '2026-12-08', 1000, 1000, 1000, 1000, 1, '["cs.LG"]', 'cs.LG', 'a', 'p', 1000, 1000)"""
            )
            c.execute(
                """INSERT INTO paper_versions (
                    arxiv_id, version, title, summary, authors_json, content_hash,
                    content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                ) VALUES ('2612.98001', 1, 'T28', 'A28', '["Bob"]', 'ch28', 'arxiv_api', 1000, 1000, 1000)"""
            )
            c.execute(
                "INSERT INTO analysis_jobs (arxiv_id, version, analysis_profile, status, created_at) "
                "VALUES ('2612.98001', 1, ?, 'PENDING', 1000)",
                (prof,),
            )
    finally:
        c.close()

    t0 = 1_765_200_000_000
    rep1 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t0
    )
    assert rep1.status == "account_error_suspected_quota"
    assert rep1.cooldown_resume_at == t0 + 60_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st1 = c.execute("SELECT quota_resume_at, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert (st1["quota_resume_at"], st1["next_run_at"]) == (t0 + 60_000, t0 + 60_000)
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_suspected_quota_probe'").fetchone() is not None
    finally:
        c.close()

    # Simulated restart 61s later returns ANOTHER ambiguous wording -> must route to ordinary rate_limited (900s fallback) and clear probe state!
    t1 = t0 + 61_000
    rep2 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: t1
    )
    assert rep2.status == "account_error_rate_limited"
    assert rep2.cooldown_resume_at == t1 + 900_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        st2 = c.execute("SELECT quota_resume_at, rate_limit_until, next_run_at FROM consumer_state WHERE id=1").fetchone()
        assert st2["quota_resume_at"] is None
        assert (st2["rate_limit_until"], st2["next_run_at"]) == (t1 + 900_000, t1 + 900_000)
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_suspected_quota_probe'").fetchone() is None
        j2 = c.execute("SELECT status, attempt_count, error_class FROM analysis_jobs WHERE arxiv_id='2612.98001'").fetchone()
        assert (j2["status"], j2["attempt_count"], j2["error_class"]) == ("RETRY_WAIT", 0, "rate_limited")
    finally:
        c.close()


def test_task13_shared_codex_session_response_artifacts_and_retry_after_warnings(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """task13: Verify shared codex_session(), Retry-After parse/ceiling warnings, llm_responses confinement, and in-tx recovery."""
    import email.utils
    import logging
    from ai.llm import (
        MarkerParseError,
        QuotaPausedError,
        codex_session,
        load_codex_config,
        persist_raw_llm_response,
        resolve_confined_response_path,
    )
    from consumer.queue import (
        compute_account_error_retry_at,
        parse_retry_after_ms,
        record_review_attempt,
        recover_pending_account_outcomes_in_tx,
    )
    from storage.db import conn, write_tx
    from storage.migrate import initialize_database

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    # 1. Path confinement rejects traversal, absolute paths, and escaping symlinks
    with pytest.raises(ValueError):
        resolve_confined_response_path(store_dir, "/tmp/escape.txt")
    with pytest.raises(ValueError):
        resolve_confined_response_path(store_dir, "../escape.txt")
    resp_dir = store_dir / "llm_responses"
    resp_dir.mkdir(parents=True, exist_ok=True)
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    (resp_dir / "sym_escape.txt").symlink_to(outside)
    with pytest.raises(ValueError):
        resolve_confined_response_path(store_dir, "sym_escape.txt")

    rel = persist_raw_llm_response(store_dir, key_prefix="raw/test", raw_text="payload")
    assert not Path(rel).is_absolute()
    assert resolve_confined_response_path(store_dir, rel).read_text(encoding="utf-8") == "payload"

    # 2. Retry-After parse warning & over-ceiling untruncated warning + literal 0 + 24h HTTP-date
    now_ms = 1_765_300_000_000
    with caplog.at_level(logging.WARNING):
        assert parse_retry_after_ms("not-a-date", now_ms=now_ms) is None
        assert parse_retry_after_ms("0", now_ms=now_ms) == now_ms
        r_86400 = compute_account_error_retry_at("rate_limited", retry_after_raw="86400", now_ms=now_ms)
        assert r_86400 == now_ms + 86_400_000
        http_24h = email.utils.formatdate((now_ms + 86_400_000) / 1000.0, usegmt=True)
        r_dt = compute_account_error_retry_at("rate_limited", retry_after_raw=http_24h, now_ms=now_ms)
        assert abs(r_dt - (now_ms + 86_400_000)) <= 1000
    assert any("Invalid Retry-After" in rec.message for rec in caplog.records)
    assert any("RATE_LIMIT_MAX_BACKOFF_SECONDS" in rec.message for rec in caplog.records)

    # 3. codex_session() releases lock cleanly on QuotaPausedError and saves raw response artifacts via session.run
    codex_home = _setup_codex_home(tmp_path / "t13_codex_home")
    fake_cli = _write_fake_codex(
        tmp_path / "t13_codex",
        """
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("UNPARSED RAW OUTPUT FOR AUDIT", encoding="utf-8")
print(json.dumps({"type": "turn.completed"}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, finished_at, outcome, error_class, retry_at, outcome_at
                   ) VALUES ('b_in_tx', 'api_review', NULL, '2612.99001', 1, 'rev', 'rq1', 'rq1', NULL, ?, ?, 'quota_exhausted', 'quota_exhausted', ?, ?)""",
                (now_ms, now_ms, now_ms + 60_000, now_ms),
            )
        # In-transaction recovery for Retention avoids nested BEGIN IMMEDIATE (requires codex-account.lock for expired_only=False)
        from storage.locks import file_lock
        with file_lock("codex-account", store_dir=store_dir):
            with write_tx(c):
                assert recover_pending_account_outcomes_in_tx(c, now_ms=now_ms + 100, expired_only=False) == 1

        # Next codex_session() sees active quota_resume_at -> raises QuotaPausedError and releases codex-account.lock cleanly
        with pytest.raises(QuotaPausedError):
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 200):
                pytest.fail("Unreachable")

        # Subsequent codex_session() after cooldown expires runs and attaches confined response_path
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99001', 'normal', 'en', 'r_sess', ?, ?)""",
                (now_ms + 70_000, now_ms + 300_000),
            )
        cfg = load_codex_config()
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 70_000) as sess:
            sess_aid = record_review_attempt(
                c,
                batch_id="b_sess",
                arxiv_id="2612.99001",
                version=1,
                request_id="r_sess",
                now_ms=now_ms + 70_000,
                session_token=sess.session_token,
            )
            raw = sess.run(
                "Say hi",
                config=cfg,
                save_response_prefix="review_b_sess",
                attempt_ids=[sess_aid],
                expected_batch_id="b_sess",
                expected_source="api_review",
                expected_request_id="r_sess",
            )
            assert raw == "UNPARSED RAW OUTPUT FOR AUDIT"
            assert sess.last_response_path is not None
        row_rp = c.execute("SELECT response_path FROM llm_attempts WHERE attempt_id=?", (sess_aid,)).fetchone()[0]
        assert row_rp == sess.last_response_path
        assert resolve_confined_response_path(store_dir, row_rp).read_text(encoding="utf-8") == "UNPARSED RAW OUTPUT FOR AUDIT"
    finally:
        c.close()


def test_b22_artifact_failure_still_resets_connectivity_streak(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B22: Optional artifact write/DB-attach failures never block connectivity proof or streak reset."""
    from consumer.consumer import run_consumer_once

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    mode_file = tmp_path / "b22_mode.txt"
    codex_home = _setup_codex_home(tmp_path / "b22_codex_home")
    fake_cli = _write_fake_codex(
        tmp_path / "b22_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "ok":
    text = (
        "@@ITEM 0@@\\n"
        "@@TLDR@@ ok\\n"
        "@@MOTIVATION@@ ok\\n"
        "@@METHOD@@ ok\\n"
        "@@RESULT@@ ok\\n"
        "@@CONCLUSION@@ ok\\n"
        "@@RELEVANCE@@ 8\\n"
        "@@CONTENT@@ INFERENCE\\n"
        "@@TOPICS@@ cs.AI\\n"
        "@@CORE_PROBLEM@@ ok\\n"
        "@@APPROACH@@ ok\\n"
        "@@PERFORMANCE@@ N/A\\n"
        "@@ENGINEERING_VALUE@@ ok\\n"
        "@@RELEVANCE_REASON@@ ok\\n"
        "@@DECISION@@ INCLUDE\\n"
    )
    Path(out_path).write_text(text, encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
elif mode == "bad_marker":
    Path(out_path).write_text("UNPARSEABLE MARKERS", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
else:
    print(json.dumps({{"type": "error", "message": "connection refused"}}))
    sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    now_ms = 1_765_400_000_000
    from consumer.config import load_consumer_config
    prof_b22 = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        for aid in ("2612.93101", "2612.93102"):
            with write_tx(c):
                c.execute(
                    """INSERT INTO papers (
                        arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                        first_seen_at, latest_version_first_seen_at, latest_version,
                        categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                    ) VALUES (?, '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', ?, ?, ?, ?)""",
                    (aid, now_ms, now_ms, now_ms, now_ms, f"https://arxiv.org/abs/{aid}", f"https://arxiv.org/pdf/{aid}", now_ms, now_ms),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                        arxiv_id, version, title, summary, authors_json, content_hash,
                        content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                    ) VALUES (?, 1, 'T', 'S', '["A"]', ?, 'arxiv_api', ?, ?, ?)""",
                    (aid, f"hash_{aid}_1", now_ms, now_ms, now_ms),
                )
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, created_at
                   ) VALUES
                   ('2612.93101', 1, ?, 'PENDING', ?),
                   ('2612.93102', 1, ?, 'RETRY_WAIT', ?)""",
                (prof_b22, now_ms, prof_b22, now_ms + 1),
            )
            c.execute(
                "UPDATE analysis_jobs SET next_retry_at = ? WHERE arxiv_id = '2612.93102'",
                (now_ms + 9_999_999,),
            )
            c.execute(
                """INSERT OR REPLACE INTO schema_meta (key, value)
                   VALUES ('consumer_pre_send_streak', '3')"""
            )
    finally:
        c.close()

    # Replace llm_responses with a regular file AND make attach_attempt_response_path raise
    resp_blocker = store_dir / "llm_responses"
    resp_blocker.write_text("not a dir", encoding="utf-8")
    import consumer.queue as cq
    monkeypatch.setattr(cq, "attach_attempt_response_path", lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("db attach err")))

    # Case 1: valid response succeeds and resets streak despite artifact failure
    mode_file.write_text("ok", encoding="utf-8")
    rep1 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: now_ms
    )
    assert rep1.jobs_succeeded == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "0"
        with write_tx(c):
            c.execute(
                """INSERT OR REPLACE INTO schema_meta (key, value)
                   VALUES ('consumer_pre_send_streak', '3')"""
            )
            c.execute(
                "UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93102'"
            )
    finally:
        c.close()

    # Case 2: MarkerParseError still proves connectivity and resets streak -> next network_pre_send is 60s, not 900s
    mode_file.write_text("bad_marker", encoding="utf-8")
    rep2 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: now_ms + 2000
    )
    assert rep2.jobs_retried == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute("SELECT value FROM schema_meta WHERE key='consumer_pre_send_streak'").fetchone()[0] == "0"
        j2_row = c.execute(
            "SELECT error_class, next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93102'"
        ).fetchone()
        assert j2_row["error_class"] == "json"
        with write_tx(c):
            c.execute(
                "UPDATE analysis_jobs SET status='PENDING', next_retry_at=NULL WHERE arxiv_id='2612.93102'"
            )
    finally:
        c.close()

    mode_file.write_text("pre_send", encoding="utf-8")
    rep3 = run_consumer_once(
        db_path=db_path, store_dir=store_dir, focus_path=isolated_env["focus_file"], now_ms_fn=lambda: now_ms + 50_000
    )
    assert rep3.status == "account_error_network_pre_send"
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        j2_pre = c.execute("SELECT next_retry_at FROM analysis_jobs WHERE arxiv_id='2612.93102'").fetchone()[0]
        assert j2_pre == now_ms + 50_000 + 60_000
    finally:
        c.close()


def test_b28_transport_errors_beat_untyped_limit_fallback() -> None:
    """B28: Pre-send and post-send transport failures classify ahead of untyped _LIMIT_REACHED_RE fallback."""
    from ai.llm import _classify_json_events

    pre = _classify_json_events(
        json.dumps({"type": "error", "message": "Temporary limit reached during handshake; connection refused"}),
        returncode=1,
    )
    assert pre.error_class == "network_pre_send"
    assert pre.account_level is True
    assert pre.connectivity_proved is False

    post = _classify_json_events(
        json.dumps({"type": "turn.started"})
        + "\n"
        + json.dumps({"type": "error", "message": "Temporary limit reached; stream disconnected"}),
        returncode=1,
    )
    assert post.error_class == "network_post_send"
    assert post.account_level is False
    assert post.connectivity_proved is True


def test_b29_symlinked_private_subdir_roots_refused(
    isolated_env: dict[str, Path],
    tmp_path: Path,
) -> None:
    """B29: Refuse symlinked llm_responses/ and pre_launch_aborts/ roots BEFORE any chmod/write/unlink."""
    from ai.llm import persist_raw_llm_response
    from consumer.queue import ClaimedJob, record_pre_launch_abort_proof, replay_pre_launch_aborts
    from storage.locks import list_confined_files, unlink_confined_file

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)

    outside_resp = tmp_path / "outside_resp"
    outside_aborts = tmp_path / "outside_aborts"
    outside_resp.mkdir()
    outside_aborts.mkdir()
    outside_resp.chmod(0o755)
    outside_aborts.chmod(0o755)
    (outside_resp / "keep.txt").write_text("keep", encoding="utf-8")
    (outside_aborts / "keep.json").write_text("{}", encoding="utf-8")

    (store_dir / "llm_responses").symlink_to(outside_resp)
    (store_dir / "pre_launch_aborts").symlink_to(outside_aborts)

    with pytest.raises(ValueError, match="symlink"):
        persist_raw_llm_response(store_dir, key_prefix="sym", raw_text="secret")
    assert (outside_resp.stat().st_mode & 0o777) == 0o755
    assert [p.name for p in outside_resp.iterdir()] == ["keep.txt"]

    cj = ClaimedJob(
        job_id=99, arxiv_id="2612.99999", version=1, analysis_profile="p",
        attempt_count=1, max_attempts=3, lease_token=1, lease_until=999_999,
        worker_id="w", run_id="r", created_at=100,
    )
    with pytest.raises(ValueError, match="symlink"):
        record_pre_launch_abort_proof(
            store_dir, batch_id="b_sym", attempt_ids=[1], jobs=[cj], attempt_map={99: 1}, now_ms=1000
        )
    with pytest.raises(ValueError, match="symlink"):
        list_confined_files(store_dir, "pre_launch_aborts", suffix=".json")
    with pytest.raises(ValueError, match="symlink"):
        unlink_confined_file(store_dir, "pre_launch_aborts", "keep.json")
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with pytest.raises(ValueError, match="symlink"):
            replay_pre_launch_aborts(c, now_ms=2000, store_dir=store_dir)
    finally:
        c.close()

    assert (outside_aborts.stat().st_mode & 0o777) == 0o755
    assert [p.name for p in outside_aborts.iterdir()] == ["keep.json"]


def test_task13_session_single_run_attempt_ids_and_lock_guards(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Task 13: Session requires committed open attempt_ids, 1 run() per acquisition, lock-ordered recovery, and Review terminal safety."""
    from ai.llm import codex_session, load_codex_config
    import ai.llm as lmod
    from consumer.queue import (
        prepare_consumer_startup,
        record_review_attempt,
        recover_pending_account_outcomes,
        recover_pending_account_outcomes_in_tx,
    )
    from storage.locks import LockOrderError, file_lock, is_lock_held

    assert not hasattr(lmod, "generate")

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "t13_g_home")
    spawn_log = tmp_path / "t13_g_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "t13_g_codex",
        f"""
import json, sys
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("OK_RUN", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()

    from consumer.config import load_consumer_config
    prof_t13 = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_500_000_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        # 1. expired_only=False without codex-account.lock raises LockOrderError
        with pytest.raises(LockOrderError):
            recover_pending_account_outcomes(c, now_ms=now_ms, expired_only=False)
        with write_tx(c):
            with pytest.raises(LockOrderError):
                recover_pending_account_outcomes_in_tx(c, now_ms=now_ms, expired_only=False)

        # 2. prepare_consumer_startup degrades to expired_only=True if codex-account.lock is held externally,
        #    recovering stale Review attempts while sparing active review_inflight attempts
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99002', 'normal', 'en', 'req_active_lock', ?, ?)""",
                (now_ms, now_ms + 120_000),
            )
            c.execute(
                """INSERT INTO llm_attempts (
                       batch_id, source, job_id, arxiv_id, version, analysis_profile,
                       run_id, worker_id, lease_token, started_at, outcome, error_class, retry_at, outcome_at
                   ) VALUES
                   ('b_act', 'api_review', NULL, '2612.99002', 1, 'rev', 'req_active_lock', 'req_active_lock', NULL, ?, 'rate_limited', 'rate_limited', ?, ?),
                   ('b_exp', 'api_review', NULL, '2612.99002', 1, 'rev', 'req_old_lock', 'req_old_lock', NULL, ?, 'rate_limited', 'rate_limited', ?, ?)""",
                (now_ms, now_ms + 900_000, now_ms, now_ms - 5000, now_ms + 60_000, now_ms - 5000),
            )

        import threading

        holder_ready = threading.Event()
        holder_release = threading.Event()

        def _hold_account_lock() -> None:
            with file_lock("codex-account", store_dir=store_dir):
                holder_ready.set()
                holder_release.wait(timeout=10.0)

        holder_t = threading.Thread(target=_hold_account_lock, daemon=True)
        holder_t.start()
        assert holder_ready.wait(timeout=5.0)
        try:
            st = prepare_consumer_startup(c, current_profile=prof_t13, now_ms=now_ms + 50, store_dir=store_dir)
            assert st.recovered_outcomes == 1
        finally:
            holder_release.set()
            holder_t.join(timeout=5.0)
        assert c.execute("SELECT consumed_at IS NOT NULL FROM llm_attempts WHERE batch_id='b_exp'").fetchone()[0] == 1
        assert c.execute("SELECT consumed_at IS NULL FROM llm_attempts WHERE batch_id='b_act'").fetchone()[0] == 1

        # 3. Single run() per acquisition, cross-process launch ownership, live lease/inflight checks, and '#' DB URI support
        with write_tx(c):
            c.execute("UPDATE llm_attempts SET consumed_at=? WHERE batch_id='b_act'", (now_ms + 60,))
            c.execute("DELETE FROM review_inflight WHERE request_id='req_active_lock'")
            c.execute("UPDATE consumer_state SET quota_resume_at=NULL, rate_limit_until=NULL, next_run_at=NULL WHERE id=1")
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99002', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'https://arxiv.org/abs/2612.99002', 'https://arxiv.org/pdf/2612.99002', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99002', 1, 'Title 99002', 'Summary 99002', '["A"]', 'h_99002', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES
                   ('u', '2612.99002', 'normal', 'en', 'r_s1', ?, ?),
                   ('u', '2612.99002', 'deep', 'en', 'r_exp', ?, ?),
                   ('u', '2612.99002', 'quick', 'en', 'r_xproc', ?, ?)""",
                (now_ms, now_ms + 300_000, now_ms - 10_000, now_ms + 500, now_ms, now_ms + 300_000),
            )

        assert not hasattr(lmod, "_launched_attempt_keys")
        a_outside = record_review_attempt(c, batch_id="b_out", arxiv_id="2612.99002", version=1, request_id="r_s1", now_ms=now_ms + 100)
        a_mix1 = record_review_attempt(c, batch_id="b_mix1", arxiv_id="2612.99002", version=1, request_id="r_mix1", now_ms=now_ms + 101)
        a_mix2 = record_review_attempt(c, batch_id="b_mix2", arxiv_id="2612.99002", version=1, request_id="r_mix2", now_ms=now_ms + 102)
        a_done = record_review_attempt(c, batch_id="b_done", arxiv_id="2612.99002", version=1, request_id="r_done", now_ms=now_ms + 103)
        with write_tx(c):
            c.execute("UPDATE llm_attempts SET outcome='done', consumed_at=? WHERE attempt_id=?", (now_ms + 104, a_done))

        # Uncommitted insert visible only on c must be rejected before spawn and leave zero rows on rollback/other conn
        c_sep = conn(db_path=db_path, store_dir=store_dir)
        try:
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 900) as sess_uncomm:
                c.execute("BEGIN IMMEDIATE")
                try:
                    uncomm_row = c.execute(
                        """INSERT INTO llm_attempts (
                               batch_id, source, job_id, arxiv_id, version, analysis_profile,
                               run_id, worker_id, lease_token, started_at
                           ) VALUES ('b_uncomm', 'api_review', NULL, '2612.99002', 1, 'rev', 'r_s1', 'r_s1', NULL, ?)
                           RETURNING attempt_id""",
                        (now_ms + 106,),
                    ).fetchone()
                    uncomm_aid = int(uncomm_row["attempt_id"])
                    assert c_sep.execute("SELECT COUNT(*) FROM llm_attempts WHERE batch_id='b_uncomm'").fetchone()[0] == 0
                    with pytest.raises(RuntimeError, match="uncommitted"):
                        sess_uncomm.run(
                            "p",
                            config=cfg,
                            attempt_ids=[uncomm_aid],
                            expected_batch_id="b_uncomm",
                            expected_source="api_review",
                            expected_request_id="r_s1",
                        )
                finally:
                    c.execute("ROLLBACK")
            assert c_sep.execute("SELECT COUNT(*) FROM llm_attempts WHERE batch_id='b_uncomm'").fetchone()[0] == 0
        finally:
            c_sep.close()
        assert not spawn_log.exists()

        # Partial batch, closed, mixed, unbound prior batch, missing owner/source, expired reservation, and valid Review launch
        from consumer.queue import ClaimedJob, record_consumer_attempts

        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1000) as sess:
            a1 = record_review_attempt(
                c,
                batch_id="b_s1",
                arxiv_id="2612.99002",
                version=1,
                request_id="r_s1",
                now_ms=now_ms + 1000,
                session_token=sess.session_token,
            )
            # Partial batch: insert another row into b_s1 temporarily? Test partial batch cleanly below on dedicated batch.
            with pytest.raises(ValueError, match="expected_source"):
                sess.run("p", config=cfg, attempt_ids=[a1])
            with pytest.raises(ValueError, match="expected_request_id"):
                sess.run("p", config=cfg, attempt_ids=[a1], expected_source="api_review")
            with pytest.raises(ValueError, match="non-empty"):
                sess.run("p", config=cfg, attempt_ids=[], expected_source="api_review", expected_request_id="r_s1")
            with pytest.raises(RuntimeError, match="open llm_attempts"):
                sess.run("p", config=cfg, attempt_ids=[a_done], expected_source="api_review", expected_request_id="r_done")
            with pytest.raises(RuntimeError, match="exactly one committed batch"):
                sess.run("p", config=cfg, attempt_ids=[a_mix1, a_mix2], expected_source="api_review", expected_request_id="r_mix1")
            with pytest.raises(RuntimeError, match="not freshly bound"):
                sess.run("p", config=cfg, attempt_ids=[a_outside], expected_batch_id="b_out", expected_source="api_review", expected_request_id="r_s1")
            with pytest.raises(RuntimeError, match="batch mismatch"):
                sess.run("p", config=cfg, attempt_ids=[a1], expected_batch_id="b_other", expected_source="api_review", expected_request_id="r_s1")
            assert not spawn_log.exists()
            assert (
                sess.run(
                    "p",
                    config=cfg,
                    attempt_ids=[a1],
                    expected_batch_id="b_s1",
                    expected_source="api_review",
                    expected_request_id="r_s1",
                )
                == "OK_RUN"
            )
            with pytest.raises(RuntimeError, match="at most one"):
                sess.run("p2", config=cfg, attempt_ids=[a1], expected_source="api_review", expected_request_id="r_s1")
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 1
        assert not is_lock_held("codex-account")

        # Expired Review reservation fails live ownership validation
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1200) as sess_exp:
            a_exp = record_review_attempt(
                c,
                batch_id="b_exp_own",
                arxiv_id="2612.99002",
                version=1,
                request_id="r_exp",
                now_ms=now_ms + 1200,
                session_token=sess_exp.session_token,
            )
            with pytest.raises(RuntimeError, match="expired"):
                sess_exp.run(
                    "p",
                    config=cfg,
                    attempt_ids=[a_exp],
                    expected_batch_id="b_exp_own",
                    expected_source="api_review",
                    expected_request_id="r_exp",
                )

        # Partial batch & expired vs valid Consumer lease checks
        with write_tx(c):
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES
                   ('2612.99002', 1, ?, 'PROCESSING', 1, 3, 'w_cons', 7, ?, 'run_cons', ?),
                   ('2612.99002', 1, 'other_prof', 'PROCESSING', 1, 3, 'w_cons', 7, ?, 'run_cons', ?)""",
                (prof_t13, now_ms + 120_000, now_ms, now_ms + 100, now_ms),
            )
            cons_rows = c.execute(
                "SELECT job_id, arxiv_id, version, analysis_profile, attempt_count, max_attempts, lease_token, lease_until, worker_id, run_id, created_at FROM analysis_jobs WHERE run_id='run_cons' ORDER BY job_id"
            ).fetchall()
        cj_valid = ClaimedJob(**dict(cons_rows[0]))
        cj_expired = ClaimedJob(**dict(cons_rows[1]))

        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1300) as sess_part:
            amap_part = record_consumer_attempts(
                c,
                jobs=[cj_valid, cj_expired],
                batch_id="b_cons_part",
                now_ms=now_ms + 1300,
                session_token=sess_part.session_token,
            )
            with pytest.raises(RuntimeError, match="requires all 2 attempt"):
                sess_part.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_part[cj_valid.job_id]],
                    expected_batch_id="b_cons_part",
                    expected_source="consumer",
                    expected_jobs=[cj_valid],
                )
            with pytest.raises(RuntimeError, match="live lease"):
                sess_part.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_part[cj_valid.job_id], amap_part[cj_expired.job_id]],
                    expected_batch_id="b_cons_part",
                    expected_source="consumer",
                    expected_jobs=[cj_valid, cj_expired],
                )

        # Valid Consumer launch succeeds cleanly
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 1400) as sess_cons:
            amap_ok = record_consumer_attempts(
                c,
                jobs=[cj_valid],
                batch_id="b_cons_ok",
                now_ms=now_ms + 1400,
                session_token=sess_cons.session_token,
            )
            assert (
                sess_cons.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_ok[cj_valid.job_id]],
                    expected_batch_id="b_cons_ok",
                    expected_source="consumer",
                    expected_jobs=[cj_valid],
                )
                == "OK_RUN"
            )
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 2

        # Cross-process restart: Process 1 commits open Review attempt & exits before outcome/artifact;
        # Separate Process 2 refuses reusing that old committed attempt and requires a fresh batch.
        p1_script = f"""
import sys
from ai.llm import codex_session
from consumer.queue import record_review_attempt
from storage.db import conn
c = conn(db_path={str(db_path)!r}, store_dir={str(store_dir)!r})
with codex_session(c, store_dir={str(store_dir)!r}, now_ms_fn=lambda: {now_ms + 1500}) as s:
    aid = record_review_attempt(
        c, batch_id="b_xproc", arxiv_id="2612.99002", version=1,
        request_id="r_xproc", now_ms={now_ms + 1500}, session_token=s.session_token,
    )
    print(aid)
c.close()
"""
        r_p1 = subprocess.run(
            [sys.executable, "-c", p1_script],
            cwd=str(Path(__file__).resolve().parent.parent),
            capture_output=True,
            text=True,
            check=True,
        )
        xproc_aid = int(r_p1.stdout.strip().splitlines()[-1])

        p2_script = f"""
import sys
from ai.llm import codex_session, load_codex_config
from consumer.queue import record_review_attempt
from storage.db import conn
cfg = load_codex_config()
c = conn(db_path={str(db_path)!r}, store_dir={str(store_dir)!r})
with codex_session(c, store_dir={str(store_dir)!r}, now_ms_fn=lambda: {now_ms + 1600}) as s:
    try:
        s.run(
            "p", config=cfg, attempt_ids=[{xproc_aid}],
            expected_batch_id="b_xproc", expected_source="api_review", expected_request_id="r_xproc",
        )
        raise AssertionError("Cross-process reuse should have failed")
    except RuntimeError as exc:
        assert "not freshly bound" in str(exc), str(exc)
    fresh_aid = record_review_attempt(
        c, batch_id="b_xproc_fresh", arxiv_id="2612.99002", version=1,
        request_id="r_xproc", now_ms={now_ms + 1600}, session_token=s.session_token,
    )
    out = s.run(
        "p", config=cfg, attempt_ids=[fresh_aid],
        expected_batch_id="b_xproc_fresh", expected_source="api_review", expected_request_id="r_xproc",
    )
    assert out == "OK_RUN"
c.close()
"""
        subprocess.run(
            [sys.executable, "-c", p2_script],
            cwd=str(Path(__file__).resolve().parent.parent),
            capture_output=True,
            text=True,
            check=True,
        )
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 3

        # Supported DB path containing reserved '#' character works with Path.as_uri()?mode=ro
        hash_store = tmp_path / "store#with#hash"
        hash_db = hash_store / "db#main.sqlite3"
        initialize_database(db_path=hash_db, store_dir=hash_store)
        ch = conn(db_path=hash_db, store_dir=hash_store)
        try:
            with write_tx(ch):
                ch.execute(
                    """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                       VALUES ('u', '2612.99003', 'normal', 'en', 'r_hash', ?, ?)""",
                    (now_ms + 1700, now_ms + 300_000),
                )
            with codex_session(ch, store_dir=hash_store, now_ms_fn=lambda: now_ms + 1700) as sess_h:
                h_aid = record_review_attempt(
                    ch,
                    batch_id="b_hash",
                    arxiv_id="2612.99003",
                    version=1,
                    request_id="r_hash",
                    now_ms=now_ms + 1700,
                    session_token=sess_h.session_token,
                )
                assert (
                    sess_h.run(
                        "p",
                        config=cfg,
                        attempt_ids=[h_aid],
                        expected_batch_id="b_hash",
                        expected_source="api_review",
                        expected_request_id="r_hash",
                    )
                    == "OK_RUN"
                )
        finally:
            ch.close()
        assert len(spawn_log.read_text(encoding="utf-8").splitlines()) == 4

        # Verify idx_llm_attempts_batch index exists on schema
        idx_names = {
            r[1] for r in c.execute("PRAGMA index_list(llm_attempts)").fetchall()
        }
        assert "idx_llm_attempts_batch" in idx_names

        # Terminal Review row outcome is preserved even if attachment/finalizer runs later
        assert c.execute("SELECT outcome FROM llm_attempts WHERE attempt_id=?", (a_done,)).fetchone()[0] == "done"

        # Exception inside with body still releases codex-account.lock
        with pytest.raises(RuntimeError, match="body boom"):
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms + 2000):
                raise RuntimeError("body boom")
        assert not is_lock_held("codex-account")
    finally:
        c.close()


def test_b30_owner_invalidated_between_ro_check_and_launch_marker_commit(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Revalidating owner inside launch-marker write tx rejects expiry committed from a 2nd connection between RO validation and BEGIN IMMEDIATE."""
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError, codex_session, load_codex_config
    from consumer.config import load_consumer_config
    from consumer.queue import ClaimedJob, record_consumer_attempts, record_review_attempt

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_gap_home")
    spawn_log = tmp_path / "b30_gap_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_gap_codex",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()
    prof = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_550_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99101', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99101', 1, 'T1', 'S1', '["A"]', 'h1', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99101', 'normal', 'en', 'req_gap', ?, ?)""",
                (now_ms, now_ms + 30_000),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES ('2612.99101', 1, ?, 'PROCESSING', 1, 3, 'w_gap', 3, ?, 'run_gap', ?)""",
                (prof, now_ms + 30_000, now_ms),
            )
            j_row = c.execute("SELECT * FROM analysis_jobs WHERE run_id='run_gap'").fetchone()
        cj = ClaimedJob(**{k: j_row[k] for k in (
            "job_id", "arxiv_id", "version", "analysis_profile", "attempt_count",
            "max_attempts", "lease_token", "lease_until", "worker_id", "run_id", "created_at",
        )})

        # Interleave 1 (Review): 2nd connection expires review_inflight after RO validation & before launch write tx
        orig_ai_wtx = lmod.write_tx

        def _expire_review_before_launch_wtx(conn_arg, **kw):
            if "mono_fn" in kw:
                with write_tx(c2):
                    c2.execute(
                        "UPDATE review_inflight SET expires_at = ? WHERE request_id = 'req_gap'",
                        (now_ms - 1,),
                    )
            return orig_ai_wtx(conn_arg, **kw)

        monkeypatch.setattr(lmod, "write_tx", _expire_review_before_launch_wtx)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as sess_rev:
            rev_aid = record_review_attempt(
                c,
                batch_id="b_gap_rev",
                arxiv_id="2612.99101",
                version=1,
                request_id="req_gap",
                now_ms=now_ms,
                session_token=sess_rev.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="expired"):
                sess_rev.run(
                    "p",
                    config=cfg,
                    attempt_ids=[rev_aid],
                    expected_batch_id="b_gap_rev",
                    expected_source="api_review",
                    expected_request_id="req_gap",
                )
        monkeypatch.setattr(lmod, "write_tx", orig_ai_wtx)
        assert not spawn_log.exists()

        # Interleave 2 (Consumer): wall clock advances past lease_until while waiting on SQLite write lock for launch marker
        clock = {"now": now_ms}

        def _expire_lease_before_launch_wtx(conn_arg, **kw):
            if "mono_fn" in kw:
                # Advance wall time past lease_until before mark_session_batch_launched_in_tx samples lock_now_ms
                clock["now"] = now_ms + 35_000
            return orig_ai_wtx(conn_arg, **kw)

        monkeypatch.setattr(lmod, "write_tx", _expire_lease_before_launch_wtx)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: clock["now"]) as sess_cons:
            clock["now"] = now_ms  # Valid at claim & RO validation
            amap = record_consumer_attempts(
                c,
                jobs=[cj],
                batch_id="b_gap_cons",
                now_ms=now_ms,
                session_token=sess_cons.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="expired"):
                sess_cons.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap[cj.job_id]],
                    expected_batch_id="b_gap_cons",
                    expected_source="consumer",
                    expected_jobs=[cj],
                )
        assert not spawn_log.exists()
    finally:
        c2.close()
        c.close()


def test_b30_post_prep_owner_expiry_before_launch_marker_commit(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Owner expiry during _build_explicit_codex_env (driver prep) is rejected by post-prep launch marker for Review and Consumer."""
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError, codex_session, load_codex_config
    from consumer.config import load_consumer_config
    from consumer.queue import ClaimedJob, record_consumer_attempts, record_review_attempt

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_prep_home")
    spawn_log = tmp_path / "b30_prep_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_prep_codex",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()
    prof = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_555_000_000

    c = conn(db_path=db_path, store_dir=store_dir)
    c2 = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99102', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99102', 1, 'T1', 'S1', '["A"]', 'h1', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99102', 'normal', 'en', 'req_prep', ?, ?)""",
                (now_ms, now_ms + 30_000),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES ('2612.99102', 1, ?, 'PROCESSING', 1, 3, 'w_prep', 5, ?, 'run_prep', ?)""",
                (prof, now_ms + 30_000, now_ms),
            )
            j_row = c.execute("SELECT * FROM analysis_jobs WHERE run_id='run_prep'").fetchone()
        cj = ClaimedJob(**{k: j_row[k] for k in (
            "job_id", "arxiv_id", "version", "analysis_profile", "attempt_count",
            "max_attempts", "lease_token", "lease_until", "worker_id", "run_id", "created_at",
        )})

        orig_build_env = lmod._build_explicit_codex_env

        # 1. Review reservation expires inside _build_explicit_codex_env from 2nd connection
        def _expire_review_in_prep(cfg_arg):
            with write_tx(c2):
                c2.execute(
                    "UPDATE review_inflight SET expires_at = ? WHERE request_id = 'req_prep'",
                    (now_ms - 10,),
                )
            return orig_build_env(cfg_arg)

        monkeypatch.setattr(lmod, "_build_explicit_codex_env", _expire_review_in_prep)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as sess_r:
            aid_r = record_review_attempt(
                c, batch_id="b_prep_rev", arxiv_id="2612.99102", version=1,
                request_id="req_prep", now_ms=now_ms, session_token=sess_r.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="expired"):
                sess_r.run(
                    "p", config=cfg, attempt_ids=[aid_r],
                    expected_batch_id="b_prep_rev", expected_source="api_review", expected_request_id="req_prep",
                )
        assert not spawn_log.exists()

        # 2. Consumer lease expires inside _build_explicit_codex_env from 2nd connection
        def _expire_consumer_in_prep(cfg_arg):
            with write_tx(c2):
                c2.execute(
                    "UPDATE analysis_jobs SET lease_until = ? WHERE job_id = ?",
                    (now_ms - 10, cj.job_id),
                )
            return orig_build_env(cfg_arg)

        monkeypatch.setattr(lmod, "_build_explicit_codex_env", _expire_consumer_in_prep)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as sess_c:
            amap_c = record_consumer_attempts(
                c, jobs=[cj], batch_id="b_prep_cons", now_ms=now_ms, session_token=sess_c.session_token,
            )
            with pytest.raises(PreSpawnAbortError, match="live lease"):
                sess_c.run(
                    "p", config=cfg, attempt_ids=[amap_c[cj.job_id]],
                    expected_batch_id="b_prep_cons", expected_source="consumer", expected_jobs=[cj],
                )
        assert not spawn_log.exists()
    finally:
        c2.close()
        c.close()


def test_b41_leader_exit_with_live_pipe_descendant_kills_group(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B41: Timed-out CLI or post-spawn failure kills verified process group even when leader already exited."""
    from ai.llm import CodexError, codex_session, load_codex_config, run_codex_exec
    from consumer.queue import record_review_attempt

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b41_home")
    pid_file = tmp_path / "b41_desc.pid"
    leader_cli = _write_fake_codex(
        tmp_path / "b41_codex",
        f"""
import subprocess, sys
from pathlib import Path
# Spawn descendant inheriting stdout/stderr and exit leader immediately with status 0
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path({str(pid_file)!r}).write_text(str(child.pid), encoding="utf-8")
sys.exit(0)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(leader_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()

    reap_dl_fn = lambda m: m + 1.0
    with pytest.raises(CodexError) as exc_info:
        run_codex_exec(
            "p",
            config=cfg,
            timeout=1,
            reap_deadline_fn=reap_dl_fn,
        )
    assert exc_info.value.error_class == "timeout"
    desc_pid = int(pid_file.read_text(encoding="utf-8").strip())
    # Give kernel a brief moment to reap SIGKILLed process group; descendant must be dead!
    dead = False
    for _ in range(30):
        try:
            os.kill(desc_pid, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            dead = True
            break
    assert dead is True

    # Verify abnormal post-spawn failure (on_spawn raising) also terminates the process group!
    pid_file2 = tmp_path / "b41_desc2.pid"
    slow_cli = _write_fake_codex(
        tmp_path / "b41_codex2",
        f"""
import os, sys, time
from pathlib import Path
Path({str(pid_file2)!r}).write_text(str(os.getpid()), encoding="utf-8")
time.sleep(60)
""",
    )
    monkeypatch.setenv("CODEX_CLI_PATH", str(slow_cli))

    def _fail_on_spawn():
        for _ in range(40):
            if pid_file2.exists():
                break
            time.sleep(0.05)
        raise RuntimeError("post-spawn abort")

    with pytest.raises(RuntimeError, match="post-spawn abort"):
        run_codex_exec("p", config=load_codex_config(), timeout=2, on_spawn=_fail_on_spawn)
    p2 = int(pid_file2.read_text(encoding="utf-8").strip())
    dead2 = False
    for _ in range(30):
        try:
            os.kill(p2, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            dead2 = True
            break
    assert dead2 is True

    # Ensure a subsequent session call starts cleanly with zero surviving process interference
    now_ms = 1_765_560_000_000
    ok_cli = _write_fake_codex(
        tmp_path / "b41_ok",
        """
import json, sys
from pathlib import Path
out_path = sys.argv[sys.argv.index("-o") + 1]
Path(out_path).write_text("NEXT_OK", encoding="utf-8")
print(json.dumps({"type": "turn.completed"}))
""",
    )
    monkeypatch.setenv("CODEX_CLI_PATH", str(ok_cli))
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99103', 'quick', 'en', 'req_b41_ok', ?, ?)""",
                (now_ms, now_ms + 300_000),
            )
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as s_ok:
            aid_ok = record_review_attempt(
                c, batch_id="b41_ok", arxiv_id="2612.99103", version=1,
                request_id="req_b41_ok", now_ms=now_ms, session_token=s_ok.session_token,
            )
            assert (
                s_ok.run(
                    "p", config=load_codex_config(), attempt_ids=[aid_ok],
                    expected_batch_id="b41_ok", expected_source="api_review", expected_request_id="req_b41_ok",
                )
                == "NEXT_OK"
            )
    finally:
        c.close()



def test_b30_consumer_expiry_during_and_after_launch_marker_commit_refunds(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Consumer lease expiry during launch-marker COMMIT and post-COMMIT before Popen aborts with 0 spawns and refunds jobs."""
    from contextlib import contextmanager
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError
    from consumer import consumer as cmod, queue as qmod, scheduler as smod

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_cons_post_home")
    spawn_log = tmp_path / "b30_cons_post_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_cons_post_codex",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setattr(smod, "reconcile_consumer_schedule", lambda **_kw: None)

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    now_ms = 1_765_800_000_000
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            for aid in ("2612.89001", "2612.89002"):
                c.execute(
                    """INSERT INTO papers (
                           arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                           first_seen_at, latest_version_first_seen_at, latest_version,
                           categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                       ) VALUES (?, '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                    (aid, now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
                )
                c.execute(
                    """INSERT INTO paper_versions (
                           arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                           arxiv_published_at, arxiv_updated_at, first_seen_at
                       ) VALUES (?, 1, 'T', 'A', '["Au"]', 'h', 'arxiv_api', ?, ?, ?)""",
                    (aid, now_ms, now_ms, now_ms),
                )
                c.execute(
                    """INSERT INTO analysis_jobs (
                           arxiv_id, version, analysis_profile, status, attempt_count, max_attempts, created_at
                       ) VALUES (?, 1, ?, 'PENDING', 2, 3, ?)""",
                    (aid, cfg.analysis_profile, now_ms),
                )
    finally:
        c.close()

    # Case 1: Lease expires from 2nd SQLite connection AFTER launch-marker COMMIT (before Popen)!
    _hooks: list = []
    orig_mark = qmod.mark_session_batch_launched_in_tx
    orig_wtx = lmod.write_tx

    def _mark_then_expire_lease(c_arg, *a, **kw):
        res = orig_mark(c_arg, *a, **kw)

        def _after_commit() -> None:
            wc = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
            try:
                wc.execute("BEGIN IMMEDIATE")
                wc.execute(
                    "UPDATE analysis_jobs SET lease_until = 1 WHERE arxiv_id = '2612.89001'"
                )
                wc.execute("COMMIT")
            finally:
                wc.close()

        _hooks.append(_after_commit)
        return res

    def _wtx_hook(c_arg, **kw):
        @contextmanager
        def _cm():
            with orig_wtx(c_arg, **kw) as wc:
                yield wc
            while _hooks:
                fn = _hooks.pop(0)
                fn()

        return _cm()

    monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", _mark_then_expire_lease)
    monkeypatch.setattr(lmod, "write_tx", _wtx_hook)
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        config=type(cfg)(**{**cfg.__dict__, "llm_batch_size": 1}),
        runner=None,
        account_lock_timeout=5.0,
        now_ms_fn=lambda: now_ms,
    )
    monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", orig_mark)
    monkeypatch.setattr(lmod, "write_tx", orig_wtx)
    assert rep.batches_run == 0
    assert rep.jobs_failed == 0
    assert not spawn_log.exists()

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        r1 = c.execute(
            "SELECT status, attempt_count, max_attempts FROM analysis_jobs WHERE arxiv_id='2612.89001'"
        ).fetchone()
        assert (r1["status"], r1["attempt_count"], r1["max_attempts"]) in (("PENDING", 2, 3), ("RETRY_WAIT", 2, 3))
    finally:
        c.close()

    # Case 2: Wall clock expires during marker COMMIT lock wait (on :memory: session too, B33 clamping check)
    mem_c = sqlite3.connect(":memory:", isolation_level=None)
    from storage.db import configure_connection
    from storage.schema import TARGET_SCHEMA_VERSION, TARGET_TABLES
    configure_connection(mem_c)
    for spec in TARGET_TABLES:
        mem_c.execute(spec.create_sql)
        for idx_sql in spec.indexes_sql:
            mem_c.execute(idx_sql)
    mem_c.execute(
        "INSERT INTO schema_meta (key, value) VALUES ('target_schema_version', ?)",
        (TARGET_SCHEMA_VERSION,),
    )
    mem_c.execute(
        """INSERT INTO papers (
               arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
               first_seen_at, latest_version_first_seen_at, latest_version,
               categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
           ) VALUES ('2612.89099', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
        (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
    )
    mem_c.execute(
        """INSERT INTO paper_versions (
               arxiv_id, version, title, summary, authors_json, content_hash, content_source,
               arxiv_published_at, arxiv_updated_at, first_seen_at
           ) VALUES ('2612.89099', 1, 'T', 'A', '["Au"]', 'h', 'arxiv_api', ?, ?, ?)""",
        (now_ms, now_ms, now_ms),
    )
    mem_c.execute(
        """INSERT INTO analysis_jobs (
               arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
               worker_id, lease_token, lease_until, run_id, created_at
           ) VALUES ('2612.89099', 1, 'default', 'PROCESSING', 1, 3, 'w', 1, ?, 'r_mem', ?)""",
        (now_ms + 60_000, now_ms),
    )
    jid_mem = int(mem_c.execute("SELECT last_insert_rowid()").fetchone()[0])
    from consumer.queue import ClaimedJob, record_consumer_attempts
    cj_mem = ClaimedJob(
        job_id=jid_mem,
        arxiv_id="2612.89099",
        version=1,
        analysis_profile="default",
        attempt_count=1,
        max_attempts=3,
        lease_token=1,
        lease_until=now_ms + 60_000,
        worker_id="w",
        run_id="r_mem",
        created_at=now_ms,
    )
    base_mono = time.monotonic()
    mono_clock = {"t": base_mono}
    busy_history: list[int] = []
    orig_apply_busy = lmod.apply_busy_timeout

    def _spy_apply_busy(conn_a, dl, *, cap_ms=None, mono_fn=time.monotonic):
        ret = orig_apply_busy(conn_a, dl, cap_ms=cap_ms, mono_fn=lambda: mono_clock["t"])
        if ret is not None and dl is not None:
            busy_history.append(int(ret))
            if len(busy_history) == 1:
                mono_clock["t"] = base_mono + 0.08  # Shrink remaining budget after first clamped query!
        return ret

    monkeypatch.setattr(lmod, "apply_busy_timeout", _spy_apply_busy)
    with lmod.codex_session(mem_c, store_dir=store_dir, now_ms_fn=lambda: now_ms) as smem:
        amem = record_consumer_attempts(mem_c, jobs=[cj_mem], batch_id="b_mem_clamp", now_ms=now_ms, session_token=smem.session_token)
        orig_mark_mem = qmod.mark_session_batch_launched_in_tx

        def _expire_mono_mem(*a, **kw):
            time.sleep(0.15)
            return orig_mark_mem(*a, **kw)

        monkeypatch.setattr(qmod, "mark_session_batch_launched_in_tx", _expire_mono_mem)
        with pytest.raises(PreSpawnAbortError):
            smem.run(
                "p",
                config=load_codex_config(),
                attempt_ids=[amem[jid_mem]],
                expected_batch_id="b_mem_clamp",
                expected_source="consumer",
                expected_jobs=[cj_mem],
                pre_spawn_deadline_mono=base_mono + 0.12,
            )
    mem_c.close()
    assert len(busy_history) >= 2 and busy_history[0] >= 100 and busy_history[-1] <= 45
    assert not spawn_log.exists()


def test_b30_post_commit_ro_query_and_post_close_wall_clock_expiry(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B30: Wall-clock expiry during 2nd RO ownership query or right after ro_conn.close() aborts before spawn and refunds Consumer attempts."""
    import ai.llm as lmod
    from ai.llm import PreSpawnAbortError, codex_session, load_codex_config
    from consumer.config import load_consumer_config
    from consumer.queue import (
        ClaimedJob,
        abort_unlaunched_attempts_and_release_jobs,
        record_consumer_attempts,
        record_review_attempt,
    )

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    codex_home = _setup_codex_home(tmp_path / "b30_ro_post_home")
    spawn_log = tmp_path / "b30_ro_post_spawns.txt"
    fake_cli = _write_fake_codex(
        tmp_path / "b30_ro_post_codex",
        f"""
from pathlib import Path
with Path({str(spawn_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write("spawn\\n")
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    cfg = load_codex_config()
    prof = load_consumer_config(focus_path=isolated_env["focus_file"]).analysis_profile
    now_ms = 1_765_560_000_000
    orig_connect = lmod.sqlite3.connect

    class _RoHookConn:
        def __init__(self, inner, *, on_owner_query=None, on_close=None):
            self._inner = inner
            self._on_owner_query = on_owner_query
            self._on_close = on_close

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def __setattr__(self, name, value):
            if name in ("_inner", "_on_owner_query", "_on_close"):
                object.__setattr__(self, name, value)
            else:
                setattr(self._inner, name, value)

        def execute(self, sql, params=()):
            res = self._inner.execute(sql, params)
            if self._on_owner_query is not None and (
                "FROM analysis_jobs" in sql or "FROM review_inflight" in sql
            ):
                self._on_owner_query()
            return res

        def close(self):
            try:
                return self._inner.close()
            finally:
                if self._on_close is not None:
                    self._on_close()

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url, created_at, updated_at
                   ) VALUES ('2612.99201', '2026-12-08', ?, ?, ?, ?, 1, '["cs.AI"]', 'cs.AI', 'a', 'b', ?, ?)""",
                (now_ms, now_ms, now_ms, now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash, content_source,
                       arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES ('2612.99201', 1, 'T1', 'S1', '["A"]', 'h1', 'arxiv_api', ?, ?, ?)""",
                (now_ms, now_ms, now_ms),
            )
            c.execute(
                """INSERT INTO review_inflight (user, arxiv_id, mode, lang, request_id, started_at, expires_at)
                   VALUES ('u', '2612.99201', 'normal', 'en', 'req_ro_post', ?, ?)""",
                (now_ms, now_ms + 30_000),
            )
            c.execute(
                """INSERT INTO analysis_jobs (
                       arxiv_id, version, analysis_profile, status, attempt_count, max_attempts,
                       worker_id, lease_token, lease_until, run_id, created_at
                   ) VALUES ('2612.99201', 1, ?, 'PROCESSING', 1, 3, 'w_ro_post', 9, ?, 'run_ro_post', ?)""",
                (prof, now_ms + 30_000, now_ms),
            )
            j_row = c.execute("SELECT * FROM analysis_jobs WHERE run_id='run_ro_post'").fetchone()

        def _load_cj() -> ClaimedJob:
            jr = c.execute("SELECT * FROM analysis_jobs WHERE job_id=?", (int(j_row["job_id"]),)).fetchone()
            return ClaimedJob(
                **{
                    k: jr[k]
                    for k in (
                        "job_id",
                        "arxiv_id",
                        "version",
                        "analysis_profile",
                        "attempt_count",
                        "max_attempts",
                        "lease_token",
                        "lease_until",
                        "worker_id",
                        "run_id",
                        "created_at",
                    )
                }
            )

        for phase in ("during_second_ro_query", "after_ro_close"):
            clock = {"now": now_ms}
            ro_calls = {"n": 0}

            def _hooked_connect(target, *a, **kw):
                raw_conn = orig_connect(target, *a, **kw)
                if isinstance(target, str) and "mode=ro" in target:
                    ro_calls["n"] += 1
                    if ro_calls["n"] == 2:
                        if phase == "during_second_ro_query":
                            return _RoHookConn(
                                raw_conn,
                                on_owner_query=lambda: clock.__setitem__("now", now_ms + 31_000),
                            )
                        return _RoHookConn(
                            raw_conn,
                            on_close=lambda: clock.__setitem__("now", now_ms + 31_000),
                        )
                return raw_conn

            monkeypatch.setattr(lmod.sqlite3, "connect", _hooked_connect)

            # 1. Review reservation expiry
            ro_calls["n"] = 0
            clock["now"] = now_ms
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: clock["now"]) as sess_r:
                aid_r = record_review_attempt(
                    c,
                    batch_id=f"b_ro_rev_{phase}",
                    arxiv_id="2612.99201",
                    version=1,
                    request_id="req_ro_post",
                    now_ms=now_ms,
                    session_token=sess_r.session_token,
                )
                with pytest.raises(PreSpawnAbortError) as exc_r:
                    sess_r.run(
                        "p",
                        config=cfg,
                        attempt_ids=[aid_r],
                        expected_batch_id=f"b_ro_rev_{phase}",
                        expected_source="api_review",
                        expected_request_id="req_ro_post",
                    )
                assert exc_r.value.error_class == "pre_launch_fence"

            # 2. Consumer lease expiry + clean attempt refund
            with write_tx(c):
                c.execute(
                    """UPDATE analysis_jobs
                       SET status='PROCESSING', attempt_count=1, worker_id='w_ro_post',
                           lease_token=9, lease_until=?, run_id='run_ro_post'
                       WHERE job_id=?""",
                    (now_ms + 30_000, int(j_row["job_id"])),
                )
            cj = _load_cj()
            ro_calls["n"] = 0
            clock["now"] = now_ms
            with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: clock["now"]) as sess_c:
                amap_c = record_consumer_attempts(
                    c,
                    jobs=[cj],
                    batch_id=f"b_ro_cons_{phase}",
                    now_ms=now_ms,
                    session_token=sess_c.session_token,
                )
                with pytest.raises(PreSpawnAbortError) as exc_c:
                    sess_c.run(
                        "p",
                        config=cfg,
                        attempt_ids=[amap_c[cj.job_id]],
                        expected_batch_id=f"b_ro_cons_{phase}",
                        expected_source="consumer",
                        expected_jobs=[cj],
                    )
                assert exc_c.value.error_class == "pre_launch_fence"
                abort_unlaunched_attempts_and_release_jobs(
                    c,
                    attempt_ids=[amap_c[cj.job_id]],
                    jobs=[cj],
                    error_class=exc_c.value.error_class,
                    reason=str(exc_c.value),
                    now_ms=now_ms + 31_000,
                    store_dir=store_dir,
                    batch_id=f"b_ro_cons_{phase}",
                    attempt_map=amap_c,
                )
            jr_after = c.execute(
                "SELECT status, attempt_count, worker_id FROM analysis_jobs WHERE job_id=?",
                (cj.job_id,),
            ).fetchone()
            assert jr_after["status"] == "PENDING"
            assert int(jr_after["attempt_count"]) == 0
            assert jr_after["worker_id"] is None

        # Also verify owner_expired_fn directly inside _check_spawn_gates("pre_spawn")
        # right after _verify_owner_post_commit returns before spawn_session_process.
        monkeypatch.setattr(lmod.sqlite3, "connect", orig_connect)
        with write_tx(c):
            c.execute(
                """UPDATE analysis_jobs
                   SET status='PROCESSING', attempt_count=1, worker_id='w_ro_post',
                       lease_token=10, lease_until=?, run_id='run_ro_post'
                   WHERE job_id=?""",
                (now_ms + 30_000, int(j_row["job_id"])),
            )
        cj_gate = _load_cj()
        gate_clock = {"now": now_ms}
        orig_run_exec = lmod.run_codex_exec

        def _advancing_run_exec(*a, **kw):
            orig_verify = kw["pre_spawn_verify_fn"]

            def _wrapped_verify():
                orig_verify()
                gate_clock["now"] = now_ms + 35_000

            kw["pre_spawn_verify_fn"] = _wrapped_verify
            return orig_run_exec(*a, **kw)

        monkeypatch.setattr(lmod, "run_codex_exec", _advancing_run_exec)
        with codex_session(c, store_dir=store_dir, now_ms_fn=lambda: gate_clock["now"]) as sess_g:
            amap_g = record_consumer_attempts(
                c,
                jobs=[cj_gate],
                batch_id="b_ro_gate",
                now_ms=now_ms,
                session_token=sess_g.session_token,
            )
            with pytest.raises(PreSpawnAbortError) as exc_g:
                sess_g.run(
                    "p",
                    config=cfg,
                    attempt_ids=[amap_g[cj_gate.job_id]],
                    expected_batch_id="b_ro_gate",
                    expected_source="consumer",
                    expected_jobs=[cj_gate],
                )
            assert exc_g.value.error_class == "pre_launch_fence"
            abort_unlaunched_attempts_and_release_jobs(
                c,
                attempt_ids=[amap_g[cj_gate.job_id]],
                jobs=[cj_gate],
                error_class=exc_g.value.error_class,
                reason=str(exc_g.value),
                now_ms=now_ms + 35_000,
                store_dir=store_dir,
                batch_id="b_ro_gate",
                attempt_map=amap_g,
            )
        jr_gate = c.execute(
            "SELECT status, attempt_count FROM analysis_jobs WHERE job_id=?",
            (cj_gate.job_id,),
        ).fetchone()
        assert jr_gate["status"] == "PENDING" and int(jr_gate["attempt_count"]) == 0
        assert not spawn_log.exists()
    finally:
        c.close()


def test_b36_consumer_handoff_wait_bounded_by_lock_timeout(
    isolated_env: dict[str, Path],
) -> None:
    """B36: a consumer-style session with only lock_timeout must not wait forever on a held handoff flock."""
    from ai.llm import codex_session
    from storage.locks import (
        LockAcquisitionError,
        acquire_handoff_lock_fd,
        release_handoff_lock_fd,
    )

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    c = conn(db_path=db_path, store_dir=store_dir)
    handoff_fd = acquire_handoff_lock_fd("account-handoff", store_dir=store_dir)
    try:
        started = time.monotonic()
        with pytest.raises(LockAcquisitionError):
            with codex_session(c, store_dir=store_dir, lock_timeout=0.2):
                pass
        assert time.monotonic() - started < 5.0
    finally:
        release_handoff_lock_fd(handoff_fd)
        c.close()


def test_b36_thread_start_failure_releases_handoff_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: a failed worker start must not leave account-handoff.lock held."""
    from storage import locks

    store_dir = tmp_path / "store"
    store_dir.mkdir(mode=0o700)
    handoff_fd = locks.acquire_handoff_lock_fd("account-handoff", store_dir=store_dir)

    def _fail_start(self: object) -> None:
        raise RuntimeError("thread start failed")

    monkeypatch.setattr(locks.threading.Thread, "start", _fail_start)
    with pytest.raises(RuntimeError, match="thread start failed"):
        locks.write_confined_file(
            store_dir,
            "llm_responses",
            "response.txt",
            b"payload",
            deadline_mono=time.monotonic() + 5.0,
            handoff_lock_fd=handoff_fd,
        )
    probe_fd = locks.acquire_handoff_lock_fd(
        "account-handoff",
        store_dir=store_dir,
        deadline_mono=time.monotonic() + 1.0,
    )
    locks.release_handoff_lock_fd(probe_fd)


def test_run_codex_exec_cleanup_failure_does_not_mask_result_or_typed_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B36: post-exit temp cleanup must never replace a successful result or a typed account error."""
    codex_home = _setup_codex_home(tmp_path / "cleanup_home")
    mode_file = tmp_path / "cleanup_mode.txt"
    out_log = tmp_path / "cleanup_out_path.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "cleanup_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
mode = Path({str(mode_file)!r}).read_text(encoding="utf-8").strip()
if mode == "ok":
    out_path = args[args.index("-o") + 1]
    Path({str(out_log)!r}).write_text(out_path, encoding="utf-8")
    Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
    print(json.dumps({{"type": "turn.completed"}}))
    sys.exit(0)
print(json.dumps({{"type": "error", "message": "exceeded retry limit, last status: 429 Too Many Requests"}}))
sys.exit(1)
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    import threading

    real_start = threading.Thread.start

    def _fail_cleanup_start(self: threading.Thread) -> None:
        if self.name == "codex-out-unlink" or self.name.startswith(
            "bounded-io-unlink"
        ):
            raise RuntimeError("thread start failed")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", _fail_cleanup_start)

    mode_file.write_text("ok", encoding="utf-8")
    text = run_codex_exec(
        "p", post_call_deadline_fn=lambda: time.monotonic() + 5.0
    )
    assert text == "VALID_TEXT"
    out_path = Path(out_log.read_text(encoding="utf-8"))
    assert out_path.exists()
    out_path.unlink()

    text = run_codex_exec("p")
    assert text == "VALID_TEXT"
    out_path = Path(out_log.read_text(encoding="utf-8"))
    assert not out_path.exists()

    mode_file.write_text("429", encoding="utf-8")
    with pytest.raises(CodexError) as exc_info:
        run_codex_exec(
            "p", post_call_deadline_fn=lambda: time.monotonic() + 0.01
        )
    assert exc_info.value.error_class == "rate_limited"


def test_codex_cleanup_start_failure_respects_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_home = _setup_codex_home(tmp_path / "cleanup_deadline_home")
    out_log = tmp_path / "cleanup_deadline_out_path.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "cleanup_deadline_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path({str(out_log)!r}).write_text(out_path, encoding="utf-8")
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    import threading

    real_start = threading.Thread.start

    def _fail_cleanup_start(self: threading.Thread) -> None:
        if self.name == "codex-out-unlink" or self.name.startswith(
            "bounded-io-unlink"
        ):
            raise RuntimeError("thread start failed")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", _fail_cleanup_start)

    real_unlink = os.unlink

    def _slow_unlink(path: object, *args: object, **kwargs: object) -> None:
        if "codex-out-" in str(path):
            time.sleep(1.5)
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _slow_unlink)

    started = time.monotonic()
    text = run_codex_exec(
        "p", post_call_deadline_fn=lambda: time.monotonic() + 0.4
    )
    elapsed = time.monotonic() - started
    out_path = Path(out_log.read_text(encoding="utf-8"))
    try:
        assert text == "VALID_TEXT"
        assert elapsed < 1.0
        assert out_path.exists()
    finally:
        if out_path.exists():
            real_unlink(out_path)


def test_codex_output_preparation_bounded_by_pre_spawn_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    import ai.llm as llm_mod
    from ai.llm import PreSpawnAbortError

    codex_home = _setup_codex_home(tmp_path / "prep_deadline_home")
    marker = tmp_path / "prep_spawned.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "prep_deadline_codex",
        f"""
import json, sys
from pathlib import Path
Path({str(marker)!r}).write_text("spawned", encoding="utf-8")
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    store_dir = tmp_path / "prep_store"
    store_dir.mkdir(mode=0o700)

    real_open = llm_mod.open_confined_private_subdir

    @contextmanager
    def _slow_open(*args: object, **kwargs: object):
        time.sleep(0.5)
        with real_open(*args, **kwargs) as value:
            yield value

    monkeypatch.setattr(llm_mod, "open_confined_private_subdir", _slow_open)
    started = time.monotonic()
    with pytest.raises(PreSpawnAbortError) as exc_info:
        run_codex_exec(
            "p",
            store_dir=store_dir,
            pre_spawn_deadline_mono=time.monotonic() + 0.05,
        )
    elapsed = time.monotonic() - started
    assert elapsed < 0.45
    assert exc_info.value.error_class in ("codex_busy", "runtime_budget_exceeded")
    assert not marker.exists()


def test_codex_pre_spawn_abort_cleanup_uses_pre_spawn_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ai.llm import PreSpawnAbortError

    codex_home = _setup_codex_home(tmp_path / "abort_cleanup_home")
    marker = tmp_path / "abort_spawned.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "abort_cleanup_codex",
        f"""
import json, sys
from pathlib import Path
Path({str(marker)!r}).write_text("spawned", encoding="utf-8")
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    store_dir = tmp_path / "abort_store"
    store_dir.mkdir(mode=0o700)

    real_unlink = os.unlink

    def _slow_unlink(path: object, *args: object, **kwargs: object) -> None:
        if "codex-out-" in str(path):
            time.sleep(1.5)
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _slow_unlink)

    def _abort() -> None:
        raise PreSpawnAbortError("pre-spawn expired", error_class="codex_busy")

    started = time.monotonic()
    with pytest.raises(PreSpawnAbortError):
        run_codex_exec(
            "p",
            store_dir=store_dir,
            pre_spawn_deadline_mono=time.monotonic() + 0.2,
            post_call_deadline_fn=lambda: time.monotonic() + 10.0,
            pre_spawn_commit_fn=_abort,
        )
    elapsed = time.monotonic() - started
    assert elapsed < 0.8
    assert not marker.exists()


def test_codex_output_tempdir_uses_explicit_store_over_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ai.llm import _codex_output_tempdir

    explicit = tmp_path / "explicit_store"
    explicit.mkdir(mode=0o700)
    env_store = tmp_path / "env_store"
    env_store.mkdir(mode=0o700)
    monkeypatch.setenv("ARXIV_STORE_DIR", str(env_store))
    expected = (explicit / "llm_responses").resolve()
    assert _codex_output_tempdir(explicit) == expected
    monkeypatch.delenv("ARXIV_STORE_DIR", raising=False)
    assert _codex_output_tempdir(explicit) == expected


def test_abandoned_codex_output_is_in_store_and_collected_by_retention(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as ret_mod

    store_dir = isolated_env["store_dir"]
    env_store = tmp_path / "env_store"
    env_store.mkdir(mode=0o700)
    monkeypatch.setenv("ARXIV_STORE_DIR", str(env_store))
    initialize_database(
        db_path=isolated_env["db_path"], store_dir=store_dir
    )
    codex_home = _setup_codex_home(tmp_path / "abandoned_home")
    out_log = tmp_path / "abandoned_out_path.txt"
    fake_bin = _write_fake_codex(
        tmp_path / "abandoned_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path({str(out_log)!r}).write_text(out_path, encoding="utf-8")
Path(out_path).write_text("VALID_TEXT", encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    import threading

    real_start = threading.Thread.start

    def _fail_cleanup_start(self: threading.Thread) -> None:
        if self.name == "codex-out-unlink" or self.name.startswith(
            "bounded-io-unlink"
        ):
            raise RuntimeError("thread start failed")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", _fail_cleanup_start)

    text = run_codex_exec(
        "p",
        store_dir=store_dir,
        post_call_deadline_fn=lambda: time.monotonic() + 0.4,
    )
    out_path = Path(out_log.read_text(encoding="utf-8"))
    try:
        assert text == "VALID_TEXT"
        assert out_path.parent.resolve() == (
            store_dir / "llm_responses"
        ).resolve()
        assert out_path.parent.resolve() != (
            env_store / "llm_responses"
        ).resolve()
        assert out_path.exists()
        old = time.time() - 61 * 86400
        os.utime(out_path, (old, old))
        c = conn(db_path=isolated_env["db_path"], store_dir=store_dir)
        try:
            removed = ret_mod._purge_orphan_responses(
                c,
                store_dir.resolve(),
                now_ms=int(time.time() * 1000),
                retention_days=60,
            )
        finally:
            c.close()
        assert removed == 1
        assert not out_path.exists()
    finally:
        if out_path.exists():
            out_path.unlink()


def test_consumer_default_runner_bounds_output_read_with_runtime_deadline(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    profile = get_analysis_profile(isolated_env["focus_file"])

    codex_home = _setup_codex_home(tmp_path / "consumer_deadline_home")
    markers = _make_item_block(1)
    fake_cli = _write_fake_codex(
        tmp_path / "consumer_deadline_codex",
        f"""
import json, sys
from pathlib import Path
args = sys.argv[1:]
out_path = args[args.index("-o") + 1]
Path(out_path).write_text({markers!r}, encoding="utf-8")
print(json.dumps({{"type": "turn.completed"}}))
""",
    )
    monkeypatch.setenv("LLM_PROVIDER", "codex")
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_cli))
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    monkeypatch.setenv("CODEX_MODEL", "gpt-6-luna")
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")
    monkeypatch.setenv("LLM_CALL_TIMEOUT", "1")

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        _seed_paper_row(c, "2612.94001", profile=profile)
    finally:
        c.close()

    cfg = load_consumer_config(focus_path=isolated_env["focus_file"])
    cfg = type(cfg)(**{**cfg.__dict__, "max_runtime_seconds": 10})

    real_read_text = Path.read_text

    def _slow_read_text(self: Path, *args: object, **kwargs: object) -> str:
        if self.name.startswith("codex-out-"):
            time.sleep(6)
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", _slow_read_text)
    started = time.monotonic()
    rep = run_consumer_once(
        db_path=db_path,
        store_dir=store_dir,
        focus_path=isolated_env["focus_file"],
        config=cfg,
    )
    elapsed = time.monotonic() - started
    assert elapsed < 6.0
    assert rep.jobs_succeeded == 0
    assert rep.jobs_failed + rep.jobs_retried >= 1



def test_persist_raw_llm_response_bounded_by_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ai.llm import persist_raw_llm_response
    import storage.locks as locks

    real_fsync = locks.os.fsync

    def _slow_fsync(fd: int) -> None:
        time.sleep(5)
        real_fsync(fd)

    monkeypatch.setattr(locks.os, "fsync", _slow_fsync)
    started = time.monotonic()
    with pytest.raises(locks.BoundedIOTimeoutError):
        persist_raw_llm_response(
            tmp_path,
            key_prefix="archive",
            raw_text="payload",
            deadline_mono=time.monotonic() + 0.2,
        )
    assert time.monotonic() - started < 2.0


def test_consumer_post_call_budget_starts_at_spawn() -> None:
    from types import SimpleNamespace

    from consumer.consumer import _make_default_codex_runner
    from consumer.queue import ClaimedJob

    clock = {"now": 0.0}
    observed: dict[str, float] = {}

    class FakeSession:
        is_active = True

        def run(self, prompt: str, **kwargs: object) -> str:
            clock["now"] = 1.6
            on_spawn = kwargs["on_spawn"]
            deadline_fn = kwargs["post_call_deadline_fn"]
            assert callable(on_spawn)
            assert callable(deadline_fn)
            on_spawn()
            observed["deadline"] = deadline_fn()
            return _make_item_block(0)

    job = ClaimedJob(
        job_id=1,
        arxiv_id="2612.12345",
        version=1,
        analysis_profile="profile",
        attempt_count=1,
        max_attempts=3,
        lease_token=1,
        lease_until=10_000_000,
        worker_id="worker",
        run_id="run",
        created_at=1,
    )
    conn = sqlite3.connect(":memory:")
    try:
        runner = _make_default_codex_runner(
            conn,
            codex_cfg=SimpleNamespace(timeout_seconds=1),
            focus_text="Focus",
            focus_hash="focus-hash",
            prompt_version="prompt-v",
            prepared_by_job_id={job.job_id: ("Title", "Summary", "input-hash")},
            runtime_mono_fn=lambda: clock["now"],
        )
        runner.bind_attempt_context(
            session=FakeSession(),
            batch_id="batch",
            attempt_ids=[1],
            mono_fn=lambda: clock["now"],
        )
        outputs = runner([job], None)
    finally:
        conn.close()

    assert len(outputs) == 1
    assert observed["deadline"] == pytest.approx(3.6)
    assert observed["deadline"] - 2.32 > 0.9
