"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._llm_and_backfill_shared import *  # noqa: F401,F403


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

    excluded_none = valid_one.replace(
        "@@DECISION@@ INCLUDE", "@@DECISION@@ EXCLUDE"
    ).replace("@@CONTENT@@ TRAINING", "@@CONTENT@@ NONE")
    excluded_parsed = parse_analysis_markers(excluded_none, expected_count=1)
    assert excluded_parsed[0].decision == "EXCLUDE"
    assert excluded_parsed[0].content_tags == []
    with pytest.raises(MarkerParseError, match="exactly one"):
        parse_analysis_markers(
            excluded_none.replace("@@DECISION@@ EXCLUDE", "@@DECISION@@ INCLUDE"),
            expected_count=1,
        )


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
