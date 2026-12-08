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
from consumer.consumer import JobSuccessOutput, main as consumer_main, run_consumer_once
from producer.enqueue_profile_backfill import BackfillError, enqueue_profile_backfill
from publisher.publisher import format_jsonl_record
from storage.config import ConfigError, get_analysis_profile
from storage.db import conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database


def _make_item_block(idx: int, *, performance: str = "1.8x throughput over baseline") -> str:
    return (
        f"@@ITEM {idx}@@\n"
        "@@RELEVANCE@@ 8\n"
        "@@DECISION@@ INCLUDE\n"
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


def test_codex_config_validation_and_startup_profile(
    isolated_env: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_home = tmp_path / "codex_home"
    codex_home.mkdir()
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

    # Rejects non-codex provider, missing CLI, non-exec CLI, missing CODEX_HOME, non-max effort, bad timeout
    monkeypatch.setenv("LLM_PROVIDER", "claude")
    with pytest.raises(CodexConfigError, match="LLM_PROVIDER"):
        load_codex_config()
    monkeypatch.setenv("LLM_PROVIDER", "codex")

    monkeypatch.delenv("CODEX_CLI_PATH", raising=False)
    with pytest.raises(CodexConfigError, match="CODEX_CLI_PATH"):
        load_codex_config()
    non_exec = tmp_path / "non_exec"
    non_exec.write_text("x", encoding="utf-8")
    os.chmod(non_exec, stat.S_IRUSR)
    monkeypatch.setenv("CODEX_CLI_PATH", str(non_exec))
    with pytest.raises(CodexConfigError, match="executable"):
        load_codex_config()
    monkeypatch.setenv("CODEX_CLI_PATH", str(fake_bin))

    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "missing_home"))
    with pytest.raises(CodexConfigError, match="CODEX_HOME"):
        load_codex_config()
    monkeypatch.setenv("CODEX_HOME", str(codex_home))

    monkeypatch.setenv("CODEX_REASONING_EFFORT", "medium")
    with pytest.raises(CodexConfigError, match="CODEX_REASONING_EFFORT"):
        load_codex_config()
    monkeypatch.setenv("CODEX_REASONING_EFFORT", "max")

    monkeypatch.setenv("LLM_CALL_TIMEOUT", "0")
    with pytest.raises(CodexConfigError, match="LLM_CALL_TIMEOUT"):
        load_codex_config()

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

    with pytest.raises(MarkerParseError, match="Unknown marker"):
        parse_analysis_markers(valid_one + "@@EXTRA@@ junk\n", expected_count=1)


def test_run_codex_exec_zero_retries_no_rc_nonzero_text_and_structured_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    codex_home = tmp_path / "codex_home"
    codex_home.mkdir()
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
assert os.environ.get("CODEX_HOME") == {str(codex_home)!r}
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
    ):
        mode_file.write_text(mode_name, encoding="utf-8")
        with pytest.raises(CodexError) as exc_info:
            run_codex_exec("p", item_count=item_cnt)
        assert exc_info.value.error_class == exp_cls
        assert exc_info.value.account_level is exp_acct
        assert exc_info.value.pre_send is exp_presend

    # Timeout kills session process group and raises timeout error
    mode_file.write_text("timeout", encoding="utf-8")
    t0 = time.monotonic()
    with pytest.raises(CodexError) as exc_to:
        run_codex_exec("p", timeout=1)
    assert exc_to.value.error_class == "timeout"
    assert time.monotonic() - t0 < 4.0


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

    codex_home = tmp_path / "codex_home"
    codex_home.mkdir()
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
        assert c.execute("SELECT outcome FROM llm_attempts WHERE arxiv_id='2612.90001'").fetchone()[0] == "success"
        res = c.execute("SELECT decision, relevance, payload_json FROM analysis_results WHERE arxiv_id='2612.90001'").fetchone()
        assert res["decision"] == "INCLUDE" and res["relevance"] == 8
        assert json.loads(res["payload_json"])["tldr"] == "Paper 0 improves checkpoint recovery."
        assert c.execute("SELECT COUNT(*) FROM publisher_dirty_dates WHERE paper_date='2026-12-08'").fetchone()[0] == 1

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
