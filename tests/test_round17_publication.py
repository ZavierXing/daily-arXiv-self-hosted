"""Round 17 failed-cutover retry provenance and helper target validation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher import plaintext_manifest as plaintext_manifest_module
from publisher.cutover import cutover_to_digest
from publisher.delivery import DeliveryError, read_object_bytes
from publisher.manifest import parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from quality.publication_state import (
    MEMBERSHIP_STAGED_KEY,
    load_evidence_dirty_tokens,
    load_membership_map,
)
from storage.db import write_tx
from tests.test_round12_publication import (
    DATE,
    NOW,
    _add_analysis,
    _dirty_rows,
    _init_store,
    _seed_version,
    _write_manifest,
)
from tests.test_round13_publication import _policy


def _make_env(root: Path) -> dict[str, Path]:
    env = {
        "root": root,
        "store_dir": root / "var",
        "data_dir": root / "data",
        "assets_dir": root / "assets",
    }
    env["db_path"] = env["store_dir"] / "store.sqlite3"
    for key in ("store_dir", "data_dir", "assets_dir"):
        env[key].mkdir(parents=True, exist_ok=True)
    return env


def _preserved_summary(arxiv_id: str) -> bytes:
    row = {
        "id": f"{arxiv_id}v1",
        "version": 1,
        "title": "Preserved Summary",
        "summary": "Preserved body",
        "authors": ["A"],
        "categories": ["cs.LG"],
        "primary_category": "cs.LG",
    }
    return (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")


def _chinese_snapshot(arxiv_id: str) -> bytes:
    row = {
        "id": f"{arxiv_id}v1",
        "title": "保留摘要",
        "summary": "中文内容",
    }
    return (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")


def _setup_preserved_cutover(
    env: dict[str, Path],
) -> tuple[Any, bytes, bytes, str, str]:
    c = _init_store(env)
    policy = _policy()
    aid = "2612.29001"
    _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
    _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
    rebuild_all_from_db(
        c,
        store_dir=env["store_dir"],
        data_dir=env["data_dir"],
        assets_dir=env["assets_dir"],
        current_profile="prof_curr",
        legacy_profiles=["legacy_import_v1"],
        now_ms=NOW + 100,
        policy=policy,
    )
    en_name = f"{DATE}_AI_enhanced_English.jsonl"
    zh_name = f"{DATE}_AI_enhanced_Chinese.jsonl"
    preserved_bytes = _preserved_summary(aid)
    zh_bytes = _chinese_snapshot(aid)
    (env["data_dir"] / zh_name).write_bytes(zh_bytes)
    (env["data_dir"] / en_name).write_bytes(preserved_bytes)
    assert plaintext_manifest_module.update_plaintext_manifest(
        env["assets_dir"] / "file-list.txt",
        store_dir=env["store_dir"],
        payload=f"{en_name}\n{zh_name}\n".encode("utf-8"),
    )
    clean = drain_dirty_from_db(
        c,
        store_dir=env["store_dir"],
        data_dir=env["data_dir"],
        assets_dir=env["assets_dir"],
        current_profile="prof_curr",
        legacy_profiles=["legacy_import_v1"],
        now_ms=NOW + 200,
        policy=policy,
    )
    assert clean.dates_written == []
    return c, preserved_bytes, zh_bytes, en_name, zh_name


def _cutover(env: dict[str, Path], c: Any, now_ms: int) -> Any:
    return cutover_to_digest(
        c,
        store_dir=env["store_dir"],
        data_dir=env["data_dir"],
        assets_dir=env["assets_dir"],
        current_profile="prof_curr",
        legacy_profiles=["legacy_import_v1"],
        now_ms=now_ms,
        policy=_policy(),
    )


def _publication_signature(
    env: dict[str, Path], c: Any
) -> tuple[bytes, dict[str, Any], dict[str, bytes], tuple[Any, ...], dict[str, int], Any]:
    manifest_bytes = (env["assets_dir"] / "file-list.txt").read_bytes()
    manifest = parse_digest_manifest(manifest_bytes)
    objects: dict[str, bytes] = {}
    for date_entry in manifest["dates"].values():
        for summary in date_entry["summaries"].values():
            digest = summary["digest"]
            objects[digest] = read_object_bytes(env["data_dir"], digest)
        if "evidence_digest" in date_entry:
            digest = date_entry["evidence_digest"]
            objects[digest] = read_object_bytes(env["data_dir"], digest)
    return (
        manifest_bytes,
        manifest,
        objects,
        tuple(_dirty_rows(c)),
        load_evidence_dirty_tokens(c),
        (
            load_membership_map(c),
            load_membership_map(c, MEMBERSHIP_STAGED_KEY),
        ),
    )


def test_task7b8b_retry_after_pre_swap_failure_matches_uninterrupted_control(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    control_env = _make_env(tmp_path / "control")
    retry_env = _make_env(tmp_path / "retry")
    control_c, preserved, zh_bytes, en_name, zh_name = _setup_preserved_cutover(
        control_env
    )
    retry_c, retry_preserved, retry_zh, retry_en, retry_zh_name = (
        _setup_preserved_cutover(retry_env)
    )
    try:
        assert retry_preserved == preserved and retry_zh == zh_bytes
        _cutover(control_env, control_c, NOW + 300)
        control_sig = _publication_signature(control_env, control_c)

        original_install = publisher_module.install_object
        calls = {"n": 0}

        def failing_install(data_dir: Any, payload: bytes) -> str:
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("injected object install failure")
            return original_install(data_dir, payload)

        monkeypatch.setattr(
            publisher_module, "install_object", failing_install
        )
        with pytest.raises(OSError, match="injected object install failure"):
            _cutover(retry_env, retry_c, NOW + 300)
        monkeypatch.setattr(publisher_module, "install_object", original_install)
        _cutover(retry_env, retry_c, NOW + 300)
        retry_sig = _publication_signature(retry_env, retry_c)

        assert retry_sig[0] == control_sig[0]
        assert retry_sig[1] == control_sig[1]
        assert retry_sig[2] == control_sig[2]
        assert retry_sig[3] == control_sig[3] == ()
        assert retry_sig[4] == control_sig[4] == {}
        assert retry_sig[5] == control_sig[5]

        manifest = retry_sig[1]
        entry = manifest["dates"][DATE]
        assert entry["summaries"]["English"]["provenance"] == "preserved_snapshot"
        assert entry["summaries"]["Chinese"]["provenance"] == "preserved_snapshot"
        assert read_object_bytes(retry_env["data_dir"], entry["summaries"]["English"]["digest"]) == preserved
        assert read_object_bytes(retry_env["data_dir"], entry["summaries"]["Chinese"]["digest"]) == zh_bytes
        drain = drain_dirty_from_db(
            retry_c,
            store_dir=retry_env["store_dir"],
            data_dir=retry_env["data_dir"],
            assets_dir=retry_env["assets_dir"],
            current_profile="prof_curr",
            legacy_profiles=["legacy_import_v1"],
            now_ms=NOW + 400,
            policy=_policy(),
        )
        assert drain.dates_written == []
        assert (retry_env["assets_dir"] / "file-list.txt").read_bytes() == control_sig[0]
    finally:
        control_c.close()
        retry_c.close()


def test_task7b8b_retry_after_post_swap_failure_and_drain_matches_control(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    control_env = _make_env(tmp_path / "control")
    retry_env = _make_env(tmp_path / "retry")
    control_c, preserved, zh_bytes, _en_name, _zh_name = _setup_preserved_cutover(
        control_env
    )
    retry_c, _rp, _rz, _ren, _rzh = _setup_preserved_cutover(retry_env)
    try:
        _cutover(control_env, control_c, NOW + 300)
        control_sig = _publication_signature(control_env, control_c)

        original_clear = publisher_module._clear_observed_dirty_tokens

        def fail_after_swap(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("interrupted after swap")

        monkeypatch.setattr(
            publisher_module, "_clear_observed_dirty_tokens", fail_after_swap
        )
        with pytest.raises(RuntimeError, match="interrupted after swap"):
            _cutover(retry_env, retry_c, NOW + 300)
        monkeypatch.setattr(
            publisher_module, "_clear_observed_dirty_tokens", original_clear
        )
        drain = drain_dirty_from_db(
            retry_c,
            store_dir=retry_env["store_dir"],
            data_dir=retry_env["data_dir"],
            assets_dir=retry_env["assets_dir"],
            current_profile="prof_curr",
            legacy_profiles=["legacy_import_v1"],
            now_ms=NOW + 400,
            policy=_policy(),
        )
        assert drain.dates_written == []
        retry_sig = _publication_signature(retry_env, retry_c)
        assert retry_sig[0] == control_sig[0]
        assert retry_sig[1] == control_sig[1]
        assert retry_sig[2] == control_sig[2]
        assert retry_sig[3] == control_sig[3] == ()
        assert retry_sig[4] == control_sig[4] == {}
        assert retry_sig[5] == control_sig[5]
        entry = retry_sig[1]["dates"][DATE]
        assert read_object_bytes(
            retry_env["data_dir"], entry["summaries"]["English"]["digest"]
        ) == preserved
        assert read_object_bytes(
            retry_env["data_dir"], entry["summaries"]["Chinese"]["digest"]
        ) == zh_bytes
    finally:
        control_c.close()
        retry_c.close()


def test_task8a_plaintext_writer_validates_manifest_targets(
    isolated_env: dict[str, Path],
) -> None:
    manifest = isolated_env["assets_dir"] / "file-list.txt"
    manifest.write_text("2026-12-01_AI_enhanced_English.jsonl\n", encoding="utf-8")
    original = manifest.read_bytes()
    with pytest.raises(DeliveryError, match="missing manifest target"):
        plaintext_manifest_module.update_plaintext_manifest(
            manifest,
            store_dir=isolated_env["store_dir"],
            payload=b"2026-12-02_AI_enhanced_English.jsonl\n",
        )
    assert manifest.read_bytes() == original
    target = (
        isolated_env["data_dir"] / "2026-12-02_AI_enhanced_English.jsonl"
    )
    target.write_bytes(b'{"id":"2612.29099"}\n')
    assert plaintext_manifest_module.update_plaintext_manifest(
        manifest,
        store_dir=isolated_env["store_dir"],
        payload=b"2026-12-02_AI_enhanced_English.jsonl\n",
    )
    assert manifest.read_bytes() == b"2026-12-02_AI_enhanced_English.jsonl\n"
