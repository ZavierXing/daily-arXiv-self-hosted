"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._quality_evidence_shared import *  # noqa: F401,F403


def test_provider_pause_replay_waits_and_malformed_header_fallbacks(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98101")
        _seed_paper(c, "2612.98102")
        _seed_paper(c, "2612.98103", summary="Code: https://github.com/Safe/Proceed")
        policy = FreshnessPolicy(rate_limit_pause_ms=30_000, transient_retry_ms=10_000)

        rate_token = allocate_fetch_token(c, NOW + 1)
        rate = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": "60"}), "2612.98101"
        )
        first = commit_citation_outcome(
            c,
            arxiv_id="2612.98101",
            outcome=rate,
            now_ms=NOW + 2,
            fetch_token=rate_token,
            policy=policy,
        )
        assert first.accepted is False and first.duplicate is False
        assert first.details["outcome"] == "rate_limited"
        assert first.details["paused_until"] == NOW + 2 + 60_000
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None
        paused_until = state.paused_until
        revision = state.revision
        failure_token = state.last_failure_token
        assert failure_token == rate_token

        # Replaying the same provider-level attempt token is idempotent.
        replay = commit_citation_outcome(
            c,
            arxiv_id="2612.98102",
            outcome=rate,
            now_ms=NOW + 7_002,
            fetch_token=rate_token,
            policy=policy,
        )
        assert replay.duplicate is True and replay.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == paused_until
        assert state.revision == revision
        assert state.last_failure_token == failure_token
        assert get_citation_attempt(c, "2612.98101") is None
        assert get_citation_attempt(c, "2612.98102") is None

        # A 503 explicit wait drives both the provider deadline and the target retry time.
        transient_token = allocate_fetch_token(c, NOW + 10)
        server = classify_semantic_scholar_response(
            ProviderResponse(status=503, headers={"Retry-After": "120"}), "2612.98101"
        )
        server_res = commit_citation_outcome(
            c,
            arxiv_id="2612.98101",
            outcome=server,
            now_ms=NOW + 11,
            fetch_token=transient_token,
            policy=policy,
        )
        assert server_res.accepted is True
        provider_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        attempt = get_citation_attempt(c, "2612.98101")
        assert attempt is not None
        assert attempt.next_retry_at == NOW + 11 + 120_000
        assert provider_state.retry_at == NOW + 11 + 120_000
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 11 + 120_000
        assert server_res.details["outcome"] == "server_error"
        assert server_res.details["effective_retry_at"] == NOW + 11 + 120_000

        # An unexpired provider wait is preserved across a later successful completion.
        success_token = allocate_fetch_token(c, NOW + 20)
        success = commit_citation_outcome(
            c,
            arxiv_id="2612.98102",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.98102", 3), "2612.98102"
            ),
            now_ms=NOW + 21,
            fetch_token=success_token,
            policy=policy,
        )
        assert success.accepted is True
        provider_after_success = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert provider_after_success.paused_until == provider_state.paused_until
        assert provider_after_success.retry_at == provider_state.retry_at
        assert provider_after_success.health == "paused"
        assert provider_after_success.last_failure_token == transient_token

        # Malformed waits fall back to configured backoff without raising or blocking other sources.
        malformed_token = allocate_fetch_token(c, NOW + 30)
        malformed_rate = classify_semantic_scholar_response(
            ProviderResponse(status=429, headers={"Retry-After": "Infinity"}),
            "2612.98101",
        )
        assert malformed_rate.outcome == "rate_limited"
        assert malformed_rate.retry_after_ms is None
        malformed_res = commit_citation_outcome(
            c,
            arxiv_id="2612.98101",
            outcome=malformed_rate,
            now_ms=NOW + 31,
            fetch_token=malformed_token,
            policy=policy,
        )
        assert malformed_res.accepted is False
        fallback_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert fallback_state.last_outcome == "rate_limited"
        # Existing longer unexpired wait is still honored; configured fallback is used otherwise.
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == max(
            NOW + 31 + policy.rate_limit_pause_ms,
            provider_state.retry_at or 0,
            provider_state.paused_until or 0,
        )
        # Other sources still proceed independently.
        _record_meta(
            c,
            arxiv_id="2612.98103",
            version=1,
            now_ms=NOW + 33,
            summary="Code: https://github.com/Safe/Proceed",
            fetch_token=allocate_fetch_token(c, NOW + 32),
        )
        safety_decl, _safety_assoc = _binding_ids(c, "2612.98103", "safe/proceed")
        repo_token = allocate_fetch_token(c, NOW + 34)
        repo_res = commit_repository_outcome(
            c,
            repo_key="Safe/Proceed",
            outcome=classify_github_repository_response(
                _gh_ok("Safe/Proceed"), "Safe/Proceed"
            ),
            now_ms=NOW + 35,
            fetch_token=repo_token,
            declaration_id=safety_decl,
            policy=policy,
        )
        assert repo_res.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.98103", version=1, now_ms=NOW + 36, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 120

        # Malformed redirect port and malformed waits never escape the classifier.
        redirect = classify_github_repository_response(
            ProviderResponse(
                status=302,
                headers={"Location": "https://api.github.com:notaport/repos/Safe/Proceed"},
            ),
            "Safe/Proceed",
        )
        assert redirect.outcome == "redirect_rejected"
        bad_wait = classify_github_repository_response(
            ProviderResponse(status=429, headers={"Retry-After": "NaN"}),
            "Safe/Proceed",
        )
        assert bad_wait.outcome == "rate_limited" and bad_wait.retry_after_ms is None
    finally:
        c.close()


def test_repository_declaration_guards_deletion_removal_and_shared_survivors(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98201")
        _seed_paper(c, "2612.98202")
        _seed_paper(c, "2612.98203")
        _seed_paper(c, "2612.98204")
        _seed_paper(c, "2612.98205")

        def _decl_id(pid: str, repo_key: str) -> int:
            row = c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id=? AND repo_key=? ORDER BY declaration_id DESC LIMIT 1""",
                (pid, repo_key),
            ).fetchone()
            assert row is not None
            return int(row["declaration_id"])

        # Two papers share the same repository declaration/observation.
        _record_meta(
            c,
            arxiv_id="2612.98201",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Shared/Survive",
        )
        _record_meta(
            c,
            arxiv_id="2612.98202",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Shared/Survive",
        )
        decl_a = _decl_id("2612.98201", "shared/survive")
        decl_b = _decl_id("2612.98202", "shared/survive")
        first_obs = record_repository_observation(
            c,
            repo_key="Shared/Survive",
            now_ms=NOW + 3,
            stars=4,
            fetch_token=allocate_fetch_token(c, NOW + 2),
            declaration_id=decl_a,
        )
        assert first_obs.accepted is True
        # Delete paper A directly and prune; B keeps the declaration and shared observation.
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.98201'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.98201'")
        pruned = prune_unreferenced_repository_evidence(c)
        assert pruned["observations_deleted"] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='shared/survive'"
        ).fetchone()[0] == 1
        # A write claiming the deleted declaration is rejected and does not advance publication.
        token_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        rejected_claim = record_repository_observation(
            c,
            repo_key="Shared/Survive",
            now_ms=NOW + 4,
            stars=5,
            fetch_token=allocate_fetch_token(c, NOW + 3),
            declaration_id=decl_a,
        )
        assert rejected_claim.subject_missing is True
        assert rejected_claim.outcome == "declaration_missing"
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == token_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='shared/survive'"
        ).fetchone()[0] == 1
        # The surviving paper's declaration accepts and shares the updated observation.
        survivor_obs = record_repository_observation(
            c,
            repo_key="Shared/Survive",
            now_ms=NOW + 5,
            stars=7,
            fetch_token=allocate_fetch_token(c, NOW + 4),
            declaration_id=decl_b,
        )
        assert survivor_obs.accepted is True
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.98202", version=1, now_ms=NOW + 6
        )
        assert ev_b["repositories"][0]["current"] is True
        assert ev_b["repositories"][0]["stars"] == 7

        # Probe started before deletion: after the last declaration disappears, both write paths reject.
        _record_meta(
            c,
            arxiv_id="2612.98203",
            version=1,
            now_ms=NOW + 10,
            comments="Code: https://github.com/Late/Probe",
        )
        probe_token = allocate_fetch_token(c, NOW + 11)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.98203'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.98203'")
        prune_unreferenced_repository_evidence(c)
        pub_before_late = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        rev_before_late = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0]
        late_obs = record_repository_observation(
            c,
            repo_key="Late/Probe",
            now_ms=NOW + 12,
            stars=1,
            fetch_token=probe_token,
        )
        assert late_obs.subject_missing is True and late_obs.outcome == "declaration_missing"
        late_attempt = record_repository_attempt(
            c,
            repo_key="Late/Probe",
            outcome="timeout",
            now_ms=NOW + 13,
            fetch_token=allocate_fetch_token(c, NOW + 12),
        )
        assert late_attempt.subject_missing is True
        late_commit = commit_repository_outcome(
            c,
            repo_key="Late/Probe",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), "Late/Probe"
            ),
            now_ms=NOW + 14,
            fetch_token=probe_token,
        )
        assert late_commit.subject_missing is True
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_late
        # No fetch-token allocation or publication advance happens for rejected claims.
        assert c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0] >= rev_before_late
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='late/probe'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempts WHERE repo_key='late/probe'"
        ).fetchone()[0] == 0

        # A metadata refresh that removes a declaration invalidates late lookups for that claim.
        _record_meta(
            c,
            arxiv_id="2612.98204",
            version=1,
            now_ms=NOW + 20,
            comments="Code: https://github.com/Removed/Repo",
        )
        removed_decl = _decl_id("2612.98204", "removed/repo")
        _record_meta(
            c,
            arxiv_id="2612.98204",
            version=1,
            now_ms=NOW + 21,
            summary="Refreshed without repository",
            comments="No link",
        )
        removed_lookup = record_repository_observation(
            c,
            repo_key="Removed/Repo",
            now_ms=NOW + 22,
            fetch_token=allocate_fetch_token(c, NOW + 22),
            declaration_id=removed_decl,
        )
        assert removed_lookup.subject_missing is True
        removed_attempt = record_repository_attempt(
            c,
            repo_key="Removed/Repo",
            outcome="timeout",
            now_ms=NOW + 23,
            fetch_token=allocate_fetch_token(c, NOW + 23),
            declaration_id=removed_decl,
        )
        assert removed_attempt.subject_missing is True

        # A surviving active declaration can still accept shared lookups after a removal.
        _record_meta(
            c,
            arxiv_id="2612.98205",
            version=1,
            now_ms=NOW + 30,
            comments="Code: https://github.com/Removed/Repo",
        )
        active_decl = _decl_id("2612.98205", "removed/repo")
        shared_after_removal = record_repository_observation(
            c,
            repo_key="Removed/Repo",
            now_ms=NOW + 31,
            stars=2,
            fetch_token=allocate_fetch_token(c, NOW + 30),
            declaration_id=active_decl,
        )
        assert shared_after_removal.accepted is True
    finally:
        c.close()


def test_projection_attempt_comments_publication_rules_and_source_identity(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.98301")
        _seed_paper(c, "2612.98302")
        _seed_paper(c, "2612.98303")
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000,
            citation_freshness_ms=10_000,
            repository_freshness_ms=10_000,
        )
        attempt_token = allocate_fetch_token(c, NOW + 1)
        record_arxiv_metadata_attempt(
            c,
            arxiv_id="2612.98301",
            version=1,
            outcome="timeout",
            now_ms=NOW + 2,
            fetch_token=attempt_token,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.98301", version=1, now_ms=NOW + 3, policy=policy
        )
        pub = ev["recorded_publication"]
        assert pub["state"] == "unavailable"
        assert pub["scope"] == "version"
        assert pub["unavailable_reason"] == "timeout"
        assert pub["latest_attempt"]["outcome"] == "timeout"
        assert pub["latest_attempt"]["scope"] == "version"
        assert pub["latest_attempt"]["attempted_at"] == NOW + 2

        # Non-publication comments stay attributed metadata, not a publication claim.
        _record_meta(
            c,
            arxiv_id="2612.98301",
            version=1,
            now_ms=NOW + 4,
            comments="15 pages, 2 figures",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.98301", version=1, now_ms=NOW + 5, policy=policy
        )
        pub = ev["recorded_publication"]
        assert pub["state"] == "unavailable" and pub["current"] is False
        assert pub["unavailable_reason"] == "no_recorded_publication_info"
        assert pub["comments"] == "15 pages, 2 figures"
        assert pub["provenance"] == "arxiv_recorded_author_supplied"

        # An actual publication statement makes it current while retaining original comments.
        _record_meta(
            c,
            arxiv_id="2612.98301",
            version=1,
            now_ms=NOW + 6,
            comments="To appear in ExampleConf 2026; 15 pages, 2 figures",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.98301", version=1, now_ms=NOW + 7, policy=policy
        )
        pub = ev["recorded_publication"]
        assert pub["state"] == "current" and pub["current"] is True
        assert pub["comments"] == "To appear in ExampleConf 2026; 15 pages, 2 figures"

        # DOI/journal reference drive recorded publication; submitted-only comments do not.
        _record_meta(
            c,
            arxiv_id="2612.98302",
            version=1,
            now_ms=NOW + 8,
            doi="10.1000/abc",
        )
        ev2 = project_paper_evidence(
            c, arxiv_id="2612.98302", version=1, now_ms=NOW + 9, policy=policy
        )
        assert ev2["recorded_publication"]["current"] is True
        assert ev2["recorded_publication"]["doi"] == "10.1000/abc"
        _record_meta(
            c,
            arxiv_id="2612.98303",
            version=1,
            now_ms=NOW + 10,
            comments="Submitted to a workshop; 12 pages",
        )
        ev3 = project_paper_evidence(
            c, arxiv_id="2612.98303", version=1, now_ms=NOW + 11, policy=policy
        )
        assert ev3["recorded_publication"]["current"] is False
        assert ev3["recorded_publication"]["unavailable_reason"] == "no_recorded_publication_info"

        # Rows with arbitrary source identities are not relabeled as arXiv evidence.
        with write_tx(c):
            c.execute(
                """INSERT INTO quality_arxiv_metadata_observations (
                       arxiv_id, version, comments, journal_ref, doi, observed_at,
                       source, source_version, fetch_token, revision
                   ) VALUES ('2612.98303', 1, 'Accepted at Fake', NULL, NULL, ?, 'other', 'v1', ?, 999)""",
                (NOW + 12, allocate_fetch_token(c, NOW + 12)),
            )
        ev3_again = project_paper_evidence(
            c, arxiv_id="2612.98303", version=1, now_ms=NOW + 13, policy=policy
        )
        assert ev3_again["recorded_publication"]["current"] is False
        assert ev3_again["recorded_publication"]["source"] == "arxiv"
    finally:
        c.close()


def test_retention_schema_upgrade_boundary_before_and_after_migration(
    isolated_env: dict[str, Path],
) -> None:
    import subprocess

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        for name in (
            "quality_repository_association_events",
            "quality_repository_association_observations",
            "quality_repository_attempt_events",
            "quality_repository_associations",
            "quality_repository_declarations",
            "quality_repository_attempts",
            "quality_repository_observations",
            "quality_citation_attempts",
            "quality_citation_observations",
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
            "quality_provider_attempts",
            "quality_provider_state",
            "quality_state",
        ):
            raw.execute(f"DROP TABLE {name}")
        raw.execute(
            "UPDATE schema_meta SET value='1' WHERE key='target_schema_version'"
        )
        raw.commit()
    finally:
        raw.close()

    with pytest.raises(DatabaseNotInitializedError):
        conn(db_path=db_path, store_dir=store_dir)

    def _fake_run_cmd(cmd: list[str], **kwargs: Any) -> Any:
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    rc, report = run_retention(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        current_profile="prof",
        run_cmd=_fake_run_cmd,
        now_ms_fn=lambda: NOW,
    )
    assert rc == 2
    assert report["status"] == "failed"
    assert "target schema" in report["error"]

    rep_migrate = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep_migrate.actions["quality_state"] == "CREATE"
    rc2, report2 = run_retention(
        db_path=db_path,
        store_dir=store_dir,
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        current_profile="prof",
        run_cmd=_fake_run_cmd,
        now_ms_fn=lambda: NOW,
    )
    assert rc2 == 0, report2
    assert report2["status"] == "ok"


def test_arxiv_observation_requires_versioned_returned_identity_and_replay_equal_declarations(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99001")
        _seed_paper(c, "2612.99002")
        first_token = allocate_fetch_token(c, NOW + 1)
        first = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99001",
            version=1,
            now_ms=NOW + 2,
            comments="Accepted at Conf. https://github.com/One/Repo",
            returned_id="2612.99001v1",
            fetch_token=first_token,
        )
        assert first.accepted is True
        token_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        declarations_before = [
            tuple(row)
            for row in c.execute(
                "SELECT repo_key, declared_url FROM quality_repository_declarations ORDER BY repo_key"
            ).fetchall()
        ]
        assert declarations_before == [
            ("one/repo", "https://github.com/One/Repo")
        ]

        # Unversioned returned ID, absent identity, and mismatched identities are rejected
        # without accepted evidence or publication-token changes.
        rejected_cases = [
            dict(returned_id="2612.99001"),
            dict(returned_id=None, returned_version=None),
            dict(returned_id="2612.99001v2"),
            dict(returned_id="2612.99002v1"),
            dict(returned_id="2612.99001v1", returned_version=2),
            dict(returned_id="https://evil.example/2612.99001v1"),
        ]
        for idx, extra in enumerate(rejected_cases):
            result = record_arxiv_metadata_observation(
                c,
                arxiv_id="2612.99001",
                version=1,
                now_ms=NOW + 10 + idx,
                comments="Replacement with no declaration",
                fetch_token=allocate_fetch_token(c, NOW + 9 + idx),
                **extra,
            )
            assert result.accepted is False
            assert result.outcome == "identity_mismatch"
            assert c.execute(
                "SELECT publication_token FROM quality_state WHERE id=1"
            ).fetchone()[0] == token_before
            assert len(list_arxiv_metadata_observations(c, "2612.99001", 1)) == 1
            assert [
                tuple(row)
                for row in c.execute(
                    "SELECT repo_key, declared_url FROM quality_repository_declarations ORDER BY repo_key"
                ).fetchall()
            ] == declarations_before

        # Explicit version supplied via returned_version is accepted.
        explicit_version = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99001",
            version=1,
            now_ms=NOW + 30,
            comments="Accepted at Conf. https://github.com/One/Repo",
            returned_id="2612.99001",
            returned_version=1,
            fetch_token=allocate_fetch_token(c, NOW + 29),
        )
        assert explicit_version.accepted is True

        # Reusing a token with a different abstract link is not a duplicate.
        token2 = allocate_fetch_token(c, NOW + 40)
        base_observation = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99002",
            version=1,
            now_ms=NOW + 41,
            comments="Accepted at Conf.",
            summary="Code: https://github.com/Replay/One",
            returned_id="2612.99002v1",
            fetch_token=token2,
        )
        assert base_observation.accepted is True
        pub_after_base = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        changed_replay = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99002",
            version=1,
            now_ms=NOW + 42,
            comments="Accepted at Conf.",
            summary="Code: https://github.com/Replay/Two",
            returned_id="2612.99002v1",
            fetch_token=token2,
        )
        assert changed_replay.accepted is False
        assert changed_replay.duplicate is False
        assert changed_replay.stale is True
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_after_base
        assert len(list_arxiv_metadata_observations(c, "2612.99002", 1)) == 1
        replay_decls = c.execute(
            "SELECT repo_key FROM quality_repository_declarations WHERE arxiv_id='2612.99002'"
        ).fetchall()
        assert [row["repo_key"] for row in replay_decls] == ["replay/one"]

        same_replay = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.99002",
            version=1,
            now_ms=NOW + 43,
            comments="Accepted at Conf.",
            summary="Code: https://github.com/Replay/One",
            returned_id="2612.99002v1",
            fetch_token=token2,
        )
        assert same_replay.duplicate is True
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_after_base
    finally:
        c.close()


def test_github_response_identity_declaration_and_redirect_strict_fixtures() -> None:
    assert parse_github_response_full_name("demo/project") is not None
    for bad_identity in (
        "https://github.com/demo/project/issues",
        "demo/project/issues",
        "/demo/project",
        "demo/project/",
        "demo//project",
        "demo/../project",
        " demo/project",
        "demo/project?x=1",
    ):
        assert parse_github_response_full_name(bad_identity) is None

    requested = canonical_repository_from_identity("demo/project")
    bad_response = classify_github_repository_response(
        _gh_ok("https://github.com/demo/project/issues"), requested
    )
    assert bad_response.outcome == "identity_mismatch"
    assert bad_response.accepted is False
    bad_response_extra = classify_github_repository_response(
        _gh_ok("demo/project/issues"), requested
    )
    assert bad_response_extra.outcome == "identity_mismatch"
    good_response = classify_github_repository_response(_gh_ok("demo/project"), requested)
    assert good_response.outcome == "accessible"

    # Declaration parser validates complete unambiguous paths; subpages are accepted only cleanly.
    accepted_decls = parse_github_declarations(
        "https://github.com/demo/project "
        "https://github.com/demo/project/ "
        "https://github.com/demo/project/issues "
        "https://github.com/demo/project/tree/main "
        "https://github.com/demo/project/blob/main/file.py"
    )
    assert [decl.key for decl in accepted_decls] == ["demo/project"]
    rejected_text = (
        "https://github.com/demo/project;other "
        "https://github.com/demo/project/../another "
        "https://github.com/demo//project "
        "https://github.com/demo/project/tree/../another "
        "https://github.com/demo/project/tree/main;param "
        "https://github.com/demo/project%2Fother "
        "https://evil.example/github.com/demo/project"
    )
    assert parse_github_declarations(rejected_text) == ()

    # Redirect target validation checks the entire API path and returns the validated destination.
    allowed = classify_github_repository_response(
        ProviderResponse(
            status=301,
            headers={"Location": "https://api.github.com/repos/demo/project"},
        ),
        requested,
    )
    assert allowed.outcome == "redirect_allowed"
    assert allowed.redirect_url == "https://api.github.com/repos/demo/project"
    assert allowed.canonical_repo == "demo/project"
    for location in (
        "https://api.github.com/repos/demo/project;param",
        "https://api.github.com/repos/demo/project/issues",
        "https://api.github.com/repos/demo/project/../other",
        "https://api.github.com/repos/demo/./project",
        "https://api.github.com/repos/demo/project?x=1",
        "https://api.github.com/repos/demo/project#frag",
        "https://api.github.com/repos/demo//project",
    ):
        rejected = classify_github_repository_response(
            ProviderResponse(status=302, headers={"Location": location}),
            requested,
        )
        assert rejected.outcome == "redirect_rejected"
        assert rejected.canonical_repo == "demo/project"


def test_provider_service_waits_independent_of_target_order_and_deletion(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        for pid in (
            "2612.99101",
            "2612.99102",
            "2612.99103",
            "2612.99104",
            "2612.99105",
            "2612.99106",
        ):
            _seed_paper(c, pid)
        policy = FreshnessPolicy(
            auth_pause_ms=60_000,
            rate_limit_pause_ms=30_000,
            transient_retry_ms=120_000,
        )

        # Lower-token 503 completes after a higher-token accepted citation count.
        low_token = allocate_fetch_token(c, NOW + 1)
        high_token = allocate_fetch_token(c, NOW + 2)
        assert low_token < high_token
        accepted = commit_citation_outcome(
            c,
            arxiv_id="2612.99101",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.99101", 8), "2612.99101"
            ),
            now_ms=NOW + 3,
            fetch_token=high_token,
            policy=policy,
        )
        assert accepted.accepted is True
        late_503 = commit_citation_outcome(
            c,
            arxiv_id="2612.99101",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "120"}),
                "2612.99101",
            ),
            now_ms=NOW + 10,
            fetch_token=low_token,
            policy=policy,
        )
        assert late_503.accepted is False and late_503.stale is True
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 10 + 120_000
        assert get_citation_attempt(c, "2612.99101").last_outcome == "matched_count"
        citation_ev = project_paper_evidence(
            c, arxiv_id="2612.99101", version=1, now_ms=NOW + 11, policy=policy
        )["citation_count"]
        assert citation_ev["current"] is True and citation_ev["count"] == 8

        # Replaying the same failure token after expiry cannot extend the wait.
        state_before_replay = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        old_deadline = state_before_replay.retry_at
        after_expiry = NOW + 10 + 200_000
        replay = commit_citation_outcome(
            c,
            arxiv_id="2612.99101",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "120"}),
                "2612.99101",
            ),
            now_ms=after_expiry,
            fetch_token=low_token,
            policy=policy,
        )
        assert replay.accepted is False and replay.stale is True
        state_after_replay = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state_after_replay.retry_at == old_deadline
        assert state_after_replay.revision == state_before_replay.revision
        assert provider_wait_until(
            c, SEMANTIC_SCHOLAR_SOURCE, now_ms=after_expiry
        ) is None

        # Semantic Scholar 401 invalid-key body with a wait header stays authorization pause.
        auth = classify_semantic_scholar_response(
            ProviderResponse(
                status=401,
                headers={"Retry-After": "120"},
                body={"error": "invalid api key"},
            ),
            "2612.99102",
            now_ms=NOW + 20,
        )
        assert auth.outcome == "authorization_failure"
        assert auth.authorization_failure is True and auth.rate_limited is False
        assert auth.retry_after_ms == 120_000

        # GitHub cross-target out-of-order failures keep longest unexpired wait independent
        # of latest-failure token ordering.
        _record_meta(
            c,
            arxiv_id="2612.99103",
            version=1,
            now_ms=NOW + 30,
            comments="Code: https://github.com/Race/One",
        )
        _record_meta(
            c,
            arxiv_id="2612.99104",
            version=1,
            now_ms=NOW + 31,
            comments="Code: https://github.com/Race/Two",
        )
        race_one_decl, _race_one_assoc = _binding_ids(c, "2612.99103", "race/one")
        race_two_decl, _race_two_assoc = _binding_ids(c, "2612.99104", "race/two")
        gh_low = allocate_fetch_token(c, NOW + 32)
        gh_high = allocate_fetch_token(c, NOW + 33)
        assert gh_low < gh_high
        long_wait_policy = policy
        # Higher-token server error commits first.
        first_gh = commit_repository_outcome(
            c,
            repo_key="Race/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "Race/Two",
            ),
            now_ms=NOW + 34,
            fetch_token=gh_high,
            declaration_id=race_two_decl,
            policy=policy,
        )
        assert first_gh.accepted is True
        # Lower-token timeout completes second with a longer wait: wait extends, while
        # higher-token latest failure ordering remains the latest outcome.
        second_gh = commit_repository_outcome(
            c,
            repo_key="Race/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"),
                "Race/One",
            ),
            now_ms=NOW + 35,
            fetch_token=gh_low,
            declaration_id=race_one_decl,
            policy=long_wait_policy,
        )
        assert second_gh.accepted is True
        gh_state = get_provider_state(c, GITHUB_SOURCE)
        assert gh_state.last_failure_token == gh_high
        assert gh_state.last_outcome == "server_error"
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 35 + 120_000

        # arXiv late lower-token rate limit after higher-token success still stores pause.
        arxiv_low = allocate_fetch_token(c, NOW + 40)
        arxiv_high = allocate_fetch_token(c, NOW + 41)
        success_meta = _record_meta(
            c,
            arxiv_id="2612.99105",
            version=1,
            now_ms=NOW + 42,
            comments="Accepted at Conf.",
            fetch_token=arxiv_high,
        )
        assert success_meta.accepted is True
        late_arxiv = record_arxiv_metadata_attempt(
            c,
            arxiv_id="2612.99105",
            version=1,
            outcome="rate_limited",
            now_ms=NOW + 50,
            fetch_token=arxiv_low,
            retry_after_ms=180_000,
            policy=policy,
        )
        assert late_arxiv.accepted is False and late_arxiv.stale is True
        assert provider_wait_until(c, ARXIV_SOURCE) == NOW + 50 + 180_000
        assert get_arxiv_metadata_attempt(c, "2612.99105", 1).last_outcome == "observed"

        # Deletion while GitHub and citation requests are in flight still records their waits.
        _record_meta(
            c,
            arxiv_id="2612.99106",
            version=1,
            now_ms=NOW + 60,
            comments="Code: https://github.com/Deleted/Repo",
        )
        deleted_repo_decl, deleted_repo_assoc = _binding_ids(
            c, "2612.99106", "deleted/repo"
        )
        deleted_github_token = allocate_fetch_token(c, NOW + 61)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.99106'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.99106'")
        deleted_github = commit_repository_outcome(
            c,
            repo_key="Deleted/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=503, headers={"Retry-After": "240"}),
                "Deleted/Repo",
            ),
            now_ms=NOW + 70,
            fetch_token=deleted_github_token,
            declaration_id=deleted_repo_decl,
            association_id=deleted_repo_assoc,
            policy=policy,
        )
        assert deleted_github.subject_missing is True
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 70 + 240_000

        deleted_citation_token = allocate_fetch_token(c, NOW + 71)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.99102'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.99102'")
        deleted_citation = commit_citation_outcome(
            c,
            arxiv_id="2612.99102",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "300"}),
                "2612.99102",
            ),
            now_ms=NOW + 72,
            fetch_token=deleted_citation_token,
            policy=policy,
        )
        assert deleted_citation.subject_missing is True
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 72 + 300_000
    finally:
        c.close()


def test_historical_declaration_intervals_removal_redeclaration_and_shared_refresh(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99201")
        _seed_paper(c, "2612.99202")
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            citation_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=100,
            comments="Code: https://github.com/Shared/Interval",
        )
        _record_meta(
            c,
            arxiv_id="2612.99202",
            version=1,
            now_ms=101,
            comments="Code: https://github.com/Shared/Interval",
        )
        decl_a = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.99201' AND repo_key='shared/interval'"""
            ).fetchone()[0]
        )
        decl_b = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.99202' AND repo_key='shared/interval'"""
            ).fetchone()[0]
        )
        first_obs = classify_github_repository_response(
            _gh_ok("Shared/Interval", stargazers_count=1), "Shared/Interval"
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=first_obs,
            now_ms=105,
            fetch_token=allocate_fetch_token(c, 104),
            declaration_id=decl_a,
            policy=policy,
        )
        timeout = classify_github_repository_response(
            ProviderResponse(status=None, error_class="timeout"), "Shared/Interval"
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=timeout,
            now_ms=106,
            fetch_token=allocate_fetch_token(c, 105),
            declaration_id=decl_a,
            policy=policy,
        )

        # Paper A removes its declaration at 110; B keeps it.
        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=110,
            comments="No link now",
            summary="Refreshed abstract",
        )
        # Shared refresh at 120 belongs to B, not to A's ended interval.
        refreshed = classify_github_repository_response(
            _gh_ok("Shared/Interval", stargazers_count=9), "Shared/Interval"
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=refreshed,
            now_ms=120,
            fetch_token=allocate_fetch_token(c, 119),
            declaration_id=decl_b,
            policy=policy,
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99201", version=1, now_ms=121, policy=policy
        )
        history_a = ev_a["repository_status"]["declaration_history"]
        assert len(history_a) == 1
        old_interval = history_a[0]
        assert old_interval["active"] is False
        assert old_interval["ended_at"] == 110
        assert old_interval["ended_revision"] is not None
        assert [o["stars"] for o in old_interval["observations"]] == [1]
        assert old_interval["latest_attempt"]["outcome"] == "timeout"
        assert old_interval["outcomes"]
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99202", version=1, now_ms=121, policy=policy
        )
        assert ev_b["repositories"][0]["current"] is True
        assert ev_b["repositories"][0]["stars"] == 9
        assert [o["stars"] for o in ev_b["repositories"][0]["history"]] == [9, 1]
        assert len(ev_b["repository_status"]["declaration_history"]) == 1
        assert ev_b["repository_status"]["declaration_history"][0]["active"] is True

        # Redeclaration starts a separate interval that reuses the current shared observation
        # while retaining its original observation time; the closed interval stays frozen.
        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=130,
            comments="Code: https://github.com/Shared/Interval",
        )
        ev_a2 = project_paper_evidence(
            c, arxiv_id="2612.99201", version=1, now_ms=131, policy=policy
        )
        history_a2 = ev_a2["repository_status"]["declaration_history"]
        assert len(history_a2) == 2
        assert history_a2[0]["ended_at"] == 110
        assert [o["stars"] for o in history_a2[0]["observations"]] == [1]
        new_interval = history_a2[1]
        assert new_interval["active"] is True
        assert new_interval["started_at"] == 130
        assert [o["stars"] for o in new_interval["observations"]] == [9]
        assert new_interval["observations"][0]["observed_at"] == 120
        assert new_interval["latest_attempt"]["outcome"] == "accessible"
        assert new_interval["outcomes"]

        _record_meta(
            c,
            arxiv_id="2612.99201",
            version=1,
            now_ms=132,
            comments="Code: https://github.com/Shared/Interval",
        )
        decl_a_new = int(
            c.execute(
                """SELECT declaration_id FROM quality_repository_declarations
                   WHERE arxiv_id='2612.99201' AND repo_key='shared/interval'
                   ORDER BY declaration_id DESC LIMIT 1"""
            ).fetchone()[0]
        )
        commit_repository_outcome(
            c,
            repo_key="Shared/Interval",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Interval", stargazers_count=12), "Shared/Interval"
            ),
            now_ms=140,
            fetch_token=allocate_fetch_token(c, 139),
            declaration_id=decl_a_new,
            policy=policy,
        )
        ev_a3 = project_paper_evidence(
            c, arxiv_id="2612.99201", version=1, now_ms=141, policy=policy
        )
        history_a3 = ev_a3["repository_status"]["declaration_history"]
        assert [o["stars"] for o in history_a3[0]["observations"]] == [1]
        assert [o["stars"] for o in history_a3[1]["observations"]] == [12, 9]
        ev_b3 = project_paper_evidence(
            c, arxiv_id="2612.99202", version=1, now_ms=141, policy=policy
        )
        assert ev_b3["repositories"][0]["current"] is True
        assert ev_b3["repositories"][0]["stars"] == 12
        assert [o["stars"] for o in ev_b3["repositories"][0]["history"]] == [
            12,
            9,
            1,
        ]
    finally:
        c.close()


def test_projection_publication_statement_negative_pending_unrelated_and_positive(
    isolated_env: dict[str, Path],
) -> None:
    false_cases = (
        "Not yet accepted for publication.",
        "We tested 5 accepted inputs.",
        "15 pages, 2 figures",
        "Under review at ExampleConf.",
        "Submitted to ExampleConf; 12 pages",
        "Not published in a journal yet.",
        "The system accepted 5 inputs.",
        "We discuss the proceedings of MLSys.",
        "Under review, with a decision to appear next week.",
        "We were delighted that our artifact was accepted at MLSys.",
        "Not (yet) accepted at MLSys.",
        "Our paper discusses a toolkit accepted at MLSys.",
        "We ask whether this work was accepted at MLSys.",
        "This paper presents a toolkit accepted at MLSys.",
        "Our paper describes a method accepted at MLSys.",
    )
    for comments in false_cases:
        assert comments_contain_publication_statement(comments) is False, comments
    true_cases = (
        "Accepted at MLSys 2026.",
        "To appear in CVPR 2026.",
        "Our paper was accepted for publication in Journal X.",
        "Published in Proceedings of ExampleConf 2026",
        "Accepted by the program committee.",
        "Camera-ready accepted at MLSys 2026.",
        "Our paper was accepted at MLSys 2026.",
        "This work has been accepted at MLSys 2026.",
    )
    for comments in true_cases:
        assert comments_contain_publication_statement(comments) is True, comments

    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99301")
        _seed_paper(c, "2612.99302")
        _seed_paper(c, "2612.99303")
        _seed_paper(c, "2612.99304")
        _seed_paper(c, "2612.99305")
        _seed_paper(c, "2612.99306")
        _seed_paper(c, "2612.99307")
        _seed_paper(c, "2612.99308")
        _seed_paper(c, "2612.99309")
        _record_meta(
            c,
            arxiv_id="2612.99301",
            version=1,
            now_ms=NOW + 1,
            comments="Not yet accepted for publication.",
        )
        _record_meta(
            c,
            arxiv_id="2612.99302",
            version=1,
            now_ms=NOW + 2,
            comments="We tested 5 accepted inputs.",
        )
        _record_meta(
            c,
            arxiv_id="2612.99303",
            version=1,
            now_ms=NOW + 3,
            comments="Accepted at MLSys 2026.",
        )
        extra_false = (
            ("2612.99304", "We discuss the proceedings of MLSys."),
            ("2612.99305", "Under review, with a decision to appear next week."),
            ("2612.99306", "We were delighted that our artifact was accepted at MLSys."),
            ("2612.99307", "Not (yet) accepted at MLSys."),
            ("2612.99308", "Our paper discusses a toolkit accepted at MLSys."),
            ("2612.99309", "We ask whether this work was accepted at MLSys."),
        )
        for idx, (pid, comments) in enumerate(extra_false, start=1):
            _record_meta(
                c,
                arxiv_id=pid,
                version=1,
                now_ms=NOW + 10 + idx,
                comments=comments,
            )
        for pid, expected in (
            (
                ("2612.99301", "Not yet accepted for publication."),
                ("2612.99302", "We tested 5 accepted inputs."),
            )
            + extra_false
        ):
            pub = project_paper_evidence(
                c, arxiv_id=pid, version=1, now_ms=NOW + 4
            )["recorded_publication"]
            assert pub["current"] is False
            assert pub["state"] == "unavailable"
            assert pub["unavailable_reason"] == "no_recorded_publication_info"
            assert pub["comments"] == expected
            assert pub["provenance"] == "arxiv_recorded_author_supplied"
        good_pub = project_paper_evidence(
            c, arxiv_id="2612.99303", version=1, now_ms=NOW + 4
        )["recorded_publication"]
        assert good_pub["current"] is True
        assert good_pub["comments"] == "Accepted at MLSys 2026."
    finally:
        c.close()


def test_provider_input_bounds_parser_to_commit_and_other_sources_continue(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(rate_limit_pause_ms=15_000, transient_retry_ms=5_000)
        from quality.publication_state import configure_publication_policy

        configure_publication_policy(c, policy)
        for idx in range(1, 5):
            _seed_paper(c, f"2612.9940{idx}")
        _record_meta(
            c,
            arxiv_id="2612.99404",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Bounds/Safe",
        )
        bounds_decl, _bounds_assoc = _binding_ids(c, "2612.99404", "bounds/safe")

        huge_reset = classify_semantic_scholar_response(
            ProviderResponse(
                status=429,
                headers={"X-RateLimit-Reset": "9" * 400},
            ),
            "2612.99401",
            now_ms=NOW + 2,
        )
        assert huge_reset.outcome == "rate_limited"
        assert huge_reset.retry_after_ms is None
        huge_reset_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99401",
            outcome=huge_reset,
            now_ms=NOW + 3,
            fetch_token=allocate_fetch_token(c, NOW + 2),
            policy=policy,
        )
        assert huge_reset_commit.accepted is False
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 3 + 15_000

        huge_id = classify_semantic_scholar_response(
            _ss_ok("2612.99402v" + "9" * 5000, 0), "2612.99402"
        )
        assert huge_id.outcome == "missing_returned_id"
        assert huge_id.accepted is False
        huge_id_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99402",
            outcome=huge_id,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        assert huge_id_commit.accepted is True
        assert list_citation_observations(c, "2612.99402") == []
        assert get_citation_attempt(c, "2612.99402").last_outcome == "missing_returned_id"

        huge_count = classify_semantic_scholar_response(
            _ss_ok("2612.99401", 2**63), "2612.99401"
        )
        assert huge_count.outcome == "malformed"
        assert huge_count.category == "protocol_failure"
        assert huge_count.value is None
        huge_count_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99401",
            outcome=huge_count,
            now_ms=NOW + 20,
            fetch_token=allocate_fetch_token(c, NOW + 19),
            policy=policy,
        )
        assert huge_count_commit.accepted is True
        assert list_citation_observations(c, "2612.99401") == []
        assert get_citation_attempt(c, "2612.99401").last_outcome == "malformed"

        huge_stars = classify_github_repository_response(
            _gh_ok("Bounds/Safe", stargazers_count=2**63), "Bounds/Safe"
        )
        assert huge_stars.outcome == "malformed"
        assert huge_stars.reason == "invalid_stars"
        huge_stars_commit = commit_repository_outcome(
            c,
            repo_key="Bounds/Safe",
            outcome=huge_stars,
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 29),
            declaration_id=bounds_decl,
            policy=policy,
        )
        assert huge_stars_commit.accepted is True
        assert list_repository_observations(c, "bounds/safe") == []
        assert get_repository_attempt(c, "bounds/safe").last_outcome == "malformed"

        huge_forks = classify_github_repository_response(
            _gh_ok("Bounds/Safe", forks_count=2**64), "Bounds/Safe"
        )
        assert huge_forks.outcome == "malformed" and huge_forks.reason == "invalid_forks"

        with pytest.raises(ValueError):
            record_citation_observation(
                c,
                arxiv_id="2612.99401",
                citation_count=2**63,
                returned_arxiv_id="2612.99401",
                now_ms=NOW + 40,
                fetch_token=allocate_fetch_token(c, NOW + 39),
            )
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Bounds/Safe",
                now_ms=NOW + 41,
                stars=2**63,
                fetch_token=allocate_fetch_token(c, NOW + 40),
            )

        # A valid response from another source still commits after each rejected input.
        metadata_ok = _record_meta(
            c,
            arxiv_id="2612.99403",
            version=1,
            now_ms=NOW + 50,
            comments="Accepted at MLSys 2026.",
            fetch_token=allocate_fetch_token(c, NOW + 49),
        )
        assert metadata_ok.accepted is True
        citation_ok = commit_citation_outcome(
            c,
            arxiv_id="2612.99403",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.99403", 0), "2612.99403"
            ),
            now_ms=NOW + 51,
            fetch_token=allocate_fetch_token(c, NOW + 50),
            policy=policy,
        )
        assert citation_ok.accepted is True
        repo_ok = commit_repository_outcome(
            c,
            repo_key="Bounds/Safe",
            outcome=classify_github_repository_response(
                _gh_ok("Bounds/Safe", stargazers_count=1), "Bounds/Safe"
            ),
            now_ms=NOW + 52,
            fetch_token=allocate_fetch_token(c, NOW + 51),
            declaration_id=bounds_decl,
            policy=policy,
        )
        assert repo_ok.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.99403", version=1, now_ms=NOW + 53, policy=policy
        )
        assert ev["citation_count"]["current"] is True
        assert ev["citation_count"]["count"] == 0
        ev_repo = project_paper_evidence(
            c, arxiv_id="2612.99404", version=1, now_ms=NOW + 53, policy=policy
        )
        assert ev_repo["repositories"][0]["current"] is True
        assert ev_repo["repositories"][0]["stars"] == 1
    finally:
        c.close()


def test_repository_binding_tracks_continuous_association_and_rejects_removal_redeclaration_deletion(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        # Continuous refresh keeps the stable association open while replacing the declaration row.
        _seed_paper(c, "2612.99601")
        _record_meta(
            c,
            arxiv_id="2612.99601",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Continue/Repo",
        )
        old_decl, assoc_id = _binding_ids(c, "2612.99601", "continue/repo")
        check_token = allocate_fetch_token(c, NOW + 2)
        _record_meta(
            c,
            arxiv_id="2612.99601",
            version=1,
            now_ms=NOW + 3,
            comments="Code: https://github.com/Continue/Repo",
            journal_ref="Journal 2026",
        )
        new_decl, assoc_id_after = _binding_ids(c, "2612.99601", "continue/repo")
        assert new_decl != old_decl and assoc_id_after == assoc_id
        continuous = commit_repository_outcome(
            c,
            repo_key="Continue/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Continue/Repo",
            ),
            now_ms=NOW + 4,
            fetch_token=check_token,
            declaration_id=old_decl,
            policy=policy,
        )
        assert continuous.accepted is True
        attempt = get_repository_attempt(c, "continue/repo")
        assert attempt.definitive_outcome == "inaccessible"
        ev = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=NOW + 5, policy=policy
        )
        assert ev["repositories"][0]["state"] == "inaccessible"

        # Stable association_id binding survives refresh too.
        _seed_paper(c, "2612.99602")
        _record_meta(
            c,
            arxiv_id="2612.99602",
            version=1,
            now_ms=NOW + 10,
            comments="Code: https://github.com/Stable/Repo",
        )
        _decl_b, assoc_b = _binding_ids(c, "2612.99602", "stable/repo")
        _record_meta(
            c,
            arxiv_id="2612.99602",
            version=1,
            now_ms=NOW + 11,
            comments="Code: https://github.com/Stable/Repo",
        )
        bound_obs = commit_repository_outcome(
            c,
            repo_key="Stable/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Stable/Repo", stargazers_count=7), "Stable/Repo"
            ),
            now_ms=NOW + 12,
            fetch_token=allocate_fetch_token(c, NOW + 11),
            association_id=assoc_b,
            policy=policy,
        )
        assert bound_obs.accepted is True

        # Removal terminates the association; a check bound before removal is rejected.
        _seed_paper(c, "2612.99603")
        _record_meta(
            c,
            arxiv_id="2612.99603",
            version=1,
            now_ms=NOW + 20,
            comments="Code: https://github.com/Removed/Repo",
        )
        removed_decl, removed_assoc = _binding_ids(c, "2612.99603", "removed/repo")
        removal_token = allocate_fetch_token(c, NOW + 21)
        _record_meta(
            c,
            arxiv_id="2612.99603",
            version=1,
            now_ms=NOW + 22,
            comments="No link",
            summary="Removed",
        )
        rejected_removed = commit_repository_outcome(
            c,
            repo_key="Removed/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Removed/Repo"), "Removed/Repo"
            ),
            now_ms=NOW + 23,
            fetch_token=removal_token,
            declaration_id=removed_decl,
            association_id=removed_assoc,
            policy=policy,
        )
        assert rejected_removed.subject_missing is True
        assert list_repository_observations(c, "removed/repo") == []

        # Redeclaration opens a new interval; old bindings stay invalid, new bindings work.
        _seed_paper(c, "2612.99604")
        _record_meta(
            c,
            arxiv_id="2612.99604",
            version=1,
            now_ms=NOW + 30,
            comments="Code: https://github.com/Redeclare/Repo",
        )
        first_decl, first_assoc = _binding_ids(c, "2612.99604", "redeclare/repo")
        first_token = allocate_fetch_token(c, NOW + 31)
        _record_meta(
            c,
            arxiv_id="2612.99604",
            version=1,
            now_ms=NOW + 32,
            comments="No link",
        )
        _record_meta(
            c,
            arxiv_id="2612.99604",
            version=1,
            now_ms=NOW + 33,
            comments="Code: https://github.com/Redeclare/Repo",
        )
        second_decl, second_assoc = _binding_ids(c, "2612.99604", "redeclare/repo")
        assert second_assoc != first_assoc
        stale_redeclare = commit_repository_outcome(
            c,
            repo_key="Redeclare/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Redeclare/Repo"), "Redeclare/Repo"
            ),
            now_ms=NOW + 34,
            fetch_token=first_token,
            declaration_id=first_decl,
            association_id=first_assoc,
            policy=policy,
        )
        assert stale_redeclare.subject_missing is True
        fresh_redeclare = commit_repository_outcome(
            c,
            repo_key="Redeclare/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Redeclare/Repo", stargazers_count=3), "Redeclare/Repo"
            ),
            now_ms=NOW + 35,
            fetch_token=allocate_fetch_token(c, NOW + 34),
            declaration_id=second_decl,
            association_id=second_assoc,
            policy=policy,
        )
        assert fresh_redeclare.accepted is True

        # Shared surviving association remains valid for its own check after another paper is deleted.
        _seed_paper(c, "2612.99605")
        _seed_paper(c, "2612.99606")
        _record_meta(
            c,
            arxiv_id="2612.99605",
            version=1,
            now_ms=NOW + 40,
            comments="Code: https://github.com/Shared/Live",
        )
        _record_meta(
            c,
            arxiv_id="2612.99606",
            version=1,
            now_ms=NOW + 41,
            comments="Code: https://github.com/Shared/Live",
        )
        _decl_deleted, assoc_deleted = _binding_ids(c, "2612.99605", "shared/live")
        _decl_survivor, assoc_survivor = _binding_ids(c, "2612.99606", "shared/live")
        survivor_token = allocate_fetch_token(c, NOW + 42)
        deleted_token = allocate_fetch_token(c, NOW + 43)
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.99605'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.99605'")
        rejected_deleted = commit_repository_outcome(
            c,
            repo_key="Shared/Live",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Live", stargazers_count=1), "Shared/Live"
            ),
            now_ms=NOW + 44,
            fetch_token=deleted_token,
            declaration_id=_decl_deleted,
            association_id=assoc_deleted,
            policy=policy,
        )
        assert rejected_deleted.subject_missing is True
        survivor_result = commit_repository_outcome(
            c,
            repo_key="Shared/Live",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Live", stargazers_count=11), "Shared/Live"
            ),
            now_ms=NOW + 45,
            fetch_token=survivor_token,
            declaration_id=_decl_survivor,
            association_id=assoc_survivor,
            policy=policy,
        )
        assert survivor_result.accepted is True
        ev_survivor = project_paper_evidence(
            c, arxiv_id="2612.99606", version=1, now_ms=NOW + 46, policy=policy
        )
        assert ev_survivor["repositories"][0]["current"] is True
        assert ev_survivor["repositories"][0]["stars"] == 11
    finally:
        c.close()
