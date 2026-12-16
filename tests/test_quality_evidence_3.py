"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._quality_evidence_shared import *  # noqa: F401,F403


def test_populated_schema_v2_upgrade_reconstructs_history_provenance_and_replay_fence(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    _downgrade_to_v2_schema(db_path)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=ON")
        for pid in ("2612.99501", "2612.99502"):
            raw.execute(
                """INSERT INTO papers (
                       arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                       first_seen_at, latest_version_first_seen_at, latest_version,
                       categories_json, primary_category, abs_url, pdf_url,
                       created_at, updated_at
                   ) VALUES (?, '2025-12-10', ?, ?, ?, ?, 1, '["cs.LG"]', 'cs.LG',
                             ?, ?, ?, ?)""",
                (
                    pid,
                    NOW,
                    NOW,
                    NOW,
                    NOW,
                    f"https://arxiv.org/abs/{pid}",
                    f"https://arxiv.org/pdf/{pid}",
                    NOW,
                    NOW,
                ),
            )
            raw.execute(
                """INSERT INTO paper_versions (
                       arxiv_id, version, title, summary, authors_json, content_hash,
                       content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
                   ) VALUES (?, 1, 'Title', 'Summary', '["A"]', ?, 'arxiv_api', ?, ?, ?)""",
                (pid, f"hash_{pid}", NOW, NOW, NOW),
            )
        raw.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 20, 10, ?)""",
            (NOW,),
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99501', 1, 'Code: https://github.com/Legacy/Repo',
                         NULL, NULL, 100, 'arxiv', 'arxiv_metadata_v1', 1, 1)"""
        )
        obs_a1 = int(raw.execute("SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations").fetchone()[0])
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99501', 1, 'legacy/repo',
                         'https://github.com/Legacy/Repo', 100)""",
            (obs_a1,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('legacy/repo', 'https://github.com/Legacy/Repo', 0, 5, 1,
                         '2026-12-01T12:00:00Z', 110, 'github', 'github_repo_v1', 2, 2)"""
        )
        raw.execute(
            """INSERT INTO quality_repository_attempts (
                   repo_key, last_outcome, last_attempt_at, next_retry_at,
                   error_class, definitive_outcome, definitive_reason,
                   definitive_attempted_at, definitive_fetch_token, definitive_revision,
                   last_fetch_token, last_revision
               ) VALUES ('legacy/repo', 'timeout', 120, 130, 'timeout',
                         NULL, NULL, NULL, NULL, NULL, 3, 3)"""
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99501', 1, 'No link now', NULL, NULL, 130,
                         'arxiv', 'arxiv_metadata_v1', 4, 4)"""
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99502', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/Legacy/Repo',
                         NULL, NULL, 140, 'arxiv', 'arxiv_metadata_v1', 5, 5)"""
        )
        obs_b1 = int(raw.execute("SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations").fetchone()[0])
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99502', 1, 'legacy/repo',
                         'https://github.com/Legacy/Repo', 140)""",
            (obs_b1,),
        )
        raw.execute(
            """INSERT INTO quality_provider_state (
                   provider, health, paused_until, retry_at, last_attempt_at,
                   last_success_at, last_outcome, last_error_class,
                   last_failure_token, revision, updated_at
               ) VALUES ('semantic_scholar', 'paused', 2000, 2000, 1000,
                         NULL, 'rate_limited', 'rate_limited', 77, 9, 1000)"""
        )
        raw.commit()
    finally:
        raw.close()

    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_repository_associations"] == "CREATE"
    assert rep.actions["quality_provider_attempts"] == "CREATE"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert (
            c.execute(
                "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE identity_provenance='legacy_unverified'"
            ).fetchone()[0]
            == 3
        )
        associations = c.execute(
            "SELECT * FROM quality_repository_associations ORDER BY association_id"
        ).fetchall()
        assert len(associations) == 2
        assert associations[0]["arxiv_id"] == "2612.99501"
        assert associations[0]["ended_at"] == 130
        assert associations[1]["arxiv_id"] == "2612.99502"
        assert associations[1]["ended_at"] is None
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in associations
        )
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in c.execute(
                "SELECT declaration_provenance FROM quality_repository_declarations"
            ).fetchall()
        )
        migrated_facts = c.execute(
            """SELECT fact_provenance, pushed_at FROM quality_repository_observations"""
        ).fetchall()
        assert [(r["fact_provenance"], r["pushed_at"]) for r in migrated_facts] == [
            ("verified_exact", "2026-12-01T12:00:00Z")
        ]
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events"
        ).fetchone()[0] >= 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_observations"
        ).fetchone()[0] >= 2
        provider_attempt = c.execute(
            "SELECT * FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()
        assert provider_attempt is not None
        assert int(provider_attempt["fetch_token"]) == 77
        assert provider_attempt["retry_at"] == 2000
        migrated_provider_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert migrated_provider_state is not None
        assert migrated_provider_state.failure_token_cutoff == 77

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99501", version=1, now_ms=150, policy=policy
        )
        assert ev_a["recorded_publication"]["current"] is False
        assert (
            ev_a["recorded_publication"]["unavailable_reason"]
            == "unverified_version_provenance"
        )
        assert len(ev_a["recorded_publication"]["history"]) == 2
        assert all(
            entry["identity_provenance"] == "legacy_unverified"
            for entry in ev_a["recorded_publication"]["history"]
        )
        history_a = ev_a["repository_status"]["declaration_history"]
        assert len(history_a) == 1
        assert history_a[0]["ended_at"] == 130
        assert [o["stars"] for o in history_a[0]["observations"]] == [5]
        assert history_a[0]["observations"][0]["observed_at"] == 110
        assert history_a[0]["latest_attempt"]["outcome"] == "timeout"

        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99502", version=1, now_ms=150, policy=policy
        )
        assert ev_b["repositories"] == []
        assert (
            ev_b["repository_status"]["unavailable_reason"]
            == "unverified_version_provenance"
        )
        history_b = ev_b["repository_status"]["declaration_history"]
        assert len(history_b) == 1
        assert history_b[0]["active"] is True
        assert [o["stars"] for o in history_b[0]["observations"]] == [5]
        assert history_b[0]["observations"][0]["observed_at"] == 110
        assert history_b[0]["latest_attempt"]["outcome"] == "timeout"

        # Verified refresh promotes paper B and retains legacy metadata in history.
        refresh = _record_meta(
            c,
            arxiv_id="2612.99502",
            version=1,
            now_ms=200,
            comments=(
                "Accepted at MLSys 2026. Code: https://github.com/Legacy/Repo"
            ),
        )
        assert refresh.accepted is True
        ev_b2 = project_paper_evidence(
            c, arxiv_id="2612.99502", version=1, now_ms=201, policy=policy
        )
        assert ev_b2["recorded_publication"]["current"] is True
        assert ev_b2["recorded_publication"]["identity_provenance"] == "verified_exact"
        assert [
            entry["identity_provenance"]
            for entry in ev_b2["recorded_publication"]["history"]
        ] == ["verified_exact", "legacy_unverified"]
        assert ev_b2["repositories"][0]["current"] is True
        assert ev_b2["repositories"][0]["stars"] == 5
        assert len(ev_b2["repository_status"]["declaration_history"]) == 1

        # Replaying the migrated 429 token after its deadline cannot arm a new wait.
        pub_before_replay = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        replay = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "5"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=77,
            policy=policy,
        )
        assert replay.duplicate is True and replay.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 2000 and state.retry_at == 2000
        assert state.revision == 9
        assert state.failure_token_cutoff == 77
        assert provider_wait_until(
            c, SEMANTIC_SCHOLAR_SOURCE, now_ms=5000
        ) is None

        # Every pre-upgrade token at or below the v2 cutoff stays stale and cannot extend
        # deadlines or rewrite provider state.
        older_pre_upgrade = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "5"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=1,
            policy=policy,
        )
        assert older_pre_upgrade.stale is True
        assert older_pre_upgrade.accepted is False
        assert older_pre_upgrade.duplicate is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 2000 and state.retry_at == 2000
        assert state.revision == 9
        assert state.failure_token_cutoff == 77
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_replay
        assert get_citation_attempt(c, "2612.99501") is None
        stale_transient = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "5"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=1,
            policy=policy,
        )
        assert stale_transient.stale is True
        assert stale_transient.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 2000 and state.retry_at == 2000
        assert state.revision == 9
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_replay
        assert get_citation_attempt(c, "2612.99501") is None

        # Tokens above the cutoff dispatch independently, including out-of-order arrivals.
        new_token = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "10"}),
                "2612.99501",
            ),
            now_ms=5000,
            fetch_token=78,
            policy=policy,
        )
        assert new_token.accepted is False and new_token.stale is False
        assert new_token.duplicate is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.paused_until == 15_000 and state.retry_at == 15_000
        assert state.last_failure_token == 78
        assert state.failure_token_cutoff == 77

        auth_late_token = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=401, headers={"Retry-After": "20"}),
                "2612.99501",
            ),
            now_ms=6000,
            fetch_token=90,
            policy=policy,
        )
        assert auth_late_token.accepted is False
        rate_out_of_order = commit_citation_outcome(
            c,
            arxiv_id="2612.99501",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=429, headers={"Retry-After": "30"}),
                "2612.99501",
            ),
            now_ms=6001,
            fetch_token=80,
            policy=policy,
        )
        assert rate_out_of_order.accepted is False
        assert rate_out_of_order.duplicate is False
        assert rate_out_of_order.stale is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.last_failure_token == 90
        assert state.last_outcome == "authorization_failure"
        assert state.paused_until == 36_001 and state.retry_at == 36_001
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 4
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before_replay
        assert get_citation_attempt(c, "2612.99501") is None
    finally:
        ref.close()
        c.close()

    rep_rerun = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep_rerun.actions.values())
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).failure_token_cutoff == 77
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_observations"
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_provider_attempts"
        ).fetchone()[0] == 4
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id IN ('2612.99501','2612.99502')")
            c.execute("DELETE FROM papers WHERE arxiv_id IN ('2612.99501','2612.99502')")
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_observations"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events"
        ).fetchone()[0] == 0
        pruned = prune_unreferenced_repository_evidence(c)
        assert pruned["observations_deleted"] >= 1
        assert pruned["attempt_events_deleted"] >= 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_github_strict_paths_and_cross_repository_outcome_rejection(
    isolated_env: dict[str, Path],
) -> None:
    reject_decls = (
        "https://github.com/demo/project/..",
        "https://github.com/demo/project/.",
        "https://github.com/demo/project;",
        "https://github.com/demo/project;other",
        "https://github.com:/demo/project",
        "https://github.com:bad/demo/project",
    )
    for text in reject_decls:
        assert parse_github_declarations(text) == (), text
    assert [d.key for d in parse_github_declarations(
        "See https://github.com/demo/project. and https://github.com/demo/project,"
    )] == ["demo/project"]

    requested = canonical_repository_from_identity("demo/project")
    allowed = classify_github_repository_response(
        ProviderResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/demo/project"},
        ),
        requested,
    )
    assert allowed.outcome == "redirect_allowed"
    assert allowed.redirect_url == "https://api.github.com/repos/demo/project"
    for location in (
        "https://api.github.com:/repos/demo/project",
        "https://api.github.com:bad/repos/demo/project",
        "https://api.github.com/repos/demo/project;",
        "https://api.github.com/repos/demo/project/..",
    ):
        rejected = classify_github_repository_response(
            ProviderResponse(status=302, headers={"Location": location}), requested
        )
        assert rejected.outcome == "redirect_rejected", location

    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99701")
        _record_meta(
            c,
            arxiv_id="2612.99701",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        demo_decl, _demo_assoc = _binding_ids(c, "2612.99701", "demo/project")
        current = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok("Demo/Project", stargazers_count=5), "Demo/Project"
            ),
            now_ms=NOW + 2,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            declaration_id=demo_decl,
        )
        assert current.accepted is True
        attempt_before = get_repository_attempt(c, "demo/project")
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        wrong_repo_outcome = classify_github_repository_response(
            ProviderResponse(status=451, body={"message": "legal"}),
            "Other/Project",
        )
        assert wrong_repo_outcome.canonical_repo == "other/project"
        wrong_commit = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=wrong_repo_outcome,
            now_ms=NOW + 3,
            fetch_token=allocate_fetch_token(c, NOW + 2),
            declaration_id=demo_decl,
        )
        assert wrong_commit.accepted is False
        assert wrong_commit.details["reason"] == "outcome_request_mismatch"
        assert get_repository_attempt(c, "demo/project") == attempt_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        ev = project_paper_evidence(
            c, arxiv_id="2612.99701", version=1, now_ms=NOW + 4
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 5
        assert ev["repositories"][0]["state"] == "current"
    finally:
        c.close()


def test_association_history_reuse_closure_and_latest_attempt_token_ordering(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        for pid in ("2612.99801", "2612.99802", "2612.99803", "2612.99804"):
            _seed_paper(c, pid)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        _record_meta(
            c,
            arxiv_id="2612.99801",
            version=1,
            now_ms=100,
            comments="Code: https://github.com/Shared/Reuse",
        )
        reuse_decl, _reuse_assoc = _binding_ids(c, "2612.99801", "shared/reuse")
        initial_obs = commit_repository_outcome(
            c,
            repo_key="Shared/Reuse",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Reuse", stargazers_count=5), "Shared/Reuse"
            ),
            now_ms=110,
            fetch_token=allocate_fetch_token(c, 109),
            declaration_id=reuse_decl,
            policy=policy,
        )
        assert initial_obs.accepted is True

        # Paper B declares the same repo at 120; it reuses the accepted observation from 110.
        _record_meta(
            c,
            arxiv_id="2612.99802",
            version=1,
            now_ms=120,
            comments="Code: https://github.com/Shared/Reuse",
        )
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99802", version=1, now_ms=121, policy=policy
        )
        assert ev_b["repositories"][0]["current"] is True
        assert ev_b["repositories"][0]["stars"] == 5
        hist_b = ev_b["repository_status"]["declaration_history"]
        assert len(hist_b) == 1
        assert [o["stars"] for o in hist_b[0]["observations"]] == [5]
        assert hist_b[0]["observations"][0]["observed_at"] == 110
        assert hist_b[0]["latest_attempt"]["outcome"] == "accessible"

        # Closing B's association freezes its linked evidence.
        _record_meta(
            c,
            arxiv_id="2612.99802",
            version=1,
            now_ms=130,
            comments="Removed link",
        )
        refreshed = commit_repository_outcome(
            c,
            repo_key="Shared/Reuse",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/Reuse", stargazers_count=9), "Shared/Reuse"
            ),
            now_ms=140,
            fetch_token=allocate_fetch_token(c, 139),
            declaration_id=reuse_decl,
            policy=policy,
        )
        assert refreshed.accepted is True
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99801", version=1, now_ms=141, policy=policy
        )
        assert ev_a["repositories"][0]["stars"] == 9
        ev_b_closed = project_paper_evidence(
            c, arxiv_id="2612.99802", version=1, now_ms=141, policy=policy
        )
        hist_b_closed = ev_b_closed["repository_status"]["declaration_history"]
        assert hist_b_closed[0]["ended_at"] == 130
        assert [o["stars"] for o in hist_b_closed[0]["observations"]] == [5]
        assert hist_b_closed[0]["latest_attempt"]["outcome"] == "accessible"
        assert len(hist_b_closed[0]["outcomes"]) == 1

        # Higher-token timeout committed first, lower-token definitive 451 later:
        # latest attempt stays timeout by fetch token while definitive state is retained.
        _record_meta(
            c,
            arxiv_id="2612.99803",
            version=1,
            now_ms=200,
            comments="Code: https://github.com/Order/Repo",
        )
        order_decl, _order_assoc = _binding_ids(c, "2612.99803", "order/repo")
        low = allocate_fetch_token(c, 210)
        high = allocate_fetch_token(c, 211)
        assert low < high
        timeout = commit_repository_outcome(
            c,
            repo_key="Order/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), "Order/Repo"
            ),
            now_ms=220,
            fetch_token=high,
            declaration_id=order_decl,
            policy=policy,
        )
        assert timeout.accepted is True
        definitive = commit_repository_outcome(
            c,
            repo_key="Order/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}), "Order/Repo"
            ),
            now_ms=230,
            fetch_token=low,
            declaration_id=order_decl,
            policy=policy,
        )
        assert definitive.accepted is True
        assert get_repository_attempt(c, "order/repo").last_outcome == "timeout"
        ev_order = project_paper_evidence(
            c, arxiv_id="2612.99803", version=1, now_ms=231, policy=policy
        )
        entry = ev_order["repository_status"]["declaration_history"][0]
        assert entry["latest_attempt"]["outcome"] == "timeout"
        assert entry["latest_attempt"]["fetch_token"] == high
        assert entry["definitive"]["outcome"] == "inaccessible"
        assert entry["definitive"]["reason"] == "legal_block"
        assert {item["outcome"] for item in entry["outcomes"]} == {
            "timeout",
            "inaccessible",
        }
        assert ev_order["repositories"][0]["state"] == "inaccessible"

        # Reverse order: lower-token definitive first, higher-token timeout later.
        _record_meta(
            c,
            arxiv_id="2612.99804",
            version=1,
            now_ms=300,
            comments="Code: https://github.com/Order/Two",
        )
        order_two_decl, _order_two_assoc = _binding_ids(
            c, "2612.99804", "order/two"
        )
        low2 = allocate_fetch_token(c, 310)
        high2 = allocate_fetch_token(c, 311)
        first_def = commit_repository_outcome(
            c,
            repo_key="Order/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=404, body={"message": "gone"}), "Order/Two"
            ),
            now_ms=320,
            fetch_token=low2,
            declaration_id=order_two_decl,
            policy=policy,
        )
        assert first_def.accepted is True
        later_timeout = commit_repository_outcome(
            c,
            repo_key="Order/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"), "Order/Two"
            ),
            now_ms=330,
            fetch_token=high2,
            declaration_id=order_two_decl,
            policy=policy,
        )
        assert later_timeout.accepted is True
        ev_order2 = project_paper_evidence(
            c, arxiv_id="2612.99804", version=1, now_ms=331, policy=policy
        )
        entry2 = ev_order2["repository_status"]["declaration_history"][0]
        assert entry2["latest_attempt"]["outcome"] == "timeout"
        assert entry2["latest_attempt"]["fetch_token"] == high2
        assert entry2["definitive"]["outcome"] == "inaccessible"
        assert entry2["definitive"]["reason"] == "private_or_missing"
    finally:
        c.close()


def test_semantic_scholar_401_with_quota_header_stays_authorization_failure(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.99901")
        policy = FreshnessPolicy(auth_pause_ms=60_000, rate_limit_pause_ms=1_000)
        outcome = classify_semantic_scholar_response(
            ProviderResponse(
                status=401,
                headers={
                    "Retry-After": "10",
                    "X-RateLimit-Remaining": "0",
                },
                body={"error": "Invalid API key"},
            ),
            "2612.99901",
            now_ms=NOW,
        )
        assert outcome.outcome == "authorization_failure"
        assert outcome.authorization_failure is True
        assert outcome.rate_limited is False
        assert outcome.retry_after_ms == 10_000
        result = commit_citation_outcome(
            c,
            arxiv_id="2612.99901",
            outcome=outcome,
            now_ms=NOW + 5,
            fetch_token=allocate_fetch_token(c, NOW + 4),
            policy=policy,
        )
        assert result.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.last_outcome == "authorization_failure"
        assert state.health == "paused"
        assert state.paused_until == NOW + 5 + 10_000
        assert get_citation_attempt(c, "2612.99901") is None
        assert list_citation_observations(c, "2612.99901") == []
    finally:
        c.close()


def test_malformed_reset_and_pushed_at_inputs_do_not_abort_collection(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(rate_limit_pause_ms=7_000, transient_retry_ms=3_000)
        from quality.publication_state import configure_publication_policy

        configure_publication_policy(c, policy)
        _seed_paper(c, "2612.99911")
        _seed_paper(c, "2612.99912")
        _record_meta(
            c,
            arxiv_id="2612.99912",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Malformed/Repo",
        )
        malformed_decl, _malformed_assoc = _binding_ids(
            c, "2612.99912", "malformed/repo"
        )
        weird_reset = classify_semantic_scholar_response(
            ProviderResponse(
                status=429,
                headers={"X-RateLimit-Reset": "²"},
            ),
            "2612.99911",
            now_ms=NOW,
        )
        assert weird_reset.outcome == "rate_limited"
        assert weird_reset.retry_after_ms is None
        weird_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.99911",
            outcome=weird_reset,
            now_ms=NOW + 2,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            policy=policy,
        )
        assert weird_commit.accepted is False
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 2 + 7_000

        for bad_pushed_at in (
            "yesterday",
            "2026-12-01T12:00:00Z" + "\ud800",
            "2026-12-01",
            "2026-12-01X12:00:00Z",
            12345,
        ):
            malformed = classify_github_repository_response(
                _gh_ok("Malformed/Repo", pushed_at=bad_pushed_at), "Malformed/Repo"
            )
            assert malformed.outcome == "malformed", bad_pushed_at
            assert malformed.reason == "invalid_pushed_at"
            malformed_commit = commit_repository_outcome(
                c,
                repo_key="Malformed/Repo",
                outcome=malformed,
                now_ms=NOW + 10,
                fetch_token=allocate_fetch_token(c, NOW + 9),
                declaration_id=malformed_decl,
                policy=policy,
            )
            assert list_repository_observations(c, "malformed/repo") == []
            assert get_repository_attempt(c, "malformed/repo").last_outcome == "malformed"
            assert malformed_commit.accepted is True
            # Clear attempt/token state for the next malformed fixture without changing provider waits.
            with write_tx(c):
                c.execute("DELETE FROM quality_repository_attempt_events WHERE repo_key='malformed/repo'")
                c.execute("DELETE FROM quality_repository_attempts WHERE repo_key='malformed/repo'")

        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Malformed/Repo",
                now_ms=NOW + 20,
                pushed_at="yesterday",
                fetch_token=allocate_fetch_token(c, NOW + 19),
            )
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Malformed/Repo",
                now_ms=NOW + 21,
                pushed_at="2026-12-01T12:00:00Z" + "\ud800",
                fetch_token=allocate_fetch_token(c, NOW + 20),
            )
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="Malformed/Repo",
                now_ms=NOW + 22,
                pushed_at="2026-12-01X12:00:00Z",
                fetch_token=allocate_fetch_token(c, NOW + 21),
                declaration_id=malformed_decl,
            )
        valid = commit_repository_outcome(
            c,
            repo_key="Malformed/Repo",
            outcome=classify_github_repository_response(
                _gh_ok(
                    "Malformed/Repo",
                    stargazers_count=2,
                    pushed_at="2026-12-01T12:00:00Z",
                ),
                "Malformed/Repo",
            ),
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 29),
            declaration_id=malformed_decl,
            policy=policy,
        )
        assert valid.accepted is True
        other_metadata = _record_meta(
            c,
            arxiv_id="2612.99911",
            version=1,
            now_ms=NOW + 31,
            comments="Accepted at MLSys 2026.",
        )
        assert other_metadata.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.99912", version=1, now_ms=NOW + 32, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 2
    finally:
        c.close()


def test_quality_modules_have_no_llm_or_network_client_imports() -> None:
    root = Path(__file__).resolve().parent.parent / "quality"
    forbidden_prefixes = ("ai", "arxiv", "requests", "httpx", "urllib.request", "http.client")
    for path in sorted(root.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), (path, alias.name)
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                assert not module.startswith(forbidden_prefixes), (path, module)


def test_retention_removes_version_scoped_evidence_and_prunes_shared_repository_data(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    c = _validated_store(isolated_env)
    now = NOW
    old_date = "2024-01-02"
    fresh_date = "2025-12-05"
    old_ms = 1_700_000_000_000
    try:
        _seed_paper(c, "2612.97001", paper_date=old_date, seen_ms=old_ms)
        _seed_paper(c, "2612.97002", paper_date=old_date, seen_ms=old_ms)
        _seed_paper(c, "2612.97003", paper_date=fresh_date, seen_ms=now)
        # Expired paper 1 declares unique and shared repositories.
        _record_meta(
            c,
            arxiv_id="2612.97001",
            version=1,
            now_ms=now - 10_000,
            comments=(
                "Code: https://github.com/Unique/Expired "
                "and https://github.com/Shared/Repo"
            ),
        )
        # Expired paper 2 declares its own unique repository.
        _record_meta(
            c,
            arxiv_id="2612.97002",
            version=1,
            now_ms=now - 9_000,
            comments="Code: https://github.com/Second/Expired",
        )
        # Surviving paper declares the shared repository.
        _record_meta(
            c,
            arxiv_id="2612.97003",
            version=1,
            now_ms=now - 8_000,
            comments="Code: https://github.com/Shared/Repo",
        )
        unique_decl, _unique_assoc = _binding_ids(
            c, "2612.97001", "unique/expired"
        )
        shared_decl, _shared_assoc = _binding_ids(
            c, "2612.97003", "shared/repo"
        )
        second_decl, _second_assoc = _binding_ids(
            c, "2612.97002", "second/expired"
        )
        for repo, decl_id in (
            ("Unique/Expired", unique_decl),
            ("Shared/Repo", shared_decl),
            ("Second/Expired", second_decl),
        ):
            record_repository_observation(
                c,
                repo_key=repo,
                now_ms=now - 7_000,
                stars=11,
                declaration_id=decl_id,
            )
        record_citation_observation(
            c,
            arxiv_id="2612.97001",
            citation_count=9,
            returned_arxiv_id="2612.97001",
            now_ms=now - 6_000,
        )
        record_citation_attempt(
            c,
            arxiv_id="2612.97001",
            outcome="timeout",
            now_ms=now - 5_000,
        )
        record_repository_attempt(
            c,
            repo_key="Unique/Expired",
            outcome="timeout",
            now_ms=now - 4_000,
            declaration_id=unique_decl,
        )
    finally:
        c.close()

    commands: list[list[str]] = []

    def _fake_run_cmd(cmd: list[str], **kwargs: Any) -> Any:
        import subprocess

        commands.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    rc, report = run_retention(
        db_path=isolated_env["db_path"],
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        dry_run=False,
        current_profile="prof",
        run_cmd=_fake_run_cmd,
        now_ms_fn=lambda: now,
    )
    assert rc == 0, report
    assert report["status"] == "ok"
    assert report["deleted_papers"] == 2

    c = conn(db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"])
    try:
        for pid in ("2612.97001", "2612.97002"):
            assert c.execute(
                "SELECT COUNT(*) FROM papers WHERE arxiv_id=?", (pid,)
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_citation_observations WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_citation_attempts WHERE arxiv_id=?",
                (pid,),
            ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key IN ('unique/expired','second/expired')"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempts WHERE repo_key='unique/expired'"
        ).fetchone()[0] == 0
        # Repository observation shared with a surviving paper remains.
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_observations WHERE repo_key='shared/repo'"
        ).fetchone()[0] == 1
        ev = project_paper_evidence(
            c, arxiv_id="2612.97003", version=1, now_ms=now
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 11
    finally:
        c.close()


def test_populated_schema_v3_upgrade_keeps_legacy_declarations_and_validates_facts(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    _downgrade_to_v3_schema(db_path)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=ON")
        for pid in ("2612.99601", "2612.99602"):
            _raw_seed_paper_version(raw, pid, NOW)
        raw.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 30, 10, ?)""",
            (NOW,),
        )
        # Legacy v3 parser accepted a declaration inferred from an invalid dotted path.
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99601', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/demo/project/..',
                         NULL, NULL, 100, 'arxiv', 'arxiv_metadata_v1', 1, 1)"""
        )
        obs_a = int(
            raw.execute(
                "SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0]
        )
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99601', 1, 'demo/project',
                         'https://github.com/demo/project', 100)""",
            (obs_a,),
        )
        raw.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision,
                   ended_at, ended_observation_id, ended_revision
               ) VALUES ('2612.99601', 1, 'demo/project',
                         'https://github.com/demo/project', 100, ?, 1,
                         NULL, NULL, NULL)""",
            (obs_a,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('demo/project', 'https://github.com/demo/project',
                         0, 3, 1, 'yesterday', 110, 'github', 'github_repo_v1', 2, 2)"""
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES ('2612.99602', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/Valid/Repo',
                         NULL, NULL, 120, 'arxiv', 'arxiv_metadata_v1', 3, 3)"""
        )
        obs_b = int(
            raw.execute(
                "SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0]
        )
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99602', 1, 'valid/repo',
                         'https://github.com/Valid/Repo', 120)""",
            (obs_b,),
        )
        raw.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision,
                   ended_at, ended_observation_id, ended_revision
               ) VALUES ('2612.99602', 1, 'valid/repo',
                         'https://github.com/Valid/Repo', 120, ?, 3,
                         NULL, NULL, NULL)""",
            (obs_b,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('valid/repo', 'https://github.com/Valid/Repo',
                         0, 9, 2, '2026-12-01T12:00:00Z', 130,
                         'github', 'github_repo_v1', 4, 4)"""
        )
        raw.commit()
    finally:
        raw.close()

    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_repository_association_observations"] == "CREATE"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute(
            """SELECT COUNT(*) FROM quality_arxiv_metadata_observations
               WHERE identity_provenance='verified_exact'"""
        ).fetchone()[0] == 2
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in c.execute(
                "SELECT declaration_provenance FROM quality_repository_declarations"
            ).fetchall()
        )
        assert all(
            row["declaration_provenance"] == "legacy_unverified"
            for row in c.execute(
                "SELECT declaration_provenance FROM quality_repository_associations"
            ).fetchall()
        )
        facts = {
            row["repo_key"]: (row["fact_provenance"], row["pushed_at"])
            for row in c.execute(
                "SELECT repo_key, fact_provenance, pushed_at FROM quality_repository_observations"
            ).fetchall()
        }
        assert facts == {
            "demo/project": ("legacy_unverified", None),
            "valid/repo": ("verified_exact", "2026-12-01T12:00:00Z"),
        }

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=150, policy=policy
        )
        assert ev_a["recorded_publication"]["current"] is True
        assert ev_a["recorded_publication"]["identity_provenance"] == "verified_exact"
        assert ev_a["repositories"] == []
        assert (
            ev_a["repository_status"]["unavailable_reason"]
            == "unverified_declaration_provenance"
        )
        hist_a = ev_a["repository_status"]["declaration_history"][0]
        assert hist_a["declaration_provenance"] == "legacy_unverified"
        assert hist_a["observations"][0]["pushed_at"] is None
        assert hist_a["observations"][0]["fact_provenance"] == "legacy_unverified"
        assert hist_a["observations"][0]["facts_scope"] == "repository"

        ev_b = project_paper_evidence(
            c, arxiv_id="2612.99602", version=1, now_ms=150, policy=policy
        )
        assert ev_b["recorded_publication"]["current"] is True
        assert ev_b["repositories"] == []
        assert (
            ev_b["repository_status"]["unavailable_reason"]
            == "unverified_declaration_provenance"
        )
        hist_b = ev_b["repository_status"]["declaration_history"][0]
        assert hist_b["observations"][0]["fact_provenance"] == "verified_exact"

        # Verified metadata refresh promotes the association/declaration, but the invalid
        # migrated fact stays legacy history until a verified repository response arrives.
        refresh_a = _record_meta(
            c,
            arxiv_id="2612.99601",
            version=1,
            now_ms=200,
            comments="Accepted at MLSys 2026. Code: https://github.com/demo/project",
        )
        assert refresh_a.accepted is True
        ev_a2 = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=201, policy=policy
        )
        assert ev_a2["recorded_publication"]["current"] is True
        assert len(ev_a2["repositories"]) == 1
        assert ev_a2["repositories"][0]["current"] is False
        assert (
            ev_a2["repositories"][0]["unavailable_reason"]
            == "unverified_repository_facts"
        )
        assert (
            ev_a2["repository_status"]["declaration_history"][0][
                "declaration_provenance"
            ]
            == "verified_exact"
        )

        decl_a, assoc_a = _binding_ids(c, "2612.99601", "demo/project")
        new_repo = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok(
                    "Demo/Project",
                    stargazers_count=12,
                    pushed_at="2026-12-15T09:30:00Z",
                ),
                "Demo/Project",
            ),
            now_ms=210,
            fetch_token=allocate_fetch_token(c, 209),
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert new_repo.accepted is True
        ev_a3 = project_paper_evidence(
            c, arxiv_id="2612.99601", version=1, now_ms=211, policy=policy
        )
        repo_a3 = ev_a3["repositories"][0]
        assert repo_a3["current"] is True and repo_a3["stars"] == 12
        assert repo_a3["pushed_at"] == "2026-12-15T09:30:00Z"
        assert [
            entry["fact_provenance"] for entry in repo_a3["history"]
        ] == ["verified_exact", "legacy_unverified"]
        assert [entry["pushed_at"] for entry in repo_a3["history"]] == [
            "2026-12-15T09:30:00Z",
            None,
        ]

        # Valid migrated facts become current after the verified metadata refresh.
        refresh_b = _record_meta(
            c,
            arxiv_id="2612.99602",
            version=1,
            now_ms=220,
            comments="Accepted at MLSys 2026. Code: https://github.com/Valid/Repo",
        )
        assert refresh_b.accepted is True
        ev_b2 = project_paper_evidence(
            c, arxiv_id="2612.99602", version=1, now_ms=221, policy=policy
        )
        assert ev_b2["repositories"][0]["current"] is True
        assert ev_b2["repositories"][0]["stars"] == 9
        assert ev_b2["repositories"][0]["pushed_at"] == "2026-12-01T12:00:00Z"
        assert ev_b2["repositories"][0]["declaration_provenance"] == "verified_exact"
        assert ev_b2["repository_status"]["declaration_history"][0][
            "declaration_provenance"
        ] == "verified_exact"
    finally:
        ref.close()
        c.close()

    rep_rerun = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep_rerun.actions.values())


def test_populated_schema_v4_upgrade_rejects_cross_separator_timestamp_and_promotes_refresh(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    _downgrade_to_v4_schema(db_path)
    raw = sqlite3.connect(str(db_path))
    try:
        raw.execute("PRAGMA foreign_keys=ON")
        _raw_seed_paper_version(raw, "2612.99603", NOW)
        raw.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 20, 10, ?)""",
            (NOW,),
        )
        raw.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision,
                   identity_provenance
               ) VALUES ('2612.99603', 1,
                         'Accepted at MLSys 2026. Code: https://github.com/X/Y',
                         NULL, NULL, 100, 'arxiv', 'arxiv_metadata_v1', 1, 1,
                         'verified_exact')"""
        )
        obs_id = int(
            raw.execute(
                "SELECT MAX(observation_id) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0]
        )
        raw.execute(
            """INSERT INTO quality_repository_declarations (
                   observation_id, arxiv_id, version, repo_key, declared_url, declared_at
               ) VALUES (?, '2612.99603', 1, 'x/y',
                         'https://github.com/X/Y', 100)""",
            (obs_id,),
        )
        raw.execute(
            """INSERT INTO quality_repository_associations (
                   arxiv_id, version, repo_key, declared_url, started_at,
                   started_observation_id, started_revision,
                   ended_at, ended_observation_id, ended_revision
               ) VALUES ('2612.99603', 1, 'x/y', 'https://github.com/X/Y',
                         100, ?, 1, NULL, NULL, NULL)""",
            (obs_id,),
        )
        raw.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES ('x/y', 'https://github.com/X/Y',
                         0, 4, 1, '2026-12-01X12:00:00Z', 110,
                         'github', 'github_repo_v1', 2, 2)"""
        )
        raw.commit()
    finally:
        raw.close()

    rep = initialize_database(db_path=db_path, store_dir=store_dir)
    assert rep.actions["quality_repository_observations"] == "ALTER"
    c = conn(db_path=db_path, store_dir=store_dir)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert c.execute(
            """SELECT identity_provenance FROM quality_arxiv_metadata_observations"""
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_declarations"""
        ).fetchone()[0] == "legacy_unverified"
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_associations"""
        ).fetchone()[0] == "legacy_unverified"
        migrated_fact = c.execute(
            """SELECT fact_provenance, pushed_at FROM quality_repository_observations"""
        ).fetchone()
        assert migrated_fact["fact_provenance"] == "legacy_unverified"
        assert migrated_fact["pushed_at"] is None

        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.99603", version=1, now_ms=150, policy=policy
        )
        assert ev["recorded_publication"]["current"] is True
        assert ev["recorded_publication"]["identity_provenance"] == "verified_exact"
        assert ev["repositories"] == []
        assert (
            ev["repository_status"]["unavailable_reason"]
            == "unverified_declaration_provenance"
        )
        assert (
            ev["repository_status"]["declaration_history"][0]["observations"][0][
                "pushed_at"
            ]
            is None
        )

        refresh = _record_meta(
            c,
            arxiv_id="2612.99603",
            version=1,
            now_ms=200,
            comments="Accepted at MLSys 2026. Code: https://github.com/X/Y",
        )
        assert refresh.accepted is True
        ev2 = project_paper_evidence(
            c, arxiv_id="2612.99603", version=1, now_ms=201, policy=policy
        )
        assert ev2["repositories"][0]["current"] is False
        assert (
            ev2["repositories"][0]["unavailable_reason"]
            == "unverified_repository_facts"
        )

        # Fresh classification and storage reject the old fromisoformat-only separator.
        bad = classify_github_repository_response(
            _gh_ok("X/Y", pushed_at="2026-12-01X12:00:00Z"), "X/Y"
        )
        assert bad.outcome == "malformed"
        assert bad.reason == "invalid_pushed_at"
        decl_id, assoc_id = _binding_ids(c, "2612.99603", "x/y")
        with pytest.raises(ValueError):
            record_repository_observation(
                c,
                repo_key="X/Y",
                now_ms=210,
                pushed_at="2026-12-01X12:00:00Z",
                declaration_id=decl_id,
                association_id=assoc_id,
            )

        restored = commit_repository_outcome(
            c,
            repo_key="X/Y",
            outcome=classify_github_repository_response(
                _gh_ok("X/Y", stargazers_count=6), "X/Y"
            ),
            now_ms=220,
            fetch_token=allocate_fetch_token(c, 219),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert restored.accepted is True
        ev3 = project_paper_evidence(
            c, arxiv_id="2612.99603", version=1, now_ms=221, policy=policy
        )
        assert ev3["repositories"][0]["current"] is True
        assert ev3["repositories"][0]["stars"] == 6
        assert ev3["repositories"][0]["pushed_at"] == "2026-12-01T12:00:00Z"

        # Fresh v5 writes record explicit verified provenance on each layer.
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_declarations
               WHERE observation_id=(
                   SELECT MAX(observation_id) FROM quality_repository_declarations
               )"""
        ).fetchone()[0] == "verified_exact"
        assert c.execute(
            """SELECT declaration_provenance FROM quality_repository_associations
               WHERE association_id=?""",
            (assoc_id,),
        ).fetchone()[0] == "verified_exact"
        fact_rows = c.execute(
            """SELECT fact_provenance, pushed_at FROM quality_repository_observations
               ORDER BY observation_id"""
        ).fetchall()
        assert [row["fact_provenance"] for row in fact_rows] == [
            "legacy_unverified",
            "verified_exact",
        ]
    finally:
        ref.close()
        c.close()

    rep_rerun = initialize_database(db_path=db_path, store_dir=store_dir)
    assert all(action == "UNCHANGED" for action in rep_rerun.actions.values())
