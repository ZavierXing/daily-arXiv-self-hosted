"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._quality_evidence_shared import *  # noqa: F401,F403


def test_missing_binding_and_cross_target_dispatch_rejected_before_mutation(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
            auth_pause_ms=60_000,
        )
        for pid in ("2612.97101", "2612.97102", "2612.97103", "2612.97104"):
            _seed_paper(c, pid)
        _record_meta(
            c,
            arxiv_id="2612.97101",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        _record_meta(
            c,
            arxiv_id="2612.97102",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Other/Project",
        )
        _record_meta(
            c,
            arxiv_id="2612.97103",
            version=1,
            now_ms=NOW + 3,
            comments="Code: https://github.com/Shared/Project",
        )
        _record_meta(
            c,
            arxiv_id="2612.97104",
            version=1,
            now_ms=NOW + 4,
            comments="Code: https://github.com/Shared/Project",
        )
        old_c_decl, old_c_assoc = _binding_ids(c, "2612.97103", "shared/project")
        _record_meta(
            c,
            arxiv_id="2612.97103",
            version=1,
            now_ms=NOW + 5,
            comments="No link now",
        )
        decl_a, assoc_a = _binding_ids(c, "2612.97101", "demo/project")
        decl_b, assoc_b = _binding_ids(c, "2612.97102", "other/project")

        pub0 = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        rev0 = c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0]

        # Both lower-level writers and target-scoped dispatch reject missing bindings.
        missing_obs = record_repository_observation(
            c, repo_key="Demo/Project", now_ms=NOW + 10, stars=1
        )
        assert missing_obs.outcome == "declaration_missing"
        assert missing_obs.subject_missing is True
        assert missing_obs.details["reason"] == "binding_required"
        missing_attempt = record_repository_attempt(
            c,
            repo_key="Demo/Project",
            outcome="malformed",
            now_ms=NOW + 11,
        )
        assert missing_attempt.outcome == "declaration_missing"
        assert missing_attempt.subject_missing is True
        missing_commit = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok("Demo/Project", stargazers_count=2**63), "Demo/Project"
            ),
            now_ms=NOW + 12,
            policy=policy,
        )
        assert missing_commit.outcome == "declaration_missing"
        assert missing_commit.subject_missing is True
        missing_success = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=classify_github_repository_response(
                _gh_ok("Demo/Project"), "Demo/Project"
            ),
            now_ms=NOW + 13,
            policy=policy,
        )
        assert missing_success.outcome == "declaration_missing"
        assert missing_success.subject_missing is True
        assert get_provider_state(c, GITHUB_SOURCE) is None
        assert list_repository_observations(c, "demo/project") == []
        assert get_repository_attempt(c, "demo/project") is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub0
        assert c.execute(
            "SELECT revision FROM quality_state WHERE id=1"
        ).fetchone()[0] == rev0

        # A closed association is rejected even when another paper keeps the repo open.
        closed_outcome = classify_github_repository_response(
            ProviderResponse(status=451, body={"message": "legal"}),
            "Shared/Project",
        )
        closed_result = commit_repository_outcome(
            c,
            repo_key="Shared/Project",
            outcome=closed_outcome,
            now_ms=NOW + 14,
            fetch_token=allocate_fetch_token(c, NOW + 14),
            declaration_id=old_c_decl,
            association_id=old_c_assoc,
            policy=policy,
        )
        assert closed_result.outcome == "declaration_missing"
        assert closed_result.subject_missing is True
        unbound_result = commit_repository_outcome(
            c,
            repo_key="Shared/Project",
            outcome=closed_outcome,
            now_ms=NOW + 15,
            fetch_token=allocate_fetch_token(c, NOW + 15),
            policy=policy,
        )
        assert unbound_result.outcome == "declaration_missing"
        assert unbound_result.details["reason"] == "binding_required"
        assert get_repository_attempt(c, "shared/project") is None
        assert list_repository_observations(c, "shared/project") == []

        # A response for Demo/Project that returns Other/Project is bound to Demo/Project
        # as the request target; dispatch to Other/Project is rejected untouched.
        mismatch = classify_github_repository_response(
            _gh_ok("Other/Project"), "Demo/Project"
        )
        assert mismatch.outcome == "identity_mismatch"
        assert mismatch.requested_repo == "demo/project"
        assert mismatch.canonical_repo == "other/project"
        assert mismatch.returned_repo == "other/project"
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        wrong_target = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=mismatch,
            now_ms=NOW + 20,
            fetch_token=allocate_fetch_token(c, NOW + 20),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert wrong_target.accepted is False
        assert wrong_target.outcome == "identity_mismatch"
        assert wrong_target.details["reason"] == "outcome_request_mismatch"
        assert get_repository_attempt(c, "other/project") is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='other/project'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        own_target = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=mismatch,
            now_ms=NOW + 21,
            fetch_token=allocate_fetch_token(c, NOW + 21),
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert own_target.accepted is True
        assert own_target.outcome == "identity_mismatch"
        assert get_repository_attempt(c, "demo/project").last_outcome == "identity_mismatch"
        assert get_repository_attempt(c, "other/project") is None

        # Malformed and definitive outcomes are target-scoped too and do not cross targets.
        provider_before = get_provider_state(c, GITHUB_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        malformed_demo = classify_github_repository_response(
            _gh_ok("Demo/Project", pushed_at="yesterday"), "Demo/Project"
        )
        assert malformed_demo.outcome == "malformed"
        wrong_malformed = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=malformed_demo,
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 30),
            declaration_id=decl_b,
            policy=policy,
        )
        assert wrong_malformed.outcome == "identity_mismatch"
        assert get_provider_state(c, GITHUB_SOURCE) == provider_before
        def_demo = classify_github_repository_response(
            ProviderResponse(status=404, body={"message": "missing"}),
            "Demo/Project",
        )
        wrong_definitive = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=def_demo,
            now_ms=NOW + 31,
            fetch_token=allocate_fetch_token(c, NOW + 31),
            declaration_id=decl_b,
            policy=policy,
        )
        assert wrong_definitive.outcome == "identity_mismatch"
        assert get_repository_attempt(c, "other/project") is None
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        # Provider-wide failures remain target-lifetime independent: they update provider
        # state and wait without mutating a mismatched target attempt.
        transient_outcome = classify_github_repository_response(
            ProviderResponse(status=503, headers={"Retry-After": "5"}),
            "Demo/Project",
        )
        cross_transient = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=transient_outcome,
            now_ms=NOW + 40,
            fetch_token=allocate_fetch_token(c, NOW + 40),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert cross_transient.accepted is False
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 40 + 5_000
        assert get_repository_attempt(c, "other/project") is None
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        auth_outcome = classify_github_repository_response(
            ProviderResponse(status=401, body={"message": "Bad credentials"}),
            "Demo/Project",
        )
        cross_auth = commit_repository_outcome(
            c,
            repo_key="Other/Project",
            outcome=auth_outcome,
            now_ms=NOW + 41,
            fetch_token=allocate_fetch_token(c, NOW + 41),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert cross_auth.accepted is False
        assert get_provider_state(c, GITHUB_SOURCE).last_outcome == "authorization_failure"
        assert get_repository_attempt(c, "other/project") is None

        # Citation target-scoped outcomes require an exact request identity first.
        not_indexed_a = classify_semantic_scholar_response(
            ProviderResponse(status=404, body={"error": "missing"}),
            "2612.97101",
        )
        assert not_indexed_a.requested_arxiv_id == "2612.97101"
        ss_before = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        cross_404 = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=not_indexed_a,
            now_ms=NOW + 50,
            fetch_token=allocate_fetch_token(c, NOW + 50),
            policy=policy,
        )
        assert cross_404.outcome == "identity_mismatch"
        assert cross_404.details["reason"] == "outcome_request_mismatch"
        assert get_citation_attempt(c, "2612.97102") is None
        assert list_citation_observations(c, "2612.97102") == []
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) == ss_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        own_404 = commit_citation_outcome(
            c,
            arxiv_id="2612.97101",
            outcome=not_indexed_a,
            now_ms=NOW + 51,
            fetch_token=allocate_fetch_token(c, NOW + 51),
            policy=policy,
        )
        assert own_404.accepted is True
        assert get_citation_attempt(c, "2612.97101").last_outcome == "not_indexed"
        assert get_citation_attempt(c, "2612.97102") is None

        conflicting_a = classify_semantic_scholar_response(
            _ss_ok("2612.97102", 4), "2612.97101"
        )
        assert conflicting_a.outcome == "conflicting_id"
        cross_conflict = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=conflicting_a,
            now_ms=NOW + 52,
            fetch_token=allocate_fetch_token(c, NOW + 52),
            policy=policy,
        )
        assert cross_conflict.outcome == "identity_mismatch"
        assert get_citation_attempt(c, "2612.97102") is None
        own_conflict = commit_citation_outcome(
            c,
            arxiv_id="2612.97101",
            outcome=conflicting_a,
            now_ms=NOW + 53,
            fetch_token=allocate_fetch_token(c, NOW + 53),
            policy=policy,
        )
        assert own_conflict.accepted is True
        assert get_citation_attempt(c, "2612.97101").last_outcome == "conflicting_id"
        assert get_citation_attempt(c, "2612.97102") is None

        missing_id_a = classify_semantic_scholar_response(
            ProviderResponse(
                status=200, body={"externalIds": {}, "citationCount": 4}
            ),
            "2612.97101",
        )
        assert missing_id_a.outcome == "missing_returned_id"
        no_count_a = classify_semantic_scholar_response(
            ProviderResponse(
                status=200, body={"externalIds": {"ArXiv": "2612.97101"}}
            ),
            "2612.97101",
        )
        assert no_count_a.outcome == "matched_without_count"
        for outcome in (missing_id_a, no_count_a):
            rejected = commit_citation_outcome(
                c,
                arxiv_id="2612.97102",
                outcome=outcome,
                now_ms=NOW + 54,
                fetch_token=allocate_fetch_token(c, NOW + 54),
                policy=policy,
            )
            assert rejected.outcome == "identity_mismatch"
            assert get_citation_attempt(c, "2612.97102") is None

        accepted_a = classify_semantic_scholar_response(
            _ss_ok("2612.97101", 5), "2612.97101"
        )
        cross_accept = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=accepted_a,
            now_ms=NOW + 55,
            fetch_token=allocate_fetch_token(c, NOW + 55),
            policy=policy,
        )
        assert cross_accept.outcome == "identity_mismatch"
        assert list_citation_observations(c, "2612.97102") == []
        assert get_citation_attempt(c, "2612.97102") is None
        own_accept = commit_citation_outcome(
            c,
            arxiv_id="2612.97101",
            outcome=accepted_a,
            now_ms=NOW + 56,
            fetch_token=allocate_fetch_token(c, NOW + 56),
            policy=policy,
        )
        assert own_accept.accepted is True
        assert list_citation_observations(c, "2612.97101")[0].citation_count == 5

        malformed_a = classify_semantic_scholar_response(
            _ss_ok("2612.97101", 2**63), "2612.97101"
        )
        assert malformed_a.outcome == "malformed"
        ss_before = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        cross_malformed = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=malformed_a,
            now_ms=NOW + 57,
            fetch_token=allocate_fetch_token(c, NOW + 57),
            policy=policy,
        )
        assert cross_malformed.outcome == "identity_mismatch"
        assert get_citation_attempt(c, "2612.97102") is None
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) == ss_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        # Outcomes without request identity are rejected for target-scoped writes.
        missing_req_citation = SourceOutcome(
            outcome="not_indexed", reason="not_indexed", no_record=True
        )
        rejected_missing_req = commit_citation_outcome(
            c,
            arxiv_id="2612.97102",
            outcome=missing_req_citation,
            now_ms=NOW + 58,
            fetch_token=53,
            policy=policy,
        )
        assert rejected_missing_req.outcome == "identity_mismatch"
        assert rejected_missing_req.details["reason"] == "missing_request_identity"
        assert get_citation_attempt(c, "2612.97102") is None
        demo_attempt_before = get_repository_attempt(c, "demo/project")
        provider_before = get_provider_state(c, GITHUB_SOURCE)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        missing_req_repo = SourceOutcome(
            outcome="inaccessible",
            reason="private_or_missing",
            definitive_inaccessible=True,
            canonical_repo="other/project",
        )
        rejected_repo_req = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=missing_req_repo,
            now_ms=NOW + 59,
            fetch_token=54,
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert rejected_repo_req.outcome == "identity_mismatch"
        assert rejected_repo_req.details["reason"] == "missing_request_identity"
        assert get_repository_attempt(c, "demo/project") == demo_attempt_before
        assert get_provider_state(c, GITHUB_SOURCE) == provider_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
    finally:
        c.close()


def test_github_fetch_token_conflicts_in_both_orders_and_new_success(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=3_000,
        )
        for pid in ("2612.97201", "2612.97202"):
            _seed_paper(c, pid)
        _record_meta(
            c,
            arxiv_id="2612.97201",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Conflict/One",
        )
        _record_meta(
            c,
            arxiv_id="2612.97202",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Conflict/Two",
        )
        decl_one, assoc_one = _binding_ids(c, "2612.97201", "conflict/one")
        decl_two, assoc_two = _binding_ids(c, "2612.97202", "conflict/two")

        # Definitive first, then conflicting public success with the same token.
        token_one = allocate_fetch_token(c, NOW + 10)
        definitive = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Conflict/One",
            ),
            now_ms=NOW + 11,
            fetch_token=token_one,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert definitive.accepted is True
        attempt_before = get_repository_attempt(c, "conflict/one")
        event_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/one'"
        ).fetchone()[0]
        link_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_one,),
        ).fetchone()[0]
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        conflicting_success = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
            ),
            now_ms=NOW + 12,
            fetch_token=token_one,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert conflicting_success.accepted is False
        assert conflicting_success.outcome == "conflicting_replay"
        assert list_repository_observations(c, "conflict/one") == []
        assert get_repository_attempt(c, "conflict/one") == attempt_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/one'"
        ).fetchone()[0] == event_count_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_one,),
        ).fetchone()[0] == link_count_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        ev = project_paper_evidence(
            c, arxiv_id="2612.97201", version=1, now_ms=NOW + 13, policy=policy
        )
        assert ev["repositories"][0]["state"] == "inaccessible"

        identical_failure = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Conflict/One",
            ),
            now_ms=NOW + 14,
            fetch_token=token_one,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert identical_failure.accepted is False
        assert identical_failure.duplicate is True
        assert get_repository_attempt(c, "conflict/one") == attempt_before
        assert list_repository_observations(c, "conflict/one") == []

        # A new token restores current eligibility.
        token_restore = allocate_fetch_token(c, NOW + 15)
        restored = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
            ),
            now_ms=NOW + 16,
            fetch_token=token_restore,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert restored.accepted is True
        ev = project_paper_evidence(
            c, arxiv_id="2612.97201", version=1, now_ms=NOW + 17, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 7
        assert get_repository_attempt(c, "conflict/one").definitive_outcome is None

        # Success first, then conflicting definitive with the same token.
        token_two = allocate_fetch_token(c, NOW + 20)
        success = commit_repository_outcome(
            c,
            repo_key="Conflict/Two",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/Two", stargazers_count=9), "Conflict/Two"
            ),
            now_ms=NOW + 21,
            fetch_token=token_two,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert success.accepted is True
        observations_before = list_repository_observations(c, "conflict/two")
        attempt_before = get_repository_attempt(c, "conflict/two")
        event_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/two'"
        ).fetchone()[0]
        link_count_before = c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_two,),
        ).fetchone()[0]
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        conflicting_definitive = commit_repository_outcome(
            c,
            repo_key="Conflict/Two",
            outcome=classify_github_repository_response(
                ProviderResponse(status=451, body={"message": "legal"}),
                "Conflict/Two",
            ),
            now_ms=NOW + 22,
            fetch_token=token_two,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert conflicting_definitive.accepted is False
        assert conflicting_definitive.outcome == "conflicting_replay"
        assert list_repository_observations(c, "conflict/two") == observations_before
        assert get_repository_attempt(c, "conflict/two") == attempt_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='conflict/two'"
        ).fetchone()[0] == event_count_before
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_association_events WHERE association_id=?",
            (assoc_two,),
        ).fetchone()[0] == link_count_before
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before
        ev = project_paper_evidence(
            c, arxiv_id="2612.97202", version=1, now_ms=NOW + 23, policy=policy
        )
        assert ev["repositories"][0]["current"] is True
        assert ev["repositories"][0]["stars"] == 9

        # Lower-level writers also reject conflicts under both orders and tokens.
        same_token_changed = record_repository_observation(
            c,
            repo_key="Conflict/Two",
            now_ms=NOW + 24,
            stars=99,
            fetch_token=token_two,
            declaration_id=decl_two,
        )
        assert same_token_changed.accepted is False
        assert same_token_changed.outcome == "conflicting_replay"
        assert list_repository_observations(c, "conflict/two") == observations_before
        same_token_attempt = record_repository_attempt(
            c,
            repo_key="Conflict/Two",
            outcome="malformed",
            now_ms=NOW + 25,
            fetch_token=token_two,
            declaration_id=decl_two,
        )
        assert same_token_attempt.outcome == "conflicting_replay"
        assert get_repository_attempt(c, "conflict/two") == attempt_before
        identical_success = commit_repository_outcome(
            c,
            repo_key="Conflict/Two",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/Two", stargazers_count=9), "Conflict/Two"
            ),
            now_ms=NOW + 26,
            fetch_token=token_two,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert identical_success.duplicate is True
        assert identical_success.accepted is False
        assert list_repository_observations(c, "conflict/two") == observations_before
    finally:
        c.close()


def test_repository_association_history_and_effective_definitive_state(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        for pid in ("2612.97301", "2612.97302", "2612.97303"):
            _seed_paper(c, pid)
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
        )
        _record_meta(
            c,
            arxiv_id="2612.97301",
            version=1,
            now_ms=100,
            comments="Code: https://github.com/Shared/History",
        )
        _record_meta(
            c,
            arxiv_id="2612.97302",
            version=1,
            now_ms=101,
            comments="Code: https://github.com/Shared/History",
        )
        decl_a, assoc_a = _binding_ids(c, "2612.97301", "shared/history")
        decl_b, assoc_b = _binding_ids(c, "2612.97302", "shared/history")
        first = commit_repository_outcome(
            c,
            repo_key="Shared/History",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/History", stargazers_count=1), "Shared/History"
            ),
            now_ms=105,
            fetch_token=allocate_fetch_token(c, 104),
            declaration_id=decl_a,
            association_id=assoc_a,
            policy=policy,
        )
        assert first.accepted is True
        _record_meta(
            c,
            arxiv_id="2612.97301",
            version=1,
            now_ms=110,
            comments="Removed link",
        )
        second = commit_repository_outcome(
            c,
            repo_key="Shared/History",
            outcome=classify_github_repository_response(
                _gh_ok("Shared/History", stargazers_count=2), "Shared/History"
            ),
            now_ms=120,
            fetch_token=allocate_fetch_token(c, 119),
            declaration_id=decl_b,
            association_id=assoc_b,
            policy=policy,
        )
        assert second.accepted is True
        _record_meta(
            c,
            arxiv_id="2612.97301",
            version=1,
            now_ms=130,
            comments="Code: https://github.com/Shared/History",
        )
        ev_a = project_paper_evidence(
            c, arxiv_id="2612.97301", version=1, now_ms=131, policy=policy
        )
        assert ev_a["repositories"][0]["current"] is True
        assert ev_a["repositories"][0]["stars"] == 2
        assert ev_a["repositories"][0]["facts_scope"] == "repository"
        assert [entry["stars"] for entry in ev_a["repositories"][0]["history"]] == [2]
        assert all(
            entry["facts_scope"] == "repository"
            for entry in ev_a["repositories"][0]["history"]
        )
        history_a = ev_a["repository_status"]["declaration_history"]
        assert len(history_a) == 2
        assert [entry["stars"] for entry in history_a[0]["observations"]] == [1]
        assert [entry["stars"] for entry in history_a[1]["observations"]] == [2]
        ev_b = project_paper_evidence(
            c, arxiv_id="2612.97302", version=1, now_ms=131, policy=policy
        )
        assert [entry["stars"] for entry in ev_b["repositories"][0]["history"]] == [
            2,
            1,
        ]
        assert ev_b["repositories"][0]["current"] is True

        # Effective definitive state clears after a higher-token success even when a later
        # transient attempt arrives; past definitive outcomes remain in history.
        _record_meta(
            c,
            arxiv_id="2612.97303",
            version=1,
            now_ms=200,
            comments="Code: https://github.com/Recover/Repo",
        )
        decl_c, assoc_c = _binding_ids(c, "2612.97303", "recover/repo")
        low = allocate_fetch_token(c, 210)
        high = allocate_fetch_token(c, 211)
        assert low < high
        definitive = commit_repository_outcome(
            c,
            repo_key="Recover/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=404, body={"message": "gone"}),
                "Recover/Repo",
            ),
            now_ms=212,
            fetch_token=low,
            declaration_id=decl_c,
            association_id=assoc_c,
            policy=policy,
        )
        assert definitive.accepted is True
        ev_c1 = project_paper_evidence(
            c, arxiv_id="2612.97303", version=1, now_ms=213, policy=policy
        )
        assert ev_c1["repositories"][0]["state"] == "inaccessible"
        entry_c1 = ev_c1["repository_status"]["declaration_history"][0]
        assert entry_c1["definitive"]["outcome"] == "inaccessible"
        assert len(entry_c1["definitive_history"]) == 1

        recovered = commit_repository_outcome(
            c,
            repo_key="Recover/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Recover/Repo", stargazers_count=5), "Recover/Repo"
            ),
            now_ms=214,
            fetch_token=high,
            declaration_id=decl_c,
            association_id=assoc_c,
            policy=policy,
        )
        assert recovered.accepted is True
        ev_c2 = project_paper_evidence(
            c, arxiv_id="2612.97303", version=1, now_ms=215, policy=policy
        )
        assert ev_c2["repositories"][0]["current"] is True
        assert ev_c2["repositories"][0]["stars"] == 5
        entry_c2 = ev_c2["repository_status"]["declaration_history"][0]
        assert entry_c2["definitive"] is None
        assert len(entry_c2["definitive_history"]) == 1
        assert entry_c2["definitive_history"][0]["outcome"] == "inaccessible"
        assert entry_c2["definitive_history"][0]["reason"] == "private_or_missing"

        late_timeout = commit_repository_outcome(
            c,
            repo_key="Recover/Repo",
            outcome=classify_github_repository_response(
                ProviderResponse(status=None, error_class="timeout"),
                "Recover/Repo",
            ),
            now_ms=216,
            fetch_token=allocate_fetch_token(c, 215),
            declaration_id=decl_c,
            association_id=assoc_c,
            policy=policy,
        )
        assert late_timeout.accepted is True
        ev_c3 = project_paper_evidence(
            c, arxiv_id="2612.97303", version=1, now_ms=217, policy=policy
        )
        assert ev_c3["repositories"][0]["current"] is True
        assert ev_c3["repositories"][0]["stars"] == 5
        assert ev_c3["repositories"][0]["latest_attempt"]["outcome"] == "timeout"
        assert ev_c3["repositories"][0]["definitive"] is None
        entry_c3 = ev_c3["repository_status"]["declaration_history"][0]
        assert entry_c3["latest_attempt"]["outcome"] == "timeout"
        assert entry_c3["definitive"] is None
        assert len(entry_c3["definitive_history"]) == 1
        assert {event["outcome"] for event in entry_c3["outcomes"]} == {
            "inaccessible",
            "accessible",
            "timeout",
        }
    finally:
        c.close()


def test_semantic_scholar_403_invalid_key_quota_text_is_authorization_failure(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.97401")
        _seed_paper(c, "2612.97402")
        policy = FreshnessPolicy(auth_pause_ms=60_000, rate_limit_pause_ms=1_000)
        auth = classify_semantic_scholar_response(
            ProviderResponse(
                status=403,
                headers={
                    "Retry-After": "10",
                    "X-RateLimit-Remaining": "0",
                },
                body={"error": "Invalid API key. Quota information is unavailable."},
            ),
            "2612.97401",
            now_ms=NOW,
        )
        assert auth.outcome == "authorization_failure"
        assert auth.authorization_failure is True
        assert auth.rate_limited is False
        assert auth.retry_after_ms == 10_000
        auth_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.97401",
            outcome=auth,
            now_ms=NOW + 5,
            fetch_token=allocate_fetch_token(c, NOW + 4),
            policy=policy,
        )
        assert auth_commit.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None
        assert state.health == "paused"
        assert state.last_outcome == "authorization_failure"
        assert state.last_error_class == "authorization_failure"
        assert state.paused_until == NOW + 5 + 10_000
        assert state.retry_at == NOW + 5 + 10_000
        assert get_citation_attempt(c, "2612.97401") is None
        assert list_citation_observations(c, "2612.97401") == []

        quota = classify_semantic_scholar_response(
            ProviderResponse(
                status=403,
                headers={"Retry-After": "10"},
                body={"error": "Quota exceeded for this API key."},
            ),
            "2612.97402",
            now_ms=NOW + 20,
        )
        assert quota.outcome == "rate_limited"
        assert quota.rate_limited is True
        assert quota.authorization_failure is False
        assert quota.retry_after_ms == 10_000
        quota_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.97402",
            outcome=quota,
            now_ms=NOW + 21,
            fetch_token=allocate_fetch_token(c, NOW + 20),
            policy=policy,
        )
        assert quota_commit.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.health == "paused"
        assert state.last_outcome == "rate_limited"
        assert state.paused_until == NOW + 21 + 10_000
        assert get_citation_attempt(c, "2612.97401") is None
        assert get_citation_attempt(c, "2612.97402") is None
        assert list_citation_observations(c, "2612.97401") == []
        assert list_citation_observations(c, "2612.97402") == []
    finally:
        c.close()


def test_deeply_nested_json_classifies_malformed_and_other_sources_commit(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            citation_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.97501")
        _record_meta(
            c,
            arxiv_id="2612.97501",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Deep/Repo",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.97501", "deep/repo")
        initial_citation = commit_citation_outcome(
            c,
            arxiv_id="2612.97501",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.97501", 3), "2612.97501"
            ),
            now_ms=NOW + 2,
            fetch_token=allocate_fetch_token(c, NOW + 1),
            policy=policy,
        )
        assert initial_citation.accepted is True

        nested_array = "[" * 10_000 + "]" * 10_000
        deep_ss_text = (
            '{"externalIds":{"ArXiv":"2612.97501"},"citationCount":9,"x":'
            + nested_array
            + "}"
        )
        deep_ss = classify_semantic_scholar_response(
            ProviderResponse(status=200, text=deep_ss_text), "2612.97501"
        )
        assert deep_ss.outcome == "malformed"
        assert deep_ss.reason == "invalid_json"
        assert deep_ss.accepted is False
        deep_ss_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.97501",
            outcome=deep_ss,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        assert deep_ss_commit.accepted is True
        assert [o.citation_count for o in list_citation_observations(c, "2612.97501")] == [3]
        assert get_citation_attempt(c, "2612.97501").last_outcome == "malformed"

        deep_ss_body: dict[str, Any] = {
            "externalIds": {"ArXiv": "2612.97501"},
            "citationCount": 9,
            "extra": [],
        }
        current = deep_ss_body["extra"]
        for _ in range(5_000):
            nxt: list[Any] = []
            current.append(nxt)
            current = nxt
        deep_ss_dict = classify_semantic_scholar_response(
            ProviderResponse(status=200, body=deep_ss_body), "2612.97501"
        )
        assert deep_ss_dict.outcome == "malformed"
        assert deep_ss_dict.reason == "invalid_json"

        repo_ok = commit_repository_outcome(
            c,
            repo_key="Deep/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Deep/Repo", stargazers_count=8), "Deep/Repo"
            ),
            now_ms=NOW + 20,
            fetch_token=allocate_fetch_token(c, NOW + 19),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert repo_ok.accepted is True
        repo_observations_before = list_repository_observations(c, "deep/repo")
        assert len(repo_observations_before) == 1

        deep_gh_text = (
            '{"full_name":"Deep/Repo","private":false,"archived":false,"x":'
            + nested_array
            + "}"
        )
        deep_gh = classify_github_repository_response(
            ProviderResponse(status=200, text=deep_gh_text), "Deep/Repo"
        )
        assert deep_gh.outcome == "malformed"
        assert deep_gh.reason == "invalid_json"
        assert deep_gh.accepted is False
        deep_gh_commit = commit_repository_outcome(
            c,
            repo_key="Deep/Repo",
            outcome=deep_gh,
            now_ms=NOW + 30,
            fetch_token=allocate_fetch_token(c, NOW + 29),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert deep_gh_commit.accepted is True
        assert list_repository_observations(c, "deep/repo") == repo_observations_before
        assert get_repository_attempt(c, "deep/repo").last_outcome == "malformed"

        deep_gh_body: dict[str, Any] = {
            "full_name": "Deep/Repo",
            "private": False,
            "archived": False,
            "extra": [],
        }
        current = deep_gh_body["extra"]
        for _ in range(5_000):
            nxt: list[Any] = []
            current.append(nxt)
            current = nxt
        deep_gh_dict = classify_github_repository_response(
            ProviderResponse(status=200, body=deep_gh_body), "Deep/Repo"
        )
        assert deep_gh_dict.outcome == "malformed"
        assert deep_gh_dict.reason == "invalid_json"

        # Existing evidence is intact and a valid write from another source still commits.
        ev_before = project_paper_evidence(
            c, arxiv_id="2612.97501", version=1, now_ms=NOW + 31, policy=policy
        )
        assert ev_before["citation_count"]["current"] is True
        assert ev_before["citation_count"]["count"] == 3
        assert ev_before["repositories"][0]["current"] is True
        assert ev_before["repositories"][0]["stars"] == 8

        citation_ok = commit_citation_outcome(
            c,
            arxiv_id="2612.97501",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.97501", 4), "2612.97501"
            ),
            now_ms=NOW + 40,
            fetch_token=allocate_fetch_token(c, NOW + 39),
            policy=policy,
        )
        assert citation_ok.accepted is True
        ev_after = project_paper_evidence(
            c, arxiv_id="2612.97501", version=1, now_ms=NOW + 41, policy=policy
        )
        assert ev_after["citation_count"]["current"] is True
        assert ev_after["citation_count"]["count"] == 4
        assert ev_after["repositories"][0]["current"] is True
        assert ev_after["repositories"][0]["stars"] == 8
    finally:
        c.close()


def test_schema_v5_released_v1_upgrade_and_fail_closed_markers(
    isolated_env: dict[str, Path], tmp_path: Path
) -> None:
    # Fresh creation remains canonical v5.
    fresh_store = tmp_path / "fresh_v5"
    initialize_database(db_path=fresh_store / "store.sqlite3", store_dir=fresh_store)
    fresh = conn(db_path=fresh_store / "store.sqlite3", store_dir=fresh_store)
    ref = _build_reference_db()
    try:
        assert (
            fresh.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0]
            == TARGET_SCHEMA_VERSION
            == "5"
        )
        assert _validate_target_schema(fresh, ref) == []
    finally:
        ref.close()
        fresh.close()

    # Positive released-v1 fixture is built from the checked-in released v1 DDL, not by
    # downgrading a v5 database, and preserves seeded released data through upgrade.
    v1_store = tmp_path / "released_v1"
    v1_db = _create_released_v1_store(v1_store, tmp_path, marker="1", seed=True)
    report = initialize_database(db_path=v1_db, store_dir=v1_store)
    assert report.actions["quality_state"] == "CREATE"
    assert report.actions["quality_repository_associations"] == "CREATE"
    c = conn(db_path=v1_db, store_dir=v1_store)
    ref = _build_reference_db()
    try:
        assert _validate_target_schema(c, ref) == []
        assert (
            c.execute(
                "SELECT value FROM schema_meta WHERE key='target_schema_version'"
            ).fetchone()[0]
            == "5"
        )
        assert tuple(
            c.execute(
                """SELECT arxiv_id, paper_date, latest_version FROM papers
                   WHERE arxiv_id='2612.90111'"""
            ).fetchone()
        ) == ("2612.90111", "2026-12-10", 1)
        assert tuple(
            c.execute(
                """SELECT title, summary, content_source FROM paper_versions
                   WHERE arxiv_id='2612.90111' AND version=1"""
            ).fetchone()
        ) == ("Released title", "Released summary", "arxiv_api")
        assert tuple(
            c.execute(
                """SELECT decision, relevance, payload_json FROM analysis_results
                   WHERE arxiv_id='2612.90111' AND version=1"""
            ).fetchone()
        ) == ("INCLUDE", 4, '{"summary":"kept"}')
        assert tuple(
            c.execute(
                "SELECT paper_date, updated_at FROM publisher_dirty_dates"
            ).fetchone()
        ) == ("2026-12-10", 2000)
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        ref.close()
        c.close()
    rerun = initialize_database(db_path=v1_db, store_dir=v1_store)
    assert all(action == "UNCHANGED" for action in rerun.actions.values())

    # Missing marker on a populated v5 database fails before changing bytes/mode.
    missing_store = tmp_path / "missing_marker"
    missing_db = _create_released_v1_store(missing_store, tmp_path, marker="1", seed=True)
    initialize_database(db_path=missing_db, store_dir=missing_store)
    raw = sqlite3.connect(str(missing_db))
    try:
        raw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw.execute("PRAGMA journal_mode=DELETE")
        raw.execute("DELETE FROM schema_meta WHERE key='target_schema_version'")
        raw.commit()
    finally:
        raw.close()
    before = _db_state(missing_db)
    with pytest.raises(MigrationError, match="Missing schema version marker"):
        initialize_database(db_path=missing_db, store_dir=missing_store)
    assert _db_state(missing_db) == before

    # Missing schema_meta table on a database with quality tables fails closed.
    no_meta_store = tmp_path / "missing_schema_meta"
    no_meta_db = no_meta_store / "store.sqlite3"
    initialize_database(db_path=no_meta_db, store_dir=no_meta_store)
    raw = sqlite3.connect(str(no_meta_db))
    try:
        raw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw.execute("PRAGMA journal_mode=DELETE")
        raw.execute("DROP TABLE schema_meta")
        raw.commit()
    finally:
        raw.close()
    before = _db_state(no_meta_db)
    with pytest.raises(MigrationError, match="Missing schema metadata"):
        initialize_database(db_path=no_meta_db, store_dir=no_meta_store)
    assert _db_state(no_meta_db) == before

    # Unsupported marker in DELETE journal mode raises without byte or WAL changes.
    unsupported_store = tmp_path / "unsupported_marker"
    unsupported_db = _create_released_v1_store(
        unsupported_store, tmp_path, marker="99", seed=True
    )
    assert _db_state(unsupported_db)[1] == "delete"
    before = _db_state(unsupported_db)
    with pytest.raises(MigrationError, match="Unsupported or corrupt schema version"):
        initialize_database(db_path=unsupported_db, store_dir=unsupported_store)
    assert _db_state(unsupported_db) == before
    assert _db_state(unsupported_db)[1] == "delete"

    # SQLite identifier matching resolves Schema_Meta case-insensitively before WAL.
    case_store = tmp_path / "case_variant_unsupported_marker"
    case_db = _create_released_v1_store(case_store, tmp_path, marker="99", seed=True)
    raw = sqlite3.connect(str(case_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO schema_meta_tmp")
        raw.execute("ALTER TABLE schema_meta_tmp RENAME TO Schema_Meta")
        raw.commit()
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "99"
    finally:
        raw.close()
    assert _db_state(case_db)[1] == "delete"
    before = _db_state(case_db)
    with pytest.raises(MigrationError, match="Unsupported or corrupt schema version"):
        initialize_database(db_path=case_db, store_dir=case_store)
    assert _db_state(case_db) == before
    assert _db_state(case_db)[1] == "delete"

    # A view at the reserved metadata name is corrupt and rejected before WAL.
    view_store = tmp_path / "view_reserved_metadata"
    view_db = _create_released_v1_store(view_store, tmp_path, marker="99", seed=True)
    raw = sqlite3.connect(str(view_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO original_schema_meta")
        raw.execute(
            "CREATE VIEW Schema_Meta AS SELECT key, value FROM original_schema_meta"
        )
        raw.commit()
        assert raw.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "99"
    finally:
        raw.close()
    assert _db_state(view_db)[1] == "delete"
    before = _db_state(view_db)
    with pytest.raises(MigrationError, match="reserved schema_meta name is a view"):
        initialize_database(db_path=view_db, store_dir=view_store)
    assert _db_state(view_db) == before
    assert _db_state(view_db)[1] == "delete"

    # An index occupying the reserved metadata name is corrupt and rejected before WAL.
    index_store = tmp_path / "index_reserved_metadata"
    index_db = _create_released_v1_store(index_store, tmp_path, marker="99", seed=True)
    raw = sqlite3.connect(str(index_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO original_schema_meta")
        raw.execute(
            "CREATE INDEX Schema_Meta ON original_schema_meta(value)"
        )
        raw.commit()
    finally:
        raw.close()
    assert _db_state(index_db)[1] == "delete"
    before = _db_state(index_db)
    with pytest.raises(MigrationError, match="reserved schema_meta name is a index"):
        initialize_database(db_path=index_db, store_dir=index_store)
    assert _db_state(index_db) == before
    assert _db_state(index_db)[1] == "delete"

    # A case-variant quality table is still quality evidence when the marker is missing.
    case_quality_store = tmp_path / "case_variant_quality_table"
    case_quality_db = case_quality_store / "store.sqlite3"
    initialize_database(db_path=case_quality_db, store_dir=case_quality_store)
    raw = sqlite3.connect(str(case_quality_db))
    try:
        raw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        raw.execute("PRAGMA journal_mode=DELETE")
        raw.execute("ALTER TABLE quality_state RENAME TO quality_state_tmp")
        raw.execute("ALTER TABLE quality_state_tmp RENAME TO Quality_State")
        raw.execute("DELETE FROM schema_meta WHERE key='target_schema_version'")
        raw.commit()
    finally:
        raw.close()
    before = _db_state(case_quality_db)
    with pytest.raises(MigrationError, match="Missing schema version marker"):
        initialize_database(db_path=case_quality_db, store_dir=case_quality_store)
    assert _db_state(case_quality_db) == before

    # A recognized marker with a case-variant metadata table still upgrades/validates.
    case_positive_store = tmp_path / "case_variant_positive"
    case_positive_db = _create_released_v1_store(
        case_positive_store, tmp_path, marker="1", seed=True
    )
    raw = sqlite3.connect(str(case_positive_db))
    try:
        raw.execute("ALTER TABLE schema_meta RENAME TO schema_meta_tmp")
        raw.execute("ALTER TABLE schema_meta_tmp RENAME TO Schema_Meta")
        raw.commit()
    finally:
        raw.close()
    initialize_database(db_path=case_positive_db, store_dir=case_positive_store)
    c = conn(db_path=case_positive_db, store_dir=case_positive_store)
    ref = _build_reference_db()
    try:
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()[0] == "5"
        assert _validate_target_schema(c, ref) == []
    finally:
        ref.close()
        c.close()

    # Duplicate markers fail closed and leave contents/mode untouched.
    duplicate_store = tmp_path / "duplicate_marker"
    duplicate_store.mkdir(parents=True)
    duplicate_store.chmod(0o700)
    duplicate_db = duplicate_store / "store.sqlite3"
    raw = sqlite3.connect(str(duplicate_db))
    try:
        raw.execute("CREATE TABLE schema_meta (key TEXT, value TEXT)")
        raw.execute(
            "INSERT INTO schema_meta VALUES ('target_schema_version','5'), "
            "('target_schema_version','4')"
        )
        raw.commit()
    finally:
        raw.close()
    duplicate_db.chmod(0o600)
    before = _db_state(duplicate_db)
    with pytest.raises(MigrationError, match="duplicate target_schema_version"):
        initialize_database(db_path=duplicate_db, store_dir=duplicate_store)
    assert _db_state(duplicate_db) == before

    # Unreadable schema_meta fails closed and leaves contents/mode untouched.
    unreadable_store = tmp_path / "unreadable_marker"
    unreadable_store.mkdir(parents=True)
    unreadable_store.chmod(0o700)
    unreadable_db = unreadable_store / "store.sqlite3"
    raw = sqlite3.connect(str(unreadable_db))
    try:
        raw.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY)")
        raw.commit()
    finally:
        raw.close()
    unreadable_db.chmod(0o600)
    before = _db_state(unreadable_db)
    with pytest.raises(MigrationError, match="Schema metadata is unreadable"):
        initialize_database(db_path=unreadable_db, store_dir=unreadable_store)
    assert _db_state(unreadable_db) == before


def test_conflicting_repository_replays_do_not_mutate_provider_target_or_publication(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
            rate_limit_pause_ms=30_000,
        )
        _seed_paper(c, "2612.90201")
        _seed_paper(c, "2612.90202")
        _record_meta(
            c,
            arxiv_id="2612.90201",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Conflict/One",
        )
        _record_meta(
            c,
            arxiv_id="2612.90202",
            version=1,
            now_ms=NOW + 2,
            comments="Code: https://github.com/Pause/Repo",
        )
        decl_one, assoc_one = _binding_ids(c, "2612.90201", "conflict/one")
        decl_two, assoc_two = _binding_ids(c, "2612.90202", "pause/repo")

        # Success first, then conflicting transient/malformed/paused/success-payload replays.
        token_success = allocate_fetch_token(c, NOW + 10)
        success = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
            ),
            now_ms=NOW + 11,
            fetch_token=token_success,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert success.accepted is True
        snapshot = _quality_state_snapshot(c)
        conflicts = (
            classify_github_repository_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "Conflict/One",
            ),
            classify_github_repository_response(
                _gh_ok("Conflict/One", pushed_at="yesterday"), "Conflict/One"
            ),
            classify_github_repository_response(
                ProviderResponse(status=429, headers={"Retry-After": "30"}),
                "Conflict/One",
            ),
            classify_github_repository_response(
                ProviderResponse(status=401, body={"message": "Bad credentials"}),
                "Conflict/One",
            ),
            classify_github_repository_response(
                _gh_ok("Conflict/One", stargazers_count=99), "Conflict/One"
            ),
        )
        for outcome in conflicts:
            result = commit_repository_outcome(
                c,
                repo_key="Conflict/One",
                outcome=outcome,
                now_ms=NOW + 12,
                fetch_token=token_success,
                declaration_id=decl_one,
                association_id=assoc_one,
                policy=policy,
            )
            assert result.accepted is False, outcome.outcome
            assert result.outcome == "conflicting_replay", outcome.outcome
            assert _quality_state_snapshot(c) == snapshot
        exact_replay = classify_github_repository_response(
            _gh_ok("Conflict/One", stargazers_count=7), "Conflict/One"
        )
        replay_result = commit_repository_outcome(
            c,
            repo_key="Conflict/One",
            outcome=exact_replay,
            now_ms=NOW + 13,
            fetch_token=token_success,
            declaration_id=decl_one,
            association_id=assoc_one,
            policy=policy,
        )
        assert replay_result.accepted is False and replay_result.duplicate is True
        assert _quality_state_snapshot(c) == snapshot

        # Paused provider first, then a success under the same token is rejected untouched.
        token_rate = allocate_fetch_token(c, NOW + 20)
        rate_outcome = classify_github_repository_response(
            ProviderResponse(status=429, headers={"Retry-After": "30"}),
            "Pause/Repo",
        )
        assert rate_outcome.outcome == "rate_limited"
        paused = commit_repository_outcome(
            c,
            repo_key="Pause/Repo",
            outcome=rate_outcome,
            now_ms=NOW + 21,
            fetch_token=token_rate,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert paused.accepted is False
        assert provider_wait_until(c, GITHUB_SOURCE) == NOW + 21 + 30_000
        snapshot = _quality_state_snapshot(c)
        reverse_success = commit_repository_outcome(
            c,
            repo_key="Pause/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Pause/Repo", stargazers_count=3), "Pause/Repo"
            ),
            now_ms=NOW + 22,
            fetch_token=token_rate,
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert reverse_success.accepted is False
        assert reverse_success.outcome == "conflicting_replay"
        assert _quality_state_snapshot(c) == snapshot
        assert list_repository_observations(c, "pause/repo") == []
        assert get_repository_attempt(c, "pause/repo") is None

        # A distinct token still commits and restores eligibility.
        restored = commit_repository_outcome(
            c,
            repo_key="Pause/Repo",
            outcome=classify_github_repository_response(
                _gh_ok("Pause/Repo", stargazers_count=3), "Pause/Repo"
            ),
            now_ms=NOW + 23,
            fetch_token=allocate_fetch_token(c, NOW + 22),
            declaration_id=decl_two,
            association_id=assoc_two,
            policy=policy,
        )
        assert restored.accepted is True
    finally:
        c.close()


def test_commit_boundary_enforces_request_and_returned_identities(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.90301")
        _seed_paper(c, "2612.90302")
        _record_meta(
            c,
            arxiv_id="2612.90301",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.90301", "demo/project")
        typed_token = allocate_fetch_token(c, NOW + 9)
        snapshot = _quality_state_snapshot(c)

        good_repo_outcome = classify_github_repository_response(
            _gh_ok("Demo/Project", stargazers_count=4), "Demo/Project"
        )
        for bad_returned in (None, "", "other/project"):
            typed = SourceOutcome(
                outcome="accessible",
                accepted=True,
                requested_repo="demo/project",
                returned_repo=bad_returned,
                facts=good_repo_outcome.facts,
            )
            rejected = commit_repository_outcome(
                c,
                repo_key="Demo/Project",
                outcome=typed,
                now_ms=NOW + 10,
                fetch_token=typed_token,
                declaration_id=decl_id,
                association_id=assoc_id,
                policy=policy,
            )
            assert rejected.accepted is False
            assert rejected.outcome == "identity_mismatch"
            assert rejected.details["reason"] == "returned_identity_mismatch"
        assert _quality_state_snapshot(c) == snapshot

        # Missing request identity still carries provider timing, never target mutation.
        typed_transient = SourceOutcome(
            outcome="server_error", reason="http_503", retry_after_ms=5_000
        )
        transient_token = allocate_fetch_token(c, NOW + 19)
        pub_before = c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0]
        transient_commit = commit_repository_outcome(
            c,
            repo_key="Demo/Project",
            outcome=typed_transient,
            now_ms=NOW + 20,
            fetch_token=transient_token,
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        assert transient_commit.accepted is False
        assert get_provider_state(c, GITHUB_SOURCE) is not None
        assert get_provider_state(c, GITHUB_SOURCE).health == "degraded"
        assert get_repository_attempt(c, "demo/project") is None
        assert list_repository_observations(c, "demo/project") == []
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_attempt_events WHERE repo_key='demo/project'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        citation_token = allocate_fetch_token(c, NOW + 29)
        citation_transient = commit_citation_outcome(
            c,
            arxiv_id="2612.90302",
            outcome=SourceOutcome(
                outcome="server_error", reason="http_503", retry_after_ms=5_000
            ),
            now_ms=NOW + 30,
            fetch_token=citation_token,
            policy=policy,
        )
        assert citation_transient.accepted is False
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).health == "degraded"
        assert get_citation_attempt(c, "2612.90302") is None
        assert list_citation_observations(c, "2612.90302") == []
        assert c.execute(
            "SELECT publication_token FROM quality_state WHERE id=1"
        ).fetchone()[0] == pub_before

        ss_state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        returned_token = allocate_fetch_token(c, NOW + 39)
        returned_mismatch = SourceOutcome(
            outcome=CITATION_ACCEPTED,
            accepted=True,
            value=5,
            requested_arxiv_id="2612.90302",
            returned_arxiv_id="2612.99999",
        )
        rejected_citation = commit_citation_outcome(
            c,
            arxiv_id="2612.90302",
            outcome=returned_mismatch,
            now_ms=NOW + 40,
            fetch_token=returned_token,
            policy=policy,
        )
        assert rejected_citation.accepted is False
        assert rejected_citation.outcome == "identity_mismatch"
        assert rejected_citation.details["reason"] == "returned_identity_mismatch"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) == ss_state
        assert list_citation_observations(c, "2612.90302") == []
        assert get_citation_attempt(c, "2612.90302") is None
    finally:
        c.close()
