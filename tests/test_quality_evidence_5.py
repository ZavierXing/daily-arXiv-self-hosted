"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._quality_evidence_shared import *  # noqa: F401,F403


def test_publication_question_uri_span_timestamp_and_403_fixtures(
    isolated_env: dict[str, Path],
) -> None:
    for comments in (
        "Accepted at MLSys?",
        "Published online code and datasets.",
        "To appear in ExampleConf?",
        "Published online tools and benchmarks.",
    ):
        assert comments_contain_publication_statement(comments) is False, comments
    for comments in (
        "Accepted at MLSys 2026.",
        "Our paper was accepted at MLSys 2026.",
        "To appear in CVPR 2026.",
        "Published online in Nature 2026.",
        "Accepted at MLSys 2026? We will see.",  # second sentence is not a publication claim
    ):
        expected = comments != "Accepted at MLSys 2026? We will see."
        assert comments_contain_publication_statement(comments) is expected, comments

    for text in (
        "Code: data:text/plain,(github.com/demo/project)",
        "Code: data:text/plain,(https://github.com/demo/project)",
        "Code: mailto:user@example.com?cc=github.com/demo/project",
        "Code: ftp://host.example/github.com/demo/project",
    ):
        assert parse_github_declarations(text) == (), text
    assert [d.key for d in parse_github_declarations(
        "Code: data:text/plain,(github.com/demo/project) real github.com/Demo/Project."
    )] == ["demo/project"]
    assert [d.key for d in parse_github_declarations(
        "Code:https://github.com/Demo/Project"
    )] == ["demo/project"]

    for bad_timestamp in (
        "2026-12-01T12:00:00+00:99",
        "2026-12-01T12:00:00-12:60",
        "2026-12-01T12:00:00+24:00",
        "2026-12-01X12:00:00Z",
        "yesterday",
    ):
        assert is_valid_provider_timestamp(bad_timestamp) is False, bad_timestamp
        malformed = classify_github_repository_response(
            _gh_ok("Demo/Project", pushed_at=bad_timestamp), "Demo/Project"
        )
        assert malformed.outcome == "malformed"
        assert malformed.reason == "invalid_pushed_at"
    for good_timestamp in (
        "2026-12-01T12:00:00Z",
        "2026-12-01T12:00:00.123Z",
        "2026-12-01T12:00:00+14:00",
        "2026-12-01T12:00:00-05:30",
    ):
        assert is_valid_provider_timestamp(good_timestamp) is True, good_timestamp
    good_gh = classify_github_repository_response(
        _gh_ok("Demo/Project", pushed_at="2026-12-01T12:00:00+14:00"),
        "Demo/Project",
    )
    assert good_gh.outcome == "accessible"
    assert good_gh.facts["pushed_at"] == "2026-12-01T12:00:00+14:00"

    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            arxiv_metadata_freshness_ms=10_000_000,
            repository_freshness_ms=10_000_000,
            auth_pause_ms=60_000,
            rate_limit_pause_ms=1_000,
        )
        _seed_paper(c, "2612.90401")
        _seed_paper(c, "2612.90402")
        _record_meta(
            c,
            arxiv_id="2612.90401",
            version=1,
            now_ms=NOW + 1,
            comments="Accepted at MLSys?",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.90401", version=1, now_ms=NOW + 2, policy=policy
        )
        assert ev["recorded_publication"]["current"] is False
        assert ev["recorded_publication"]["unavailable_reason"] == "no_recorded_publication_info"
        assert ev["recorded_publication"]["comments"] == "Accepted at MLSys?"
        _record_meta(
            c,
            arxiv_id="2612.90401",
            version=1,
            now_ms=NOW + 3,
            comments="Published online code and datasets.",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.90401", version=1, now_ms=NOW + 4, policy=policy
        )
        assert ev["recorded_publication"]["current"] is False
        _record_meta(
            c,
            arxiv_id="2612.90401",
            version=1,
            now_ms=NOW + 5,
            comments="Code: data:text/plain,(github.com/demo/project)",
        )
        ev = project_paper_evidence(
            c, arxiv_id="2612.90401", version=1, now_ms=NOW + 6, policy=policy
        )
        assert ev["repositories"] == []
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.90401'"
        ).fetchone()[0] == 0

        auth = classify_semantic_scholar_response(
            ProviderResponse(
                status=403,
                headers={"Retry-After": "10", "X-RateLimit-Remaining": "0"},
                body={"error": "Your API key is invalid. Quota information is unavailable."},
            ),
            "2612.90402",
            now_ms=NOW,
        )
        assert auth.outcome == "authorization_failure"
        assert auth.authorization_failure is True and auth.rate_limited is False
        assert auth.retry_after_ms == 10_000
        auth_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.90402",
            outcome=auth,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        assert auth_commit.accepted is False
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert state.health == "paused"
        assert state.last_outcome == "authorization_failure"
        assert state.paused_until == NOW + 10 + 10_000
        assert get_citation_attempt(c, "2612.90402") is None
        assert list_citation_observations(c, "2612.90402") == []
    finally:
        c.close()


def test_bounded_metadata_and_provider_payload_limits(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.90501")
        _record_meta(
            c,
            arxiv_id="2612.90501",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Demo/Project",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.90501", "demo/project")
        before = c.execute(
            "SELECT revision, publication_token FROM quality_state WHERE id=1"
        ).fetchone()
        obs_before = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0]
        cases = (
            ("comments", "x" * (MAX_ARXIV_COMMENTS_LENGTH + 1), "text_too_long"),
            ("journal_ref", "x" * (MAX_ARXIV_JOURNAL_REF_LENGTH + 1), "text_too_long"),
            ("doi", "x" * (MAX_ARXIV_DOI_LENGTH + 1), "text_too_long"),
            ("summary", "x" * (MAX_ARXIV_SUMMARY_LENGTH + 1), "text_too_long"),
            ("title", "x" * (MAX_ARXIV_TITLE_LENGTH + 1), "text_too_long"),
            ("comments", "ok\x00bad", "invalid_text_control"),
            ("comments", "ok\ud800", "invalid_text_encoding"),
            ("comments", 123, "invalid_text_type"),
        )
        for field_name, value, reason in cases:
            rejected = _record_meta(
                c,
                arxiv_id="2612.90501",
                version=1,
                now_ms=NOW + 2,
                **{field_name: value},
            )
            assert rejected.accepted is False
            assert rejected.outcome == "invalid_input"
            assert rejected.details["field"] == field_name
            assert rejected.details["reason"] == reason
            after = c.execute(
                "SELECT revision, publication_token FROM quality_state WHERE id=1"
            ).fetchone()
            assert after == before
            assert c.execute(
                "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
            ).fetchone()[0] == obs_before
        boundary = _record_meta(
            c,
            arxiv_id="2612.90501",
            version=1,
            now_ms=NOW + 3,
            comments="a" * MAX_ARXIV_COMMENTS_LENGTH,
        )
        assert boundary.accepted is True
        assert len(
            list_arxiv_metadata_observations(c, "2612.90501", 1)[0].comments or ""
        ) == MAX_ARXIV_COMMENTS_LENGTH

        assert parse_github_declarations(
            " ".join(f"https://github.com/owner{i}/repo" for i in range(33))
        ) == ()
        assert parse_github_declarations(
            "x" * (MAX_DECLARATION_TEXT_LENGTH + 1)
        ) == ()
        assert parse_github_declarations(
            "https://github.com/demo/project/" + "a" * 2048
        ) == ()

        huge_body = (
            '{"externalIds":{"ArXiv":"2612.90501"},"citationCount":1}'
            + " " * MAX_PROVIDER_RESPONSE_BYTES
        )
        assert classify_semantic_scholar_response(
            ProviderResponse(status=200, text=huge_body), "2612.90501"
        ).outcome == "malformed"
        huge_string = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": "x" * (MAX_PROVIDER_JSON_STRING_LENGTH + 1),
                },
            ),
            "2612.90501",
        )
        assert huge_string.outcome == "malformed"
        huge_collection = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": [0] * (MAX_PROVIDER_JSON_COLLECTION_SIZE + 1),
                },
            ),
            "2612.90501",
        )
        assert huge_collection.outcome == "malformed"
        nonfinite = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": float("inf"),
                },
            ),
            "2612.90501",
        )
        assert nonfinite.outcome == "malformed"
        huge_number = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={
                    "externalIds": {"ArXiv": "2612.90501"},
                    "citationCount": 1,
                    "extra": 10**100,
                },
            ),
            "2612.90501",
        )
        assert huge_number.outcome == "malformed"
        huge_gh = classify_github_repository_response(
            ProviderResponse(
                status=200,
                body={
                    "full_name": "Demo/Project",
                    "private": False,
                    "archived": False,
                    "extra": "x" * (MAX_PROVIDER_JSON_STRING_LENGTH + 1),
                },
            ),
            "Demo/Project",
        )
        assert huge_gh.outcome == "malformed"
        for outcome in (huge_string, huge_collection, nonfinite, huge_gh):
            commit_repository_outcome(
                c,
                repo_key="Demo/Project",
                outcome=outcome,
                now_ms=NOW + 20,
                fetch_token=allocate_fetch_token(c, NOW + 19),
                declaration_id=decl_id,
                association_id=assoc_id,
            )
            assert list_repository_observations(c, "demo/project") == []
    finally:
        c.close()


def test_provider_json_utf8_byte_limit_and_invalid_unicode_matrix() -> None:
    big_strings = ["界" * 12_000 for _ in range(10)]

    ss_payload = {
        "externalIds": {"ArXiv": "2612.90601"},
        "citationCount": 0,
        "extra": big_strings,
    }
    ss_text = json.dumps(ss_payload, ensure_ascii=False)
    assert len(ss_text) < MAX_PROVIDER_RESPONSE_BYTES
    assert len(ss_text.encode("utf-8")) > MAX_PROVIDER_RESPONSE_BYTES
    ss_responses = (
        ProviderResponse(status=200, body=ss_text.encode("utf-8")),
        ProviderResponse(status=200, body=ss_text),
        ProviderResponse(status=200, text=ss_text),
        ProviderResponse(status=200, body=ss_payload),
    )
    for response in ss_responses:
        outcome = classify_semantic_scholar_response(response, "2612.90601")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"
        assert outcome.accepted is False

    gh_payload = {
        "full_name": "Limit/Repo",
        "private": False,
        "visibility": "public",
        "archived": False,
        "stargazers_count": 1,
        "forks_count": 0,
        "pushed_at": "2026-12-01T12:00:00Z",
        "extra": big_strings,
    }
    gh_text = json.dumps(gh_payload, ensure_ascii=False)
    assert len(gh_text) < MAX_PROVIDER_RESPONSE_BYTES
    assert len(gh_text.encode("utf-8")) > MAX_PROVIDER_RESPONSE_BYTES
    gh_responses = (
        ProviderResponse(status=200, body=gh_text.encode("utf-8")),
        ProviderResponse(status=200, body=gh_text),
        ProviderResponse(status=200, text=gh_text),
        ProviderResponse(status=200, body=gh_payload),
    )
    for response in gh_responses:
        outcome = classify_github_repository_response(response, "Limit/Repo")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"
        assert outcome.accepted is False

    bad_unicode = "bad-\ud800"
    ss_bad_payload = {
        "externalIds": {"ArXiv": "2612.90601"},
        "citationCount": 0,
        "extra": bad_unicode,
    }
    ss_bad_text = json.dumps(ss_bad_payload, ensure_ascii=True)
    for response in (
        ProviderResponse(status=200, body=ss_bad_text.encode("utf-8")),
        ProviderResponse(status=200, body=ss_bad_text),
        ProviderResponse(status=200, text=ss_bad_text),
        ProviderResponse(status=200, body=ss_bad_payload),
    ):
        outcome = classify_semantic_scholar_response(response, "2612.90601")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"

    gh_bad_payload = dict(gh_payload)
    gh_bad_payload["extra"] = bad_unicode
    assert gh_bad_payload["pushed_at"] == "2026-12-01T12:00:00Z"
    gh_bad_text = json.dumps(gh_bad_payload, ensure_ascii=True)
    for response in (
        ProviderResponse(status=200, body=gh_bad_text.encode("utf-8")),
        ProviderResponse(status=200, body=gh_bad_text),
        ProviderResponse(status=200, text=gh_bad_text),
        ProviderResponse(status=200, body=gh_bad_payload),
    ):
        outcome = classify_github_repository_response(response, "Limit/Repo")
        assert outcome.outcome == "malformed"
        assert outcome.reason == "invalid_json"

    # Valid zero citation and archived repository success remain accepted.
    zero = classify_semantic_scholar_response(
        _ss_ok("2612.90602", 0), "2612.90602"
    )
    assert zero.outcome == CITATION_ACCEPTED and zero.accepted is True
    assert zero.value == 0
    archived = classify_github_repository_response(
        _gh_ok("Limit/Repo", archived=True), "Limit/Repo"
    )
    assert archived.outcome == "archived" and archived.accepted is True
    assert archived.facts["archived"] is True


def test_superseded_citation_token_replay_conflict_and_inflight_older_success(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.90701")
        _seed_paper(c, "2612.90702")

        token_a = allocate_fetch_token(c, NOW + 1)
        not_indexed = classify_semantic_scholar_response(
            ProviderResponse(status=404, body={"error": "not found"}),
            "2612.90701",
        )
        assert not_indexed.outcome == "not_indexed"
        first = commit_citation_outcome(
            c,
            arxiv_id="2612.90701",
            outcome=not_indexed,
            now_ms=NOW + 2,
            fetch_token=token_a,
            policy=policy,
        )
        assert first.accepted is True
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) is None
        row_a = c.execute(
            """SELECT outcome, pause_until, retry_at FROM quality_provider_attempts
               WHERE provider='semantic_scholar' AND fetch_token=?""",
            (token_a,),
        ).fetchone()
        assert tuple(row_a) == ("not_indexed", None, None)

        token_b = allocate_fetch_token(c, NOW + 3)
        assert token_b > token_a
        matched_without_count = classify_semantic_scholar_response(
            ProviderResponse(
                status=200,
                body={"externalIds": {"ArXiv": "2612.90701"}},
            ),
            "2612.90701",
        )
        assert matched_without_count.outcome == "matched_without_count"
        second = commit_citation_outcome(
            c,
            arxiv_id="2612.90701",
            outcome=matched_without_count,
            now_ms=NOW + 4,
            fetch_token=token_b,
            policy=policy,
        )
        assert second.accepted is True
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert get_citation_attempt(c, "2612.90701").last_outcome == "matched_without_count"
        snapshot = _quality_state_snapshot(c)

        replay_zero = classify_semantic_scholar_response(
            _ss_ok("2612.90701", 0), "2612.90701"
        )
        assert replay_zero.outcome == CITATION_ACCEPTED
        conflict = commit_citation_outcome(
            c,
            arxiv_id="2612.90701",
            outcome=replay_zero,
            now_ms=NOW + 5,
            fetch_token=token_a,
            policy=policy,
        )
        assert conflict.accepted is False
        assert conflict.outcome == "conflicting_replay"
        assert conflict.details["existing_outcome"] == "not_indexed"
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90701") == []
        assert get_citation_attempt(c, "2612.90701").last_outcome == "matched_without_count"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None

        # A genuinely in-flight older success after a newer transient failure remains valid.
        old_token = allocate_fetch_token(c, NOW + 10)
        new_token = allocate_fetch_token(c, NOW + 11)
        assert old_token < new_token
        transient = commit_citation_outcome(
            c,
            arxiv_id="2612.90702",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "2612.90702",
            ),
            now_ms=NOW + 12,
            fetch_token=new_token,
            policy=policy,
        )
        assert transient.accepted is True
        assert get_citation_attempt(c, "2612.90702").last_outcome == "server_error"
        older_success = commit_citation_outcome(
            c,
            arxiv_id="2612.90702",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90702", 5), "2612.90702"
            ),
            now_ms=NOW + 13,
            fetch_token=old_token,
            policy=policy,
        )
        assert older_success.accepted is True
        assert [o.citation_count for o in list_citation_observations(c, "2612.90702")] == [5]
        assert get_citation_attempt(c, "2612.90702").last_outcome == "server_error"
        ev = project_paper_evidence(
            c, arxiv_id="2612.90702", version=1, now_ms=NOW + 14, policy=policy
        )
        assert ev["citation_count"]["current"] is True
        assert ev["citation_count"]["count"] == 5
    finally:
        c.close()


def test_question_and_non_paper_comments_never_project_publication_claims(
    isolated_env: dict[str, Path],
) -> None:
    false_comments = (
        "Accepted at MLSys 2.0?",
        "Accepted as a GitHub pull request.",
        "Published in our GitHub repository.",
        "Our work was accepted for funding.",
        "Published as a press release.",
        "Accepted at MLSys\n2026?",
        "Accepted by our supervisor.",
        "Published in our lab.",
        "Accepted for inclusion in the internal reading list.",
        "Accepted by Alice.",
        "Accepted at our department in 2026.",
        "Accepted for inclusion in the 2026 planning packet.",
        "Accepted at our HR department.",
        "Accepted by our science department.",
        "Accepted at the conference registration desk.",
        "Accepted by the program committee for our employee orientation.",
        "Published as a paper exercise.",
        "Accepted at the conference for Employee Orientation.",
        "Published as the program committee.",
        "Published by the program committee.",
        "Accepted at the IEEE workshop for Employee Orientation.",
        "Accepted at the IEEE Transactions Help Desk.",
        "Published in IEEE Communications Department.",
    )
    true_comments = (
        "Accepted at MLSys 2026.",
        "Our paper was accepted at MLSys 2026.",
        "Accepted by the program committee.",
        "Accepted by the program committee of MLSys 2026.",
        "Accepted for publication in a special issue.",
        "Accepted for inclusion in the proceedings of ExampleConf 2026.",
    )
    for comments in false_comments:
        assert comments_contain_publication_statement(comments) is False, comments
    for comments in true_comments:
        assert comments_contain_publication_statement(comments) is True, comments

    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(arxiv_metadata_freshness_ms=10_000_000)
        for idx, comments in enumerate(false_comments, start=1):
            pid = f"2612.{90800 + idx:05d}"
            _seed_paper(c, pid)
            result = _record_meta(
                c,
                arxiv_id=pid,
                version=1,
                now_ms=NOW + idx,
                comments=comments,
            )
            assert result.accepted is True
            ev = project_paper_evidence(
                c, arxiv_id=pid, version=1, now_ms=NOW + 10, policy=policy
            )["recorded_publication"]
            assert ev["current"] is False
            assert ev["state"] == "unavailable"
            assert ev["unavailable_reason"] == "no_recorded_publication_info"
            assert ev["comments"] == comments
            assert ev["provenance"] == "arxiv_recorded_author_supplied"

        for idx, comments in enumerate(true_comments, start=1):
            pid = f"2612.{90920 + idx:05d}"
            _seed_paper(c, pid)
            result = _record_meta(
                c,
                arxiv_id=pid,
                version=1,
                now_ms=NOW + 20 + idx,
                comments=comments,
            )
            assert result.accepted is True
            positive = project_paper_evidence(
                c, arxiv_id=pid, version=1, now_ms=NOW + 40, policy=policy
            )["recorded_publication"]
            assert positive["current"] is True
            assert positive["comments"] == comments
    finally:
        c.close()


def test_transport_error_codes_are_fixed_and_redact_synthetic_text(
    isolated_env: dict[str, Path], caplog: pytest.LogCaptureFixture
) -> None:
    marker = "synthetic-credential-marker-7f3a"
    caplog.set_level("DEBUG")
    ss_outcome = classify_semantic_scholar_response(
        ProviderResponse(status=None, error_class=marker), "2612.90901"
    )
    gh_outcome = classify_github_repository_response(
        ProviderResponse(status=None, error_class=marker), "Safe/Repo"
    )
    for outcome in (ss_outcome, gh_outcome):
        assert outcome.outcome == "network_error"
        assert outcome.reason == "network_error"
        assert marker not in repr(outcome)

    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(transient_retry_ms=5_000)
        _seed_paper(c, "2612.90901")
        _seed_paper(c, "2612.90902")
        _record_meta(
            c,
            arxiv_id="2612.90902",
            version=1,
            now_ms=NOW + 1,
            comments="Code: https://github.com/Safe/Repo",
        )
        decl_id, assoc_id = _binding_ids(c, "2612.90902", "safe/repo")

        ss_commit = commit_citation_outcome(
            c,
            arxiv_id="2612.90901",
            outcome=ss_outcome,
            now_ms=NOW + 10,
            fetch_token=allocate_fetch_token(c, NOW + 9),
            policy=policy,
        )
        gh_commit = commit_repository_outcome(
            c,
            repo_key="Safe/Repo",
            outcome=gh_outcome,
            now_ms=NOW + 11,
            fetch_token=allocate_fetch_token(c, NOW + 10),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        for commit_result in (ss_commit, gh_commit):
            assert marker not in repr(commit_result)
            assert commit_result.details["error_class"] == "network_error"

        # Even a directly constructed typed outcome carrying marker text is sanitized.
        typed_ss = commit_citation_outcome(
            c,
            arxiv_id="2612.90901",
            outcome=SourceOutcome(
                outcome="server_error",
                reason=marker,
                requested_arxiv_id="2612.90901",
                retry_after_ms=5_000,
            ),
            now_ms=NOW + 12,
            fetch_token=allocate_fetch_token(c, NOW + 11),
            policy=policy,
        )
        typed_gh = commit_repository_outcome(
            c,
            repo_key="Safe/Repo",
            outcome=SourceOutcome(
                outcome="server_error",
                reason=marker,
                requested_repo="safe/repo",
                retry_after_ms=5_000,
            ),
            now_ms=NOW + 13,
            fetch_token=allocate_fetch_token(c, NOW + 12),
            declaration_id=decl_id,
            association_id=assoc_id,
            policy=policy,
        )
        for commit_result in (typed_ss, typed_gh):
            assert marker not in repr(commit_result)
            assert commit_result.details["error_class"] == "server_error"

        database_dump = []
        for table in (
            "quality_provider_state",
            "quality_provider_attempts",
            "quality_citation_attempts",
            "quality_citation_observations",
            "quality_repository_attempts",
            "quality_repository_attempt_events",
            "quality_repository_observations",
            "quality_arxiv_metadata_attempts",
            "quality_arxiv_metadata_observations",
        ):
            database_dump.extend(
                tuple(row) for row in c.execute(f"SELECT * FROM {table}").fetchall()
            )
        assert marker not in repr(database_dump)
        assert marker not in repr(get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE))
        assert marker not in repr(get_provider_state(c, GITHUB_SOURCE))
        assert marker not in caplog.text
    finally:
        c.close()


def test_provider_json_exact_limit_boundaries_and_in_limit_multibyte() -> None:
    for target_bytes, expected_ok in (
        (MAX_PROVIDER_RESPONSE_BYTES - 1, True),
        (MAX_PROVIDER_RESPONSE_BYTES, True),
        (MAX_PROVIDER_RESPONSE_BYTES + 1, False),
    ):
        payload = _bounded_json_payload(
            {"externalIds": {"ArXiv": "2612.90603"}, "citationCount": 0},
            target_bytes,
        )
        compact = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for response in (
            ProviderResponse(status=200, body=compact.encode("utf-8")),
            ProviderResponse(status=200, body=compact),
            ProviderResponse(status=200, text=compact),
            ProviderResponse(status=200, body=payload),
        ):
            outcome = classify_semantic_scholar_response(response, "2612.90603")
            if expected_ok:
                assert outcome.outcome == CITATION_ACCEPTED, target_bytes
                assert outcome.accepted is True and outcome.value == 0
            else:
                assert outcome.outcome == "malformed", target_bytes
                assert outcome.reason == "invalid_json"
                assert outcome.accepted is False

    gh_base = {
        "full_name": "Limit/Repo",
        "private": False,
        "visibility": "public",
        "archived": True,
        "stargazers_count": 1,
        "forks_count": 0,
        "pushed_at": "2026-12-01T12:00:00Z",
    }
    for target_bytes, expected_ok in (
        (MAX_PROVIDER_RESPONSE_BYTES - 1, True),
        (MAX_PROVIDER_RESPONSE_BYTES, True),
        (MAX_PROVIDER_RESPONSE_BYTES + 1, False),
    ):
        payload = _bounded_json_payload(gh_base, target_bytes)
        compact = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for response in (
            ProviderResponse(status=200, body=compact.encode("utf-8")),
            ProviderResponse(status=200, body=compact),
            ProviderResponse(status=200, text=compact),
            ProviderResponse(status=200, body=payload),
        ):
            outcome = classify_github_repository_response(response, "Limit/Repo")
            if expected_ok:
                assert outcome.outcome == "archived", target_bytes
                assert outcome.accepted is True
                assert outcome.facts["archived"] is True
            else:
                assert outcome.outcome == "malformed", target_bytes
                assert outcome.reason == "invalid_json"
                assert outcome.accepted is False

    # A single in-limit 6,000-character multibyte string is valid at ~18 KB UTF-8.
    ss_multi = {
        "externalIds": {"ArXiv": "2612.90604"},
        "citationCount": 0,
        "extra": "界" * 6_000,
    }
    gh_multi = dict(gh_base)
    gh_multi["extra"] = "界" * 6_000
    for payload, compact, kind in (
        (
            ss_multi,
            json.dumps(ss_multi, ensure_ascii=False, separators=(",", ":")),
            "s2",
        ),
        (
            gh_multi,
            json.dumps(gh_multi, ensure_ascii=False, separators=(",", ":")),
            "gh",
        ),
    ):
        assert len(compact.encode("utf-8")) > 18_000
        responses = (
            ProviderResponse(status=200, body=compact.encode("utf-8")),
            ProviderResponse(status=200, body=compact),
            ProviderResponse(status=200, text=compact),
            ProviderResponse(status=200, body=payload),
        )
        for response in responses:
            if kind == "s2":
                outcome = classify_semantic_scholar_response(response, "2612.90604")
                assert outcome.outcome == CITATION_ACCEPTED
                assert outcome.value == 0
            else:
                outcome = classify_github_repository_response(response, "Limit/Repo")
                assert outcome.outcome == "archived"
                assert outcome.accepted is True


def test_stale_citation_completion_records_ledger_and_blocks_conflict_replay(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        _seed_paper(c, "2612.90703")
        _seed_paper(c, "2612.90704")
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        token_a = allocate_fetch_token(c, NOW + 1)
        token_b = allocate_fetch_token(c, NOW + 2)
        assert token_a < token_b
        first_b = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(
                    status=200,
                    body={"externalIds": {"ArXiv": "2612.90703"}},
                ),
                "2612.90703",
            ),
            now_ms=NOW + 3,
            fetch_token=token_b,
            policy=policy,
        )
        assert first_b.accepted is True
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        state_before_stale = c.execute(
            "SELECT revision, publication_token FROM quality_state WHERE id=1"
        ).fetchone()
        attempt_before = get_citation_attempt(c, "2612.90703")

        stale_not_indexed = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=404, body={"error": "not found"}),
                "2612.90703",
            ),
            now_ms=NOW + 4,
            fetch_token=token_a,
            policy=policy,
        )
        assert stale_not_indexed.accepted is False
        assert stale_not_indexed.outcome == "stale_ignored"
        assert stale_not_indexed.stale is True
        assert tuple(
            c.execute(
                "SELECT revision, publication_token FROM quality_state WHERE id=1"
            ).fetchone()
        ) == tuple(state_before_stale)
        assert get_citation_attempt(c, "2612.90703") == attempt_before
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        receipt_a = c.execute(
            """SELECT outcome, pause_until, retry_at FROM quality_provider_attempts
               WHERE provider='semantic_scholar' AND fetch_token=?""",
            (token_a,),
        ).fetchone()
        assert tuple(receipt_a) == ("not_indexed", None, None)

        snapshot = _quality_state_snapshot(c)
        replay_zero = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90703", 0), "2612.90703"
            ),
            now_ms=NOW + 5,
            fetch_token=token_a,
            policy=policy,
        )
        assert replay_zero.accepted is False
        assert replay_zero.outcome == "conflicting_replay"
        assert replay_zero.details["existing_outcome"] == "not_indexed"
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90703") == []
        assert get_citation_attempt(c, "2612.90703").last_outcome == "matched_without_count"
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None

        # Direct writers also reject consumed tokens before subject/provider effects.
        direct_observed = record_citation_observation(
            c,
            arxiv_id="2612.90703",
            citation_count=0,
            returned_arxiv_id="2612.90703",
            now_ms=NOW + 6,
            fetch_token=token_a,
        )
        assert direct_observed.accepted is False
        assert direct_observed.outcome == "conflicting_replay"
        assert _quality_state_snapshot(c) == snapshot
        direct_attempt = record_citation_attempt(
            c,
            arxiv_id="2612.90703",
            outcome="not_indexed",
            now_ms=NOW + 7,
            fetch_token=token_a,
        )
        assert direct_attempt.accepted is False
        assert direct_attempt.stale is True
        assert _quality_state_snapshot(c) == snapshot

        # Consumed count tokens cannot be reused on another subject after reopen/deletion.
        count_token = allocate_fetch_token(c, NOW + 10)
        first_count = commit_citation_outcome(
            c,
            arxiv_id="2612.90703",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90703", 4), "2612.90703"
            ),
            now_ms=NOW + 11,
            fetch_token=count_token,
            policy=policy,
        )
        assert first_count.accepted is True
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.90703'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.90703'")
        snapshot = _quality_state_snapshot(c)
        stale_reuse = commit_citation_outcome(
            c,
            arxiv_id="2612.90704",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90704", 0), "2612.90704"
            ),
            now_ms=NOW + 12,
            fetch_token=count_token,
            policy=policy,
        )
        assert stale_reuse.accepted is False
        assert stale_reuse.outcome in ("stale_ignored", "duplicate")
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90704") == []
        assert get_citation_attempt(c, "2612.90704") is None

        # Reopen the database and try the same consumed token on the second paper.
        c.close()
        c = conn(
            db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
        )
        snapshot = _quality_state_snapshot(c)
        reopened_reuse = commit_citation_outcome(
            c,
            arxiv_id="2612.90704",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90704", 0), "2612.90704"
            ),
            now_ms=NOW + 13,
            fetch_token=count_token,
            policy=policy,
        )
        assert reopened_reuse.accepted is False
        assert reopened_reuse.outcome in ("stale_ignored", "duplicate")
        assert _quality_state_snapshot(c) == snapshot
        assert list_citation_observations(c, "2612.90704") == []

        # A classified transient still records an operational provider retry.
        transient_token = allocate_fetch_token(c, NOW + 20)
        transient = commit_citation_outcome(
            c,
            arxiv_id="2612.90704",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=503, headers={"Retry-After": "30"}),
                "2612.90704",
            ),
            now_ms=NOW + 21,
            fetch_token=transient_token,
            policy=policy,
        )
        assert transient.accepted is True
        assert provider_wait_until(c, SEMANTIC_SCHOLAR_SOURCE) == NOW + 21 + 30_000
    finally:
        c.close()


def test_wire_json_exponent_literals_not_reencoded_for_size() -> None:
    def build_wire(provider_kind: str, target_bytes: int) -> tuple[str, dict[str, Any]]:
        numbers = ",".join(["1e9"] * 8)
        strings = ",".join(['"' + "a" * 16_000 + '"' for _ in range(16)])
        if provider_kind == "s2":
            prefix = (
                '{"externalIds":{"ArXiv":"2612.90605"},"citationCount":0,'
                f'"numbers":[{numbers}],"extra":[{strings},'
            )
            suffix = "]}"
        else:
            prefix = (
                '{"full_name":"Limit/Repo","private":false,"visibility":"public",'
                '"archived":true,"stargazers_count":1,"forks_count":0,'
                '"pushed_at":"2026-12-01T12:00:00Z",'
                f'"numbers":[{numbers}],"extra":[{strings},'
            )
            suffix = "]}"
        base = prefix + '"' + '"' + suffix
        padding = target_bytes - len(base.encode("utf-8"))
        assert 0 < padding <= MAX_PROVIDER_JSON_STRING_LENGTH
        wire = prefix + '"' + "p" * padding + '"' + suffix
        assert len(wire.encode("utf-8")) == target_bytes
        return wire, json.loads(wire)

    for provider_kind in ("s2", "gh"):
        wire, decoded = build_wire(provider_kind, MAX_PROVIDER_RESPONSE_BYTES)
        compact_decoded = json.dumps(
            decoded, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        assert len(compact_decoded) > MAX_PROVIDER_RESPONSE_BYTES
        for response in (
            ProviderResponse(status=200, body=wire.encode("utf-8")),
            ProviderResponse(status=200, body=wire),
            ProviderResponse(status=200, text=wire),
        ):
            if provider_kind == "s2":
                outcome = classify_semantic_scholar_response(response, "2612.90605")
                assert outcome.outcome == CITATION_ACCEPTED
                assert outcome.accepted is True and outcome.value == 0
            else:
                outcome = classify_github_repository_response(response, "Limit/Repo")
                assert outcome.outcome == "archived"
                assert outcome.accepted is True
                assert outcome.facts["archived"] is True
        decoded_response = ProviderResponse(status=200, body=decoded)
        if provider_kind == "s2":
            rejected = classify_semantic_scholar_response(
                decoded_response, "2612.90605"
            )
        else:
            rejected = classify_github_repository_response(
                decoded_response, "Limit/Repo"
            )
        assert rejected.outcome == "malformed"
        assert rejected.reason == "invalid_json"
        assert rejected.accepted is False


def test_citation_deletion_before_first_completion_records_receipt_and_blocks_replay(
    isolated_env: dict[str, Path],
) -> None:
    c = _validated_store(isolated_env)
    try:
        policy = FreshnessPolicy(
            citation_freshness_ms=10_000_000,
            transient_retry_ms=5_000,
        )
        _seed_paper(c, "2612.90705")
        _seed_paper(c, "2612.90706")
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.90705'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.90705'")

        def receipt(token: int) -> tuple[Any, ...] | None:
            row = c.execute(
                """SELECT outcome, pause_until, retry_at FROM quality_provider_attempts
                   WHERE provider='semantic_scholar' AND fetch_token=?""",
                (token,),
            ).fetchone()
            return tuple(row) if row is not None else None

        def state_row() -> tuple[Any, ...]:
            return tuple(
                c.execute(
                    "SELECT revision, publication_token FROM quality_state WHERE id=1"
                ).fetchone()
            )

        def replay_assertions(token: int, kind: str) -> None:
            snapshot = _quality_state_snapshot(c)
            if kind == "matched_count":
                stale_count = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        _ss_ok("2612.90706", 0), "2612.90706"
                    ),
                    now_ms=NOW + 90,
                    fetch_token=token,
                    policy=policy,
                )
                assert stale_count.accepted is False
                assert stale_count.outcome in ("stale_ignored", "duplicate")
                assert _quality_state_snapshot(c) == snapshot
                conflict_404 = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        ProviderResponse(status=404, body={"error": "missing"}),
                        "2612.90706",
                    ),
                    now_ms=NOW + 91,
                    fetch_token=token,
                    policy=policy,
                )
                assert conflict_404.accepted is False
                assert conflict_404.outcome == "conflicting_replay"
                assert _quality_state_snapshot(c) == snapshot
            else:
                stale_404 = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        ProviderResponse(status=404, body={"error": "missing"}),
                        "2612.90706",
                    ),
                    now_ms=NOW + 92,
                    fetch_token=token,
                    policy=policy,
                )
                assert stale_404.accepted is False
                assert stale_404.outcome in ("stale_ignored", "duplicate")
                assert _quality_state_snapshot(c) == snapshot
                conflict_count = commit_citation_outcome(
                    c,
                    arxiv_id="2612.90706",
                    outcome=classify_semantic_scholar_response(
                        _ss_ok("2612.90706", 0), "2612.90706"
                    ),
                    now_ms=NOW + 93,
                    fetch_token=token,
                    policy=policy,
                )
                assert conflict_count.accepted is False
                assert conflict_count.outcome == "conflicting_replay"
                assert _quality_state_snapshot(c) == snapshot

        # Typed count completion after deletion records matched_count and returns subject_missing.
        token_typed_count = allocate_fetch_token(c, NOW + 1)
        state_before = state_row()
        typed_count = commit_citation_outcome(
            c,
            arxiv_id="2612.90705",
            outcome=classify_semantic_scholar_response(
                _ss_ok("2612.90705", 0), "2612.90705"
            ),
            now_ms=NOW + 2,
            fetch_token=token_typed_count,
            policy=policy,
        )
        assert typed_count.accepted is False
        assert typed_count.subject_missing is True
        assert typed_count.outcome == "subject_missing"
        assert state_row() == state_before
        assert receipt(token_typed_count) == ("matched_count", None, None)
        assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE) is None
        assert list_citation_observations(c, "2612.90706") == []
        replay_assertions(token_typed_count, "matched_count")

        # Typed no-count completion after deletion records not_indexed and returns subject_missing.
        token_typed_404 = allocate_fetch_token(c, NOW + 10)
        state_before = state_row()
        typed_404 = commit_citation_outcome(
            c,
            arxiv_id="2612.90705",
            outcome=classify_semantic_scholar_response(
                ProviderResponse(status=404, body={"error": "missing"}),
                "2612.90705",
            ),
            now_ms=NOW + 11,
            fetch_token=token_typed_404,
            policy=policy,
        )
        assert typed_404.accepted is False
        assert typed_404.subject_missing is True
        assert typed_404.outcome == "subject_missing"
        assert state_row() == state_before
        assert receipt(token_typed_404) == ("not_indexed", None, None)
        replay_assertions(token_typed_404, "not_indexed")

        # Direct count writer after deletion records matched_count and blocks reuse.
        token_direct_count = allocate_fetch_token(c, NOW + 20)
        state_before = state_row()
        direct_count = record_citation_observation(
            c,
            arxiv_id="2612.90705",
            citation_count=0,
            returned_arxiv_id="2612.90705",
            now_ms=NOW + 21,
            fetch_token=token_direct_count,
        )
        assert direct_count.accepted is False
        assert direct_count.subject_missing is True
        assert state_row() == state_before
        assert receipt(token_direct_count) == ("matched_count", None, None)
        replay_assertions(token_direct_count, "matched_count")

        # Direct attempt writer after deletion records not_indexed and blocks reuse.
        token_direct_404 = allocate_fetch_token(c, NOW + 30)
        state_before = state_row()
        direct_404 = record_citation_attempt(
            c,
            arxiv_id="2612.90705",
            outcome="not_indexed",
            now_ms=NOW + 31,
            fetch_token=token_direct_404,
            error_class="not_indexed",
        )
        assert direct_404.accepted is False
        assert direct_404.subject_missing is True
        assert state_row() == state_before
        assert receipt(token_direct_404) == ("not_indexed", None, None)
        replay_assertions(token_direct_404, "not_indexed")

        # Reopen the database and verify consumed tokens remain blocked on the retained paper.
        c.close()
        c = conn(
            db_path=isolated_env["db_path"], store_dir=isolated_env["store_dir"]
        )
        for token, kind in (
            (token_typed_count, "matched_count"),
            (token_typed_404, "not_indexed"),
            (token_direct_count, "matched_count"),
            (token_direct_404, "not_indexed"),
        ):
            replay_assertions(token, kind)
        assert list_citation_observations(c, "2612.90706") == []
    finally:
        c.close()


def test_digest_manifest_contract_fixtures_and_bounds(tmp_path: Path) -> None:
    from publisher.manifest import (
        MANIFEST_PROVENANCES,
        MANIFEST_SCHEMA_VERSION,
        SUMMARY_LOCALES,
        ManifestError,
        manifest_object_path,
        manifest_object_relpath,
        parse_digest_manifest,
        validate_digest_manifest,
    )

    fixture_dir = Path(__file__).resolve().parent / "fixtures" / "manifest"
    valid_text = (fixture_dir / "valid_two_locale.json").read_text(encoding="utf-8")
    valid = json.loads(valid_text)
    assert MANIFEST_SCHEMA_VERSION == 1
    assert SUMMARY_LOCALES == frozenset({"English", "Chinese"})
    assert MANIFEST_PROVENANCES == frozenset({"db_published", "preserved_snapshot"})
    assert parse_digest_manifest(valid_text) == valid
    assert parse_digest_manifest(valid_text.encode("utf-8")) == valid
    assert parse_digest_manifest(valid) == valid
    assert validate_digest_manifest(valid) == valid
    digest = valid["dates"]["2026-12-10"]["summaries"]["English"]["digest"]
    assert manifest_object_relpath(digest) == f"objects/{digest}"
    assert manifest_object_path(tmp_path, digest) == tmp_path / "objects" / digest
    with pytest.raises(ManifestError):
        manifest_object_relpath("not-a-digest")

    rejections = json.loads(
        (fixture_dir / "rejections.json").read_text(encoding="utf-8")
    )
    for name, document in rejections.items():
        for raw in (document, json.dumps(document)):
            with pytest.raises(ManifestError) as exc:
                parse_digest_manifest(raw)
            assert str(exc.value) == "invalid digest manifest", name

    for bad_raw in (
        "not json",
        "[1,2]",
        "1",
        b"\xff\xfe",
        None,
        123,
        '{"schema_version":1,"dates":{},"dates":{}}',
        '{"schema_version":1,"dates":{},"x":"\\ud800"}',
    ):
        with pytest.raises(ManifestError):
            parse_digest_manifest(bad_raw)

    # Wire byte boundary: whitespace at the limit is accepted; one byte more rejects.
    padding = MAX_MANIFEST_JSON_BYTES - len(valid_text.encode("utf-8"))
    at_limit = valid_text + " " * padding
    assert len(at_limit.encode("utf-8")) == MAX_MANIFEST_JSON_BYTES
    assert parse_digest_manifest(at_limit) == valid
    with pytest.raises(ManifestError):
        parse_digest_manifest(at_limit + " ")
    with pytest.raises(ManifestError):
        parse_digest_manifest((at_limit + " ").encode("utf-8"))
    # Decoded object compact size limit: otherwise valid large manifests cross the boundary.
    from datetime import date, timedelta

    def large_decoded_manifest(count: int) -> dict[str, Any]:
        start = date(2020, 1, 1)
        dates: dict[str, Any] = {}
        for idx in range(count):
            dates[(start + timedelta(days=idx)).isoformat()] = {
                "summaries": {
                    "English": {
                        "digest": "a" * 64,
                        "provenance": "db_published",
                    }
                }
            }
        return {"schema_version": 1, "dates": dates}

    in_limit = large_decoded_manifest(500)
    assert len(
        json.dumps(in_limit, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    ) < MAX_MANIFEST_JSON_BYTES
    assert parse_digest_manifest(in_limit) == in_limit
    too_large = large_decoded_manifest(9900)
    assert len(too_large["dates"]) <= MAX_MANIFEST_JSON_COLLECTION_SIZE
    assert len(
        json.dumps(too_large, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    ) > MAX_MANIFEST_JSON_BYTES
    with pytest.raises(ManifestError):
        parse_digest_manifest(too_large)
    with pytest.raises(ManifestError):
        validate_digest_manifest(too_large)

    # Structural bounds: depth, string length, collection size, invalid types.
    nested: Any = 0
    for _ in range(MAX_MANIFEST_JSON_DEPTH):
        nested = {"x": nested}
    with pytest.raises(ManifestError):
        parse_digest_manifest(nested)
    with pytest.raises(ManifestError):
        parse_digest_manifest(
            {"schema_version": 1, "dates": {}, "x": "a" * (MAX_MANIFEST_JSON_STRING_LENGTH + 1)}
        )
    with pytest.raises(ManifestError):
        parse_digest_manifest(
            {
                "schema_version": 1,
                "dates": {},
                "x": [0] * (MAX_MANIFEST_JSON_COLLECTION_SIZE + 1),
            }
        )


def test_provider_wire_duplicate_keys_rejected_before_materialization() -> None:
    duplicate_ss = (
        '{"externalIds":{"ArXiv":"2612.00002","ArXiv":"2612.00001"},'
        '"citationCount":0}'
    )
    duplicate_gh = (
        '{"full_name":"Other/Repo","full_name":"Limit/Repo","private":false,'
        '"visibility":"public","archived":true,"stargazers_count":1,'
        '"forks_count":0,"pushed_at":"2026-12-01T12:00:00Z"}'
    )
    surrogate_ss = (
        '{"externalIds":{"ArXiv":"2612.00006"},"citationCount":0,'
        '"other":"\\ud800","other":"ok"}'
    )
    surrogate_gh = (
        '{"full_name":"Limit/Repo","private":false,"visibility":"public",'
        '"archived":true,"stargazers_count":1,"forks_count":0,'
        '"pushed_at":"2026-12-01T12:00:00Z",'
        '"other":"\\ud800","other":"ok"}'
    )
    for raw in (duplicate_ss, surrogate_ss):
        for response in (
            ProviderResponse(status=200, body=raw.encode("utf-8")),
            ProviderResponse(status=200, body=raw),
            ProviderResponse(status=200, text=raw),
        ):
            outcome = classify_semantic_scholar_response(response, "2612.00001")
            assert outcome.outcome == "malformed"
            assert outcome.reason == "invalid_json"
            assert outcome.accepted is False
            assert outcome.value is None
    for raw in (duplicate_gh, surrogate_gh):
        for response in (
            ProviderResponse(status=200, body=raw.encode("utf-8")),
            ProviderResponse(status=200, body=raw),
            ProviderResponse(status=200, text=raw),
        ):
            outcome = classify_github_repository_response(response, "Limit/Repo")
            assert outcome.outcome == "malformed"
            assert outcome.reason == "invalid_json"
            assert outcome.accepted is False
    # Duplicate keys in nested objects and top-level objects are also rejected.
    nested = (
        '{"externalIds":{"ArXiv":"2612.00001","nested":{"k":1,"k":2}},'
        '"citationCount":0}'
    )
    top_dup = (
        '{"externalIds":{"ArXiv":"2612.00001"},"citationCount":0,"citationCount":0}'
    )
    for raw in (nested, top_dup):
        outcome = classify_semantic_scholar_response(
            ProviderResponse(status=200, body=raw), "2612.00001"
        )
        assert outcome.outcome == "malformed"
        assert outcome.accepted is False
