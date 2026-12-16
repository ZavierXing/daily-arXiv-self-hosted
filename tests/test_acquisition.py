"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._acquisition_shared import *  # noqa: F401,F403


def test_semantic_scholar_fixed_request_credentials_redaction_and_transaction_boundary(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    c, env = _new_store(tmp_path, "fixed_request", "2612.70001")
    captured: list[tuple[Any, int, bool]] = []
    caplog.set_level("DEBUG")

    def transport(request, timeout_ms):
        captured.append((request, timeout_ms, c.in_transaction))
        # A separate connection can write while the request is in flight: no lock held.
        other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
        try:
            with write_tx(other):
                other.execute(
                    "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('test_probe', '1')"
                )
        finally:
            other.close()
        return _ss_ok("2612.70001", 0)

    config = SemanticScholarConfig(
        api_key=SECRET,
        timeout_ms=1234,
        max_response_bytes=4096,
        run_budget=5,
    )
    adapter = SemanticScholarAdapter(transport=transport, config=config)
    result = adapter.fetch(c, "2612.70001v3", now_ms=NOW)
    assert result.sent is True
    assert result.status == "committed"
    assert result.outcome == "accepted_count"
    assert result.accepted is True
    assert result.fetch_token is not None and result.fetch_token > 0
    assert len(captured) == 1
    request, timeout_ms, in_transaction = captured[0]
    assert timeout_ms == 1234
    assert in_transaction is False
    assert request.method == "GET"
    assert request.scheme == "https"
    assert request.host == "api.semanticscholar.org"
    assert request.port == 443
    expected_path = semantic_scholar_lookup_path("2612.70001")
    assert request.path == expected_path
    assert "fields=externalIds,citationCount" in request.path
    assert request.headers.get("x-api-key") == SECRET
    assert set(request.headers) == {"x-api-key"}
    assert request.url == f"https://api.semanticscholar.org{expected_path}"
    assert request.max_response_bytes == 4096
    assert SECRET not in repr(request)
    assert "x-api-key" not in repr(request)
    obs = list_citation_observations(c, "2612.70001")
    assert [o.citation_count for o in obs] == [0]
    assert get_citation_attempt(c, "2612.70001").last_outcome == "matched_count"
    assert SECRET not in repr(result)
    assert SECRET not in repr(adapter.config)
    assert SECRET not in caplog.text
    dump = "\n".join(tuple(c.iterdump()))
    assert SECRET not in dump
    c.close()

    # No configured key means no credential header.
    c2, _ = _new_store(tmp_path, "no_key", "2612.70002")
    captured2 = []

    def transport2(request, timeout_ms):
        captured2.append(request)
        return _ss_ok("2612.70002", 2)

    adapter2 = SemanticScholarAdapter(
        transport=transport2,
        config=SemanticScholarConfig(api_key=None),
    )
    result2 = adapter2.fetch(c2, "2612.70002", now_ms=NOW)
    assert result2.accepted is True
    assert "x-api-key" not in captured2[0].headers
    assert semantic_scholar_lookup_path("2612.70002") == captured2[0].path
    c2.close()


def test_semantic_scholar_config_from_env_and_validation() -> None:
    config = SemanticScholarConfig.from_env(
        {
            "SEMANTIC_SCHOLAR_API_KEY": f"  {SECRET}  ",
            "SEMANTIC_SCHOLAR_TIMEOUT_MS": "500",
            "SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES": "2048",
            "SEMANTIC_SCHOLAR_RUN_BUDGET": "3",
        }
    )
    assert config.api_key == SECRET
    assert config.timeout_ms == 500
    assert config.max_response_bytes == 2048
    assert config.run_budget == 3
    assert SECRET not in repr(config)
    with pytest.raises(ValueError):
        SemanticScholarConfig.from_env({"SEMANTIC_SCHOLAR_TIMEOUT_MS": "nope"})
    with pytest.raises(ValueError):
        SemanticScholarConfig(timeout_ms=0)
    with pytest.raises(ValueError):
        SemanticScholarConfig(max_response_bytes=-1)
    with pytest.raises(ValueError):
        SemanticScholarConfig(run_budget=-1)
    empty = SemanticScholarConfig.from_env({"SEMANTIC_SCHOLAR_API_KEY": "   "})
    assert empty.api_key is None


def test_semantic_scholar_response_fixture_matrix(tmp_path: Path) -> None:
    cases = [
        (
            "zero",
            "2612.70101",
            _ss_ok("2612.70101", 0),
            "accepted_count",
            [0],
        ),
        (
            "missing_count",
            "2612.70102",
            HttpResponse(
                status=200,
                body=json.dumps(
                    {"externalIds": {"ArXiv": "2612.70102"}}
                ).encode(),
            ),
            "matched_without_count",
            [],
        ),
        (
            "missing_id",
            "2612.70103",
            HttpResponse(
                status=200,
                body=json.dumps({"externalIds": {}, "citationCount": 4}).encode(),
            ),
            "missing_returned_id",
            [],
        ),
        (
            "conflicting_id",
            "2612.70104",
            _ss_ok("2612.70199", 4),
            "conflicting_id",
            [],
        ),
        (
            "not_indexed",
            "2612.70105",
            HttpResponse(status=404, body=b'{"error":"missing"}'),
            "not_indexed",
            [],
        ),
        (
            "malformed",
            "2612.70106",
            HttpResponse(status=200, body=b"{not-json"),
            "malformed",
            [],
        ),
        (
            "auth",
            "2612.70107",
            HttpResponse(status=401, body=b'{"error":"unauthorized"}'),
            "authorization_failure",
            [],
        ),
        (
            "rate_limit",
            "2612.70108",
            HttpResponse(status=429, headers={"Retry-After": "5"}, body=b"{}"),
            "rate_limited",
            [],
        ),
        (
            "server_error",
            "2612.70109",
            HttpResponse(status=503, body=b"{}"),
            "server_error",
            [],
        ),
    ]
    for label, aid, response, expected_outcome, expected_counts in cases:
        c, _ = _new_store(tmp_path, label, aid)
        seen = []

        def transport(request, timeout_ms, *, _response=response):
            seen.append(request.path)
            return _response

        adapter = SemanticScholarAdapter(
            transport=transport,
            config=SemanticScholarConfig(timeout_ms=2500),
            policy=FreshnessPolicy(transient_retry_ms=2000, rate_limit_pause_ms=3000),
        )
        result = adapter.fetch(c, aid, now_ms=NOW)
        assert result.sent is True, label
        assert result.status == "committed", label
        assert result.outcome == expected_outcome, label
        assert seen == [semantic_scholar_lookup_path(aid)], label
        assert [
            o.citation_count for o in list_citation_observations(c, aid)
        ] == expected_counts, label
        if expected_outcome in ("timeout", "network_error"):
            assert result.accepted is False
        c.close()


def test_semantic_scholar_timeout_byte_limit_budget_and_shared_wait(tmp_path: Path) -> None:
    policy = FreshnessPolicy(transient_retry_ms=2000, rate_limit_pause_ms=5000)

    # Timeout maps to a fixed code and stores no observation or exception text.
    c, _ = _new_store(tmp_path, "timeout", "2612.70201")
    marker = "timeout-secret-exception-text"

    def timeout_transport(request, timeout_ms):
        raise TimeoutError(marker)

    timeout_result = SemanticScholarAdapter(
        transport=timeout_transport,
        config=SemanticScholarConfig(timeout_ms=999),
        policy=policy,
    ).fetch(c, "2612.70201", now_ms=NOW)
    assert timeout_result.sent is True
    assert timeout_result.outcome == "timeout"
    assert list_citation_observations(c, "2612.70201") == []
    state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
    assert state is not None and state.health == "degraded"
    assert marker not in repr(timeout_result)
    c.close()

    # Byte limit rejects an otherwise valid payload before classification.
    c, _ = _new_store(tmp_path, "byte_limit", "2612.70202")

    def oversized_transport(request, timeout_ms):
        return _ss_ok("2612.70202", 0)

    size_result = SemanticScholarAdapter(
        transport=oversized_transport,
        config=SemanticScholarConfig(max_response_bytes=10),
        policy=policy,
    ).fetch(c, "2612.70202", now_ms=NOW)
    assert size_result.sent is True
    assert size_result.outcome == "malformed"
    assert size_result.source_outcome is not None
    assert size_result.source_outcome.reason == "response_too_large"
    assert list_citation_observations(c, "2612.70202") == []
    c.close()

    # Independent per-run budget stops sending after its allowance is consumed.
    c, _ = _new_store(tmp_path, "budget", "2612.70203")
    calls = []

    def budget_transport(request, timeout_ms):
        calls.append(1)
        return _ss_ok("2612.70203", 1)

    budget = ProviderBudget(limit=1)
    adapter = SemanticScholarAdapter(
        transport=budget_transport,
        config=SemanticScholarConfig(),
        budget=budget,
        policy=policy,
    )
    first = adapter.fetch(c, "2612.70203", now_ms=NOW)
    second = adapter.fetch(c, "2612.70203", now_ms=NOW + 1)
    assert first.accepted is True
    assert second.sent is False
    assert second.status == "skipped_budget"
    assert len(calls) == 1
    assert budget.used == 1 and budget.remaining == 0
    c.close()

    # Shared provider waits suppress sends across adapter instances/processes.
    c, _ = _new_store(tmp_path, "shared_wait", "2612.70204")
    calls = []
    now = NOW

    def rate_transport(request, timeout_ms):
        calls.append("rate")
        return HttpResponse(
            status=429,
            headers={"Retry-After": "5"},
            body=b"{}",
        )

    rate_adapter = SemanticScholarAdapter(
        transport=rate_transport,
        config=SemanticScholarConfig(),
        policy=policy,
        clock=lambda: now,
    )
    rate_result = rate_adapter.fetch(c, "2612.70204", now_ms=now)
    assert rate_result.outcome == "rate_limited"
    assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).paused_until == now + 5000

    second_calls = []

    def second_transport(request, timeout_ms):
        second_calls.append("zero")
        return _ss_ok("2612.70204", 0)

    second_adapter = SemanticScholarAdapter(
        transport=second_transport,
        config=SemanticScholarConfig(),
        policy=policy,
        clock=lambda: now + 1000,
    )
    skipped = second_adapter.fetch(c, "2612.70204", now_ms=now + 1000)
    assert skipped.sent is False
    assert skipped.status == "skipped_provider_wait"
    assert skipped.wait_until == now + 5000
    assert second_calls == []
    assert len(calls) == 1
    resumed = second_adapter.fetch(c, "2612.70204", now_ms=now + 6000)
    assert resumed.sent is True
    assert resumed.outcome == "accepted_count"
    assert second_calls == ["zero"]
    c.close()

    # Missing subjects and active caller transactions never send or consume budget.
    c, _ = _new_store(tmp_path, "guards", None)
    calls = []
    budget = ProviderBudget(limit=1)
    adapter = SemanticScholarAdapter(
        transport=lambda request, timeout_ms: calls.append("send") or _ss_ok("2612.70205", 0),
        config=SemanticScholarConfig(),
        budget=budget,
        policy=policy,
    )
    missing = adapter.fetch(c, "2612.70205", now_ms=NOW)
    assert missing.sent is False and missing.status == "skipped_missing_subject"
    assert calls == [] and budget.used == 0
    _seed_paper(c, "2612.70205")
    with write_tx(c):
        active = adapter.fetch(c, "2612.70205", now_ms=NOW + 1)
        assert active.sent is False
        assert active.status == "skipped_active_transaction"
        assert calls == [] and budget.used == 0
    ok = adapter.fetch(c, "2612.70205", now_ms=NOW + 2)
    assert ok.sent is True and ok.accepted is True
    assert budget.used == 1


def test_fetch_semantic_scholar_citation_wrapper_and_redaction(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    c, _ = _new_store(tmp_path, "wrapper", "2612.70301")
    caplog.set_level("DEBUG")
    seen = []

    def transport(request, timeout_ms):
        seen.append((request, timeout_ms))
        return _ss_ok("2612.70301", 3)

    result = fetch_semantic_scholar_citation(
        c,
        "2612.70301",
        now_ms=NOW,
        transport=transport,
        config=SemanticScholarConfig(api_key=SECRET, timeout_ms=777),
    )
    assert result.accepted is True
    assert result.outcome == "accepted_count"
    assert seen[0][1] == 777
    assert seen[0][0].headers["x-api-key"] == SECRET
    assert SECRET not in repr(seen[0][0])
    assert SECRET not in repr(result)
    assert SECRET not in caplog.text
    assert SECRET not in "\n".join(tuple(c.iterdump()))
    c.close()


def test_default_sender_enforces_byte_limit_and_monotonic_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def large_response(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n" + b"x" * 4096
        )

    thread = _socket_pair_https_server(monkeypatch, large_response)
    request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.70401"),
        headers={"x-api-key": SECRET},
        max_response_bytes=64,
    )
    response = default_https_transport(request, 500)
    thread.join(timeout=1)
    assert response.status == 200
    assert response.body == b"x" * 65
    assert len(response.body) == 65

    # Steadily arriving bytes cannot extend the total monotonic deadline.
    stop = threading.Event()

    def steady_response(sock: socket.socket) -> None:
        sock.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 160\r\n\r\n")
        for _ in range(20):
            if stop.is_set():
                return
            sock.sendall(b"12345678")
            time.sleep(0.05)

    drip_thread = _socket_pair_https_server(monkeypatch, steady_response)
    drip_request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.70402"),
        headers={"x-api-key": SECRET},
        max_response_bytes=1024,
    )
    started = time.monotonic()
    timed_out = default_https_transport(drip_request, 100)
    elapsed = time.monotonic() - started
    stop.set()
    drip_thread.join(timeout=1)
    assert timed_out.status is None
    assert timed_out.error_class == "timeout"
    assert elapsed < 0.4

    # The same deadline covers a stalled header read.
    header_stop = threading.Event()

    def stalled_headers(sock: socket.socket) -> None:
        header_stop.wait(0.5)

    stalled_thread = _socket_pair_https_server(monkeypatch, stalled_headers)
    stalled_request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.70403"),
        max_response_bytes=1024,
    )
    started = time.monotonic()
    stalled = default_https_transport(stalled_request, 80)
    elapsed = time.monotonic() - started
    header_stop.set()
    stalled_thread.join(timeout=1)
    assert stalled.status is None
    assert stalled.error_class == "timeout"
    assert elapsed < 0.4


def test_semantic_scholar_clamps_effective_response_limit_and_redacts_request_repr(
    tmp_path: Path,
) -> None:
    c, _ = _new_store(tmp_path, "clamp_limit", "2612.70404")
    captured = []

    def transport(request, timeout_ms):
        captured.append(request)
        return _ss_ok("2612.70404", 0)

    adapter = SemanticScholarAdapter(
        transport=transport,
        config=SemanticScholarConfig(
            api_key=SECRET,
            max_response_bytes=MAX_PROVIDER_RESPONSE_BYTES + 1000,
        ),
    )
    result = adapter.fetch(c, "2612.70404", now_ms=NOW)
    assert result.accepted is True
    assert captured[0].max_response_bytes == MAX_PROVIDER_RESPONSE_BYTES
    assert SECRET not in repr(captured[0])
    c.close()


def test_semantic_scholar_oversized_status_dispositions_preserve_headers(
    tmp_path: Path,
) -> None:
    quota_body = b'{"message":"API rate limit exceeded for request; please slow down now"}'
    auth403_body = b'{"message":"Bad credentials supplied by caller; invalid token rejected"}'
    assert len(quota_body) > 64 and len(auth403_body) > 64
    oversized = b"x" * 80
    cases = [
        ("oversize_401", 401, {}, oversized, "authorization_failure", "authorization_failure"),
        ("oversize_404", 404, {}, oversized, "not_indexed", "not_indexed"),
        ("oversize_429", 429, {"Retry-After": "60"}, oversized, "rate_limited", "rate_limited"),
        ("oversize_503", 503, {"Retry-After": "30"}, oversized, "server_error", "http_503"),
        ("oversize_403_quota", 403, {"Retry-After": "15"}, quota_body, "rate_limited", "quota_exhausted"),
        ("oversize_403_auth", 403, {}, auth403_body, "authorization_failure", "authorization_failure"),
    ]
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )
    for idx, (label, status, headers, body, expected, expected_reason) in enumerate(cases):
        aid = f"2612.{70500 + idx:05d}"
        c, _ = _new_store(tmp_path, label, aid)
        captured = []

        def transport(request, timeout_ms, *, _status=status, _headers=headers, _body=body):
            captured.append(request)
            return HttpResponse(status=_status, headers=_headers, body=_body)

        adapter = SemanticScholarAdapter(
            transport=transport,
            config=SemanticScholarConfig(max_response_bytes=64),
            policy=policy,
            clock=lambda: NOW,
        )
        result = adapter.fetch(c, aid, now_ms=NOW)
        assert result.sent is True and result.status == "committed", label
        assert result.outcome == expected, label
        assert result.source_outcome.reason == expected_reason, label
        assert result.fetch_token is not None
        assert captured[0].max_response_bytes == 64, label
        assert list_citation_observations(c, aid) == [], label
        state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        attempt = get_citation_attempt(c, aid)
        if label == "oversize_404":
            assert attempt is not None and attempt.last_outcome == "not_indexed", label
            assert state is None, label
        elif label == "oversize_503":
            assert attempt is not None and attempt.last_outcome == "server_error", label
            assert state is not None and state.health == "degraded", label
            assert state.retry_at == NOW + 30_000, label
        elif label == "oversize_403_quota":
            assert attempt is None, label
            assert state is not None and state.health == "paused", label
            assert state.paused_until == NOW + 15_000, label
        elif label == "oversize_429":
            assert attempt is None, label
            assert state is not None and state.health == "paused", label
            assert state.paused_until == NOW + 60_000, label
        else:
            assert attempt is None, label
            assert state is not None and state.health == "paused", label
            assert state.last_error_class == "authorization_failure", label
        c.close()


def test_semantic_scholar_delayed_429_uses_receipt_clock_and_shared_pause(
    tmp_path: Path,
) -> None:
    c, env = _new_store(tmp_path, "delayed_429", "2612.70590")
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )
    adapter = SemanticScholarAdapter(
        transport=lambda request, timeout_ms: HttpResponse(
            status=429,
            headers={"Retry-After": "1"},
            body=b"{}",
        ),
        config=SemanticScholarConfig(),
        policy=policy,
        clock=lambda: NOW + 125,
    )
    result = adapter.fetch(c, "2612.70590", now_ms=NOW)
    assert result.sent is True and result.status == "committed"
    assert result.outcome == "rate_limited"
    assert result.fetch_token is not None
    assert result.received_at_ms == NOW + 125

    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 1000
        assert (
            provider_wait_until(other, SEMANTIC_SCHOLAR_SOURCE, NOW + 125)
            == NOW + 1125
        )
        assert get_citation_attempt(other, "2612.70590") is None
        assert list_citation_observations(other, "2612.70590") == []
        receipt_token = other.execute(
            """SELECT fetch_token FROM quality_provider_attempts
               WHERE provider=? ORDER BY rowid DESC LIMIT 1""",
            (SEMANTIC_SCHOLAR_SOURCE,),
        ).fetchone()
        assert int(receipt_token["fetch_token"]) == result.fetch_token

        calls = []

        def skipped_transport(request, timeout_ms):
            calls.append("send")
            return _ss_ok("2612.70590", 0)

        paused_adapter = SemanticScholarAdapter(
            transport=skipped_transport,
            config=SemanticScholarConfig(),
            policy=policy,
            clock=lambda: NOW + 1000,
        )
        skipped = paused_adapter.fetch(other, "2612.70590", now_ms=NOW + 1000)
        assert skipped.sent is False
        assert skipped.status == "skipped_provider_wait"
        assert skipped.wait_until == NOW + 1125
        assert calls == []
        assert get_citation_attempt(other, "2612.70590") is None
        assert list_citation_observations(other, "2612.70590") == []
    finally:
        other.close()
        c.close()


def test_github_adapter_public_and_archived_success_with_redaction(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    c, env = _new_store(tmp_path, "github_success", "2612.71001")
    decl_token = allocate_fetch_token(c, NOW + 1)
    meta_result = record_arxiv_metadata_observation(
        c,
        arxiv_id="2612.71001",
        version=1,
        now_ms=NOW + 1,
        comments=(
            "Code: https://github.com/Org/Public "
            "and https://github.com/Org/Archived"
        ),
        returned_id="2612.71001v1",
        fetch_token=decl_token,
    )
    assert meta_result.accepted is True
    bindings = {}
    for key in ("org/public", "org/archived"):
        decl_row = c.execute(
            """SELECT declaration_id FROM quality_repository_declarations
               WHERE arxiv_id=? AND repo_key=? ORDER BY declaration_id DESC LIMIT 1""",
            ("2612.71001", key),
        ).fetchone()
        assoc_row = c.execute(
            """SELECT association_id FROM quality_repository_associations
               WHERE arxiv_id=? AND repo_key=? ORDER BY association_id DESC LIMIT 1""",
            ("2612.71001", key),
        ).fetchone()
        assert decl_row is not None and assoc_row is not None
        bindings[key] = (int(decl_row["declaration_id"]), int(assoc_row["association_id"]))
    decl_public, assoc_public = bindings["org/public"]
    decl_archived, assoc_archived = bindings["org/archived"]
    captured: list[tuple[Any, int, bool]] = []
    caplog.set_level("DEBUG")

    def transport(request, timeout_ms):
        captured.append((request, timeout_ms, c.in_transaction))
        other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
        try:
            with write_tx(other):
                other.execute(
                    "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('gh_probe', '1')"
                )
        finally:
            other.close()
        if request.path.lower().endswith("/org/public"):
            return _gh_response("Org/Public")
        return _gh_response("Org/Archived", archived=True, stargazers_count=0)

    config = GitHubConfig(
        token=GITHUB_SECRET,
        timeout_ms=4321,
        total_timeout_ms=9000,
        max_response_bytes=8192,
        max_redirects=2,
        run_budget=10,
    )
    adapter = GitHubAdapter(transport=transport, config=config)
    public = adapter.fetch(
        c,
        "Org/Public",
        declaration_id=decl_public,
        association_id=assoc_public,
        now_ms=NOW + 10,
    )
    assert public.status == "committed"
    assert public.sent is True and public.sent_count == 1
    assert public.outcome == "accessible"
    assert public.accepted is True
    assert public.fetch_token is not None and public.fetch_token > 0
    assert captured[0][1] == 4321
    assert captured[0][2] is False
    request = captured[0][0]
    assert request.method == "GET"
    assert request.scheme == "https"
    assert request.host == "api.github.com"
    assert request.port == 443
    assert request.path == "/repos/Org/Public"
    assert request.url == "https://api.github.com/repos/Org/Public"
    assert request.max_response_bytes == 8192
    assert request.headers["Authorization"] == f"Bearer {GITHUB_SECRET}"
    assert GITHUB_SECRET not in repr(request)
    assert "Authorization" not in repr(request)
    assert GITHUB_SECRET not in repr(config)
    assert GITHUB_SECRET not in repr(public)
    assert GITHUB_SECRET not in caplog.text
    observations = list_repository_observations(c, "org/public")
    assert len(observations) == 1
    assert observations[0].stars == 7 and observations[0].forks == 2
    assert observations[0].archived is False
    assert observations[0].canonical_url == "https://github.com/Org/Public"

    archived = adapter.fetch(
        c,
        "Org/Archived",
        declaration_id=decl_archived,
        now_ms=NOW + 20,
    )
    assert archived.status == "committed"
    assert archived.outcome == "archived"
    assert archived.accepted is True
    assert archived.sent_count == 1
    archived_obs = list_repository_observations(c, "org/archived")
    assert len(archived_obs) == 1 and archived_obs[0].archived is True
    assert archived_obs[0].stars == 0
    assert adapter.budget.used == 2 and adapter.budget.remaining == 8
    dump = "\n".join(tuple(c.iterdump()))
    assert GITHUB_SECRET not in dump

    # Declarations resolve by unique open binding without an explicit declaration ID.
    resolved = fetch_github_repository(
        c,
        "Org/Public",
        now_ms=NOW + 30,
        transport=transport,
        config=GitHubConfig(token=None, run_budget=2),
    )
    assert resolved.status == "committed"
    assert resolved.outcome == "accessible"
    assert captured[-1][0].headers.get("Authorization") is None
    c.close()


def test_github_response_disposition_matrix_and_provider_state(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    marker = "github-exception-secret-text"
    def _case_response(idx: int, kind: str) -> Any:
        full_name = f"Case{idx}/Repo"
        if kind == "private":
            return _gh_response(full_name, private=True, visibility="private")
        if kind == "deleted":
            return HttpResponse(status=404, body=b'{"message":"Not Found"}')
        if kind == "legal":
            return HttpResponse(status=451, body=b'{"message":"Blocked"}')
        if kind == "quota403":
            return HttpResponse(
                status=403,
                headers={"Retry-After": "15"},
                body=b'{"message":"API rate limit exceeded for this account"}',
            )
        if kind == "auth403":
            return HttpResponse(status=403, body=b'{"message":"Bad credentials provided"}')
        if kind == "rate429":
            return HttpResponse(
                status=429,
                headers={"Retry-After": "45"},
                body=b"{}",
            )
        if kind == "server503":
            return HttpResponse(
                status=503,
                headers={"Retry-After": "30"},
                body=b"{}",
            )
        return TimeoutError(marker)

    cases = [
        ("private", "inaccessible", "private"),
        ("deleted", "inaccessible", "private_or_missing"),
        ("legal", "inaccessible", "legal_block"),
        ("quota403", "rate_limited", "rate_limited"),
        ("auth403", "authorization_failure", "authorization_failure"),
        ("rate429", "rate_limited", "rate_limited"),
        ("server503", "server_error", "http_503"),
        ("timeout", "timeout", "timeout"),
    ]
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )
    caplog.set_level("DEBUG")
    for idx, (label, expected, expected_reason) in enumerate(cases):
        aid = f"2612.{71100 + idx:05d}"
        full_name = f"Case{idx}/Repo"
        response_or_error = _case_response(idx, label)
        c, _ = _new_store(tmp_path, f"github_{label}", aid)
        decl, assoc = _declare_repo(c, aid, full_name, now_ms=NOW)
        captured = []

        def transport(request, timeout_ms, *, _item=response_or_error, _captured=captured):
            _captured.append(request)
            if isinstance(_item, BaseException):
                raise _item
            return _item

        adapter = GitHubAdapter(
            transport=transport,
            config=GitHubConfig(token=GITHUB_SECRET),
            policy=policy,
            clock=lambda: NOW + 10,
        )
        result = adapter.fetch(c, full_name, now_ms=NOW + 10)
        assert result.sent is True and result.status == "committed", label
        assert result.outcome == expected, label
        assert result.source_outcome.reason == expected_reason, label
        assert result.fetch_token is not None
        assert captured[0].headers["Authorization"] == f"Bearer {GITHUB_SECRET}"
        assert GITHUB_SECRET not in repr(captured[0])
        assert GITHUB_SECRET not in repr(result)
        assert marker not in repr(result)
        assert list_repository_observations(c, full_name.lower()) == [], label
        state = get_provider_state(c, GITHUB_SOURCE)
        attempt = get_repository_attempt(c, full_name.lower())
        if label in ("private", "deleted", "legal"):
            assert state is None, label
            assert attempt is not None, label
            assert attempt.last_outcome == "inaccessible", label
            assert attempt.definitive_outcome == "inaccessible", label
            assert attempt.definitive_reason == expected_reason, label
        elif label == "timeout":
            assert state is not None and state.health == "degraded", label
            assert state.retry_at == NOW + 10 + 2000, label
            assert attempt is not None and attempt.last_outcome == "timeout", label
        elif label == "server503":
            assert state is not None and state.health == "degraded", label
            assert state.retry_at == NOW + 10 + 30_000, label
            assert attempt is not None and attempt.last_outcome == "server_error", label
        elif label == "quota403":
            assert state is not None and state.health == "paused", label
            assert state.paused_until == NOW + 10 + 15_000, label
            assert attempt is None, label
        elif label == "rate429":
            assert state is not None and state.health == "paused", label
            assert state.paused_until == NOW + 10 + 45_000, label
            assert attempt is None, label
        else:
            assert state is not None and state.health == "paused", label
            assert state.paused_until == NOW + 10 + 120_000, label
            assert state.last_error_class == "authorization_failure", label
            assert attempt is None, label
        dump = "\n".join(tuple(c.iterdump()))
        assert GITHUB_SECRET not in dump
        assert marker not in dump
        c.close()


def test_github_redirects_visited_hop_budget_and_total_deadline(tmp_path: Path) -> None:
    policy = FreshnessPolicy(transient_retry_ms=2000)

    # Approved same-repository redirect is followed and each send charges budget.
    c, _ = _new_store(tmp_path, "gh_redirect_ok", "2612.71201")
    decl, _ = _declare_repo(c, "2612.71201", "Org/Move", now_ms=NOW)
    sent_paths = []

    def redirect_transport(request, timeout_ms):
        sent_paths.append((request.path, timeout_ms, c.in_transaction))
        if len(sent_paths) == 1:
            return HttpResponse(
                status=301,
                headers={"Location": "https://api.github.com/repos/org/move"},
            )
        return _gh_response("Org/Move")

    budget = ProviderBudget(limit=2)
    adapter = GitHubAdapter(
        transport=redirect_transport,
        config=GitHubConfig(timeout_ms=500, total_timeout_ms=2000),
        budget=budget,
        policy=policy,
    )
    result = adapter.fetch(c, "Org/Move", declaration_id=decl, now_ms=NOW + 1)
    assert result.status == "committed"
    assert result.outcome == "accessible"
    assert result.accepted is True
    assert result.sent_count == 2
    assert [path for path, _timeout, _tx in sent_paths] == [
        "/repos/Org/Move",
        "/repos/org/move",
    ]
    assert all(tx is False for _path, _timeout, tx in sent_paths)
    assert budget.used == 2 and budget.remaining == 0
    c.close()

    # Visiting the same target again rejects the redirect without an infinite loop.
    c, _ = _new_store(tmp_path, "gh_redirect_loop", "2612.71202")
    decl, _ = _declare_repo(c, "2612.71202", "Loop/Repo", now_ms=NOW)
    loop_calls = []

    def loop_transport(request, timeout_ms):
        loop_calls.append(request.path)
        if len(loop_calls) == 1:
            return HttpResponse(
                status=302,
                headers={"Location": "https://api.github.com/repos/loop/repo"},
            )
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/Loop/Repo"},
        )

    loop_budget = ProviderBudget(limit=5)
    loop_result = GitHubAdapter(
        transport=loop_transport,
        config=GitHubConfig(total_timeout_ms=2000),
        budget=loop_budget,
        policy=policy,
    ).fetch(c, "Loop/Repo", declaration_id=decl, now_ms=NOW + 10)
    assert loop_result.status == "committed"
    assert loop_result.outcome == "redirect_rejected"
    assert loop_result.source_outcome.reason == "unapproved_redirect"
    assert loop_result.sent_count == 2
    assert len(loop_calls) == 2
    assert loop_budget.used == 2
    assert get_repository_attempt(c, "loop/repo").last_outcome == "redirect_rejected"
    c.close()

    # Unapproved redirect host or repository is not followed.
    c, _ = _new_store(tmp_path, "gh_redirect_bad", "2612.71203")
    decl, _ = _declare_repo(c, "2612.71203", "Safe/Repo", now_ms=NOW)
    bad_calls = []

    def bad_transport(request, timeout_ms):
        bad_calls.append(request.path)
        return HttpResponse(
            status=301,
            headers={"Location": "https://evil.example/repos/Safe/Repo"},
        )

    bad_result = GitHubAdapter(
        transport=bad_transport,
        config=GitHubConfig(total_timeout_ms=2000),
        policy=policy,
    ).fetch(c, "Safe/Repo", declaration_id=decl, now_ms=NOW + 20)
    assert bad_result.outcome == "redirect_rejected"
    assert bad_result.sent_count == 1
    assert len(bad_calls) == 1
    assert list_repository_observations(c, "safe/repo") == []
    c.close()

    # Hop limit and per-send budget stop further sends.
    c, _ = _new_store(tmp_path, "gh_redirect_hop_limit", "2612.71204")
    decl, _ = _declare_repo(c, "2612.71204", "Hop/Repo", now_ms=NOW)
    hop_calls = []

    def hop_transport(request, timeout_ms):
        hop_calls.append(request.path)
        if len(hop_calls) == 1:
            return HttpResponse(
                status=307,
                headers={"Location": "https://api.github.com/repos/hop/repo"},
            )
        return HttpResponse(
            status=303,
            headers={"Location": "https://api.github.com/repos/Hop/Repo"},
        )

    hop_result = GitHubAdapter(
        transport=hop_transport,
        config=GitHubConfig(max_redirects=1, total_timeout_ms=2000),
        policy=policy,
    ).fetch(c, "Hop/Repo", declaration_id=decl, now_ms=NOW + 30)
    assert hop_result.outcome == "redirect_rejected"
    assert hop_result.sent_count == 2
    c.close()

    c, _ = _new_store(tmp_path, "gh_redirect_budget", "2612.71205")
    decl, _ = _declare_repo(c, "2612.71205", "Budget/Repo", now_ms=NOW)
    budget_calls = []

    def budget_transport(request, timeout_ms):
        budget_calls.append(request.path)
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/budget/repo"},
        )

    small_budget = ProviderBudget(limit=1)
    budget_result = GitHubAdapter(
        transport=budget_transport,
        config=GitHubConfig(total_timeout_ms=2000),
        budget=small_budget,
        policy=policy,
    ).fetch(c, "Budget/Repo", declaration_id=decl, now_ms=NOW + 40)
    assert budget_result.status == "stopped_budget"
    assert budget_result.sent is True and budget_result.sent_count == 1
    assert len(budget_calls) == 1
    assert small_budget.used == 1
    c.close()

    # Total deadline expires before a redirect hop can be admitted.
    c, _ = _new_store(tmp_path, "gh_redirect_deadline", "2612.71206")
    decl, _ = _declare_repo(c, "2612.71206", "Slow/Repo", now_ms=NOW)
    deadline_calls = []
    mono_now = [0.0]

    def fake_monotonic():
        return mono_now[0]

    def deadline_transport(request, timeout_ms):
        deadline_calls.append((request.path, timeout_ms))
        mono_now[0] = 2.0
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/slow/repo"},
        )

    deadline_result = GitHubAdapter(
        transport=deadline_transport,
        config=GitHubConfig(timeout_ms=500, total_timeout_ms=1000),
        monotonic=fake_monotonic,
        policy=policy,
    ).fetch(c, "Slow/Repo", declaration_id=decl, now_ms=NOW + 50)
    assert deadline_result.status == "stopped_deadline"
    assert deadline_result.sent is True
    assert deadline_result.sent_count == 1
    assert len(deadline_calls) == 1
    assert list_repository_observations(c, "slow/repo") == []
    c.close()


def test_github_in_flight_declaration_removal_deletion_and_admission_guards(
    tmp_path: Path,
) -> None:
    policy = FreshnessPolicy(transient_retry_ms=3000, repository_freshness_ms=100000)

    # Declaration removal while the request is in flight prevents the observation commit.
    c, _ = _new_store(tmp_path, "gh_removed_inflight", "2612.71301")
    decl, assoc = _declare_repo(c, "2612.71301", "Gone/Repo", now_ms=NOW)
    tx_states = []

    def removal_transport(request, timeout_ms):
        tx_states.append(c.in_transaction)
        removed = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.71301",
            version=1,
            now_ms=NOW + 5,
            comments="No repository link",
            returned_id="2612.71301v1",
            fetch_token=allocate_fetch_token(c, NOW + 4),
        )
        assert removed.accepted is True
        return _gh_response("Gone/Repo")

    removed_result = GitHubAdapter(
        transport=removal_transport,
        config=GitHubConfig(),
        policy=policy,
    ).fetch(c, "Gone/Repo", declaration_id=decl, now_ms=NOW + 2)
    assert tx_states == [False]
    assert removed_result.status == "committed"
    assert removed_result.outcome == "accessible"
    assert removed_result.commit_result is not None
    assert removed_result.commit_result.accepted is False
    assert removed_result.commit_result.subject_missing is True
    assert removed_result.commit_result.outcome == "declaration_missing"
    assert list_repository_observations(c, "gone/repo") == []
    # The ended association also blocks admission without consuming budget or sending.
    calls = []
    guard_adapter = GitHubAdapter(
        transport=lambda request, timeout_ms: calls.append("send") or _gh_response("Gone/Repo"),
        config=GitHubConfig(),
        policy=policy,
    )
    skipped_removed = guard_adapter.fetch(
        c, "Gone/Repo", declaration_id=decl, now_ms=NOW + 10
    )
    assert skipped_removed.sent is False
    assert skipped_removed.status == "skipped_missing_declaration"
    assert calls == [] and guard_adapter.budget.used == 0
    c.close()

    # Paper deletion while the request is in flight also rejects the stale completion.
    c, _ = _new_store(tmp_path, "gh_deleted_inflight", "2612.71302")
    decl, _ = _declare_repo(c, "2612.71302", "Deleted/Repo", now_ms=NOW)

    def deletion_transport(request, timeout_ms):
        with write_tx(c):
            c.execute("DELETE FROM paper_versions WHERE arxiv_id='2612.71302'")
            c.execute("DELETE FROM papers WHERE arxiv_id='2612.71302'")
        return _gh_response("Deleted/Repo")

    deleted_result = GitHubAdapter(
        transport=deletion_transport,
        config=GitHubConfig(),
        policy=policy,
    ).fetch(c, "Deleted/Repo", declaration_id=decl, now_ms=NOW + 2)
    assert deleted_result.commit_result is not None
    assert deleted_result.commit_result.accepted is False
    assert deleted_result.commit_result.subject_missing is True
    assert deleted_result.commit_result.outcome == "declaration_missing"
    assert list_repository_observations(c, "deleted/repo") == []
    c.close()

    # Admission guards: transaction, mismatch, provider wait, budget.
    c, _ = _new_store(tmp_path, "gh_guards", "2612.71303")
    decl, assoc = _declare_repo(c, "2612.71303", "Guard/Repo", now_ms=NOW)
    calls = []
    budget = ProviderBudget(limit=2)
    adapter = GitHubAdapter(
        transport=lambda request, timeout_ms: calls.append("send") or _gh_response("Guard/Repo"),
        config=GitHubConfig(),
        budget=budget,
        policy=policy,
    )
    with write_tx(c):
        active = adapter.fetch(c, "Guard/Repo", declaration_id=decl, now_ms=NOW + 1)
        assert active.sent is False and active.status == "skipped_active_transaction"
        assert calls == [] and budget.used == 0
    mismatch = adapter.fetch(
        c, "Other/Repo", declaration_id=decl, now_ms=NOW + 2
    )
    assert mismatch.sent is False and mismatch.status == "skipped_declaration_mismatch"
    wrong_assoc = adapter.fetch(
        c,
        "Guard/Repo",
        declaration_id=decl,
        association_id=assoc + 99,
        now_ms=NOW + 3,
    )
    assert wrong_assoc.sent is False
    assert wrong_assoc.status == "skipped_declaration_mismatch"
    record_provider_failure(
        c,
        provider=GITHUB_SOURCE,
        outcome=PROVIDER_RATE_LIMITED,
        now_ms=NOW + 4,
        retry_after_ms=5000,
        policy=policy,
    )
    waited = adapter.fetch(c, "Guard/Repo", declaration_id=decl, now_ms=NOW + 5)
    assert waited.sent is False and waited.status == "skipped_provider_wait"
    assert waited.wait_until == NOW + 4 + 5000
    assert calls == [] and budget.used == 0
    zero_budget = ProviderBudget(limit=0)
    no_budget_adapter = GitHubAdapter(
        transport=lambda request, timeout_ms: calls.append("send") or _gh_response("Guard/Repo"),
        config=GitHubConfig(),
        budget=zero_budget,
        policy=policy,
    )
    # Provider wait still applies; use a later time past the pause to exercise budget.
    no_budget = no_budget_adapter.fetch(
        c, "Guard/Repo", declaration_id=decl, now_ms=NOW + 10_000
    )
    assert no_budget.sent is False and no_budget.status == "skipped_budget"
    assert calls == [] and zero_budget.used == 0
    c.close()


def test_provider_state_and_budgets_are_independent_between_semantic_and_github(
    tmp_path: Path,
) -> None:
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        rate_limit_pause_ms=5000,
        auth_pause_ms=120_000,
    )
    # A paused Semantic Scholar provider does not block GitHub acquisition.
    c, _ = _new_store(tmp_path, "provider_independent_a", "2612.71401")
    decl, _ = _declare_repo(c, "2612.71401", "Ind/A", now_ms=NOW)
    semantic = SemanticScholarAdapter(
        transport=lambda request, timeout_ms: HttpResponse(status=429, headers={"Retry-After": "60"}, body=b"{}"),
        config=SemanticScholarConfig(run_budget=5),
        policy=policy,
    )
    first = semantic.fetch(c, "2612.71401", now_ms=NOW + 1)
    assert first.outcome == "rate_limited"
    assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).health == "paused"
    github = GitHubAdapter(
        transport=lambda request, timeout_ms: _gh_response("Ind/A"),
        config=GitHubConfig(token=GITHUB_SECRET, run_budget=5),
        policy=policy,
    )
    gh_result = github.fetch(c, "Ind/A", declaration_id=decl, now_ms=NOW + 2)
    assert gh_result.accepted is True and gh_result.outcome == "accessible"
    assert get_provider_state(c, GITHUB_SOURCE).health == "ok"
    assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).health == "paused"
    assert semantic.budget is not github.budget
    assert semantic.budget.used == 1 and github.budget.used == 1
    c.close()

    # A paused GitHub provider does not block Semantic Scholar acquisition.
    c, _ = _new_store(tmp_path, "provider_independent_b", "2612.71402")
    decl, _ = _declare_repo(c, "2612.71402", "Ind/B", now_ms=NOW)
    gh_paused = GitHubAdapter(
        transport=lambda request, timeout_ms: HttpResponse(status=429, headers={"Retry-After": "60"}, body=b"{}"),
        config=GitHubConfig(run_budget=5),
        policy=policy,
    )
    gh_first = gh_paused.fetch(c, "Ind/B", declaration_id=decl, now_ms=NOW + 1)
    assert gh_first.outcome == "rate_limited"
    assert get_provider_state(c, GITHUB_SOURCE).health == "paused"
    semantic_ok = SemanticScholarAdapter(
        transport=lambda request, timeout_ms: _ss_ok("2612.71402", 0),
        config=SemanticScholarConfig(run_budget=5),
        policy=policy,
    )
    ss_result = semantic_ok.fetch(c, "2612.71402", now_ms=NOW + 2)
    assert ss_result.accepted is True and ss_result.outcome == "accepted_count"
    assert get_provider_state(c, GITHUB_SOURCE).health == "paused"
    c.close()


def test_github_public_default_sender_fixed_host_guard() -> None:
    # The GitHub default sender only permits canonical api.github.com GETs.
    blocked = default_github_https_transport(
        HttpRequest(
            method="POST",
            scheme="https",
            host="api.github.com",
            port=443,
            path="/repos/Org/Repo",
            max_response_bytes=1024,
        ),
        100,
    )
    assert blocked.status is None and blocked.error_class == "network_error"
    blocked_host = default_https_transport(
        HttpRequest(
            method="GET",
            scheme="https",
            host="example.com",
            port=443,
            path="/repos/Org/Repo",
            max_response_bytes=1024,
        ),
        100,
    )
    assert blocked_host.status is None and blocked_host.error_class == "network_error"


def test_default_sender_deadline_covers_connect_steady_headers_and_chunk_framing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Slow connection/DNS setup is cancelled and reaped at the deadline.
    class SlowConnectHTTPSConnection(http.client.HTTPConnection):
        def __init__(self, host, port, timeout=None):
            super().__init__(host, port, timeout=timeout)

        def connect(self):
            time.sleep(0.5)

    monkeypatch.setattr(http.client, "HTTPSConnection", SlowConnectHTTPSConnection)
    slow_request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.72001"),
        max_response_bytes=1024,
    )
    started = time.monotonic()
    slow_response = default_https_transport(slow_request, 100)
    elapsed = time.monotonic() - started
    assert slow_response.status is None
    assert slow_response.error_class == "timeout"
    assert elapsed < 0.3

    # A steady single header line cannot extend the total deadline.
    def steady_header(sock: socket.socket) -> None:
        sock.sendall(b"HTTP/1.1 200 OK\r\nX-Slow: ")
        for _ in range(18):
            sock.sendall(b"a")
            time.sleep(0.03)
        sock.sendall(b"\r\nContent-Length: 0\r\n\r\n")

    header_thread = _socket_pair_https_server(monkeypatch, steady_header)
    header_request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.72002"),
        max_response_bytes=1024,
    )
    started = time.monotonic()
    header_response = default_https_transport(header_request, 100)
    elapsed = time.monotonic() - started
    header_thread.join(timeout=1)
    assert header_response.status is None
    assert header_response.error_class == "timeout"
    assert elapsed < 0.3

    # A steadily fed chunk-size line is cancelled at the same deadline.
    def steady_chunk_line(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        for byte in b"1000\r\n":
            sock.sendall(bytes([byte]))
            time.sleep(0.04)

    chunk_thread = _socket_pair_https_server(monkeypatch, steady_chunk_line)
    chunk_request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.72003"),
        max_response_bytes=1024,
    )
    started = time.monotonic()
    chunk_response = default_https_transport(chunk_request, 100)
    elapsed = time.monotonic() - started
    chunk_thread.join(timeout=1)
    assert chunk_response.status is None
    assert chunk_response.error_class == "timeout"
    assert elapsed < 0.3


def test_default_sender_caps_body_consumption_including_header_readahead(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client_sock, server_sock = socket.socketpair()
    counter = mmap.mmap(-1, 8)
    counter[0:8] = struct.pack("Q", 0)
    real_makefile = client_sock.makefile

    class RecordingRaw:
        def __init__(self, raw):
            self._raw = raw

        def read(self, size=-1):
            try:
                data = self._raw.read(size)
            except OSError:
                return b""
            if data:
                previous = struct.unpack("Q", counter[0:8])[0]
                counter[0:8] = struct.pack("Q", previous + len(data))
            return data

        def close(self):
            try:
                self._raw.close()
            except Exception:
                pass

    class FakeBuffered:
        def __init__(self, raw):
            self._raw = raw

        def detach(self):
            return self._raw

        def close(self):
            pass

    class ProxySocket:
        def makefile(self, mode="rb", buffering=None):
            return FakeBuffered(RecordingRaw(real_makefile("rb", buffering=0)))

        def __getattr__(self, name):
            return getattr(client_sock, name)

    proxy_sock = ProxySocket()
    header = b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n"

    def serve() -> None:
        try:
            data = b""
            while b"\r\n\r\n" not in data:
                chunk = server_sock.recv(4096)
                if not chunk:
                    return
                data += chunk
            server_sock.sendall(header + b"x" * 4096)
        except OSError:
            pass
        finally:
            try:
                server_sock.close()
            except OSError:
                pass

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()

    class PairProxyHTTPSConnection(http.client.HTTPConnection):
        def __init__(self, host, port, timeout=None):
            super().__init__(host, port, timeout=timeout)
            self.sock = None

        def connect(self):
            self.sock = proxy_sock

    monkeypatch.setattr(http.client, "HTTPSConnection", PairProxyHTTPSConnection)
    request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.72004"),
        headers={"x-api-key": SECRET},
        max_response_bytes=64,
    )
    response = default_https_transport(request, 500)
    thread.join(timeout=1)
    consumed = struct.unpack("Q", counter[0:8])[0]
    assert response.status == 200
    assert response.body == b"x" * 65
    assert consumed == len(header) + 65
    counter.close()


def test_default_clock_wrappers_use_receipt_time_for_waits_and_observations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock_box = [NOW]
    monkeypatch.setattr(time, "time", lambda: clock_box[0] / 1000.0)
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )

    # Semantic Scholar wrapper success and delayed-429 pause without clock override.
    c, env = _new_store(tmp_path, "default_clock_ss", "2612.72101")

    def ss_success_transport(request, timeout_ms):
        clock_box[0] = NOW + 130
        return _ss_ok("2612.72101", 0)

    success = fetch_semantic_scholar_citation(
        c,
        "2612.72101",
        now_ms=NOW,
        transport=ss_success_transport,
        config=SemanticScholarConfig(),
        policy=policy,
    )
    assert success.outcome == "accepted_count"
    assert success.received_at_ms == NOW + 130
    ss_obs = list_citation_observations(c, "2612.72101")
    assert len(ss_obs) == 1 and ss_obs[0].observed_at == NOW + 130
    assert ss_obs[0].fetch_token == success.fetch_token
    c.close()

    c, env = _new_store(tmp_path, "default_clock_ss_429", "2612.72102")
    clock_box[0] = NOW

    def ss_429_transport(request, timeout_ms):
        clock_box[0] = NOW + 125
        return HttpResponse(
            status=429,
            headers={"Retry-After": "1"},
            body=b"{}",
        )

    delayed = fetch_semantic_scholar_citation(
        c,
        "2612.72102",
        now_ms=NOW,
        transport=ss_429_transport,
        config=SemanticScholarConfig(),
        policy=policy,
    )
    assert delayed.outcome == "rate_limited"
    assert delayed.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.paused_until == NOW + 125 + 1000
        assert get_citation_attempt(other, "2612.72102") is None
        calls = []
        paused = fetch_semantic_scholar_citation(
            other,
            "2612.72102",
            now_ms=NOW + 1000,
            transport=lambda request, timeout_ms: calls.append("send") or _ss_ok("2612.72102", 0),
            config=SemanticScholarConfig(),
            policy=policy,
        )
        assert paused.sent is False and paused.status == "skipped_provider_wait"
        assert paused.wait_until == NOW + 1125
        assert calls == []
        assert get_citation_attempt(other, "2612.72102") is None
        assert list_citation_observations(other, "2612.72102") == []
    finally:
        other.close()
        c.close()

    # GitHub wrapper success and delayed-429 pause without clock override.
    c, env = _new_store(tmp_path, "default_clock_gh", "2612.72103")
    decl, _ = _declare_repo(c, "2612.72103", "Clock/Repo", now_ms=NOW)
    clock_box[0] = NOW

    def gh_success_transport(request, timeout_ms):
        clock_box[0] = NOW + 140
        return _gh_response("Clock/Repo")

    gh_success = fetch_github_repository(
        c,
        "Clock/Repo",
        declaration_id=decl,
        now_ms=NOW,
        transport=gh_success_transport,
        config=GitHubConfig(),
        policy=policy,
    )
    assert gh_success.outcome == "accessible"
    assert gh_success.received_at_ms == NOW + 140
    gh_obs = list_repository_observations(c, "clock/repo")
    assert len(gh_obs) == 1 and gh_obs[0].observed_at == NOW + 140
    assert gh_obs[0].fetch_token == gh_success.fetch_token
    c.close()

    c, env = _new_store(tmp_path, "default_clock_gh_429", "2612.72104")
    decl, _ = _declare_repo(c, "2612.72104", "Clock/Pause", now_ms=NOW)
    clock_box[0] = NOW

    def gh_429_transport(request, timeout_ms):
        clock_box[0] = NOW + 125
        return HttpResponse(
            status=429,
            headers={"Retry-After": "1"},
            body=b"{}",
        )

    gh_delayed = fetch_github_repository(
        c,
        "Clock/Pause",
        declaration_id=decl,
        now_ms=NOW,
        transport=gh_429_transport,
        config=GitHubConfig(),
        policy=policy,
    )
    assert gh_delayed.outcome == "rate_limited"
    assert gh_delayed.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, GITHUB_SOURCE)
        assert state is not None and state.paused_until == NOW + 125 + 1000
        calls = []
        paused = fetch_github_repository(
            other,
            "Clock/Pause",
            declaration_id=decl,
            now_ms=NOW + 1000,
            transport=lambda request, timeout_ms: calls.append("send") or _gh_response("Clock/Pause"),
            config=GitHubConfig(),
            policy=policy,
        )
        assert paused.sent is False and paused.status == "skipped_provider_wait"
        assert paused.wait_until == NOW + 1125
        assert calls == []
        assert get_repository_attempt(other, "clock/pause") is None
        assert list_repository_observations(other, "clock/pause") == []
    finally:
        other.close()
        c.close()


def test_stalled_body_status_preserves_wait_headers_through_default_sender(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock_box = [NOW + 125]
    monkeypatch.setattr(time, "time", lambda: clock_box[0] / 1000.0)
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )

    # Semantic Scholar 429 and 503 headers arrive while the body stalls.
    c, env = _new_store(tmp_path, "stall_ss_429", "2612.72201")
    stop = threading.Event()

    def send_429_headers(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 429 Too Many Requests\r\n"
            b"Retry-After: 60\r\n"
            b"Content-Length: 100\r\n\r\n"
        )
        stop.wait(0.5)

    thread = _socket_pair_https_server(monkeypatch, send_429_headers)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.72201",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=policy,
    )
    stop.set()
    thread.join(timeout=1)
    assert result.outcome == "rate_limited"
    assert result.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 60_000
        assert get_citation_attempt(other, "2612.72201") is None
        assert list_citation_observations(other, "2612.72201") == []
    finally:
        other.close()
        c.close()

    c, env = _new_store(tmp_path, "stall_ss_503", "2612.72202")
    stop = threading.Event()

    def send_503_headers(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 503 Service Unavailable\r\n"
            b"Retry-After: 30\r\n"
            b"Content-Length: 100\r\n\r\n"
        )
        stop.wait(0.5)

    thread = _socket_pair_https_server(monkeypatch, send_503_headers)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.72202",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=policy,
    )
    stop.set()
    thread.join(timeout=1)
    assert result.outcome == "server_error"
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.health == "degraded"
        assert state.retry_at == NOW + 125 + 30_000
    finally:
        other.close()
        c.close()

    # GitHub 429 headers with a stalled body also keep the explicit wait.
    c, env = _new_store(tmp_path, "stall_gh_429", "2612.72203")
    decl, _ = _declare_repo(c, "2612.72203", "Stall/Repo", now_ms=NOW)
    stop = threading.Event()

    def send_gh_429_headers(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 429 Too Many Requests\r\n"
            b"Retry-After: 45\r\n"
            b"Content-Length: 100\r\n\r\n"
        )
        stop.wait(0.5)

    thread = _socket_pair_https_server(monkeypatch, send_gh_429_headers)
    gh_result = fetch_github_repository(
        c,
        "Stall/Repo",
        declaration_id=decl,
        now_ms=NOW,
        config=GitHubConfig(timeout_ms=1000, total_timeout_ms=2000),
        policy=policy,
    )
    stop.set()
    thread.join(timeout=1)
    assert gh_result.outcome == "rate_limited"
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, GITHUB_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 45_000
        assert list_repository_observations(other, "stall/repo") == []
    finally:
        other.close()
        c.close()
