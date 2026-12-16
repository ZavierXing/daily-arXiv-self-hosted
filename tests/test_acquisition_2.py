"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._acquisition_shared import *  # noqa: F401,F403


def test_github_redirect_hop_readmission_checks_pause_and_association(
    tmp_path: Path,
) -> None:
    policy = FreshnessPolicy(transient_retry_ms=2000, rate_limit_pause_ms=5000)

    # Separate connection commits a 60-second provider pause between hops.
    c, env = _new_store(tmp_path, "gh_hop_pause", "2612.72301")
    decl, _ = _declare_repo(c, "2612.72301", "Hop/Pause", now_ms=NOW)
    calls = []

    def pause_between_hops(request, timeout_ms):
        calls.append(request.path)
        other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
        try:
            record_provider_failure(
                other,
                provider=GITHUB_SOURCE,
                outcome=PROVIDER_RATE_LIMITED,
                now_ms=NOW + 1,
                retry_after_ms=60_000,
                policy=policy,
            )
        finally:
            other.close()
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/hop/pause"},
        )

    budget = ProviderBudget(limit=5)
    result = GitHubAdapter(
        transport=pause_between_hops,
        config=GitHubConfig(total_timeout_ms=5000),
        budget=budget,
        policy=policy,
        clock=lambda: NOW + 1,
    ).fetch(c, "Hop/Pause", declaration_id=decl, now_ms=NOW + 1)
    assert result.status == "stopped_provider_wait"
    assert result.sent is True and result.sent_count == 1
    assert result.fetch_token is not None
    assert result.wait_until == NOW + 1 + 60_000
    assert len(calls) == 1
    assert budget.used == 1
    assert get_repository_attempt(c, "hop/pause") is None
    assert list_repository_observations(c, "hop/pause") == []
    c.close()

    # Separate connection removes the declaration between hops.
    c, env = _new_store(tmp_path, "gh_hop_closed", "2612.72302")
    decl, _ = _declare_repo(c, "2612.72302", "Hop/Closed", now_ms=NOW)
    calls = []

    def close_between_hops(request, timeout_ms):
        calls.append(request.path)
        other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
        try:
            removed = record_arxiv_metadata_observation(
                other,
                arxiv_id="2612.72302",
                version=1,
                now_ms=NOW + 2,
                comments="No repository link",
                returned_id="2612.72302v1",
                fetch_token=allocate_fetch_token(other, NOW + 1),
            )
            assert removed.accepted is True
        finally:
            other.close()
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/hop/closed"},
        )

    budget = ProviderBudget(limit=5)
    result = GitHubAdapter(
        transport=close_between_hops,
        config=GitHubConfig(total_timeout_ms=5000),
        budget=budget,
        policy=policy,
        clock=lambda: NOW + 2,
    ).fetch(c, "Hop/Closed", declaration_id=decl, now_ms=NOW + 2)
    assert result.status == "stopped_declaration_missing"
    assert result.sent is True and result.sent_count == 1
    assert result.fetch_token is not None
    assert len(calls) == 1
    assert budget.used == 1
    assert list_repository_observations(c, "hop/closed") == []
    assert get_repository_attempt(c, "hop/closed") is None
    c.close()


def test_github_declaration_resolution_repeat_refresh_ambiguity_and_association_mismatch(
    tmp_path: Path,
) -> None:
    policy = FreshnessPolicy(transient_retry_ms=2000)

    # Repeated verified observations for the same version/repo share one association.
    c, _ = _new_store(tmp_path, "gh_repeat_refresh", "2612.72401")
    for idx, ts in enumerate((NOW + 1, NOW + 2), start=1):
        recorded = record_arxiv_metadata_observation(
            c,
            arxiv_id="2612.72401",
            version=1,
            now_ms=ts,
            comments="Code: https://github.com/Test/Repo",
            returned_id="2612.72401v1",
            fetch_token=allocate_fetch_token(c, ts),
        )
        assert recorded.accepted is True
    calls = []
    result = fetch_github_repository(
        c,
        "Test/Repo",
        now_ms=NOW + 10,
        transport=lambda request, timeout_ms: calls.append(request.path) or _gh_response("Test/Repo"),
        config=GitHubConfig(),
        policy=policy,
        clock=lambda: NOW + 10,
    )
    assert result.status == "committed" and result.accepted is True
    assert result.outcome == "accessible"
    assert len(calls) == 1
    assert len(list_repository_observations(c, "test/repo")) == 1
    c.close()

    # Fresh unambiguous declaration rejects a caller-supplied mismatched association ID.
    c, _ = _new_store(tmp_path, "gh_bad_association", "2612.72402")
    decl, assoc = _declare_repo(c, "2612.72402", "Test/Repo", now_ms=NOW)
    calls = []
    budget = ProviderBudget(limit=5)
    adapter = GitHubAdapter(
        transport=lambda request, timeout_ms: calls.append(request.path) or _gh_response("Test/Repo"),
        config=GitHubConfig(),
        budget=budget,
        policy=policy,
    )
    mismatch = adapter.fetch(
        c,
        "Test/Repo",
        association_id=assoc + 99,
        now_ms=NOW + 10,
    )
    assert mismatch.status == "skipped_declaration_mismatch"
    assert mismatch.sent is False and mismatch.fetch_token is None
    assert calls == [] and budget.used == 0
    c.close()

    # Two distinct open associations make key-only lookup ambiguous.
    c, _ = _new_store(tmp_path, "gh_ambiguous", "2612.72403")
    _seed_paper(c, "2612.72404")
    decl1, assoc1 = _declare_repo(c, "2612.72403", "Shared/Repo", now_ms=NOW)
    decl2, assoc2 = _declare_repo(c, "2612.72404", "Shared/Repo", now_ms=NOW + 1)
    assert assoc1 != assoc2
    calls = []
    budget = ProviderBudget(limit=5)
    adapter = GitHubAdapter(
        transport=lambda request, timeout_ms: calls.append(request.path) or _gh_response("Shared/Repo"),
        config=GitHubConfig(),
        budget=budget,
        policy=policy,
    )
    ambiguous = adapter.fetch(c, "Shared/Repo", now_ms=NOW + 10)
    assert ambiguous.status == "skipped_ambiguous_declaration"
    assert ambiguous.sent is False and calls == [] and budget.used == 0
    mismatch = adapter.fetch(
        c,
        "Shared/Repo",
        association_id=assoc1 + 999,
        now_ms=NOW + 11,
    )
    assert mismatch.status == "skipped_declaration_mismatch"
    assert mismatch.sent is False and calls == [] and budget.used == 0
    explicit = adapter.fetch(
        c,
        "Shared/Repo",
        association_id=assoc1,
        now_ms=NOW + 12,
    )
    assert explicit.status == "committed" and explicit.accepted is True
    assert len(calls) == 1 and budget.used == 1
    c.close()


def test_github_rejected_redirect_redacts_echoed_credential(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("DEBUG")
    c, _ = _new_store(tmp_path, "gh_redirect_secret", "2612.72501")
    decl, _ = _declare_repo(c, "2612.72501", "Safe/Repo", now_ms=NOW)
    echoed_location = (
        f"https://api.github.com/repos/Safe/Repo?access_token={GITHUB_SECRET}"
    )

    def transport(request, timeout_ms):
        return HttpResponse(
            status=302,
            headers={"Location": echoed_location},
        )

    result = GitHubAdapter(
        transport=transport,
        config=GitHubConfig(token=GITHUB_SECRET),
        policy=FreshnessPolicy(transient_retry_ms=2000),
        clock=lambda: NOW,
    ).fetch(c, "Safe/Repo", declaration_id=decl, now_ms=NOW)
    assert result.status == "committed"
    assert result.outcome == "redirect_rejected"
    assert result.source_outcome is not None
    assert result.source_outcome.reason == "unapproved_redirect"
    assert result.source_outcome.http_status == 302
    assert result.source_outcome.redirect_url is None
    assert result.sent_count == 1
    assert GITHUB_SECRET not in repr(result)
    assert GITHUB_SECRET not in caplog.text
    dump = "\n".join(tuple(c.iterdump()))
    assert GITHUB_SECRET not in dump
    assert get_repository_attempt(c, "safe/repo").last_outcome == "redirect_rejected"
    c.close()


def test_default_sender_403_stalled_body_retains_headers_and_bounded_diagnostic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = threading.Event()

    def stalled_403(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 403 Forbidden\r\n"
            b"X-RateLimit-Remaining: 0\r\n"
            b"Retry-After: 15\r\n"
            b"Content-Length: 100\r\n\r\n"
        )
        stop.wait(0.5)

    thread = _socket_pair_https_server(monkeypatch, stalled_403)
    request = HttpRequest(
        method="GET",
        scheme="https",
        host="api.semanticscholar.org",
        port=443,
        path=semantic_scholar_lookup_path("2612.72005"),
        max_response_bytes=64,
    )
    started = time.monotonic()
    response = default_https_transport(request, 150)
    elapsed = time.monotonic() - started
    stop.set()
    thread.join(timeout=1)
    assert response.status == 403
    assert response.error_class is None
    assert response.headers.get("X-RateLimit-Remaining") == "0"
    assert response.headers.get("Retry-After") == "15"
    assert response.body == b""
    assert elapsed < 0.4


def test_delayed_header_403_keeps_status_and_explicit_wait_for_both_adapters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock_box = [NOW + 125]
    monkeypatch.setattr(time, "time", lambda: clock_box[0] / 1000.0)
    policy = FreshnessPolicy(
        transient_retry_ms=2000,
        auth_pause_ms=120_000,
        rate_limit_pause_ms=5000,
    )

    def _delayed_403_responder(sock: socket.socket) -> None:
        time.sleep(0.09)
        sock.sendall(
            b"HTTP/1.1 403 Forbidden\r\n"
            b"X-RateLimit-Remaining: 0\r\n"
            b"Retry-After: 15\r\n"
            b"Content-Length: 100\r\n\r\n"
        )
        time.sleep(0.4)

    c, env = _new_store(tmp_path, "delayed403_ss", "2612.72601")
    thread = _socket_pair_https_server(monkeypatch, _delayed_403_responder)
    ss_result = fetch_semantic_scholar_citation(
        c,
        "2612.72601",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=160),
        policy=policy,
    )
    thread.join(timeout=1)
    assert ss_result.outcome == "rate_limited"
    assert ss_result.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, SEMANTIC_SCHOLAR_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 15_000
        assert get_citation_attempt(other, "2612.72601") is None
        assert list_citation_observations(other, "2612.72601") == []
    finally:
        other.close()
        c.close()

    c, env = _new_store(tmp_path, "delayed403_gh", "2612.72602")
    decl, _ = _declare_repo(c, "2612.72602", "Late/Repo", now_ms=NOW)
    thread = _socket_pair_https_server(monkeypatch, _delayed_403_responder)
    gh_result = fetch_github_repository(
        c,
        "Late/Repo",
        declaration_id=decl,
        now_ms=NOW,
        config=GitHubConfig(timeout_ms=160, total_timeout_ms=300),
        policy=policy,
    )
    thread.join(timeout=1)
    assert gh_result.outcome == "rate_limited"
    assert gh_result.received_at_ms == NOW + 125
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, GITHUB_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 125 + 15_000
        assert list_repository_observations(other, "late/repo") == []
    finally:
        other.close()
        c.close()


def test_chunked_200_framing_valid_oversize_malformed_and_truncated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = b'{"externalIds":{"ArXiv":"2612.73001"},"citationCount":7}'

    def _send_chunked(
        sock: socket.socket,
        chunks: list[bytes],
        *,
        separator: bytes = b"\r\n",
        final_line: bytes = b"0\r\n\r\n",
    ) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: application/json\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n"
        )
        for chunk in chunks:
            sock.sendall(f"{len(chunk):x}\r\n".encode("ascii") + chunk + separator)
        sock.sendall(final_line)

    # Valid one-chunk and equivalent 10-byte chunkings both accept the count.
    for label, split in (
        ("one_chunk", [payload]),
        ("many_chunks", [payload[i : i + 10] for i in range(0, len(payload), 10)]),
    ):
        c, _ = _new_store(tmp_path, f"chunked_{label}", "2612.73001")
        thread = _socket_pair_https_server(
            monkeypatch, lambda sock, _chunks=split: _send_chunked(sock, _chunks)
        )
        result = fetch_semantic_scholar_citation(
            c,
            "2612.73001",
            now_ms=NOW,
            config=SemanticScholarConfig(timeout_ms=1000),
            policy=FreshnessPolicy(transient_retry_ms=2000),
        )
        thread.join(timeout=1)
        assert result.accepted is True, label
        assert result.outcome == "accepted_count", label
        assert [
            o.citation_count for o in list_citation_observations(c, "2612.73001")
        ] == [7], label
        c.close()

    # Oversize chunked entity returns the limit+1 sentinel and no observation.
    large_payload = (
        b'{"externalIds":{"ArXiv":"2612.73002"},"citationCount":7,"pad":"'
        + b"x" * 80
        + b'"}'
    )
    c, _ = _new_store(tmp_path, "chunked_oversize", "2612.73002")
    thread = _socket_pair_https_server(
        monkeypatch, lambda sock: _send_chunked(sock, [large_payload])
    )
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73002",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000, max_response_bytes=64),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.outcome == "malformed"
    assert result.source_outcome is not None
    assert result.source_outcome.reason == "response_too_large"
    assert list_citation_observations(c, "2612.73002") == []
    c.close()

    # Wrong inter-chunk separator, invalid chunk size, truncated top chunk, and
    # missing terminal blank line all fail without storing an observation.
    chunks = [payload[i : i + 10] for i in range(0, len(payload), 10)]

    def _bad_separator(sock: socket.socket) -> None:
        _send_chunked(sock, chunks, separator=b"\n\n")

    def _bad_chunk_size(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"zz\r\n" + payload + b"\r\n0\r\n\r\n"
        )

    def _truncated_chunk_data(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"0x40\r\n"[:5] + b"\r\n" + payload[:10]
        )
        # explicitly advertise 64 bytes but supply only 10 and close

    def _truncated_chunk_data_clean(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"64\r\n" + payload[:10]
        )

    def _missing_terminal_blank(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            + f"{len(payload):x}\r\n".encode("ascii")
            + payload
            + b"\r\n0\r\n"
        )

    for idx, (label, responder) in enumerate(
        (
            ("bad_separator", _bad_separator),
            ("bad_chunk_size", _bad_chunk_size),
            ("truncated_chunk_data", _truncated_chunk_data_clean),
            ("missing_terminal_blank", _missing_terminal_blank),
        ),
        start=1,
    ):
        aid = f"2612.{73010 + idx}"
        c, _ = _new_store(tmp_path, f"chunked_{label}", aid)
        thread = _socket_pair_https_server(monkeypatch, responder)
        result = fetch_semantic_scholar_citation(
            c,
            aid,
            now_ms=NOW,
            config=SemanticScholarConfig(timeout_ms=1000),
            policy=FreshnessPolicy(transient_retry_ms=2000),
        )
        thread.join(timeout=1)
        assert result.source_outcome is not None, label
        assert result.source_outcome.accepted is False, label
        assert result.outcome in ("network_error", "malformed", "timeout"), label
        assert list_citation_observations(c, aid) == [], label
        c.close()


def test_github_hop_expired_pause_race_and_deadline_edge_wait_settlement(
    tmp_path: Path,
) -> None:
    policy = FreshnessPolicy(transient_retry_ms=2000, rate_limit_pause_ms=5000)

    # A 1-second pause committed during GET1 is already expired at receipt (2s later).
    c, env = _new_store(tmp_path, "gh_hop_expired_wait", "2612.73101")
    decl, _ = _declare_repo(c, "2612.73101", "Hop/Expired", now_ms=NOW)
    calls = []

    def expired_wait_transport(request, timeout_ms):
        calls.append(request.path)
        if len(calls) == 1:
            other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
            try:
                record_provider_failure(
                    other,
                    provider=GITHUB_SOURCE,
                    outcome=PROVIDER_RATE_LIMITED,
                    now_ms=NOW,
                    retry_after_ms=1000,
                    policy=policy,
                )
            finally:
                other.close()
            return HttpResponse(
                status=302,
                headers={"Location": "https://api.github.com/repos/hop/expired"},
            )
        return _gh_response("Hop/Expired")

    budget = ProviderBudget(limit=4)
    result = GitHubAdapter(
        transport=expired_wait_transport,
        config=GitHubConfig(total_timeout_ms=5000),
        budget=budget,
        policy=policy,
        clock=lambda: NOW + 2000,
    ).fetch(c, "Hop/Expired", declaration_id=decl, now_ms=NOW)
    assert result.status == "committed" and result.accepted is True
    assert result.outcome == "accessible"
    assert result.sent_count == 2
    assert len(calls) == 2
    assert budget.used == 2
    c.close()

    # Final 429 at the total-deadline edge still commits its bounded provider wait.
    c, env = _new_store(tmp_path, "gh_deadline_429", "2612.73102")
    decl, _ = _declare_repo(c, "2612.73102", "Edge/Wait", now_ms=NOW)
    mono_values = iter([0.0, 0.0, 0.0, 0.0, 0.0, 0.11])

    def edge_monotonic():
        try:
            return next(mono_values)
        except StopIteration:
            return 0.11

    calls = []
    edge_result = GitHubAdapter(
        transport=lambda request, timeout_ms: calls.append(request.path)
        or HttpResponse(
            status=429,
            headers={"Retry-After": "60"},
            body=b"{}",
        ),
        config=GitHubConfig(timeout_ms=100, total_timeout_ms=100),
        policy=policy,
        clock=lambda: NOW + 90,
        monotonic=edge_monotonic,
    ).fetch(c, "Edge/Wait", declaration_id=decl, now_ms=NOW)
    assert edge_result.status == "committed"
    assert edge_result.outcome == "rate_limited"
    assert edge_result.sent_count == 1 and len(calls) == 1
    assert edge_result.fetch_token is not None
    other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = get_provider_state(other, GITHUB_SOURCE)
        assert state is not None and state.health == "paused"
        assert state.paused_until == NOW + 90 + 60_000
    finally:
        other.close()
        c.close()

    # Late success after the total deadline is still stopped without observation.
    c, _ = _new_store(tmp_path, "gh_deadline_late_success", "2612.73103")
    decl, _ = _declare_repo(c, "2612.73103", "Edge/Late", now_ms=NOW)
    mono_values = iter([0.0, 0.0, 0.0, 0.0, 0.0, 0.11])

    def late_monotonic():
        try:
            return next(mono_values)
        except StopIteration:
            return 0.11

    late_result = GitHubAdapter(
        transport=lambda request, timeout_ms: _gh_response("Edge/Late"),
        config=GitHubConfig(timeout_ms=100, total_timeout_ms=100),
        policy=policy,
        clock=lambda: NOW + 90,
        monotonic=late_monotonic,
    ).fetch(c, "Edge/Late", declaration_id=decl, now_ms=NOW)
    assert late_result.status == "stopped_deadline"
    assert late_result.sent_count == 1
    assert list_repository_observations(c, "edge/late") == []
    c.close()


def test_fixed_length_framing_uses_complete_headers_and_valid_trailers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = b'{"externalIds":{"ArXiv":"2612.73201"},"citationCount":7}'
    dummy_headers = b"".join(
        f"X-Fixture-{idx}: value-{idx}\r\n".encode("ascii") for idx in range(70)
    )

    def complete_fixed(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\n"
            + dummy_headers
            + f"Content-Length: {len(payload)}\r\n\r\n".encode("ascii")
            + payload
        )

    c, _ = _new_store(tmp_path, "framing_complete_fixed", "2612.73201")
    thread = _socket_pair_https_server(monkeypatch, complete_fixed)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73201",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.accepted is True
    assert result.outcome == "accepted_count"
    assert [
        o.citation_count for o in list_citation_observations(c, "2612.73201")
    ] == [7]
    c.close()

    def truncated_fixed(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\n"
            + dummy_headers
            + f"Content-Length: {len(payload) + 10}\r\n\r\n".encode("ascii")
            + payload
        )

    c, _ = _new_store(tmp_path, "framing_truncated_fixed", "2612.73202")
    thread = _socket_pair_https_server(monkeypatch, truncated_fixed)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73202",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.source_outcome is not None and result.source_outcome.accepted is False
    assert result.outcome in ("network_error", "malformed", "timeout")
    assert list_citation_observations(c, "2612.73202") == []
    c.close()

    def malformed_trailer(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            + f"{len(payload):x}\r\n".encode("ascii")
            + payload
            + b"\r\n0\r\nBad Name: x\r\n\r\n"
        )

    c, _ = _new_store(tmp_path, "framing_bad_trailer", "2612.73203")
    thread = _socket_pair_https_server(monkeypatch, malformed_trailer)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73203",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.source_outcome is not None and result.source_outcome.accepted is False
    assert list_citation_observations(c, "2612.73203") == []
    c.close()

    def valid_trailer(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            + f"{len(payload):x}\r\n".encode("ascii")
            + payload.replace(b"73201", b"73204")
            + b"\r\n0\r\nX-Final-Trailer: ok\r\n\r\n"
        )

    c, _ = _new_store(tmp_path, "framing_valid_trailer", "2612.73204")
    thread = _socket_pair_https_server(monkeypatch, valid_trailer)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73204",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.accepted is True
    assert result.outcome == "accepted_count"
    assert [
        o.citation_count for o in list_citation_observations(c, "2612.73204")
    ] == [7]
    c.close()


def test_github_hop_rechecks_deadline_before_charge_and_dispatch(tmp_path: Path) -> None:
    c, _ = _new_store(tmp_path, "gh_hop_dispatch_deadline", "2612.73301")
    decl, _ = _declare_repo(c, "2612.73301", "Edge/Hop", now_ms=NOW)
    policy = FreshnessPolicy(transient_retry_ms=2000)
    time_box = [0.0]
    clock_calls = {"n": 0}

    def fake_monotonic():
        return time_box[0]

    def fake_clock():
        clock_calls["n"] += 1
        if clock_calls["n"] == 1:
            return NOW + 90
        time_box[0] = 0.11
        return NOW + 110

    calls = []

    def transport(request, timeout_ms):
        calls.append((request.path, timeout_ms, c.in_transaction))
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/edge/hop"},
        )

    budget = ProviderBudget(limit=5)
    result = GitHubAdapter(
        transport=transport,
        config=GitHubConfig(timeout_ms=100, total_timeout_ms=100),
        budget=budget,
        policy=policy,
        clock=fake_clock,
        monotonic=fake_monotonic,
    ).fetch(c, "Edge/Hop", declaration_id=decl, now_ms=NOW)
    assert result.status == "stopped_deadline"
    assert result.sent_count == 1
    assert len(calls) == 1
    assert budget.used == 1
    assert list_repository_observations(c, "edge/hop") == []
    c.close()


def test_malformed_initial_header_rejects_truncated_200_with_matching_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = b'{"externalIds":{"ArXiv":"2612.73210"},"citationCount":7}'

    def malformed_truncated(sock: socket.socket) -> None:
        # The stdlib email parser would discard the later Content-Length when it
        # sees this malformed field name and treat the short body as EOF-framed.
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nBad Header: ignored\r\n"
            + f"Content-Length: {len(payload) + 10}\r\n\r\n".encode("ascii")
            + payload
        )

    c, _ = _new_store(tmp_path, "malformed_initial_truncated", "2612.73210")
    thread = _socket_pair_https_server(monkeypatch, malformed_truncated)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73210",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.source_outcome is not None
    assert result.source_outcome.accepted is False
    assert result.outcome in ("network_error", "malformed", "timeout")
    assert list_citation_observations(c, "2612.73210") == []
    c.close()

    def folded_complete(sock: socket.socket) -> None:
        sock.sendall(
            b"HTTP/1.1 200 OK\r\nX-Folded: first\r\n second\r\n"
            + f"Content-Length: {len(payload)}\r\n\r\n".encode("ascii")
            + payload
        )

    c, _ = _new_store(tmp_path, "folded_header_complete", "2612.73210")
    thread = _socket_pair_https_server(monkeypatch, folded_complete)
    result = fetch_semantic_scholar_citation(
        c,
        "2612.73210",
        now_ms=NOW,
        config=SemanticScholarConfig(timeout_ms=1000),
        policy=FreshnessPolicy(transient_retry_ms=2000),
    )
    thread.join(timeout=1)
    assert result.accepted is True
    assert result.outcome == "accepted_count"
    assert [
        o.citation_count for o in list_citation_observations(c, "2612.73210")
    ] == [7]
    c.close()


def test_github_hop_deadline_crossing_at_commit_stops_without_late_charge(
    tmp_path: Path,
) -> None:
    c, _ = _new_store(tmp_path, "gh_hop_commit_deadline", "2612.73302")
    decl, _ = _declare_repo(c, "2612.73302", "Edge/Commit", now_ms=NOW)
    policy = FreshnessPolicy(transient_retry_ms=2000)
    # start, initial txn entry/check/commit, fresh dispatch check, first receipt,
    # hop txn entry, then deadline crosses at hop COMMIT busy-timeout application.
    mono_values = iter([0.0, 0.0, 0.0, 0.0, 0.0, 0.09, 0.095, 0.11])

    def commit_monotonic() -> float:
        try:
            return next(mono_values)
        except StopIteration:
            return 0.11

    calls = []

    def transport(request, timeout_ms):
        calls.append((request.path, timeout_ms, c.in_transaction))
        return HttpResponse(
            status=302,
            headers={"Location": "https://api.github.com/repos/edge/commit"},
        )

    budget = ProviderBudget(limit=5)
    result = GitHubAdapter(
        transport=transport,
        config=GitHubConfig(timeout_ms=100, total_timeout_ms=100),
        budget=budget,
        policy=policy,
        clock=lambda: NOW,
        monotonic=commit_monotonic,
    ).fetch(c, "Edge/Commit", declaration_id=decl, now_ms=NOW)
    assert result.status == "stopped_deadline"
    assert result.sent is True and result.sent_count == 1
    assert len(calls) == 1
    assert calls[0][2] is False
    assert budget.used == 1
    assert list_repository_observations(c, "edge/commit") == []
    c.close()
