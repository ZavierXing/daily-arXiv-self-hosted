"""Split tests (functionality unchanged; shared helpers in the companion module)."""

from __future__ import annotations

from tests._producer_shared import *  # noqa: F401,F403


def test_task4a_producer_metadata_capture_absent_refresh_removal_and_malformed(
    isolated_env: dict[str, Path],
) -> None:
    from quality.models import (
        MAX_ARXIV_COMMENTS_LENGTH,
        MAX_ARXIV_DOI_LENGTH,
        MAX_ARXIV_JOURNAL_REF_LENGTH,
    )

    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    t_fetch = datetime(2026, 12, 8, 12, 0, 5, tzinfo=timezone.utc)
    t_commit = datetime(2026, 12, 8, 12, 0, 9, tzinfo=timezone.utc)

    # Run 1: one paper with comment/journal/DOI and one with absent optional fields.
    def _run1(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml(
                    "2612.03001v1",
                    "Metadata Paper",
                    "Abstract One",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="Accepted at MLSys 2026. Code: https://github.com/Org/Repo",
                    journal_ref="Journal X 2026",
                    doi="10.1234/example.1",
                ),
                _atom_entry_xml(
                    "2612.03002v1",
                    "No Optional Fields",
                    "Abstract Two",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                ),
            ]
            return 200, _atom_feed_xml(
                total_results=2, start_index=start, items_per_page=ipp, entries_xml=entries
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client1, adapter1 = _make_atom_client(_run1)
    calls = iter([t_run, t_fetch, t_commit])

    def _now1() -> datetime:
        try:
            return next(calls)
        except StopIteration:
            return t_commit

    report1 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client1,
        now_fn=_now1,
    )
    assert report1.papers_inserted == 2
    assert report1.versions_inserted == 2
    assert len(adapter1.urls) == 2

    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        obs = c.execute(
            """SELECT comments, journal_ref, doi, observed_at, source,
                      identity_provenance, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03001' AND version=1"""
        ).fetchall()
        assert len(obs) == 1
        row = obs[0]
        assert row["comments"] == (
            "Accepted at MLSys 2026. Code: https://github.com/Org/Repo"
        )
        assert row["journal_ref"] == "Journal X 2026"
        assert row["doi"] == "10.1234/example.1"
        assert int(row["observed_at"]) == int(t_fetch.timestamp() * 1000)
        assert row["source"] == "arxiv"
        assert row["identity_provenance"] == "verified_exact"
        assert int(row["fetch_token"]) > 0
        decls = c.execute(
            """SELECT repo_key, declaration_provenance
               FROM quality_repository_declarations
               WHERE arxiv_id='2612.03001' ORDER BY repo_key"""
        ).fetchall()
        assert [(d["repo_key"], d["declaration_provenance"]) for d in decls] == [
            ("org/repo", "verified_exact")
        ]
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_associations WHERE arxiv_id='2612.03001' AND ended_at IS NULL"
        ).fetchone()[0] == 1

        absent = c.execute(
            """SELECT comments, journal_ref, doi, observed_at
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03002' AND version=1"""
        ).fetchone()
        assert absent is not None
        assert absent["comments"] is None
        assert absent["journal_ref"] is None
        assert absent["doi"] is None
        assert int(absent["observed_at"]) == int(t_fetch.timestamp() * 1000)
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.03002'"
        ).fetchone()[0] == 0
    finally:
        c.close()

    # Run 2: same content hash, comment refresh removes the link.
    t_run2 = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)
    t_fetch2 = datetime(2026, 12, 8, 13, 0, 4, tzinfo=timezone.utc)
    t_commit2 = datetime(2026, 12, 8, 13, 0, 8, tzinfo=timezone.utc)

    def _run2(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml(
                    "2612.03001v1",
                    "Metadata Paper",
                    "Abstract One",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="No repository link now.",
                    journal_ref="Journal X 2026",
                    doi="10.1234/example.1",
                )
            ]
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=entries
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client2, adapter2 = _make_atom_client(_run2)
    calls2 = iter([t_run2, t_fetch2, t_commit2])

    def _now2() -> datetime:
        try:
            return next(calls2)
        except StopIteration:
            return t_commit2

    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client2,
        now_fn=_now2,
    )
    assert len(adapter2.urls) == len(adapter1.urls)
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        observations = c.execute(
            """SELECT comments, observed_at, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03001' AND version=1
               ORDER BY fetch_token ASC"""
        ).fetchall()
        assert [r["comments"] for r in observations] == [
            "Accepted at MLSys 2026. Code: https://github.com/Org/Repo",
            "No repository link now.",
        ]
        assert int(observations[1]["observed_at"]) == int(
            t_fetch2.timestamp() * 1000
        )
        assert int(observations[1]["fetch_token"]) > int(
            observations[0]["fetch_token"]
        )
        ended = c.execute(
            """SELECT ended_at FROM quality_repository_associations
               WHERE arxiv_id='2612.03001' AND repo_key='org/repo'"""
        ).fetchone()
        assert ended is not None and ended["ended_at"] is not None
    finally:
        c.close()

    # Run 3: over-limit optional fields are rejected without failing ingestion.
    t_run3 = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)
    t_fetch3 = datetime(2026, 12, 8, 14, 0, 3, tzinfo=timezone.utc)
    t_commit3 = datetime(2026, 12, 8, 14, 0, 6, tzinfo=timezone.utc)

    def _run3(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entries = [
                _atom_entry_xml(
                    "2612.03003v1",
                    "Malformed Optional Paper",
                    "Abstract Three",
                    ["cs.LG"],
                    t_pub,
                    t_pub,
                    comment="x" * (MAX_ARXIV_COMMENTS_LENGTH + 10),
                    journal_ref="j" * (MAX_ARXIV_JOURNAL_REF_LENGTH + 10),
                    doi="d" * (MAX_ARXIV_DOI_LENGTH + 10),
                )
            ]
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=entries
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client3, _adapter3 = _make_atom_client(_run3)
    calls3 = iter([t_run3, t_fetch3, t_commit3])

    def _now3() -> datetime:
        try:
            return next(calls3)
        except StopIteration:
            return t_commit3

    report3 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client3,
        now_fn=_now3,
    )
    assert report3.papers_inserted == 1
    assert report3.versions_inserted == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute(
            "SELECT COUNT(*) FROM paper_versions WHERE arxiv_id='2612.03003' AND version=1"
        ).fetchone()[0] == 1
        assert c.execute(
            """SELECT COUNT(*) FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03003' AND version=1"""
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.03003'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_task4a_cross_category_winner_and_version_conflict_guard(
    isolated_env: dict[str, Path],
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    # Same version observed in two categories with tied staging rank: ascending
    # category cs.AI wins, so its sidecar payload/declaration must be persisted.
    def _tie_feed(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name != "submittedDate" or cat not in ("cs.AI", "cs.LG"):
            return 200, _atom_feed_xml(
                total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
            )
        comment = (
            "Code: https://github.com/Tie/One"
            if cat == "cs.AI"
            else "Code: https://github.com/Tie/Two"
        )
        entry = _atom_entry_xml(
            "2612.03010v1",
            "Tie Paper",
            "Tie Abstract",
            ["cs.AI", "cs.LG"],
            t_pub,
            t_pub,
            comment=comment,
        )
        return 200, _atom_feed_xml(
            total_results=1, start_index=start, items_per_page=ipp, entries_xml=[entry]
        )

    client, _adapter = _make_atom_client(_tie_feed)
    report = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG", "cs.AI"],
        update_strategy="range",
        client_factory=lambda _cfg: client,
        now_fn=lambda: t_run,
    )
    assert report.papers_inserted == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        obs = c.execute(
            """SELECT comments
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03010' AND version=1"""
        ).fetchall()
        assert [r["comments"] for r in obs] == [
            "Code: https://github.com/Tie/One"
        ]
        decls = c.execute(
            """SELECT repo_key FROM quality_repository_declarations
               WHERE arxiv_id='2612.03010'"""
        ).fetchall()
        assert [d["repo_key"] for d in decls] == ["tie/one"]
    finally:
        c.close()

    # Version content conflict preserves existing row and admits no new metadata observation.
    def _conflict_run1(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entry = _atom_entry_xml(
                "2612.03011v1",
                "Original Title",
                "Original Abstract",
                ["cs.LG"],
                t_pub,
                t_pub,
                comment="Code: https://github.com/Conflict/One",
            )
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=[entry]
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client1, _ = _make_atom_client(_conflict_run1)
    run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client1,
        now_fn=lambda: t_run,
    )
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        before_count = c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.03011'"
        ).fetchone()[0]
        before_obs = c.execute(
            "SELECT comments, observed_at, fetch_token FROM quality_arxiv_metadata_observations WHERE arxiv_id='2612.03011'"
        ).fetchone()
        original_hash = c.execute(
            "SELECT content_hash FROM paper_versions WHERE arxiv_id='2612.03011' AND version=1"
        ).fetchone()[0]
    finally:
        c.close()
    assert before_count == 1

    t_run2 = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)

    def _conflict_run2(url: str) -> tuple[int, bytes]:
        cat, field_name, _, _, start, ipp = _parse_query_params(url)
        if field_name == "submittedDate":
            entry = _atom_entry_xml(
                "2612.03011v1",
                "Changed Title",
                "Changed Abstract",
                ["cs.LG"],
                t_pub,
                t_pub,
                comment="Code: https://github.com/Conflict/Two",
            )
            return 200, _atom_feed_xml(
                total_results=1, start_index=start, items_per_page=ipp, entries_xml=[entry]
            )
        return 200, _atom_feed_xml(
            total_results=0, start_index=start, items_per_page=ipp, entries_xml=[]
        )

    client2, _ = _make_atom_client(_conflict_run2)
    rep2 = run_producer(
        db_path=db_path,
        store_dir=store_dir,
        categories=["cs.LG"],
        update_strategy="range",
        client_factory=lambda _cfg: client2,
        now_fn=lambda: t_run2,
    )
    assert rep2.version_conflicts == 1
    c = conn(db_path=db_path, store_dir=store_dir)
    try:
        assert c.execute(
            "SELECT content_hash FROM paper_versions WHERE arxiv_id='2612.03011' AND version=1"
        ).fetchone()[0] == original_hash
        after_rows = c.execute(
            """SELECT comments, observed_at, fetch_token
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id='2612.03011'"""
        ).fetchall()
        assert len(after_rows) == 1
        assert after_rows[0]["comments"] == before_obs["comments"]
        assert int(after_rows[0]["observed_at"]) == int(before_obs["observed_at"])
        assert int(after_rows[0]["fetch_token"]) == int(before_obs["fetch_token"])
        assert c.execute(
            "SELECT COUNT(*) FROM quality_repository_declarations WHERE arxiv_id='2612.03011' AND repo_key='conflict/two'"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_valid_200_entry_atom_page_ingests_and_oversize_response_fails_typed(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = isolated_env["db_path"]
    store_dir = isolated_env["store_dir"]
    initialize_database(db_path=db_path, store_dir=store_dir)
    t_pub = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
    t_run = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    summary = "s" * 1500
    entries = [
        _atom_entry_xml(
            f"2612.{90000 + idx:05d}v1",
            f"Page Paper {idx}",
            summary,
            ["cs.LG"],
            t_pub,
            t_pub,
        )
        for idx in range(200)
    ]
    body = _atom_feed_xml(
        total_results=200,
        start_index=0,
        items_per_page=200,
        entries_xml=entries,
    )
    assert len(body) > 300_000
    empty_body = _atom_feed_xml(
        total_results=0,
        start_index=0,
        items_per_page=200,
        entries_xml=[],
    )

    class PageHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            _, field_name, _, _, start, ipp = _parse_query_params(self.path)
            payload = (
                body
                if field_name == "submittedDate" and start == 0
                else empty_body
            )
            self.send_response(200)
            self.send_header(
                "Content-Type", "application/atom+xml; charset=utf-8"
            )
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args: object) -> None:
            pass

    srv = HTTPServer(("127.0.0.1", 0), PageHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        class PageClient(arxiv.Client):
            query_url_format = (
                f"http://127.0.0.1:{srv.server_port}/api/query?{{}}"
            )

            def _format_url(self, search, start, page_size):
                base = super()._format_url(search, start, page_size)
                return (
                    f"http://127.0.0.1:{srv.server_port}/api/query?"
                    + urlparse(base).query
                )

        report = run_producer(
            db_path=db_path,
            store_dir=store_dir,
            categories=["cs.LG"],
            update_strategy="range",
            client_factory=lambda _cfg: PageClient(
                page_size=200, delay_seconds=0.0, num_retries=0
            ),
            now_fn=lambda: t_run,
        )
        assert report.papers_inserted == 200
        assert report.versions_inserted == 200
        c = conn(db_path=db_path, store_dir=store_dir)
        try:
            assert c.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 200
            assert c.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0] == 0
        finally:
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()

    # Genuinely oversized Atom responses fail explicitly without partial ingest.
    db2 = isolated_env["root"] / "oversize_atom.sqlite3"
    store2 = db2.parent
    initialize_database(db_path=db2, store_dir=store2)
    srv2 = HTTPServer(("127.0.0.1", 0), PageHandler)
    threading.Thread(target=srv2.serve_forever, daemon=True).start()
    import acquisition.arxiv as arxiv_attempt_module

    monkeypatch.setattr(arxiv_attempt_module, "MAX_ARXIV_RESPONSE_BYTES", 4096)
    try:
        class OversizeClient(arxiv.Client):
            query_url_format = (
                f"http://127.0.0.1:{srv2.server_port}/api/query?{{}}"
            )

            def _format_url(self, search, start, page_size):
                base = super()._format_url(search, start, page_size)
                return (
                    f"http://127.0.0.1:{srv2.server_port}/api/query?"
                    + urlparse(base).query
                )

        with pytest.raises(CoverageError, match="too large"):
            run_producer(
                db_path=db2,
                store_dir=store2,
                categories=["cs.LG"],
                update_strategy="range",
                client_factory=lambda _cfg: OversizeClient(
                    page_size=200, delay_seconds=0.0, num_retries=0
                ),
                now_fn=lambda: t_run,
            )
        c2 = conn(db_path=db2, store_dir=store2)
        try:
            assert c2.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 0
            assert (
                c2.execute("SELECT COUNT(*) FROM paper_versions").fetchone()[0]
                == 0
            )
            assert (
                c2.execute("SELECT COUNT(*) FROM staging_papers").fetchone()[0]
                == 0
            )
        finally:
            c2.close()
    finally:
        srv2.shutdown()
        srv2.server_close()
