"""Replay representation, adapter round-trip, and worker persistence integration tests."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest

import test_authorization_manifest as base
from quality.authorization import (
    AuthorizationManifestError,
    apply_authorization_manifest,
    load_current_verified_metadata,
    validate_authorization_current,
)
from quality.identity import AnalysisAuthorization, canonical_arxiv_doi
from storage.db import conn

REGISTRY = base.REGISTRY
PROFILE = base.PROFILE
NOW = base.NOW
DEFAULT_TITLE = base.DEFAULT_TITLE
DEFAULT_AUTHOR = base.DEFAULT_AUTHOR
DEFAULT_AUTHOR_ID = base.DEFAULT_AUTHOR_ID
manifest_for = base.manifest_for
authorization_for = base.authorization_for
open_store = base.open_store
seed_paper = base.seed_paper
seed_doi_representation_case = base.seed_doi_representation_case


def test_adapter_produced_outcomes_round_trip_through_worker_serialization(
    tmp_path: Path,
) -> None:
    import test_identity_worker as wb
    from quality.identity_worker_payload import (
        IdentityWorkerError,
        _deserialize_work_observations,
        _serialize_work_observation,
    )
    from quality.openalex import (
        classify_openalex_response,
        parse_openalex_works_payload,
    )
    from acquisition.transport import HttpResponse

    arxiv_id = "2605.35001"
    adoi = canonical_arxiv_doi(arxiv_id)
    work_ok = wb._work_payload(arxiv_id)
    work_journal = wb._work_payload(
        arxiv_id,
        doi="https://doi.org/10.1234/journal",
        ids_doi="https://doi.org/10.1234/journal",
    )
    work_truncated = wb._work_payload(arxiv_id, authors_count=2)
    work_partial_missing = wb._work_payload(arxiv_id, title="")
    work_unmatched = wb._work_payload(
        arxiv_id,
        doi="https://doi.org/10.5000/unmatched",
        ids_doi="https://doi.org/10.5000/unmatched",
    )
    work_other_arxiv = wb._work_payload(
        arxiv_id,
        doi="https://doi.org/10.48550/arxiv.2605.99999",
        ids_doi="https://doi.org/10.48550/arxiv.2605.99999",
    )

    adapter_outcomes = [
        parse_openalex_works_payload(
            wb._envelope(work_ok), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_journal),
            arxiv_id,
            1,
            metadata_doi="10.1234/journal",
        ),
        parse_openalex_works_payload(wb._envelope(), arxiv_id, 1),
        classify_openalex_response(HttpResponse(status=404, body=b""), arxiv_id, 1),
        parse_openalex_works_payload(
            wb._envelope(work_ok, count=2), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_truncated), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_partial_missing), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_unmatched), arxiv_id, 1
        ),
        parse_openalex_works_payload(
            wb._envelope(work_other_arxiv),
            arxiv_id,
            1,
            metadata_doi="10.1234/journal",
        ),
        parse_openalex_works_payload(
            wb._envelope(work_ok, wb._work_payload(arxiv_id, work_id="W10002")),
            arxiv_id,
            1,
        ),
    ]
    assert adapter_outcomes[0].status == "found" and adapter_outcomes[0].reason is None
    assert adapter_outcomes[1].reason == "linked_journal_doi_alias"
    assert adapter_outcomes[2].status == "not_found"
    assert adapter_outcomes[3].status == "not_found"
    assert adapter_outcomes[4].reason == "incomplete_results"
    assert adapter_outcomes[5].status == "partial"
    assert adapter_outcomes[6].status == "partial"
    assert adapter_outcomes[7].status == "mismatched"
    assert adapter_outcomes[8].status == "mismatched"
    assert adapter_outcomes[9].status == "multiple"
    for idx, outcome in enumerate(adapter_outcomes):
        payload = {
            "payload_version": 1,
            "provider": "openalex",
            "metadata_observation_fingerprint": "sha256:" + "a" * 64,
            "metadata_observation_id": 1,
            "metadata_doi": (
                "10.1234/journal" if idx in (1, 8) else None
            ),
            "requested_arxiv_id": arxiv_id,
            "requested_version": 1,
            "requested_doi": outcome.requested_doi,
            "outcome_status": outcome.status,
            "outcome_reason": outcome.reason,
            "observations": [
                _serialize_work_observation(
                    obs,
                    expected_arxiv_id=arxiv_id,
                    expected_version=1,
                )
                for obs in outcome.observations
            ],
        }
        replay = _deserialize_work_observations(
            payload,
            row_id=10 + idx,
            row_observed_at=1000,
            row_fetch_token=10 + idx,
            row_source_version="openalex_work_v1",
            row_provenance="verified_exact",
            expected_arxiv_id=arxiv_id,
            expected_version=1,
        )
        assert len(replay) == len(outcome.observations)
        if replay:
            assert replay[0].linked_dois == outcome.observations[0].linked_dois
            assert replay[0].authors_truncated == outcome.observations[0].authors_truncated
    # A legitimate partial reason with an observation is preserved; incompatible reasons reject.
    partial_payload = {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_doi": None,
        "requested_arxiv_id": arxiv_id,
        "requested_version": 1,
        "requested_doi": adoi,
        "outcome_status": "found",
        "outcome_reason": None,
        "observations": [
            _serialize_work_observation(
                adapter_outcomes[5].observations[0],
                expected_arxiv_id=arxiv_id,
                expected_version=1,
            )
        ],
    }
    with pytest.raises(IdentityWorkerError):
        _deserialize_work_observations(
            partial_payload,
            row_id=99,
            row_observed_at=1000,
            row_fetch_token=99,
            row_source_version="openalex_work_v1",
            row_provenance="verified_exact",
            expected_arxiv_id=arxiv_id,
            expected_version=1,
        )

@pytest.mark.parametrize("case", ["unnormalized_alias", "empty_linked_kept_primary"])
def test_doi_representation_contradictions_fail_apply_and_controls_pass(
    tmp_path: Path, case: str
) -> None:
    c, _, _ = open_store(tmp_path, f"doi_rep_{case}")
    try:
        valid = seed_paper(c, "2605.38001", fetch_token=1)
        forged = seed_doi_representation_case(
            c, case, "2605.38002", fetch_token=2
        )
        forged_auth = authorization_for(
            forged,
            batch_id=f"batch-doi-{case}",
            report_id=f"report-doi-{case}",
        )
        single_manifest = manifest_for(
            [forged_auth],
            batch_id=f"batch-doi-{case}",
            report_id=f"report-doi-{case}",
        )
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, single_manifest, now_ms=NOW, registry=REGISTRY
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id=?",
            (f"batch-doi-{case}",),
        ).fetchone()[0] == 0
        mixed = manifest_for(
            [
                authorization_for(
                    valid,
                    batch_id=f"batch-doi-mix-{case}",
                    report_id=f"report-doi-mix-{case}",
                ),
                authorization_for(
                    forged,
                    batch_id=f"batch-doi-mix-{case}",
                    report_id=f"report-doi-mix-{case}",
                ),
            ],
            batch_id=f"batch-doi-mix-{case}",
            report_id=f"report-doi-mix-{case}",
        )
        with pytest.raises(AuthorizationManifestError):
            apply_authorization_manifest(
                c, mixed, now_ms=NOW, registry=REGISTRY
            )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_batches WHERE batch_id=?",
            (f"batch-doi-mix-{case}",),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_authorization_members WHERE batch_id=?",
            (f"batch-doi-mix-{case}",),
        ).fetchone()[0] == 0

        # Normal adapter control for each mutated payload.
        if case == "unnormalized_alias":
            control = seed_paper(
                c,
                "2605.38003",
                fetch_token=3,
                doi="10.1234/test",
                linked_dois=("10.1234/test",),
                work_doi="10.1234/test",
            )
        else:
            control = seed_paper(c, "2605.38003", fetch_token=3)
        control_auth = authorization_for(
            control,
            batch_id=f"batch-doi-ctrl-{case}",
            report_id=f"report-doi-ctrl-{case}",
        )
        assert apply_authorization_manifest(
            c,
            manifest_for(
                [control_auth],
                batch_id=f"batch-doi-ctrl-{case}",
                report_id=f"report-doi-ctrl-{case}",
            ),
            now_ms=NOW,
            registry=REGISTRY,
        ) == {"members_inserted": 1, "members_total": 1}
    finally:
        c.close()


def test_doi_representation_rules_reject_malformed_stored_rows(
    tmp_path: Path,
) -> None:
    from quality.identity_worker_payload import (
        IdentityWorkerError,
        _deserialize_work_observations,
    )

    base_work = {
        "provider": "openalex",
        "work_id": "W90001",
        "arxiv_id": "2605.39001",
        "version": 1,
        "title": DEFAULT_TITLE,
        "authors": [
            {
                "name": DEFAULT_AUTHOR,
                "author_id": DEFAULT_AUTHOR_ID,
                "collective": False,
                "institutions": [
                    {"openalex_id": "I1003", "name": "Princeton University"}
                ],
                "raw_affiliations": ["Princeton University"],
            }
        ],
        "linked_dois": [canonical_arxiv_doi("2605.39001")],
        "doi": canonical_arxiv_doi("2605.39001"),
        "authors_truncated": False,
    }
    base_payload = {
        "payload_version": 1,
        "provider": "openalex",
        "metadata_doi": None,
        "requested_arxiv_id": "2605.39001",
        "requested_version": 1,
        "requested_doi": canonical_arxiv_doi("2605.39001"),
        "outcome_status": "found",
        "outcome_reason": None,
        "observations": [base_work],
    }
    kwargs = dict(
        row_id=1,
        row_observed_at=1000,
        row_fetch_token=1,
        row_source_version="openalex_work_v1",
        row_provenance="verified_exact",
        expected_arxiv_id="2605.39001",
        expected_version=1,
    )
    assert len(_deserialize_work_observations(base_payload, **kwargs)) == 1
    invalid_doi_arrays = [
        (["10.1234/TEST"], "10.1234/test"),
        (["10.1234/a", "10.1234/b"], "10.1234/a"),
        (["10.1234/b", "10.1234/a"], "10.1234/a"),
        (["10.1234/a", "10.1234/a"], "10.1234/a"),
        (["10.1234/a", "10.1234/b", "10.48550/arxiv.2605.39001"], "10.1234/a"),
        (["10.1234/a"], None),
        ([], "10.1234/a"),
        (["10.1234/a"], "10.1234/b"),
    ]
    for linked, primary in invalid_doi_arrays:
        bad = copy.deepcopy(base_payload)
        bad["observations"][0]["linked_dois"] = linked
        bad["observations"][0]["doi"] = primary
        if primary in ("10.1234/a", "10.1234/b"):
            bad["metadata_doi"] = "10.1234/a"
        with pytest.raises(IdentityWorkerError):
            _deserialize_work_observations(bad, **kwargs)
    # Representable arXiv/non-arXiv pair remains valid.
    pair = copy.deepcopy(base_payload)
    pair["observations"][0]["linked_dois"] = [
        "10.1234/a",
        canonical_arxiv_doi("2605.39001"),
    ]
    pair["observations"][0]["doi"] = canonical_arxiv_doi("2605.39001")
    assert len(_deserialize_work_observations(pair, **kwargs)) == 1

@pytest.mark.parametrize(
    "case", ["exact", "journal_alias", "partial_truncated", "partial_missing_title"]
)
def test_worker_persisted_adapter_outcomes_reopen_reload_and_authorize(
    tmp_path: Path, case: str
) -> None:
    import test_identity_worker as wb
    from quality.authorization import load_current_verified_metadata

    c, db_path, store = wb._new_store(
        tmp_path, f"worker_integration_{case}", seed=False
    )
    try:
        if case == "journal_alias":
            wb._seed_metadata(c, wb.ARXIV_ID, 1, doi="10.1234/journal")
            works = [
                wb._work_payload(
                    wb.ARXIV_ID,
                    doi="https://doi.org/10.1234/journal",
                    ids_doi="https://doi.org/10.1234/journal",
                )
            ]
            eligible = True
        elif case == "partial_truncated":
            wb._seed_metadata(c, wb.ARXIV_ID, 1)
            works = [wb._work_payload(wb.ARXIV_ID, authors_count=2)]
            eligible = False
        elif case == "partial_missing_title":
            wb._seed_metadata(c, wb.ARXIV_ID, 1)
            works = [wb._work_payload(wb.ARXIV_ID, title="")]
            eligible = False
        else:
            wb._seed_metadata(c, wb.ARXIV_ID, 1)
            works = [wb._work_payload(wb.ARXIV_ID)]
            eligible = True
        first = wb._run_worker(c, wb._QueueTransport(wb._ok_response(works=works)))
        assert first.requests_sent == 1
        assert first.outcomes[0].pre_analysis_eligible is eligible
        c.close()

        # Reopen the isolated store, reload cached observation evidence with a
        # changed cutoff, and verify authorization uses the persisted evidence.
        c = conn(db_path=db_path, store_dir=store)
        reload_transport = wb._QueueTransport()
        reloaded = wb._run_worker(
            c, reload_transport, evidence_cutoff_ms=wb.NOW + 1000
        )
        assert reload_transport.calls == []
        assert reloaded.outcomes[0].outcome == "cached_observation"
        assert reloaded.outcomes[0].pre_analysis_eligible is eligible
        resolution = c.execute(
            """SELECT * FROM quality_identity_resolutions
               WHERE arxiv_id=? AND version=? ORDER BY resolution_id DESC LIMIT 1""",
            (wb.ARXIV_ID, 1),
        ).fetchone()
        assert resolution is not None
        assert int(resolution["pre_analysis_eligible"]) == (1 if eligible else 0)
        metadata = load_current_verified_metadata(c, wb.ARXIV_ID, 1)
        assert metadata is not None
        auth = AnalysisAuthorization(
            batch_id=f"batch-integ-{case}",
            report_id=f"report-integ-{case}",
            arxiv_id=wb.ARXIV_ID,
            version=1,
            analysis_profile=PROFILE,
            resolution_fingerprint=resolution["resolution_fingerprint"],
            metadata_observation_fingerprint=resolution[
                "metadata_observation_fingerprint"
            ],
            registry_snapshot_id=resolution["registry_snapshot_id"],
            identity_rule_version=resolution["identity_rule_version"],
            eligibility_rule_version=resolution["eligibility_rule_version"],
            state="active",
            expires_at_ms=None,
        )
        ok, reason = validate_authorization_current(
            c, auth, now_ms=wb.NOW, registry=REGISTRY
        )
        if eligible:
            assert (ok, reason) == (True, None)
            assert apply_authorization_manifest(
                c,
                manifest_for(
                    [auth],
                    batch_id=f"batch-integ-{case}",
                    report_id=f"report-integ-{case}",
                ),
                now_ms=wb.NOW,
                registry=REGISTRY,
            ) == {"members_inserted": 1, "members_total": 1}
        else:
            assert ok is False
            assert reason in (
                "resolution_not_eligible",
                "resolution_evidence_mismatch",
            )
            with pytest.raises(AuthorizationManifestError):
                apply_authorization_manifest(
                    c,
                    manifest_for(
                        [auth],
                        batch_id=f"batch-integ-{case}",
                        report_id=f"report-integ-{case}",
                    ),
                    now_ms=wb.NOW,
                    registry=REGISTRY,
                )
    finally:
        c.close()
