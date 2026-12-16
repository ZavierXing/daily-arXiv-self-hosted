"""Typed worker settlement normalization and pre-persistence validation."""

from __future__ import annotations

from typing import Any

from quality.arxiv_metadata import (
    ArxivMetadataPreparationError,
    PreparedArxivObservation,
    prepare_arxiv_metadata_observation,
)
from quality.models import (
    ARXIV_ATTEMPT_OUTCOMES,
    CITATION_ACCEPTED,
    CITATION_ATTEMPT_OUTCOMES,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_MALFORMED,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_PROTOCOL_ERROR,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    PROVIDER_TIMEOUT,
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_ATTEMPT_OUTCOMES,
    REPOSITORY_INACCESSIBLE,
    SQLITE_MAX_INT,
)
from quality.outcomes import canonical_repository_from_identity, parse_provider_arxiv_id
from quality.storage import (
    persist_prepared_arxiv_metadata_observation,
    record_arxiv_metadata_attempt,
    record_citation_attempt,
    record_citation_observation,
    record_provider_failure,
    record_repository_attempt,
    record_repository_observation,
)
from quality.worker_state import (
    MAX_WORKER_DELAY_MS,
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    TERMINAL_WORK_OUTCOMES,
    WORK_OUTCOMES,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_FAILED,
    WORK_OUTCOME_PROVIDER_PAUSED,
    WORK_STATUS_TERMINAL,
    PROVIDER_FAILURE_OUTCOMES,
    WorkerError,
    WorkerFetchResult,
    WorkerSendGrant,
    WorkerSettlement,
    WorkerWorkItem,
    _ERROR_CLASS_RE,
    _SettlementCommitFailed,
    _validate_int,
)

def _normalize_result(result: Any, retry_delay_ms: int) -> WorkerFetchResult:
    def invalid() -> WorkerFetchResult:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED,
            error_class="invalid_result",
            retry_after_ms=retry_delay_ms,
        )

    if not isinstance(result, WorkerFetchResult):
        return invalid()
    if result.commit is not None:
        return invalid()
    outcome = result.outcome
    if not isinstance(outcome, str) or outcome not in WORK_OUTCOMES:
        return invalid()
    provider_outcome = result.provider_outcome
    if provider_outcome is not None and (
        not isinstance(provider_outcome, str)
        or provider_outcome not in PROVIDER_FAILURE_OUTCOMES
    ):
        return invalid()
    try:
        retry_after = (
            None
            if result.retry_after_ms is None
            else _validate_int(
                result.retry_after_ms,
                "retry_after_ms",
                minimum=0,
                maximum=MAX_WORKER_DELAY_MS,
            )
        )
        next_retry = (
            None
            if result.next_retry_at is None
            else _validate_int(result.next_retry_at, "next_retry_at", minimum=0)
        )
        fetch_token = (
            None
            if result.fetch_token is None
            else _validate_int(result.fetch_token, "fetch_token", minimum=1)
        )
        received_at_ms = (
            None
            if result.received_at_ms is None
            else _validate_int(result.received_at_ms, "received_at_ms", minimum=0)
        )
    except WorkerError:
        return invalid()
    completed_bindings: tuple[tuple[int, str], ...] | None = None
    if result.completed_bindings is not None:
        raw_completed = result.completed_bindings
        if not isinstance(raw_completed, (list, tuple)):
            return invalid()
        completed_list: list[tuple[int, str]] = []
        for pair in raw_completed:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                return invalid()
            try:
                assoc_id = _validate_int(
                    pair[0], "completed binding association_id", minimum=1
                )
            except WorkerError:
                return invalid()
            repo_key = pair[1]
            if (
                not isinstance(repo_key, str)
                or canonical_repository_from_identity(repo_key) is None
            ):
                return invalid()
            completed_list.append((assoc_id, repo_key))
        if len(set(completed_list)) != len(completed_list):
            return invalid()
        completed_bindings = tuple(sorted(completed_list))
    error_class = result.error_class
    if error_class is not None and (
        not isinstance(error_class, str)
        or _ERROR_CLASS_RE.fullmatch(error_class) is None
    ):
        error_class = "failed"
    raw_settlements = result.settlements
    if not isinstance(raw_settlements, (list, tuple)) or len(raw_settlements) > 1000:
        return invalid()
    settlements: list[WorkerSettlement] = []
    seen_tokens: set[int] = set()

    def opt_str(
        value: Any, name: str, *, max_length: int = 262_144
    ) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str) or len(value) > max_length:
            raise WorkerError(f"{name} must be a bounded string or None")
        return value

    def opt_int(
        value: Any, name: str, *, maximum: int = SQLITE_MAX_INT
    ) -> int | None:
        if value is None:
            return None
        return _validate_int(value, name, minimum=0, maximum=maximum)

    for raw in raw_settlements:
        if not isinstance(raw, WorkerSettlement):
            return invalid()
        try:
            token = _validate_int(raw.fetch_token, "settlement fetch_token", minimum=1)
            if token in seen_tokens:
                return invalid()
            seen_tokens.add(token)
            receipt = _validate_int(
                raw.received_at_ms, "settlement received_at_ms", minimum=0
            )
            settlement_outcome = raw.outcome
            if (
                not isinstance(settlement_outcome, str)
                or not settlement_outcome.strip()
                or len(settlement_outcome) > 128
            ):
                return invalid()
            archived = raw.archived
            if archived is not None and not isinstance(archived, bool):
                return invalid()
            error_text = raw.error_class
            if error_text is not None and (
                not isinstance(error_text, str)
                or len(error_text) > 128
            ):
                error_text = "failed"
            settlements.append(
                WorkerSettlement(
                    fetch_token=token,
                    received_at_ms=receipt,
                    outcome=settlement_outcome,
                    citation_count=opt_int(
                        raw.citation_count, "settlement citation_count"
                    ),
                    returned_arxiv_id=opt_str(
                        raw.returned_arxiv_id, "settlement returned_arxiv_id", max_length=2048
                    ),
                    comments=opt_str(raw.comments, "settlement comments"),
                    journal_ref=opt_str(raw.journal_ref, "settlement journal_ref"),
                    doi=opt_str(raw.doi, "settlement doi"),
                    summary=opt_str(raw.summary, "settlement summary"),
                    title=opt_str(raw.title, "settlement title"),
                    source_version=opt_str(
                        raw.source_version, "settlement source_version", max_length=128
                    ),
                    archived=archived,
                    stars=opt_int(raw.stars, "settlement stars"),
                    forks=opt_int(raw.forks, "settlement forks"),
                    pushed_at=opt_str(
                        raw.pushed_at, "settlement pushed_at", max_length=128
                    ),
                    canonical_url=opt_str(
                        raw.canonical_url, "settlement canonical_url", max_length=2048
                    ),
                    error_class=error_text,
                    next_retry_at=opt_int(
                        raw.next_retry_at, "settlement next_retry_at"
                    ),
                    no_record_until=opt_int(
                        raw.no_record_until, "settlement no_record_until"
                    ),
                    retry_after_ms=opt_int(
                        raw.retry_after_ms,
                        "settlement retry_after_ms",
                        maximum=MAX_WORKER_DELAY_MS,
                    ),
                )
            )
        except WorkerError:
            return invalid()
    return WorkerFetchResult(
        outcome=outcome,
        commit=None,
        settlements=tuple(settlements),
        provider_outcome=provider_outcome,
        retry_after_ms=retry_after,
        next_retry_at=next_retry,
        error_class=error_class,
        fetch_token=fetch_token,
        received_at_ms=received_at_ms,
        completed_bindings=completed_bindings,
    )


def _prepared_for_settlement(
    item: WorkerWorkItem, grant: WorkerSendGrant, settlement: WorkerSettlement
) -> PreparedArxivObservation | None:
    if item.source != SOURCE_ARXIV or settlement.outcome != "observed":
        return None
    if item.target_version is None:
        raise _SettlementCommitFailed("commit_mismatch")
    try:
        return prepare_arxiv_metadata_observation(
            arxiv_id=item.arxiv_id,
            version=item.target_version,
            comments=settlement.comments,
            journal_ref=settlement.journal_ref,
            doi=settlement.doi,
            summary=settlement.summary,
            title=settlement.title,
            returned_id=f"{item.arxiv_id}v{item.target_version}",
            source_version=settlement.source_version or "arxiv_metadata_v1",
        )
    except ArxivMetadataPreparationError as exc:
        raise _SettlementCommitFailed("commit_mismatch") from exc


def _settlement_is_success(
    item: WorkerWorkItem, grant: WorkerSendGrant, settlement: WorkerSettlement
) -> bool:
    if item.source == SOURCE_CITATION:
        return settlement.outcome in (CITATION_ACCEPTED, "matched_count")
    if item.source == SOURCE_ARXIV:
        return settlement.outcome == "observed"
    return settlement.outcome in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED)


def _settlement_is_definitive_repository(
    item: WorkerWorkItem, settlement: WorkerSettlement
) -> bool:
    return (
        item.source == SOURCE_REPOSITORY
        and settlement.outcome == REPOSITORY_INACCESSIBLE
    )


def _validate_settlements(
    item: WorkerWorkItem,
    normalized: WorkerFetchResult,
    grants: tuple[WorkerSendGrant, ...],
    now_ms: int,
) -> tuple[
    list[tuple[WorkerSendGrant, WorkerSettlement, PreparedArxivObservation | None]],
    set[tuple[int, str]],
]:
    grants_by_token = {grant.token: grant for grant in grants}
    settlements = normalized.settlements
    if normalized.outcome == WORK_OUTCOME_ACCEPTED and not settlements:
        raise _SettlementCommitFailed("commit_missing")
    if normalized.provider_outcome is not None and normalized.outcome != WORK_OUTCOME_PROVIDER_PAUSED:
        raise _SettlementCommitFailed("commit_mismatch")
    validated: list[
        tuple[WorkerSendGrant, WorkerSettlement, PreparedArxivObservation | None]
    ] = []
    success_bindings: set[tuple[int, str]] = set()
    definitive_bindings: set[tuple[int, str]] = set()
    success_target = False
    for settlement in settlements:
        grant = grants_by_token.get(settlement.fetch_token)
        if grant is None:
            raise _SettlementCommitFailed("commit_token_mismatch")
        receipt = settlement.received_at_ms
        if (
            receipt < grant.admitted_at_ms
            or receipt >= grant.lease_expires_at_ms
            or receipt > now_ms
        ):
            raise _SettlementCommitFailed("commit_receipt_mismatch")
        outcome = settlement.outcome
        if item.source == SOURCE_CITATION:
            if outcome in (CITATION_ACCEPTED, "matched_count"):
                if settlement.citation_count is None:
                    raise _SettlementCommitFailed("commit_mismatch")
                returned = (
                    settlement.returned_arxiv_id
                    if settlement.returned_arxiv_id is not None
                    else item.arxiv_id
                )
                parsed = parse_provider_arxiv_id(returned)
                if parsed is None or parsed[0] != item.arxiv_id:
                    raise _SettlementCommitFailed("commit_mismatch")
            elif outcome not in CITATION_ATTEMPT_OUTCOMES and outcome not in PROVIDER_FAILURE_OUTCOMES:
                raise _SettlementCommitFailed("commit_mismatch")
        elif item.source == SOURCE_ARXIV:
            if outcome == "observed":
                if item.target_version is None:
                    raise _SettlementCommitFailed("commit_mismatch")
            elif outcome not in ARXIV_ATTEMPT_OUTCOMES and outcome not in PROVIDER_FAILURE_OUTCOMES:
                raise _SettlementCommitFailed("commit_mismatch")
        else:
            if grant.association_id is None or grant.repo_key is None:
                raise _SettlementCommitFailed("commit_mismatch")
            if (
                outcome not in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED)
                and outcome not in REPOSITORY_ATTEMPT_OUTCOMES
                and outcome not in PROVIDER_FAILURE_OUTCOMES
            ):
                raise _SettlementCommitFailed("commit_mismatch")
        prepared = _prepared_for_settlement(item, grant, settlement)
        validated.append((grant, settlement, prepared))
        if _settlement_is_success(item, grant, settlement):
            success_target = True
            if item.source == SOURCE_REPOSITORY:
                success_bindings.add(
                    (int(grant.association_id), str(grant.repo_key))
                )
        elif _settlement_is_definitive_repository(item, settlement):
            definitive_bindings.add(
                (int(grant.association_id), str(grant.repo_key))
            )
    if (
        normalized.outcome == WORK_OUTCOME_PROVIDER_PAUSED
        and normalized.provider_outcome is not None
    ):
        if not any(
            settlement.outcome == normalized.provider_outcome
            for _grant, settlement, _prepared in validated
        ):
            raise _SettlementCommitFailed("commit_mismatch")
    completed_from_settlements = success_bindings | definitive_bindings
    if normalized.completed_bindings:
        if item.source != SOURCE_REPOSITORY:
            raise _SettlementCommitFailed("commit_mismatch")
        for binding in normalized.completed_bindings:
            if (
                binding not in set(item.bindings)
                or binding not in completed_from_settlements
            ):
                raise _SettlementCommitFailed("commit_mismatch")
    if normalized.outcome == WORK_OUTCOME_ACCEPTED:
        if not success_target:
            raise _SettlementCommitFailed("commit_mismatch")
        if item.source == SOURCE_REPOSITORY:
            granted_bindings = {
                (int(grant.association_id), str(grant.repo_key))
                for grant in grants
                if grant.association_id is not None
                and grant.repo_key is not None
            }
            if not granted_bindings or not granted_bindings.issubset(
                success_bindings
            ):
                raise _SettlementCommitFailed("commit_mismatch")
    return validated, completed_from_settlements


def _persist_settlements(
    conn: sqlite3.Connection,
    item: WorkerWorkItem,
    normalized: WorkerFetchResult,
    validated: list[
        tuple[WorkerSendGrant, WorkerSettlement, PreparedArxivObservation | None]
    ],
    *,
    policy: FreshnessPolicy,
) -> None:
    fallback_error = normalized.error_class
    fallback_retry_after = normalized.retry_after_ms
    fallback_next_retry = normalized.next_retry_at
    for grant, settlement, prepared in validated:
        outcome = settlement.outcome
        error_class = settlement.error_class or fallback_error
        retry_after = (
            settlement.retry_after_ms
            if settlement.retry_after_ms is not None
            else fallback_retry_after
        )
        next_retry = (
            settlement.next_retry_at
            if settlement.next_retry_at is not None
            else fallback_next_retry
        )
        if (
            normalized.outcome == WORK_OUTCOME_PROVIDER_PAUSED
            and normalized.provider_outcome is not None
            and outcome == normalized.provider_outcome
            and outcome in PROVIDER_FAILURE_OUTCOMES
        ):
            result = record_provider_failure(
                conn,
                provider=item.provider,
                outcome=outcome,
                now_ms=settlement.received_at_ms,
                fetch_token=grant.token,
                retry_after_ms=retry_after,
                error_class=error_class,
                policy=policy,
            )
            if result.stale or result.duplicate:
                raise _SettlementCommitFailed("commit_rejected")
            continue
        if item.source == SOURCE_CITATION:
            if outcome in (CITATION_ACCEPTED, "matched_count"):
                result = record_citation_observation(
                    conn,
                    arxiv_id=item.arxiv_id,
                    citation_count=int(settlement.citation_count or 0),
                    returned_arxiv_id=settlement.returned_arxiv_id or item.arxiv_id,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    provider=item.provider,
                    source_version="semantic_scholar_graph_v1",
                    policy=policy,
                )
                if not result.accepted:
                    raise _SettlementCommitFailed("commit_rejected")
            elif outcome in CITATION_ATTEMPT_OUTCOMES:
                attempt_result = record_citation_attempt(
                    conn,
                    arxiv_id=item.arxiv_id,
                    outcome=outcome,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    provider=item.provider,
                    error_class=error_class,
                    next_retry_at=next_retry,
                    no_record_until=settlement.no_record_until,
                    policy=policy,
                )
                if not attempt_result.accepted:
                    raise _SettlementCommitFailed("commit_rejected")
            elif outcome in PROVIDER_FAILURE_OUTCOMES:
                provider_result = record_provider_failure(
                    conn,
                    provider=item.provider,
                    outcome=outcome,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    retry_after_ms=retry_after,
                    error_class=error_class,
                    policy=policy,
                )
                if provider_result.stale or provider_result.duplicate:
                    raise _SettlementCommitFailed("commit_rejected")
            else:
                raise _SettlementCommitFailed("commit_mismatch")
        elif item.source == SOURCE_ARXIV:
            if outcome == "observed":
                if prepared is None:
                    raise _SettlementCommitFailed("commit_mismatch")
                result = persist_prepared_arxiv_metadata_observation(
                    conn,
                    prepared,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    policy=policy,
                )
                if not result.accepted:
                    raise _SettlementCommitFailed("commit_rejected")
            elif outcome in ARXIV_ATTEMPT_OUTCOMES:
                if item.target_version is None:
                    raise _SettlementCommitFailed("commit_mismatch")
                result = record_arxiv_metadata_attempt(
                    conn,
                    arxiv_id=item.arxiv_id,
                    version=item.target_version,
                    outcome=outcome,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    error_class=error_class,
                    next_retry_at=next_retry,
                    retry_after_ms=retry_after,
                    policy=policy,
                )
                if not result.accepted:
                    raise _SettlementCommitFailed("commit_rejected")
            elif outcome in PROVIDER_FAILURE_OUTCOMES:
                provider_result = record_provider_failure(
                    conn,
                    provider=item.provider,
                    outcome=outcome,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    retry_after_ms=retry_after,
                    error_class=error_class,
                    policy=policy,
                )
                if provider_result.stale or provider_result.duplicate:
                    raise _SettlementCommitFailed("commit_rejected")
            else:
                raise _SettlementCommitFailed("commit_mismatch")
        else:
            if grant.repo_key is None or grant.association_id is None:
                raise _SettlementCommitFailed("commit_mismatch")
            if outcome in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED):
                archived = (
                    settlement.archived
                    if settlement.archived is not None
                    else outcome == REPOSITORY_ARCHIVED
                )
                result = record_repository_observation(
                    conn,
                    repo_key=grant.repo_key,
                    now_ms=settlement.received_at_ms,
                    archived=bool(archived),
                    stars=settlement.stars,
                    forks=settlement.forks,
                    pushed_at=settlement.pushed_at,
                    canonical_url=settlement.canonical_url,
                    fetch_token=grant.token,
                    association_id=grant.association_id,
                    source_version=settlement.source_version or "github_repo_v1",
                    policy=policy,
                )
                if not result.accepted:
                    raise _SettlementCommitFailed("commit_rejected")
            elif outcome in REPOSITORY_ATTEMPT_OUTCOMES:
                result = record_repository_attempt(
                    conn,
                    repo_key=grant.repo_key,
                    outcome=outcome,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    association_id=grant.association_id,
                    error_class=error_class,
                    next_retry_at=next_retry,
                    policy=policy,
                )
                if not result.accepted:
                    raise _SettlementCommitFailed("commit_rejected")
            elif outcome in PROVIDER_FAILURE_OUTCOMES:
                provider_result = record_provider_failure(
                    conn,
                    provider=item.provider,
                    outcome=outcome,
                    now_ms=settlement.received_at_ms,
                    fetch_token=grant.token,
                    retry_after_ms=retry_after,
                    error_class=error_class,
                    policy=policy,
                )
                if provider_result.stale or provider_result.duplicate:
                    raise _SettlementCommitFailed("commit_rejected")
            else:
                raise _SettlementCommitFailed("commit_mismatch")
