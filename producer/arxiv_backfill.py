"""Exact-version arXiv backfill routed through the shared attempt seam."""

from __future__ import annotations

import os
import time
from typing import Any, Callable, Sequence

import arxiv

from acquisition.admission import SendRefused
from acquisition.arxiv import (
    ArxivAttemptConfig,
    ArxivAttemptRejected,
    ArxivAttemptResponseTooLarge,
    ArxivAttemptTimeout,
    arxiv_attempt_session,
)
from quality.outcomes import parse_provider_arxiv_id


def _normalize_exact_targets(
    targets: Sequence[str | tuple[str, int] | dict[str, Any]],
) -> list[tuple[str, int]]:
    normalized: list[tuple[str, int]] = []
    seen: set[tuple[str, int]] = set()
    for target in targets:
        raw_id: Any = None
        raw_version: Any = None
        if isinstance(target, str):
            parsed = parse_provider_arxiv_id(target.strip())
            if parsed is None or not parsed[2]:
                raise ValueError(f"Exact backfill target requires explicit version: {target!r}")
            base, version, has_version = parsed
            if not has_version or version < 1:
                raise ValueError(f"Exact backfill target requires positive version: {target!r}")
            raw_id, raw_version = base, version
        elif isinstance(target, (tuple, list)) and len(target) == 2:
            raw_id, raw_version = target[0], target[1]
        elif isinstance(target, dict):
            raw_id = target.get("arxiv_id")
            raw_version = target.get("version")
        else:
            raise ValueError(f"Unsupported exact backfill target: {target!r}")
        base = str(raw_id or "").strip()
        parsed_base = parse_provider_arxiv_id(base)
        if parsed_base is None or parsed_base[2]:
            raise ValueError(f"Invalid base arXiv identifier: {raw_id!r}")
        if isinstance(raw_version, bool) or not isinstance(raw_version, int) or raw_version < 1:
            raise ValueError(f"Invalid exact arXiv version: {raw_version!r}")
        key = (parsed_base[0], int(raw_version))
        if key not in seen:
            seen.add(key)
            normalized.append(key)
    if not normalized or len(normalized) > 200:
        raise ValueError("Exact backfill requires between 1 and 200 targets")
    return normalized


def fetch_exact_arxiv_versions(
    conn: sqlite3.Connection,
    targets: Sequence[str | tuple[str, int] | dict[str, Any]],
    *,
    store_dir: str | os.PathLike[str],
    client: arxiv.Client | None = None,
    config: ArxivAttemptConfig | None = None,
    wait_timeout_ms: int | None = None,
    deadline_mono: float | None = None,
    clock_ms: Callable[[], int] | None = None,
    state_clock_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    loopback_origin: str | tuple[str, str, int | None] | None = None,
    token_supplier: Callable[[], int] | None = None,
    state_backend: Any = None,
    send_admission: Callable[[float], int] | None = None,
    refund_admission: Callable[[int], Any] | None = None,
) -> list[dict[str, Any]]:
    """Fetch exact versioned arXiv entries through the shared attempt seam."""
    normalized = _normalize_exact_targets(targets)
    effective_config = config if config is not None else ArxivAttemptConfig()
    effective_mono = monotonic if monotonic is not None else time.monotonic
    wait_ms = (
        effective_config.backfill_wait_ms
        if wait_timeout_ms is None
        else int(wait_timeout_ms)
    )
    if wait_ms <= 0:
        raise ValueError("wait_timeout_ms must be positive")
    wait_deadline = effective_mono() + wait_ms / 1000.0
    deadline_mono = (
        min(float(deadline_mono), wait_deadline)
        if deadline_mono is not None
        else wait_deadline
    )
    if client is None:
        client = arxiv.Client(
            page_size=max(1, len(normalized)),
            delay_seconds=0.0,
            num_retries=0,
        )
    requested_ids = [f"{base}v{version}" for base, version in normalized]

    def _base_results() -> list[dict[str, Any]]:
        return [
            {
                "requested_arxiv_id": base,
                "requested_version": version,
                "status": "error",
                "entry": None,
                "fetch_token": None,
                "received_at_ms": None,
                "error_class": None,
            }
            for base, version in normalized
        ]

    from producer.producer import _extract_result_record, _validate_atom_entry_id

    def _raw_exact_identity(raw_entry_id: Any) -> tuple[str, int] | None:
        if not isinstance(raw_entry_id, str) or not raw_entry_id:
            return None
        if len(raw_entry_id) > 2048 or any(ch.isspace() for ch in raw_entry_id):
            return None
        from urllib.parse import urlsplit

        try:
            parsed = urlsplit(raw_entry_id)
        except ValueError:
            return None
        if parsed.scheme not in ("http", "https"):
            return None
        if parsed.username is not None or parsed.password is not None:
            return None
        if (parsed.hostname or "").lower() != "arxiv.org":
            return None
        try:
            port = parsed.port
        except ValueError:
            return None
        if port is not None and port != (443 if parsed.scheme == "https" else 80):
            return None
        if parsed.query or parsed.fragment or ";" in parsed.path:
            return None
        if not parsed.path.startswith("/abs/"):
            return None
        raw_id = parsed.path[len("/abs/") :]
        if not raw_id or raw_id.endswith("/") or "//" in raw_id:
            return None
        if any(part in ("", ".", "..") for part in raw_id.split("/")):
            return None
        parsed_id = parse_provider_arxiv_id(raw_id)
        if parsed_id is None:
            return None
        base_id, version, has_version = parsed_id
        if not has_version or version < 1:
            return None
        if _validate_atom_entry_id(raw_entry_id, base_id, version) != f"{base_id}v{version}":
            return None
        return base_id, version

    results = _base_results()
    with arxiv_attempt_session(
        client,
        conn,
        store_dir=store_dir,
        mode="backfill",
        config=effective_config,
        deadline_mono=deadline_mono,
        clock_ms=clock_ms,
        state_clock_ms=state_clock_ms,
        monotonic=monotonic,
        loopback_origin=loopback_origin,
        token_supplier=token_supplier,
        state_backend=state_backend,
        send_admission=send_admission,
        refund_admission=refund_admission,
    ) as controller:
        try:
            search = arxiv.Search(
                id_list=requested_ids,
                max_results=len(requested_ids),
            )
            page_url = client._format_url(search, 0, len(requested_ids))
            controller.reset_last_attempt()
            feed = client._parse_feed(page_url, first_page=True)
        except SendRefused as exc:
            for result in results:
                result["status"] = "admission_refused"
                result["error_class"] = exc.reason
                result["wait_until_ms"] = exc.wait_until_ms
                result["sent_count"] = len(controller.attempts)
            return results
        except ArxivAttemptTimeout:
            for result in results:
                result["status"] = "timeout"
                result["error_class"] = "timeout"
                result["sent_count"] = len(controller.attempts)
            return results
        except ArxivAttemptRejected:
            for result in results:
                result["status"] = "rejected"
                result["error_class"] = "rejected_destination"
                result["sent_count"] = len(controller.attempts)
            return results
        except ArxivAttemptResponseTooLarge:
            for result in results:
                result["status"] = "protocol_error"
                result["error_class"] = "response_too_large"
                result["sent_count"] = len(controller.attempts)
            return results
        except arxiv.HTTPError as exc:
            receipt = controller.last_attempt
            attempts = getattr(controller, "attempts", None) or []
            status_code = getattr(exc, "status", None)
            if not isinstance(status_code, int) or isinstance(status_code, bool):
                status_code = (
                    receipt.status_code if receipt is not None else None
                )
            retry_after_raw = getattr(controller, "last_cooldown_ms", None)
            retry_after_ms = (
                int(retry_after_raw)
                if isinstance(retry_after_raw, int)
                and not isinstance(retry_after_raw, bool)
                and retry_after_raw >= 0
                else None
            )
            if status_code == 429 or (
                status_code == 503
                and retry_after_ms is not None
                and retry_after_ms > 0
            ):
                result_status = "rate_limited"
                error_class = "rate_limited"
            elif status_code is not None and status_code >= 500:
                result_status = "server_error"
                error_class = "server_error"
            else:
                result_status = "error"
                error_class = "http_error"
            for result in results:
                result["status"] = result_status
                result["error_class"] = error_class
                result["sent_count"] = len(attempts)
                if retry_after_ms is not None:
                    result["retry_after_ms"] = retry_after_ms
                if receipt is not None:
                    if receipt.fetch_token > 0:
                        result["fetch_token"] = receipt.fetch_token
                    if receipt.received_at_ms >= 0:
                        result["received_at_ms"] = receipt.received_at_ms
            return results
        except Exception as exc:
            sent_count = len(getattr(controller, "attempts", None) or [])
            for result in results:
                result["status"] = "error"
                result["error_class"] = "network_error"
                result["sent_count"] = sent_count
            return results

        if getattr(feed, "bozo", False):
            for result in results:
                result["status"] = "protocol_error"
                result["error_class"] = "malformed_feed"
            return results
        receipt = controller.last_attempt
        attempts = getattr(controller, "attempts", None) or []
        receipt_ok = bool(
            receipt is not None
            and receipt.status_code == 200
            and receipt.fetch_token > 0
            and receipt.received_at_ms >= 0
            and any(
                attempt.fetch_token == receipt.fetch_token
                and attempt.status_code == 200
                for attempt in attempts
            )
        )
        if not receipt_ok:
            for result in results:
                result["status"] = "protocol_error"
                result["error_class"] = "missing_receipt"
            return results
        entries = list(getattr(feed, "entries", None) or [])
        raw_exact_counts: dict[tuple[str, int], int] = {}
        for entry in entries:
            raw_entry_id = (
                entry.get("id")
                if hasattr(entry, "get")
                else getattr(entry, "id", None)
            )
            raw_identity = _raw_exact_identity(raw_entry_id)
            if raw_identity is not None:
                raw_exact_counts[raw_identity] = (
                    raw_exact_counts.get(raw_identity, 0) + 1
                )
        parsed_records: list[dict[str, Any]] = []
        for entry in entries:
            try:
                res = arxiv.Result._from_feed_entry(entry)
                rec = _extract_result_record(res)
            except Exception:
                continue
            parsed_records.append(rec)
        for result, (base, version) in zip(results, normalized):
            raw_exact_count = raw_exact_counts.get((base, version), 0)
            if raw_exact_count > 1:
                result["status"] = "duplicate_entry"
                result["error_class"] = "duplicate_exact_entry"
                if receipt is not None:
                    result["fetch_token"] = receipt.fetch_token
                    result["received_at_ms"] = receipt.received_at_ms
                continue
            exact_identity = [
                rec
                for rec in parsed_records
                if rec.get("arxiv_id") == base
                and rec.get("version") == version
                and rec.get("returned_id") == f"{base}v{version}"
            ]
            if raw_exact_count == 1 and not exact_identity:
                result["status"] = "invalid_metadata"
                result["error_class"] = "invalid_metadata"
                if receipt is not None:
                    result["fetch_token"] = receipt.fetch_token
                    result["received_at_ms"] = receipt.received_at_ms
                continue
            if len(exact_identity) == 1:
                rec = exact_identity[0]
                if (
                    rec.get("metadata_valid") is True
                    and rec.get("evidence_valid") is True
                ):
                    accepted = dict(rec)
                    accepted["fetch_token"] = (
                        receipt.fetch_token if receipt else None
                    )
                    accepted["received_at_ms"] = (
                        receipt.received_at_ms if receipt else None
                    )
                    result.update(
                        {
                            "status": "matched",
                            "entry": accepted,
                            "fetch_token": (
                                receipt.fetch_token if receipt else None
                            ),
                            "received_at_ms": (
                                receipt.received_at_ms if receipt else None
                            ),
                            "error_class": None,
                        }
                    )
                    continue
                if rec.get("metadata_valid") is False:
                    result["status"] = "invalid_metadata"
                    result["error_class"] = "invalid_metadata"
                else:
                    result["status"] = "invalid_identity"
                    result["error_class"] = "invalid_returned_identity"
            elif len(exact_identity) > 1:
                result["status"] = "duplicate_entry"
                result["error_class"] = "duplicate_exact_entry"
            else:
                same_base = [
                    rec
                    for rec in parsed_records
                    if rec.get("arxiv_id") == base
                    and rec.get("metadata_valid") is True
                    and rec.get("evidence_valid") is True
                ]
                invalid_metadata = [
                    rec
                    for rec in parsed_records
                    if rec.get("arxiv_id") == base
                    and rec.get("version") == version
                    and rec.get("metadata_valid") is False
                ]
                invalid_identity = [
                    rec
                    for rec in parsed_records
                    if rec.get("evidence_valid") is not True
                ]
                if invalid_metadata:
                    result["status"] = "invalid_metadata"
                    result["error_class"] = "invalid_metadata"
                elif invalid_identity:
                    result["status"] = "invalid_identity"
                    result["error_class"] = "invalid_returned_identity"
                elif same_base:
                    result["status"] = "mismatched_entry"
                    result["error_class"] = "mismatched_version"
                else:
                    result["status"] = "missing_exact_entry"
                    result["error_class"] = "missing_exact_entry"
            if receipt is not None:
                result["fetch_token"] = receipt.fetch_token
                result["received_at_ms"] = receipt.received_at_ms
    return results


def fetch_exact_arxiv_version(
    conn: sqlite3.Connection,
    arxiv_id: str,
    version: int,
    *,
    store_dir: str | os.PathLike[str],
    client: arxiv.Client | None = None,
    config: ArxivAttemptConfig | None = None,
    wait_timeout_ms: int | None = None,
    deadline_mono: float | None = None,
    clock_ms: Callable[[], int] | None = None,
    state_clock_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] | None = None,
    loopback_origin: str | tuple[str, str, int | None] | None = None,
    token_supplier: Callable[[], int] | None = None,
    state_backend: Any = None,
    send_admission: Callable[[float], int] | None = None,
    refund_admission: Callable[[int], Any] | None = None,
) -> dict[str, Any]:
    return fetch_exact_arxiv_versions(
        conn,
        [(arxiv_id, version)],
        store_dir=store_dir,
        client=client,
        config=config,
        wait_timeout_ms=wait_timeout_ms,
        deadline_mono=deadline_mono,
        clock_ms=clock_ms,
        state_clock_ms=state_clock_ms,
        monotonic=monotonic,
        loopback_origin=loopback_origin,
        token_supplier=token_supplier,
        state_backend=state_backend,
        send_admission=send_admission,
        refund_admission=refund_admission,
    )[0]
