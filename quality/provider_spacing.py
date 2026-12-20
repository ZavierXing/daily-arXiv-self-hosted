"""Shared outbound request spacing notifications for provider workers."""

from __future__ import annotations

from typing import Any, Callable


def advance_request_spacing(
    *,
    hop: int,
    clock: Callable[[], int],
    min_interval_ms: int,
    last_ms: int | None,
) -> tuple[bool, int | None]:
    """Return (allowed, next_last_ms) for one outbound provider request hop."""
    if hop <= 0 or min_interval_ms <= 0:
        return True, last_ms
    try:
        current = clock()
    except Exception:
        current = last_ms
    if (
        isinstance(current, bool)
        or not isinstance(current, int)
        or last_ms is None
        or current - int(last_ms) < min_interval_ms
    ):
        return False, last_ms
    return True, int(current)
