"""Shared per-send admission refusal type for metadata adapters."""

from __future__ import annotations


class SendRefused(RuntimeError):
    """A provider send was refused before any bytes were transmitted."""

    def __init__(self, reason: str, *, wait_until_ms: int | None = None) -> None:
        self.reason = str(reason or "send_refused")
        self.wait_until_ms = (
            int(wait_until_ms)
            if isinstance(wait_until_ms, int)
            and not isinstance(wait_until_ms, bool)
            and wait_until_ms >= 0
            else None
        )
        super().__init__(self.reason)

    def stopped_status(self, *, sent: bool) -> str:
        prefix = "stopped" if sent else "skipped"
        reason = self.reason
        if reason == "deadline":
            return "stopped_deadline"
        if reason == "budget_stopped":
            return f"{prefix}_budget"
        if reason in ("provider_wait", "provider_paused"):
            return f"{prefix}_provider_wait"
        if reason == "declaration_missing":
            return f"{prefix}_missing_declaration"
        if reason == "declaration_mismatch":
            return f"{prefix}_declaration_mismatch"
        if reason == "subject_missing":
            return f"{prefix}_missing_subject"
        return f"{prefix}_{reason}"


__all__ = ["SendRefused"]
