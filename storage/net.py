"""Shared network-address validation used by preflight and the API server."""

from __future__ import annotations

import ipaddress

FORBIDDEN_BINDS = frozenset({"", "0.0.0.0", "::", "[::]", "::0"})


def validate_review_bind(bind: str | None) -> str:
    """Require an explicit numeric non-unspecified IP address and return its canonical literal."""
    raw = (bind or "").strip()
    if raw.startswith("[") and raw.endswith("]"):
        raw = raw[1:-1].strip()
    if not raw or raw in FORBIDDEN_BINDS:
        raise ValueError(
            f"Refusing wildcard or empty REVIEW_BIND={bind!r}; bind to loopback or bridge host IP"
        )
    try:
        ip = ipaddress.ip_address(raw)
    except ValueError as exc:
        raise ValueError(
            f"REVIEW_BIND={bind!r} must be an explicit numeric IP address"
        ) from exc
    mapped = getattr(ip, "ipv4_mapped", None)
    if ip.is_unspecified or (mapped is not None and mapped.is_unspecified):
        raise ValueError(
            f"Refusing unspecified/wildcard REVIEW_BIND={bind!r}; bind to loopback or bridge host IP"
        )
    return str(ip)
