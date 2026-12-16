"""Per-provider request budgets for bounded collection runs."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


@dataclass
class ProviderBudget:
    limit: int
    used: int = 0
    _lock: threading.Lock = field(
        default_factory=threading.Lock, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if isinstance(self.limit, bool) or not isinstance(self.limit, int):
            raise ValueError("budget limit must be an integer")
        if self.limit < 0:
            raise ValueError("budget limit must be non-negative")
        if isinstance(self.used, bool) or not isinstance(self.used, int):
            raise ValueError("budget used must be an integer")
        if self.used < 0:
            raise ValueError("budget used must be non-negative")

    @property
    def remaining(self) -> int:
        with self._lock:
            return max(0, int(self.limit) - int(self.used))

    def try_consume(self) -> bool:
        with self._lock:
            if int(self.used) >= int(self.limit):
                return False
            self.used += 1
            return True
