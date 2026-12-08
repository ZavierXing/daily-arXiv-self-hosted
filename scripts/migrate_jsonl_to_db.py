#!/usr/bin/env python3
"""CLI wrapper for importing legacy English JSONL snapshots into SQLite."""

from __future__ import annotations

import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from storage.legacy_import import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
