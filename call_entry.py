#!/usr/bin/env python3
"""Caller-facing entry point.

Examples:
    python3 call_entry.py call r1 --origin west --endpoint trainer --mode stream
    python3 call_entry.py read r1
    python3 call_entry.py cancel r1
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from traffic_proxy.cli import call_main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(call_main())
