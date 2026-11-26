#!/usr/bin/env python3
"""Operations entry point for routing, draining and recovery tracing."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from traffic_proxy.cli import ops_main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(ops_main())
