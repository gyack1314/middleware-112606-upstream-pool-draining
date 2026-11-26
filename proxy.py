#!/usr/bin/env python3
"""Convenience top-level import and scenario entry point."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from traffic_proxy import *  # noqa: F401,F403,E402
from traffic_proxy import Proxy, TrafficProxy  # explicit aliases  # noqa: E402

if __name__ == "__main__":
    from traffic_proxy.cli import main

    raise SystemExit(main())
