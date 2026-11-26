#!/usr/bin/env python3
"""Convenience unified entry point.

``python3 main.py examples/demo.jsonl`` replays a scenario; subcommands from
``ops_entry.py`` are also available.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from traffic_proxy.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
