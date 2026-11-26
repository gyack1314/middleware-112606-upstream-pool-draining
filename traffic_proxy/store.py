"""Durable JSON state for the simulation proxy.

The store is write-through.  A proxy restart discards live Python objects but
reloads the committed association graph, which is what lets a late
``connected`` receipt or a post-restart ``data``/``drain`` event be correlated.
"""

from __future__ import annotations

import copy
import json
import os
import tempfile
from pathlib import Path
from typing import Any


def fresh_state() -> dict[str, Any]:
    return {
        "version": 1,
        "now": 0,
        "seq": 0,
        "restart_count": 0,
        "quotas": {},
        # Current route keyed by ``endpoint\\0protocol``.
        "routes": {},
        "route_history": [],
        # Generation facts keyed by ``endpoint\\0generation\\0protocol``.
        "generations": {},
        "requests": {},
        "request_order": [],
        "queue": [],
        "dials": {},
        "dial_order": [],
        "conns": {},
        "conn_order": [],
        # ``conn\\0stream_id`` -> {"request": ..., "attempt": ...}
        "stream_index": {},
        "orphan_receipts": [],
        "audit": [],
    }


class StateStore:
    """JSON-file backed store with an in-memory fallback for tests."""

    def __init__(self, path: str | os.PathLike[str] | None = None):
        if path == ":memory:":
            path = None
        self.path = Path(path) if path is not None else None
        self._committed: dict[str, Any] = fresh_state()
        self.state: dict[str, Any] = copy.deepcopy(self._committed)
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                self.state = self._read_unlocked()
                self._committed = copy.deepcopy(self.state)
            else:
                self.save()

    def _read_unlocked(self) -> dict[str, Any]:
        assert self.path is not None
        with self.path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            raise ValueError("proxy state must be a JSON object")
        return data

    def save(self) -> None:
        self._committed = copy.deepcopy(self.state)
        if self.path is None:
            return
        # Atomic replace means a crash/restart never observes a half-written
        # association file.
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{self.path.name}.", suffix=".tmp", dir=str(self.path.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(self.state, fh, ensure_ascii=False, indent=2, sort_keys=True)
                fh.write("\n")
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise

    def reload_after_restart(self) -> dict[str, Any]:
        """Discard volatile objects and return last committed state."""
        if self.path is not None and self.path.exists():
            self.state = self._read_unlocked()
        else:
            # In-memory mode still simulates loss of all non-committed Python
            # fields by returning the last write-through snapshot.
            self.state = copy.deepcopy(self._committed)
        self._committed = copy.deepcopy(self.state)
        return self.state

    def reset(self) -> None:
        self.state = fresh_state()
        self.save()
