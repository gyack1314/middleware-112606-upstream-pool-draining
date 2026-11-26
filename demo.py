#!/usr/bin/env python3
"""A small end-to-end simulation of borrow, retire, read, finish and recover."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from traffic_proxy.simulation import SimulationHarness


def show(title: str, value) -> None:
    print(f"\n== {title} ==")
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def main() -> int:
    h = SimulationHarness()
    h.quota("trainer", normal=1, surge=1)
    h.route(endpoint="trainer", rev=1, generation="g1", protocol="h2", max_streams=3)

    long_call = h.call("long", origin="west", endpoint="trainer", mode="stream", payload="train")
    old_conn = long_call["conn_id"]
    h.emit("long", old_conn, "prefix-bytes")
    show("借用旧连接并读到前缀", h.proxy.read("long"))

    h.route(
        endpoint="trainer",
        rev=2,
        generation="g2",
        protocol="h2",
        max_streams=3,
        draining="g1",
    )
    show("换路由后的恢复追查（接受状态未知）", h.proxy.recover(endpoint="trainer"))

    # The upstream gives an acceptance boundary: stream 1 was accepted.
    h.drain(old_conn, 1)
    h.finish("long", old_conn)

    # A new short query uses the replacement/surge connection.
    h.proxy.initiate_dial(
        "d2", origin="west", endpoint="trainer", generation="g2", protocol="h2"
    )
    new_fake = h.upstream.endpoint("trainer").dial(
        origin="west", generation="g2", protocol="h2", max_streams=3, conn_id="new"
    )
    h.proxy.confirm_connected({"dial": "d2", "conn": new_fake.conn_id})
    short = h.call("short", origin="west", endpoint="trainer", mode="short")
    show("新短查询借到新路由连接", {"conn": short["conn_id"], "stream_id": short["fake_stream"].stream_id})

    h.restart()
    show("重启后端点仍保留连接/流关联", h.proxy.inspect_endpoint("trainer"))
    h.close(old_conn)
    show("旧连接实际关闭后的配额", h.proxy.quota_usage("trainer"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
