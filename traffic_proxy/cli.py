"""JSON CLI for the traffic proxy.

There are two thin entry-point faces:

* :func:`call_main` -- caller-facing ``call`` / ``cancel`` / ``read``;
* :func:`ops_main` -- routing, simulation receipts, inspection and recovery.

Both manipulate the same durable :class:`~traffic_proxy.core.TrafficProxy`.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .core import TrafficProxy
from .errors import ProxyError, QuotaExceeded
from .simulation import SimulatedUpstream

DEFAULT_STATE = Path(".traffic-proxy") / "state.json"
MESSAGE_TYPES = {
    "cancel",
    "closed",
    "connected",
    "data",
    "dial",
    "drain",
    "finish",
    "inspect",
    "quota",
    "request",
    "restart",
    "route",
    "sent",
}


def print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=False, default=str))


def state_path(args: argparse.Namespace) -> Path | None:
    if getattr(args, "memory", False):
        return None
    if getattr(args, "state", None):
        return Path(args.state)
    env = __import__("os").environ.get("TRAFFIC_PROXY_STATE")
    return Path(env) if env else DEFAULT_STATE


def proxy_from_args(args: argparse.Namespace) -> TrafficProxy:
    return TrafficProxy(state_path(args))


# --------------------------------------------------------------------------- #
# Command implementations
# --------------------------------------------------------------------------- #


def cmd_call(args: argparse.Namespace) -> Any:
    proxy = proxy_from_args(args)
    record = {
        "id": args.id,
        "origin": args.origin,
        "endpoint": args.endpoint,
        "protocol": args.protocol,
        "mode": args.mode,
    }
    proxy.submit_request(record)
    if args.simulate:
        route = proxy._current_route(args.endpoint, args.protocol)
        if route is None:
            raise ProxyError("请先用 ops route 发布路由")
        req = proxy._request(args.id)
        proxy._auto_dial_for_request(req)
        opening = [
            d
            for d in proxy.state["dials"].values()
            if d.get("trigger_request_id") == args.id and d.get("status") == "opening"
        ]
        if opening:
            dial = opening[-1]
            dial_id = dial["id"]
        else:
            dial_id = f"call-{args.id}"
            try:
                proxy.initiate_dial(
                    dial_id,
                    origin=args.origin,
                    endpoint=args.endpoint,
                    generation=route["generation"],
                    protocol=args.protocol,
                    request_id=args.id,
                )
            except QuotaExceeded as exc:
                proxy.save()
                return {"queued": proxy.inspect_request(args.id), "quota": exc.report}
            dial = proxy._dial(dial_id)
        upstream = SimulatedUpstream()
        fake_conn = upstream.dial(
            {
                "origin": args.origin,
                "endpoint": args.endpoint,
                "generation": route["generation"],
                "protocol": args.protocol,
            },
            max_streams=route["max_streams"],
            conn_id=args.conn_id if hasattr(args, "conn_id") and args.conn_id else f"sim-{args.id}",
        )
        proxy.confirm_connected({"dial": dial_id, "conn": fake_conn.conn_id})
        lease = proxy.borrow(args.id)["lease"]
        stream = fake_conn.send(
            args.id, args.payload or "", resume_from_byte=int(lease.get("resume_from_byte", 0) or 0)
        )
        proxy.record_sent(
            {"id": args.id, "conn": fake_conn.conn_id, "stream_id": stream.stream_id}
        )
        proxy.save()
        return {
            "request": proxy.inspect_request(args.id),
            "simulated": {"dial": dial_id, "conn": fake_conn.conn_id, "stream_id": stream.stream_id},
        }

    proxy.pump(auto_dial=args.auto_dial)
    proxy.save()
    report = proxy.inspect_request(args.id)
    if args.auto_dial:
        report["pending_dials"] = [
            d for d in proxy.state["dials"].values() if d.get("trigger_request_id") == args.id
        ]
    return report


def cmd_cancel(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).cancel(args.id, reason=args.reason)


def cmd_read(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).read(args.id, consume=not args.peek)


def cmd_quota(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).configure_quota(
        {"endpoint": args.endpoint, "normal": args.normal, "surge": args.surge}
    )


def cmd_route(args: argparse.Namespace) -> Any:
    record = {
        "endpoint": args.endpoint,
        "rev": args.rev,
        "generation": args.generation,
        "protocol": args.protocol,
        "max_streams": args.max_streams,
    }
    if args.draining:
        record["draining"] = args.draining
    return proxy_from_args(args).publish_route(record)


def cmd_retire(args: argparse.Namespace) -> Any:
    replacement = json.loads(args.replacement) if args.replacement else None
    if replacement and not isinstance(replacement, dict):
        raise ValueError("--replacement 必须是 JSON 对象")
    return proxy_from_args(args).retire(args.endpoint, args.generation, replacement=replacement)


def cmd_switch(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).publish_route(
        {
            "endpoint": args.endpoint,
            "rev": args.new_rev,
            "generation": args.new_generation,
            "protocol": args.protocol,
            "max_streams": args.max_streams,
            "draining": args.old_generation,
        }
    )


def cmd_dial(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).initiate_dial(
        args.dial_id,
        origin=args.origin,
        endpoint=args.endpoint,
        generation=args.generation,
        protocol=args.protocol,
        request_id=args.request_id,
    )


def cmd_connected(args: argparse.Namespace) -> Any:
    record: dict[str, Any] = {"dial": args.dial}
    if args.failure:
        record["failure"] = args.failure
    if args.conn:
        record["conn"] = args.conn
    return proxy_from_args(args).confirm_connected(record)


def cmd_sent(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).record_sent(
        {"id": args.id, "conn": args.conn, "stream_id": args.stream_id}
    )


def cmd_data(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).supply_data({"id": args.id, "conn": args.conn, "text": args.text})


def cmd_drain(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).apply_drain_boundary(
        {"conn": args.conn, "last_accepted": args.last_accepted}
    )


def cmd_finish(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).finish(args.id, conn_id=args.conn)


def cmd_closed(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).close_connection(args.conn, reason=args.reason)


def cmd_restart(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).restart()


def cmd_borrow(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).borrow(args.id, conn_id=args.conn)


def cmd_inspect(args: argparse.Namespace) -> Any:
    proxy = proxy_from_args(args)
    selector = {}
    if getattr(args, "id", None):
        selector["id"] = args.id
    if getattr(args, "conn", None):
        selector["conn"] = args.conn
    if getattr(args, "endpoint", None):
        selector["endpoint"] = args.endpoint
    return proxy.on_inspect(selector)


def cmd_recover(args: argparse.Namespace) -> Any:
    proxy = proxy_from_args(args)
    return proxy.recover(endpoint=args.endpoint, request_id=args.id)


def cmd_resolve(args: argparse.Namespace) -> Any:
    return proxy_from_args(args).resolve_uncertain(
        args.id,
        args.decision,
        conn_id=args.conn,
        stream_id=args.stream_id,
        resume_from_byte=args.resume_from_byte,
    )


def cmd_replay(args: argparse.Namespace) -> Any:
    target = Path(args.scenario)
    if target.is_dir():
        # Each JSONL file is an independent drill according to README.
        return {
            "directory": str(target),
            "scenarios": [
                _replay_path(path, include_all=args.all, state_path=None)
                for path in sorted(target.glob("*.jsonl"))
            ],
        }
    return _replay_path(target, include_all=args.all, state_path=args.state)


def _replay_path(path: Path, *, include_all: bool, state_path: str | None) -> dict[str, Any]:
    # Replay is deterministic and should not accidentally reuse a prior local
    # CLI state unless the operator explicitly passes --state.  In-memory
    # store still simulates restart via its last write-through snapshot.
    proxy = TrafficProxy(state_path) if state_path else TrafficProxy(None)
    inspect_reports: list[Any] = []
    all_results: list[dict[str, Any]] = []
    event_count = 0
    with path.open("r", encoding="utf-8") as source:
        for line_number, raw in enumerate(source, 1):
            if not raw.strip():
                continue
            event_count += 1
            try:
                row = json.loads(raw)
                if row.get("kind") not in MESSAGE_TYPES:
                    raise ProxyError(f"未登记的消息名称：{row.get('kind')!r}")
                result = proxy.handle(row)
            except Exception as exc:
                raise ProxyError(f"{path.name} 第 {line_number} 行处理失败：{exc}") from exc
            if include_all:
                all_results.append({"line": line_number, "at": row.get("at"), "kind": row.get("kind"), "result": result})
            if row.get("kind") == "inspect":
                inspect_reports.append(result)
    output = {
        "scenario": str(path),
        "events": event_count,
        "inspect_reports": inspect_reports,
    }
    if include_all:
        output["results"] = all_results
    return output


# --------------------------------------------------------------------------- #
# Parser
# --------------------------------------------------------------------------- #


def add_state_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--state", help="持久化状态 JSON 路径；默认 .traffic-proxy/state.json 或 TRAFFIC_PROXY_STATE")
    parser.add_argument("--memory", action="store_true", help="使用进程内状态（重启仍可从写穿快照恢复）")


def build_parser(role: str = "ops") -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="call_entry.py" if role == "call" else "ops_entry.py",
        description="运动模拟房长连接代理的调用入口" if role == "call" else "运动模拟房长连接代理的运维入口",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_call = sub.add_parser("call", help="提交 short/stream 调用并尝试借用连接")
    add_state_arguments(p_call)
    p_call.add_argument("id")
    p_call.add_argument("--origin", required=True)
    p_call.add_argument("--endpoint", required=True)
    p_call.add_argument("--protocol", default="h2")
    p_call.add_argument("--mode", choices=["short", "stream"], default="short")
    p_call.add_argument("--payload", default="")
    p_call.add_argument("--auto-dial", action="store_true", help="没有可借连接时自动发布仿真 dial")
    p_call.add_argument("--simulate", action="store_true", help="立即用仿真端点完成建连和 sent")
    p_call.set_defaults(func=cmd_call)

    p_cancel = sub.add_parser("cancel", help="取消调用；不关闭物理连接")
    add_state_arguments(p_cancel)
    p_cancel.add_argument("id")
    p_cancel.add_argument("--reason")
    p_cancel.set_defaults(func=cmd_cancel)

    p_read = sub.add_parser("read", help="读取/确认已供给客户端的流字节")
    add_state_arguments(p_read)
    p_read.add_argument("id")
    p_read.add_argument("--peek", action="store_true", help="不推进读取游标")
    p_read.set_defaults(func=cmd_read)

    if role == "call":
        p_inspect = sub.add_parser("inspect", help="查询调用")
        add_state_arguments(p_inspect)
        p_inspect.add_argument("id")
        p_inspect.set_defaults(func=cmd_inspect)
        return parser

    p_inspect = sub.add_parser("inspect", help="查询端点、连接或请求")
    add_state_arguments(p_inspect)
    p_inspect.add_argument("--endpoint")
    p_inspect.add_argument("--conn")
    p_inspect.add_argument("--id")
    p_inspect.set_defaults(func=cmd_inspect)

    p_quota = sub.add_parser("quota", help="配置端点 normal/surge 连接上限")
    add_state_arguments(p_quota)
    p_quota.add_argument("--endpoint", required=True)
    p_quota.add_argument("--normal", type=int, required=True)
    p_quota.add_argument("--surge", type=int, required=True)
    p_quota.set_defaults(func=cmd_quota)

    p_route = sub.add_parser("route", help="发布路由/新一代实例")
    add_state_arguments(p_route)
    p_route.add_argument("--endpoint", required=True)
    p_route.add_argument("--rev", type=int, required=True)
    p_route.add_argument("--generation", required=True)
    p_route.add_argument("--protocol", required=True)
    p_route.add_argument("--max-streams", type=int, required=True)
    p_route.add_argument("--draining", action="append", help="标记排空的 generation，可重复")
    p_route.set_defaults(func=cmd_route)

    p_retire = sub.add_parser("retire", help="发起换路由/退役旧代次")
    add_state_arguments(p_retire)
    p_retire.add_argument("endpoint")
    p_retire.add_argument("generation")
    p_retire.add_argument("--replacement", help="替换路由 JSON 对象")
    p_retire.set_defaults(func=cmd_retire)

    p_switch = sub.add_parser("switch", help="发布新一代路由并排空旧 generation")
    add_state_arguments(p_switch)
    p_switch.add_argument("endpoint")
    p_switch.add_argument("old_generation")
    p_switch.add_argument("--new-rev", type=int, required=True)
    p_switch.add_argument("--new-generation", required=True)
    p_switch.add_argument("--protocol", required=True)
    p_switch.add_argument("--max-streams", type=int, required=True)
    p_switch.set_defaults(func=cmd_switch)

    p_borrow = sub.add_parser("borrow", help="为请求合法借用已连接上游")
    add_state_arguments(p_borrow)
    p_borrow.add_argument("id")
    p_borrow.add_argument("--conn")
    p_borrow.set_defaults(func=cmd_borrow)

    p_dial = sub.add_parser("dial", help="登记/发起建连引用")
    add_state_arguments(p_dial)
    p_dial.add_argument("dial_id")
    p_dial.add_argument("--origin", required=True)
    p_dial.add_argument("--endpoint", required=True)
    p_dial.add_argument("--generation", required=True)
    p_dial.add_argument("--protocol", required=True)
    p_dial.add_argument("--request-id")
    p_dial.set_defaults(func=cmd_dial)

    p_connected = sub.add_parser("connected", help="录入建连成功或失败回执")
    add_state_arguments(p_connected)
    p_connected.add_argument("--dial", required=True)
    p_connected.add_argument("--conn")
    p_connected.add_argument("--failure")
    p_connected.set_defaults(func=cmd_connected)

    p_sent = sub.add_parser("sent", help="录入流已派往连接和 stream_id")
    add_state_arguments(p_sent)
    p_sent.add_argument("--id", required=True)
    p_sent.add_argument("--conn", required=True)
    p_sent.add_argument("--stream-id", type=int, required=True)
    p_sent.set_defaults(func=cmd_sent)

    p_data = sub.add_parser("data", help="录入已供给客户端的文本字节")
    add_state_arguments(p_data)
    p_data.add_argument("--id", required=True)
    p_data.add_argument("--conn", required=True)
    p_data.add_argument("--text", required=True)
    p_data.set_defaults(func=cmd_data)

    p_drain = sub.add_parser("drain", help="录入上游接受边界")
    add_state_arguments(p_drain)
    p_drain.add_argument("--conn", required=True)
    p_drain.add_argument("--last-accepted", type=int, required=True)
    p_drain.set_defaults(func=cmd_drain)

    p_finish = sub.add_parser("finish", help="结束流")
    add_state_arguments(p_finish)
    p_finish.add_argument("--id", required=True)
    p_finish.add_argument("--conn", required=True)
    p_finish.set_defaults(func=cmd_finish)

    p_closed = sub.add_parser("closed", help="确认物理连接实际关闭并腾回配额")
    add_state_arguments(p_closed)
    p_closed.add_argument("conn")
    p_closed.add_argument("--reason")
    p_closed.set_defaults(func=cmd_closed)

    p_restart = sub.add_parser("restart", help="模拟代理重启并输出恢复追查报告")
    add_state_arguments(p_restart)
    p_restart.set_defaults(func=cmd_restart)

    p_recover = sub.add_parser("recover", help="恢复追查：晚到建连、不确定回执、字节偏移")
    add_state_arguments(p_recover)
    p_recover.add_argument("--endpoint")
    p_recover.add_argument("--id")
    p_recover.set_defaults(func=cmd_recover)

    p_resolve = sub.add_parser("resolve", help="人工/恢复逻辑裁定不确定的上游接收状态")
    add_state_arguments(p_resolve)
    p_resolve.add_argument("id")
    p_resolve.add_argument("--decision", choices=["accepted", "not_accepted", "resume"], required=True)
    p_resolve.add_argument("--conn")
    p_resolve.add_argument("--stream-id", type=int)
    p_resolve.add_argument("--resume-from-byte", type=int)
    p_resolve.set_defaults(func=cmd_resolve)

    p_replay = sub.add_parser("replay", help="按顺序回放 JSONL 演练资料")
    p_replay.add_argument("scenario")
    p_replay.add_argument("--state", help="默认使用临时内存状态；如需观察重启文件可指定")
    p_replay.add_argument("--all", action="store_true", help="输出每条消息的处理结果")
    p_replay.set_defaults(func=cmd_replay, state=None, memory=False)

    return parser


def run(argv: Sequence[str] | None = None, role: str = "ops") -> int:
    parser = build_parser(role)
    args = parser.parse_args(argv)
    try:
        result = args.func(args)
        print_json(result)
        return 0
    except ProxyError as exc:
        error = {"error": type(exc).__name__, "message": str(exc)}
        if isinstance(exc, QuotaExceeded):
            error["report"] = exc.report
        print_json(error)
        return 2
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print_json({"error": type(exc).__name__, "message": str(exc)})
        return 2


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    # Convenience: ``python proxy.py path/to/scenario.jsonl`` replays directly.
    if args and not args[0].startswith("-"):
        first = Path(args[0])
        if args[0].endswith(".jsonl") or first.exists():
            args = ["replay", *args]
    return run(args, "ops")


def call_main(argv: Sequence[str] | None = None) -> int:
    return run(argv, "call")


def ops_main(argv: Sequence[str] | None = None) -> int:
    return run(argv, "ops")


if __name__ == "__main__":
    raise SystemExit(main())
