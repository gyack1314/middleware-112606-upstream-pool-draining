"""Core traffic-proxy state machine.

The class is intentionally framework-free: scenario replay, the JSON CLI and
the simulated endpoints all drive the same methods.  Every mutation is
write-through via :class:`StateStore`, so ``restart()`` can discard live Python
state without losing dial/connection/stream correlations.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from .errors import (
    Conflict,
    IllegalBorrow,
    NotFound,
    ProxyError,
    QuotaExceeded,
    RecoveryRequired,
)
from .store import StateStore, fresh_state

ACTIVE_ATTEMPT_STATES = {"reserved", "sent", "accepted", "receiving"}
TERMINAL_REQUEST_STATUSES = {"completed", "canceled", "failed"}
COUNTED_DIAL_STATUSES = {"opening"}
COUNTED_CONN_STATUSES = {"open"}


def route_key(endpoint: str, protocol: str) -> str:
    return f"{endpoint}\x00{protocol}"


def generation_key(endpoint: str, generation: str, protocol: str) -> str:
    return f"{endpoint}\x00{generation}\x00{protocol}"


def stream_key(conn: str, stream_id: int) -> str:
    return f"{conn}\x00{stream_id}"


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(v) for v in value]
    return [str(value)]


class TrafficProxy:
    def __init__(self, state_path: str | Path | None = None, *, store: StateStore | None = None):
        self.store = store or StateStore(state_path)
        self.state = self.store.state

    # ------------------------------------------------------------------ basics
    @classmethod
    def open(cls, state_path: str | Path) -> "TrafficProxy":
        return cls(state_path)

    def save(self) -> None:
        self.store.state = self.state
        self.store.save()

    def _next_seq(self) -> int:
        self.state["seq"] += 1
        return self.state["seq"]

    def _audit(self, action: str, **details: Any) -> dict[str, Any]:
        entry = {"n": self._next_seq(), "at": self.state.get("now", 0), "action": action}
        entry.update(details)
        self.state.setdefault("audit", []).append(entry)
        # Keep the state file useful but bounded in very long drills.
        if len(self.state["audit"]) > 5000:
            self.state["audit"] = self.state["audit"][-5000:]
        return entry

    @staticmethod
    def _require(record: dict[str, Any], *fields: str) -> None:
        missing = [f for f in fields if f not in record]
        if missing:
            raise ProxyError(f"记录缺少字段：{', '.join(missing)}")

    def _request(self, request_id: str) -> dict[str, Any]:
        try:
            return self.state["requests"][request_id]
        except KeyError as exc:
            raise NotFound(f"找不到请求 {request_id!r}") from exc

    def _conn(self, conn_id: str) -> dict[str, Any]:
        try:
            return self.state["conns"][conn_id]
        except KeyError as exc:
            raise NotFound(f"找不到连接 {conn_id!r}（重启后仍无持久关联？）") from exc

    def _dial(self, dial_id: str) -> dict[str, Any]:
        try:
            return self.state["dials"][dial_id]
        except KeyError as exc:
            raise NotFound(f"找不到建连引用 {dial_id!r}") from exc

    def _current_route(self, endpoint: str, protocol: str) -> dict[str, Any] | None:
        return self.state["routes"].get(route_key(endpoint, protocol))

    def _generation(self, endpoint: str, generation: str, protocol: str) -> dict[str, Any] | None:
        return self.state["generations"].get(generation_key(endpoint, generation, protocol))

    # ------------------------------------------------------------- event entry
    def handle(self, row: dict[str, Any]) -> dict[str, Any]:
        """Handle one decoded JSONL row ``{"at", "kind", "record"}``."""
        if not isinstance(row, dict):
            raise ProxyError("输入行必须是对象")
        kind = row.get("kind")
        record = row.get("record", {}) or {}
        if not isinstance(record, dict):
            raise ProxyError("record 必须是对象")
        at = row.get("at")
        if type(at) is int:
            self.state["now"] = at
        handler = getattr(self, f"on_{kind}", None)
        if handler is None:
            raise ProxyError(f"代理不支持的消息类型：{kind!r}")
        result = handler(record)
        self.save()
        return result

    # Common descriptive aliases for callers/tests.
    handle_message = handle
    process_message = handle

    def process_record(self, kind: str, record: dict[str, Any] | None = None, at: int | None = None) -> dict[str, Any]:
        row = {"kind": kind, "record": record or {}}
        if at is not None:
            row["at"] = at
        return self.handle(row)

    def replay_jsonl(self, path: str | Path) -> list[dict[str, Any]]:
        results = []
        with Path(path).open("r", encoding="utf-8") as source:
            for line in source:
                if line.strip():
                    results.append(self.handle(json.loads(line)))
        return results

    # --------------------------------------------------------------- configuration
    def on_quota(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.configure_quota(record)

    def configure_quota(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "endpoint", "normal", "surge")
        endpoint = str(record["endpoint"])
        normal = record["normal"]
        surge = record["surge"]
        if type(normal) is not int or normal < 0 or type(surge) is not int or surge < 0:
            raise ProxyError("normal/surge 必须是非负整数")
        self.state["quotas"][endpoint] = {"normal": normal, "surge": surge}
        self._audit("quota", endpoint=endpoint, normal=normal, surge=surge)
        self._rebalance_slots(endpoint)
        self.save()
        return self.inspect_endpoint(endpoint)

    def on_route(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.publish_route(record)

    def publish_route(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "endpoint", "rev", "generation", "protocol", "max_streams")
        endpoint = str(record["endpoint"])
        rev = record["rev"]
        generation = str(record["generation"])
        protocol = str(record["protocol"])
        max_streams = record["max_streams"]
        if type(rev) is not int or type(max_streams) is not int or max_streams <= 0:
            raise ProxyError("rev 应为整数，max_streams 应为正整数")

        rkey = route_key(endpoint, protocol)
        previous = self.state["routes"].get(rkey)
        draining = set(_as_list(record.get("draining")))
        if previous and previous.get("generation") != generation:
            draining.add(str(previous["generation"]))

        route = {
            "endpoint": endpoint,
            "rev": rev,
            "generation": generation,
            "protocol": protocol,
            "max_streams": max_streams,
            "draining_generations": sorted(draining),
            "published_at": self.state["now"],
        }
        self.state["routes"][rkey] = route
        self.state["route_history"].append(copy.deepcopy(route))

        gkey = generation_key(endpoint, generation, protocol)
        gen = self.state["generations"].get(gkey)
        if gen is None:
            gen = {
                "endpoint": endpoint,
                "generation": generation,
                "protocol": protocol,
                "max_streams": max_streams,
                "first_rev": rev,
                "status": "current",
            }
            self.state["generations"][gkey] = gen
        else:
            gen.update({"status": "current", "max_streams": max_streams, "last_rev": rev})

        # A republished route/upstream announcement can update the stream limit
        # of matching live physical connections.
        for conn in self.state["conns"].values():
            if (
                conn.get("endpoint") == endpoint
                and conn.get("protocol") == protocol
                and conn.get("generation") == generation
            ):
                conn["max_streams"] = max_streams

        # Every other known generation for this endpoint/protocol is draining.
        for key, old_gen in self.state["generations"].items():
            if (
                old_gen.get("endpoint") == endpoint
                and old_gen.get("protocol") == protocol
                and old_gen.get("generation") != generation
            ):
                old_gen["status"] = "draining"
                draining.add(old_gen["generation"])

        # A route publication can explicitly drain generations on another
        # protocol too; honor that and mark matching physical conns.
        for old_generation in draining:
            for gen_key2, old_gen in self.state["generations"].items():
                if old_gen.get("endpoint") == endpoint and old_gen.get("generation") == old_generation:
                    old_gen["status"] = "draining"

        self._mark_generation_connections_draining(endpoint, draining)
        self._invalidate_unsent_leases(endpoint)
        self._audit(
            "route_published",
            endpoint=endpoint,
            rev=rev,
            generation=generation,
            protocol=protocol,
            draining=sorted(draining),
        )
        pumped = self.pump()
        self.save()
        return {"route": route, "draining": sorted(draining), "pumped": pumped}

    def retire(
        self,
        endpoint: str,
        old_generation: str,
        *,
        replacement: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Ops entry: retire ``old_generation`` and optionally publish its replacement."""
        result: dict[str, Any] = {"endpoint": endpoint, "retired": old_generation}
        if replacement is not None:
            record = dict(replacement)
            record.setdefault("endpoint", endpoint)
            record["draining"] = old_generation
            result["route"] = self.publish_route(record)
        else:
            found = False
            for gen in self.state["generations"].values():
                if gen.get("endpoint") == endpoint and gen.get("generation") == old_generation:
                    gen["status"] = "draining"
                    found = True
            if not found:
                # Still record the intent; the generation/connection may be
                # announced later by a dial receipt.
                self._audit("retire_unknown_generation", endpoint=endpoint, generation=old_generation)
            self._mark_generation_connections_draining(endpoint, {old_generation})
            self._invalidate_unsent_leases(endpoint)
            result["pumped"] = self.pump()
        self.save()
        return result

    def _mark_generation_connections_draining(self, endpoint: str, generations: set[str]) -> None:
        for conn in self.state["conns"].values():
            if conn.get("endpoint") != endpoint:
                continue
            if conn.get("generation") in generations:
                conn["route_status"] = "draining"
                conn["accepting_new_streams"] = False
                conn.setdefault("draining_since", self.state["now"])
        for dial in self.state["dials"].values():
            if dial.get("endpoint") == endpoint and dial.get("generation") in generations:
                dial["route_status"] = "superseded"

    def _invalidate_unsent_leases(self, endpoint: str) -> list[str]:
        changed: list[str] = []
        for req_id in self.state["request_order"]:
            req = self.state["requests"][req_id]
            if req["endpoint"] != endpoint or req["status"] in TERMINAL_REQUEST_STATUSES:
                continue
            for attempt in req.get("attempts", []):
                if attempt.get("state") != "reserved" or attempt.get("stream_id") is not None:
                    continue
                conn = self.state["conns"].get(attempt["conn"])
                route = self._current_route(req["endpoint"], req["protocol"])
                legal = bool(
                    conn
                    and route
                    and conn.get("generation") == route.get("generation")
                    and conn.get("protocol") == req["protocol"]
                )
                if not legal:
                    attempt["state"] = "abandoned_before_send"
                    attempt["reason"] = "route_update"
                    changed.append(req_id)
                    if req_id not in self.state["queue"]:
                        self.state["queue"].append(req_id)
                    req["status"] = "queued"
        return changed

    # ---------------------------------------------------------------- requests
    def on_request(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.submit_request(record)

    def submit_request(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "id", "origin", "endpoint", "protocol")
        request_id = str(record["id"])
        if request_id in self.state["requests"]:
            existing = self.state["requests"][request_id]
            if existing.get("canceled"):
                raise Conflict(f"请求 {request_id} 已取消，不能复用 ID")
            return {"request": existing, "idempotent": True}

        mode = str(record.get("mode", "short"))
        if mode not in {"short", "stream"}:
            raise ProxyError("mode 必须是 short 或 stream")
        req = {
            "id": request_id,
            "origin": str(record["origin"]),
            "endpoint": str(record["endpoint"]),
            "protocol": str(record["protocol"]),
            "mode": mode,
            "status": "queued",
            "canceled": False,
            "created_at": self.state["now"],
            "current_attempt": None,
            "attempts": [],
            # Convenience correlation fields for callers that do not want to
            # traverse attempts[-1].  The attempt log remains authoritative.
            "conn_id": None,
            "conn": None,
            "generation": None,
            "stream_id": None,
            "client_chunks": [],
            "read_cursor": 0,
            "recovery_flags": [],
        }
        self.state["requests"][request_id] = req
        self.state["request_order"].append(request_id)
        self.state["queue"].append(request_id)
        self._audit("request", request=request_id, mode=mode, origin=req["origin"])
        pumped = self.pump(auto_dial=False)
        self.save()
        return {"request": self.inspect_request(request_id), "pumped": pumped}

    def on_cancel(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.cancel(str(record["id"]), reason=record.get("reason"))

    def cancel(self, request_id: str, *, reason: Any = None) -> dict[str, Any]:
        req = self._request(request_id)
        if req["status"] in TERMINAL_REQUEST_STATUSES and req["status"] != "canceled":
            raise Conflict(f"请求 {request_id} 已 {req['status']}，不能取消")
        req["canceled"] = True
        req["status"] = "canceled"
        req["canceled_at"] = self.state["now"]
        req["cancel_reason"] = reason
        if request_id in self.state["queue"]:
            self.state["queue"].remove(request_id)
        for attempt in req.get("attempts", []):
            if attempt.get("state") in ACTIVE_ATTEMPT_STATES:
                attempt["state"] = "canceled"
                attempt["canceled_at"] = self.state["now"]
        for dial in self.state["dials"].values():
            if dial.get("trigger_request_id") == request_id:
                dial["trigger_canceled"] = True
        self._audit("cancel", request=request_id, reason=reason)
        pumped = self.pump()
        self.save()
        return {"request": self.inspect_request(request_id), "pumped": pumped}

    # ------------------------------------------------------------ quota/slots
    def _quota(self, endpoint: str) -> dict[str, int | None]:
        quota = self.state["quotas"].get(endpoint)
        if quota is None:
            return {"normal": None, "surge": 0}
        return {"normal": int(quota["normal"]), "surge": int(quota["surge"])}

    def _counted_resources(self, endpoint: str) -> list[dict[str, Any]]:
        resources: list[dict[str, Any]] = []
        for dial_id in self.state["dial_order"]:
            dial = self.state["dials"][dial_id]
            if dial.get("endpoint") == endpoint and dial.get("status") in COUNTED_DIAL_STATUSES:
                resources.append(
                    {
                        "kind": "dial",
                        "id": dial_id,
                        "slot": dial.get("slot", "normal"),
                        "seq": dial.get("seq", 0),
                    }
                )
        for conn_id in self.state["conn_order"]:
            conn = self.state["conns"][conn_id]
            if conn.get("endpoint") == endpoint and conn.get("status") in COUNTED_CONN_STATUSES:
                resources.append(
                    {
                        "kind": "conn",
                        "id": conn_id,
                        "slot": conn.get("slot", "normal"),
                        "seq": conn.get("seq", 0),
                    }
                )
        resources.sort(key=lambda item: item["seq"])
        return resources

    def _rebalance_slots(self, endpoint: str) -> None:
        """Move replacement resources back to normal slots after old conns close."""
        quota = self._quota(endpoint)
        normal_limit = quota["normal"]
        if normal_limit is None:
            return
        resources = self._counted_resources(endpoint)
        normal = [r for r in resources if r["slot"] == "normal"]
        surge = [r for r in resources if r["slot"] == "surge"]
        for resource in surge:
            if len(normal) >= normal_limit:
                break
            if resource["kind"] == "dial":
                target = self.state["dials"][resource["id"]]
            else:
                target = self.state["conns"][resource["id"]]
            target["slot"] = "normal"
            normal.append(resource)

    def quota_usage(self, endpoint: str) -> dict[str, Any]:
        self._rebalance_slots(endpoint)
        quota = self._quota(endpoint)
        resources = self._counted_resources(endpoint)
        normal_used = sum(1 for r in resources if r["slot"] == "normal")
        surge_used = sum(1 for r in resources if r["slot"] == "surge")
        over_quota = sum(1 for r in resources if r["slot"] == "over_quota")
        normal_limit = quota["normal"]
        surge_limit = quota["surge"] if normal_limit is not None else None
        return {
            "normal_limit": normal_limit,
            "surge_limit": surge_limit,
            "normal_used": normal_used,
            "surge_used": surge_used,
            "over_quota": over_quota,
            "total_used": len(resources),
            "normal_available": None if normal_limit is None else max(0, normal_limit - normal_used),
            "surge_available": None if surge_limit is None else max(0, surge_limit - surge_used),
            "resources": resources,
        }

    def _replacement_allowed(self, endpoint: str, generation: str, protocol: str) -> bool:
        route = self._current_route(endpoint, protocol)
        if not route or route.get("generation") != generation:
            return False
        # Explicit drain set from route publication/retirement.
        if route.get("draining_generations"):
            return True
        return any(
            gen.get("endpoint") == endpoint
            and gen.get("protocol") == protocol
            and gen.get("status") == "draining"
            and gen.get("generation") != generation
            for gen in self.state["generations"].values()
        )

    def _allocate_slot(self, endpoint: str, *, replacement: bool) -> str:
        usage = self.quota_usage(endpoint)
        normal_limit = usage["normal_limit"]
        if normal_limit is None or usage["normal_used"] < normal_limit:
            return "normal"
        if replacement and usage["surge_used"] < (usage["surge_limit"] or 0):
            return "surge"
        report = self.inspect_endpoint(endpoint)
        if replacement:
            reason = "surge_exhausted"
            message = f"端点 {endpoint} 的普通与替换余量均已耗尽，请求排队"
        else:
            reason = "normal_exhausted"
            message = f"端点 {endpoint} 的普通连接配额已耗尽，请求排队"
        report["scheduling_reason"] = reason
        raise QuotaExceeded(message, report=report)

    # ------------------------------------------------------------------- dials
    def on_dial(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.record_dial(record, enforce_quota=False)

    def initiate_dial(
        self,
        dial_id: str,
        *,
        origin: str,
        endpoint: str,
        generation: str,
        protocol: str,
        request_id: str | None = None,
        enforce_quota: bool = True,
    ) -> dict[str, Any]:
        record = {
            "id": dial_id,
            "origin": origin,
            "endpoint": endpoint,
            "generation": generation,
            "protocol": protocol,
        }
        if request_id is not None:
            record["request_id"] = request_id
        return self.record_dial(record, enforce_quota=enforce_quota)

    def record_dial(self, record: dict[str, Any], *, enforce_quota: bool = True) -> dict[str, Any]:
        self._require(record, "id", "origin", "endpoint", "generation", "protocol")
        dial_id = str(record["id"])
        if dial_id in self.state["dials"]:
            existing = self.state["dials"][dial_id]
            for field in ("origin", "endpoint", "generation", "protocol"):
                if field in record and existing.get(field) != str(record[field]):
                    raise Conflict(f"建连引用 {dial_id} 的 {field} 与既有记录不一致")
            return {"dial": existing, "idempotent": True}

        endpoint = str(record["endpoint"])
        generation = str(record["generation"])
        protocol = str(record["protocol"])
        replacement = self._replacement_allowed(endpoint, generation, protocol)
        try:
            slot = self._allocate_slot(endpoint, replacement=replacement)
            quota_warning = None
        except QuotaExceeded as exc:
            if enforce_quota:
                raise
            # Replayed facts still must not be forgotten.  Record the dial in
            # the slot it attempted; usage reports expose the over-limit fact.
            slot = "surge" if replacement else "normal"
            quota_warning = str(exc)

        trigger = record.get("request_id")
        if trigger is None:
            trigger = self._find_trigger_request(
                origin=str(record["origin"]),
                endpoint=endpoint,
                protocol=protocol,
            )
        route = self._current_route(endpoint, protocol)
        dial = {
            "id": dial_id,
            "seq": self._next_seq(),
            "origin": str(record["origin"]),
            "endpoint": endpoint,
            "generation": generation,
            "protocol": protocol,
            "status": "opening",
            "slot": slot,
            "replacement": replacement,
            "requested_at": self.state["now"],
            "connected_at": None,
            "conn_id": None,
            "failure": None,
            "trigger_request_id": trigger,
            "trigger_canceled": False,
            "route_rev": route.get("rev") if route else None,
            "route_status": "current" if route and route.get("generation") == generation else "superseded",
            "quota_warning": quota_warning,
            "planned_request_ids": [trigger] if trigger else [],
        }
        if trigger and trigger in self.state["requests"]:
            dial["trigger_canceled"] = bool(self.state["requests"][trigger].get("canceled"))
        self.state["dials"][dial_id] = dial
        self.state["dial_order"].append(dial_id)
        self._audit("dial", dial=dial_id, endpoint=endpoint, generation=generation, slot=slot)
        self.save()
        return {"dial": dial}

    def _find_trigger_request(self, *, origin: str, endpoint: str, protocol: str) -> str | None:
        for req_id in self.state["queue"]:
            req = self.state["requests"].get(req_id)
            if (
                req
                and not req.get("canceled")
                and req.get("origin") == origin
                and req.get("endpoint") == endpoint
                and req.get("protocol") == protocol
            ):
                return req_id
        return None

    def on_connected(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.confirm_connected(record)

    def confirm_connected(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "dial")
        dial_id = str(record["dial"])
        failure = record.get("failure", record.get("error"))
        if failure is None and (
            record.get("ok") is False or record.get("status") in {"failed", "error"}
        ):
            failure = record.get("reason") or record.get("status") or "connect_failed"
        if dial_id not in self.state["dials"]:
            orphan = {
                "kind": "late_unknown_dial_receipt",
                "at": self.state["now"],
                "dial": dial_id,
                "record": copy.deepcopy(record),
            }
            self.state["orphan_receipts"].append(orphan)
            self._audit("orphan_connected", dial=dial_id)
            self.save()
            return {"orphan": orphan, "pumped": []}

        dial = self._dial(dial_id)
        if failure is not None:
            if dial["status"] == "failed":
                return {"dial": dial, "idempotent": True}
            dial["status"] = "failed"
            dial["failure"] = failure
            dial["failed_at"] = self.state["now"]
            self._audit("dial_failed", dial=dial_id, failure=failure)
            pumped = self.pump()
            self.save()
            return {"dial": dial, "pumped": pumped}

        self._require(record, "conn")
        conn_id = str(record["conn"])
        if dial.get("conn_id") == conn_id and dial["status"] == "connected":
            return {"conn": self.inspect_conn(conn_id), "idempotent": True}
        if conn_id in self.state["conns"]:
            existing = self.state["conns"][conn_id]
            if existing.get("dial_id") != dial_id:
                raise Conflict(f"物理连接 {conn_id} 已关联到另一个 dial")
            return {"conn": self.inspect_conn(conn_id), "idempotent": True}

        route = self._current_route(dial["endpoint"], dial["protocol"])
        gen = self._generation(dial["endpoint"], dial["generation"], dial["protocol"])
        max_streams = record.get(
            "max_streams",
            (gen or {}).get("max_streams", (route or {}).get("max_streams")),
        )
        late_for = None
        if dial.get("trigger_request_id"):
            trigger = self.state["requests"].get(dial["trigger_request_id"])
            if trigger and trigger.get("canceled"):
                late_for = dial["trigger_request_id"]
        conn = {
            "id": conn_id,
            "seq": self._next_seq(),
            "dial_id": dial_id,
            "origin": dial["origin"],
            "endpoint": dial["endpoint"],
            "generation": dial["generation"],
            "protocol": dial["protocol"],
            "max_streams": max_streams,
            "status": "open",
            "slot": dial.get("slot", "normal"),
            "replacement": dial.get("replacement", False),
            "opened_at": self.state["now"],
            "closed_at": None,
            "last_accepted": None,
            "drain_notified": False,
            "accepting_new_streams": dial.get("route_status") == "current",
            "route_status": dial.get("route_status", "current"),
            "late_for_canceled_request": late_for,
            "late_after_route_update": dial.get("route_status") == "superseded",
        }
        if conn["route_status"] != "current":
            conn["accepting_new_streams"] = False
        self.state["conns"][conn_id] = conn
        self.state["conn_order"].append(conn_id)
        dial["status"] = "connected"
        dial["connected_at"] = self.state["now"]
        dial["conn_id"] = conn_id
        dial["late_for_canceled_request"] = late_for
        self._audit(
            "connected",
            dial=dial_id,
            conn=conn_id,
            late_for_canceled=late_for,
            superseded=conn["late_after_route_update"],
        )
        pumped = self.pump()
        self.save()
        return {"conn": self.inspect_conn(conn_id), "pumped": pumped}

    # ------------------------------------------------------------- borrowing
    def _candidate_conns(self, req: dict[str, Any], conn_id: str | None = None) -> list[dict[str, Any]]:
        route = self._current_route(req["endpoint"], req["protocol"])
        target_generation = route.get("generation") if route else None
        candidates: list[dict[str, Any]] = []
        for cid in self.state["conn_order"]:
            conn = self.state["conns"][cid]
            if conn_id is not None and cid != conn_id:
                continue
            reasons = self._borrow_blockers(req, conn, route=route, target_generation=target_generation)
            if not reasons:
                candidates.append(conn)
        if conn_id is not None and not candidates:
            conn = self.state["conns"].get(conn_id)
            if conn is None:
                raise NotFound(f"找不到连接 {conn_id!r}")
            reasons = self._borrow_blockers(req, conn, route=route, target_generation=target_generation)
            raise IllegalBorrow(f"连接 {conn_id} 不能合法服务请求 {req['id']}：{'; '.join(reasons)}")
        # Consolidate streams on the most-used legal connection; tie-break by
        # stable id so drills are reproducible.
        candidates.sort(key=lambda c: (-self.active_stream_count(c["id"]), c["id"]))
        return candidates

    def _borrow_blockers(
        self,
        req: dict[str, Any],
        conn: dict[str, Any],
        *,
        route: dict[str, Any] | None = None,
        target_generation: str | None = None,
    ) -> list[str]:
        reasons: list[str] = []
        if conn.get("status") != "open":
            reasons.append(f"连接状态为 {conn.get('status')}")
        if conn.get("endpoint") != req.get("endpoint"):
            reasons.append("endpoint 不同")
        if conn.get("protocol") != req.get("protocol"):
            reasons.append("协议不同，禁止混用")
        if conn.get("origin") != req.get("origin"):
            reasons.append(f"调用方隔离域不同（conn={conn.get('origin')!r}, request={req.get('origin')!r}）")
        if target_generation is not None and conn.get("generation") != target_generation:
            reasons.append(
                f"实例代次不同（conn={conn.get('generation')!r}, route={target_generation!r}）"
            )
        elif route is None:
            reasons.append("当前没有匹配协议的已发布路由")
        if not conn.get("accepting_new_streams", True):
            reasons.append("连接已排空或已收到接受边界，不再接受新流")
        max_streams = conn.get("max_streams")
        if max_streams is not None and self.active_stream_count(conn["id"]) >= max_streams:
            reasons.append("逻辑流配额已满")
        return reasons

    def assert_can_serve(self, request_id: str, conn_id: str) -> dict[str, Any]:
        req = self._request(request_id)
        conn = self._conn(conn_id)
        route = self._current_route(req["endpoint"], req["protocol"])
        target = route.get("generation") if route else None
        reasons = self._borrow_blockers(req, conn, route=route, target_generation=target)
        if reasons:
            raise IllegalBorrow("; ".join(reasons))
        return conn

    def can_borrow(self, request_id: str, conn_id: str | None = None) -> bool:
        """Boolean convenience for ops checks; detailed reasons are in inspect."""
        try:
            if conn_id is not None:
                self.assert_can_serve(request_id, conn_id)
            else:
                req = self._request(request_id)
                if req.get("status") == "recovery_required":
                    return False
                return bool(self._candidate_conns(req))
            return True
        except ProxyError:
            return False

    def active_stream_count(self, conn_id: str) -> int:
        count = 0
        for req_id in self.state["request_order"]:
            req = self.state["requests"][req_id]
            for attempt in req.get("attempts", []):
                if attempt.get("conn") == conn_id and attempt.get("state") in ACTIVE_ATTEMPT_STATES:
                    count += 1
        return count

    def borrow(self, request_id: str, conn_id: str | None = None) -> dict[str, Any]:
        req = self._request(request_id)
        if req["status"] in TERMINAL_REQUEST_STATUSES:
            raise Conflict(f"请求 {request_id} 已 {req['status']}，不能再借用连接")
        if req.get("status") == "recovery_required":
            raise RecoveryRequired(
                f"请求 {request_id} 的流回执不确定或曾中断；先 recover/resolve 再重新上路"
            )

        # Idempotent borrow: an existing legal lease/current attempt is returned.
        current_no = req.get("current_attempt")
        if current_no is not None:
            current = req["attempts"][current_no - 1]
            if current.get("state") in ACTIVE_ATTEMPT_STATES:
                if conn_id is None or current.get("conn") == conn_id:
                    return {"lease": current, "conn": self.inspect_conn(current["conn"]), "idempotent": True}
                if conn_id is not None:
                    # Preserve the precise isolation/generation error before
                    # refusing to duplicate an already active stream.
                    self.assert_can_serve(request_id, conn_id)
                raise RecoveryRequired(
                    f"请求 {request_id} 在 {current.get('conn')} 上仍有未结束/未裁定的流；"
                    "不能在另一条连接重发，请先用 drain 边界或 resolve 追查"
                )

        candidates = self._candidate_conns(req, conn_id)
        if not candidates:
            usage = self.quota_usage(req["endpoint"])
            raise IllegalBorrow(
                f"没有可借连接；normal_used={usage['normal_used']}/{usage['normal_limit']}, "
                f"surge_used={usage['surge_used']}/{usage['surge_limit']}"
            )
        conn = candidates[0]
        pending_retry = req.get("pending_retry") or {}
        attempt = self._new_attempt(
            req,
            conn["id"],
            state="reserved",
            retry_of=pending_retry.get("of_attempt"),
            resume_from_byte=int(pending_retry.get("resume_from_byte", 0) or 0),
        )
        req["status"] = "dispatching"
        req["conn_id"] = conn["id"]
        req["conn"] = conn["id"]
        req["generation"] = conn.get("generation")
        req["stream_id"] = None
        if request_id in self.state["queue"]:
            self.state["queue"].remove(request_id)
        self._audit("borrow", request=request_id, conn=conn["id"], attempt=attempt["attempt"])
        self.save()
        return {"lease": attempt, "conn": self.inspect_conn(conn["id"])}

    def _new_attempt(
        self,
        req: dict[str, Any],
        conn_id: str,
        *,
        state: str,
        retry_of: int | None = None,
        resume_from_byte: int = 0,
    ) -> dict[str, Any]:
        attempt = {
            "attempt": len(req["attempts"]) + 1,
            "conn": conn_id,
            "stream_id": None,
            "state": state,
            "acceptance": None,
            "accepted": None,
            "retry_of": retry_of,
            "resume_from_byte": resume_from_byte,
            "delivered_text": "",
            "delivered_bytes": 0,
            "created_at": self.state["now"],
            "sent_at": None,
            "finished_at": None,
            "notes": [],
        }
        req["attempts"].append(attempt)
        req["current_attempt"] = attempt["attempt"]
        return attempt

    def pump(self, *, auto_dial: bool = False) -> list[dict[str, Any]]:
        """Try to attach every queued request to a legal open connection."""
        pumped: list[dict[str, Any]] = []
        for request_id in list(self.state["queue"]):
            req = self.state["requests"].get(request_id)
            if not req or req["status"] in TERMINAL_REQUEST_STATUSES or req.get("canceled"):
                if request_id in self.state["queue"]:
                    self.state["queue"].remove(request_id)
                continue
            try:
                result = self.borrow(request_id)
                pumped.append({"request": request_id, "conn": result["lease"]["conn"]})
            except (IllegalBorrow, QuotaExceeded, NotFound, Conflict, RecoveryRequired):
                if auto_dial:
                    self._auto_dial_for_request(req)
        return pumped

    def _auto_dial_for_request(self, req: dict[str, Any]) -> None:
        # Reuse an in-flight compatible dial if its route still matches and it
        # has not reached the connection's stream limit.
        route = self._current_route(req["endpoint"], req["protocol"])
        if not route:
            return
        for dial in self.state["dials"].values():
            if dial["status"] != "opening":
                continue
            if (
                dial["origin"] == req["origin"]
                and dial["endpoint"] == req["endpoint"]
                and dial["protocol"] == req["protocol"]
                and dial["generation"] == route["generation"]
            ):
                max_streams = route.get("max_streams") or 0
                if len(dial.get("planned_request_ids", [])) < max_streams:
                    dial.setdefault("planned_request_ids", []).append(req["id"])
                    return
        dial_id = f"auto-d{self._next_seq()}"
        try:
            self.initiate_dial(
                dial_id,
                origin=req["origin"],
                endpoint=req["endpoint"],
                generation=route["generation"],
                protocol=req["protocol"],
                request_id=req["id"],
            )
        except QuotaExceeded:
            return

    # -------------------------------------------------------------------- sent
    def on_sent(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.record_sent(record)

    def record_sent(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "id", "conn", "stream_id")
        request_id = str(record["id"])
        conn_id = str(record["conn"])
        stream_id = record["stream_id"]
        req = self._request(request_id)
        conn = self._conn(conn_id)
        if type(stream_id) is not int or stream_id <= 0:
            raise ProxyError("stream_id 必须是正整数")

        key = stream_key(conn_id, stream_id)
        if key in self.state["stream_index"]:
            loc = self.state["stream_index"][key]
            if loc["request"] != request_id:
                raise Conflict(
                    f"{conn_id} 流 {stream_id} 已属于请求 {loc['request']}，不能再分配给 {request_id}"
                )
            existing = req["attempts"][loc["attempt"] - 1]
            return {"attempt": existing, "request": self.inspect_request(request_id), "idempotent": True}

        attempt = self._find_reserved_attempt(req, conn_id)
        if attempt is None:
            # Trace-driven assignment: perform the same legal borrow check.
            route = self._current_route(req["endpoint"], req["protocol"])
            target_generation = route.get("generation") if route else None
            reasons = self._borrow_blockers(
                req, conn, route=route, target_generation=target_generation
            )
            if reasons:
                raise IllegalBorrow(f"sent 回执违反借用约束：{'; '.join(reasons)}")
            attempt = self._new_attempt(req, conn_id, state="sent")

        # A sent receipt is authoritative.  Validate hard isolation fields even
        # when it updates an existing lease.
        if (
            conn.get("endpoint") != req["endpoint"]
            or conn.get("protocol") != req["protocol"]
            or conn.get("origin") != req["origin"]
        ):
            raise IllegalBorrow("sent 回执混合了 endpoint/protocol/origin 隔离边界")

        attempt["stream_id"] = stream_id
        attempt["state"] = "sent"
        attempt["sent_at"] = self.state["now"]
        if record.get("resume_from_byte") is not None:
            attempt["resume_from_byte"] = int(record["resume_from_byte"])
        self.state["stream_index"][key] = {"request": request_id, "attempt": attempt["attempt"]}
        req["status"] = "active"
        req["conn_id"] = conn_id
        req["conn"] = conn_id
        req["generation"] = conn.get("generation")
        req["stream_id"] = stream_id
        if attempt.get("retry_of"):
            req["pending_retry"] = None
        if request_id in self.state["queue"]:
            self.state["queue"].remove(request_id)
        self._audit("sent", request=request_id, conn=conn_id, stream_id=stream_id)
        self.save()
        return {"attempt": attempt, "request": self.inspect_request(request_id)}

    def _find_reserved_attempt(self, req: dict[str, Any], conn_id: str) -> dict[str, Any] | None:
        current_no = req.get("current_attempt")
        if current_no is not None:
            current = req["attempts"][current_no - 1]
            if current.get("conn") == conn_id and current.get("stream_id") is None:
                return current
        for attempt in reversed(req.get("attempts", [])):
            if attempt.get("conn") == conn_id and attempt.get("stream_id") is None:
                return attempt
        return None

    # -------------------------------------------------------------------- data
    def on_data(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.supply_data(record)

    def supply_data(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "id", "conn", "text")
        request_id = str(record["id"])
        conn_id = str(record["conn"])
        text = record["text"]
        if not isinstance(text, str):
            raise ProxyError("data.text 必须是字符串")
        req = self._request(request_id)
        attempt = self._find_data_attempt(req, conn_id, record.get("stream_id"))
        if attempt is None:
            raise NotFound(f"请求 {request_id} 在连接 {conn_id} 上没有可追加数据的流")
        byte_count = len(text.encode("utf-8"))
        chunk = {
            "at": self.state["now"],
            "conn": conn_id,
            "attempt": attempt["attempt"],
            "stream_id": attempt.get("stream_id"),
            "text": text,
            "bytes": byte_count,
        }
        req.setdefault("client_chunks", []).append(chunk)
        attempt["delivered_text"] += text
        attempt["delivered_bytes"] = attempt.get("delivered_bytes", 0) + byte_count
        if attempt.get("state") in {"sent", "reserved"}:
            attempt["state"] = "receiving"
        self._audit("data", request=request_id, conn=conn_id, bytes=byte_count)
        self.save()
        return {"chunk": chunk, "read": self.read(request_id, peek=True)}

    def _find_data_attempt(
        self, req: dict[str, Any], conn_id: str, stream_id: Any | None = None
    ) -> dict[str, Any] | None:
        if stream_id is not None:
            key = stream_key(conn_id, int(stream_id))
            loc = self.state["stream_index"].get(key)
            if loc and loc["request"] == req["id"]:
                return req["attempts"][loc["attempt"] - 1]
        current_no = req.get("current_attempt")
        if current_no is not None:
            current = req["attempts"][current_no - 1]
            if current.get("conn") == conn_id:
                return current
        for attempt in reversed(req.get("attempts", [])):
            # Data is a receipt/fact: even a later rejection classification
            # must not make an old connection's bytes uncorrelatable.
            if attempt.get("conn") == conn_id:
                return attempt
        return None

    def read(self, request_id: str, *, consume: bool = True, peek: bool = False) -> dict[str, Any]:
        req = self._request(request_id)
        cursor = int(req.get("read_cursor", 0))
        chunks = req.get("client_chunks", [])[cursor:]
        if consume and not peek:
            req["read_cursor"] = len(req.get("client_chunks", []))
            self.save()
        text = "".join(chunk["text"] for chunk in chunks)
        transcript = "".join(chunk["text"] for chunk in req.get("client_chunks", []))
        return {
            "request": request_id,
            "text": text,
            "bytes": len(text.encode("utf-8")),
            "chunks": chunks,
            "transcript": transcript,
            "transcript_bytes": len(transcript.encode("utf-8")),
            "cursor": req.get("read_cursor", 0) if consume and not peek else cursor,
        }

    # ------------------------------------------------------------------- drain
    def on_drain(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.apply_drain_boundary(record)

    def apply_drain_boundary(self, record: dict[str, Any]) -> dict[str, Any]:
        self._require(record, "conn", "last_accepted")
        conn_id = str(record["conn"])
        boundary = record["last_accepted"]
        if type(boundary) is not int or boundary < 0:
            raise ProxyError("last_accepted 必须是非负整数")
        conn = self._conn(conn_id)
        conn["last_accepted"] = boundary
        conn["drain_notified"] = True
        conn["accepting_new_streams"] = False
        conn["route_status"] = conn.get("route_status", "draining")
        result = {"conn": conn_id, "last_accepted": boundary, "accepted": [], "not_accepted": [], "unchanged": []}

        for loc in list(self.state["stream_index"].values()):
            req_id = loc["request"]
            attempt_no = loc["attempt"]
            req = self.state["requests"].get(req_id)
            if not req:
                continue
            attempt = req["attempts"][attempt_no - 1]
            if attempt.get("conn") != conn_id or attempt.get("stream_id") is None:
                continue
            sid = int(attempt["stream_id"])
            if sid <= boundary:
                attempt["acceptance"] = "accepted"
                attempt["accepted"] = True
                if attempt.get("state") in {"sent", "reserved", "receiving"}:
                    attempt["state"] = "accepted"
                result["accepted"].append(self._stream_ref(req, attempt))
            else:
                attempt["acceptance"] = "not_accepted"
                attempt["accepted"] = False
                if attempt.get("state") in {"finished", "canceled"}:
                    result["unchanged"].append(self._stream_ref(req, attempt))
                    continue
                attempt["state"] = "not_accepted"
                retry = self._requeue_after_known_rejection(req, attempt)
                item = self._stream_ref(req, attempt)
                item["retry"] = retry
                result["not_accepted"].append(item)

        self._audit("drain", conn=conn_id, last_accepted=boundary, result=result)
        result["pumped"] = self.pump()
        self.save()
        return result

    def _stream_ref(self, req: dict[str, Any], attempt: dict[str, Any]) -> dict[str, Any]:
        return {
            "request": req["id"],
            "origin": req.get("origin"),
            "mode": req.get("mode"),
            "attempt": attempt.get("attempt"),
            "conn": attempt.get("conn"),
            "stream_id": attempt.get("stream_id"),
            "state": attempt.get("state"),
            "acceptance": attempt.get("acceptance"),
            "delivered_bytes": attempt.get("delivered_bytes", 0),
        }

    def _requeue_after_known_rejection(
        self, req: dict[str, Any], old_attempt: dict[str, Any]
    ) -> dict[str, Any]:
        delivered = int(old_attempt.get("delivered_bytes", 0))
        old_attempt["retry_state"] = "queued"
        req["status"] = "queued"
        req["pending_retry"] = {
            "of_attempt": old_attempt.get("attempt"),
            "resume_from_byte": delivered,
            "safe": True,
        }
        if req["id"] not in self.state["queue"]:
            self.state["queue"].append(req["id"])
        if delivered:
            # The old response prefix must never be emitted to the client again.
            # A legal replacement attempt carries the byte offset and the read
            # path/dedup layer skips the already-delivered prefix.
            req["recovery_flags"] = sorted(set(req.get("recovery_flags", []) + ["byte_offset_required"]))
            return {"mode": "resume_at_byte", "resume_from_byte": delivered, "safe": True}
        return {"mode": "fresh", "resume_from_byte": 0, "safe": True}

    # ------------------------------------------------------------------ finish
    def on_finish(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.finish(
            str(record["id"]),
            conn_id=str(record["conn"]) if record.get("conn") is not None else None,
            stream_id=record.get("stream_id"),
        )

    def finish(
        self, request_id: str, *, conn_id: str | None = None, stream_id: Any | None = None
    ) -> dict[str, Any]:
        req = self._request(request_id)
        attempt = self._find_finish_attempt(req, conn_id, stream_id)
        if attempt is None:
            raise NotFound(f"请求 {request_id} 找不到可结束的流")
        if attempt.get("state") == "finished":
            return {"attempt": attempt, "idempotent": True}
        attempt["state"] = "finished"
        attempt["finished_at"] = self.state["now"]
        # A clean finish is itself proof that the upstream accepted the stream.
        attempt["acceptance"] = attempt.get("acceptance") or "accepted"
        attempt["accepted"] = True
        if req.get("current_attempt") == attempt.get("attempt"):
            req["status"] = "completed"
        if request_id in self.state["queue"]:
            self.state["queue"].remove(request_id)
        self._audit("finish", request=request_id, conn=attempt.get("conn"), stream_id=attempt.get("stream_id"))
        pumped = self.pump()
        self.save()
        return {"attempt": attempt, "request": self.inspect_request(request_id), "pumped": pumped}

    def _find_finish_attempt(
        self, req: dict[str, Any], conn_id: str | None, stream_id: Any | None
    ) -> dict[str, Any] | None:
        if stream_id is not None and conn_id is not None:
            loc = self.state["stream_index"].get(stream_key(conn_id, int(stream_id)))
            if loc and loc["request"] == req["id"]:
                return req["attempts"][loc["attempt"] - 1]
        if conn_id is not None:
            for attempt in reversed(req.get("attempts", [])):
                if attempt.get("conn") == conn_id and attempt.get("state") != "finished":
                    return attempt
        current_no = req.get("current_attempt")
        if current_no is not None:
            return req["attempts"][current_no - 1]
        return None

    # ------------------------------------------------------------------ closed
    def on_closed(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.close_connection(str(record["conn"]), reason=record.get("reason"))

    def close_connection(self, conn_id: str, *, reason: Any = None) -> dict[str, Any]:
        if conn_id not in self.state["conns"]:
            orphan = {
                "kind": "close_for_unknown_conn",
                "at": self.state["now"],
                "conn": conn_id,
                "reason": reason,
            }
            self.state["orphan_receipts"].append(orphan)
            self.save()
            return {"orphan": orphan}
        conn = self._conn(conn_id)
        if conn["status"] == "closed":
            return {"conn": self.inspect_conn(conn_id), "idempotent": True}
        conn["status"] = "closed"
        conn["closed_at"] = self.state["now"]
        conn["close_reason"] = reason
        conn["accepting_new_streams"] = False

        affected = []
        for req_id in self.state["request_order"]:
            req = self.state["requests"][req_id]
            for attempt in req.get("attempts", []):
                if attempt.get("conn") != conn_id:
                    continue
                if attempt.get("state") not in ACTIVE_ATTEMPT_STATES:
                    continue
                if attempt.get("acceptance") == "not_accepted":
                    attempt["state"] = "not_accepted"
                    retry = self._requeue_after_known_rejection(req, attempt)
                elif attempt.get("acceptance") == "accepted":
                    attempt["state"] = "interrupted"
                    req["status"] = "recovery_required"
                    req["recovery_flags"] = sorted(set(req.get("recovery_flags", []) + ["accepted_stream_interrupted"]))
                    retry = {"mode": "resume_required", "safe": False}
                else:
                    attempt["state"] = "uncertain"
                    req["status"] = "recovery_required"
                    req["recovery_flags"] = sorted(set(req.get("recovery_flags", []) + ["acceptance_unknown"]))
                    retry = {"mode": "manual_reconciliation", "safe": False}
                affected.append(self._stream_ref(req, attempt) | {"recovery": retry})

        self._rebalance_slots(conn["endpoint"])
        self._audit("closed", conn=conn_id, affected=affected)
        pumped = self.pump()
        self.save()
        return {"conn": self.inspect_conn(conn_id), "affected": affected, "pumped": pumped}

    # ----------------------------------------------------------------- restart
    def on_restart(self, record: dict[str, Any]) -> dict[str, Any]:
        return self.restart()

    def restart(self) -> dict[str, Any]:
        self.state["restart_count"] = int(self.state.get("restart_count", 0)) + 1
        restart_no = self.state["restart_count"]
        self.state.setdefault("audit", []).append(
            {"n": self._next_seq(), "at": self.state["now"], "action": "restart", "restart": restart_no}
        )
        self.save()
        # Simulate a fresh process: replace the live dict with the last
        # committed durable snapshot.  Simulated upstream conns are external
        # and therefore remain open; their state is recovered from storage.
        self.state = self.store.reload_after_restart()
        report = self.recovery_report()
        self.save()
        return {"restarted": True, "restart_count": restart_no, "recovery": report}

    # --------------------------------------------------------------- resolution
    def resolve_uncertain(
        self,
        request_id: str,
        decision: str,
        *,
        conn_id: str | None = None,
        stream_id: int | None = None,
        resume_from_byte: int | None = None,
    ) -> dict[str, Any]:
        req = self._request(request_id)
        attempt = self._find_finish_attempt(req, conn_id, stream_id)
        if attempt is None:
            raise NotFound(f"请求 {request_id} 没有可追查的流")
        if decision in {"accepted", "accept", "received"}:
            attempt["acceptance"] = "accepted"
            attempt["accepted"] = True
            attempt["state"] = "accepted" if attempt.get("state") == "uncertain" else attempt["state"]
            req["status"] = "active"
            req["recovery_flags"] = [f for f in req.get("recovery_flags", []) if f != "acceptance_unknown"]
            result = {"pinned_conn": attempt["conn"], "attempt": attempt}
        elif decision in {"not_accepted", "reject", "not_received"}:
            attempt["acceptance"] = "not_accepted"
            attempt["accepted"] = False
            attempt["state"] = "not_accepted"
            offset = resume_from_byte
            if offset is None:
                offset = int(attempt.get("delivered_bytes", 0))
            retry = self._requeue_after_known_rejection(req, attempt)
            if offset:
                retry["resume_from_byte"] = offset
            result = {"retry": retry, "attempt": attempt}
            self.pump()
        elif decision in {"resume", "resumed"}:
            offset = int(resume_from_byte if resume_from_byte is not None else attempt.get("delivered_bytes", 0))
            attempt["acceptance"] = "accepted"
            attempt["accepted"] = True
            attempt["resume_from_byte"] = offset
            attempt["state"] = "accepted"
            req["status"] = "active"
            result = {"pinned_conn": attempt["conn"], "resume_from_byte": offset}
        else:
            raise ProxyError("decision 必须是 accepted、not_accepted 或 resume")
        self._audit("resolve_uncertain", request=request_id, decision=decision)
        self.save()
        return result

    # --------------------------------------------------------------- inspection
    def on_inspect(self, record: dict[str, Any]) -> dict[str, Any]:
        if record.get("id") is not None:
            return self.inspect_request(str(record["id"]))
        if record.get("conn") is not None:
            return self.inspect_conn(str(record["conn"]))
        if record.get("endpoint") is not None:
            return self.inspect_endpoint(str(record["endpoint"]))
        return self.inspect_global()

    def inspect(self, selector: dict[str, Any] | str | None = None) -> dict[str, Any]:
        if isinstance(selector, str):
            return self.inspect_endpoint(selector)
        return self.on_inspect(selector or {})

    def inspect_request(self, request_id: str) -> dict[str, Any]:
        req = copy.deepcopy(self._request(request_id))
        total_bytes = sum(chunk.get("bytes", 0) for chunk in req.get("client_chunks", []))
        req["total_delivered_bytes"] = total_bytes
        req["unread_chunks"] = len(req.get("client_chunks", [])) - int(req.get("read_cursor", 0))
        current_no = req.get("current_attempt")
        req["current"] = req["attempts"][current_no - 1] if current_no else None
        if req["current"]:
            req["conn_id"] = req["current"].get("conn")
            req["conn"] = req["current"].get("conn")
            req["stream_id"] = req["current"].get("stream_id")
        req["diagnosis"] = self._diagnose_request(req)
        req["trace"] = self.trace_request(request_id)
        return req

    def _diagnose_request(self, req: dict[str, Any]) -> dict[str, Any]:
        route = self._current_route(req["endpoint"], req["protocol"])
        candidates = [c["id"] for c in self._candidate_conns(req)] if route else []
        opening_dials = []
        for dial in self.state["dials"].values():
            if dial.get("endpoint") != req["endpoint"] or dial.get("status") != "opening":
                continue
            compatibility = []
            if dial.get("protocol") != req["protocol"]:
                compatibility.append("protocol")
            if dial.get("origin") != req["origin"]:
                compatibility.append("origin")
            if route and dial.get("generation") != route.get("generation"):
                compatibility.append("generation")
            opening_dials.append({"dial": dial["id"], "slot": dial.get("slot"), "mismatches": compatibility})
        return {
            "current_route": route,
            "borrowable_connections": candidates,
            "blockers": self._queue_blockers(req),
            "opening_dials": opening_dials,
            "quota": self.quota_usage(req["endpoint"]),
        }

    def inspect_conn(self, conn_id: str) -> dict[str, Any]:
        conn = copy.deepcopy(self._conn(conn_id))
        users: list[dict[str, Any]] = []
        history: list[dict[str, Any]] = []
        for req_id in self.state["request_order"]:
            req = self.state["requests"][req_id]
            for attempt in req.get("attempts", []):
                if attempt.get("conn") != conn_id:
                    continue
                ref = self._stream_ref(req, attempt)
                ref["delivered_bytes"] = attempt.get("delivered_bytes", 0)
                if attempt.get("state") in ACTIVE_ATTEMPT_STATES:
                    users.append(ref)
                else:
                    history.append(ref)
        conn["users"] = users
        conn["stream_history"] = history
        conn["active_stream_count"] = self.active_stream_count(conn_id)
        conn["active_stream_ids"] = [u.get("stream_id") for u in users if u.get("stream_id") is not None]
        conn["stream_count"] = conn["active_stream_count"]
        conn["in_use"] = bool(users)
        max_streams = conn.get("max_streams")
        conn["available_stream_slots"] = None if max_streams is None else max(0, max_streams - conn["active_stream_count"])
        route = self._current_route(conn["endpoint"], conn["protocol"])
        conn["borrowable_for_new"] = (
            conn.get("status") == "open"
            and bool(conn.get("accepting_new_streams", True))
            and bool(route)
            and conn.get("generation") == route.get("generation")
            and (max_streams is None or conn["active_stream_count"] < max_streams)
        )
        conn["quota_usage"] = self.quota_usage(conn["endpoint"])
        return conn

    def inspect_endpoint(self, endpoint: str) -> dict[str, Any]:
        self._rebalance_slots(endpoint)
        all_connections = [
            self.inspect_conn(cid)
            for cid in self.state["conn_order"]
            if self.state["conns"][cid].get("endpoint") == endpoint
        ]
        connections = [c for c in all_connections if c.get("status") in COUNTED_CONN_STATUSES]
        closed_connections = [c for c in all_connections if c.get("status") == "closed"]
        routes = [r for r in self.state["routes"].values() if r.get("endpoint") == endpoint]
        generations = [g for g in self.state["generations"].values() if g.get("endpoint") == endpoint]
        dials = [
            copy.deepcopy(self.state["dials"][did])
            for did in self.state["dial_order"]
            if self.state["dials"][did].get("endpoint") == endpoint
        ]
        opening_dials = [d for d in dials if d.get("status") == "opening"]
        queue = []
        for req_id in self.state["queue"]:
            req = self.state["requests"].get(req_id)
            if not req or req.get("endpoint") != endpoint:
                continue
            item = {
                "id": req_id,
                "origin": req.get("origin"),
                "protocol": req.get("protocol"),
                "mode": req.get("mode"),
                "status": req.get("status"),
                "blockers": self._queue_blockers(req),
            }
            queue.append(item)
        return {
            "endpoint": endpoint,
            "time": self.state.get("now"),
            "quota": self.state["quotas"].get(endpoint),
            "usage": self.quota_usage(endpoint),
            "routes": routes,
            "generations": generations,
            "dials": dials,
            "opening_dials": opening_dials,
            # ``connections`` retains closed records for audit/recovery; use
            # ``active_connections`` when computing the live pool view.
            "connections": all_connections,
            "active_connections": connections,
            "open_connections": connections,
            "closed_connections": closed_connections,
            "queued": queue,
            "recovery": self.recovery_report(endpoint=endpoint),
        }

    def _queue_blockers(self, req: dict[str, Any]) -> list[str]:
        route = self._current_route(req["endpoint"], req["protocol"])
        if not route:
            return ["没有当前路由"]
        open_matches = []
        for cid in self.state["conn_order"]:
            conn = self.state["conns"][cid]
            reasons = self._borrow_blockers(req, conn, route=route)
            if not reasons:
                open_matches.append(cid)
        if open_matches:
            return []
        # Provide the most relevant concrete reasons from same endpoint conns.
        blockers: list[str] = []
        same_endpoint = [c for c in self.state["conns"].values() if c.get("endpoint") == req["endpoint"]]
        if not same_endpoint and not any(d["endpoint"] == req["endpoint"] and d["status"] == "opening" for d in self.state["dials"].values()):
            try:
                self._allocate_slot(req["endpoint"], replacement=self._replacement_allowed(req["endpoint"], route["generation"], req["protocol"]))
                blockers.append("没有已连接实例；可建新连接")
            except QuotaExceeded as exc:
                blockers.append(exc.report.get("scheduling_reason", "quota_exceeded"))
        for conn in same_endpoint:
            reasons = self._borrow_blockers(req, conn, route=route)
            if reasons:
                blockers.append(f"{conn['id']}: " + "; ".join(reasons))
        opening = [
            d["id"]
            for d in self.state["dials"].values()
            if d.get("endpoint") == req["endpoint"] and d.get("status") == "opening"
        ]
        if opening:
            blockers.append("建连中：" + ",".join(opening))
        return blockers

    def inspect_global(self) -> dict[str, Any]:
        endpoints = sorted(set(self.state["quotas"]) | {r["endpoint"] for r in self.state["routes"].values()} | {c["endpoint"] for c in self.state["conns"].values()})
        return {
            "time": self.state.get("now"),
            "restart_count": self.state.get("restart_count", 0),
            "state_path": str(self.store.path) if self.store.path else None,
            "endpoints": {name: self.inspect_endpoint(name) for name in endpoints},
            "requests": {rid: self.inspect_request(rid) for rid in self.state["request_order"]},
            "recovery": self.recovery_report(),
        }

    def trace_request(self, request_id: str) -> dict[str, Any]:
        req = self._request(request_id)
        dial_ids: set[str] = set()
        conn_ids: list[str] = []
        for attempt in req.get("attempts", []):
            cid = attempt.get("conn")
            if cid and cid not in conn_ids:
                conn_ids.append(cid)
            conn = self.state["conns"].get(cid)
            if conn and conn.get("dial_id"):
                dial_ids.add(conn["dial_id"])
        dials = [copy.deepcopy(self.state["dials"][d]) for d in self.state["dial_order"] if d in dial_ids]
        conns = [self.inspect_conn(cid) for cid in conn_ids if cid in self.state["conns"]]
        return {
            "request_id": request_id,
            "dials": dials,
            "connections": conns,
            "attempts": copy.deepcopy(req.get("attempts", [])),
            "client_chunks": copy.deepcopy(req.get("client_chunks", [])),
            "orphan_receipts": copy.deepcopy(self.state.get("orphan_receipts", [])),
        }

    def recover(self, *, endpoint: str | None = None, request_id: str | None = None) -> dict[str, Any]:
        if request_id is not None:
            return self.trace_request(request_id)
        return self.recovery_report(endpoint=endpoint)

    def recovery_report(self, *, endpoint: str | None = None) -> dict[str, Any]:
        uncertain: list[dict[str, Any]] = []
        retryable: list[dict[str, Any]] = []
        accepted_live: list[dict[str, Any]] = []
        byte_guarded: list[dict[str, Any]] = []
        late_dials: list[dict[str, Any]] = []

        for dial in self.state["dials"].values():
            if endpoint and dial.get("endpoint") != endpoint:
                continue
            if dial.get("late_for_canceled_request") or dial.get("late_after_route_update"):
                late_dials.append(
                    {
                        "dial": dial["id"],
                        "conn": dial.get("conn_id"),
                        "slot": dial.get("slot"),
                        "status": dial.get("status"),
                        "late_for_canceled_request": dial.get("late_for_canceled_request"),
                        "late_after_route_update": dial.get("late_after_route_update"),
                        "borrowable_for_same_selector": self._dial_conn_borrowable(dial),
                    }
                )

        for req_id in self.state["request_order"]:
            req = self.state["requests"][req_id]
            if endpoint and req.get("endpoint") != endpoint:
                continue
            for attempt in req.get("attempts", []):
                ref = self._stream_ref(req, attempt)
                if attempt.get("delivered_bytes"):
                    ref["resume_from_byte"] = attempt.get("resume_from_byte", attempt.get("delivered_bytes", 0))
                    if attempt.get("state") not in {"finished", "canceled"}:
                        byte_guarded.append(ref)
                if attempt.get("state") == "uncertain" or (
                    attempt.get("acceptance") is None
                    and attempt.get("state") in {"sent", "receiving"}
                    and self._attempt_needs_recovery_attention(attempt)
                ):
                    uncertain.append(ref)
                if attempt.get("acceptance") == "not_accepted" and req_id in self.state["queue"]:
                    retryable.append(ref)
                if attempt.get("acceptance") == "accepted" and attempt.get("state") in ACTIVE_ATTEMPT_STATES:
                    accepted_live.append(ref)

        orphans = [
            item
            for item in self.state.get("orphan_receipts", [])
            if not endpoint or endpoint in json.dumps(item, ensure_ascii=False)
        ]
        return {
            "restart_count": self.state.get("restart_count", 0),
            "state_path": str(self.store.path) if self.store.path else None,
            "late_dials": late_dials,
            "uncertain_streams": uncertain,
            "safe_retryable_streams": retryable,
            "accepted_live_streams": accepted_live,
            "byte_guarded_streams": byte_guarded,
            "orphan_receipts": orphans,
            "needs_attention": bool(uncertain or orphans),
        }

    def _attempt_needs_recovery_attention(self, attempt: dict[str, Any]) -> bool:
        conn = self.state["conns"].get(attempt.get("conn"))
        if not conn:
            return True
        return bool(conn.get("drain_notified") or conn.get("status") == "closed" or conn.get("route_status") == "draining")

    def _dial_conn_borrowable(self, dial: dict[str, Any]) -> bool:
        conn_id = dial.get("conn_id")
        if not conn_id or conn_id not in self.state["conns"]:
            return False
        conn = self.state["conns"][conn_id]
        route = self._current_route(conn["endpoint"], conn["protocol"])
        return bool(
            conn.get("status") == "open"
            and conn.get("accepting_new_streams")
            and route
            and conn.get("generation") == route.get("generation")
        )


# Concise verb aliases for interactive and test use.
TrafficProxy.request = TrafficProxy.submit_request
TrafficProxy.quota = TrafficProxy.configure_quota
TrafficProxy.route = TrafficProxy.publish_route
TrafficProxy.publish = TrafficProxy.publish_route
TrafficProxy.update_route = TrafficProxy.publish_route
TrafficProxy.retire_route = TrafficProxy.retire
TrafficProxy.connected = TrafficProxy.confirm_connected
TrafficProxy.sent = TrafficProxy.record_sent
TrafficProxy.data = TrafficProxy.supply_data
TrafficProxy.drain = TrafficProxy.apply_drain_boundary
TrafficProxy.close = TrafficProxy.close_connection
TrafficProxy.borrow_connection = TrafficProxy.borrow
TrafficProxy.read_stream = TrafficProxy.read
TrafficProxy.finish_stream = TrafficProxy.finish
TrafficProxy.recover_state = TrafficProxy.recover


def _dial_verb(self: TrafficProxy, *args: Any, enforce_quota: bool = True, **kwargs: Any) -> dict[str, Any]:
    """Flexible ``proxy.dial({...})`` / ``proxy.dial("d1", origin=...)`` entry."""
    if args and isinstance(args[0], dict):
        record = dict(args[0])
    elif "record" in kwargs and isinstance(kwargs["record"], dict):
        record = dict(kwargs.pop("record"))
    else:
        record = dict(kwargs)
        if args:
            record["id"] = args[0]
    return self.record_dial(record, enforce_quota=enforce_quota)


TrafficProxy.dial = _dial_verb


# Convenient functional alias used by some scripts/tests.
Proxy = TrafficProxy


def replay_file(path: str | Path, state_path: str | Path | None = None) -> TrafficProxy:
    """Replay a JSONL drill and return the proxy for assertions/inspection."""
    proxy = TrafficProxy(state_path)
    proxy.replay_jsonl(path)
    return proxy
