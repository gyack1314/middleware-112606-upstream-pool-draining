"""Behavioral tests for routing drain, connection borrowing and recovery."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from traffic_proxy import IllegalBorrow, Proxy, QuotaExceeded, RecoveryRequired
from traffic_proxy.simulation import SimulationHarness


ROOT = Path(__file__).parent


def feed(proxy: Proxy, rows: list[dict]) -> None:
    for row in rows:
        proxy.handle(row)


def record(kind: str, payload: dict | None = None, at: int = 0) -> dict:
    return {"at": at, "kind": kind, "record": payload or {}}


class ExampleReplayTests(unittest.TestCase):
    def test_retiring_pool_keeps_accepted_stream_and_reroutes_known_rejection(self):
        proxy = Proxy()
        scenario = ROOT / "examples" / "retiring-pool-with-live-stream.jsonl"
        inspects = []
        for line in scenario.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            result = proxy.handle(row)
            if row["kind"] == "inspect":
                inspects.append(result)

        after_restart = inspects[0]
        conns = {c["id"]: c for c in after_restart["connections"]}
        self.assertEqual([u["request"] for u in conns["old"]["users"]], ["long"])
        self.assertEqual(conns["old"]["users"][0]["acceptance"], "accepted")
        self.assertFalse(conns["old"]["borrowable_for_new"])
        self.assertEqual([u["request"] for u in conns["new"]["users"]], ["short"])
        self.assertEqual(conns["new"]["users"][0]["stream_id"], 1)
        self.assertEqual(conns["new"]["slot"], "surge")
        self.assertEqual(after_restart["usage"]["total_used"], 2)

        long_req = proxy.inspect_request("long")
        self.assertEqual(long_req["attempts"][0]["delivered_text"], "prefix")
        read = proxy.read("long")
        self.assertEqual(read["text"], "prefix")

        # Restart retained dial/stream correlations and did not close conns.
        self.assertEqual(after_restart["recovery"]["restart_count"], 1)
        self.assertEqual(conns["old"]["status"], "open")
        proxy.finish("long", conn_id="old")
        proxy.close_connection("old")
        endpoint = proxy.inspect_endpoint("trainer")
        self.assertEqual(endpoint["usage"]["normal_used"], 1)
        self.assertEqual(endpoint["usage"]["surge_used"], 0)
        # The surviving replacement is reclassified onto the freed normal slot.
        self.assertEqual(endpoint["connections"][1]["slot"], "normal")

    def test_late_dial_cannot_serve_canceled_or_isolated_caller(self):
        proxy = Proxy()
        scenario = ROOT / "examples" / "late-dial-cancelled-and-isolated.jsonl"
        west_report = None
        west_endpoint_at_inspect = None
        for line in scenario.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            result = proxy.handle(row)
            if row["kind"] == "inspect" and row["record"].get("id") == "west":
                west_report = result
                west_endpoint_at_inspect = proxy.inspect_endpoint("trainer")

        self.assertEqual(west_report["status"], "queued")
        self.assertEqual(west_report["attempts"], [])
        west_queue = next(q for q in west_endpoint_at_inspect["queued"] if q["id"] == "west")
        self.assertTrue(any("隔离域" in b for b in west_queue["blockers"]))
        endpoint = proxy.inspect_endpoint("trainer")
        east_conn = next(c for c in endpoint["connections"] if c["id"] == "east-conn")
        self.assertEqual(east_conn["origin"], "east")
        self.assertEqual(east_conn["users"], [])
        self.assertEqual(endpoint["usage"]["normal_used"], 1)

        proxy.close_connection("east-conn")
        # The supplied drill then publishes d2/west after the slot is free.
        self.assertIn("d2", proxy.state["dials"])
        self.assertEqual(proxy.state["dials"]["d2"]["slot"], "normal")
        west_final = proxy.inspect_request("west")
        self.assertEqual(west_final["attempts"][-1]["conn"], "west-conn")
        self.assertEqual(west_final["attempts"][-1]["stream_id"], 1)

    def test_reader_examples_still_valid(self):
        # Keep the supplied reader contract green from the new test module too.
        from scenario_reader import iter_messages

        known = set(json.loads((ROOT / "examples" / "message_types.json").read_text()))
        for path in (ROOT / "examples").glob("*.jsonl"):
            self.assertTrue(list(iter_messages(path, known)))


class BorrowIsolationTests(unittest.TestCase):
    def setUp(self):
        self.proxy = Proxy()
        self.proxy.configure_quota({"endpoint": "ep", "normal": 2, "surge": 1})
        self.proxy.publish_route(
            {"endpoint": "ep", "rev": 1, "generation": "g1", "protocol": "h2", "max_streams": 2}
        )
        self.proxy.initiate_dial("d1", origin="west", endpoint="ep", generation="g1", protocol="h2")
        self.proxy.confirm_connected({"dial": "d1", "conn": "c1"})

    def _request(self, rid="r1", **over):
        rec = {"id": rid, "origin": "west", "endpoint": "ep", "protocol": "h2", "mode": "short"}
        rec.update(over)
        self.proxy.submit_request(rec)
        return self.proxy._request(rid)

    def test_reuses_matching_connection(self):
        self._request()
        result = self.proxy.borrow("r1")
        self.assertEqual(result["lease"]["conn"], "c1")

    def test_origin_protocol_generation_mismatch_is_illegal(self):
        self._request("east-req", origin="east")
        with self.assertRaises(IllegalBorrow):
            self.proxy.borrow("east-req", "c1")

        self._request("grpc-req", protocol="grpc")
        with self.assertRaises(IllegalBorrow):
            self.proxy.borrow("grpc-req", "c1")

        self.proxy.publish_route(
            {"endpoint": "ep", "rev": 2, "generation": "g2", "protocol": "h2", "max_streams": 2, "draining": "g1"}
        )
        self._request("new-req")
        with self.assertRaises(IllegalBorrow):
            self.proxy.borrow("new-req", "c1")

    def test_stream_capacity_is_enforced(self):
        self._request("r1")
        self._request("r2")
        self.proxy.borrow("r1")
        self.proxy.borrow("r2")
        self._request("r3")
        with self.assertRaises(IllegalBorrow):
            self.proxy.borrow("r3", "c1")
        self.proxy.finish("r1", conn_id="c1")
        lease = self.proxy.borrow("r3")["lease"]
        self.assertEqual(lease["conn"], "c1")


class QuotaAndDrainTests(unittest.TestCase):
    def test_pending_dial_counts_and_surge_allows_replacement_only(self):
        proxy = Proxy()
        proxy.configure_quota({"endpoint": "ep", "normal": 1, "surge": 1})
        proxy.publish_route({"endpoint": "ep", "rev": 1, "generation": "g1", "protocol": "h2", "max_streams": 5})
        proxy.initiate_dial("old-dial", origin="o", endpoint="ep", generation="g1", protocol="h2")
        usage = proxy.quota_usage("ep")
        self.assertEqual(usage["normal_used"], 1)
        with self.assertRaises(QuotaExceeded):
            proxy.initiate_dial("extra", origin="o", endpoint="ep", generation="g1", protocol="h2")

        proxy.confirm_connected({"dial": "old-dial", "conn": "old"})
        proxy.publish_route(
            {"endpoint": "ep", "rev": 2, "generation": "g2", "protocol": "h2", "max_streams": 5, "draining": "g1"}
        )
        new_dial = proxy.initiate_dial("new-dial", origin="o", endpoint="ep", generation="g2", protocol="h2")
        self.assertEqual(new_dial["dial"]["slot"], "surge")
        with self.assertRaises(QuotaExceeded) as ctx:
            proxy.initiate_dial("new-extra", origin="o", endpoint="ep", generation="g2", protocol="h2")
        self.assertEqual(ctx.exception.report["scheduling_reason"], "surge_exhausted")

        # Old conn is still open and counted; queueing must not close it.
        proxy.submit_request({"id": "queued", "origin": "o", "endpoint": "ep", "protocol": "h2"})
        report = proxy.inspect_endpoint("ep")
        self.assertTrue(report["queued"])
        self.assertEqual(proxy.inspect_conn("old")["status"], "open")

    def test_closing_old_connection_frees_slot(self):
        proxy = Proxy()
        proxy.configure_quota({"endpoint": "ep", "normal": 1, "surge": 0})
        proxy.publish_route({"endpoint": "ep", "rev": 1, "generation": "g1", "protocol": "h2", "max_streams": 1})
        proxy.initiate_dial("d", origin="o", endpoint="ep", generation="g1", protocol="h2")
        proxy.confirm_connected({"dial": "d", "conn": "c"})
        proxy.close_connection("c")
        dial = proxy.initiate_dial("d2", origin="o", endpoint="ep", generation="g1", protocol="h2")
        self.assertEqual(dial["dial"]["slot"], "normal")


class RecoveryTests(unittest.TestCase):
    def _stream_with_prefix(self, proxy: Proxy, rid="r1"):
        proxy.configure_quota({"endpoint": "ep", "normal": 2, "surge": 1})
        proxy.publish_route({"endpoint": "ep", "rev": 1, "generation": "g1", "protocol": "h2", "max_streams": 5})
        proxy.initiate_dial("d1", origin="o", endpoint="ep", generation="g1", protocol="h2")
        proxy.confirm_connected({"dial": "d1", "conn": "old"})
        proxy.submit_request({"id": rid, "origin": "o", "endpoint": "ep", "protocol": "h2", "mode": "stream"})
        proxy.borrow(rid)
        proxy.record_sent({"id": rid, "conn": "old", "stream_id": 1})
        proxy.supply_data({"id": rid, "conn": "old", "text": "abc"})

    def test_uncertain_receipt_is_isolated_until_resolution(self):
        proxy = Proxy()
        self._stream_with_prefix(proxy)
        proxy.publish_route(
            {"endpoint": "ep", "rev": 2, "generation": "g2", "protocol": "h2", "max_streams": 5, "draining": "g1"}
        )
        proxy.initiate_dial("d2", origin="o", endpoint="ep", generation="g2", protocol="h2")
        proxy.confirm_connected({"dial": "d2", "conn": "new"})

        report = proxy.recovery_report(endpoint="ep")
        self.assertEqual([s["request"] for s in report["uncertain_streams"]], ["r1"])
        with self.assertRaises(RecoveryRequired):
            proxy.borrow("r1", "new")

        proxy.resolve_uncertain("r1", "not_accepted")
        lease = proxy.borrow("r1", "new")["lease"]
        self.assertEqual(lease["retry_of"], 1)
        self.assertEqual(lease["resume_from_byte"], 3)
        self.assertEqual(proxy.read("r1", peek=True)["transcript"], "abc")

    def test_drain_boundary_resolves_known_rejection_without_manual_step(self):
        proxy = Proxy()
        self._stream_with_prefix(proxy)
        # This contradictory-but-recorded case still carries the byte offset.
        proxy.apply_drain_boundary({"conn": "old", "last_accepted": 0})
        proxy.publish_route(
            {"endpoint": "ep", "rev": 2, "generation": "g2", "protocol": "h2", "max_streams": 5, "draining": "g1"}
        )
        proxy.initiate_dial("d2", origin="o", endpoint="ep", generation="g2", protocol="h2")
        proxy.confirm_connected({"dial": "d2", "conn": "new"})
        lease = proxy.borrow("r1")["lease"]
        self.assertEqual(lease["conn"], "new")
        self.assertEqual(lease["resume_from_byte"], 3)

    def test_restart_with_file_retains_late_dial_correlation(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "proxy-state.json"
            proxy = Proxy(path)
            proxy.configure_quota({"endpoint": "ep", "normal": 1, "surge": 0})
            proxy.publish_route({"endpoint": "ep", "rev": 1, "generation": "g1", "protocol": "h2", "max_streams": 2})
            proxy.submit_request({"id": "r1", "origin": "o", "endpoint": "ep", "protocol": "h2"})
            proxy.initiate_dial("late", origin="o", endpoint="ep", generation="g1", protocol="h2")
            proxy.cancel("r1")
            proxy.restart()

            reopened = Proxy(path)
            result = reopened.confirm_connected({"dial": "late", "conn": "late-conn"})
            self.assertIn("conn", result)
            conn = reopened.inspect_conn("late-conn")
            self.assertEqual(conn["late_for_canceled_request"], "r1")
            self.assertEqual(conn["users"], [])
            # A later compatible caller can legally borrow the late conn.
            reopened.submit_request({"id": "r2", "origin": "o", "endpoint": "ep", "protocol": "h2"})
            self.assertEqual(reopened.borrow("r2")["lease"]["conn"], "late-conn")


class SimulationHarnessTests(unittest.TestCase):
    def test_harness_call_retire_drain_finish_flow(self):
        harness = SimulationHarness()
        harness.quota("trainer", normal=1, surge=1)
        harness.route(
            endpoint="trainer", rev=1, generation="g1", protocol="h2", max_streams=3
        )
        called = harness.call(
            "long", origin="west", endpoint="trainer", mode="stream", payload="train"
        )
        self.assertIn("conn_id", called)
        harness.emit("long", called["conn_id"], "delta")
        harness.route(
            endpoint="trainer", rev=2, generation="g2", protocol="h2", max_streams=3, draining="g1"
        )
        report = harness.proxy.recovery_report(endpoint="trainer")
        self.assertTrue(report["uncertain_streams"])
        harness.drain(called["conn_id"], 1)
        harness.finish("long", called["conn_id"])
        harness.restart()
        # The simulated upstream object is external and survives proxy restart.
        self.assertTrue(harness.upstream.connection(called["conn_id"]).open)
        self.assertEqual(harness.proxy.inspect_conn(called["conn_id"])["status"], "open")
        result = harness.proxy.inspect_request("long")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(harness.proxy.read("long")["text"], "delta")


if __name__ == "__main__":
    unittest.main()
