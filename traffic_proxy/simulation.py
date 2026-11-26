"""In-process simulated upstream endpoints.

No sockets or real HTTP/2 are used.  These objects model the pieces the proxy
cares about: physical connections, monotonically increasing stream IDs,
upstream acceptance boundaries and delivered response bytes.  The upstream
world is deliberately separate from :class:`TrafficProxy` state, so restarting
the proxy does not close its connections.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class FakeStream:
    stream_id: int
    request_id: str
    payload: str = ""
    resume_from_byte: int = 0
    accepted: bool | None = None
    finished: bool = False
    chunks: list[str] = field(default_factory=list)


class FakeConnection:
    def __init__(
        self,
        conn_id: str,
        *,
        origin: str,
        endpoint: str,
        generation: str,
        protocol: str,
        max_streams: int,
    ):
        self.conn_id = conn_id
        self.origin = origin
        self.endpoint = endpoint
        self.generation = generation
        self.protocol = protocol
        self.max_streams = max_streams
        self.open = True
        # HTTP/2-style client-initiated stream numbers are odd.  This also
        # reproduces drills using stream ids 1 then 3 on one connection.
        self._next_stream_id = 1
        self.streams: dict[int, FakeStream] = {}
        self.last_accepted: int | None = None

    @property
    def active_streams(self) -> list[FakeStream]:
        return [s for s in self.streams.values() if not s.finished]

    def send(self, request_id: str, payload: str = "", *, resume_from_byte: int = 0) -> FakeStream:
        if not self.open:
            raise RuntimeError(f"simulated connection {self.conn_id} is closed")
        if len(self.active_streams) >= self.max_streams:
            raise RuntimeError(f"simulated connection {self.conn_id} stream limit reached")
        sid = self._next_stream_id
        self._next_stream_id += 2
        stream = FakeStream(sid, request_id, payload, resume_from_byte)
        self.streams[sid] = stream
        return stream

    def emit(self, stream_id: int, text: str, on_data: Callable[[str, str, int, str], None] | None = None) -> None:
        stream = self.streams[stream_id]
        stream.chunks.append(text)
        if on_data:
            on_data(stream.request_id, self.conn_id, stream_id, text)

    def accept_through(self, last_accepted: int) -> list[int]:
        self.last_accepted = last_accepted
        accepted: list[int] = []
        for sid, stream in self.streams.items():
            if sid <= last_accepted:
                stream.accepted = True
                accepted.append(sid)
            else:
                stream.accepted = False
        return accepted

    def finish(self, stream_id: int) -> None:
        self.streams[stream_id].finished = True

    def close(self) -> None:
        self.open = False


class SimulatedEndpoint:
    def __init__(self, name: str):
        self.name = name
        self.connections: dict[str, FakeConnection] = {}
        self._conn_seq = itertools.count(1)

    def dial(
        self,
        *,
        origin: str,
        generation: str,
        protocol: str,
        max_streams: int,
        conn_id: str | None = None,
    ) -> FakeConnection:
        conn_id = conn_id or f"{self.name}-conn-{next(self._conn_seq)}"
        if conn_id in self.connections:
            raise ValueError(f"simulated conn {conn_id} already exists")
        conn = FakeConnection(
            conn_id,
            origin=origin,
            endpoint=self.name,
            generation=generation,
            protocol=protocol,
            max_streams=max_streams,
        )
        self.connections[conn_id] = conn
        return conn

    def get(self, conn_id: str) -> FakeConnection:
        return self.connections[conn_id]


class SimulatedUpstream:
    """Registry of fake endpoints; survives proxy restarts in one process."""

    def __init__(self) -> None:
        self.endpoints: dict[str, SimulatedEndpoint] = {}

    def endpoint(self, name: str) -> SimulatedEndpoint:
        if name not in self.endpoints:
            self.endpoints[name] = SimulatedEndpoint(name)
        return self.endpoints[name]

    def dial(self, selector: dict[str, Any], *, max_streams: int, conn_id: str | None = None) -> FakeConnection:
        return self.endpoint(selector["endpoint"]).dial(
            origin=selector["origin"],
            generation=selector["generation"],
            protocol=selector["protocol"],
            max_streams=max_streams,
            conn_id=conn_id,
        )

    def connection(self, conn_id: str) -> FakeConnection:
        for endpoint in self.endpoints.values():
            if conn_id in endpoint.connections:
                return endpoint.connections[conn_id]
        raise KeyError(conn_id)


class SimulationHarness:
    """Convenience end-to-end helper used by demos and smoke tests."""

    def __init__(self, state_path: str | None = None):
        from .core import TrafficProxy

        self.proxy = TrafficProxy(state_path)
        self.upstream = SimulatedUpstream()
        self._dial_to_conn: dict[str, FakeConnection] = {}

    def quota(self, endpoint: str, normal: int, surge: int) -> dict[str, Any]:
        return self.proxy.configure_quota(
            {"endpoint": endpoint, "normal": normal, "surge": surge}
        )

    def route(self, **record: Any) -> dict[str, Any]:
        return self.proxy.publish_route(record)

    def call(
        self,
        request_id: str,
        *,
        origin: str,
        endpoint: str,
        protocol: str = "h2",
        mode: str = "short",
        payload: str = "",
        conn_id: str | None = None,
        dial_id: str | None = None,
    ) -> dict[str, Any]:
        """Submit, establish a simulated conn if useful, borrow and send."""
        self.proxy.submit_request(
            {
                "id": request_id,
                "origin": origin,
                "endpoint": endpoint,
                "protocol": protocol,
                "mode": mode,
            }
        )
        route = self.proxy._current_route(endpoint, protocol)
        if route is None:
            raise RuntimeError("publish a route before making a simulated call")

        lease = None
        try:
            borrow = self.proxy.borrow(request_id)
            lease = borrow["lease"]
            conn = self.upstream.connection(lease["conn"])
        except Exception:
            dial_id = dial_id or f"dial-{request_id}"
            self.proxy.initiate_dial(
                dial_id,
                origin=origin,
                endpoint=endpoint,
                generation=route["generation"],
                protocol=protocol,
                request_id=request_id,
            )
            conn = self.upstream.dial(
                {
                    "origin": origin,
                    "endpoint": endpoint,
                    "generation": route["generation"],
                    "protocol": protocol,
                },
                max_streams=route["max_streams"],
                conn_id=conn_id,
            )
            self._dial_to_conn[dial_id] = conn
            self.proxy.confirm_connected({"dial": dial_id, "conn": conn.conn_id})
            borrow = self.proxy.borrow(request_id)
            lease = borrow["lease"]
            conn = self.upstream.connection(lease["conn"]) if False else conn

        stream = conn.send(request_id, payload, resume_from_byte=lease.get("resume_from_byte", 0))
        sent = self.proxy.record_sent(
            {"id": request_id, "conn": conn.conn_id, "stream_id": stream.stream_id}
        )
        return {"lease": lease, "fake_stream": stream, "sent": sent, "conn_id": conn.conn_id}

    def emit(self, request_id: str, conn_id: str, text: str) -> dict[str, Any]:
        result = self.proxy.supply_data({"id": request_id, "conn": conn_id, "text": text})
        try:
            fake_conn = self.upstream.connection(conn_id)
            loc = None
            for sid, stream in fake_conn.streams.items():
                if stream.request_id == request_id:
                    loc = sid
            if loc is not None:
                fake_conn.emit(loc, text)
        except KeyError:
            pass
        return result

    def drain(self, conn_id: str, last_accepted: int) -> dict[str, Any]:
        fake_conn = self.upstream.connection(conn_id)
        fake_conn.accept_through(last_accepted)
        return self.proxy.apply_drain_boundary(
            {"conn": conn_id, "last_accepted": last_accepted}
        )

    def finish(self, request_id: str, conn_id: str) -> dict[str, Any]:
        try:
            fake_conn = self.upstream.connection(conn_id)
            for stream in fake_conn.streams.values():
                if stream.request_id == request_id:
                    fake_conn.finish(stream.stream_id)
        except KeyError:
            pass
        return self.proxy.finish(request_id, conn_id=conn_id)

    def close(self, conn_id: str) -> dict[str, Any]:
        self.upstream.connection(conn_id).close()
        return self.proxy.close_connection(conn_id)

    def restart(self) -> dict[str, Any]:
        # The upstream registry is intentionally not replaced.
        return self.proxy.restart()
