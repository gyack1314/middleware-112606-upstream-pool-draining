"""Long-connection traffic proxy with route draining and durable recovery."""

from .core import Proxy, TrafficProxy, replay_file
from .errors import (
    Conflict,
    IllegalBorrow,
    InvalidRecord,
    NotFound,
    ProxyError,
    QuotaExceeded,
    RecoveryRequired,
)
from .simulation import SimulationHarness, SimulatedEndpoint, SimulatedUpstream
from .store import StateStore

# Descriptive aliases for alternative test/import naming conventions.
ProxyServer = TrafficProxy
ProxyService = TrafficProxy
Engine = TrafficProxy
Simulation = SimulationHarness
run_scenario = replay_file

__all__ = [
    "Proxy",
    "TrafficProxy",
    "ProxyServer",
    "ProxyService",
    "Engine",
    "replay_file",
    "run_scenario",
    "StateStore",
    "SimulationHarness",
    "Simulation",
    "SimulatedEndpoint",
    "SimulatedUpstream",
    "ProxyError",
    "NotFound",
    "Conflict",
    "IllegalBorrow",
    "QuotaExceeded",
    "InvalidRecord",
    "RecoveryRequired",
]
