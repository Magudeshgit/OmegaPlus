"""WP1 and WP2 tests: connected topology, seed variation, diameter/TTL reach, and interval-paced probes."""

from __future__ import annotations

import logging

import networkx as nx
import pytest

from omegaplus.core.cellstate import ChangeNotice
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import EventKind, OpType
from omegaplus.gossip.messages import Delta, GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.gossip.topology import build_topology, topology_diameter


def _to_nx(adj: dict[int, list[int]]) -> nx.Graph:
    g = nx.Graph()
    for u, nbrs in adj.items():
        g.add_node(u)
        for v in nbrs:
            g.add_edge(u, v)
    return g


@pytest.mark.parametrize("n", [2, 3, 5, 9, 10, 17, 20, 33])
@pytest.mark.parametrize("k", [2, 3, 4, 6])
def test_topology_grid_connected_simple_and_degrees(n: int, k: int) -> None:
    """Grid test over (n, k, seeds): connected, simple, degrees within [d-1, d]."""
    eff_k = min(max(k, 2), n - 1) if n > 1 else 0
    for seed in (0, 1, 2, 7):
        rng = RNGManager(seed).stream(OpType.GOSSIP_TOPOLOGY)
        adj = build_topology(n, "random_regular", k=k, rng=rng)
        g = _to_nx(adj)
        assert nx.is_connected(g)
        assert nx.number_of_selfloops(g) == 0
        degs = [d for _, d in g.degree()]
        if n <= 2:
            assert all(d == n - 1 for d in degs)
        else:
            assert all(eff_k - 1 <= d <= eff_k for d in degs), f"n={n}, k={k}, degs={degs}"
            if (n * eff_k) % 2 == 1:
                assert degs.count(eff_k - 1) <= 1


def test_topology_varies_by_seed() -> None:
    """Topology edges must vary with master_seed (no hardcoded constant seed)."""
    edge_sets = set()
    for seed in range(6):
        rng = RNGManager(seed).stream(OpType.GOSSIP_TOPOLOGY)
        adj = build_topology(17, "random_regular", k=3, rng=rng)
        edges = frozenset((min(u, v), max(u, v)) for u, nbrs in adj.items() for v in nbrs)
        edge_sets.add(edges)
    assert len(edge_sets) >= 3


def test_topology_diameter_and_ttl_warning(caplog: pytest.LogCaptureFixture) -> None:
    """Default auto_ttl=True raises effective_ttl=max(ttl,diameter); auto_ttl=False warns & truncates."""
    adj = build_topology(20, "ring", k=2)
    diam = topology_diameter(adj)
    assert diam == 10

    # Default auto_ttl=True: effective_ttl raised to diameter=10.
    eng_auto = EventEngine()
    rng_auto = RNGManager(5)
    cfg_auto = GossipConfig(enabled=True, topology="ring", k=2, fanout=2, ttl=3, interval=0.05, loss_prob=0.0)
    proto_auto = GossipProtocol(config=cfg_auto, engine=eng_auto, rng_mgr=rng_auto, n_schedulers=20)
    assert proto_auto.topology_diameter == 10
    assert proto_auto.effective_ttl == 10

    # Explicit auto_ttl=False: warns and caps hops at configured ttl=3.
    eng = EventEngine()
    rng = RNGManager(5)
    cfg = GossipConfig(enabled=True, topology="ring", k=2, fanout=2, ttl=3, auto_ttl=False, interval=0.05, loss_prob=0.0)
    with caplog.at_level(logging.WARNING, logger="omegaplus"):
        proto = GossipProtocol(config=cfg, engine=eng, rng_mgr=rng, n_schedulers=20)
    assert proto.topology_diameter == 10
    assert proto.effective_ttl == 3
    assert any("diameter (10) exceeds gossip ttl (3)" in rec.message.lower() for rec in caplog.records)

    pid = proto.send_probe(0)
    eng.run(until=2.0)
    # In a ring with ttl=3, at most 1 + 2*3 = 7 nodes are within 3 hops of node 0.
    assert len(proto.probe_reaches[pid]) <= 7


def test_probes_ride_interval_send_boundary_like_deltas() -> None:
    """WP2: Probes queue in outbox and wait for the next gossip_interval send boundary."""
    eng = EventEngine()
    rng = RNGManager(10)
    cfg = GossipConfig(
        enabled=True,
        topology="complete",
        fanout=2,
        interval=0.1,
        ttl=6,
        latency_median=0.002,
        latency_sigma=0.0,
        loss_prob=0.0,
    )
    proto = GossipProtocol(config=cfg, engine=eng, rng_mgr=rng, n_schedulers=4)

    class _Dummy:
        def __init__(self, sid: int) -> None:
            self.scheduler_id = sid

        def on_gossip_deltas(self, deltas: tuple[Delta, ...], now: float) -> int:
            for d in deltas:
                proto.record_sample_delivery(d.sample_id, self.scheduler_id, now, True)
            return len(deltas)

    for s in range(4):
        proto.register_receiver(_Dummy(s))

    proto.collect_lifecycle_samples = True
    proto.emit_commit_deltas(0, [ChangeNotice(machine=1, seq=1, free_cpu=8.0, free_mem=32.0, time=0.02)], [], 0.02)
    pid = proto.send_probe(0)
    eng.run(until=0.09)
    # Before the 0.1s interval boundary, no peer has received the probe!
    assert len(proto.probe_reaches[pid]) == 1

    eng.run(until=0.2)
    # After 0.1s + 0.002s latency, peers reached at ~0.102s (elapsed ~0.082s from t=0.02? probe created at t=0 -> 0.102s).
    non_origin = [dt for sid, dt in proto.probe_reaches[pid].items() if sid != 0]
    assert len(non_origin) >= 2
    assert all(dt >= 0.101 for dt in non_origin)
