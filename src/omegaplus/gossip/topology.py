"""Connected scheduler overlay topologies for Gossip dissemination (PLAN §7.6, A1 WP1)."""

from __future__ import annotations

from typing import Literal

import networkx as nx
import numpy as np


def _ring_plus_matchings(n_schedulers: int, deg: int, rng: np.random.Generator) -> nx.Graph:
    """Fallback connected graph: cycle plus up to `deg - 2` random matchings."""
    graph = nx.cycle_graph(n_schedulers)
    for _ in range(max(0, deg - 2)):
        eligible = nx.Graph()
        eligible.add_nodes_from(range(n_schedulers))
        degs = dict(graph.degree())
        for u in range(n_schedulers):
            du = degs[u]
            if du >= deg:
                continue
            for v in range(u + 1, n_schedulers):
                dv = degs[v]
                if dv >= deg or graph.has_edge(u, v):
                    continue
                # Prioritize nodes furthest below `deg` so odd-n shortfalls hit at most one node.
                priority = float((deg - du) + (deg - dv))
                eligible.add_edge(u, v, weight=2.0 * priority + float(rng.random()))
        if eligible.number_of_edges() == 0:
            break
        matching = nx.max_weight_matching(eligible, maxcardinality=True)
        if not matching:
            break
        graph.add_edges_from(matching)
    return graph


def build_topology(
    n_schedulers: int,
    kind: Literal["random_regular", "ring", "complete"] = "random_regular",
    *,
    k: int = 3,
    rng: np.random.Generator | None = None,
) -> dict[int, list[int]]:
    """Build an undirected, connected, simple adjacency map over `0..n_schedulers-1`."""
    if n_schedulers <= 0:
        raise ValueError(f"n_schedulers must be > 0, got {n_schedulers}")
    if n_schedulers == 1:
        return {0: []}
    if n_schedulers == 2:
        return {0: [1], 1: [0]}

    if kind == "complete":
        graph = nx.complete_graph(n_schedulers)
    elif kind == "ring":
        graph = nx.cycle_graph(n_schedulers)
    elif kind == "random_regular":
        deg = min(max(k, 2), n_schedulers - 1)
        gen = rng if rng is not None else np.random.default_rng(0)
        if deg >= n_schedulers - 1:
            graph = nx.complete_graph(n_schedulers)
        else:
            graph = None
            if (n_schedulers * deg) % 2 == 0:
                for _ in range(50):
                    seed_val = int(gen.integers(0, 2**31 - 1))
                    cand = nx.random_regular_graph(deg, n_schedulers, seed=seed_val)
                    if nx.is_connected(cand):
                        graph = cand
                        break
            if graph is None:
                graph = _ring_plus_matchings(n_schedulers, deg, gen)
    else:
        raise ValueError(f"Unsupported topology kind: {kind!r}")

    assert nx.is_connected(graph), "Scheduler gossip topology must be connected"
    assert nx.number_of_selfloops(graph) == 0, "Scheduler gossip topology must be simple"
    return {node: sorted(int(nbr) for nbr in graph.neighbors(node)) for node in range(n_schedulers)}


def topology_diameter(adjacency: dict[int, list[int]]) -> int:
    """Compute exact graph diameter (0 for single scheduler)."""
    if len(adjacency) <= 1:
        return 0
    graph = nx.Graph()
    for u, nbrs in adjacency.items():
        graph.add_node(u)
        for v in nbrs:
            graph.add_edge(u, v)
    return int(nx.diameter(graph))
