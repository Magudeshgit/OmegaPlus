"""Connected scheduler overlay topologies for Gossip dissemination (PLAN §7.6)."""

from __future__ import annotations

from typing import Literal

import networkx as nx
import numpy as np


def build_topology(
    n_schedulers: int,
    kind: Literal["random_regular", "ring", "complete"] = "random_regular",
    *,
    k: int = 3,
    rng: np.random.Generator | None = None,
) -> dict[int, list[int]]:
    """Build an undirected, connected adjacency map over scheduler IDs `0..n_schedulers-1`."""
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
        if (n_schedulers * deg) % 2 == 1:
            deg = max(2, deg - 1) if deg > 2 else min(n_schedulers - 1, deg + 1)
        if deg >= n_schedulers - 1:
            graph = nx.complete_graph(n_schedulers)
        else:
            gen = rng if rng is not None else np.random.default_rng(0)
            graph = None
            for _ in range(64):
                seed_val = int(gen.integers(0, 2**31 - 1))
                cand = nx.random_regular_graph(deg, n_schedulers, seed=seed_val)
                if nx.is_connected(cand):
                    graph = cand
                    break
            if graph is None:
                graph = nx.cycle_graph(n_schedulers)
    else:
        raise ValueError(f"Unsupported topology kind: {kind!r}")

    assert nx.is_connected(graph), "Scheduler gossip topology must be connected"
    return {node: sorted(int(nbr) for nbr in graph.neighbors(node)) for node in range(n_schedulers)}
