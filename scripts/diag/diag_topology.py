"""WP0 Diagnostic 1: Topology connectivity, degree histogram, TTL=6 reach, seed independence."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import networkx as nx

from omegaplus.core.rng import RNGManager
from omegaplus.core.types import OpType
from omegaplus.gossip.topology import build_topology


def _bfs_reach(adj: dict[int, list[int]], start: int, ttl: int) -> int:
    seen = {start}
    frontier = [start]
    for _ in range(ttl):
        nxt: list[int] = []
        for u in frontier:
            for v in adj[u]:
                if v not in seen:
                    seen.add(v)
                    nxt.append(v)
        frontier = nxt
        if not frontier:
            break
    return len(seen)


def run_diag(*, tiny: bool = False) -> str:
    ns = [5, 10] if tiny else [2, 3, 5, 9, 10, 17, 20, 33, 64]
    ks = [2, 3] if tiny else [2, 3, 4, 6]
    seeds = list(range(2 if tiny else 10))
    ttl = 6

    lines = [
        f"## diag_topology ({'tiny' if tiny else 'full'}, {datetime.now(timezone.utc).isoformat()})",
        "",
        "| n | k | n*k parity | components | diameter | min_reach@ttl=6 | deg_hist (seed0) | seed_independent_edges |",
        "|---|---|---|---|---|---|---|---|",
    ]
    odd_issues = 0
    seed_indep_count = 0

    for n in ns:
        k_list = [1] if n == 2 else [k for k in ks if k < n]
        for k in k_list:
            edge_sets: list[frozenset[tuple[int, int]]] = []
            comps_list: list[int] = []
            diams: list[int] = []
            min_reaches: list[int] = []
            deg_hist_0: dict[int, int] = {}

            for idx, seed in enumerate(seeds):
                rng = RNGManager(seed).stream(OpType.GOSSIP_NEIGHBORS)
                adj = build_topology(n, "random_regular", k=k, rng=rng)
                g = nx.Graph()
                g.add_nodes_from(range(n))
                for u, nbrs in adj.items():
                    for v in nbrs:
                        g.add_edge(u, v)
                edge_sets.append(frozenset(tuple(sorted(e)) for e in g.edges()))
                n_comp = nx.number_connected_components(g)
                comps_list.append(n_comp)
                diams.append(nx.diameter(g) if n_comp == 1 else -1)
                min_reaches.append(min(_bfs_reach(adj, u, ttl) for u in range(n)))
                if idx == 0:
                    deg_hist_0 = dict(sorted(Counter(dict(g.degree()).values()).items()))

            seed_indep = len(set(edge_sets)) == 1 and n > max(ks) + 1
            if seed_indep:
                seed_indep_count += 1
            if max(comps_list) > 1 or min(min_reaches) < n:
                odd_issues += 1
            parity = "odd" if (n * k) % 2 == 1 else "even"
            lines.append(
                f"| {n} | {k} | {parity} | {max(comps_list)} | {max(diams)} | "
                f"{min(min_reaches)}/{n} | `{deg_hist_0}` | {seed_indep} |"
            )

    lines.extend(
        [
            "",
            f"- Summary: configs_with_incomplete_reach_or_components={odd_issues}, seed_independent_configs={seed_indep_count}",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="WP0 topology diagnostic")
    parser.add_argument("--tiny", action="store_true", help="Run tiny <5s smoke diagnostic")
    parser.add_argument("--out", default="docs/DIAG_A1.md", help="Markdown file to append output to")
    args = parser.parse_args()

    report = run_diag(tiny=args.tiny)
    print(report)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("a", encoding="utf-8") as handle:
        handle.write(report + "\n")


if __name__ == "__main__":
    main()
