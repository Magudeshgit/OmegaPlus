"""WP0 Diagnostic 2: Probe vs Delta per-hop delay and T50/T90 comparison."""

from __future__ import annotations

import argparse
import math
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import ConflictPolicy, EventKind, JobKind, OpType
from omegaplus.gossip.messages import GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import prefill_cell_state, schedule_job_arrivals
from omegaplus.schedulers.omega import OmegaScheduler
from omegaplus.workload.base import CellCapacity
from omegaplus.workload.profiles import load_cluster_profile
from omegaplus.workload.synthetic import SyntheticWorkload


def _quantile_reach_time(delays_by_sched: dict[int, float], n_schedulers: int, frac: float) -> float | None:
    target = max(1, int(math.ceil(frac * n_schedulers)))
    if len(delays_by_sched) < target:
        return None
    return sorted(delays_by_sched.values())[target - 1]


def run_diag(*, tiny: bool = False) -> str:
    n_batch = 19
    n_service = 1
    n_sched = n_batch + n_service
    n_machines = 100 if tiny else 1000
    sim_s = 30.0 if tiny else 180.0
    n_probes = 40 if tiny else 200

    eng = EventEngine()
    rng_mgr = RNGManager(42)
    prof = load_cluster_profile("b")
    cell = CellState(n_machines, prof.cpus_per_machine, prof.mem_per_machine)
    col = MetricsCollector()
    wl = SyntheticWorkload(prof, n_machines=n_machines, batch_lambda_scale=4.0, service_lambda_scale=1.0)
    init_tasks = wl.initial_tasks(CellCapacity(n_machines, prof.cpus_per_machine, prof.mem_per_machine), 0.60, rng_mgr.stream(OpType.WORKLOAD, sub_index=0))
    prefill_cell_state(cell, init_tasks, eng, rng_mgr.stream(OpType.PLACE_INITIAL, sub_index=0))

    g_cfg = GossipConfig(
        enabled=True,
        topology="random_regular",
        k=3,
        fanout=2,
        interval=0.1,
        ttl=6,
        latency_median=0.002,
        latency_sigma=0.5,
        conflict_policy=ConflictPolicy.NO_REACTION,
        delta_sample_rate=5 if tiny else 20,
    )
    proto = GossipProtocol(
        config=g_cfg,
        engine=eng,
        rng_mgr=rng_mgr,
        n_schedulers=n_sched,
        collect_lifecycle_samples=True,
    )
    batch_scheds = [
        OmegaScheduler(
            scheduler_id=i,
            name=f"batch-{i}",
            engine=eng,
            cell=cell,
            rng_mgr=rng_mgr,
            collector=col,
            gossip=proto,
            gossip_config=g_cfg,
        )
        for i in range(n_batch)
    ]
    service_scheds = [
        OmegaScheduler(
            scheduler_id=n_batch,
            name="service-0",
            engine=eng,
            cell=cell,
            rng_mgr=rng_mgr,
            collector=col,
            gossip=proto,
            gossip_config=g_cfg,
        )
    ]
    jobs = wl.jobs(0.0, sim_s, rng_mgr.stream(OpType.WORKLOAD, sub_index=1))
    schedule_job_arrivals(eng, jobs, batch_schedulers=batch_scheds, service_schedulers=service_scheds)

    for idx in range(n_probes):
        t_probe = 5.0 + idx * ((sim_s - 10.0) / max(n_probes, 1))
        origin = idx % n_sched
        eng.schedule_at(t_probe, EventKind.GOSSIP_SEND, 50_000 + origin, proto.send_probe, origin)

    eng.run(until=sim_s)

    # Probe stats
    p_first_hop: list[float] = []
    p_t50: list[float] = []
    p_t90: list[float] = []
    for pid in range(n_probes):
        reaches = proto.probe_reaches.get(pid, {})
        non_zero = [d for d in reaches.values() if d > 0.0]
        if non_zero:
            p_first_hop.append(min(non_zero))
        t50 = _quantile_reach_time(reaches, n_sched, 0.50)
        t90 = _quantile_reach_time(reaches, n_sched, 0.90)
        if t50 is not None:
            p_t50.append(t50)
        if t90 is not None:
            p_t90.append(t90)

    # Delta stats (from sampled ChangeNotices)
    d_send_waits: list[float] = []
    d_first_hop: list[float] = []
    d_t50: list[float] = []
    d_t90: list[float] = []
    for samp in proto.delta_samples.values():
        if samp.t_first_send is not None:
            d_send_waits.append(max(0.0, samp.t_first_send - samp.t_change))
        by_sched: dict[int, float] = {}
        for sid, t_del, _app in samp.deliveries:
            dt = max(0.0, t_del - samp.t_change)
            if sid not in by_sched or dt < by_sched[sid]:
                by_sched[sid] = dt
        if by_sched:
            d_first_hop.append(min(by_sched.values()))
        # Note: origin already knows at t=0, so add 1 to count toward n_sched or compare over n_sched-1.
        t50 = _quantile_reach_time({**by_sched, -1: 0.0}, n_sched, 0.50)
        t90 = _quantile_reach_time({**by_sched, -1: 0.0}, n_sched, 0.90)
        if t50 is not None:
            d_t50.append(t50)
        if t90 is not None:
            d_t90.append(t90)

    def _ms_stats(vals: list[float]) -> str:
        if not vals:
            return "n/a"
        arr = np.asarray(vals, dtype=np.float64) * 1000.0
        return f"mean={float(np.mean(arr)):.2f}ms, med={float(np.median(arr)):.2f}ms, p90={float(np.percentile(arr, 90)):.2f}ms"

    lines = [
        f"## diag_probe_vs_delta ({'tiny' if tiny else 'full'}, n={n_sched}, interval={g_cfg.interval}s, {datetime.now(timezone.utc).isoformat()})",
        "",
        f"- Probes (trials={n_probes}): first_hop=[{_ms_stats(p_first_hop)}], T50=[{_ms_stats(p_t50)}], T90=[{_ms_stats(p_t90)}]",
        f"- Sampled deltas (n={len(proto.delta_samples)}): first_send_wait=[{_ms_stats(d_send_waits)}], first_delivery=[{_ms_stats(d_first_hop)}], T50=[{_ms_stats(d_t50)}], T90=[{_ms_stats(d_t90)}]",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="WP0 probe vs delta timing diagnostic")
    parser.add_argument("--tiny", action="store_true", help="Run tiny <10s smoke diagnostic")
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
