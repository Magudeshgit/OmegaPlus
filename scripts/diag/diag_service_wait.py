"""WP0 Diagnostic 3: Service wait artifact vs repair livelock diagnosis."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import ConflictPolicy, JobKind, OpType
from omegaplus.gossip.messages import GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.metrics.aggregate import aggregate_run_metrics, finalize_outcomes
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import prefill_cell_state, schedule_job_arrivals
from omegaplus.schedulers.omega import OmegaScheduler
from omegaplus.workload.base import CellCapacity
from omegaplus.workload.profiles import load_cluster_profile
from omegaplus.workload.synthetic import SyntheticWorkload


def _run_case(
    *,
    arm_name: str,
    gossip_enabled: bool,
    t_job_service: float,
    seed: int,
    n_machines: int,
    warmup_s: float,
    measured_s: float,
) -> dict[str, object]:
    total_s = warmup_s + measured_s
    eng = EventEngine()
    rng_mgr = RNGManager(seed)
    prof = load_cluster_profile("b")
    cell = CellState(n_machines, prof.cpus_per_machine, prof.mem_per_machine)
    col = MetricsCollector()
    wl = SyntheticWorkload(prof, n_machines=n_machines, batch_lambda_scale=4.0, service_lambda_scale=1.0)
    init_tasks = wl.initial_tasks(
        CellCapacity(n_machines, prof.cpus_per_machine, prof.mem_per_machine),
        0.60,
        rng_mgr.stream(OpType.WORKLOAD, sub_index=0),
    )
    prefill_cell_state(cell, init_tasks, eng, rng_mgr.stream(OpType.PLACE_INITIAL, sub_index=0))

    g_cfg = GossipConfig(
        enabled=True,
        topology="random_regular",
        k=3,
        fanout=2,
        interval=0.1,
        ttl=6,
        conflict_policy=ConflictPolicy.REPAIR,
        repair_alpha=1.0,
    )
    proto = GossipProtocol(config=g_cfg, engine=eng, rng_mgr=rng_mgr, n_schedulers=5) if gossip_enabled else None
    t_job_map = {JobKind.BATCH: 0.1, JobKind.SERVICE: t_job_service}
    t_task_map = {JobKind.BATCH: 0.005, JobKind.SERVICE: 0.005}
    batch_scheds = [
        OmegaScheduler(
            scheduler_id=i,
            name=f"batch-{i}",
            engine=eng,
            cell=cell,
            rng_mgr=rng_mgr,
            collector=col,
            t_job_by_kind=t_job_map,
            t_task_by_kind=t_task_map,
            gossip=proto,
            gossip_config=g_cfg if gossip_enabled else None,
        )
        for i in range(4)
    ]
    svc_sched = OmegaScheduler(
        scheduler_id=4,
        name="service-0",
        engine=eng,
        cell=cell,
        rng_mgr=rng_mgr,
        collector=col,
        t_job_by_kind=t_job_map,
        t_task_by_kind=t_task_map,
        gossip=proto,
        gossip_config=g_cfg if gossip_enabled else None,
    )
    jobs = wl.jobs(0.0, total_s, rng_mgr.stream(OpType.WORKLOAD, sub_index=1))
    schedule_job_arrivals(eng, jobs, batch_schedulers=batch_scheds, service_schedulers=[svc_sched])
    eng.run(until=total_s)
    finalize_outcomes(col, {})
    s_row, _ = aggregate_run_metrics(
        col,
        warmup_seconds=warmup_s,
        measured_seconds=measured_s,
        bucket_seconds=min(900.0, measured_s),
        n_schedulers=5,
        metadata={"arm": arm_name},
    )

    svc_jobs = [
        j for j in col.jobs.values()
        if j.kind is JobKind.SERVICE and warmup_s <= j.submit_time < total_s
    ]
    svc_repairs = sum(j.repairs for j in svc_jobs)
    svc_attempts = sum(j.attempts for j in svc_jobs)
    svc_ext_max = max((j.attempt_extension_max_s for j in svc_jobs), default=0.0)
    if svc_sched.active_attempt is not None:
        svc_ext_max = max(svc_ext_max, svc_sched.active_attempt.extension_s)
    return {
        "arm": arm_name,
        "seed": seed,
        "t_job_service": t_job_service,
        "svc_arrived_measured": len(svc_jobs),
        "svc_started_measured": s_row["wait_service_n"],
        "svc_not_started": s_row["jobs_not_started_service"],
        "svc_queue_end": len(svc_sched.pending_queue),
        "svc_wait_mean": s_row["wait_service_mean"],
        "svc_wait_censored": s_row["wait_service_mean_censored"],
        "svc_repairs": svc_repairs,
        "svc_attempts": svc_attempts,
        "svc_repairs_per_att": svc_repairs / max(svc_attempts, 1),
        "svc_ext_max_s": svc_ext_max,
        "svc_inflight_end": svc_sched.active_attempt is not None,
        "svc_inflight_repairs": svc_sched.active_attempt.repairs_in_attempt if svc_sched.active_attempt else 0,
    }


def run_diag(*, tiny: bool = False) -> str:
    if tiny:
        cases = [
            _run_case(arm_name="omegaplus", gossip_enabled=True, t_job_service=10.0, seed=42, n_machines=100, warmup_s=20.0, measured_s=40.0),
            _run_case(arm_name="omega", gossip_enabled=False, t_job_service=10.0, seed=43, n_machines=100, warmup_s=20.0, measured_s=40.0),
        ]
    else:
        cases = [
            _run_case(arm_name="omegaplus", gossip_enabled=True, t_job_service=30.0, seed=42, n_machines=1000, warmup_s=3600.0, measured_s=10800.0),
            _run_case(arm_name="omega", gossip_enabled=False, t_job_service=100.0, seed=43, n_machines=1000, warmup_s=3600.0, measured_s=10800.0),
        ]

    lines = [
        f"## diag_service_wait ({'tiny' if tiny else 'full'}, {datetime.now(timezone.utc).isoformat()})",
        "",
        "| arm | seed | t_job(svc) | arrived | started | not_started | queue_end | wait_mean | wait_censored | svc_repairs (per_att) | svc_ext_max_s | inflight_end (repairs) |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for c in cases:
        lines.append(
            f"| {c['arm']} | {c['seed']} | {c['t_job_service']} | {c['svc_arrived_measured']} | "
            f"{c['svc_started_measured']} | {c['svc_not_started']} | {c['svc_queue_end']} | "
            f"{float(c['svc_wait_mean']):.3f} | {float(c['svc_wait_censored']):.3f} | "
            f"{c['svc_repairs']} ({float(c['svc_repairs_per_att']):.3f}) | {float(c['svc_ext_max_s']):.3f} | "
            f"{c['svc_inflight_end']} ({c['svc_inflight_repairs']}) |"
        )
    lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="WP0 service wait diagnostic")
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
