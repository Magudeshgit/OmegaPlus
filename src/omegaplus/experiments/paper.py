"""Paper-replication experiment definitions (Table P Tier A; PLAN §10.1)."""

from __future__ import annotations

import numpy as np

from omegaplus.core.types import ConflictMode, TxnMode
from omegaplus.experiments.registry import (
    ArmConfig,
    ExperimentConfig,
    ProfileConfig,
    register_experiment,
)


def _log_t_job_grid(n_points: int) -> list[float]:
    if n_points <= 9:
        return [0.01, 0.03, 0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0]
    return [float(round(x, 4)) for x in np.geomspace(0.01, 100.0, n_points)]


def build_p_f2(profile: ProfileConfig) -> ExperimentConfig:
    """P-F2: Batch vs service share of jobs, tasks, CPU-s, and RAM-s (Paper Fig. 2)."""
    return ExperimentConfig(
        id="P-F2",
        title="Paper Fig. 2 — Batch vs service workload shares",
        description="Shares of jobs, tasks, CPU-core-seconds, and RAM-GB-seconds for clusters A, B, C.",
        profile=profile,
        clusters=["a", "b", "c"],
        sweep_param="none",
        sweep_values=[1.0],
        arms=[ArmConfig(name="workload")],
        seeds=profile.seeds,
        workload_only=True,
    )


def build_p_f3(profile: ProfileConfig) -> ExperimentConfig:
    """P-F3: CDFs of job runtime and inter-arrival times (Paper Fig. 3)."""
    return ExperimentConfig(
        id="P-F3",
        title="Paper Fig. 3 — Job runtime and inter-arrival CDFs",
        description="Batch (solid) and service (dashed) runtime & inter-arrival CDFs for A, B, C.",
        profile=profile,
        clusters=["a", "b", "c"],
        sweep_param="none",
        sweep_values=[1.0],
        arms=[ArmConfig(name="workload")],
        seeds=1,
        workload_only=True,
    )


def build_p_f4(profile: ProfileConfig) -> ExperimentConfig:
    """P-F4: CDF of tasks per job + >=95th percentile tail (Paper Fig. 4)."""
    return ExperimentConfig(
        id="P-F4",
        title="Paper Fig. 4 — Tasks per job CDF and tail",
        description="Tasks-per-job CDF and >=95th-percentile tail for clusters A, B, C.",
        profile=profile,
        clusters=["a", "b", "c"],
        sweep_param="none",
        sweep_values=[1.0],
        arms=[ArmConfig(name="workload")],
        seeds=1,
        workload_only=True,
    )


def build_p_f5(profile: ProfileConfig) -> ExperimentConfig:
    """P-F5: Mean job wait time vs t_job(service) across clusters A, B, C (Paper Fig. 5c)."""
    return ExperimentConfig(
        id="P-F5",
        title="Paper Fig. 5c — Mean job wait time vs t_job(service)",
        description="Omega shared-state wait time vs t_job(service) across clusters A, B, C with 30s SLO.",
        profile=profile,
        clusters=["a", "b", "c"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="t_job_service",
        sweep_values=_log_t_job_grid(profile.sweep_points),
        arms=[ArmConfig(name="omega", scheduler_type="omega")],
        seeds=profile.seeds,
    )


def build_p_f6(profile: ProfileConfig) -> ExperimentConfig:
    """P-F6: Omega scheduler busyness vs t_job(service) across clusters A, B, C (Paper Fig. 6c)."""
    return ExperimentConfig(
        id="P-F6",
        title="Paper Fig. 6c — Scheduler busyness vs t_job(service)",
        description="Omega median bucket busyness ± MAD across seeds for clusters A, B, C.",
        profile=profile,
        clusters=["a", "b", "c"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="t_job_service",
        sweep_values=_log_t_job_grid(profile.sweep_points),
        arms=[ArmConfig(name="omega", scheduler_type="omega")],
        seeds=profile.seeds,
    )


def build_p_f8(profile: ProfileConfig) -> ExperimentConfig:
    """P-F8: Omega scaling under relative batch arrival rate 1x-10x (Paper Fig. 8)."""
    return ExperimentConfig(
        id="P-F8",
        title="Paper Fig. 8 — Omega scaling with batch arrival rate",
        description="Varies batch_lambda_scale (1x-10x) across clusters A, B, C to locate saturation.",
        profile=profile,
        clusters=["a", "b", "c"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="batch_lambda_scale",
        sweep_values=[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0],
        arms=[ArmConfig(name="omega", scheduler_type="omega")],
        seeds=profile.seeds,
    )


def build_p_f9(profile: ProfileConfig) -> ExperimentConfig:
    """P-F9: Omega with N batch schedulers in {1,2,4,8,16,32} vs relative lambda (Paper Fig. 9)."""
    return ExperimentConfig(
        id="P-F9",
        title="Paper Fig. 9 — Multi-scheduler batch scaling (cluster B)",
        description="Sweeps relative batch arrival rate across {1,2,4,8,16,32} batch schedulers.",
        profile=profile,
        clusters=["b"],
        n_service_schedulers=1,
        sweep_param="batch_lambda_scale",
        sweep_values=[1.0, 2.0, 4.0, 6.0, 8.0, 10.0],
        arms=[
            ArmConfig(name=f"batch_{k}", scheduler_type="omega", n_batch_schedulers=k)
            for k in (1, 2, 4, 8, 16, 32)
        ],
        seeds=profile.seeds,
    )


def build_p_f12(profile: ProfileConfig) -> ExperimentConfig:
    """P-F12: Omega lightweight approximation on cluster B (Paper Fig. 12)."""
    return ExperimentConfig(
        id="P-F12",
        title="Paper Fig. 12 — Omega performance vs t_job(service) (lightweight approx)",
        description="Wait (mean & 90th pct), conflict fraction, and busyness incl. no-conflict curve.",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="t_job_service",
        sweep_values=_log_t_job_grid(profile.sweep_points),
        arms=[ArmConfig(name="omega", scheduler_type="omega")],
        seeds=profile.seeds,
    )


def build_p_f13(profile: ProfileConfig) -> ExperimentConfig:
    """P-F13: 3 batch schedulers + 1 service vs t_job(batch) on cluster C (Paper Fig. 13)."""
    return ExperimentConfig(
        id="P-F13",
        title="Paper Fig. 13 — Load-balanced 3 batch schedulers vs t_job(batch) (lightweight approx)",
        description="3 batch schedulers + 1 service vs 1-batch-scheduler baseline on cluster C.",
        profile=profile,
        clusters=["c"],
        n_service_schedulers=1,
        sweep_param="t_job_batch",
        sweep_values=_log_t_job_grid(profile.sweep_points),
        arms=[
            ArmConfig(name="omega_3batch", scheduler_type="omega", n_batch_schedulers=3),
            ArmConfig(name="omega_1batch", scheduler_type="omega", n_batch_schedulers=1),
        ],
        seeds=profile.seeds,
    )


def build_p_f14(profile: ProfileConfig) -> ExperimentConfig:
    """P-F14: Coarse/Fine x Gang/Incremental conflict modes on cluster C (Paper Fig. 14)."""
    return ExperimentConfig(
        id="P-F14",
        title="Paper Fig. 14 — Conflict detection & transaction modes (lightweight approx)",
        description="Coarse/Gang, Coarse/Incr, Fine/Gang, Fine/Incr vs t_job(service) on cluster C.",
        profile=profile,
        clusters=["c"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="t_job_service",
        sweep_values=[1.0, 3.0, 10.0, 30.0, 100.0],
        arms=[
            ArmConfig(name="coarse_gang", conflict_mode=ConflictMode.COARSE, txn_mode=TxnMode.GANG),
            ArmConfig(name="coarse_incr", conflict_mode=ConflictMode.COARSE, txn_mode=TxnMode.INCREMENTAL),
            ArmConfig(name="fine_gang", conflict_mode=ConflictMode.FINE, txn_mode=TxnMode.GANG),
            ArmConfig(name="fine_incr", conflict_mode=ConflictMode.FINE, txn_mode=TxnMode.INCREMENTAL),
        ],
        seeds=profile.seeds,
    )


def register_paper_experiments() -> None:
    """Register all Tier A paper-replication experiments."""
    specs = [
        ("P-F2", "Paper Fig. 2 — Batch vs service workload shares", "Batch/service shares across A, B, C.", build_p_f2),
        ("P-F3", "Paper Fig. 3 — Runtime & inter-arrival CDFs", "Batch vs service runtime/inter-arrival CDFs.", build_p_f3),
        ("P-F4", "Paper Fig. 4 — Tasks per job CDF & tail", "Tasks/job CDF and >=95th-pct tail.", build_p_f4),
        ("P-F5", "Paper Fig. 5c — Mean job wait time vs t_job(service)", "Omega wait time vs t_job(service).", build_p_f5),
        ("P-F6", "Paper Fig. 6c — Scheduler busyness vs t_job(service)", "Omega busyness ± MAD vs t_job(service).", build_p_f6),
        ("P-F8", "Paper Fig. 8 — Omega scaling with batch arrival rate", "Wait & busyness vs relative batch lambda.", build_p_f8),
        ("P-F9", "Paper Fig. 9 — Multi-scheduler batch scaling", "1..32 batch schedulers vs relative lambda.", build_p_f9),
        ("P-F12", "Paper Fig. 12 — Omega performance (lightweight approx)", "Wait, conflict fraction & busyness on B.", build_p_f12),
        ("P-F13", "Paper Fig. 13 — 3 batch schedulers (lightweight approx)", "3 batch + 1 service vs t_job(batch) on C.", build_p_f13),
        ("P-F14", "Paper Fig. 14 — OCC modes comparison (lightweight approx)", "Coarse/Fine x Gang/Incr on cluster C.", build_p_f14),
    ]
    for eid, title, desc, builder in specs:
        register_experiment(exp_id=eid, title=title, description=desc, tier="tier_a", builder=builder)


register_paper_experiments()
