"""Paper-replication experiment definitions (Table P; P-F5 in M3, full Tier A in M4)."""

from __future__ import annotations

import numpy as np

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


def build_p_f5(profile: ProfileConfig) -> ExperimentConfig:
    """P-F5: Mean job wait time vs t_job(service) across clusters A, B, C (Paper Fig. 5)."""
    return ExperimentConfig(
        id="P-F5",
        title="Paper Fig. 5 — Mean job wait time vs service decision overhead",
        description=(
            "Sweeps t_job(service) across [0.01s, 100s] for Omega (panel c) "
            "across clusters A, B, and C with 30s SLO reference."
        ),
        profile=profile,
        clusters=["a", "b", "c"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="t_job_service",
        sweep_values=_log_t_job_grid(profile.sweep_points),
        arms=[ArmConfig(name="omega", scheduler_type="omega")],
        seeds=profile.seeds,
    )


def register_paper_experiments() -> None:
    """Register paper-replication experiments into the global registry."""
    register_experiment(
        exp_id="P-F5",
        title="Paper Fig. 5 — Mean job wait time vs t_job(service)",
        description="Omega shared-state wait time vs t_job(service) across clusters A, B, C.",
        tier="tier_a",
        builder=build_p_f5,
    )


register_paper_experiments()
