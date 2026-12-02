"""Project experiment definitions (G0b control in M4; full Table G in M6)."""

from __future__ import annotations

from omegaplus.experiments.registry import (
    ArmConfig,
    ExperimentConfig,
    ProfileConfig,
    register_experiment,
)


def build_g0b(profile: ProfileConfig) -> ExperimentConfig:
    """G0b: Strict no-contention (monolithic) and low-contention controls (PLAN §10.2)."""
    return ExperimentConfig(
        id="G0b",
        title="Control G0b — Strict no-contention & low-contention controls",
        description=(
            "(i) strict: single monolithic scheduler handling all jobs (conflict_waste = reaction_waste = 0); "
            "(ii) low_contention: Omega 1+1 at 0.05x batch arrival rate."
        ),
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="batch_lambda_scale",
        sweep_values=[1.0],
        arms=[
            ArmConfig(name="strict_single", scheduler_type="monolithic_multi"),
            ArmConfig(name="omega_1x", scheduler_type="omega"),
        ],
        seeds=profile.seeds,
    )


def register_project_experiments() -> None:
    """Register project control/comparison experiments."""
    register_experiment(
        exp_id="G0b",
        title="Control G0b — Strict no-contention control",
        description="Single-scheduler strict control verifying zero stale-state waste.",
        tier="must_have",
        builder=build_g0b,
    )


register_project_experiments()
