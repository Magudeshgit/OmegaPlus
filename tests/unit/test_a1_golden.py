"""Golden fixture regression test frozen before A1 WP0-WP4 edits."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from omegaplus.core.types import ConflictPolicy, RepairMode, RepairOverhead
from omegaplus.experiments.registry import ArmConfig, ExperimentConfig, ProfileConfig
from omegaplus.experiments.runner import _SimulationTask, _run_simulation_task
from omegaplus.gossip.messages import GossipConfig

_GOLDEN_PATH = Path(__file__).resolve().parents[1] / "golden" / "a1_baseline.json"


def _build_golden_config() -> ExperimentConfig:
    prof = ProfileConfig(
        name="golden",
        machines=200,
        warmup_seconds=120.0,
        measured_seconds=480.0,
        bucket_seconds=120.0,
        seeds=1,
        sweep_points=1,
    )
    return ExperimentConfig(
        id="A1_GOLDEN",
        profile=prof,
        clusters=["b"],
        n_batch_schedulers=3,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(
                name="no_reaction",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=GossipConfig(enabled=True, conflict_policy=ConflictPolicy.NO_REACTION),
            ),
            ArmConfig(
                name="omegaplus",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=GossipConfig(
                    enabled=True,
                    conflict_policy=ConflictPolicy.REPAIR,
                    repair_mode=RepairMode.EAGER,
                    repair_overhead=RepairOverhead.PER_EVENT,
                    repair_alpha=1.0,
                    max_repairs_per_attempt=0,
                    max_extension_factor=0.0,
                ),
            ),
        ],
        seeds=1,
        base_seed=42,
    )


@pytest.mark.parametrize("arm_name", ["omega", "no_reaction", "omegaplus"])
def test_a1_golden_baseline_exact_equality(arm_name: str) -> None:
    """Frozen A1 baseline must match byte-for-byte / float-exact across WP0-WP4."""
    expected_all = json.loads(_GOLDEN_PATH.read_text(encoding="utf-8"))
    expected = expected_all[arm_name]

    cfg = _build_golden_config()
    arm = next(a for a in cfg.arms if a.name == arm_name)
    task = _SimulationTask(
        config_dict=cfg.model_dump(mode="json"),
        cluster="b",
        sweep_value=0.1,
        arm_dict=arm.model_dump(mode="json"),
        seed=42,
        collect_jobs=False,
    )
    actual, _, _, _, _, _ = _run_simulation_task(task)
    for key, exp_val in expected.items():
        if key == "wall_seconds":
            continue
        act_val = actual[key]
        if isinstance(exp_val, float):
            assert act_val == pytest.approx(exp_val, rel=0.0, abs=1e-12), f"{arm_name}.{key}"
        else:
            assert act_val == exp_val, f"{arm_name}.{key}"
