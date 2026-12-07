"""Pydantic experiment/profile config models and experiment registry (PLAN §6, §12, §13)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Literal

import yaml
from pydantic import BaseModel, Field, model_validator

from omegaplus.core.types import ConflictMode, TxnMode
from omegaplus.gossip.messages import GossipConfig

_REPO_PROFILES_DIR = Path(__file__).resolve().parents[3] / "configs" / "profiles"


class ProfileConfig(BaseModel):
    """Execution profile controlling cluster scale, duration, buckets, and seeds."""

    name: str = Field(default="demo", description="Profile name (`demo`, `full`, or custom).")
    machines: int = Field(default=1000, ge=1, description="Number of machines N.")
    warmup_seconds: float = Field(default=3600.0, ge=0.0, description="Warm-up virtual seconds.")
    measured_seconds: float = Field(default=10800.0, gt=0.0, description="Measured window (s).")
    bucket_seconds: float = Field(default=900.0, gt=0.0, description="Aggregation bucket size (s).")
    seeds: int = Field(default=3, ge=1, description="Default number of paired seeds.")
    sweep_points: int = Field(default=9, ge=1, description="Default sweep grid density.")
    description: str = Field(default="", description="Profile notes.")


def load_profile(name_or_path: str | Path) -> ProfileConfig:
    """Load a `ProfileConfig` from `configs/profiles/<name>.yaml` or explicit path."""
    candidate = Path(name_or_path)
    if not candidate.is_file():
        mapped = _REPO_PROFILES_DIR / f"{str(name_or_path).strip().lower()}.yaml"
        if mapped.is_file():
            candidate = mapped
        else:
            raise FileNotFoundError(f"Profile not found: {name_or_path!r}")
    data = yaml.safe_load(candidate.read_text(encoding="utf-8"))
    return ProfileConfig.model_validate(data)


class ArmConfig(BaseModel):
    """Single scheduler architecture/policy arm in an experiment."""

    name: str = Field(description="Arm identifier (e.g. `omega`, `monolithic_single`).")
    scheduler_type: Literal["omega", "monolithic_single", "monolithic_multi"] = Field(
        default="omega",
        description="Scheduler architecture.",
    )
    conflict_mode: ConflictMode = Field(default=ConflictMode.FINE)
    txn_mode: TxnMode = Field(default=TxnMode.INCREMENTAL)
    n_batch_schedulers: int | None = Field(
        default=None,
        ge=1,
        description="Optional per-arm override for batch scheduler count.",
    )
    batch_lambda_scale: float | None = Field(
        default=None,
        gt=0.0,
        description="Optional per-arm override for batch arrival rate scale.",
    )
    service_lambda_scale: float | None = Field(
        default=None,
        gt=0.0,
        description="Optional per-arm override for service arrival rate scale.",
    )
    only_seeds: list[int] | None = Field(
        default=None,
        description="Optional explicit seed subset for this arm (e.g. [42] for canary).",
    )
    gossip_enabled: bool = Field(default=False, description="Enable Phase 2 Gossip layer.")
    gossip: GossipConfig = Field(default_factory=GossipConfig)

    @model_validator(mode="after")
    def _validate_omegaplus_occ_scope(self) -> ArmConfig:
        enabled = self.gossip_enabled or self.gossip.enabled
        if enabled:
            if self.conflict_mode is not ConflictMode.FINE or self.txn_mode is not TxnMode.INCREMENTAL:
                raise ValueError(
                    "OmegaPlus (gossip enabled) supports fine + incremental only; "
                    f"got ({self.conflict_mode.value}, {self.txn_mode.value})"
                )
            if not self.gossip.enabled:
                self.gossip = self.gossip.model_copy(update={"enabled": True})
        return self


class ExperimentConfig(BaseModel):
    """Full JSON/YAML-serializable experiment specification (PLAN §13)."""

    id: str = Field(description="Experiment ID (e.g. `P-F5`, `G1`).")
    title: str = Field(default="", description="Human-readable experiment title.")
    description: str = Field(default="", description="Experiment goal and hypothesis.")
    profile: ProfileConfig = Field(default_factory=ProfileConfig)
    clusters: list[str] = Field(
        default_factory=lambda: ["a", "b", "c"],
        min_length=1,
        description="Cluster profile keys or YAML paths.",
    )
    n_batch_schedulers: int = Field(default=1, ge=1)
    n_service_schedulers: int = Field(default=1, ge=1)
    batch_lambda_scale: float = Field(default=1.0, gt=0.0)
    service_lambda_scale: float = Field(default=1.0, gt=0.0)
    t_job_batch: float = Field(default=0.1, ge=0.0)
    t_task_batch: float = Field(default=0.005, ge=0.0)
    t_job_service: float = Field(default=0.1, ge=0.0)
    t_task_service: float = Field(default=0.005, ge=0.0)
    sweep_param: Literal[
        "none",
        "t_job_service",
        "t_job_batch",
        "batch_lambda_scale",
        "n_batch_schedulers",
        "n_schedulers",
    ] = Field(default="t_job_service", description="Parameter swept across points.")
    sweep_values: list[float] = Field(
        default_factory=lambda: [0.01, 0.03, 0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0],
        min_length=1,
        description="Values for `sweep_param`.",
    )
    arms: list[ArmConfig] = Field(
        default_factory=lambda: [ArmConfig(name="omega", scheduler_type="omega")],
        min_length=1,
    )
    seeds: int = Field(default=3, ge=1)
    base_seed: int = Field(default=42, ge=0)
    n_jobs: int = Field(default=1, ge=1, description="Worker processes for ProcessPoolExecutor.")
    out_dir: str = Field(default="results", description="Root results directory.")
    per_job: bool = Field(default=False, description="Write compressed per-job CSV.")
    debug: bool = Field(default=False, description="Enable full-array debug assertions per op.")
    track_staleness: bool = Field(
        default=False,
        description="Record commit-time lag and staleness age distributions.",
    )
    gossip_samples_csv: bool = Field(
        default=False,
        description="Export sampled-delta lifecycle records to data/gossip_samples.csv.",
    )
    record_core_trace: bool = Field(
        default=False,
        description="Record non-Gossip core event trace hash and invariant summary (G0).",
    )
    reuse_from: str | None = Field(
        default=None,
        description="Optional earlier run_dir to reuse deterministic unchanged arm/point rows from.",
    )
    reuse_arms: list[str] | None = Field(
        default=None,
        description="Optional whitelist of arm names eligible for reuse_from (None = all matching arms).",
    )
    probe_only: bool = Field(
        default=False,
        description="Run G3 probe-dissemination experiment without job workload.",
    )
    probe_trials: int = Field(
        default=200,
        ge=1,
        description="Number of probe trials per config point when probe_only=True.",
    )
    initial_util: float = Field(default=0.60, ge=0.0, le=0.95)
    workload_only: bool = Field(
        default=False,
        description="If true, generate workload statistics without running scheduler simulation.",
    )
    workload_csv: str | None = Field(default=None, description="Optional CSV trace override.")
    workload_map: str | None = Field(default=None, description="Column map YAML for CSV trace.")


class ExperimentInfo(BaseModel):
    """Metadata returned by `api.list_experiments()` (PLAN §13)."""

    id: str
    title: str
    description: str
    tier: Literal["tier_a", "tier_b", "must_have", "optional"]
    parameter_schema: dict[str, Any]


class RunResult(BaseModel):
    """Structured result returned by `api.run_experiment()`."""

    experiment_id: str
    run_id: str
    run_dir: str
    state: Literal["completed", "cancelled"]
    completed_points: int
    total_points: int
    wall_seconds: float
    summary_csv: str
    buckets_csv: str
    manifest_json: str
    figures: list[str] = Field(default_factory=list)
    report_html: str | None = None


ExperimentBuilder = Callable[[ProfileConfig], ExperimentConfig]


class _RegistryEntry:
    __slots__ = ("id", "title", "description", "tier", "builder")

    def __init__(
        self,
        *,
        exp_id: str,
        title: str,
        description: str,
        tier: Literal["tier_a", "tier_b", "must_have", "optional"],
        builder: ExperimentBuilder,
    ) -> None:
        self.id = exp_id
        self.title = title
        self.description = description
        self.tier = tier
        self.builder = builder


_REGISTRY: dict[str, _RegistryEntry] = {}


def register_experiment(
    *,
    exp_id: str,
    title: str,
    description: str,
    tier: Literal["tier_a", "tier_b", "must_have", "optional"],
    builder: ExperimentBuilder,
) -> None:
    """Register a built-in experiment builder by ID."""
    _REGISTRY[exp_id] = _RegistryEntry(
        exp_id=exp_id,
        title=title,
        description=description,
        tier=tier,
        builder=builder,
    )


def get_experiment_config(exp_id: str, profile: ProfileConfig | str = "demo") -> ExperimentConfig:
    """Build an `ExperimentConfig` for registered `exp_id` and `profile`."""
    if exp_id not in _REGISTRY:
        raise KeyError(f"Unknown experiment ID {exp_id!r}. Available: {sorted(_REGISTRY)}")
    prof = profile if isinstance(profile, ProfileConfig) else load_profile(profile)
    return _REGISTRY[exp_id].builder(prof)


def list_registered_experiments() -> list[ExperimentInfo]:
    """Return `ExperimentInfo` entries for all registered experiments."""
    schema = ExperimentConfig.model_json_schema()
    return [
        ExperimentInfo(
            id=e.id,
            title=e.title,
            description=e.description,
            tier=e.tier,
            parameter_schema=schema,
        )
        for e in _REGISTRY.values()
    ]
