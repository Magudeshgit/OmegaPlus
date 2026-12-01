"""Cluster workload profile models and YAML loader (PLAN §7.5)."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, Field

from omegaplus.workload.distributions import DistributionSpec

_REPO_CLUSTERS_DIR = Path(__file__).resolve().parents[3] / "configs" / "clusters"


class WorkloadKindProfile(BaseModel):
    """Parametric specification for either `batch` or `service` job stream."""

    mean_interarrival: float = Field(
        gt=0.0,
        description="Mean job inter-arrival time (s) at `reference_machines`.",
    )
    tasks_per_job: DistributionSpec
    duration: DistributionSpec
    cpu_per_task: DistributionSpec
    mem_per_task: DistributionSpec


class ClusterProfile(BaseModel):
    """Full cluster and workload parameter profile (e.g., clusters A, B, C)."""

    name: str = Field(description="Cluster identifier (A, B, C, or custom).")
    description: str = Field(default="", description="Human-readable summary.")
    reference_machines: int = Field(
        default=1000,
        ge=1,
        description="Machine count for which `mean_interarrival` is calibrated.",
    )
    cpus_per_machine: float = Field(default=16.0, gt=0.0)
    mem_per_machine: float = Field(default=64.0, gt=0.0)
    prefill_service_share: float = Field(
        default=0.70,
        ge=0.0,
        le=1.0,
        description="Target fraction of initial 60% prefill CPU held by service tasks.",
    )
    batch: WorkloadKindProfile
    service: WorkloadKindProfile


def load_cluster_profile(path_or_name: str | Path) -> ClusterProfile:
    """Load a `ClusterProfile` from a YAML path or cluster key (`a`, `b`, `c`)."""
    candidate = Path(path_or_name)
    if not candidate.is_file():
        short = str(path_or_name).strip().lower()
        mapped = _REPO_CLUSTERS_DIR / f"{short}.yaml"
        if mapped.is_file():
            candidate = mapped
        else:
            raise FileNotFoundError(
                f"Cluster profile not found at {path_or_name!r} or {mapped}"
            )
    data = yaml.safe_load(candidate.read_text(encoding="utf-8"))
    return ClusterProfile.model_validate(data)
