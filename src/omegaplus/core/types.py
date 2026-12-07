"""Core enums, data structures, and configuration/result models for OmegaPlus."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum, StrEnum
from typing import Literal

from pydantic import BaseModel, Field


class EventKind(IntEnum):
    """Fixed same-time event-class priorities (lower runs first; PLAN §7.0)."""

    TASK_END = 0
    COMMIT = 1
    GOSSIP_DELIVER = 2
    JOB_ARRIVAL = 3
    GOSSIP_SEND = 4
    SYNC_PERIODIC = 5
    METRICS_BUCKET = 9


class OpType(StrEnum):
    """Stable operation categories for independent RNG substreams (PLAN §7.0)."""

    WORKLOAD = "workload"
    PLACE_INITIAL = "place_initial"
    PLACE_RETRY = "place_retry"
    PLACE_REPAIR = "place_repair"
    GOSSIP_NEIGHBORS = "gossip_neighbors"
    GOSSIP_SELECT = "gossip_select"
    NET_LATENCY = "net_latency"
    NET_LOSS = "net_loss"
    FAULT = "fault"
    GOSSIP_TOPOLOGY = "gossip_topology"


class ConflictMode(StrEnum):
    """OCC conflict detection granularity."""

    FINE = "fine"
    COARSE = "coarse"


class TxnMode(StrEnum):
    """Transaction atomicity mode."""

    INCREMENTAL = "incremental"
    GANG = "gang"


class ConflictPolicy(StrEnum):
    """OmegaPlus mid-decision reaction policy."""

    NO_REACTION = "no_reaction"
    REPAIR = "repair"
    ABORT_RESTART = "abort_restart"


class RepairMode(StrEnum):
    """Task-placement timing assumption used by `repair` policy (PLAN A1 WP4)."""

    EAGER = "eager"
    SLOT_AWARE = "slot_aware"


class RepairOverhead(StrEnum):
    """How `alpha * t_job` overhead is charged when repairs occur (PLAN A1 WP4)."""

    PER_EVENT = "per_event"
    PER_ATTEMPT = "per_attempt"


class GossipContent(StrEnum):
    """Delta sources carried over Gossip."""

    COMMIT_AND_RELEASE = "commit+release"
    COMMIT_ONLY = "commit_only"


class SyncMode(StrEnum):
    """Authoritative snapshot synchronization cadence."""

    PER_JOB = "per_job"
    PERIODIC = "periodic"


class JobKind(StrEnum):
    """Workload job category."""

    BATCH = "batch"
    SERVICE = "service"


class AttemptTrigger(StrEnum):
    """Why a scheduling attempt was initiated (for PLAN §9.1 t_job bucketing)."""

    FIRST = "first"
    AFTER_CONFLICT = "after_conflict"
    AFTER_NOFIT = "after_nofit"
    AFTER_ABORT = "after_abort"


class ClaimStatus(StrEnum):
    """Tentative claim lifecycle state inside a scheduler attempt (PLAN §7.2, A1 WP4)."""

    ACTIVE = "ACTIVE"
    REPLACED = "REPLACED"
    RETRACTED = "RETRACTED"


class OutcomeLabel(StrEnum):
    """Per-job scheduling outcome label (orthogonal to work buckets; PLAN §9.1)."""

    FULLY_PLACED = "fully_placed"
    PARTIALLY_PLACED = "partially_placed"
    UNPLACED = "unplaced"
    ABANDONED = "abandoned"


class ConflictKnowledgeLabel(StrEnum):
    """Exact two-array conflict classification at commit time (PLAN §9.4)."""

    UNKNOWN_AT_COMMIT = "UNKNOWN_AT_COMMIT"
    KNOWN_NOT_ACTED = "KNOWN_NOT_ACTED"
    COARSE_SPURIOUS = "COARSE_SPURIOUS"


class BenchConfig(BaseModel):
    """Configuration for the M0/Gate 0 micro-benchmark (`omegaplus bench`)."""

    mode: Literal["light", "loaded", "both"] = Field(
        default="both",
        description="Benchmark regime: light baseline, loaded (~60% prefill + 3x batch), or both.",
    )
    machine_counts: list[int] = Field(
        default_factory=lambda: [1000, 5000, 12500],
        min_length=1,
        description="Machine counts N to benchmark.",
    )
    sim_seconds: float = Field(
        default=600.0,
        gt=0.0,
        description="Virtual seconds simulated per machine count.",
    )
    master_seed: int = Field(
        default=42,
        ge=0,
        description="Master seed for deterministic benchmark workloads and placement.",
    )
    cpus_per_machine: float = Field(
        default=16.0,
        gt=0.0,
        description="CPU capacity per machine (PLAN §5 fallback).",
    )
    mem_per_machine: float = Field(
        default=64.0,
        gt=0.0,
        description="RAM GB capacity per machine (PLAN §5 fallback).",
    )
    task_cpu: float = Field(
        default=1.0,
        gt=0.0,
        description="CPU cores per placeholder task.",
    )
    task_mem: float = Field(
        default=4.0,
        gt=0.0,
        description="RAM GB per placeholder task.",
    )
    base_jobs_per_sec_per_1k: float = Field(
        default=2.0,
        gt=0.0,
        description="Baseline (1x) arrival rate (jobs/s) per 1,000 machines.",
    )
    loaded_prefill_util: float = Field(
        default=0.60,
        ge=0.0,
        lt=1.0,
        description="Target initial CPU utilization for loaded benchmark mode.",
    )
    loaded_batch_scale: float = Field(
        default=3.0,
        gt=0.0,
        description="Arrival rate multiplier for loaded benchmark mode.",
    )
    avg_tasks_per_job: int = Field(
        default=8,
        ge=1,
        description="Task count per placeholder benchmark job.",
    )
    task_duration: float = Field(
        default=30.0,
        gt=0.0,
        description="Task duration (virtual seconds) for placeholder workload.",
    )
    t_job: float = Field(
        default=0.1,
        ge=0.0,
        description="Per-job decision overhead (s).",
    )
    t_task: float = Field(
        default=0.005,
        ge=0.0,
        description="Per-task placement overhead (s).",
    )


class BenchPointResult(BaseModel):
    """Benchmark measurement for one regime and cluster size N."""

    mode: Literal["light", "loaded"]
    machines: int
    cpus_per_machine: float
    mem_per_machine: float
    task_cpu: float
    task_mem: float
    initial_util: float
    load_scale: float
    sim_seconds: float
    wall_seconds: float
    events_processed: int
    events_per_sec: float
    sim_sec_per_wall_sec: float
    jobs_completed: int
    tasks_placed: int
    conflicts: int


class BenchReport(BaseModel):
    """Aggregate report returned by `api.run_benchmark`."""

    master_seed: int
    python_version: str
    numpy_version: str
    results: list[BenchPointResult]
