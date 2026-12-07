"""Gossip config, Delta/Probe messages, and coalescing outbox (PLAN §7.6)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, Field, model_validator

from omegaplus.core.types import ConflictPolicy, GossipContent, RepairMode, RepairOverhead, SyncMode


class GossipConfig(BaseModel):
    """Pydantic-validated configuration for the Phase 2 Gossip & reaction layer."""

    enabled: bool = Field(default=False, description="Enable Gossip dissemination.")
    topology: Literal["random_regular", "ring", "complete"] = Field(default="random_regular")
    k: int = Field(default=3, ge=1, description="Degree for random_regular topology.")
    fanout: int = Field(default=2, ge=0, description="Peers per send (0 = no-delivery mode).")
    interval: float = Field(default=0.1, gt=0.0, description="Gossip send interval (s).")
    ttl: int = Field(default=6, ge=0, description="Configured minimum hop count for delta forwarding.")
    auto_ttl: bool = Field(
        default=True,
        description="When True, effective_ttl = max(ttl, topology_diameter).",
    )
    latency_median: float = Field(default=0.002, ge=0.0, description="Median network latency (s).")
    latency_sigma: float = Field(default=0.5, ge=0.0, description="Lognormal latency sigma.")
    loss_prob: float = Field(default=0.0, ge=0.0, le=1.0, description="Bernoulli drop probability.")
    max_deltas_per_msg: int = Field(default=200, ge=1, description="Max deltas per gossip message.")
    apply_cost_per_delta: float = Field(default=0.0, ge=0.0, description="Virtual apply cost (s).")
    conflict_policy: ConflictPolicy = Field(default=ConflictPolicy.REPAIR)
    repair_mode: RepairMode = Field(
        default=RepairMode.SLOT_AWARE,
        description="Task timing model for repair (`eager` or `slot_aware`).",
    )
    repair_overhead: RepairOverhead = Field(
        default=RepairOverhead.PER_ATTEMPT,
        description="Overhead charge cadence (`per_event` or `per_attempt`).",
    )
    repair_alpha: float = Field(default=1.0, ge=0.0, description="Per-job overhead multiplier for repair.")
    max_repairs_per_attempt: int = Field(
        default=8,
        ge=0,
        description="Cap on paid repair events per attempt (0 = unlimited).",
    )
    max_extension_factor: float = Field(
        default=2.0,
        ge=0.0,
        description="Cap on repair extension as multiple of base decision time (0 = unlimited).",
    )
    max_aborts_per_job: int = Field(default=20, ge=1, description="Abort cap before falling back.")
    gossip_content: GossipContent = Field(default=GossipContent.COMMIT_AND_RELEASE)
    release_notify_latency: float = Field(default=0.0, ge=0.0)
    sync_mode: SyncMode = Field(default=SyncMode.PER_JOB)
    periodic_sync_interval: float = Field(default=5.0, gt=0.0)
    delta_sample_rate: int = Field(default=20, ge=1, description="Sample 1 in N deltas for lifecycle.")
    disconnect_windows: list[tuple[int, float, float]] = Field(
        default_factory=list,
        description="Optional `(scheduler_id, t_start, t_end)` disconnect intervals.",
    )

    @model_validator(mode="after")
    def _check_disconnects(self) -> GossipConfig:
        for sid, t0, t1 in self.disconnect_windows:
            if sid < 0 or t1 < t0:
                raise ValueError(f"Invalid disconnect window {(sid, t0, t1)}")
        return self


@dataclass(frozen=True, slots=True)
class Delta:
    """Version-stamped machine state hint carried by Gossip."""

    machine: int
    seq: int
    free_cpu: float
    free_mem: float
    origin_scheduler: int
    hops: int = 0
    sample_id: int | None = None

    def forwarded(self) -> Delta:
        """Return a copy of this delta with `hops + 1`."""
        return Delta(
            machine=self.machine,
            seq=self.seq,
            free_cpu=self.free_cpu,
            free_mem=self.free_mem,
            origin_scheduler=self.origin_scheduler,
            hops=self.hops + 1,
            sample_id=self.sample_id,
        )


@dataclass(frozen=True, slots=True)
class GossipMessage:
    """Batch of deltas sent between two peer schedulers."""

    sender: int
    deltas: tuple[Delta, ...]


@dataclass(frozen=True, slots=True)
class Probe:
    """Measurement-only probe for G3 dissemination curves (never touches `view`)."""

    probe_id: int
    origin: int
    hops: int
    created_at: float


class GossipOutbox:
    """Per-scheduler outbox coalescing at most one delta (highest seq) per machine."""

    __slots__ = ("_by_machine", "coalesced_count")

    def __init__(self) -> None:
        self._by_machine: dict[int, Delta] = {}
        self.coalesced_count: int = 0

    def __len__(self) -> int:
        return len(self._by_machine)

    @property
    def is_empty(self) -> bool:
        return not self._by_machine

    def add(self, delta: Delta) -> bool:
        """Insert or coalesce `delta` if newer than existing entry for `delta.machine`."""
        existing = self._by_machine.get(delta.machine)
        if existing is None:
            self._by_machine[delta.machine] = delta
            return True
        if delta.seq > existing.seq:
            self._by_machine[delta.machine] = delta
            self.coalesced_count += 1
            return True
        return False

    def pop_batch(self, max_deltas: int) -> tuple[Delta, ...]:
        """Pop up to `max_deltas` newest deltas (highest seq first)."""
        if not self._by_machine:
            return ()
        ordered = sorted(
            self._by_machine.values(),
            key=lambda d: (d.seq, d.machine),
            reverse=True,
        )
        batch = tuple(ordered[:max_deltas])
        for d in batch:
            del self._by_machine[d.machine]
        return batch

    def clear(self) -> None:
        """Discard all queued deltas (used in `fanout=0` no-delivery mode)."""
        self._by_machine.clear()
