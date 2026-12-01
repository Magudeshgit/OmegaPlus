"""Base scheduler types and job runtime state."""

from __future__ import annotations

from dataclasses import dataclass

from omegaplus.core.types import AttemptTrigger, JobKind


@dataclass(frozen=True, slots=True)
class JobSpec:
    """Immutable job specification (PLAN §7.5)."""

    job_id: int
    kind: JobKind
    submit_time: float
    n_tasks: int
    cpu: float
    mem: float
    duration: float


@dataclass(slots=True)
class JobState:
    """Mutable per-job scheduling state tracked by a scheduler."""

    spec: JobSpec
    unplaced_tasks: int
    attempts: int = 0
    next_trigger: AttemptTrigger = AttemptTrigger.FIRST
    placed_once: bool = False
