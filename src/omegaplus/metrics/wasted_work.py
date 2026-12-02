"""Exclusive scheduling work-accounting and outcome helpers (PLAN §9.1)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from omegaplus.core.types import OutcomeLabel
from omegaplus.metrics.collectors import JobRecord


@dataclass(frozen=True, slots=True)
class WorkBreakdown:
    """Exclusive cause-bucket summary and assumption-free companions (PLAN §9.1)."""

    productive: float
    conflict_waste: float
    conflict_spurious: float
    reaction_waste: float
    capacity_work: float
    total_work: float
    stale_waste: float
    stale_waste_fraction: float
    attempts_per_job: float
    aborts_per_job: float
    repairs_per_job: float
    placements_per_task: float


def compute_work_breakdown(
    jobs: Iterable[JobRecord],
    *,
    scheduler_busy_time: dict[int, float] | None = None,
    tasks_placed: int | None = None,
    total_placements: int | None = None,
) -> WorkBreakdown:
    """Aggregate exclusive work buckets across `jobs` and verify `total_work = sum(buckets)`."""
    productive = 0.0
    conflict_waste = 0.0
    conflict_spurious = 0.0
    reaction_waste = 0.0
    capacity_work = 0.0
    n_jobs = 0
    total_attempts = 0
    total_aborts = 0
    total_repairs = 0
    placed_tasks_est = 0

    for rec in jobs:
        n_jobs += 1
        productive += rec.work_productive
        conflict_waste += rec.work_conflict
        conflict_spurious += rec.work_conflict_spurious
        reaction_waste += rec.work_reaction
        capacity_work += rec.work_capacity
        total_attempts += rec.attempts
        total_aborts += rec.aborts
        total_repairs += rec.repairs
        if rec.outcome is OutcomeLabel.FULLY_PLACED:
            placed_tasks_est += rec.n_tasks

    total_work = (
        productive + conflict_waste + conflict_spurious + reaction_waste + capacity_work
    )
    if scheduler_busy_time is not None:
        total_sched_busy = sum(scheduler_busy_time.values())
        assert abs(total_work - total_sched_busy) <= 1e-6, (
            f"Work accounting identity violated: sum(buckets)={total_work} != "
            f"scheduler_busy_time={total_sched_busy}"
        )

    stale_waste = conflict_waste + reaction_waste
    stale_waste_fraction = stale_waste / total_work if total_work > 0.0 else 0.0

    denom_jobs = max(n_jobs, 1)
    denom_tasks = tasks_placed if tasks_placed is not None else placed_tasks_est
    placements = total_placements if total_placements is not None else denom_tasks

    return WorkBreakdown(
        productive=productive,
        conflict_waste=conflict_waste,
        conflict_spurious=conflict_spurious,
        reaction_waste=reaction_waste,
        capacity_work=capacity_work,
        total_work=total_work,
        stale_waste=stale_waste,
        stale_waste_fraction=stale_waste_fraction,
        attempts_per_job=total_attempts / denom_jobs if n_jobs else 0.0,
        aborts_per_job=total_aborts / denom_jobs if n_jobs else 0.0,
        repairs_per_job=total_repairs / denom_jobs if n_jobs else 0.0,
        placements_per_task=(placements / denom_tasks) if denom_tasks > 0 else 0.0,
    )
