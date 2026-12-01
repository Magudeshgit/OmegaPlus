"""Base scheduler types, job runtime state, prefill, and routing helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable, Protocol

import numpy as np

from omegaplus.core.cellstate import CellState, ChangeNotice
from omegaplus.core.engine import EventEngine
from omegaplus.core.transaction import TentativeAllocation, randomized_first_fit
from omegaplus.core.types import AttemptTrigger, ConflictMode, EventKind, JobKind, TxnMode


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


class JobReceiver(Protocol):
    """Minimal scheduler interface used by workload arrival dispatchers."""

    def submit_job(self, spec: JobSpec) -> None: ...


class InitialTaskLike(Protocol):
    """Minimal interface for initial cluster prefill tasks."""

    cpu: float
    mem: float
    residual_duration: float


def prefill_cell_state(
    cell: CellState,
    initial_tasks: Iterable[InitialTaskLike],
    engine: EventEngine,
    rng: np.random.Generator,
    *,
    release_source_id: int = 0,
    on_release: Callable[[ChangeNotice], None] | None = None,
) -> int:
    """Populate `cell` with initial running tasks via randomized first-fit.

    Returns the number of initial tasks successfully placed.
    """
    view = cell.snapshot(engine.now)
    txn_base = view.seq.copy()
    tentative = TentativeAllocation()
    placed = 0

    def _release(payload: tuple[int, float, float]) -> None:
        notice = cell.release(payload[0], payload[1], payload[2], engine.now)
        if on_release is not None:
            on_release(notice)

    for idx, task in enumerate(initial_tasks):
        if task.cpu > cell.cpus_per_machine or task.mem > cell.mem_per_machine:
            continue
        claims, _unplaced = randomized_first_fit(
            view=view,
            tentative=tentative,
            task_indices=(idx,),
            task_cpu=task.cpu,
            task_mem=task.mem,
            txn_base_seq=txn_base,
            rng=rng,
        )
        if not claims:
            continue
        res = cell.apply_claims(
            claims, ConflictMode.FINE, TxnMode.INCREMENTAL, engine.now
        )
        for claim in res.accepted:
            placed += 1
            engine.schedule(
                max(1e-9, float(task.residual_duration)),
                EventKind.TASK_END,
                release_source_id,
                _release,
                (claim.machine, claim.cpu, claim.mem),
            )
    return placed


def schedule_job_arrivals(
    engine: EventEngine,
    jobs: Iterable[JobSpec],
    *,
    batch_schedulers: list[JobReceiver],
    service_schedulers: list[JobReceiver],
    source_id: int = 0,
) -> int:
    """Schedule JOB_ARRIVAL events with `job_id % N` hash-based load balancing (PLAN M2)."""
    if not batch_schedulers or not service_schedulers:
        raise ValueError("Both batch_schedulers and service_schedulers must be non-empty")
    count = 0
    for job in jobs:
        pool = batch_schedulers if job.kind is JobKind.BATCH else service_schedulers
        target = pool[job.job_id % len(pool)]
        engine.schedule_at(
            job.submit_time,
            EventKind.JOB_ARRIVAL,
            source_id,
            lambda payload: payload[0].submit_job(payload[1]),
            (target, job),
        )
        count += 1
    return count
