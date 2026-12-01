"""WorkloadSource protocol and shared workload dataclasses (PLAN §7.5)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Iterator, NamedTuple, Protocol

import numpy as np

from omegaplus.core.types import JobKind
from omegaplus.schedulers.base import JobSpec

__all__ = ["CellCapacity", "InitialTask", "JobSpec", "WorkloadSource"]


class CellCapacity(NamedTuple):
    """Machine count and per-machine capacities passed to `WorkloadSource.initial_tasks`."""

    n_machines: int
    cpus_per_machine: float
    mem_per_machine: float


@dataclass(frozen=True, slots=True)
class InitialTask:
    """Single task pre-populated into the cluster at `t = 0`."""

    task_id: int
    kind: JobKind
    cpu: float
    mem: float
    residual_duration: float


class WorkloadSource(Protocol):
    """Plug-in interface for synthetic and trace-based workloads (PLAN §7.5)."""

    name: str

    def initial_tasks(
        self,
        cell_capacity: CellCapacity | tuple[int, float, float],
        target_util: float,
        rng: np.random.Generator,
    ) -> Iterable[InitialTask]: ...

    def jobs(
        self,
        t_start: float,
        t_end: float,
        rng: np.random.Generator,
    ) -> Iterator[JobSpec]: ...

    def describe(self) -> dict[str, Any]: ...
