"""Tentative claim tracking and randomized first-fit placement (PLAN §7.2–7.3)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable

import numpy as np

from omegaplus.core.types import ClaimStatus

if TYPE_CHECKING:
    from omegaplus.core.cellstate import LocalView


@dataclass(slots=True)
class TentativeClaim:
    """Single task placement claim within a scheduling attempt."""

    task_idx: int
    machine: int
    cpu: float
    mem: float
    base_seq: int
    status: ClaimStatus = ClaimStatus.ACTIVE
    slot_idx: int = -1

    def __post_init__(self) -> None:
        if self.slot_idx < 0:
            self.slot_idx = self.task_idx


@dataclass(slots=True)
class TentativeAllocation:
    """Tracks an attempt's ACTIVE/REPLACED claims and sparse tentative machine load."""

    claims: list[TentativeClaim] = field(default_factory=list)
    load_cpu: dict[int, float] = field(default_factory=dict)
    load_mem: dict[int, float] = field(default_factory=dict)

    def add_claim(self, claim: TentativeClaim) -> None:
        """Register an ACTIVE claim and add its resources to `tentative_load`."""
        if claim.status is not ClaimStatus.ACTIVE:
            raise ValueError(f"New claim must be ACTIVE, got {claim.status}")
        self.claims.append(claim)
        m = claim.machine
        self.load_cpu[m] = self.load_cpu.get(m, 0.0) + claim.cpu
        self.load_mem[m] = self.load_mem.get(m, 0.0) + claim.mem

    def _remove_load(self, claim: TentativeClaim) -> None:
        m = claim.machine
        new_cpu = self.load_cpu.get(m, 0.0) - claim.cpu
        new_mem = self.load_mem.get(m, 0.0) - claim.mem
        if new_cpu <= 1e-12 and new_mem <= 1e-12:
            self.load_cpu.pop(m, None)
            self.load_mem.pop(m, None)
        else:
            self.load_cpu[m] = max(0.0, new_cpu)
            self.load_mem[m] = max(0.0, new_mem)

    def replace_claim(self, claim: TentativeClaim) -> None:
        """Transition an ACTIVE claim to REPLACED and remove its load."""
        if claim.status is not ClaimStatus.ACTIVE:
            raise ValueError(f"Only ACTIVE claims can be replaced, got {claim.status}")
        claim.status = ClaimStatus.REPLACED
        self._remove_load(claim)

    def retract_claim(self, claim: TentativeClaim) -> None:
        """Transition an ACTIVE unplaced-slot claim to RETRACTED and remove its load."""
        if claim.status is not ClaimStatus.ACTIVE:
            raise ValueError(f"Only ACTIVE claims can be retracted, got {claim.status}")
        claim.status = ClaimStatus.RETRACTED
        self._remove_load(claim)

    def active_claims(self) -> list[TentativeClaim]:
        """Return ACTIVE claims in placement order (committed at transaction end)."""
        return [c for c in self.claims if c.status is ClaimStatus.ACTIVE]

    def available_on(self, view: LocalView, machine: int) -> tuple[float, float]:
        """Return `(available_cpu, available_mem)` on `machine` per PLAN §7.2."""
        avail_cpu = max(0.0, float(view.free_cpu[machine]) - self.load_cpu.get(machine, 0.0))
        avail_mem = max(0.0, float(view.free_mem[machine]) - self.load_mem.get(machine, 0.0))
        return avail_cpu, avail_mem

    def verify_load_invariant(self) -> None:
        """Assert that `load_cpu`/`load_mem` match the exact sum of ACTIVE claims."""
        expected_cpu: dict[int, float] = {}
        expected_mem: dict[int, float] = {}
        for c in self.claims:
            if c.status is ClaimStatus.ACTIVE:
                expected_cpu[c.machine] = expected_cpu.get(c.machine, 0.0) + c.cpu
                expected_mem[c.machine] = expected_mem.get(c.machine, 0.0) + c.mem
        all_machines = set(expected_cpu) | set(self.load_cpu)
        for m in all_machines:
            assert abs(self.load_cpu.get(m, 0.0) - expected_cpu.get(m, 0.0)) <= 1e-9
            assert abs(self.load_mem.get(m, 0.0) - expected_mem.get(m, 0.0)) <= 1e-9


def randomized_first_fit(
    view: LocalView,
    tentative: TentativeAllocation,
    task_indices: Iterable[int],
    task_cpu: float,
    task_mem: float,
    txn_base_seq: np.ndarray,
    rng: np.random.Generator,
    slot_indices: dict[int, int] | None = None,
) -> tuple[list[TentativeClaim], list[int]]:
    """Place tasks onto `view` using sparse Fisher-Yates randomized first-fit.

    Matches Scala `Scheduler.scheduleJob` semantics: machines that fit a task stay
    in the candidate pool so multi-task co-location on a machine is allowed; machines
    that cannot fit a task are swapped out of the remaining pool without replacement.

    Returns `(created_claims, unplaced_task_indices)`.
    """
    n_machines = view.n_machines
    if not tentative.load_cpu and not bool(
        np.any((view.free_cpu >= task_cpu) & (view.free_mem >= task_mem))
    ):
        unplaced = list(task_indices)
        return [], unplaced

    remaining = n_machines
    swaps: dict[int, int] = {}
    created: list[TentativeClaim] = []
    unplaced: list[int] = []

    task_iter = iter(task_indices)
    for task_idx in task_iter:
        placed = False
        while remaining > 0:
            pick = int(rng.integers(0, remaining))
            machine = swaps.get(pick, pick)
            avail_cpu, avail_mem = tentative.available_on(view, machine)
            if avail_cpu >= task_cpu and avail_mem >= task_mem:
                claim = TentativeClaim(
                    task_idx=task_idx,
                    machine=machine,
                    cpu=task_cpu,
                    mem=task_mem,
                    base_seq=int(txn_base_seq[machine]),
                    slot_idx=slot_indices[task_idx] if slot_indices is not None else task_idx,
                )
                tentative.add_claim(claim)
                created.append(claim)
                placed = True
                break
            last_machine = swaps.get(remaining - 1, remaining - 1)
            swaps[pick] = last_machine
            remaining -= 1

        if not placed:
            unplaced.append(task_idx)
            unplaced.extend(task_iter)
            break

    return created, unplaced
