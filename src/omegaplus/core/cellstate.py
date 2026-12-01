"""Authoritative master CellState, private LocalView, and OCC commit logic (PLAN §7.1–7.3)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np

from omegaplus.core.transaction import TentativeClaim
from omegaplus.core.types import ClaimStatus, ConflictMode, TxnMode


@dataclass(frozen=True, slots=True)
class ChangeNotice:
    """Authoritative notice emitted when master machine state actually changes."""

    machine: int
    seq: int
    free_cpu: float
    free_mem: float
    time: float


@dataclass(frozen=True, slots=True)
class StateHint:
    """Read-only authoritative snapshot hint for a machine where a claim was rejected."""

    machine: int
    seq: int
    free_cpu: float
    free_mem: float


@dataclass(frozen=True, slots=True)
class RejectedClaimInfo:
    """Per-rejected-claim detail preserving whether coarse conflict was spurious."""

    claim: TentativeClaim
    spurious_coarse: bool = False


@dataclass(slots=True)
class CommitResult:
    """Outcome of `CellState.apply_claims`."""

    accepted: list[TentativeClaim]
    rejected: list[RejectedClaimInfo]
    change_notices: list[ChangeNotice]
    state_hints: list[StateHint]


class LocalView:
    """Private scheduler copy of cluster state; never shared by reference."""

    __slots__ = ("free_cpu", "free_mem", "seq", "view_time")

    def __init__(
        self,
        free_cpu: np.ndarray,
        free_mem: np.ndarray,
        seq: np.ndarray,
        view_time: np.ndarray,
    ) -> None:
        self.free_cpu = free_cpu
        self.free_mem = free_mem
        self.seq = seq
        self.view_time = view_time

    @property
    def n_machines(self) -> int:
        return int(self.free_cpu.shape[0])

    def copy(self) -> LocalView:
        """Return an independent deep copy of all arrays."""
        return LocalView(
            free_cpu=self.free_cpu.copy(),
            free_mem=self.free_mem.copy(),
            seq=self.seq.copy(),
            view_time=self.view_time.copy(),
        )

    def update_from_delta(
        self,
        machine: int,
        seq: int,
        free_cpu: float,
        free_mem: float,
        time: float,
    ) -> bool:
        """Apply delta iff `seq > view.seq[machine]` (highest authoritative seq wins)."""
        if seq > int(self.seq[machine]):
            self.free_cpu[machine] = free_cpu
            self.free_mem[machine] = free_mem
            self.seq[machine] = seq
            self.view_time[machine] = time
            return True
        return False


class CellState:
    """Authoritative struct-of-arrays master cluster state and OCC validator."""

    def __init__(
        self,
        n_machines: int,
        cpus_per_machine: float = 16.0,
        mem_per_machine: float = 64.0,
        *,
        debug: bool = True,
    ) -> None:
        if n_machines <= 0:
            raise ValueError(f"n_machines must be > 0, got {n_machines}")
        if cpus_per_machine <= 0.0 or mem_per_machine <= 0.0:
            raise ValueError("Machine CPU and memory capacities must be > 0")

        self.n_machines = n_machines
        self.cpus_per_machine = float(cpus_per_machine)
        self.mem_per_machine = float(mem_per_machine)
        self.debug = debug

        self.free_cpu = np.full(n_machines, self.cpus_per_machine, dtype=np.float64)
        self.free_mem = np.full(n_machines, self.mem_per_machine, dtype=np.float64)
        self.seq = np.zeros(n_machines, dtype=np.int64)
        self.last_change_time = np.zeros(n_machines, dtype=np.float64)
        self.change_counter: int = 0

    def assert_invariants(self) -> None:
        """Assert `0 <= free_* <= capacity` across all machines (PLAN §7.3)."""
        eps = 1e-9
        if not (
            np.all(self.free_cpu >= -eps)
            and np.all(self.free_cpu <= self.cpus_per_machine + eps)
            and np.all(self.free_mem >= -eps)
            and np.all(self.free_mem <= self.mem_per_machine + eps)
        ):
            raise AssertionError("CellState resource bounds invariant violated")

    def snapshot(self, now: float) -> LocalView:
        """Capture an isolated private `LocalView` copy of current master state."""
        return LocalView(
            free_cpu=self.free_cpu.copy(),
            free_mem=self.free_mem.copy(),
            seq=self.seq.copy(),
            view_time=np.full(self.n_machines, float(now), dtype=np.float64),
        )

    def apply_claims(
        self,
        claims: Sequence[TentativeClaim],
        conflict_mode: ConflictMode,
        txn_mode: TxnMode,
        now: float,
        *,
        txn_base: np.ndarray | None = None,
    ) -> CommitResult:
        """Atomically validate and apply ACTIVE claims under OCC rules (PLAN §7.3)."""
        for claim in claims:
            if claim.status is not ClaimStatus.ACTIVE:
                raise ValueError(f"Only ACTIVE claims may be committed, got {claim.status}")
            if claim.cpu < 0.0 or claim.mem < 0.0:
                raise ValueError("Claim resource amounts must be non-negative")
            if not (0 <= claim.machine < self.n_machines):
                raise IndexError(f"Machine index out of bounds: {claim.machine}")

        now_f = float(now)
        accepted: list[TentativeClaim] = []
        rejected: list[RejectedClaimInfo] = []
        pre_commit_seq: dict[int, int] = {}
        saved_lct: dict[int, float] = {}
        saved_free_cpu: dict[int, float] = {}
        saved_free_mem: dict[int, float] = {}
        changed_machines: set[int] = set()
        rejected_machines: set[int] = set()

        for claim in claims:
            m = claim.machine
            if m not in pre_commit_seq:
                pre_commit_seq[m] = int(self.seq[m])
                saved_lct[m] = float(self.last_change_time[m])
                saved_free_cpu[m] = float(self.free_cpu[m])
                saved_free_mem[m] = float(self.free_mem[m])

            cap_ok = bool(
                self.free_cpu[m] >= claim.cpu and self.free_mem[m] >= claim.mem
            )
            if conflict_mode is ConflictMode.FINE:
                ok = cap_ok
                spurious_coarse = False
            elif conflict_mode is ConflictMode.COARSE:
                expected_seq = int(txn_base[m]) if txn_base is not None else claim.base_seq
                seq_unchanged = pre_commit_seq[m] == expected_seq
                ok = seq_unchanged and cap_ok
                spurious_coarse = (not seq_unchanged) and cap_ok
            else:  # pragma: no cover
                raise ValueError(f"Unsupported conflict_mode: {conflict_mode}")

            if ok:
                self.free_cpu[m] -= claim.cpu
                self.free_mem[m] -= claim.mem
                self.seq[m] += 1
                self.last_change_time[m] = now_f
                self.change_counter += 1
                accepted.append(claim)
                changed_machines.add(m)
            else:
                rejected.append(RejectedClaimInfo(claim=claim, spurious_coarse=spurious_coarse))
                rejected_machines.add(m)

        if txn_mode is TxnMode.GANG and rejected and accepted:
            self.change_counter -= len(accepted)
            for m, orig_seq in pre_commit_seq.items():
                self.free_cpu[m] = saved_free_cpu[m]
                self.free_mem[m] = saved_free_mem[m]
                self.seq[m] = orig_seq
                self.last_change_time[m] = saved_lct[m]
            rejected_machines.update(changed_machines)
            changed_machines.clear()
            # Keep original claim order in rejected for deterministic reporting.
            rejected_by_id = {id(r.claim): r for r in rejected}
            rejected = [
                rejected_by_id.get(id(c), RejectedClaimInfo(claim=c, spurious_coarse=False))
                for c in claims
            ]
            accepted = []

        change_notices = [
            ChangeNotice(
                machine=m,
                seq=int(self.seq[m]),
                free_cpu=float(self.free_cpu[m]),
                free_mem=float(self.free_mem[m]),
                time=now_f,
            )
            for m in sorted(changed_machines)
        ]
        state_hints = [
            StateHint(
                machine=m,
                seq=int(self.seq[m]),
                free_cpu=float(self.free_cpu[m]),
                free_mem=float(self.free_mem[m]),
            )
            for m in sorted(rejected_machines - changed_machines)
        ]

        if self.debug:
            self.assert_invariants()

        return CommitResult(
            accepted=accepted,
            rejected=rejected,
            change_notices=change_notices,
            state_hints=state_hints,
        )

    def release(self, machine: int, cpu: float, mem: float, now: float) -> ChangeNotice:
        """Free a completed task's resources and bump machine version `seq`."""
        if not (0 <= machine < self.n_machines):
            raise IndexError(f"Machine index out of bounds: {machine}")
        now_f = float(now)
        self.free_cpu[machine] += cpu
        self.free_mem[machine] += mem
        self.seq[machine] += 1
        self.last_change_time[machine] = now_f
        self.change_counter += 1
        if self.debug:
            self.assert_invariants()
        return ChangeNotice(
            machine=machine,
            seq=int(self.seq[machine]),
            free_cpu=float(self.free_cpu[machine]),
            free_mem=float(self.free_mem[machine]),
            time=now_f,
        )
