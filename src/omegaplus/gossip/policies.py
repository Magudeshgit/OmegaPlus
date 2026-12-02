"""Gossip mid-decision detection and reaction policies (PLAN §7.2, §7.6)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from omegaplus.core.cellstate import LocalView
from omegaplus.core.rng import RNGManager
from omegaplus.core.transaction import TentativeAllocation, TentativeClaim, randomized_first_fit
from omegaplus.core.types import ClaimStatus, ConflictPolicy, OpType

if TYPE_CHECKING:
    from omegaplus.schedulers.omega import ActiveAttempt


@dataclass(frozen=True, slots=True)
class ReactionOutcome:
    """Result of applying a conflict reaction policy to infeasible tentative claims."""

    infeasible_count: int
    repaired_placed: int
    repaired_dropped: int
    aborted: bool
    extra_commit_delay: float


def find_infeasible_claims(
    view: LocalView,
    tentative: TentativeAllocation,
    touched_machines: set[int],
) -> list[TentativeClaim]:
    """Identify most-recently-placed ACTIVE claims on `touched_machines` exceeding `view.free`."""
    infeasible: list[TentativeClaim] = []
    for m in sorted(touched_machines):
        load_cpu = tentative.load_cpu.get(m, 0.0)
        load_mem = tentative.load_mem.get(m, 0.0)
        free_cpu = float(view.free_cpu[m])
        free_mem = float(view.free_mem[m])
        if load_cpu <= free_cpu + 1e-12 and load_mem <= free_mem + 1e-12:
            continue

        # Walk ACTIVE claims on machine m from most recent to oldest.
        for claim in reversed(tentative.claims):
            if claim.machine == m and claim.status is ClaimStatus.ACTIVE:
                infeasible.append(claim)
                load_cpu -= claim.cpu
                load_mem -= claim.mem
                if load_cpu <= free_cpu + 1e-12 and load_mem <= free_mem + 1e-12:
                    break
    return infeasible


def apply_reaction_policy(
    *,
    policy: ConflictPolicy,
    scheduler_id: int,
    attempt: ActiveAttempt,
    view: LocalView,
    touched_machines: set[int],
    rng_mgr: RNGManager,
    repair_alpha: float,
    aborts_so_far: int,
    max_aborts_per_job: int,
) -> ReactionOutcome:
    """Detect infeasible ACTIVE claims and execute `no_reaction`, `repair`, or `abort_restart`."""
    infeasible = find_infeasible_claims(view, attempt.tentative, touched_machines)
    if not infeasible:
        return ReactionOutcome(
            infeasible_count=0,
            repaired_placed=0,
            repaired_dropped=0,
            aborted=False,
            extra_commit_delay=0.0,
        )

    if policy is ConflictPolicy.NO_REACTION:
        return ReactionOutcome(
            infeasible_count=len(infeasible),
            repaired_placed=0,
            repaired_dropped=0,
            aborted=False,
            extra_commit_delay=0.0,
        )

    if policy is ConflictPolicy.ABORT_RESTART:
        if aborts_so_far < max_aborts_per_job:
            return ReactionOutcome(
                infeasible_count=len(infeasible),
                repaired_placed=0,
                repaired_dropped=0,
                aborted=True,
                extra_commit_delay=0.0,
            )
        return ReactionOutcome(
            infeasible_count=len(infeasible),
            repaired_placed=0,
            repaired_dropped=0,
            aborted=False,
            extra_commit_delay=0.0,
        )

    if policy is ConflictPolicy.REPAIR:
        spec = attempt.job_state.spec
        for claim in infeasible:
            attempt.tentative.replace_claim(claim)

        sub_idx = attempt.repair_sub_index
        attempt.repair_sub_index += 1
        repair_rng = rng_mgr.stream(
            OpType.PLACE_REPAIR,
            scheduler_id=scheduler_id,
            job_id=spec.job_id,
            attempt_no=attempt.job_state.attempts,
            sub_index=sub_idx,
        )
        created, unplaced = randomized_first_fit(
            view=view,
            tentative=attempt.tentative,
            task_indices=[c.task_idx for c in infeasible],
            task_cpu=spec.cpu,
            task_mem=spec.mem,
            txn_base_seq=attempt.txn_base,
            rng=repair_rng,
        )
        attempt.n_replaced += len(unplaced)
        extra = repair_alpha * attempt.t_job + attempt.t_task * len(infeasible)
        attempt.repair_extra += extra
        return ReactionOutcome(
            infeasible_count=len(infeasible),
            repaired_placed=len(created),
            repaired_dropped=len(unplaced),
            aborted=False,
            extra_commit_delay=extra,
        )

    raise ValueError(f"Unsupported conflict_policy: {policy}")  # pragma: no cover
