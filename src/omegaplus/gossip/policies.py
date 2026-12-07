"""Gossip mid-decision detection and reaction policies (PLAN §7.2, §7.6, A1 WP4)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING

from omegaplus.core.cellstate import LocalView
from omegaplus.core.rng import RNGManager
from omegaplus.core.transaction import TentativeAllocation, TentativeClaim, randomized_first_fit
from omegaplus.core.types import ClaimStatus, ConflictPolicy, OpType, RepairMode, RepairOverhead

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
    repair_fired: bool = False
    cap_hit_repairs: bool = False
    cap_hit_extension: bool = False
    retracted_placed: int = 0
    retracted_dropped: int = 0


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
    now: float = 0.0,
    repair_mode: RepairMode = RepairMode.SLOT_AWARE,
    repair_overhead: RepairOverhead = RepairOverhead.PER_ATTEMPT,
    max_repairs_per_attempt: int = 8,
    max_extension_factor: float = 2.0,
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
        base_decision = attempt.t_job + attempt.t_task * attempt.tasks_at_start
        if max_repairs_per_attempt > 0 and attempt.repairs_in_attempt >= max_repairs_per_attempt:
            return ReactionOutcome(
                infeasible_count=len(infeasible),
                repaired_placed=0,
                repaired_dropped=0,
                aborted=False,
                extra_commit_delay=0.0,
                cap_hit_repairs=True,
            )
        if max_extension_factor > 0.0 and attempt.extension_s >= max_extension_factor * base_decision - 1e-12:
            return ReactionOutcome(
                infeasible_count=len(infeasible),
                repaired_placed=0,
                repaired_dropped=0,
                aborted=False,
                extra_commit_delay=0.0,
                cap_hit_extension=True,
            )

        if repair_mode is RepairMode.EAGER:
            retract_claims: list[TentativeClaim] = []
            paid_claims = infeasible
        else:
            if attempt.t_task > 0.0:
                raw_k = (now - attempt.start_time - attempt.t_job) / attempt.t_task
                k_placed = min(attempt.tasks_at_start, max(0, int(math.floor(raw_k + 1e-9))))
            else:
                k_placed = (
                    attempt.tasks_at_start
                    if now >= attempt.start_time + attempt.t_job - 1e-12
                    else 0
                )
            retract_claims = [c for c in infeasible if c.slot_idx >= k_placed]
            paid_claims = [c for c in infeasible if c.slot_idx < k_placed]

        spec = attempt.job_state.spec
        retracted_placed = 0
        retracted_dropped = 0
        if retract_claims:
            for claim in retract_claims:
                attempt.tentative.retract_claim(claim)
            sub_idx = attempt.repair_sub_index
            attempt.repair_sub_index += 1
            retract_rng = rng_mgr.stream(
                OpType.PLACE_REPAIR,
                scheduler_id=scheduler_id,
                job_id=spec.job_id,
                attempt_no=attempt.job_state.attempts,
                sub_index=sub_idx,
            )
            r_created, r_unplaced = randomized_first_fit(
                view=view,
                tentative=attempt.tentative,
                task_indices=[c.task_idx for c in retract_claims],
                task_cpu=spec.cpu,
                task_mem=spec.mem,
                txn_base_seq=attempt.txn_base,
                rng=retract_rng,
                slot_indices={c.task_idx: c.slot_idx for c in retract_claims},
            )
            retracted_placed = len(r_created)
            retracted_dropped = len(r_unplaced)
            attempt.n_nofit += retracted_dropped

        repaired_placed = 0
        repaired_dropped = 0
        extra = 0.0
        repair_fired = False
        if paid_claims:
            for claim in paid_claims:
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
                task_indices=[c.task_idx for c in paid_claims],
                task_cpu=spec.cpu,
                task_mem=spec.mem,
                txn_base_seq=attempt.txn_base,
                rng=repair_rng,
                slot_indices={c.task_idx: c.slot_idx for c in paid_claims},
            )
            repaired_placed = len(created)
            repaired_dropped = len(unplaced)
            attempt.n_replaced += repaired_dropped

            if repair_overhead is RepairOverhead.PER_EVENT:
                overhead = repair_alpha * attempt.t_job
            else:
                overhead = (repair_alpha * attempt.t_job) if not attempt.overhead_charged else 0.0
                attempt.overhead_charged = True
            extra = overhead + attempt.t_task * len(paid_claims)
            attempt.repair_extra += extra
            repair_fired = True

        return ReactionOutcome(
            infeasible_count=len(infeasible),
            repaired_placed=repaired_placed,
            repaired_dropped=repaired_dropped,
            aborted=False,
            extra_commit_delay=extra,
            repair_fired=repair_fired,
            cap_hit_repairs=False,
            cap_hit_extension=False,
            retracted_placed=retracted_placed,
            retracted_dropped=retracted_dropped,
        )

    raise ValueError(f"Unsupported conflict_policy: {policy}")  # pragma: no cover
