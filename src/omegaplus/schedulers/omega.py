"""Omega shared-state optimistic scheduler implementation (PLAN §7.2–7.3)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

import numpy as np

from omegaplus.core.cellstate import CellState, LocalView
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.transaction import TentativeAllocation, randomized_first_fit
from omegaplus.core.types import (
    AttemptTrigger,
    ConflictMode,
    EventKind,
    JobKind,
    OpType,
    OutcomeLabel,
    TxnMode,
)
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec, JobState


@dataclass(slots=True)
class ActiveAttempt:
    """State of the single job scheduling attempt currently in flight on a scheduler."""

    job_state: JobState
    token: int
    trigger: AttemptTrigger
    start_time: float
    t_job: float
    t_task: float
    tasks_at_start: int
    n_nofit: int
    tentative: TentativeAllocation
    txn_base: np.ndarray
    n_replaced: int = 0
    repair_extra: float = 0.0


class OmegaScheduler:
    """Parallel shared-state Omega scheduler operating over private LocalView copies."""

    def __init__(
        self,
        *,
        scheduler_id: int,
        name: str,
        engine: EventEngine,
        cell: CellState,
        rng_mgr: RNGManager,
        collector: MetricsCollector,
        conflict_mode: ConflictMode = ConflictMode.FINE,
        txn_mode: TxnMode = TxnMode.INCREMENTAL,
        t_job_by_kind: dict[JobKind, float] | None = None,
        t_task_by_kind: dict[JobKind, float] | None = None,
        max_attempts: int = 1000,
        nofit_backoff: float = 1.0,
        source_id: int | None = None,
        release_source_id: int = 0,
    ) -> None:
        self.scheduler_id = scheduler_id
        self.name = name
        self.engine = engine
        self.cell = cell
        self.rng_mgr = rng_mgr
        self.collector = collector
        self.conflict_mode = conflict_mode
        self.txn_mode = txn_mode
        self.t_job_by_kind = t_job_by_kind or {JobKind.BATCH: 0.1, JobKind.SERVICE: 0.1}
        self.t_task_by_kind = t_task_by_kind or {JobKind.BATCH: 0.005, JobKind.SERVICE: 0.005}
        self.max_attempts = max_attempts
        self.nofit_backoff = nofit_backoff
        self.source_id = source_id if source_id is not None else scheduler_id + 1
        self.release_source_id = release_source_id

        self.pending_queue: deque[JobState] = deque()
        self.busy: bool = False
        self.view: LocalView | None = None
        self.txn_base: np.ndarray | None = None
        self.active_attempt: ActiveAttempt | None = None

    def sync_view(self, now: float) -> LocalView:
        """Refresh private `view` from authoritative master `CellState`."""
        self.view = self.cell.snapshot(now)
        return self.view

    def submit_job(self, spec: JobSpec) -> None:
        """Accept a newly arrived job into this scheduler's FIFO queue."""
        if spec.n_tasks <= 0:
            raise ValueError(f"Job {spec.job_id} must have n_tasks > 0, got {spec.n_tasks}")
        self.collector.register_job(
            job_id=spec.job_id,
            kind=spec.kind,
            n_tasks=spec.n_tasks,
            submit_time=spec.submit_time,
            scheduler_id=self.scheduler_id,
        )
        job_state = JobState(spec=spec, unplaced_tasks=spec.n_tasks)
        self.pending_queue.append(job_state)
        self._try_start_next()

    def _requeue_backoff(self, job_state: JobState) -> None:
        self.pending_queue.append(job_state)
        self._try_start_next()

    def _try_start_next(self) -> None:
        if self.busy or not self.pending_queue:
            return
        job_state = self.pending_queue.popleft()
        self._start_attempt(job_state)

    def _start_attempt(self, job_state: JobState) -> None:
        now = self.engine.now
        spec = job_state.spec
        rec = self.collector.jobs[spec.job_id]
        if rec.first_attempt_time is None:
            rec.first_attempt_time = now

        job_state.attempts += 1
        trigger = job_state.next_trigger
        view = self.sync_view(now)
        txn_base = view.seq.copy()
        self.txn_base = txn_base

        op_type = OpType.PLACE_INITIAL if job_state.attempts == 1 else OpType.PLACE_RETRY
        rng = self.rng_mgr.stream(
            op_type,
            scheduler_id=self.scheduler_id,
            job_id=spec.job_id,
            attempt_no=job_state.attempts,
        )

        tentative = TentativeAllocation()
        tasks_at_start = job_state.unplaced_tasks
        _claims, unplaced = randomized_first_fit(
            view=view,
            tentative=tentative,
            task_indices=range(tasks_at_start),
            task_cpu=spec.cpu,
            task_mem=spec.mem,
            txn_base_seq=txn_base,
            rng=rng,
        )

        t_job = self.t_job_by_kind[spec.kind]
        t_task = self.t_task_by_kind[spec.kind]
        decision_time = t_job + t_task * tasks_at_start
        token = self.engine.allocate_token()

        self.active_attempt = ActiveAttempt(
            job_state=job_state,
            token=token,
            trigger=trigger,
            start_time=now,
            t_job=t_job,
            t_task=t_task,
            tasks_at_start=tasks_at_start,
            n_nofit=len(unplaced),
            tentative=tentative,
            txn_base=txn_base,
        )
        self.busy = True
        self.engine.schedule(
            decision_time,
            EventKind.COMMIT,
            self.source_id,
            self._on_commit,
            token,
            token=token,
        )

    def _compute_staleness_stats(
        self,
        machines: list[int],
        view: LocalView,
        txn_base: np.ndarray,
        now: float,
    ) -> tuple[int, int, float, float]:
        if not machines:
            return 0, 0, 0.0, 0.0
        base_lag = 0
        view_lag = 0
        ages: list[float] = []
        for m in machines:
            master_seq = int(self.cell.seq[m])
            if master_seq > int(txn_base[m]):
                base_lag += 1
            if master_seq > int(view.seq[m]):
                view_lag += 1
                ages.append(max(0.0, now - float(view.view_time[m])))
            else:
                ages.append(0.0)
        return base_lag, view_lag, float(sum(ages) / len(ages)), float(max(ages))

    def _on_commit(self, token: int) -> None:
        attempt = self.active_attempt
        if attempt is None or attempt.token != token:
            return

        now = self.engine.now
        self.busy = False
        self.active_attempt = None
        job_state = attempt.job_state
        spec = job_state.spec
        rec = self.collector.jobs[spec.job_id]
        view = self.view
        assert view is not None

        active_claims = attempt.tentative.active_claims()
        if self.collector.record_attempts:
            target_machines = sorted({c.machine for c in active_claims})
            base_lag, view_lag, age_mean, age_max = self._compute_staleness_stats(
                target_machines, view, attempt.txn_base, now
            )
        else:
            base_lag = view_lag = 0
            age_mean = age_max = 0.0

        n_accepted = 0
        n_rejected_conflict = 0
        n_rejected_spurious = 0

        if active_claims:
            commit_res = self.cell.apply_claims(
                active_claims,
                self.conflict_mode,
                self.txn_mode,
                now,
                txn_base=attempt.txn_base,
            )
            n_accepted = len(commit_res.accepted)
            for rej in commit_res.rejected:
                if rej.spurious_coarse:
                    n_rejected_spurious += 1
                else:
                    n_rejected_conflict += 1

            for claim in commit_res.accepted:
                job_state.unplaced_tasks -= 1
                self.engine.schedule(
                    spec.duration,
                    EventKind.TASK_END,
                    self.release_source_id,
                    self._on_task_end,
                    (claim.machine, claim.cpu, claim.mem),
                )
            if n_accepted > 0:
                job_state.placed_once = True

        n_rejected_total = n_rejected_conflict + n_rejected_spurious
        self.collector.record_completed_attempt(
            job_id=spec.job_id,
            scheduler_id=self.scheduler_id,
            attempt_no=job_state.attempts,
            trigger=attempt.trigger,
            start=attempt.start_time,
            end=now,
            t_job=attempt.t_job,
            t_task=attempt.t_task,
            tasks_attempted=attempt.tasks_at_start,
            n_accepted=n_accepted,
            n_rejected_conflict=n_rejected_conflict,
            n_rejected_spurious_coarse=n_rejected_spurious,
            n_replaced_or_dropped=attempt.n_replaced,
            n_nofit=attempt.n_nofit,
            repair_extra=attempt.repair_extra,
            version_lag=base_lag,
            view_lag=view_lag,
            staleness_age_mean=age_mean,
            staleness_age_max=age_max,
        )

        # Resync regardless of commit outcome (PLAN §7.3).
        self.sync_view(now)

        if job_state.unplaced_tasks == 0:
            rec.fully_scheduled_time = now
            rec.outcome = OutcomeLabel.FULLY_PLACED
        elif job_state.attempts >= self.max_attempts:
            rec.outcome = OutcomeLabel.ABANDONED
        elif n_rejected_total > 0:
            job_state.next_trigger = AttemptTrigger.AFTER_CONFLICT
            self.pending_queue.appendleft(job_state)
        else:
            job_state.next_trigger = AttemptTrigger.AFTER_NOFIT
            if self.nofit_backoff > 0.0:
                self.engine.schedule(
                    self.nofit_backoff,
                    EventKind.JOB_ARRIVAL,
                    self.source_id,
                    self._requeue_backoff,
                    job_state,
                )
            else:
                self.pending_queue.appendleft(job_state)

        self._try_start_next()

    def _on_task_end(self, payload: tuple[int, float, float]) -> None:
        machine, cpu, mem = payload
        self.cell.release(machine, cpu, mem, self.engine.now)
