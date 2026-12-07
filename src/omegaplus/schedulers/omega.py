"""Omega shared-state optimistic scheduler with optional Phase 2 Gossip hooks (PLAN §7.2–7.6)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np

from omegaplus.core.cellstate import CellState, LocalView
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.transaction import TentativeAllocation, randomized_first_fit
from omegaplus.core.types import (
    AttemptTrigger,
    ConflictKnowledgeLabel,
    ConflictMode,
    EventKind,
    JobKind,
    OpType,
    OutcomeLabel,
    SyncMode,
    TxnMode,
)
from omegaplus.gossip.policies import apply_reaction_policy
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec, JobState

if TYPE_CHECKING:
    from omegaplus.gossip.messages import Delta, GossipConfig
    from omegaplus.gossip.protocol import GossipProtocol


@dataclass(slots=True)
class ActiveAttempt:
    """State of the single job scheduling attempt currently in flight on a scheduler."""

    job_state: JobState
    token: int
    trigger: AttemptTrigger
    start_time: float
    commit_time: float
    t_job: float
    t_task: float
    tasks_at_start: int
    n_nofit: int
    tentative: TentativeAllocation
    txn_base: np.ndarray
    n_replaced: int = 0
    repair_extra: float = 0.0
    repair_sub_index: int = 0
    repairs_in_attempt: int = 0
    repaired_claims: int = 0
    extension_s: float = 0.0
    cap_hits_repairs: int = 0
    cap_hits_extension: int = 0
    overhead_charged: bool = False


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
        gossip: GossipProtocol | None = None,
        gossip_config: GossipConfig | None = None,
    ) -> None:
        if gossip_config is not None and gossip_config.enabled:
            if conflict_mode is not ConflictMode.FINE or txn_mode is not TxnMode.INCREMENTAL:
                raise ValueError(
                    "OmegaPlus (gossip.enabled=True) requires conflict_mode=fine and "
                    f"txn_mode=incremental, got ({conflict_mode.value}, {txn_mode.value})"
                )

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
        self.gossip = gossip
        self.gossip_config = gossip_config
        self._periodic_sync_started = False

        self.pending_queue: deque[JobState] = deque()
        self.busy: bool = False
        self.view: LocalView | None = None
        self.txn_base: np.ndarray | None = None
        self.active_attempt: ActiveAttempt | None = None

        if self.gossip is not None and self.gossip.config.enabled:
            self.gossip.register_receiver(self)

    def sync_view(self, now: float) -> LocalView:
        """Refresh private `view` from authoritative master `CellState`."""
        self.view = self.cell.snapshot(now)
        if self.gossip is not None and self.gossip.config.enabled:
            self.gossip.authoritative_syncs += 1
        return self.view

    def _maybe_start_periodic_sync(self) -> None:
        if (
            self._periodic_sync_started
            or self.gossip_config is None
            or not self.gossip_config.enabled
            or self.gossip_config.sync_mode is not SyncMode.PERIODIC
        ):
            return
        self._periodic_sync_started = True
        self.engine.schedule(
            self.gossip_config.periodic_sync_interval,
            EventKind.SYNC_PERIODIC,
            30_000 + self.scheduler_id,
            self._on_periodic_sync,
            None,
        )

    def _on_periodic_sync(self, _: None) -> None:
        assert self.gossip_config is not None
        self.sync_view(self.engine.now)
        self.engine.schedule(
            self.gossip_config.periodic_sync_interval,
            EventKind.SYNC_PERIODIC,
            30_000 + self.scheduler_id,
            self._on_periodic_sync,
            None,
        )

    def submit_job(self, spec: JobSpec) -> None:
        """Accept a newly arrived job into this scheduler's FIFO queue."""
        if spec.n_tasks <= 0:
            raise ValueError(f"Job {spec.job_id} must have n_tasks > 0, got {spec.n_tasks}")
        self._maybe_start_periodic_sync()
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

        sync_periodic = (
            self.gossip_config is not None
            and self.gossip_config.enabled
            and self.gossip_config.sync_mode is SyncMode.PERIODIC
        )
        if not sync_periodic or self.view is None:
            view = self.sync_view(now)
        else:
            view = self.view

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
            commit_time=now + decision_time,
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

    def on_gossip_deltas(self, deltas: tuple[Delta, ...], now: float) -> int:
        """Apply incoming Gossip deltas to `view` ONLY and run reaction policy if busy."""
        if self.gossip is None or not self.gossip.config.enabled:
            return 0
        if self.view is None:
            self.sync_view(now)
        view = self.view
        assert view is not None

        newly_applied: list[Delta] = []
        touched: set[int] = set()
        for d in deltas:
            applied = view.update_from_delta(d.machine, d.seq, d.free_cpu, d.free_mem, now)
            self.gossip.record_sample_delivery(d.sample_id, self.scheduler_id, now, applied)
            if applied:
                newly_applied.append(d)
                touched.add(d.machine)

        if not newly_applied:
            return 0

        self.gossip.forward_from_receiver(self.scheduler_id, newly_applied, now)

        extra_delay = 0.0
        if self.gossip.config.apply_cost_per_delta > 0.0 and self.busy and self.active_attempt is not None:
            apply_cost = len(newly_applied) * self.gossip.config.apply_cost_per_delta
            self.active_attempt.repair_extra += apply_cost
            extra_delay += apply_cost

        if self.busy and self.active_attempt is not None and touched:
            attempt = self.active_attempt
            spec = attempt.job_state.spec
            rec = self.collector.jobs[spec.job_id]
            outcome = apply_reaction_policy(
                policy=self.gossip.config.conflict_policy,
                scheduler_id=self.scheduler_id,
                attempt=attempt,
                view=view,
                touched_machines=touched,
                rng_mgr=self.rng_mgr,
                repair_alpha=self.gossip.config.repair_alpha,
                aborts_so_far=rec.aborts,
                max_aborts_per_job=self.gossip.config.max_aborts_per_job,
                now=now,
                repair_mode=self.gossip.config.repair_mode,
                repair_overhead=self.gossip.config.repair_overhead,
                max_repairs_per_attempt=self.gossip.config.max_repairs_per_attempt,
                max_extension_factor=self.gossip.config.max_extension_factor,
            )
            if outcome.infeasible_count > 0:
                self.collector.infeasible_claims_detected += outcome.infeasible_count
            if outcome.cap_hit_repairs:
                attempt.cap_hits_repairs += 1
            if outcome.cap_hit_extension:
                attempt.cap_hits_extension += 1
            if outcome.repair_fired:
                rec.repairs += 1
                attempt.repairs_in_attempt += 1
                attempt.repaired_claims += outcome.repaired_placed + outcome.repaired_dropped
                attempt.extension_s += outcome.extra_commit_delay
                extra_delay += outcome.extra_commit_delay
            if outcome.aborted:
                self.engine.cancel_token(attempt.token)
                elapsed = max(0.0, now - attempt.start_time) + extra_delay
                self.collector.record_aborted_attempt(
                    job_id=spec.job_id,
                    scheduler_id=self.scheduler_id,
                    elapsed_busy_time=elapsed,
                    repairs_in_attempt=attempt.repairs_in_attempt,
                    repaired_claims=attempt.repaired_claims,
                    attempt_extension_s=attempt.extension_s,
                    cap_hits_repairs=attempt.cap_hits_repairs,
                    cap_hits_extension=attempt.cap_hits_extension,
                )
                self.busy = False
                self.active_attempt = None
                attempt.job_state.next_trigger = AttemptTrigger.AFTER_ABORT
                self.pending_queue.appendleft(attempt.job_state)
                self._try_start_next()
                return len(newly_applied)

        if extra_delay > 0.0 and self.busy and self.active_attempt is not None:
            attempt = self.active_attempt
            self.engine.cancel_token(attempt.token)
            new_tok = self.engine.allocate_token()
            attempt.token = new_tok
            attempt.commit_time += extra_delay
            self.engine.schedule_at(
                attempt.commit_time,
                EventKind.COMMIT,
                self.source_id,
                self._on_commit,
                new_tok,
                token=new_tok,
            )

        return len(newly_applied)

    def _on_commit(self, token: int) -> None:
        attempt = self.active_attempt
        if attempt is None or attempt.token != token:
            return

        now = self.engine.now
        expected_end = attempt.start_time + attempt.t_job + attempt.t_task * attempt.tasks_at_start + attempt.repair_extra
        assert abs(now - expected_end) <= 1e-9, (
            f"Commit time {now} != expected {expected_end} (extension mismatch)"
        )
        self.busy = False
        self.active_attempt = None
        job_state = attempt.job_state
        spec = job_state.spec
        rec = self.collector.jobs[spec.job_id]
        view = self.view
        assert view is not None

        active_claims = attempt.tentative.active_claims()
        if self.collector.record_attempts or self.collector.track_staleness:
            target_machines = list({c.machine for c in active_claims})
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
                    self.collector.conflict_knowledge[ConflictKnowledgeLabel.COARSE_SPURIOUS] += 1
                else:
                    n_rejected_conflict += 1
                    m = rej.claim.machine
                    if int(view.seq[m]) < int(self.cell.seq[m]):
                        self.collector.conflict_knowledge[ConflictKnowledgeLabel.UNKNOWN_AT_COMMIT] += 1
                    else:
                        self.collector.conflict_knowledge[ConflictKnowledgeLabel.KNOWN_NOT_ACTED] += 1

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

            if self.gossip is not None and self.gossip.config.enabled:
                self.gossip.emit_commit_deltas(
                    self.scheduler_id,
                    commit_res.change_notices,
                    commit_res.state_hints,
                    now,
                )
                self.gossip.record_commit_on_machines(
                    self.scheduler_id,
                    {c.machine for c in active_claims},
                    now,
                )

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
            repairs_in_attempt=attempt.repairs_in_attempt,
            repaired_claims=attempt.repaired_claims,
            attempt_extension_s=attempt.extension_s,
            cap_hits_repairs=attempt.cap_hits_repairs,
            cap_hits_extension=attempt.cap_hits_extension,
            version_lag=base_lag,
            view_lag=view_lag,
            staleness_age_mean=age_mean,
            staleness_age_max=age_max,
        )

        # Resync regardless of commit outcome under per_job sync (PLAN §7.3).
        sync_periodic = (
            self.gossip_config is not None
            and self.gossip_config.enabled
            and self.gossip_config.sync_mode is SyncMode.PERIODIC
        )
        if not sync_periodic:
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
        notice = self.cell.release(machine, cpu, mem, self.engine.now)
        if self.gossip is not None and self.gossip.config.enabled:
            self.gossip.emit_release_delta(self.scheduler_id, notice, self.engine.now)
