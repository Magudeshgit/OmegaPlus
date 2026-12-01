"""Unit and scenario tests for OmegaScheduler, same-time ordering, immutable base, and work accounting."""

from __future__ import annotations

import pytest

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import (
    AttemptTrigger,
    ConflictMode,
    EventKind,
    JobKind,
    OutcomeLabel,
    TxnMode,
)
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec
from omegaplus.schedulers.omega import OmegaScheduler


def test_same_time_task_end_visible_to_commit_and_commit_before_gossip() -> None:
    """M6: TASK_END at t releases before COMMIT at t; COMMIT at t runs before GOSSIP_DELIVER at t."""
    engine = EventEngine()
    cell = CellState(n_machines=1, cpus_per_machine=8.0, mem_per_machine=32.0)
    rng_mgr = RNGManager(1)
    collector = MetricsCollector(record_attempts=True)

    # Occupy all 8 cores initially; schedule release at t=5.0.
    from omegaplus.core.transaction import TentativeClaim

    cell.apply_claims(
        [TentativeClaim(0, 0, 8.0, 16.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.0
    )
    order_log: list[str] = []

    def _release(_: None) -> None:
        order_log.append("task_end")
        cell.release(0, 8.0, 16.0, engine.now)

    sched = OmegaScheduler(
        scheduler_id=0,
        name="omega-0",
        engine=engine,
        cell=cell,
        rng_mgr=rng_mgr,
        collector=collector,
        t_job_by_kind={JobKind.BATCH: 1.0, JobKind.SERVICE: 1.0},
        t_task_by_kind={JobKind.BATCH: 0.0, JobKind.SERVICE: 0.0},
    )

    # Start scheduler with a 1-task job at t=4.0 -> its COMMIT fires at t=5.0.
    #Wait: at t=4.0 machine 0 is full, so let's instead verify commit at t=5.0 sees t=5.0 release
    # when the view had room (e.g., view saw 8 free at t=4, or release happens before commit at t=5).
    # Simulate stale-free snapshot at t=4 by scheduling task_end at t=5.0 AFTER placing on view?
    # Better: occupy 4 cores (4 free), place a 6-core task? No, placement only places on free view!
    # So occupy 0 cores at t=4.0 so scheduler places 6 cores at t=4.0 (commit at t=5.0),
    # then at t=4.5 another scheduler takes 6 cores (leaving 2), and releases them at t=5.0!
    cell2 = CellState(n_machines=1, cpus_per_machine=8.0, mem_per_machine=32.0)
    collector2 = MetricsCollector(record_attempts=True)
    sched2 = OmegaScheduler(
        scheduler_id=0,
        name="omega-0",
        engine=engine,
        cell=cell2,
        rng_mgr=rng_mgr,
        collector=collector2,
        t_job_by_kind={JobKind.BATCH: 1.0, JobKind.SERVICE: 1.0},
        t_task_by_kind={JobKind.BATCH: 0.0, JobKind.SERVICE: 0.0},
    )
    job = JobSpec(job_id=1, kind=JobKind.BATCH, submit_time=4.0, n_tasks=1, cpu=6.0, mem=8.0, duration=5.0)
    engine.schedule_at(4.0, EventKind.JOB_ARRIVAL, 0, lambda _: sched2.submit_job(job))
    engine.schedule_at(
        4.5,
        EventKind.COMMIT,
        2,
        lambda _: cell2.apply_claims(
            [TentativeClaim(0, 0, 6.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=4.5
        ),
    )
    # Schedule gossip delivery and task_end both at t=5.0 (insert gossip first to prove priority wins).
    engine.schedule_at(
        5.0,
        EventKind.GOSSIP_DELIVER,
        9,
        lambda _: order_log.append(f"gossip_free={cell2.free_cpu[0]}"),
    )
    engine.schedule_at(
        5.0,
        EventKind.TASK_END,
        0,
        lambda _: (order_log.append("task_end"), cell2.release(0, 6.0, 8.0, 5.0)),
    )

    engine.run(until=5.0)
    # At t=5.0: TASK_END frees 6.0 -> COMMIT claims 6.0 (free=2.0) -> GOSSIP_DELIVER sees free=2.0!
    assert order_log == ["task_end", "gossip_free=2.0"]
    assert collector2.jobs[1].outcome is OutcomeLabel.FULLY_PLACED
    assert collector2.jobs[1].conflicts == 0


def test_immutable_txn_base_for_coarse_validation() -> None:
    """C2: mutating scheduler.view.seq after snapshot does not change coarse OCC outcome."""
    engine = EventEngine()
    cell = CellState(n_machines=1, cpus_per_machine=8.0, mem_per_machine=32.0)
    rng_mgr = RNGManager(7)
    collector = MetricsCollector(record_attempts=True)

    sched = OmegaScheduler(
        scheduler_id=0,
        name="omega-coarse",
        engine=engine,
        cell=cell,
        rng_mgr=rng_mgr,
        collector=collector,
        conflict_mode=ConflictMode.COARSE,
        txn_mode=TxnMode.INCREMENTAL,
        t_job_by_kind={JobKind.BATCH: 1.0, JobKind.SERVICE: 1.0},
        t_task_by_kind={JobKind.BATCH: 0.5, JobKind.SERVICE: 0.5},
    )

    job = JobSpec(job_id=10, kind=JobKind.BATCH, submit_time=0.0, n_tasks=1, cpu=2.0, mem=4.0, duration=5.0)
    sched.submit_job(job)

    # Another scheduler touches machine 0 at t=0.5 (master seq becomes 1),
    # AND we mutate sched.view.seq[0] = 1 mid-attempt to mimic a Gossip update.
    from omegaplus.core.transaction import TentativeClaim

    def _interfere(_: None) -> None:
        cell.apply_claims(
            [TentativeClaim(0, 0, 2.0, 4.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.5
        )
        assert sched.view is not None
        sched.view.seq[0] = 1  # Should NOT override attempt's immutable txn_base[0] == 0!

    engine.schedule_at(0.5, EventKind.GOSSIP_DELIVER, 2, _interfere)
    engine.run(until=1.5)

    # First commit at t=1.5 must fail with spurious coarse conflict despite view.seq[0]==1.
    assert collector.attempts[0].rejected == 1
    assert collector.jobs[10].work_conflict == pytest.approx(1.0)
    assert collector.jobs[10].work_conflict_spurious == pytest.approx(0.5)
    assert collector.jobs[10].attempts == 1

    # Retry succeeds at t=3.0 (productive t_job + t_task = 1.5).
    engine.run(until=3.0)
    assert collector.jobs[10].outcome is OutcomeLabel.FULLY_PLACED
    assert collector.jobs[10].attempts == 2
    assert collector.jobs[10].work_productive == pytest.approx(1.5)


def test_omega_determinism_and_refinement1_work_accounting() -> None:
    """Identical seeds yield identical JobRecords; productive t_job goes to first winning attempt."""
    def _run_sim(seed: int) -> dict[int, tuple[float, float, float, float, int]]:
        engine = EventEngine()
        cell = CellState(n_machines=16, cpus_per_machine=16.0, mem_per_machine=64.0)
        rng_mgr = RNGManager(seed)
        collector = MetricsCollector(record_attempts=True)
        scheds = [
            OmegaScheduler(
                scheduler_id=i,
                name=f"omega-{i}",
                engine=engine,
                cell=cell,
                rng_mgr=rng_mgr,
                collector=collector,
            )
            for i in range(2)
        ]
        for jid in range(20):
            job = JobSpec(
                job_id=jid,
                kind=JobKind.BATCH if jid % 4 else JobKind.SERVICE,
                submit_time=jid * 0.05,
                n_tasks=4,
                cpu=4.0,
                mem=8.0,
                duration=2.0,
            )
            engine.schedule_at(
                job.submit_time,
                EventKind.JOB_ARRIVAL,
                0,
                lambda s_j: s_j[0].submit_job(s_j[1]),
                (scheds[jid % 2], job),
            )
        engine.run()
        out = {}
        for jid, rec in collector.jobs.items():
            assert rec.outcome is OutcomeLabel.FULLY_PLACED
            out[jid] = (
                rec.work_productive,
                rec.work_conflict,
                rec.work_conflict_spurious,
                rec.work_capacity,
                rec.attempts,
            )
        return out

    assert _run_sim(99) == _run_sim(99)

    # Direct Refinement 1 & no-fit / abort / abandonment accounting check.
    col = MetricsCollector()
    col.register_job(1, JobKind.BATCH, n_tasks=3, submit_time=0.0, scheduler_id=0)
    # Attempt 1: FIRST with all claims rejected -> t_job + 3*t_task in conflict_waste.
    col.record_completed_attempt(
        job_id=1, scheduler_id=0, attempt_no=1, trigger=AttemptTrigger.FIRST,
        start=0.0, end=0.115, t_job=0.1, t_task=0.005, tasks_attempted=3,
        n_accepted=0, n_rejected_conflict=3, n_rejected_spurious_coarse=0,
        n_replaced_or_dropped=0, n_nofit=0,
    )
    # Attempt 2: AFTER_CONFLICT, wins 2 accepted and 1 rejected -> t_job IS productive!
    col.record_completed_attempt(
        job_id=1, scheduler_id=0, attempt_no=2, trigger=AttemptTrigger.AFTER_CONFLICT,
        start=0.115, end=0.230, t_job=0.1, t_task=0.005, tasks_attempted=3,
        n_accepted=2, n_rejected_conflict=1, n_rejected_spurious_coarse=0,
        n_replaced_or_dropped=0, n_nofit=0,
    )
    # Attempt 3: AFTER_CONFLICT, wins remaining 1 -> t_job goes to conflict_waste (already assigned).
    col.record_completed_attempt(
        job_id=1, scheduler_id=0, attempt_no=3, trigger=AttemptTrigger.AFTER_CONFLICT,
        start=0.230, end=0.335, t_job=0.1, t_task=0.005, tasks_attempted=1,
        n_accepted=1, n_rejected_conflict=0, n_rejected_spurious_coarse=0,
        n_replaced_or_dropped=0, n_nofit=0,
    )
    rec = col.jobs[1]
    assert rec.work_productive == pytest.approx(0.1 + 3 * 0.005)
    assert rec.work_conflict == pytest.approx(0.2 + 4 * 0.005)
    assert rec.total_work == pytest.approx(col.scheduler_busy_time[0])


def test_nofit_backoff_and_abandonment() -> None:
    """Tasks fitting nowhere credit capacity_work and abandon at max_attempts."""
    engine = EventEngine()
    cell = CellState(n_machines=1, cpus_per_machine=4.0, mem_per_machine=8.0)
    rng_mgr = RNGManager(3)
    collector = MetricsCollector()
    sched = OmegaScheduler(
        scheduler_id=0,
        name="omega-0",
        engine=engine,
        cell=cell,
        rng_mgr=rng_mgr,
        collector=collector,
        max_attempts=3,
        nofit_backoff=1.0,
        t_job_by_kind={JobKind.BATCH: 0.1, JobKind.SERVICE: 0.1},
        t_task_by_kind={JobKind.BATCH: 0.005, JobKind.SERVICE: 0.005},
    )
    # Task needs 8 cores on a 4-core cluster -> never fits.
    sched.submit_job(JobSpec(job_id=5, kind=JobKind.BATCH, submit_time=0.0, n_tasks=2, cpu=8.0, mem=4.0, duration=1.0))
    engine.run()

    rec = collector.jobs[5]
    assert rec.outcome is OutcomeLabel.ABANDONED
    assert rec.attempts == 3
    assert rec.work_capacity == pytest.approx(3 * (0.1 + 2 * 0.005))
    assert rec.total_work == pytest.approx(collector.scheduler_busy_time[0])
