"""Unit tests for MonolithicScheduler, prefill, and hash-based job routing."""

from __future__ import annotations

import pytest

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import JobKind, OpType, OutcomeLabel
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec, prefill_cell_state, schedule_job_arrivals
from omegaplus.schedulers.monolithic import MonolithicScheduler
from omegaplus.schedulers.omega import OmegaScheduler
from omegaplus.workload.base import CellCapacity
from omegaplus.workload.profiles import load_cluster_profile
from omegaplus.workload.synthetic import SyntheticWorkload


def test_monolithic_single_vs_multi_path_and_zero_conflicts() -> None:
    """Single-path applies slow t_job to all jobs; multi-path still has head-of-line blocking."""
    def _run(*, multi_path: bool) -> MetricsCollector:
        engine = EventEngine()
        cell = CellState(n_machines=8, cpus_per_machine=16.0, mem_per_machine=64.0)
        rng = RNGManager(42)
        col = MetricsCollector()
        mono = MonolithicScheduler(
            engine=engine,
            cell=cell,
            rng_mgr=rng,
            collector=col,
            multi_path=multi_path,
            t_job=0.1 if multi_path else 10.0,
            t_task=0.005,
            t_job_service=10.0,
            t_task_service=0.005,
        )
        jobs = [
            JobSpec(0, JobKind.SERVICE, 0.0, 2, 1.0, 4.0, 20.0),
            JobSpec(1, JobKind.BATCH, 0.5, 4, 1.0, 4.0, 5.0),
            JobSpec(2, JobKind.BATCH, 1.0, 4, 1.0, 4.0, 5.0),
        ]
        schedule_job_arrivals(
            engine, jobs, batch_schedulers=[mono], service_schedulers=[mono]
        )
        engine.run()
        return col

    col_single = _run(multi_path=False)
    col_multi = _run(multi_path=True)

    for col in (col_single, col_multi):
        assert all(rec.conflicts == 0 for rec in col.jobs.values())
        assert all(rec.work_conflict == 0.0 for rec in col.jobs.values())
        assert all(rec.outcome is OutcomeLabel.FULLY_PLACED for rec in col.jobs.values())

    # Batch jobs experience head-of-line wait (~9.5s) behind the service job at t=0.0 in both modes.
    assert col_multi.jobs[1].first_attempt_time == pytest.approx(10.01)
    # Multi-path batch job finishes faster once started (0.12s vs 10.02s).
    assert col_multi.jobs[1].work_productive < col_single.jobs[1].work_productive
    assert col_single.jobs[1].work_productive == pytest.approx(10.0 + 4 * 0.005)
    assert col_multi.jobs[1].work_productive == pytest.approx(0.1 + 4 * 0.005)


def test_prefill_to_60_percent_and_hash_load_balancing() -> None:
    """prefill_cell_state reaches ~60% CPU utilization and schedule_job_arrivals hashes job_id % N."""
    profile = load_cluster_profile("b")
    wl = SyntheticWorkload(profile, n_machines=100)
    rng_mgr = RNGManager(7)
    engine = EventEngine()
    cell = CellState(n_machines=100, cpus_per_machine=16.0, mem_per_machine=64.0)

    init_tasks = wl.initial_tasks(
        CellCapacity(100, 16.0, 64.0),
        0.60,
        rng_mgr.stream(OpType.WORKLOAD, sub_index=0),
    )
    placed = prefill_cell_state(
        cell, init_tasks, engine, rng_mgr.stream(OpType.PLACE_INITIAL, sub_index=0)
    )
    assert placed > 0
    total_cpu = 100 * 16.0
    used_cpu = total_cpu - float(cell.free_cpu.sum())
    util = used_cpu / total_cpu
    assert 0.55 <= util <= 0.65

    col = MetricsCollector()
    batch_scheds = [
        OmegaScheduler(scheduler_id=i, name=f"batch-{i}", engine=engine, cell=cell, rng_mgr=rng_mgr, collector=col)
        for i in range(4)
    ]
    service_sched = OmegaScheduler(
        scheduler_id=4, name="service-0", engine=engine, cell=cell, rng_mgr=rng_mgr, collector=col
    )
    jobs = list(wl.jobs(0.0, 20.0, rng_mgr.stream(OpType.WORKLOAD, sub_index=1)))
    assert len(jobs) > 0
    schedule_job_arrivals(
        engine,
        jobs,
        batch_schedulers=batch_scheds,
        service_schedulers=[service_sched],
    )
    engine.run(until=25.0)

    for job in jobs:
        rec = col.jobs[job.job_id]
        if job.kind is JobKind.BATCH:
            assert rec.scheduler_id == job.job_id % 4
        else:
            assert rec.scheduler_id == 4
