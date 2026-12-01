"""Unit tests for wasted_work identity, CLI subcommands, and workload CLI."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from omegaplus.cli import main
from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import JobKind
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.metrics.wasted_work import compute_work_breakdown
from omegaplus.schedulers.base import JobSpec, schedule_job_arrivals
from omegaplus.schedulers.omega import OmegaScheduler

_REPO_ROOT = Path(__file__).resolve().parents[2]


def test_work_accounting_identity_on_random_small_run() -> None:
    """Gate 1c: sum(work buckets) == scheduler_busy_time on multi-scheduler conflict run."""
    engine = EventEngine()
    cell = CellState(n_machines=4, cpus_per_machine=8.0, mem_per_machine=32.0)
    rng = RNGManager(17)
    col = MetricsCollector()
    scheds = [
        OmegaScheduler(scheduler_id=i, name=f"o-{i}", engine=engine, cell=cell, rng_mgr=rng, collector=col)
        for i in range(3)
    ]
    jobs = [
        JobSpec(i, JobKind.BATCH, i * 0.02, 4, 2.0, 4.0, 1.5)
        for i in range(25)
    ]
    schedule_job_arrivals(engine, jobs, batch_schedulers=scheds, service_schedulers=scheds)
    engine.run()

    wb = compute_work_breakdown(col.jobs.values(), scheduler_busy_time=col.scheduler_busy_time)
    assert wb.total_work == pytest.approx(sum(col.scheduler_busy_time.values()))
    assert wb.stale_waste == pytest.approx(wb.conflict_waste + wb.reaction_waste)


def test_cli_exp_list_and_workload_commands(caplog) -> None:
    """CLI `exp list`, `workload validate`, and `workload preview` execute cleanly."""
    with caplog.at_level(logging.INFO, logger="omegaplus"):
        assert main(["exp", "list"]) == 0
    assert any("P-F5" in r.getMessage() for r in caplog.records)

    sample_csv = str(_REPO_ROOT / "data" / "samples" / "example_jobs.csv")
    sample_map = str(_REPO_ROOT / "data" / "samples" / "example_jobs_map.yaml")
    assert main(["workload", "validate", sample_csv, "--map", sample_map]) == 0
    assert main(["workload", "preview", sample_csv, "--map", sample_map]) == 0
    assert main(["workload", "preview", "b", "--duration", "600"]) == 0
