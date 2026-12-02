"""Gate 2 regression tests: event-level determinism, coarse/fine OCC, and G0b(i) control."""

from __future__ import annotations

from pathlib import Path

import pytest

from omegaplus.api import build_experiment_config, list_experiments, run_experiment
from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import ConflictMode, EventKind, JobKind, TxnMode
from omegaplus.experiments.registry import ArmConfig, ExperimentConfig, ProfileConfig
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.metrics.wasted_work import compute_work_breakdown
from omegaplus.schedulers.base import JobSpec, schedule_job_arrivals
from omegaplus.schedulers.monolithic import MonolithicScheduler
from omegaplus.schedulers.omega import OmegaScheduler


def test_event_level_determinism_omega() -> None:
    """Identical config + seed produce identical core event traces."""
    def _trace(seed: int) -> list[tuple[float, EventKind, int, object]]:
        eng = EventEngine(record_trace=True)
        cell = CellState(n_machines=8, cpus_per_machine=16.0, mem_per_machine=64.0)
        rng = RNGManager(seed)
        col = MetricsCollector()
        scheds = [
            OmegaScheduler(
                scheduler_id=i, name=f"s{i}", engine=eng, cell=cell, rng_mgr=rng, collector=col
            )
            for i in range(2)
        ]
        jobs = [JobSpec(j, JobKind.BATCH, j * 0.05, 4, 4.0, 8.0, 2.0) for j in range(15)]
        schedule_job_arrivals(eng, jobs, batch_schedulers=scheds, service_schedulers=scheds)
        eng.run()
        normalized = []
        for t, kind, src, payload in eng.core_trace:
            if isinstance(payload, tuple) and len(payload) == 2 and isinstance(payload[0], OmegaScheduler):
                norm_p: object = (payload[0].scheduler_id, payload[1])
            else:
                norm_p = payload
            normalized.append((t, kind, src, norm_p))
        return normalized

    assert _trace(2026) == _trace(2026)


def test_coarse_vs_fine_occ_regression() -> None:
    """Coarse validation generates spurious conflicts when capacity remains."""
    def _run(mode: ConflictMode) -> tuple[int, float]:
        eng = EventEngine()
        cell = CellState(n_machines=2, cpus_per_machine=16.0, mem_per_machine=64.0)
        rng = RNGManager(19)
        col = MetricsCollector()
        scheds = [
            OmegaScheduler(
                scheduler_id=i,
                name=f"s{i}",
                engine=eng,
                cell=cell,
                rng_mgr=rng,
                collector=col,
                conflict_mode=mode,
                txn_mode=TxnMode.INCREMENTAL,
                t_job_by_kind={JobKind.BATCH: 0.2, JobKind.SERVICE: 0.2},
                t_task_by_kind={JobKind.BATCH: 0.01, JobKind.SERVICE: 0.01},
            )
            for i in range(3)
        ]
        jobs = [JobSpec(j, JobKind.BATCH, j * 0.01, 2, 1.0, 2.0, 2.0) for j in range(18)]
        schedule_job_arrivals(eng, jobs, batch_schedulers=scheds, service_schedulers=scheds)
        eng.run()
        wb = compute_work_breakdown(col.jobs.values(), scheduler_busy_time=col.scheduler_busy_time)
        conflicts = sum(r.conflicts for r in col.jobs.values())
        return conflicts, wb.conflict_spurious

    c_fine, sp_fine = _run(ConflictMode.FINE)
    c_coarse, sp_coarse = _run(ConflictMode.COARSE)
    assert sp_fine == 0.0
    assert sp_coarse > 0.0
    assert c_coarse > c_fine


def test_g0b_strict_no_contention_control(tmp_path: Path) -> None:
    """Gate 2: strict single-scheduler control has zero conflict_waste and zero reaction_waste."""
    cfg = ExperimentConfig(
        id="G0b",
        profile=ProfileConfig(
            name="tiny",
            machines=50,
            warmup_seconds=10.0,
            measured_seconds=30.0,
            bucket_seconds=10.0,
            seeds=1,
            sweep_points=1,
        ),
        clusters=["b"],
        sweep_param="batch_lambda_scale",
        sweep_values=[1.0],
        arms=[ArmConfig(name="strict_single", scheduler_type="monolithic_multi")],
        seeds=1,
        out_dir=str(tmp_path),
    )
    res = run_experiment(cfg)
    assert res.state == "completed"
    import csv

    with Path(res.summary_csv).open("r", encoding="utf-8", newline="") as h:
        rows = list(csv.DictReader(h))
    assert len(rows) == 1
    assert float(rows[0]["work_conflict"]) == pytest.approx(0.0)
    assert float(rows[0]["work_reaction"]) == pytest.approx(0.0)
    assert float(rows[0]["stale_waste"]) == pytest.approx(0.0)


def test_tier_a_and_g0b_registered() -> None:
    """All Tier A paper experiments and G0b are registered and build valid configs."""
    ids = {e.id for e in list_experiments()}
    expected = {"P-F2", "P-F3", "P-F4", "P-F5", "P-F6", "P-F8", "P-F9", "P-F12", "P-F13", "P-F14", "G0b"}
    assert expected.issubset(ids)
    for eid in expected:
        cfg = build_experiment_config(eid, profile="demo")
        assert cfg.id == eid
