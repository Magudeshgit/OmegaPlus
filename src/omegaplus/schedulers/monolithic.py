"""Monolithic single-path and multi-path baseline schedulers (PLAN §7.4)."""

from __future__ import annotations

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import ConflictMode, JobKind, TxnMode
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.omega import OmegaScheduler


class MonolithicScheduler(OmegaScheduler):
    """Single serial scheduler handling all jobs (reuses OmegaScheduler; PLAN §7.4).

    Supports:
      - `single_path`: identical `t_job` and `t_task` for batch and service jobs.
      - `multi_path`: default batch `t_job`/`t_task` and separate service `t_job`/`t_task`.
    """

    def __init__(
        self,
        *,
        engine: EventEngine,
        cell: CellState,
        rng_mgr: RNGManager,
        collector: MetricsCollector,
        multi_path: bool = False,
        t_job: float = 0.1,
        t_task: float = 0.005,
        t_job_service: float = 0.1,
        t_task_service: float = 0.005,
        max_attempts: int = 1000,
        nofit_backoff: float = 1.0,
        name: str = "monolithic",
    ) -> None:
        if multi_path:
            t_job_map = {JobKind.BATCH: t_job, JobKind.SERVICE: t_job_service}
            t_task_map = {JobKind.BATCH: t_task, JobKind.SERVICE: t_task_service}
        else:
            t_job_map = {JobKind.BATCH: t_job, JobKind.SERVICE: t_job}
            t_task_map = {JobKind.BATCH: t_task, JobKind.SERVICE: t_task}

        super().__init__(
            scheduler_id=0,
            name=name,
            engine=engine,
            cell=cell,
            rng_mgr=rng_mgr,
            collector=collector,
            conflict_mode=ConflictMode.FINE,
            txn_mode=TxnMode.INCREMENTAL,
            t_job_by_kind=t_job_map,
            t_task_by_kind=t_task_map,
            max_attempts=max_attempts,
            nofit_backoff=nofit_backoff,
            source_id=1,
            release_source_id=0,
        )
        self.multi_path = multi_path

    def _on_commit(self, token: int) -> None:
        prev_conflicts = sum(rec.conflicts for rec in self.collector.jobs.values())
        super()._on_commit(token)
        curr_conflicts = sum(rec.conflicts for rec in self.collector.jobs.values())
        assert curr_conflicts == prev_conflicts, (
            "Monolithic scheduler must never experience OCC conflicts"
        )
