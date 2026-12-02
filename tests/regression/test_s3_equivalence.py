"""S3 equivalence regression tests: Gossip off / fanout=0 / loss=1.0 == Phase 1 Omega."""

from __future__ import annotations

import pytest

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import ConflictPolicy, EventKind, JobKind
from omegaplus.gossip.messages import GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec, schedule_job_arrivals
from omegaplus.schedulers.omega import OmegaScheduler


def _run_omega_trace(
    *,
    gossip_cfg: GossipConfig | None,
    seed: int = 123,
) -> tuple[list[tuple[float, EventKind, int, object]], dict[int, tuple[object, ...]]]:
    eng = EventEngine(record_trace=True)
    cell = CellState(n_machines=10, cpus_per_machine=16.0, mem_per_machine=64.0)
    rng = RNGManager(seed)
    col = MetricsCollector()
    n_scheds = 4

    proto = (
        GossipProtocol(config=gossip_cfg, engine=eng, rng_mgr=rng, n_schedulers=n_scheds)
        if gossip_cfg is not None and gossip_cfg.enabled
        else None
    )
    scheds = [
        OmegaScheduler(
            scheduler_id=i,
            name=f"s-{i}",
            engine=eng,
            cell=cell,
            rng_mgr=rng,
            collector=col,
            t_job_by_kind={JobKind.BATCH: 0.25, JobKind.SERVICE: 0.5},
            t_task_by_kind={JobKind.BATCH: 0.01, JobKind.SERVICE: 0.01},
            gossip=proto,
            gossip_config=gossip_cfg if gossip_cfg is not None and gossip_cfg.enabled else None,
        )
        for i in range(n_scheds)
    ]

    jobs = [
        JobSpec(
            job_id=j,
            kind=JobKind.BATCH if j % 5 else JobKind.SERVICE,
            submit_time=j * 0.04,
            n_tasks=4,
            cpu=4.0,
            mem=8.0,
            duration=1.5,
        )
        for j in range(30)
    ]
    schedule_job_arrivals(
        eng, jobs, batch_schedulers=scheds[:3], service_schedulers=scheds[3:]
    )
    eng.run()

    norm_trace: list[tuple[float, EventKind, int, object]] = []
    for t, kind, src, payload in eng.core_trace:
        if isinstance(payload, tuple) and len(payload) == 2 and isinstance(payload[0], OmegaScheduler):
            norm_p: object = (payload[0].scheduler_id, payload[1])
        else:
            norm_p = payload
        norm_trace.append((t, kind, src, norm_p))

    job_records = {
        jid: (
            r.first_attempt_time,
            r.fully_scheduled_time,
            r.attempts,
            r.conflicts,
            r.aborts,
            r.repairs,
            round(r.work_productive, 12),
            round(r.work_conflict, 12),
            round(r.work_reaction, 12),
            round(r.work_capacity, 12),
            r.outcome,
        )
        for jid, r in col.jobs.items()
    }
    return norm_trace, job_records


@pytest.mark.parametrize(
    "gossip_cfg",
    [
        GossipConfig(enabled=False),
        GossipConfig(enabled=True, fanout=0, interval=0.05),
        GossipConfig(enabled=True, fanout=2, loss_prob=1.0, interval=0.05),
    ],
    ids=["disabled", "fanout_0", "loss_1_0"],
)
def test_s3_core_trace_and_jobs_identical_to_omega(gossip_cfg: GossipConfig) -> None:
    """S3: gossip off, fanout=0, and loss_prob=1.0 each match Phase 1 Omega identically."""
    base_trace, base_jobs = _run_omega_trace(gossip_cfg=None, seed=123)
    test_trace, test_jobs = _run_omega_trace(gossip_cfg=gossip_cfg, seed=123)
    assert test_trace == base_trace
    assert test_jobs == base_jobs


def test_paired_runs_gossip_on_vs_off_keep_core_rng_isolated() -> None:
    """Enabling Gossip+repair runs cleanly on paired seeds without touching Phase 1 baseline."""
    _base_trace, base_jobs = _run_omega_trace(gossip_cfg=None, seed=77)
    _gp_trace, gp_jobs = _run_omega_trace(
        gossip_cfg=GossipConfig(enabled=True, fanout=2, interval=0.05, conflict_policy=ConflictPolicy.REPAIR),
        seed=77,
    )
    assert set(base_jobs.keys()) == set(gp_jobs.keys())
