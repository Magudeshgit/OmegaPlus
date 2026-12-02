"""Unit and scenario tests for Gossip layer, reaction policies, probes, and safety."""

from __future__ import annotations

import pytest

from omegaplus.core.cellstate import CellState, ChangeNotice, StateHint
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.transaction import TentativeClaim
from omegaplus.core.types import (
    ClaimStatus,
    ConflictMode,
    ConflictPolicy,
    EventKind,
    GossipContent,
    JobKind,
    OutcomeLabel,
    TxnMode,
)
from omegaplus.experiments.registry import ArmConfig
from omegaplus.gossip.messages import Delta, GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec
from omegaplus.schedulers.omega import OmegaScheduler


def test_omegaplus_rejects_coarse_and_gang_config() -> None:
    """OmegaPlus combined with coarse or gang is rejected with ValueError."""
    with pytest.raises(ValueError):
        ArmConfig(
            name="bad_coarse",
            conflict_mode=ConflictMode.COARSE,
            txn_mode=TxnMode.INCREMENTAL,
            gossip=GossipConfig(enabled=True),
        )
    with pytest.raises(ValueError):
        ArmConfig(
            name="bad_gang",
            conflict_mode=ConflictMode.FINE,
            txn_mode=TxnMode.GANG,
            gossip=GossipConfig(enabled=True),
        )

    eng = EventEngine()
    cell = CellState(4, 16.0, 64.0)
    rng = RNGManager(1)
    col = MetricsCollector()
    with pytest.raises(ValueError):
        OmegaScheduler(
            scheduler_id=0,
            name="bad",
            engine=eng,
            cell=cell,
            rng_mgr=rng,
            collector=col,
            conflict_mode=ConflictMode.COARSE,
            gossip_config=GossipConfig(enabled=True),
        )


def test_flood_mechanics_reaches_all_schedulers_and_probes_never_touch_views() -> None:
    """C3: with fanout=k, loss=0, ttl>=diameter, a delta & probe reach all schedulers."""
    eng = EventEngine()
    cell = CellState(4, 16.0, 64.0)
    rng = RNGManager(9)
    col = MetricsCollector()
    g_cfg = GossipConfig(
        enabled=True,
        topology="ring",
        fanout=2,
        interval=0.1,
        ttl=6,
        loss_prob=0.0,
        latency_median=0.001,
        latency_sigma=0.0,
    )
    proto = GossipProtocol(config=g_cfg, engine=eng, rng_mgr=rng, n_schedulers=5)
    scheds = [
        OmegaScheduler(
            scheduler_id=i,
            name=f"s{i}",
            engine=eng,
            cell=cell,
            rng_mgr=rng,
            collector=col,
            gossip=proto,
            gossip_config=g_cfg,
        )
        for i in range(5)
    ]
    for s in scheds:
        s.sync_view(0.0)

    # Emit one delta from scheduler 0.
    proto.emit_commit_deltas(0, [ChangeNotice(machine=2, seq=3, free_cpu=8.0, free_mem=32.0, time=0.0)], [], 0.0)
    # Launch a probe from scheduler 0 (must not touch any view!).
    pid = proto.send_probe(0)
    eng.run(until=2.0)

    for s in scheds:
        assert s.view is not None
        assert int(s.view.seq[2]) == 3
        assert float(s.view.free_cpu[2]) == 8.0
        assert int(s.view.seq[0]) == 0
    assert len(proto.probe_reaches[pid]) == 5


def test_release_path_state_hint_and_master_never_modified_by_gossip() -> None:
    """C1 + StateHint + Spy: release delta updates peer; stale delta ignored; master untouched."""
    class SpyCellState(CellState):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.mutations_during_gossip = 0
            self.in_gossip = False

        def apply_claims(self, *args, **kwargs):
            if self.in_gossip:
                self.mutations_during_gossip += 1
            return super().apply_claims(*args, **kwargs)

        def release(self, *args, **kwargs):
            if self.in_gossip:
                self.mutations_during_gossip += 1
            return super().release(*args, **kwargs)

    eng = EventEngine()
    cell = SpyCellState(2, 16.0, 64.0)
    rng = RNGManager(5)
    col = MetricsCollector()
    g_cfg = GossipConfig(
        enabled=True,
        topology="complete",
        fanout=1,
        interval=0.05,
        gossip_content=GossipContent.COMMIT_AND_RELEASE,
        latency_median=0.001,
        latency_sigma=0.0,
    )
    proto = GossipProtocol(config=g_cfg, engine=eng, rng_mgr=rng, n_schedulers=2)
    s0 = OmegaScheduler(scheduler_id=0, name="s0", engine=eng, cell=cell, rng_mgr=rng, collector=col, gossip=proto, gossip_config=g_cfg)
    s1 = OmegaScheduler(scheduler_id=1, name="s1", engine=eng, cell=cell, rng_mgr=rng, collector=col, gossip=proto, gossip_config=g_cfg)
    s0.sync_view(0.0)
    s1.sync_view(0.0)

    # Place task on machine 0 via s0, then release it -> s1 learns seq=2 release and ignores seq=1 placement.
    cell.apply_claims([TentativeClaim(0, 0, 8.0, 16.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.1)
    notice_rel = cell.release(0, 8.0, 16.0, now=0.2)
    assert notice_rel.seq == 2

    proto.emit_release_delta(0, notice_rel, now=0.2)
    # Also test StateHint path.
    proto.emit_commit_deltas(0, [], [StateHint(machine=1, seq=4, free_cpu=12.0, free_mem=48.0)], now=0.2)

    cell.in_gossip = True
    eng.run(until=0.5)
    cell.in_gossip = False

    assert cell.mutations_during_gossip == 0
    assert s1.view is not None
    assert int(s1.view.seq[0]) == 2
    assert float(s1.view.free_cpu[0]) == 16.0
    assert int(s1.view.seq[1]) == 4
    assert float(s1.view.free_cpu[1]) == 12.0

    # Stale older placement delta (seq=1) arriving later must NOT overwrite seq=2.
    assert s1.on_gossip_deltas((Delta(machine=0, seq=1, free_cpu=8.0, free_mem=48.0, origin_scheduler=0),), 0.6) == 0
    assert int(s1.view.seq[0]) == 2
    assert float(s1.view.free_cpu[0]) == 16.0


@pytest.mark.parametrize("policy", [ConflictPolicy.NO_REACTION, ConflictPolicy.REPAIR, ConflictPolicy.ABORT_RESTART])
def test_reaction_policies_hand_computed_scenario(policy: ConflictPolicy) -> None:
    """Constructed mid-decision invalidation verifies exact claim transitions & cost accounting."""
    eng = EventEngine()
    cell = CellState(n_machines=2, cpus_per_machine=8.0, mem_per_machine=32.0)
    rng = RNGManager(11)
    col = MetricsCollector()
    g_cfg = GossipConfig(
        enabled=True,
        topology="complete",
        fanout=1,
        interval=0.05,
        conflict_policy=policy,
        repair_alpha=1.0,
        latency_median=0.001,
        latency_sigma=0.0,
    )
    proto = GossipProtocol(config=g_cfg, engine=eng, rng_mgr=rng, n_schedulers=2)
    s0 = OmegaScheduler(
        scheduler_id=0, name="s0", engine=eng, cell=cell, rng_mgr=rng, collector=col,
        t_job_by_kind={JobKind.BATCH: 1.0, JobKind.SERVICE: 1.0},
        t_task_by_kind={JobKind.BATCH: 0.5, JobKind.SERVICE: 0.5},
        gossip=proto, gossip_config=g_cfg,
    )
    _s1 = OmegaScheduler(
        scheduler_id=1, name="s1", engine=eng, cell=cell, rng_mgr=rng, collector=col,
        gossip=proto, gossip_config=g_cfg,
    )

    # Job 1 needs 1 task of 6 cores; s0 starts at t=0.0 (decision_time = 1.0 + 0.5 = 1.5s).
    job = JobSpec(job_id=1, kind=JobKind.BATCH, submit_time=0.0, n_tasks=1, cpu=6.0, mem=8.0, duration=5.0)
    s0.submit_job(job)
    assert s0.active_attempt is not None
    placed_m = s0.active_attempt.tentative.active_claims()[0].machine
    other_m = 1 - placed_m

    # At t=0.4, another scheduler takes 5 cores on `placed_m` (leaving 3 < 6) and gossip delivers delta.
    def _steal(_: None) -> None:
        cell.apply_claims([TentativeClaim(0, placed_m, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.4)
        s0.on_gossip_deltas((Delta(machine=placed_m, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),), 0.4)

    eng.schedule_at(0.4, EventKind.GOSSIP_DELIVER, 99, _steal)
    eng.run(until=0.45)

    if policy is ConflictPolicy.NO_REACTION:
        assert s0.active_attempt is not None
        assert s0.active_attempt.tentative.active_claims()[0].status is ClaimStatus.ACTIVE
        eng.run()
        rec = col.jobs[1]
        assert rec.outcome is OutcomeLabel.FULLY_PLACED
        assert rec.conflicts == 1
        assert rec.work_conflict == pytest.approx(1.5)
        assert rec.work_productive == pytest.approx(1.5)
    elif policy is ConflictPolicy.REPAIR:
        assert s0.active_attempt is not None
        claims = s0.active_attempt.tentative.claims
        assert claims[0].status is ClaimStatus.REPLACED
        assert claims[1].status is ClaimStatus.ACTIVE
        assert claims[1].machine == other_m
        s0.active_attempt.tentative.verify_load_invariant()
        eng.run()
        rec = col.jobs[1]
        assert rec.outcome is OutcomeLabel.FULLY_PLACED
        assert rec.conflicts == 0
        assert rec.repairs == 1
        assert rec.work_productive == pytest.approx(1.5)
        assert rec.work_reaction == pytest.approx(1.5)  # repair_alpha*1.0 + 1*0.5
    elif policy is ConflictPolicy.ABORT_RESTART:
        eng.run()
        rec = col.jobs[1]
        assert rec.outcome is OutcomeLabel.FULLY_PLACED
        assert rec.aborts == 1
        assert rec.conflicts == 0
        assert rec.work_reaction == pytest.approx(0.4)  # aborted elapsed busy time at t=0.4
        assert rec.work_productive == pytest.approx(1.5)
