"""WP4 tests for slot_aware repair, per_attempt overhead, caps, property, and G0 equivalence."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from omegaplus.core.cellstate import CellState
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.transaction import TentativeClaim
from omegaplus.core.types import ClaimStatus, ConflictMode, ConflictPolicy, EventKind, JobKind, OutcomeLabel, RepairMode, RepairOverhead, TxnMode
from omegaplus.experiments.registry import ArmConfig, ExperimentConfig, ProfileConfig
from omegaplus.experiments.runner import _SimulationTask, _run_simulation_task
from omegaplus.gossip.messages import Delta, GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.schedulers.base import JobSpec, schedule_job_arrivals
from omegaplus.schedulers.omega import OmegaScheduler


def _make_10task_setup(
    *,
    repair_mode: RepairMode = RepairMode.SLOT_AWARE,
    repair_overhead: RepairOverhead = RepairOverhead.PER_ATTEMPT,
    repair_alpha: float = 1.0,
    max_repairs_per_attempt: int = 8,
    max_extension_factor: float = 2.0,
    n_machines: int = 10,
    seed: int = 17,
) -> tuple[EventEngine, CellState, MetricsCollector, OmegaScheduler, JobSpec]:
    eng = EventEngine()
    # One machine capacity = 8 CPU / 32 RAM; 1 task = 6 CPU -> max 1 task/machine.
    cell = CellState(n_machines=n_machines, cpus_per_machine=8.0, mem_per_machine=32.0)
    rng = RNGManager(seed)
    col = MetricsCollector()
    g_cfg = GossipConfig(
        enabled=True,
        topology="complete",
        fanout=1,
        interval=0.05,
        conflict_policy=ConflictPolicy.REPAIR,
        repair_mode=repair_mode,
        repair_overhead=repair_overhead,
        repair_alpha=repair_alpha,
        max_repairs_per_attempt=max_repairs_per_attempt,
        max_extension_factor=max_extension_factor,
        latency_median=0.001,
        latency_sigma=0.0,
    )
    proto = GossipProtocol(config=g_cfg, engine=eng, rng_mgr=rng, n_schedulers=2)
    s0 = OmegaScheduler(
        scheduler_id=0,
        name="s0",
        engine=eng,
        cell=cell,
        rng_mgr=rng,
        collector=col,
        t_job_by_kind={JobKind.BATCH: 0.1, JobKind.SERVICE: 0.1},
        t_task_by_kind={JobKind.BATCH: 0.005, JobKind.SERVICE: 0.005},
        gossip=proto,
        gossip_config=g_cfg,
    )
    _s1 = OmegaScheduler(
        scheduler_id=1, name="s1", engine=eng, cell=cell, rng_mgr=rng, collector=col, gossip=proto, gossip_config=g_cfg,
    )
    job = JobSpec(job_id=1, kind=JobKind.BATCH, submit_time=0.0, n_tasks=10, cpu=6.0, mem=8.0, duration=5.0)
    return eng, cell, col, s0, job


def test_slot_aware_delta_at_k0_silently_retracts_zero_waste() -> None:
    """WP4 Test 1: n=10, t_job=0.1, t_task=0.005, tau=0.05 (k=0) -> RETRACTED, ext=0, reaction_waste=0."""
    eng, cell, col, s0, job = _make_10task_setup(n_machines=12)
    s0.submit_job(job)
    assert s0.active_attempt is not None
    claims = list(s0.active_attempt.tentative.active_claims())
    assert len(claims) == 10
    target_machines = [claims[0].machine, claims[9].machine]

    def _steal(_: None) -> None:
        deltas = []
        for m in target_machines:
            cell.apply_claims([TentativeClaim(0, m, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.05)
            deltas.append(Delta(machine=m, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1))
        s0.on_gossip_deltas(tuple(deltas), 0.05)

    eng.schedule_at(0.05, EventKind.GOSSIP_DELIVER, 99, _steal)
    eng.run(until=0.06)

    assert s0.active_attempt is not None
    retracted = [c for c in s0.active_attempt.tentative.claims if c.status is ClaimStatus.RETRACTED]
    replaced = [c for c in s0.active_attempt.tentative.claims if c.status is ClaimStatus.REPLACED]
    assert len(retracted) == 2
    assert len(replaced) == 0
    assert s0.active_attempt.extension_s == 0.0

    eng.run()
    rec = col.jobs[1]
    assert rec.outcome is OutcomeLabel.FULLY_PLACED
    assert rec.work_reaction == 0.0
    assert rec.repairs == 0


def test_slot_aware_delta_at_k5_splits_paid_vs_free() -> None:
    """WP4 Test 2: tau=0.125 (k=5) -> i<5 repaired (cost t_task*n_rep + alpha*t_job), i>=5 free."""
    eng, cell, col, s0, job = _make_10task_setup(n_machines=14)
    s0.submit_job(job)
    assert s0.active_attempt is not None
    claims = list(s0.active_attempt.tentative.active_claims())
    # Invalidate claim slot 2 (i < 5) and claim slot 7 (i >= 5).
    m_paid = claims[2].machine
    m_free = claims[7].machine

    def _steal(_: None) -> None:
        cell.apply_claims([TentativeClaim(0, m_paid, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.125)
        cell.apply_claims([TentativeClaim(0, m_free, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.125)
        s0.on_gossip_deltas(
            (
                Delta(machine=m_paid, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),
                Delta(machine=m_free, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),
            ),
            0.125,
        )

    eng.schedule_at(0.125, EventKind.GOSSIP_DELIVER, 99, _steal)
    eng.run(until=0.13)

    assert s0.active_attempt is not None
    retracted = [c for c in s0.active_attempt.tentative.claims if c.status is ClaimStatus.RETRACTED]
    replaced = [c for c in s0.active_attempt.tentative.claims if c.status is ClaimStatus.REPLACED]
    assert len(replaced) == 1 and replaced[0].slot_idx == 2
    assert len(retracted) == 1 and retracted[0].slot_idx == 7
    assert s0.active_attempt.extension_s == pytest.approx(0.1 + 0.005 * 1)

    eng.run()
    rec = col.jobs[1]
    assert rec.work_reaction == pytest.approx(0.1 + 0.005)
    assert rec.repairs == 1


@pytest.mark.parametrize("overhead_mode", [RepairOverhead.PER_ATTEMPT, RepairOverhead.PER_EVENT])
def test_two_deltas_overhead_per_attempt_vs_per_event(overhead_mode: RepairOverhead) -> None:
    """WP4 Test 3: Two deltas in one attempt -> per_attempt charges alpha*t_job once; per_event twice."""
    eng, cell, col, s0, job = _make_10task_setup(
        repair_mode=RepairMode.SLOT_AWARE,
        repair_overhead=overhead_mode,
        n_machines=16,
    )
    s0.submit_job(job)
    assert s0.active_attempt is not None
    claims = list(s0.active_attempt.tentative.active_claims())
    m0 = claims[0].machine
    m1 = claims[1].machine

    def _d1(_: None) -> None:
        cell.apply_claims([TentativeClaim(0, m0, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.12)
        s0.on_gossip_deltas((Delta(machine=m0, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),), 0.12)

    def _d2(_: None) -> None:
        cell.apply_claims([TentativeClaim(0, m1, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.13)
        s0.on_gossip_deltas((Delta(machine=m1, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),), 0.13)

    eng.schedule_at(0.12, EventKind.GOSSIP_DELIVER, 99, _d1)
    eng.schedule_at(0.13, EventKind.GOSSIP_DELIVER, 99, _d2)
    eng.run()

    rec = col.jobs[1]
    assert rec.repairs == 2
    expected_ext = (0.1 + 2 * 0.005) if overhead_mode is RepairOverhead.PER_ATTEMPT else (2 * 0.1 + 2 * 0.005)
    assert rec.work_reaction == pytest.approx(expected_ext)


def test_repair_cap_stops_repairs_and_commits() -> None:
    """WP4 Test 4: Repeated deltas hit max_repairs_per_attempt; attempt commits; repair_cap_hits == 1."""
    eng, cell, col, s0, job = _make_10task_setup(
        repair_mode=RepairMode.SLOT_AWARE,
        repair_overhead=RepairOverhead.PER_ATTEMPT,
        max_repairs_per_attempt=2,
        n_machines=18,
    )
    s0.submit_job(job)
    assert s0.active_attempt is not None
    claims = list(s0.active_attempt.tentative.active_claims())
    targets = [claims[0].machine, claims[1].machine, claims[2].machine]

    for idx, (tau, m) in enumerate(zip((0.12, 0.125, 0.13), targets), start=1):
        def _steal(_: None, t=tau, mach=m) -> None:
            cell.apply_claims([TentativeClaim(0, mach, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=t)
            s0.on_gossip_deltas((Delta(machine=mach, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),), t)

        eng.schedule_at(tau, EventKind.GOSSIP_DELIVER, 99 + idx, _steal)

    eng.run()
    rec = col.jobs[1]
    assert rec.repairs == 2
    assert rec.cap_hits_repairs == 1
    assert rec.cap_hits_extension == 0
    assert rec.repair_cap_hits == 1
    assert rec.outcome is OutcomeLabel.FULLY_PLACED
    assert rec.conflicts == 1  # 3rd un-repaired claim conflicted cleanly at commit

    from omegaplus.metrics.aggregate import aggregate_run_metrics

    s_row, _ = aggregate_run_metrics(
        col, warmup_seconds=0.0, measured_seconds=10.0, bucket_seconds=10.0, n_schedulers=2, metadata={}
    )
    assert s_row["cap_hits_repairs"] == 1
    assert s_row["cap_hits_extension"] == 0
    assert s_row["repairs_per_attempt_p50"] == pytest.approx(2.0)
    assert s_row["repairs_per_attempt_p90"] == pytest.approx(2.0)
    assert s_row["repairs_per_attempt_p99"] == pytest.approx(2.0)


def test_extension_cap_splits_cap_hits_extension() -> None:
    """Extension factor cap sets cap_hits_extension without incrementing cap_hits_repairs."""
    eng, cell, col, s0, job = _make_10task_setup(
        repair_mode=RepairMode.SLOT_AWARE,
        repair_overhead=RepairOverhead.PER_ATTEMPT,
        max_repairs_per_attempt=0,
        max_extension_factor=0.5,  # base_decision=0.15s => cap at 0.075s; 1st repair adds 0.105s > 0.075s
        n_machines=18,
    )
    s0.submit_job(job)
    assert s0.active_attempt is not None
    claims = list(s0.active_attempt.tentative.active_claims())
    targets = [claims[0].machine, claims[1].machine]

    for idx, (tau, m) in enumerate(zip((0.12, 0.125), targets), start=1):
        def _steal(_: None, t=tau, mach=m) -> None:
            cell.apply_claims([TentativeClaim(0, mach, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=t)
            s0.on_gossip_deltas((Delta(machine=mach, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1),), t)

        eng.schedule_at(tau, EventKind.GOSSIP_DELIVER, 99 + idx, _steal)

    eng.run()
    rec = col.jobs[1]
    assert rec.repairs == 1
    assert rec.cap_hits_repairs == 0
    assert rec.cap_hits_extension == 1
    assert rec.repair_cap_hits == 1


def test_eager_per_event_regression_against_golden_fixture() -> None:
    """WP4 Test 5 (adapted to frozen golden fixture): eager + per_event reproduces exact baseline."""
    golden_path = Path(__file__).resolve().parents[1] / "golden" / "a1_baseline.json"
    expected = json.loads(golden_path.read_text(encoding="utf-8"))["omegaplus"]

    prof = ProfileConfig(
        name="golden",
        machines=200,
        warmup_seconds=120.0,
        measured_seconds=480.0,
        bucket_seconds=120.0,
        seeds=1,
        sweep_points=1,
    )
    arm = ArmConfig(
        name="omegaplus",
        scheduler_type="omega",
        gossip_enabled=True,
        gossip=GossipConfig(
            enabled=True,
            conflict_policy=ConflictPolicy.REPAIR,
            repair_mode=RepairMode.EAGER,
            repair_overhead=RepairOverhead.PER_EVENT,
            repair_alpha=1.0,
            max_repairs_per_attempt=0,
            max_extension_factor=0.0,
        ),
    )
    cfg = ExperimentConfig(
        id="A1_GOLDEN",
        profile=prof,
        clusters=["b"],
        n_batch_schedulers=3,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1],
        arms=[arm],
        seeds=1,
        base_seed=42,
    )
    task = _SimulationTask(
        config_dict=cfg.model_dump(mode="json"),
        cluster="b",
        sweep_value=0.1,
        arm_dict=arm.model_dump(mode="json"),
        seed=42,
        collect_jobs=False,
    )
    actual, _, _, _, _, _ = _run_simulation_task(task)
    assert actual["work_reaction"] == pytest.approx(expected["work_reaction"], abs=1e-12)
    assert actual["stale_waste_fraction"] == pytest.approx(expected["stale_waste_fraction"], abs=1e-12)


@settings(max_examples=20, deadline=None)
@given(
    tau=st.floats(min_value=0.01, max_value=0.149),
    n_steal=st.integers(min_value=1, max_value=5),
)
def test_property_alpha0_reaction_waste_bound(tau: float, n_steal: int) -> None:
    """WP4 Test 6: With alpha=0, reaction_waste <= 2 * t_task * (#paid-infeasible claims)."""
    eng, cell, col, s0, job = _make_10task_setup(
        repair_mode=RepairMode.SLOT_AWARE,
        repair_overhead=RepairOverhead.PER_ATTEMPT,
        repair_alpha=0.0,
        n_machines=12,
    )
    s0.submit_job(job)
    assert s0.active_attempt is not None
    claims = list(s0.active_attempt.tentative.active_claims())
    chosen = [claims[i].machine for i in range(n_steal)]

    def _steal(_: None) -> None:
        deltas = []
        for m in chosen:
            cell.apply_claims([TentativeClaim(0, m, 5.0, 8.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=tau)
            deltas.append(Delta(machine=m, seq=1, free_cpu=3.0, free_mem=24.0, origin_scheduler=1))
        s0.on_gossip_deltas(tuple(deltas), tau)

    eng.schedule_at(tau, EventKind.GOSSIP_DELIVER, 99, _steal)
    eng.run()
    rec = col.jobs[1]
    paid_claims = rec.repaired_claims_total
    assert rec.work_reaction <= 2.0 * 0.005 * paid_claims + 1e-12


def test_g0_equivalence_slot_aware_core_trace_hash(tmp_path: Path) -> None:
    """WP4 Test 7: slot_aware under gossip off / fanout=0 / loss=1.0 produces identical core_trace_hash."""
    prof = ProfileConfig(name="tiny", machines=80, warmup_seconds=20.0, measured_seconds=40.0, bucket_seconds=20.0, seeds=1, sweep_points=1)
    cfg = ExperimentConfig(
        id="G0",
        profile=prof,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="none",
        sweep_values=[1.0],
        record_core_trace=True,
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(
                name="slot_fanout0",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=GossipConfig(
                    enabled=True,
                    fanout=0,
                    conflict_policy=ConflictPolicy.REPAIR,
                    repair_mode=RepairMode.SLOT_AWARE,
                    repair_overhead=RepairOverhead.PER_ATTEMPT,
                ),
            ),
            ArmConfig(
                name="slot_loss1",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=GossipConfig(
                    enabled=True,
                    fanout=2,
                    loss_prob=1.0,
                    conflict_policy=ConflictPolicy.REPAIR,
                    repair_mode=RepairMode.SLOT_AWARE,
                    repair_overhead=RepairOverhead.PER_ATTEMPT,
                ),
            ),
        ],
        seeds=1,
        base_seed=42,
        out_dir=str(tmp_path),
    )
    hashes = []
    for arm in cfg.arms:
        task = _SimulationTask(
            config_dict=cfg.model_dump(mode="json"),
            cluster="b",
            sweep_value=1.0,
            arm_dict=arm.model_dump(mode="json"),
            seed=42,
            collect_jobs=False,
        )
        s_row, _, _, _, _, _ = _run_simulation_task(task)
        assert s_row["invariant_work_identity_ok"] is True
        assert s_row["invariant_no_overcommit_ok"] is True
        hashes.append(s_row["core_trace_hash"])
    assert len(hashes[0]) == 16
    assert hashes[0] == hashes[1] == hashes[2]
