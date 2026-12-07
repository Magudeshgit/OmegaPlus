"""Project experiment definitions for Table G and Amendment A1 (G0, G0b, G1–G6, *_A1)."""

from __future__ import annotations

from omegaplus.core.types import ConflictPolicy, GossipContent, RepairMode, RepairOverhead
from omegaplus.experiments.registry import (
    ArmConfig,
    ExperimentConfig,
    ProfileConfig,
    register_experiment,
)
from omegaplus.gossip.messages import GossipConfig


def _default_gossip(**overrides: object) -> GossipConfig:
    base = {
        "enabled": True,
        "topology": "random_regular",
        "k": 3,
        "fanout": 2,
        "interval": 0.1,
        "ttl": 6,
        "latency_median": 0.002,
        "latency_sigma": 0.5,
        "loss_prob": 0.0,
        "conflict_policy": ConflictPolicy.REPAIR,
        "repair_mode": RepairMode.SLOT_AWARE,
        "repair_overhead": RepairOverhead.PER_ATTEMPT,
        "repair_alpha": 1.0,
        "max_repairs_per_attempt": 8,
        "max_extension_factor": 2.0,
        "gossip_content": GossipContent.COMMIT_AND_RELEASE,
    }
    base.update(overrides)
    return GossipConfig.model_validate(base)


def _eager_gossip(**overrides: object) -> GossipConfig:
    return _default_gossip(
        repair_mode=RepairMode.EAGER,
        repair_overhead=RepairOverhead.PER_EVENT,
        max_repairs_per_attempt=0,
        max_extension_factor=0.0,
        **overrides,
    )


def build_g0(profile: ProfileConfig) -> ExperimentConfig:
    """G0: Sanity equivalence with core_trace_hash & invariants (PLAN §10.2, A1 WP3/WP4)."""
    return ExperimentConfig(
        id="G0",
        title="G0 — Sanity equivalence (gossip off vs fanout=0 vs loss=1.0 vs slot_aware)",
        description="Verify that non-delivering Gossip modes match plain Omega core event traces and invariants.",
        profile=profile,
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
                name="omegaplus_fanout0",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(fanout=0, conflict_policy=ConflictPolicy.NO_REACTION),
            ),
            ArmConfig(
                name="omegaplus_loss1",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(loss_prob=1.0, conflict_policy=ConflictPolicy.NO_REACTION),
            ),
            ArmConfig(
                name="omegaplus_slot_fanout0",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(fanout=0, conflict_policy=ConflictPolicy.REPAIR),
            ),
        ],
        seeds=profile.seeds,
    )


def build_g0b(profile: ProfileConfig) -> ExperimentConfig:
    """G0b: Strict no-contention (monolithic) and low-contention controls (PLAN §10.2)."""
    return ExperimentConfig(
        id="G0b",
        title="Control G0b — Strict no-contention & low-contention controls",
        description=(
            "(i) strict_single: single monolithic scheduler handling all jobs (conflict_waste = reaction_waste = 0); "
            "(ii) low_contention_omega: Omega 1+1 at 0.05x arrival rate."
        ),
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=1,
        n_service_schedulers=1,
        sweep_param="none",
        sweep_values=[1.0],
        arms=[
            ArmConfig(
                name="strict_single",
                scheduler_type="monolithic_multi",
                batch_lambda_scale=1.0,
                service_lambda_scale=1.0,
            ),
            ArmConfig(
                name="low_contention_omega",
                scheduler_type="omega",
                batch_lambda_scale=0.05,
                service_lambda_scale=0.05,
            ),
        ],
        seeds=profile.seeds,
    )


def build_g1(profile: ProfileConfig) -> ExperimentConfig:
    """G1: Legacy Phase 2 headline — Omega vs eager OmegaPlus vs no_reaction."""
    return ExperimentConfig(
        id="G1",
        title="G1 — Omega vs OmegaPlus (repair) & no_reaction control",
        description=(
            "Sweep t_job(service) on Cluster B at high contention (4 batch + 1 service, 4x batch load) "
            "comparing Omega, OmegaPlus (repair, alpha=1), and no_reaction control."
        ),
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.01, 0.03, 0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(
                name="omegaplus_no_reaction",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_eager_gossip(conflict_policy=ConflictPolicy.NO_REACTION),
            ),
            ArmConfig(
                name="omegaplus",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_eager_gossip(conflict_policy=ConflictPolicy.REPAIR, repair_alpha=1.0),
            ),
        ],
        seeds=profile.seeds,
    )


def build_g2(profile: ProfileConfig) -> ExperimentConfig:
    """G2: Residual-conflict diagnostics on G1 operating points."""
    return ExperimentConfig(
        id="G2",
        title="G2 — Residual-conflict diagnostics (lag, staleness, knowledge labels)",
        description="Measure base_lag, view_lag, staleness_age CDFs, conflict labels, and sampled-delta lifecycles.",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.01, 0.1, 1.0, 10.0, 100.0],
        track_staleness=True,
        gossip_samples_csv=True,
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(
                name="omegaplus_no_reaction",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(conflict_policy=ConflictPolicy.NO_REACTION),
            ),
            ArmConfig(
                name="omegaplus",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(conflict_policy=ConflictPolicy.REPAIR, repair_alpha=1.0),
            ),
        ],
        seeds=profile.seeds,
    )


def build_g3(profile: ProfileConfig) -> ExperimentConfig:
    """G3 (WP2 expanded): Probe dissemination across k, fanout, interval, ttl, loss, n."""
    return ExperimentConfig(
        id="G3",
        title="G3 — Probe dissemination (WP2 interval-paced + delta cross-check)",
        description="Complete §10.2 probe sweeps over k, fanout, interval, ttl, loss_prob, and scheduler count.",
        profile=profile,
        clusters=["b"],
        n_service_schedulers=1,
        sweep_param="n_schedulers",
        sweep_values=[5.0, 10.0, 20.0, 33.0],
        probe_only=True,
        probe_trials=200,
        arms=[
            ArmConfig(name="rr_k2_f2", gossip_enabled=True, gossip=_default_gossip(k=2, fanout=2, interval=0.1, ttl=6)),
            ArmConfig(name="rr_k3_f1", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=1, interval=0.1, ttl=6)),
            ArmConfig(name="rr_k3_f2", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.1, ttl=6)),
            ArmConfig(name="rr_k3_f3", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=3, interval=0.1, ttl=6)),
            ArmConfig(name="rr_k4_f2", gossip_enabled=True, gossip=_default_gossip(k=4, fanout=2, interval=0.1, ttl=6)),
            ArmConfig(name="rr_k6_f3", gossip_enabled=True, gossip=_default_gossip(k=6, fanout=3, interval=0.1, ttl=6)),
            ArmConfig(name="rr_k3_f2_i10ms", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.01, ttl=6)),
            ArmConfig(name="rr_k3_f2_i50ms", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.05, ttl=6)),
            ArmConfig(name="rr_k3_f2_i500ms", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.5, ttl=6)),
            ArmConfig(name="rr_k3_f2_ttl3", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.1, ttl=3, auto_ttl=False)),
            ArmConfig(name="rr_k3_f2_loss10", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.1, ttl=6, loss_prob=0.1)),
            ArmConfig(name="rr_k3_f2_loss30", gossip_enabled=True, gossip=_default_gossip(k=3, fanout=2, interval=0.1, ttl=6, loss_prob=0.3)),
            ArmConfig(name="ring_f2", gossip_enabled=True, gossip=_default_gossip(topology="ring", k=2, fanout=2, interval=0.1, ttl=16)),
        ],
        seeds=profile.seeds,
    )


def build_g4(profile: ProfileConfig) -> ExperimentConfig:
    """G4: Overhead vs benefit trade-off across scheduler counts and apply_cost_per_delta."""
    return ExperimentConfig(
        id="G4",
        title="G4 — Gossip overhead vs stale-waste reduction trade-off",
        description="Vary scheduler count {2,5,10,20,33} and virtual apply_cost_per_delta {0,1us,10us,100us}.",
        profile=profile,
        clusters=["b"],
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="n_schedulers",
        sweep_values=[2.0, 5.0, 10.0, 20.0, 33.0],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(name="cost_0us", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(apply_cost_per_delta=0.0)),
            ArmConfig(name="cost_1us", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(apply_cost_per_delta=1e-6)),
            ArmConfig(name="cost_10us", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(apply_cost_per_delta=1e-5)),
            ArmConfig(name="cost_100us", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(apply_cost_per_delta=1e-4)),
        ],
        seeds=profile.seeds,
    )


def build_g5(profile: ProfileConfig) -> ExperimentConfig:
    """G5: Multi-scheduler scaling (N_batch in {1,2,4,8,16,32}) Omega vs OmegaPlus."""
    return ExperimentConfig(
        id="G5",
        title="G5 — Multi-scheduler scaling (Omega vs OmegaPlus)",
        description="Sweep n_batch_schedulers in {1,2,4,8,16,32} on Cluster B at 4x batch load.",
        profile=profile,
        clusters=["b"],
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="n_batch_schedulers",
        sweep_values=[1.0, 2.0, 4.0, 8.0, 16.0, 32.0],
        reuse_arms=["omega"],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(name="omegaplus", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(conflict_policy=ConflictPolicy.REPAIR, repair_alpha=1.0)),
        ],
        seeds=profile.seeds,
    )


def build_g6(profile: ProfileConfig) -> ExperimentConfig:
    """G6: Policy & cost-model sensitivity (no_reaction, repair alpha=0/1, abort_restart)."""
    return ExperimentConfig(
        id="G6",
        title="G6 — Reaction policy & repair_alpha sensitivity",
        description="Compare omega, no_reaction, repair (alpha=0,1), and abort_restart across t_job(service).",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1, 1.0, 10.0],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(name="no_reaction", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(conflict_policy=ConflictPolicy.NO_REACTION)),
            ArmConfig(name="repair_alpha0", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(conflict_policy=ConflictPolicy.REPAIR, repair_alpha=0.0)),
            ArmConfig(name="repair_alpha1", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(conflict_policy=ConflictPolicy.REPAIR, repair_alpha=1.0)),
            ArmConfig(name="abort_restart", scheduler_type="omega", gossip_enabled=True, gossip=_eager_gossip(conflict_policy=ConflictPolicy.ABORT_RESTART)),
        ],
        seeds=profile.seeds,
    )


# --- Amendment A1 Stage B–E Experiments ---


def build_g6_a1(profile: ProfileConfig) -> ExperimentConfig:
    """G6_A1 (Stage B, Gate 4): slot_aware + per_attempt alpha sweep at t_job(service)=0.1 + omega canary."""
    return ExperimentConfig(
        id="G6_A1",
        title="G6_A1 — Decisive Gate 4 test: slot_aware + per_attempt alpha sweep",
        description="Evaluate slot_aware + per_attempt across alpha in {0, 0.25, 0.5, 1.0} at t_job(svc)=0.1 (+ omega seed 42 canary; pass --set reuse_from=... to merge G6 baseline arms).",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1],
        reuse_arms=["omega", "no_reaction", "repair_alpha0", "repair_alpha1"],
        arms=[
            ArmConfig(name="omega_canary", scheduler_type="omega", gossip_enabled=False, only_seeds=[42]),
            ArmConfig(name="omegaplus_slot_a0", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(repair_alpha=0.0)),
            ArmConfig(name="omegaplus_slot_a0.25", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(repair_alpha=0.25)),
            ArmConfig(name="omegaplus_slot_a0.5", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(repair_alpha=0.5)),
            ArmConfig(name="omegaplus_slot_a1", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(repair_alpha=1.0)),
        ],
        seeds=profile.seeds,
    )


def build_g6_a1_cap(profile: ProfileConfig) -> ExperimentConfig:
    """G6_A1_cap: Repair-count cap ablation on omegaplus_slot_a1 ({0, 16, 32}) at t_job(service)=0.1."""
    return ExperimentConfig(
        id="G6_A1_cap",
        title="G6_A1_cap — Repair cap ablation on omegaplus_slot_a1",
        description="Sweep max_repairs_per_attempt in {0 (unlimited), 16, 32} at t_job(svc)=0.1; reuse omega/baseline and cap=8 rows via --set reuse_from=...",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1],
        reuse_arms=["omega", "no_reaction", "repair_alpha0", "repair_alpha1", "omegaplus_slot_a1"],
        arms=[
            ArmConfig(
                name="omegaplus_slot_a1_cap16",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(repair_alpha=1.0, max_repairs_per_attempt=16),
            ),
            ArmConfig(
                name="omegaplus_slot_a1_cap32",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(repair_alpha=1.0, max_repairs_per_attempt=32),
            ),
            ArmConfig(
                name="omegaplus_slot_a1_cap0",
                scheduler_type="omega",
                gossip_enabled=True,
                gossip=_default_gossip(repair_alpha=1.0, max_repairs_per_attempt=0),
            ),
        ],
        seeds=profile.seeds,
    )


def build_g1_a1(profile: ProfileConfig) -> ExperimentConfig:
    """G1_A1 (Stage C): t_job(service) in {0.1, 1, 10, 30} with WP3 censored waits & WP4 repair."""
    return ExperimentConfig(
        id="G1_A1",
        title="G1_A1 — Headline Omega vs OmegaPlus (slot_aware) with censored waits & saturation",
        description="Sweep t_job(service) in {0.1, 1.0, 10.0, 30.0} on Cluster B 4x (use --set reuse_from=<G1_dir> to reuse omega).",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1, 1.0, 10.0, 30.0],
        reuse_arms=["omega"],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(name="omegaplus", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(repair_alpha=1.0)),
        ],
        seeds=profile.seeds,
    )


def build_g4_a1(profile: ProfileConfig) -> ExperimentConfig:
    """G4_A1 (Stage D): Reduced grid {5,10,20,33} x apply_cost {0, 100us} with WP1 topology & WP4 repair."""
    return ExperimentConfig(
        id="G4_A1",
        title="G4_A1 — Overhead trade-off (WP1 connected topology + WP4 slot_aware)",
        description="Schedulers in {5, 10, 20, 33} x apply_cost in {0, 100us} plus omega baseline.",
        profile=profile,
        clusters=["b"],
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="n_schedulers",
        sweep_values=[5.0, 10.0, 20.0, 33.0],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(name="cost_0us", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(apply_cost_per_delta=0.0)),
            ArmConfig(name="cost_100us", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(apply_cost_per_delta=1e-4)),
        ],
        seeds=profile.seeds,
    )


def build_g5_a1(profile: ProfileConfig) -> ExperimentConfig:
    """G5_A1 (Stage D): Scaling n_batch in {1,2,4,8,16,32} with WP1 topology & WP4 repair."""
    return ExperimentConfig(
        id="G5_A1",
        title="G5_A1 — Multi-scheduler scaling (WP1 connected topology + WP4 slot_aware)",
        description="Sweep n_batch_schedulers in {1,2,4,8,16,32} at 4x load (use --set reuse_from=<G5_dir> to reuse omega).",
        profile=profile,
        clusters=["b"],
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="n_batch_schedulers",
        sweep_values=[1.0, 2.0, 4.0, 8.0, 16.0, 32.0],
        reuse_arms=["omega"],
        arms=[
            ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False),
            ArmConfig(name="omegaplus", scheduler_type="omega", gossip_enabled=True, gossip=_default_gossip(repair_alpha=1.0)),
        ],
        seeds=profile.seeds,
    )


def build_g7_a1(profile: ProfileConfig) -> ExperimentConfig:
    """G7_A1 (Stage E): interval in {10, 25, 50, 100} ms x fanout in {2, 3} at t_job(service)=0.1."""
    arms = [ArmConfig(name="omega", scheduler_type="omega", gossip_enabled=False)]
    for iv_ms in (10, 25, 50, 100):
        for fanout in (2, 3):
            arms.append(
                ArmConfig(
                    name=f"int{iv_ms}ms_f{fanout}",
                    scheduler_type="omega",
                    gossip_enabled=True,
                    gossip=_default_gossip(interval=iv_ms / 1000.0, fanout=fanout, repair_alpha=1.0),
                )
            )
    return ExperimentConfig(
        id="G7_A1",
        title="G7_A1 — Parameter sensitivity (interval x fanout) at t_job(service)=0.1",
        description="Grid over gossip_interval {10,25,50,100} ms and fanout {2,3} targeting information-late conflicts.",
        profile=profile,
        clusters=["b"],
        n_batch_schedulers=4,
        n_service_schedulers=1,
        batch_lambda_scale=4.0,
        sweep_param="t_job_service",
        sweep_values=[0.1],
        arms=arms,
        seeds=profile.seeds,
    )


def register_project_experiments() -> None:
    """Register Table G and Amendment A1 project experiments."""
    specs = [
        ("G0", "G0 — Sanity equivalence", "Gossip off vs fanout=0 vs loss=1.0 vs slot_aware (+ trace hash).", "must_have", build_g0),
        ("G0b", "Control G0b — Strict & low-contention controls", "Single-scheduler strict and 0.05x Omega controls.", "must_have", build_g0b),
        ("G1", "G1 — Headline Omega vs OmegaPlus", "Stale-state waste, conflicts, wait, and overhead vs t_job(service).", "must_have", build_g1),
        ("G2", "G2 — Residual-conflict diagnostics", "Lag/staleness CDFs, conflict labels, and delta lifecycles.", "must_have", build_g2),
        ("G3", "G3 — Probe dissemination (WP2)", "Expanded probe sweeps over k, fanout, interval, ttl, loss, n.", "must_have", build_g3),
        ("G4", "G4 — Overhead vs benefit trade-off", "Messages/deltas vs stale-waste reduction across scheduler counts & apply_cost.", "must_have", build_g4),
        ("G5", "G5 — Multi-scheduler scaling", "Conflict fraction and stale-waste fraction vs n_batch_schedulers.", "must_have", build_g5),
        ("G6", "G6 — Policy & cost-model sensitivity", "no_reaction, repair (alpha=0,1), and abort_restart comparison.", "must_have", build_g6),
        ("G6_A1", "G6_A1 — Stage B Gate 4 slot_aware alpha sweep", "slot_aware + per_attempt across alpha {0,0.25,0.5,1} + omega canary.", "must_have", build_g6_a1),
        ("G6_A1_cap", "G6_A1_cap — Repair cap ablation", "omegaplus_slot_a1 with max_repairs_per_attempt in {0, 16, 32} (+ reused cap=8 & baseline).", "must_have", build_g6_a1_cap),
        ("G1_A1", "G1_A1 — Stage C headline t_job sweep", "t_job(svc) in {0.1,1,10,30} with WP3 censored wait & WP4 repair.", "must_have", build_g1_a1),
        ("G4_A1", "G4_A1 — Stage D overhead trade-off", "Schedulers {5,10,20,33} x cost {0,100us} with WP1/WP4 fixes.", "must_have", build_g4_a1),
        ("G5_A1", "G5_A1 — Stage D scaling", "n_batch in {1,2,4,8,16,32} with WP1/WP4 fixes.", "must_have", build_g5_a1),
        ("G7_A1", "G7_A1 — Stage E parameter sensitivity", "interval {10,25,50,100} ms x fanout {2,3} at t_job(svc)=0.1.", "optional", build_g7_a1),
    ]
    for exp_id, title, desc, tier, builder in specs:
        register_experiment(
            exp_id=exp_id,
            title=title,
            description=desc,
            tier=tier,  # type: ignore[arg-type]
            builder=builder,
        )


register_project_experiments()
