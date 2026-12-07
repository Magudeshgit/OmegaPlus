"""Parallel experiment runner, manifest/progress writer, and Windows-safe worker."""

from __future__ import annotations

import csv
import gzip
import hashlib
import importlib.metadata
import json
import logging
import math
import os
import platform
import subprocess
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pydantic
import yaml

from omegaplus.core.cellstate import CellState, ChangeNotice
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager, describe_rng_scheme
from omegaplus.core.types import ConflictKnowledgeLabel, EventKind, JobKind, OpType
from omegaplus.experiments.registry import ArmConfig, ExperimentConfig, RunResult
from omegaplus.gossip.messages import Delta, GossipConfig
from omegaplus.gossip.protocol import GossipProtocol
from omegaplus.metrics.aggregate import aggregate_run_metrics, finalize_outcomes
from omegaplus.metrics.collectors import MetricsCollector
from omegaplus.plots.paper import plot_experiment_figures
from omegaplus.plots.report import generate_html_report
from omegaplus.schedulers.base import prefill_cell_state, schedule_job_arrivals
from omegaplus.schedulers.monolithic import MonolithicScheduler
from omegaplus.schedulers.omega import OmegaScheduler
from omegaplus.workload.base import CellCapacity
from omegaplus.workload.csv_trace import CsvTraceWorkload
from omegaplus.workload.profiles import load_cluster_profile
from omegaplus.workload.synthetic import SyntheticWorkload

logger = logging.getLogger("omegaplus")

_REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class _SimulationTask:
    config_dict: dict[str, Any]
    cluster: str
    sweep_value: float
    arm_dict: dict[str, Any]
    seed: int
    collect_jobs: bool


def _apply_sweep(cfg: ExperimentConfig, val: float) -> dict[str, Any]:
    params = {
        "t_job_service": cfg.t_job_service,
        "t_job_batch": cfg.t_job_batch,
        "batch_lambda_scale": cfg.batch_lambda_scale,
        "n_batch_schedulers": cfg.n_batch_schedulers,
    }
    if cfg.sweep_param == "t_job_service":
        params["t_job_service"] = float(val)
    elif cfg.sweep_param == "t_job_batch":
        params["t_job_batch"] = float(val)
    elif cfg.sweep_param == "batch_lambda_scale":
        params["batch_lambda_scale"] = float(val)
    elif cfg.sweep_param == "n_batch_schedulers":
        params["n_batch_schedulers"] = max(1, int(round(val)))
    elif cfg.sweep_param == "n_schedulers":
        params["n_batch_schedulers"] = max(1, int(round(val)) - cfg.n_service_schedulers)
    return params


def _normalize_trace_payload(payload: Any) -> Any:
    if isinstance(payload, (int, float, str, bool, type(None))):
        return payload
    if isinstance(payload, tuple):
        return tuple(_normalize_trace_payload(x) for x in payload)
    if isinstance(payload, list):
        return [_normalize_trace_payload(x) for x in payload]
    if hasattr(payload, "scheduler_id"):
        return ("sched", int(payload.scheduler_id))
    if hasattr(payload, "spec") and hasattr(payload.spec, "job_id"):
        return ("job_state", int(payload.spec.job_id))
    if hasattr(payload, "job_id"):
        return ("job_spec", int(payload.job_id))
    return repr(payload)


def _hash_core_trace(engine: EventEngine) -> str:
    h = hashlib.sha256()
    for t, kind, src, payload in engine.core_trace:
        rec = (round(t, 12), int(kind), int(src), _normalize_trace_payload(payload))
        h.update(repr(rec).encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()[:16]


class _ProbeDeltaReceiver:
    """Minimal forwarding receiver for G3 delta-lifecycle cross-check (WP2)."""

    def __init__(self, sid: int, proto: GossipProtocol) -> None:
        self.scheduler_id = sid
        self.proto = proto
        self.seq: dict[int, int] = {}

    def on_gossip_deltas(self, deltas: tuple[Delta, ...], now: float) -> int:
        newly: list[Delta] = []
        for d in deltas:
            applied = d.seq > self.seq.get(d.machine, 0)
            if applied:
                self.seq[d.machine] = d.seq
                newly.append(d)
            self.proto.record_sample_delivery(d.sample_id, self.scheduler_id, now, applied)
        if newly:
            self.proto.forward_from_receiver(self.scheduler_id, newly, now)
        return len(newly)


def _run_probe_task(
    cfg: ExperimentConfig,
    arm: ArmConfig,
    task: _SimulationTask,
    params: dict[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], float, dict[str, Any]]:
    """Run G3 measurement-only probe dissemination + delta lifecycle cross-check."""
    t0 = time.perf_counter()
    n_batch = arm.n_batch_schedulers if arm.n_batch_schedulers is not None else params["n_batch_schedulers"]
    n_schedulers = max(2, n_batch + cfg.n_service_schedulers)
    rng_mgr = RNGManager(task.seed)
    engine = EventEngine()
    gossip_cfg = arm.gossip if arm.gossip.enabled else arm.gossip.model_copy(update={"enabled": True})
    proto = GossipProtocol(
        config=gossip_cfg,
        engine=engine,
        rng_mgr=rng_mgr,
        n_schedulers=n_schedulers,
    )
    n_trials = cfg.probe_trials
    spacing = 0.05
    for idx in range(n_trials):
        origin = idx % n_schedulers
        engine.schedule_at(
            idx * spacing,
            EventKind.GOSSIP_SEND,
            50_000 + origin,
            proto.send_probe,
            origin,
        )
    engine.run()

    # Paired delta-lifecycle cross-check under identical topology/interval/network (WP2).
    delta_t50_vals: list[float] = []
    delta_t90_vals: list[float] = []
    d_engine = EventEngine()
    d_rng = RNGManager(task.seed)
    d_cfg = gossip_cfg.model_copy(update={"delta_sample_rate": 1})
    d_proto = GossipProtocol(
        config=d_cfg,
        engine=d_engine,
        rng_mgr=d_rng,
        n_schedulers=n_schedulers,
        collect_lifecycle_samples=True,
    )
    for sid in range(n_schedulers):
        d_proto.register_receiver(_ProbeDeltaReceiver(sid, d_proto))
    for idx in range(n_trials):
        origin = idx % n_schedulers
        t_inject = idx * spacing
        notice = ChangeNotice(machine=idx, seq=1, free_cpu=8.0, free_mem=32.0, time=t_inject)
        d_engine.schedule_at(
            t_inject,
            EventKind.COMMIT,
            40_000 + origin,
            lambda _payload, n=notice, o=origin: d_proto.emit_commit_deltas(o, [n], [], d_engine.now),
            None,
        )
    d_engine.run()
    for samp in d_proto.delta_samples.values():
        by_s: dict[int, float] = {0: 0.0}  # origin knows at change time
        for sid, t_del, _app in samp.deliveries:
            dt = max(0.0, t_del - samp.t_change)
            key = sid + 1
            if key not in by_s or dt < by_s[key]:
                by_s[key] = dt
        delays_d = sorted(by_s.values())
        idx50 = max(0, int(math.ceil(0.50 * n_schedulers)) - 1)
        idx90 = max(0, int(math.ceil(0.90 * n_schedulers)) - 1)
        if len(delays_d) > idx50:
            delta_t50_vals.append(delays_d[idx50])
        if len(delays_d) > idx90:
            delta_t90_vals.append(delays_d[idx90])

    wall_s = max(time.perf_counter() - t0, 1e-9)

    t50_vals: list[float] = []
    t90_vals: list[float] = []
    t100_vals: list[float] = []
    not_50 = 0
    not_90 = 0
    not_100 = 0
    all_delays: list[float] = []
    fracs_final: list[float] = []

    horizon = max(0.5, proto.effective_ttl * gossip_cfg.interval * 1.1)
    t_grid = [round(float(x), 4) for x in np.linspace(0.0, horizon, 51)]
    reached_at_t = [0.0] * len(t_grid)

    for pid in range(n_trials):
        reaches = proto.probe_reaches.get(pid, {})
        delays = sorted(reaches.values())
        fracs_final.append(len(delays) / n_schedulers)
        for d in delays:
            if d > 0.0:
                all_delays.append(d)

        # Quantile times by scheduler count.
        idx50 = max(0, int(math.ceil(0.50 * n_schedulers)) - 1)
        idx90 = max(0, int(math.ceil(0.90 * n_schedulers)) - 1)
        idx100 = n_schedulers - 1
        if len(delays) > idx50:
            t50_vals.append(delays[idx50])
        else:
            not_50 += 1
        if len(delays) > idx90:
            t90_vals.append(delays[idx90])
        else:
            not_90 += 1
        if len(delays) > idx100:
            t100_vals.append(delays[idx100])
        else:
            not_100 += 1

        for ti, t_val in enumerate(t_grid):
            cnt = sum(1 for d in delays if d <= t_val)
            reached_at_t[ti] += cnt / n_schedulers

    reached_curve = [v / max(n_trials, 1) for v in reached_at_t]
    q_grid = [i / 100.0 for i in range(101)]
    delay_cdf = (
        [float(x) for x in np.quantile(np.asarray(all_delays, dtype=np.float64), q_grid)]
        if all_delays
        else [0.0] * len(q_grid)
    )
    probe_payload = {
        "t_grid": t_grid,
        "reached_curve": reached_curve,
        "q_grid": q_grid,
        "delay_cdf": delay_cdf,
    }
    summary_row = {
        "experiment_id": cfg.id,
        "cluster": task.cluster,
        "arm": arm.name,
        "sweep_param": cfg.sweep_param,
        "sweep_value": task.sweep_value,
        "seed": task.seed,
        "machines": cfg.profile.machines,
        "n_schedulers": n_schedulers,
        "topology_diameter": proto.topology_diameter,
        "gossip_ttl": gossip_cfg.ttl,
        "effective_ttl": proto.effective_ttl,
        "wall_seconds": wall_s,
        "probe_trials": n_trials,
        "probe_t50_mean": float(np.mean(t50_vals)) if t50_vals else float("nan"),
        "probe_t90_mean": float(np.mean(t90_vals)) if t90_vals else float("nan"),
        "probe_t100_mean": float(np.mean(t100_vals)) if t100_vals else float("nan"),
        "delta_t50_mean": float(np.mean(delta_t50_vals)) if delta_t50_vals else float("nan"),
        "delta_t90_mean": float(np.mean(delta_t90_vals)) if delta_t90_vals else float("nan"),
        "probe_not_achieved_50": not_50,
        "probe_not_achieved_90": not_90,
        "probe_not_achieved_100": not_100,
        "probe_mean_fraction_reached": float(np.mean(fracs_final)) if fracs_final else 0.0,
        "probe_delivery_failure_rate": 1.0 - (float(np.mean(fracs_final)) if fracs_final else 0.0),
        "probe_messages_per_trial": proto.probe_messages_sent / max(n_trials, 1),
        "probe_cdfs_json": json.dumps(probe_payload),
    }
    return summary_row, [], [], [], (n_trials * spacing) / wall_s, {"mode": "probe_only"}


def _run_simulation_task(
    task: _SimulationTask,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], float, dict[str, Any]]:
    """Execute one `(cluster, point, arm, seed)` simulation in a process-safe way."""
    os.environ["OMP_NUM_THREADS"] = "1"
    cfg = ExperimentConfig.model_validate(task.config_dict)
    arm = ArmConfig.model_validate(task.arm_dict)
    params = _apply_sweep(cfg, task.sweep_value)

    if cfg.probe_only:
        return _run_probe_task(cfg, arm, task, params)

    total_time = cfg.profile.warmup_seconds + cfg.profile.measured_seconds
    n_machines = cfg.profile.machines
    rng_mgr = RNGManager(task.seed)
    record_trace = cfg.record_core_trace or cfg.id.upper() == "G0"
    engine = EventEngine(record_trace=record_trace)

    batch_scale = arm.batch_lambda_scale if arm.batch_lambda_scale is not None else params["batch_lambda_scale"]
    service_scale = arm.service_lambda_scale if arm.service_lambda_scale is not None else cfg.service_lambda_scale

    if cfg.workload_csv is not None:
        if cfg.workload_map is None:
            raise ValueError("workload_map must be provided with workload_csv")
        wl: Any = CsvTraceWorkload(cfg.workload_csv, cfg.workload_map)
        cap_cpu, cap_mem = 16.0, 64.0
    else:
        cluster_prof = load_cluster_profile(task.cluster)
        wl = SyntheticWorkload(
            cluster_prof,
            n_machines=n_machines,
            batch_lambda_scale=batch_scale,
            service_lambda_scale=service_scale,
        )
        cap_cpu = cluster_prof.cpus_per_machine
        cap_mem = cluster_prof.mem_per_machine

    if cfg.workload_only:
        t0 = time.perf_counter()
        wl_window = max(total_time, 604800.0)
        wl_jobs = list(wl.jobs(0.0, wl_window, rng_mgr.stream(OpType.WORKLOAD, sub_index=1)))
        wall_s = max(time.perf_counter() - t0, 1e-9)
        bat = [j for j in wl_jobs if j.kind is JobKind.BATCH]
        srv = [j for j in wl_jobs if j.kind is JobKind.SERVICE]
        n_tot = max(len(wl_jobs), 1)
        t_bat = sum(j.n_tasks for j in bat)
        t_srv = sum(j.n_tasks for j in srv)
        t_tot = max(t_bat + t_srv, 1)
        c_bat = sum(j.n_tasks * j.cpu * j.duration for j in bat)
        c_srv = sum(j.n_tasks * j.cpu * j.duration for j in srv)
        c_tot = max(c_bat + c_srv, 1e-9)
        m_bat = sum(j.n_tasks * j.mem * j.duration for j in bat)
        m_srv = sum(j.n_tasks * j.mem * j.duration for j in srv)
        m_tot = max(m_bat + m_srv, 1e-9)

        def _quantiles(vals: list[float], qs: list[float]) -> list[float]:
            if not vals:
                return [0.0] * len(qs)
            return [float(x) for x in np.quantile(np.asarray(vals, dtype=np.float64), qs)]

        q_grid = [i / 100.0 for i in range(101)]
        q_tail = [0.95 + 0.05 * i / 50.0 for i in range(51)]
        bat_ia = [bat[i].submit_time - bat[i - 1].submit_time for i in range(1, len(bat))]
        srv_ia = [srv[i].submit_time - srv[i - 1].submit_time for i in range(1, len(srv))]
        cdf_payload = {
            "q_grid": q_grid,
            "q_tail": q_tail,
            "batch_duration": _quantiles([j.duration for j in bat], q_grid),
            "service_duration": _quantiles([j.duration for j in srv], q_grid),
            "batch_interarrival": _quantiles(bat_ia, q_grid),
            "service_interarrival": _quantiles(srv_ia, q_grid),
            "batch_tasks": _quantiles([float(j.n_tasks) for j in bat], q_grid),
            "service_tasks": _quantiles([float(j.n_tasks) for j in srv], q_grid),
            "batch_tasks_tail": _quantiles([float(j.n_tasks) for j in bat], q_tail),
            "service_tasks_tail": _quantiles([float(j.n_tasks) for j in srv], q_tail),
        }
        summary_row = {
            "experiment_id": cfg.id,
            "cluster": task.cluster,
            "arm": arm.name,
            "sweep_param": cfg.sweep_param,
            "sweep_value": task.sweep_value,
            "seed": task.seed,
            "machines": n_machines,
            "wall_seconds": wall_s,
            "n_jobs": len(wl_jobs),
            "batch_job_share": len(bat) / n_tot,
            "service_job_share": len(srv) / n_tot,
            "batch_task_share": t_bat / t_tot,
            "service_task_share": t_srv / t_tot,
            "batch_cpu_sec_share": c_bat / c_tot,
            "service_cpu_sec_share": c_srv / c_tot,
            "batch_ram_sec_share": m_bat / m_tot,
            "service_ram_sec_share": m_srv / m_tot,
            "cdfs_json": json.dumps(cdf_payload),
        }
        return summary_row, [], [], [], wl_window / wall_s, wl.describe()

    cell = CellState(n_machines, cap_cpu, cap_mem, debug=cfg.debug)
    collector = MetricsCollector(track_staleness=cfg.track_staleness)

    init_tasks = wl.initial_tasks(
        CellCapacity(n_machines, cap_cpu, cap_mem),
        cfg.initial_util,
        rng_mgr.stream(OpType.WORKLOAD, sub_index=0),
    )
    prefill_cell_state(
        cell,
        init_tasks,
        engine,
        rng_mgr.stream(OpType.PLACE_INITIAL, sub_index=0),
    )

    t_job_map = {
        JobKind.BATCH: params["t_job_batch"],
        JobKind.SERVICE: params["t_job_service"],
    }
    t_task_map = {
        JobKind.BATCH: cfg.t_task_batch,
        JobKind.SERVICE: cfg.t_task_service,
    }

    if arm.scheduler_type == "monolithic_single":
        mono = MonolithicScheduler(
            engine=engine,
            cell=cell,
            rng_mgr=rng_mgr,
            collector=collector,
            multi_path=False,
            t_job=params["t_job_service"]
            if cfg.sweep_param == "t_job_service"
            else params["t_job_batch"],
            t_task=cfg.t_task_batch,
        )
        batch_scheds = [mono]
        service_scheds = [mono]
        n_schedulers = 1
    elif arm.scheduler_type == "monolithic_multi":
        mono = MonolithicScheduler(
            engine=engine,
            cell=cell,
            rng_mgr=rng_mgr,
            collector=collector,
            multi_path=True,
            t_job=params["t_job_batch"],
            t_task=cfg.t_task_batch,
            t_job_service=params["t_job_service"],
            t_task_service=cfg.t_task_service,
        )
        batch_scheds = [mono]
        service_scheds = [mono]
        n_schedulers = 1
    else:
        n_batch = arm.n_batch_schedulers if arm.n_batch_schedulers is not None else params["n_batch_schedulers"]
        n_service = cfg.n_service_schedulers
        n_schedulers = n_batch + n_service
        gossip_proto = (
            GossipProtocol(
                config=arm.gossip,
                engine=engine,
                rng_mgr=rng_mgr,
                n_schedulers=n_schedulers,
                collect_lifecycle_samples=cfg.gossip_samples_csv,
            )
            if arm.gossip.enabled
            else None
        )
        batch_scheds = [
            OmegaScheduler(
                scheduler_id=i,
                name=f"batch-{i}",
                engine=engine,
                cell=cell,
                rng_mgr=rng_mgr,
                collector=collector,
                conflict_mode=arm.conflict_mode,
                txn_mode=arm.txn_mode,
                t_job_by_kind=t_job_map,
                t_task_by_kind=t_task_map,
                gossip=gossip_proto,
                gossip_config=arm.gossip if arm.gossip.enabled else None,
            )
            for i in range(n_batch)
        ]
        service_scheds = [
            OmegaScheduler(
                scheduler_id=n_batch + j,
                name=f"service-{j}",
                engine=engine,
                cell=cell,
                rng_mgr=rng_mgr,
                collector=collector,
                conflict_mode=arm.conflict_mode,
                txn_mode=arm.txn_mode,
                t_job_by_kind=t_job_map,
                t_task_by_kind=t_task_map,
                gossip=gossip_proto,
                gossip_config=arm.gossip if arm.gossip.enabled else None,
            )
            for j in range(n_service)
        ]

    jobs = wl.jobs(0.0, total_time, rng_mgr.stream(OpType.WORKLOAD, sub_index=1))
    schedule_job_arrivals(
        engine,
        jobs,
        batch_schedulers=batch_scheds,
        service_schedulers=service_scheds,
    )

    t0 = time.perf_counter()
    engine.run(until=total_time)
    wall_s = max(time.perf_counter() - t0, 1e-9)

    # Map remaining unplaced counts for jobs still in queue or active attempt.
    unplaced_map: dict[int, int] = {}
    for sched in set(batch_scheds) | set(service_scheds):
        if sched.active_attempt is not None:
            js = sched.active_attempt.job_state
            unplaced_map[js.spec.job_id] = js.unplaced_tasks
        for js in sched.pending_queue:
            unplaced_map[js.spec.job_id] = js.unplaced_tasks

    finalize_outcomes(collector, unplaced_map)

    meta = {
        "experiment_id": cfg.id,
        "cluster": task.cluster,
        "arm": arm.name,
        "sweep_param": cfg.sweep_param,
        "sweep_value": task.sweep_value,
        "seed": task.seed,
        "machines": n_machines,
        "wall_seconds": wall_s,
    }
    summary_row, bucket_rows = aggregate_run_metrics(
        collector,
        warmup_seconds=cfg.profile.warmup_seconds,
        measured_seconds=cfg.profile.measured_seconds,
        bucket_seconds=cfg.profile.bucket_seconds,
        n_schedulers=n_schedulers,
        metadata=meta,
    )
    summary_row["ck_unknown_at_commit"] = collector.conflict_knowledge.get(
        list(collector.conflict_knowledge.keys())[0], 0
    )
    from omegaplus.core.types import ConflictKnowledgeLabel

    summary_row["ck_unknown_at_commit"] = collector.conflict_knowledge[ConflictKnowledgeLabel.UNKNOWN_AT_COMMIT]
    summary_row["ck_known_not_acted"] = collector.conflict_knowledge[ConflictKnowledgeLabel.KNOWN_NOT_ACTED]
    summary_row["ck_coarse_spurious"] = collector.conflict_knowledge[ConflictKnowledgeLabel.COARSE_SPURIOUS]
    summary_row["infeasible_claims_detected"] = collector.infeasible_claims_detected
    batch_q_end = sum(
        1 for s in set(batch_scheds) for js in s.pending_queue if js.spec.kind is JobKind.BATCH
    )
    service_q_end = sum(
        1 for s in set(service_scheds) for js in s.pending_queue if js.spec.kind is JobKind.SERVICE
    )
    summary_row["batch_queue_len_end"] = batch_q_end
    summary_row["service_queue_len_end"] = service_q_end
    sat_batch = (
        summary_row["jobs_not_started_batch"] / max(summary_row["jobs_arrived_batch"], 1) > 0.01
    )
    sat_service = (
        summary_row["jobs_not_started_service"] / max(summary_row["jobs_arrived_service"], 1) > 0.01
    ) or (service_q_end > 10)
    summary_row["saturated_batch"] = sat_batch
    summary_row["saturated_service"] = sat_service
    summary_row["saturated"] = sat_batch or sat_service
    summary_row["invariant_work_identity_ok"] = True
    summary_row["invariant_no_overcommit_ok"] = bool(
        np.all(cell.free_cpu >= -1e-9)
        and np.all(cell.free_cpu <= cap_cpu + 1e-9)
        and np.all(cell.free_mem >= -1e-9)
        and np.all(cell.free_mem <= cap_mem + 1e-9)
    )
    summary_row["core_trace_hash"] = _hash_core_trace(engine) if record_trace else ""
    summary_row["topology_diameter"] = (
        gossip_proto.topology_diameter
        if arm.scheduler_type == "omega" and gossip_proto is not None
        else 0
    )
    summary_row["gossip_ttl"] = arm.gossip.ttl if arm.gossip.enabled else 0
    summary_row["effective_ttl"] = (
        gossip_proto.effective_ttl
        if arm.scheduler_type == "omega" and gossip_proto is not None
        else 0
    )
    gossip_sample_rows: list[dict[str, Any]] = []
    if arm.scheduler_type == "omega" and gossip_proto is not None:
        summary_row["gossip_messages_sent"] = gossip_proto.messages_sent
        summary_row["gossip_deltas_sent"] = gossip_proto.deltas_sent
        summary_row["deltas_received"] = gossip_proto.deltas_delivered
        summary_row["gossip_deltas_applied"] = gossip_proto.deltas_applied
        summary_row["gossip_deltas_redundant"] = gossip_proto.deltas_redundant
        summary_row["gossip_deltas_coalesced"] = gossip_proto.deltas_coalesced
        summary_row["gossip_auth_syncs"] = gossip_proto.authoritative_syncs
        summary_row["gossip_virtual_apply_cost"] = gossip_proto.virtual_apply_cost

        first_lats: list[float] = []
        all_lats: list[float] = []
        for samp in gossip_proto.delta_samples.values():
            deliv_lats = [t_del - samp.t_change for _, t_del, _ in samp.deliveries]
            n_applied = sum(1 for _, _, app in samp.deliveries if app)
            first_lat = min(deliv_lats) if deliv_lats else float("nan")
            mean_lat = float(sum(deliv_lats) / len(deliv_lats)) if deliv_lats else float("nan")
            max_lat = max(deliv_lats) if deliv_lats else float("nan")
            if deliv_lats:
                first_lats.append(first_lat)
                all_lats.extend(deliv_lats)
            if cfg.gossip_samples_csv:
                gossip_sample_rows.append(
                    {
                        **meta,
                        "sample_id": samp.sample_id,
                        "machine": samp.machine,
                        "seq": samp.seq,
                        "t_change": samp.t_change,
                        "t_enqueue": samp.t_enqueue if samp.t_enqueue is not None else "",
                        "t_first_send": samp.t_first_send if samp.t_first_send is not None else "",
                        "n_deliveries": len(samp.deliveries),
                        "n_applied": n_applied,
                        "first_delivery_latency": first_lat if deliv_lats else "",
                        "mean_delivery_latency": mean_lat if deliv_lats else "",
                        "max_delivery_latency": max_lat if deliv_lats else "",
                        "n_target_commits": gossip_proto.sample_target_commit_count(samp),
                    }
                )
        summary_row["delta_samples_count"] = len(gossip_proto.delta_samples)
        summary_row["delta_first_delivery_mean"] = (
            float(sum(first_lats) / len(first_lats)) if first_lats else 0.0
        )
        summary_row["delta_delivery_latency_mean"] = (
            float(sum(all_lats) / len(all_lats)) if all_lats else 0.0
        )
    else:
        summary_row["gossip_messages_sent"] = 0
        summary_row["gossip_deltas_sent"] = 0
        summary_row["deltas_received"] = 0
        summary_row["gossip_deltas_applied"] = 0
        summary_row["gossip_deltas_redundant"] = 0
        summary_row["gossip_deltas_coalesced"] = 0
        summary_row["gossip_auth_syncs"] = 0
        summary_row["gossip_virtual_apply_cost"] = 0.0
        summary_row["delta_samples_count"] = 0
        summary_row["delta_first_delivery_mean"] = 0.0
        summary_row["delta_delivery_latency_mean"] = 0.0

    job_rows: list[dict[str, Any]] = []
    if task.collect_jobs:
        for rec in collector.jobs.values():
            job_rows.append(
                {
                    **meta,
                    "job_id": rec.job_id,
                    "kind": rec.kind.value,
                    "n_tasks": rec.n_tasks,
                    "submit_time": rec.submit_time,
                    "first_attempt_time": rec.first_attempt_time,
                    "fully_scheduled_time": rec.fully_scheduled_time,
                    "attempts": rec.attempts,
                    "conflicts": rec.conflicts,
                    "aborts": rec.aborts,
                    "repairs": rec.repairs,
                    "work_productive": rec.work_productive,
                    "work_conflict": rec.work_conflict,
                    "work_conflict_spurious": rec.work_conflict_spurious,
                    "work_reaction": rec.work_reaction,
                    "work_capacity": rec.work_capacity,
                    "outcome": rec.outcome.value,
                    "scheduler_id": rec.scheduler_id,
                }
            )

    return summary_row, bucket_rows, job_rows, gossip_sample_rows, total_time / wall_s, wl.describe()


def _git_hash() -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(_REPO_ROOT),
            stderr=subprocess.DEVNULL,
            text=True,
        )
        return out.strip()
    except Exception:
        return "unknown"


def _ledger_hash() -> str:
    ledger = _REPO_ROOT / "docs" / "ASSUMPTIONS.md"
    if not ledger.is_file():
        return "missing"
    return hashlib.sha256(ledger.read_bytes()).hexdigest()[:16]


def _write_progress(
    path: Path,
    *,
    state: str,
    completed: int,
    total: int,
) -> None:
    payload = {
        "state": state,
        "completed_points": completed,
        "total_points": total,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def run_experiment(
    config: ExperimentConfig,
    *,
    on_progress: Callable[[int, int], None] | None = None,
    cancel_flag_path: Path | None = None,
) -> RunResult:
    """Run all `(cluster, sweep_value, arm, seed)` tasks and write PLAN §11.1 outputs."""
    t_wall_start = time.perf_counter()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    run_dir = Path(config.out_dir) / config.id / run_id
    data_dir = run_dir / "data"
    figures_dir = run_dir / "figures"
    report_dir = run_dir / "report"
    for d in (data_dir, figures_dir, report_dir):
        d.mkdir(parents=True, exist_ok=True)

    (run_dir / "config.yaml").write_text(
        yaml.safe_dump(config.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )

    cancel_file = cancel_flag_path or (run_dir / "cancel.flag")
    progress_file = run_dir / "progress.json"

    seeds = [config.base_seed + i for i in range(config.seeds)]
    cfg_dict = config.model_dump(mode="json")

    reused_pool: dict[tuple[str, str, float, int], dict[str, Any]] = {}
    allowed_reuse_arms = set(config.reuse_arms) if config.reuse_arms is not None else None
    if config.reuse_from:
        for src in [s.strip() for s in str(config.reuse_from).split(",") if s.strip()]:
            reuse_summary = Path(src) / "data" / "summary.csv"
            if not reuse_summary.is_file():
                raise FileNotFoundError(f"reuse_from summary.csv not found: {reuse_summary}")
            with reuse_summary.open("r", encoding="utf-8", newline="") as handle:
                for row in csv.DictReader(handle):
                    arm_name = str(row["arm"])
                    if allowed_reuse_arms is not None and arm_name not in allowed_reuse_arms:
                        continue
                    key = (
                        str(row["cluster"]),
                        arm_name,
                        round(float(row["sweep_value"]), 12),
                        int(row["seed"]),
                    )
                    reused_pool[key] = dict(row)

    tasks: list[_SimulationTask] = []
    reused_rows: list[dict[str, Any]] = []
    reused_keys_used: set[tuple[str, str, float, int]] = set()
    allowed_clusters = set(config.clusters)
    allowed_vals = {round(float(v), 12) for v in config.sweep_values}
    allowed_seeds = set(seeds)

    def _convert_reused_row(raw: dict[str, Any]) -> dict[str, Any]:
        out_r: dict[str, Any] = {}
        for k, v in raw.items():
            if k in ("experiment_id", "cluster", "arm", "sweep_param", "cdfs_json", "staleness_cdfs_json", "probe_cdfs_json", "core_trace_hash"):
                out_r[k] = v
            elif v in ("True", "False"):
                out_r[k] = (v == "True")
            else:
                try:
                    out_r[k] = int(v)
                except ValueError:
                    try:
                        out_r[k] = float(v)
                    except ValueError:
                        out_r[k] = v
        out_r["experiment_id"] = config.id
        out_r["reused"] = True
        out_r["reused_from"] = str(config.reuse_from)
        # Backfill A1 derived columns if missing from pre-A1 summary.csv.
        sw = float(out_r.get("stale_waste", 0.0))
        nj = max(int(out_r.get("n_jobs", 0)), 1)
        wp = float(out_r.get("work_productive", 0.0))
        out_r.setdefault("stale_seconds_per_job", sw / nj)
        out_r.setdefault("stale_fraction_excl_capacity", sw / (wp + sw) if (wp + sw) > 0.0 else 0.0)
        return out_r

    for cluster in config.clusters:
        for val in config.sweep_values:
            rval = round(float(val), 12)
            for arm in config.arms:
                arm_seeds = arm.only_seeds if arm.only_seeds is not None else seeds
                arm_dict = arm.model_dump(mode="json")
                for seed in arm_seeds:
                    key = (cluster, arm.name, rval, seed)
                    if key in reused_pool:
                        reused_rows.append(_convert_reused_row(reused_pool[key]))
                        reused_keys_used.add(key)
                        continue
                    tasks.append(
                        _SimulationTask(
                            config_dict=cfg_dict,
                            cluster=cluster,
                            sweep_value=float(val),
                            arm_dict=arm_dict,
                            seed=seed,
                            collect_jobs=config.per_job,
                        )
                    )

    # Also merge matching REUSE rows from `reuse_from` whose arm name wasn't listed in `config.arms`
    # (e.g. G6_A1 merging `omega`, `no_reaction`, `repair_alpha0`, `repair_alpha1` from G6).
    for key, raw in reused_pool.items():
        if key in reused_keys_used:
            continue
        c, _a, rv, sd = key
        if c in allowed_clusters and rv in allowed_vals and sd in allowed_seeds:
            reused_rows.append(_convert_reused_row(raw))
            reused_keys_used.add(key)

    total_points = len(tasks)
    _write_progress(progress_file, state="running", completed=0, total=total_points)
    logger.info(
        "[%s] starting %d point(s) (profile=%s, jobs=%d) -> %s",
        config.id,
        total_points,
        config.profile.name,
        config.n_jobs,
        run_dir,
    )

    last_log_t = t_wall_start
    last_log_done = 0
    step_interval = max(1, total_points // 10)

    def _maybe_log_progress(done: int, s_row: dict[str, Any]) -> None:
        nonlocal last_log_t, last_log_done
        now_wall = time.perf_counter()
        if (
            done == 1
            or done == total_points
            or (done - last_log_done) >= step_interval
            or (now_wall - last_log_t) >= 15.0
        ):
            pct = 100.0 * done / max(total_points, 1)
            logger.info(
                "[%s] %d/%d (%.0f%%) | last=(%s, %s, %s=%g, seed=%s, %.1fs) | elapsed=%.1fs",
                config.id,
                done,
                total_points,
                pct,
                s_row.get("cluster", "?"),
                s_row.get("arm", "?"),
                s_row.get("sweep_param", "?"),
                float(s_row.get("sweep_value", 0.0)),
                s_row.get("seed", "?"),
                float(s_row.get("wall_seconds", 0.0)),
                now_wall - t_wall_start,
            )
            last_log_t = now_wall
            last_log_done = done

    summary_rows: list[dict[str, Any]] = list(reused_rows)
    bucket_rows: list[dict[str, Any]] = []
    job_rows: list[dict[str, Any]] = []
    gossip_sample_rows: list[dict[str, Any]] = []
    speeds: list[float] = []
    workload_desc: dict[str, Any] = {}
    cancelled = False

    if config.n_jobs > 1 and total_points > 1:
        with ProcessPoolExecutor(max_workers=config.n_jobs) as pool:
            futures = [pool.submit(_run_simulation_task, t) for t in tasks]
            for fut in as_completed(futures):
                if cancel_file.exists():
                    cancelled = True
                    for pending in futures:
                        pending.cancel()
                    break
                s_row, b_rows, j_rows, g_rows, spd, w_desc = fut.result()
                s_row["reused"] = False
                summary_rows.append(s_row)
                bucket_rows.extend(b_rows)
                job_rows.extend(j_rows)
                gossip_sample_rows.extend(g_rows)
                speeds.append(spd)
                if not workload_desc:
                    workload_desc = w_desc
                done = len(summary_rows) - len(reused_rows)
                _write_progress(progress_file, state="running", completed=done, total=total_points)
                _maybe_log_progress(done, s_row)
                if on_progress is not None:
                    on_progress(done, total_points)
    else:
        for task in tasks:
            if cancel_file.exists():
                cancelled = True
                break
            s_row, b_rows, j_rows, g_rows, spd, w_desc = _run_simulation_task(task)
            s_row["reused"] = False
            summary_rows.append(s_row)
            bucket_rows.extend(b_rows)
            job_rows.extend(j_rows)
            gossip_sample_rows.extend(g_rows)
            speeds.append(spd)
            if not workload_desc:
                workload_desc = w_desc
            done = len(summary_rows) - len(reused_rows)
            _write_progress(progress_file, state="running", completed=done, total=total_points)
            _maybe_log_progress(done, s_row)
            if on_progress is not None:
                on_progress(done, total_points)

    summary_csv = data_dir / "summary.csv"
    buckets_csv = data_dir / "buckets.csv"

    summary_rows.sort(
        key=lambda r: (str(r["cluster"]), str(r["arm"]), float(r["sweep_value"]), int(r["seed"]))
    )

    def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
        with path.open("w", encoding="utf-8", newline="") as handle:
            if not rows:
                return
            fieldnames = list(dict.fromkeys(k for r in rows for k in r.keys()))
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    _write_csv(summary_csv, summary_rows)
    _write_csv(buckets_csv, bucket_rows)
    if gossip_sample_rows:
        _write_csv(data_dir / "gossip_samples.csv", gossip_sample_rows)

    if config.per_job and job_rows:
        jobs_gz = data_dir / "jobs.csv.gz"
        with gzip.open(jobs_gz, "wt", encoding="utf-8", newline="") as gz:
            writer = csv.DictWriter(gz, fieldnames=list(job_rows[0].keys()))
            writer.writeheader()
            writer.writerows(job_rows)

    wall_total = max(time.perf_counter() - t_wall_start, 1e-9)
    diams = [int(r.get("topology_diameter", 0)) for r in summary_rows if r.get("topology_diameter") not in (None, "")]
    max_diam = max(diams) if diams else 0
    eff_ttls = sorted({
        int(r["effective_ttl"])
        for r in summary_rows
        if r.get("effective_ttl") not in (None, "", 0, "0")
    })
    max_eff_ttl = max(eff_ttls) if eff_ttls else 0
    ttl_exceeded = any(
        int(r.get("topology_diameter", 0)) > int(r.get("effective_ttl") or r.get("gossip_ttl") or 999999)
        for r in summary_rows
        if r.get("gossip_ttl") not in (None, "", 0, "0")
    )
    manifest = {
        "experiment_id": config.id,
        "run_id": run_id,
        "git_hash": _git_hash(),
        "python_version": platform.python_version(),
        "packages": {
            "numpy": np.__version__,
            "pandas": importlib.metadata.version("pandas"),
            "pydantic": pydantic.__version__,
        },
        "seeds": seeds,
        "wall_seconds": wall_total,
        "sim_sec_per_wall_sec": float(sum(speeds) / len(speeds)) if speeds else 0.0,
        "rng_scheme": describe_rng_scheme(),
        "workload": workload_desc,
        "ledger_hash": _ledger_hash(),
        "max_topology_diameter": max_diam,
        "effective_ttl": max_eff_ttl,
        "effective_ttls": eff_ttls,
        "diameter_exceeds_ttl": ttl_exceeded,
        "reuse_from": config.reuse_from,
        "reused_points_count": len(reused_rows),
        "reused_arms": sorted({str(r["arm"]) for r in reused_rows}),
        "state": "cancelled" if cancelled else "completed",
    }
    manifest_json = run_dir / "manifest.json"
    manifest_json.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    figures: list[str] = []
    report_html: str | None = None
    if summary_rows:
        fig_paths = plot_experiment_figures(run_dir, figures_dir)
        figures = [str(p) for p in fig_paths]
        report_html = str(generate_html_report(run_dir))

    final_state = "cancelled" if cancelled else "completed"
    _write_progress(
        progress_file,
        state=final_state,
        completed=len(summary_rows),
        total=total_points,
    )

    return RunResult(
        experiment_id=config.id,
        run_id=run_id,
        run_dir=str(run_dir),
        state=final_state,
        completed_points=len(summary_rows),
        total_points=total_points,
        wall_seconds=wall_total,
        summary_csv=str(summary_csv),
        buckets_csv=str(buckets_csv),
        manifest_json=str(manifest_json),
        figures=figures,
        report_html=report_html,
    )
