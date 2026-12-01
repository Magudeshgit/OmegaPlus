"""M0/Gate 0 micro-benchmark exercising EventEngine, RNGManager, and NumPy SoA cell arrays."""

from __future__ import annotations

import platform
import time
from collections import deque
from typing import Literal

import numpy as np

from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import BenchConfig, BenchPointResult, BenchReport, EventKind, OpType


def _place_randomized_first_fit(
    view_cpu: np.ndarray,
    view_mem: np.ndarray,
    n_tasks: int,
    task_cpu: float,
    task_mem: float,
    rng: np.random.Generator,
) -> list[int]:
    """Sparse Fisher-Yates randomized first-fit over N machines."""
    n_machines = int(view_cpu.shape[0])
    chosen: list[int] = []
    remaining = n_machines
    swaps: dict[int, int] = {}

    while len(chosen) < n_tasks and remaining > 0:
        idx = int(rng.integers(0, remaining))
        m = swaps.get(idx, idx)
        if view_cpu[m] >= task_cpu and view_mem[m] >= task_mem:
            view_cpu[m] -= task_cpu
            view_mem[m] -= task_mem
            chosen.append(m)
        else:
            last_m = swaps.get(remaining - 1, remaining - 1)
            swaps[idx] = last_m
            remaining -= 1

    return chosen


def run_benchmark_point(
    n_machines: int,
    config: BenchConfig,
    *,
    mode: Literal["light", "loaded"] = "light",
    point_index: int = 0,
) -> BenchPointResult:
    """Run one synthetic Omega-style benchmark simulation for `n_machines`."""
    if n_machines <= 0:
        raise ValueError(f"n_machines must be > 0, got {n_machines}")

    engine = EventEngine()
    rng_mgr = RNGManager(config.master_seed)
    wl_rng = rng_mgr.stream(OpType.WORKLOAD, sub_index=point_index)

    master_cpu = np.full(n_machines, config.cpus_per_machine, dtype=np.float64)
    master_mem = np.full(n_machines, config.mem_per_machine, dtype=np.float64)
    master_seq = np.zeros(n_machines, dtype=np.int64)

    target_util = config.loaded_prefill_util if mode == "loaded" else 0.0
    load_scale = config.loaded_batch_scale if mode == "loaded" else 1.0

    n_schedulers = max(2, round(n_machines / 1000))
    queues: list[deque[tuple[int, int, float, float, float]]] = [
        deque() for _ in range(n_schedulers)
    ]
    busy = [False] * n_schedulers

    task_cpu = config.task_cpu
    task_mem = config.task_mem

    def _release_task(payload: tuple[int, float, float]) -> None:
        m_id, cpu, mem = payload
        master_cpu[m_id] += cpu
        master_mem[m_id] += mem
        master_seq[m_id] += 1
        assert 0.0 <= master_cpu[m_id] <= config.cpus_per_machine + 1e-9
        assert 0.0 <= master_mem[m_id] <= config.mem_per_machine + 1e-9

    # Pre-fill cluster to ~target_util using residual task lifetimes.
    if target_util > 0.0:
        prefill_rng = rng_mgr.stream(OpType.WORKLOAD, scheduler_id=0, sub_index=point_index + 100)
        total_cpu = n_machines * config.cpus_per_machine
        n_init_tasks = int((target_util * total_cpu) // task_cpu)
        init_machines = _place_randomized_first_fit(
            master_cpu, master_mem, n_init_tasks, task_cpu, task_mem, prefill_rng
        )
        for m_id in init_machines:
            residual = float(prefill_rng.uniform(0.5, config.task_duration * 2.0))
            master_seq[m_id] += 1
            engine.schedule(
                residual,
                EventKind.TASK_END,
                0,
                _release_task,
                (m_id, task_cpu, task_mem),
            )

    arrival_rate = config.base_jobs_per_sec_per_1k * (n_machines / 1000.0) * load_scale
    mean_interarrival = 1.0 / arrival_rate

    jobs_completed = 0
    tasks_placed = 0
    conflicts = 0

    def _start_next(sid: int) -> None:
        if busy[sid] or not queues[sid]:
            return
        job_id, n_tasks, cpu, mem, dur = queues[sid].popleft()
        busy[sid] = True
        view_cpu = master_cpu.copy()
        view_mem = master_mem.copy()
        place_rng = rng_mgr.stream(
            OpType.PLACE_INITIAL,
            scheduler_id=sid,
            job_id=job_id,
            attempt_no=1,
        )
        machines = _place_randomized_first_fit(
            view_cpu, view_mem, n_tasks, cpu, mem, place_rng
        )
        decision_time = config.t_job + config.t_task * n_tasks
        engine.schedule(
            decision_time,
            EventKind.COMMIT,
            sid + 1,
            _on_commit,
            (sid, machines, cpu, mem, dur),
        )

    def _on_commit(payload: tuple[int, list[int], float, float, float]) -> None:
        nonlocal jobs_completed, tasks_placed, conflicts
        sid, machines, cpu, mem, dur = payload
        for m_id in machines:
            if master_cpu[m_id] >= cpu and master_mem[m_id] >= mem:
                master_cpu[m_id] -= cpu
                master_mem[m_id] -= mem
                master_seq[m_id] += 1
                tasks_placed += 1
                engine.schedule(
                    dur,
                    EventKind.TASK_END,
                    0,
                    _release_task,
                    (m_id, cpu, mem),
                )
            else:
                conflicts += 1
        jobs_completed += 1
        busy[sid] = False
        _start_next(sid)

    def _on_arrival(payload: tuple[int, int, float, float, float]) -> None:
        job_id = payload[0]
        sid = job_id % n_schedulers
        queues[sid].append(payload)
        _start_next(sid)

    t = float(wl_rng.exponential(mean_interarrival))
    job_id = 0
    while t <= config.sim_seconds:
        engine.schedule_at(
            t,
            EventKind.JOB_ARRIVAL,
            0,
            _on_arrival,
            (job_id, config.avg_tasks_per_job, task_cpu, task_mem, config.task_duration),
        )
        job_id += 1
        t += float(wl_rng.exponential(mean_interarrival))

    t0 = time.perf_counter()
    engine.run(until=config.sim_seconds)
    wall_seconds = max(time.perf_counter() - t0, 1e-9)

    assert np.all(master_cpu >= -1e-9) and np.all(
        master_cpu <= config.cpus_per_machine + 1e-9
    )
    assert np.all(master_mem >= -1e-9) and np.all(
        master_mem <= config.mem_per_machine + 1e-9
    )

    events_processed = engine.events_processed
    return BenchPointResult(
        mode=mode,
        machines=n_machines,
        cpus_per_machine=config.cpus_per_machine,
        mem_per_machine=config.mem_per_machine,
        task_cpu=task_cpu,
        task_mem=task_mem,
        initial_util=target_util,
        load_scale=load_scale,
        sim_seconds=config.sim_seconds,
        wall_seconds=wall_seconds,
        events_processed=events_processed,
        events_per_sec=events_processed / wall_seconds,
        sim_sec_per_wall_sec=config.sim_seconds / wall_seconds,
        jobs_completed=jobs_completed,
        tasks_placed=tasks_placed,
        conflicts=conflicts,
    )


def run_benchmark(config: BenchConfig | None = None) -> BenchReport:
    """Execute the M0/Gate 0 micro-benchmark across configured modes and machine counts."""
    cfg = config or BenchConfig()
    modes: list[Literal["light", "loaded"]] = (
        ["light", "loaded"] if cfg.mode == "both" else [cfg.mode]
    )
    results: list[BenchPointResult] = []
    idx = 0
    for mode in modes:
        for n in cfg.machine_counts:
            results.append(run_benchmark_point(n, cfg, mode=mode, point_index=idx))
            idx += 1
    return BenchReport(
        master_seed=cfg.master_seed,
        python_version=platform.python_version(),
        numpy_version=np.__version__,
        results=results,
    )
