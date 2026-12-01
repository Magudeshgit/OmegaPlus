# OmegaPlus Architecture & Design Notes

Keep this document concise; record architectural choices, module layout, and any approved interface changes.

## 1. Core Simulation Architecture (M0–M2)
- **Discrete-event engine (`core/engine.py`):** Min-heap (`heapq`) storing lightweight tuples `(time, priority, source_id, source_seq, token, handler, payload)` with zero per-event wrapper classes and zero logging inside hot loops.
  - Same-time priority follows PLAN §7.0 (`EventKind` IntEnum).
  - Within identical `(time, priority)`, ordering uses `(source_id, per_source_counter)` instead of a global insertion counter so extra Gossip events never reorder core events.
  - Lazy cancellation via `attempt_token` (`cancelled_tokens` set) invalidates pending `COMMIT` events cleanly on `abort_restart`.
- **RNG Substream Manager (`core/rng.py`):** Generates independent `numpy.random.Generator(PCG64(SeedSequence(...)))` instances keyed by `(master_seed, op_type_id, scheduler_key, job_key, attempt_no, sub_index)` using deterministic integer IDs (never `hash()`).
- **Refinements carried forward:**
  1. Productive `t_job` belongs strictly to the first attempt of a job with `>= 1` accepted claim (even if `after_conflict` or `after_abort`); all other attempts' `t_job` follow their trigger; aborted attempts' entire elapsed time goes to `reaction_waste`.
  2. Gossip mutates ONLY the receiving scheduler's own `view` and own `tentative` claims; master `CellState`, OCC commit/validation, `txn_base`, and core/placement RNG substreams are strictly off-limits.

## 2. Planned Module Flow
```text
CLI (cli.py) ──▶ API (api.py) ──▶ Runner / Experiments (experiments/)
                                       │
         ┌─────────────────────────────┼─────────────────────────────┐
         ▼                             ▼                             ▼
   WorkloadSource              EventEngine + RNG               Metrics / Plots
   (workload/)                 (core/engine, rng)            (metrics/, plots/)
                                       │
                        ┌──────────────┴──────────────┐
                        ▼                             ▼
             CellState + OCC (core/)      Schedulers + Gossip (schedulers/, gossip/)
```

## 3. Interface Freeze Log (Gate 1a, PLAN §6)
Frozen interfaces starting at Gate 1a (any later change requires an entry here):
- **`JobSpec` & `WorkloadSource` (M2 implements protocol):** `JobSpec(job_id, kind, submit_time, n_tasks, cpu, mem, duration)` in `omegaplus.schedulers.base` (re-exported by `workload/base.py`); `WorkloadSource` protocol (`name`, `initial_tasks(cell_capacity, target_util, rng)`, `jobs(t_start, t_end, rng)`, `describe()`).
- **Config & API surface (`api.py`):** Pydantic v2 models (`BenchConfig`, `BenchReport`, plus M2/M3 `SchedulerConfig` / `ExperimentConfig` inheriting §13 hooks); `api.run_benchmark(...)`, `api.run_experiment(config, *, on_progress=None, cancel_flag_path=None)`, `api.list_experiments()`.
- **Core OCC & Engine contracts:** `EventEngine` (§7.0 priority + `(source_id, per_source_counter)` + lazy `token` cancellation), `RNGManager` (`SeedSequence` 6-tuple), `CellState` (`snapshot`, `apply_claims`, `release`, `ChangeNotice`, `StateHint`), `LocalView`, `TentativeAllocation`.
- **Results folder layout (PLAN §11.1):** `results/<experiment_id>/<run_id>/{config.yaml,manifest.json,progress.json,data/,figures/,report/}`.
- **Windows multiprocessing (`spawn`):** CLI and `__main__.py` guard entrypoints with `if __name__ == "__main__": multiprocessing.freeze_support()`; `ProcessPoolExecutor` workers (M3) must pass picklable top-level functions and set `OMP_NUM_THREADS=1`.
