# Benchmark & Profile Sizing (`Gate 0` + `Gate 1a` cProfile)

## 1. Environment & Command
- **Command:** `python -m omegaplus bench --mode both --machines 1000 5000 12500 --sim-seconds 600 --seed 42`
  *(Note: invoked via `python -m omegaplus` / `python -m pytest` because Windows Application Control blocks `.venv\Scripts\*.exe` pip shims.)*
- **Host / Runtime:** Python `3.13.0`, NumPy `2.5.5`, Windows (`win32`), `8` logical CPUs (`OMP_NUM_THREADS=1`, Windows `spawn` guarded via `if __name__ == "__main__": multiprocessing.freeze_support()`).
- **Resource Assumptions in Bench:** Machine capacity `16 cores / 64 GB RAM`; placeholder task shape `1.0 core / 4.0 GB RAM`, `8` tasks/job, `task_duration = 30.0 s`, `t_job = 0.1 s`, `t_task = 0.005 s`, `max(2, round(N/1000))` schedulers.
- **Modes:** `light` (`0%` prefill, `2.0 jobs/s` per 1k machines = `1x`) and `loaded` (`~60%` initial CPU utilization prefill with residual lifetimes, `6.0 jobs/s` per 1k machines = `3x` batch load).

## 2. Measured Throughput (`sim_seconds = 600.0`)
| Mode | Machines (`N`) | Init Util | Load Scale | Wall Sec | Events | Events/s | SimSec / WallSec | Tasks Placed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `light` | 1,000 | 0.00 | 1.0x | 0.183 | 11,658 | 63,838.4 | 3,285.6 | 9,664 |
| `light` | 5,000 | 0.00 | 1.0x | 0.998 | 57,468 | 57,572.4 | 601.1 | 47,808 |
| `light` | 12,500 | 0.00 | 1.0x | 2.704 | 144,748 | 53,532.6 | 221.9 | 120,768 |
| `loaded` | 1,000 | 0.60 | 3.0x | 0.619 | 44,282 | 71,567.6 | 969.7 | 28,928 |
| `loaded` | 5,000 | 0.60 | 3.0x | 3.454 | 219,062 | 63,424.3 | 173.7 | 142,768 |
| `loaded` | 12,500 | 0.60 | 3.0x | 9.508 | 549,600 | 57,800.9 | 63.1 | 357,775 |

## 3. Provisional Profile Sizes (Revised for 4–5× Parallel Speedup)
Assuming **4–5×** effective parallel speedup (from `ProcessPoolExecutor` across `8` logical cores under Windows `spawn`) and ~2× extra headroom for Gossip/metrics/retry overhead over `loaded`:

| Profile | Machines | Warm-up | Measured | `bucket_seconds` (buckets/seed) | Seeds | Single-Seed Est. | Suite Est. (`4.5x` parallel) |
|---|---:|---:|---:|---|---:|---:|---|
| `demo` | `1,000` | `3,600 s` (1 h) | `10,800 s` (3 h) | `900 s` (`12` buckets; `900–1800 s` => `>= 6` buckets) | `3` | ~25–30 s | ~15–20 s / point; ~40–50 min for ~150 points × 3 seeds |
| `full` | `5,000` (to `12,500`) | `3,600 s` (1 h) | `86,400 s` (24 h) | `3,600 s` (`24` buckets) | `5` | ~9–15 min (`N=5k`) | ~10–18 min / point (`N=5k`); targeted runs at `N=12.5k` |

## 4. Gate 1a `cProfile` Summary (Informational — No Optimization Before Gate 2)
Profiled M1 `OmegaScheduler` (`N=1,000`, `2` schedulers, `3,000` jobs × `8` tasks = `24,000` tasks, `600 s` virtual, `debug=True`): **`3.118 s`** wall time (`1,275,497` calls).
- `CellState.assert_invariants`: **`1.107 s` (35.5%)** across `25,800` calls (`np.all` over full `N=1000` array on every `release` & `apply_claims`).
- `OmegaScheduler._start_attempt`: `0.932 s` (`randomized_first_fit` `0.464 s`, `RNGManager.stream` `0.317 s`).
- `OmegaScheduler._on_commit`: `0.734 s` (`CellState.apply_claims` `0.444 s`).
- *Takeaway:* Deferred until after Gate 2 per PLAN §4.8. Running `CellState(..., debug=False)` in calibrated production sweeps (or checking only touched indices in `release`) immediately recovers >35% wall time if needed.
