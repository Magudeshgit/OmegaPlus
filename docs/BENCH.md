# M0 Micro-Benchmark & Profile Proposal

## 1. Environment & Command
- **Command:** `omegaplus bench --machines 1000 5000 12500 --sim-seconds 600 --seed 42`
- **Host / Runtime:** Python `3.13.0`, NumPy `2.5.5`, Windows (`win32`), `8` logical CPUs (`OMP_NUM_THREADS=1`).
- **Placeholder Workload:** Proportional Poisson job arrivals (`2.0 jobs/s` per `1,000` machines, `8` tasks/job, `t_job = 0.1 s`, `t_task = 0.005 s`, task duration `30 s`) over `max(2, round(N/2000))` schedulers with NumPy SoA `master_cpu`/`master_mem` snapshots, randomized first-fit placement via `RNGManager`, `EventEngine` commits/releases, and invariant bounds assertions.

## 2. Measured Throughput
| Machines (`N`) | Sim Sec | Wall Sec | Events | Events/s | SimSec / WallSec | Tasks Placed |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 600.0 | 0.130 | 11,658 | 89,899.4 | 4,626.8 | 9,664 |
| 5,000 | 600.0 | 0.593 | 57,468 | 96,959.8 | 1,012.3 | 47,808 |
| 12,500 | 600.0 | 1.649 | 144,748 | 87,792.3 | 363.9 | 120,768 |

*Note:* Placeholder runs at light arrival rate with no Gossip or retry churn. At `3x–10x` batch load plus Gossip deltas and bucket metrics, per-second event density will increase roughly `3x–10x`.

## 3. Proposed Profile Sizes (PLAN §11.2)
| Profile | Machines | Warm-up | Measured Period | Total Virtual | Seeds | Sweep Points | Est. Wall Time (8 cores, 5× load headroom) |
|---|---:|---:|---:|---:|---:|---:|---|
| `demo` | `1,000` | `3,600 s` (1 h) | `10,800 s` (3 h) | `14,400 s` (4 h) | `3` | `9` (log `t_job`) | ~15–20 s / point; ~15–25 min for full must-have suite |
| `full` | `5,000` (up to `12,500`) | `3,600 s` (1 h) | `86,400 s` (24 h) | `90,000 s` (25 h) | `5` | `13` (log `t_job`) | ~1.5–8 min / single seed at `N=5,000` (~4–20 min at `N=12,500`) |

Both profiles comfortably satisfy the `demo` soft targets (`≤ 60 s` per experiment point, `≤ 1 h` for `exp run all --profile demo`) on this 8-core machine without premature optimization.
