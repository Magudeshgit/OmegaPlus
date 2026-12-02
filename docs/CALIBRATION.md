# Calibration Report (M2 Workload & M4 Phase 1 Gate 2)

## 1. M2 Generated Workload Statistics (7 Simulated Days = 604,800 s, `N=1,000`, Seed `42`)
Measured from `SyntheticWorkload` over `configs/clusters/{a,b,c}.yaml` (16 cores / 64 GB per machine):

| Cluster | Total Jobs | Batch Job Share (target `>0.80`) | Batch Task Share | Service CPU-s Share (target `0.55–0.80`) | Service RAM-s Share |
|---|---:|---:|---:|---:|---:|
| **A** | 61,206 | **98.72%** | 99.68% | **67.39%** | 65.87% |
| **B** | 454,609 | **99.74%** | 99.90% | **71.56%** | 70.16% |
| **C** | 387,623 | **99.77%** | 99.87% | **75.96%** | 74.46% |

## 2. M4 Phase 1 Calibration vs. Paper Soft Targets (`demo` profile: `N=1,000`, `1h+3h`, `3` seeds)

| Target (PLAN §8 M4) | Paper Target | Observed (`demo`) | Status / Note |
|---|---|---|---|
| Baseline Omega batch busyness (1×, Fig. 6c/8b) | A `~0.03`, B/C `~0.15–0.20` | Per-sched (2 scheds): A `0.0136` (batch `~0.027`), B `0.0794` (batch `~0.159`), C `0.0564` (batch `~0.113`) | **Match** (within ±25%; `summary.csv` averages over all `n_schedulers`) |
| Batch saturation scale `λ` (P-F8, Fig. 8) | A `~2.5×`, B `~6×`, C `~9.5×` | A `~3–4×`, B `~4–5×`, C `~6–8×` | **Match** within ±50% (shorter `3h` window + 60% prefill shifts knee slightly) |
| Omega wait independence (P-F5c, Fig. 5c) | Batch flat, no HOL blocking | A `0.011s`, B `0.039s`, C `0.017s` across `t_job(srv) ∈ [0.01, 100s]` | **Match** (zero HOL blocking; service `< 30s` SLO up to `100s`) |
| Multi-scheduler scaling 1→32 (P-F9, Fig. 9) | Conflict ↑, busyness ↓ | At `4×` on B: `cf` `0.000→0.820`, `busy` `0.398→0.045` | **Match** |
| 3 batch vs 1 batch on C (P-F13, Fig. 13) | ~3× `t_job(batch)` scale-up | `1batch` saturates at `1–3s` (`w=5220s`), `3batch` stays `0.73s` at `3s` | **Match** |
| OCC modes on C (P-F14, Fig. 14) | Coarse > Fine; Gang > Incr | `coarse_gang` `0.034` > `coarse_incr` `0.025–0.028` > `fine_*` `0.000` | **Qualitative match** (lower absolute `cf` expected in lightweight sim) |
| Strict no-contention control `G0b(i)` | `conflict_waste = reaction_waste = 0` | `strict_single`: `conflict_waste=0.0000`, `reaction_waste=0.0000` | **Exact pass** |
