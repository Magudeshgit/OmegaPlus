# Calibration Report (M2 Workload Checks & M4 Targets)

## 1. M2 Generated Workload Statistics (7 Simulated Days = 604,800 s, `N=1,000`, Seed `42`)
Measured directly from `SyntheticWorkload` over `configs/clusters/{a,b,c}.yaml` (16 cores / 64 GB per machine):

| Cluster | Total Jobs | Batch Job Share (target `>0.80`) | Batch Task Share | Service CPU-s Share (target `0.55–0.80`) | Service RAM-s Share | Theoretical Batch Busyness (1×) |
|---|---:|---:|---:|---:|---:|---:|
| **A** | 61,206 | **98.72%** | 99.68% | **67.39%** | 65.87% | 0.0278 (target ~0.03) |
| **B** | 454,609 | **99.74%** | 99.90% | **71.56%** | 70.16% | 0.1610 (target ~0.15–0.20) |
| **C** | 387,623 | **99.77%** | 99.87% | **75.96%** | 74.46% | 0.1135 (target ~0.15, saturates ~9×) |

- Initial prefill utilization (`target_util=0.60`): verified within `0.58–0.62` for A, B, and C.
- All three synthetic profiles match Paper §2.1 qualitative and quantitative ratios (`>80%` batch jobs, `55–80%` service resource-seconds).

## 2. M4 Phase 1 Simulation Calibration
*Pending M3/M4 — will populate soft-target comparisons (Figs. 5, 6, 8, 9, 12, 13, 14) at M4.*
