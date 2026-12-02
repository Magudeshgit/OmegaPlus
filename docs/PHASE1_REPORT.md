# Phase 1 Report — Omega Baseline & Paper Replication (Gate 2)

## 1. Scope Executed
Completed all **Tier A** paper-replication experiments (`P-F2`, `P-F3`, `P-F4`, `P-F5`, `P-F6`, `P-F8`, `P-F9`, `P-F12`, `P-F13`, `P-F14`) plus the strict no-contention control **`G0b(i)`** on the `demo` profile (`N=1,000`, `1h` warm-up + `3h` measured, `bucket_seconds=900`, `3` seeds). Tier B (`P-F5a/b`, `P-F6a/b`, `P-F10`) is deferred to M8 per PLAN §3.

## 2. What Matches the Omega Paper
- **Workload mix (`P-F2`–`P-F4`):** Synthetic profiles A, B, C produce `98.7%–99.8%` batch jobs while service jobs consume `67.4%–76.0%` of CPU-core-seconds, with heavy-tailed batch task counts and long-lived service tasks.
- **No head-of-line blocking (`P-F5`, `P-F6`):** Batch mean wait stays constant (`0.011s` A, `0.039s` B, `0.017s` C) across `t_job(service) ∈ [0.01s, 100s]`, and service mean wait remains below the `30s` SLO (`1.66s` A, `14.02s` B, `5.17s` C at `100s`).
- **Arrival-rate scaling & multi-scheduler trade-off (`P-F8`, `P-F9`, `P-F13`):** Clusters saturate in order A (`~3–4×`) < B (`~4–5×`) < C (`~6–8×`). Scaling batch schedulers `1 → 32` on Cluster B (`4×`) drops per-scheduler busyness from `0.398` to `0.045` while raising conflict fraction from `0.000` to `0.820`; 3 batch schedulers on Cluster C extend `t_job(batch)` tolerance by ~3× (`P-F13`).
- **OCC modes (`P-F14`):** Coarse validation introduces spurious conflicts (`0.025–0.034`) where fine validation has `0.000` at `1×` load on Cluster C.
- **Work accounting (`G0b`, §9.1):** Strict monolithic control yields `conflict_waste = 0.0`, `reaction_waste = 0.0`, and `total_work = sum(buckets)` across all runs.

## 3. Deviations & Honest Limitations
- **Lower `fine` conflict fraction at `1×` (`P-F12`, `P-F14`):** Lightweight simulation omits placement constraints and uses homogeneous machines, yielding fewer `fine` conflicts than the paper's high-fidelity trace runs (expected per PLAN §8 M4). High-conflict regimes for Phase 2 (`G1`–`G6`) will therefore use elevated batch load (`3×–4×` on Cluster B or `N_batch >= 4`).
- **Measured-window accounting under extreme saturation (`P-F8` `10×`, `P-F13` `1batch`):** When a single scheduler saturates during warm-up, jobs submitted inside `[warmup, t_end)` wait in queue past `t_end` and have zero completed attempts; `scheduler_busyness_median` over *measured-window jobs* drops near `0.006` while `abandoned + unplaced` surges (`150,701` on B at `10×`).
- **`P-F9` runtime:** Running `batch_16`/`batch_32` at `8×–10×` on `demo` took `~5.6h` (`20,270 s`) due to high OCC retry churn.

## 4. Gate 2 Readiness
- Work accounting (§9.1 + Refinement 1) is frozen and validated by `G0b(i)`.
- OCC semantics (`CellState`, `apply_claims`, `txn_base`) are frozen ahead of Phase 2 (M5).
- **Hard stop at Gate 2 for human review before starting M5.**
