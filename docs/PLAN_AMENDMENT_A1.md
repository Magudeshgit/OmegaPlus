# OmegaPlus — Plan Amendment A1 (post-Phase-2 findings)

## 0. How to use this document
- Amends PLAN.md §7.2, §7.6, §9.1, §9.5, §10.2 (G0, G1, G3–G7). Everything else in PLAN.md stands. If they conflict, **this file wins**.
- Do **not** redo Tier A / Phase 1. The Omega arm and the gossip-disabled path must stay **byte-identical** (G0 equivalence).
- Work in order **WP0 → WP5**. Finish each WP with a PROGRESS.md entry (≤ 15 lines). Run unit tests after every WP; no experiment runs before WP0–WP4 tests are green.
- **Hard stop: Gate 4** (end of WP5 Stage B). Wait for human review.
- Quota discipline: `demo` profile only; reuse existing results where marked REUSE (arms whose code path is unchanged are deterministic per seed — verify with a short hash test instead of re-running); never run `full`.
- Pre-registration: cost constants and decision rules in §3 are fixed **before** results are seen. At most one re-tuning round, and only after human approval.

## 1. Findings that motivate this amendment
Evidence comes from G1/G2/G3/G4/G5/G6 results and the G1 summary/bucket slices (t_job(service)=0.1, seeds 42–44).

| ID | Finding | Key evidence | Confidence |
|---|---|---|---|
| F1 | Reaction waste is dominated by a **per-event fixed charge** (`alpha × t_job` on every `react()` call). | ~23–25k repair events/run vs ~11k Omega failed txns; cost/event ≈ 0.13 s; ~76% of reaction waste = 0.1 s × events. G6: alpha0 −44% vs Omega, alpha1 +58%. | High (assumes `repairs_per_job` counts events; WP0 verifies) |
| F2 | At alpha=1 a repair costs ≥ the retry it replaces, so repair **cannot beat Omega on work by construction** unless it fires far less often than conflicts occur. | repair = `t_job + t_task·n`; retry = `t_job + t_task·n_rej`. Even 1 repair per would-be conflict ≈ 2.7k s vs Omega 2.3k s. | High |
| F3 | **Lumped placement** treats all tasks as already placed at window start, so deltas arriving during the `t_job` overhead (or before a task's slot) trigger repairs a sequential scheduler would never need. Repair extensions also lengthen the window (alpha1 shows +16% repairs/job vs alpha0). | PLAN §7.3 pseudocode; G6 repairs/job 0.679 vs 0.583. | Medium (model-level; WP5 measures) |
| F4 | `stale_waste_fraction` denominator is **45% capacity work** (fits-nowhere). OmegaPlus stale work +1.6–1.7k s, capacity work −1.1…−1.8k s, total work flat (−120…+495 s), busyness flat, batch wait −55%, attempts/job 2.14→1.83. Fraction overstates the cost. Uniform over all 12 buckets. | summary/bucket slices. | High |
| F5 | **Topology bug at odd n·k.** G3 `rr_k3_f2/f3` at n=33: failure rate exactly 20/33 in all seeds, loss=0, independent of fanout ⇒ deterministic structure, not randomness. G4 (n=5, 33) and G5 (n_batch+1 = 3, 5, 9, 17, 33) all hit odd n with k=3. | G3 table rows 34–36, 70–72. | High that it is structural; mechanism unknown (WP0) |
| F6 | **Probes are faster than deltas.** G3 probe T90 ≈ 6–20 ms vs G2 delta first-delivery ≈ 53 ms (≈ half of `gossip_interval`=100 ms) and mean ≈ 170 ms (≈ whole batch decision window). Probes almost certainly skip the per-hop send-boundary wait. Also G3 omitted interval, ttl and k=2 sweeps required by §10.2. | G2 figure, G3 figure/table. | High |
| F7 | **OmegaPlus service wait = 0.0000 at t_job(service)=30 s and 100 s (all seeds)** while Omega/no_reaction show 347–6,544 s. Same pattern: Omega seed 43 @100 s, OmegaPlus seed 44 @10 s. Two candidates: **(A)** metric artifact — wait averaged only over jobs that *started*; empty/tiny sample reported as 0; **(B)** livelock — unbounded repair extension (alpha·t_job = 30 s each) keeps pushing the service scheduler's commit out. A explains Omega's zeros (no repair there); B may add to it. | G1 table rows 22–27, 49–54; G6 rows 43–45. | Medium; WP0 decides |
| F8 | Spec gaps: G0 reports aggregates only (no trace-equality/invariant evidence); G0b plot is empty (all zeros). | G0/G0b pages. | High |

Residual-conflict note: in the repair arm `ck_known_not_acted = 0`, so every remaining conflict claim (≈33–37k/run) is *information-late*. That residual is attacked by dissemination speed (interval, fanout), not by the reaction policy.

## 2. Work packages

### WP0 — Instrumentation and diagnosis (no behaviour change)
**Counters** (add to `summary.csv`, per run): `repair_events`, `attempts_with_repair`, `repairs_per_attempt_max`, `claims_per_repair_event_mean`, `attempt_extension_total_s`, `attempt_extension_max_s`, `repair_cap_hits` (0 until WP4), `wait_batch_n`, `wait_service_n`, `jobs_not_started_batch`, `jobs_not_started_service`, `service_queue_len_end`, `deltas_received` (before dedupe).
**Diagnostic scripts** (`scripts/diag/`, each < 1 min runtime, output to `docs/DIAG_A1.md`):
1. `diag_topology.py`: for n ∈ {2,3,5,9,10,17,20,33,64}, k ∈ {2,3,4,6}, seeds 0–9: build the topology; report degree histogram, connected components, diameter, and BFS reach within `ttl=6` from every node; flag seed-independence of the edge set.
2. `diag_probe_vs_delta.py`: default config, n=20, one run with both probes and sampled deltas; report per-hop delay distribution and T50/T90 for each. Expected if F6 holds: delta per-hop delay ≈ U(0, gossip_interval) + latency; probe per-hop ≈ latency.
3. `diag_service_wait.py`: re-run only G1 omegaplus (t_job(service)=30, seed 42) and omega (t_job(service)=100, seed 43). Report service jobs arrived / started / not started, queue length at window end, and for OmegaPlus the service scheduler's repair events per attempt, max extension, and whether its in-flight attempt ever committed.

**Hypothesis verdicts** to record in `DIAG_A1.md` (confirmed / rejected / inconclusive): H-topo (odd-n·k fallback yields components or reach ≠ n), H-probe (probes bypass the interval boundary), H-svcA (metric artifact: `wait_service_n` ≈ 0 or `jobs_not_started_service` > 0), H-svcB (livelock: extension grows without bound / commit never fires). **If a hypothesis is rejected, do not implement its fix below; report and stop.**

### WP1 — Topology: connected by construction
- `random_regular(k)`: if n·k is even, build by pairing model with up to R retries (R=50) and accept only a **connected** simple graph; otherwise (or on exhaustion) fall back to **ring + (k−2) random matchings** (duplicate-edge avoidance; if k−2 matchings are impossible for odd n, leave one node at degree k−1 and ledger it). Cap k at n−1.
- Topology RNG: substream `gossip_topology` from `master_seed` (varies per seed, identical across arms for a seed). Never use a constant seed.
- Always assert connected at construction; compute and record `topology_diameter`. If diameter > ttl, log a warning and record it in the manifest (reach then limited by TTL, not topology).
- Tests: grid test (n, k, seeds) ⇒ connected + simple + degrees within [k−1, k]; seed variation test; ttl-reach test.

### WP2 — Probes ride the delta path; complete G3
- Probes must be enqueued in the same outbox and sent at the same `gossip_interval` boundaries, with the same fanout/TTL/latency/loss, as deltas. Keep separate de-dup and traffic accounting (PLAN §7.6 intent). A probe never touches any `view`.
- Add a **delta-lifecycle cross-check** to G3 (sampled deltas, as in G2) so probe and delta T50/T90 can be compared in one report; they must agree within sampling noise.
- Complete G3 per §10.2: k ∈ {2,3,4,6}, fanout ∈ {1,2,3,k}, **interval ∈ {10, 50, 100, 500} ms**, ttl ∈ {3, 6}, loss ∈ {0, 0.1, 0.3}, n ∈ {5, 10, 20, 33}; ≥ 200 probe trials per point. G3 is cheap (≈ 22 s previously); run it in full after WP1 and WP2.

### WP3 — Metric integrity
- **Wait censoring.** For each class (batch, service): record `wait_*_n` and `jobs_not_started_*`. Add `wait_*_mean_censored`: mean over arrivals in the measurement window where a job not started by window end contributes `window_end − submit` (lower bound). Keep the original `wait_*_mean` for paper comparability.
- **Saturation flag** per run and class: `saturated = (jobs_not_started / arrivals > 0.01) or (queue_len_end > 10)`. Reports must hatch/grey saturated points and **exclude them from "waste lower/higher" tallies** (list them separately).
- **Work metrics.** Add `stale_seconds_per_job`, `stale_fraction_excl_capacity = stale / (productive + stale)`, and report absolute `stale_seconds` next to every fraction. Keep `stale_waste_fraction` unchanged. Always show `total_work` and `capacity_work` for paired arms.
- **G0 evidence.** Add `core_trace_hash` (hash of ordered core-event tuples, excluding gossip events) and an invariant-check summary to G0 output; G0 passes iff hashes are equal for gossip-off / `fanout=0` / `loss=1.0` (and for the new `slot_aware` policy, see WP4).
- **G0b plots.** Annotate bars with numeric values (or render the table) so all-zero controls are not blank.

### WP4 — Reaction redesign (new `repair` options)
Config surface (defaults in bold; old behaviour stays available for regression/comparison):
```
repair.mode:               eager | **slot_aware**
repair.overhead:           per_event | **per_attempt**      # alpha * t_job charge
repair.alpha:              **1.0**                          # sweep {0, 0.25, 0.5, 1}
repair.max_repairs_per_attempt: **8**                       # 0 = unlimited (ablation)
repair.max_extension_factor:    **2.0**                     # cap on total extension = factor * (t_job + t_task*n)
repair.batch_window:       **0 s**                          # optional debounce; implement only if §3 says so
```
`no_reaction`, `abort_restart` and `omega` are unchanged. The headline arm `omegaplus` = `repair` + `slot_aware` + `per_attempt` + alpha 1.0 (conservative). The old behaviour is arm `omegaplus_eager_a1` (regression arm).

**Slot model (`slot_aware`).** At attempt start t0, do today's placement (same RNG draws, same claims). Give each claim its slot index *i* (0-based, placement order) and `slot_time_i = t0 + t_job + (i+1)·t_task`. When a delta is applied at time τ: `k(τ) = clamp(floor((τ − t0 − t_job)/t_task), 0, n)` = number of tasks already placed in the sequential model. Run the existing detection step, then for each infeasible claim:
- **`i ≥ k` (not yet placed):** re-place silently on `available` (substream `place_repair`). The original claim is `RETRACTED`: no bucket, no time, no extension. The replacement inherits the slot (its `t_task` is productive if accepted, conflict if rejected, per §9.1 rule 3).
- **`i < k` (already placed):** repair as today: original claim `REPLACED` (its `t_task` → `reaction_waste`), plus `t_task` extension → `reaction_waste`; commit extended by `t_task × n_repaired`.
- **Per-attempt overhead:** on the first `i < k` repair of an attempt, add `alpha × t_job` to the extension (→ `reaction_waste`) and set `overhead_charged`; later repairs in the same attempt add none. (`per_event` keeps the old per-call charge.)
- **Caps:** if `repairs_in_attempt ≥ max_repairs_per_attempt` or total extension ≥ `max_extension_factor × base_decision_time`, ignore further detections for this attempt (behave as `no_reaction`) and increment `repair_cap_hits`.
- Slot times of unplaced tasks do **not** shift when an extension is added (extension is appended at the end; ledger A27).
- Gossip still mutates only `view` and own `tentative` claims (PLAN §7.2 safety rule unchanged).

**Equivalence:** with no delivered delta, `slot_aware` makes zero changes, so G0 trace hashes must match Omega's.
**Accounting:** identity `total_work = Σ buckets` still asserted. Add assertion: total commit extension of every attempt = its repair extras (no hidden time).

**Optional (only if `repairs_per_attempt` mean > 1.5 after WP4):** implement `batch_window` debounce: accumulate infeasible claims and run one repair pass `batch_window` after the first detection. Add an event priority for the repair pass to A23 and sweep {0, 10 ms, 50 ms}.

**Tests (hand-computed, in `tests/test_repair_slot.py`):** n=10, `t_job=0.1`, `t_task=0.005`.
1. Delta at τ = t0+0.05 (k=0): every infeasible claim silently re-placed; extension 0; `reaction_waste = 0`.
2. Delta at τ = t0+0.125 (k=5): claims i<5 repaired (cost `t_task`×n_rep + one `alpha·t_job`); claims i≥5 free.
3. Two separate deltas in one attempt: per-attempt overhead charged once; per-event charged twice.
4. Cap test: forced repeated deltas hit `max_repairs_per_attempt`; attempt commits; `repair_cap_hits=1`.
5. Regression: `eager + per_event` reproduces previous G1 seed 42 at t_job(service)=0.1 (`work_reaction = 3031.715`, `stale_waste_fraction = 0.227112`).
6. Property: `alpha=0 ⇒ reaction_waste ≤ 2·t_task·(#placed-then-infeasible claims)`.
7. G0 equivalence for `slot_aware` (gossip off / `fanout=0` / `loss=1.0`): identical `core_trace_hash`.

### WP5 — Experiments (staged; demo profile; seeds 42–44)
**Stage A — diagnosis (minutes):** WP0 scripts. Write `docs/DIAG_A1.md`.
**Stage B — decisive test, then Gate 4 (≈ 15–20 min):** G6′ at t_job(service)=0.1 only. New arms: `omegaplus_slot_a0`, `_a0.25`, `_a0.5`, `_a1` (all `slot_aware + per_attempt`). REUSE from the existing G6 run: `omega`, `no_reaction`, `repair_alpha0` (eager), `repair_alpha1` (eager), after the hash determinism check. Report per arm: `stale_seconds`, `stale_fraction`, `stale_fraction_excl_capacity`, `total_work`, `capacity_work`, conflict fraction, batch wait (censored and original), attempts/job, busyness, `repair_events`, `repairs_per_attempt`, `claims_per_repair_event`, `repair_cap_hits`. Also G0 (with trace hashes) and G0b (labelled plots). **→ Gate 4.**
**Stage C — after approval:** G1′: t_job(service) ∈ {0.1, 1, 10} (+ one seed at 30 s to confirm F7 handling), arms `omega` (REUSE), `omegaplus` (chosen config). Saturation flags and censored waits required.
**Stage D — after WP1/WP2 (topology-dependent):** G5′ (`omegaplus` only; `omega` REUSE) for n_batch ∈ {1,2,4,8,16,32}; G4′ for schedulers ∈ {2,5,10,20,33} × `apply_cost_per_delta` ∈ {0, 10 µs, 100 µs}; G3′ per WP2. Compare to the old G4/G5 and **state which old conclusions the topology fix changes**.
**Stage E — optional:** G7′ interval ∈ {10, 25, 50, 100} ms × fanout ∈ {2, 3} at t_job(service)=0.1 for the chosen policy. This targets the residual information-late conflicts (§1 note); the benefit must be shown net of messages/deltas per simulated second.

## 3. Decision rules (fixed before results)
At Gate 4, paired by seed, t_job(service)=0.1, using absolute `stale_seconds = conflict + reaction`:
- **S1 (strong claim):** `omegaplus_slot_a1` ≤ Omega on all three seeds.
- **S2 (conditional claim):** S1 fails but a smaller alpha passes on all seeds → report the break-even alpha* (interpolated) and word the claim as conditional on a stated fraction of job overhead being re-paid per repair.
- **S3 (negative result):** neither passes → report honestly as a trade-off (fewer conflicts and lower wait, not lower stale work). No further tuning without human approval.
**Guards (all must hold for S1/S2):** `total_work ≤ 1.02 × Omega`, busyness ≤ Omega + 0.02, batch wait ≤ Omega, `repair_cap_hits` ≈ 0 (< 0.1% of attempts), G0 trace hashes equal, no unflagged saturated points.
**Always report** conflict fraction and stale work separately, and mention where OmegaPlus increases waste (PLAN §9.5). Present `eager` vs `slot_aware` side by side so the model change is visible and not hidden.

## 4. Ledger additions (ASSUMPTIONS.md)
- **A27** (DEVIATION/ASSUMPTION): `slot_aware` sequential task-slot timing for `repair` only; extensions appended at end, slot times do not shift. Omega and `no_reaction` stay lumped.
- **A28** (ASSUMPTION): per-attempt overhead charge `alpha × t_job`, alpha ∈ {0, 0.25, 0.5, 1}; headline alpha=1.
- **A29** (ASSUMPTION): topology constructed connected (pairing model with connectivity check, else ring + matchings); odd n·k leaves one node at degree k−1; topology RNG substream `gossip_topology`.
- **A30** (ASSUMPTION): probes use the delta outbox and send boundaries.
- **A31** (DEVIATION from paper wait metric): censored wait reported alongside the paper definition.
- **A32** (ASSUMPTION): repair caps `max_repairs_per_attempt=8`, `max_extension_factor=2.0`.
- **A33**: `stale_fraction_excl_capacity` and `stale_seconds_per_job` added as companions.

## 5. Stop-and-ask (blocking cases only)
- A WP0 hypothesis is rejected or inconclusive and the planned fix depends on it.
- `eager + per_event` regression (test 5) fails after the refactor.
- G0 trace hashes differ for any no-delivery mode.
- Gate 4 reached. Do not start Stage C–E without approval.

## 6. Definition of done for A1
WP0–WP4 merged with tests green; `docs/DIAG_A1.md` written; Stage B results and the S1/S2/S3 verdict in `docs/PHASE2_REPORT.md` (Gate 4); PROGRESS.md updated; ASSUMPTIONS.md A27–A33 added.
