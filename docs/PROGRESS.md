# OmegaPlus Progress Log

*(Append ≤ 15 lines per milestone per PLAN §15.1.)*

## 2026-12-01 — M0: Scaffolding and Benchmark (Gate 0)
- **Done:** Scaffolded `omegaplus/` layout (§6), `pyproject.toml`, `.venv`, docs (`REFERENCE_NOTES.md`, `ASSUMPTIONS.md`, `DESIGN.md`, `BENCH.md`, stubs), `core/types.py`, `core/engine.py`, `core/rng.py`, `core/bench.py`, `api.py`, `cli.py` (`omegaplus bench`).
- **Tests:** `pytest -v` -> `11 passed in 0.87s` (`test_engine.py` 5, `test_rng.py` 4, `test_bench.py` 2).
- **Speeds (`N={1000,5000,12500}`, 600s):** 89.9k / 97.0k / 87.8k events/s; 4,626.8 / 1,012.3 / 363.9 sim_s/wall_s -> proposed `demo` (1k, 1h+3h, 3 seeds) & `full` (5k, 1h+24h, 5 seeds).
- **Assumptions added:** `A01`–`A26` (ledger seeded from §5 + Scala findings + user refinements).
- **Open issues:** None (awaiting Gate 0 review before M1).
- **Next step:** M1 — `CellState`, `LocalView`, OCC validation (`fine`/`coarse` × `incremental`/`gang`), `OmegaScheduler`, and M1 tests.

## 2026-12-01 — M1: Omega Core & Gate 0 Conditions (Gate 1a)
- **Done:** Added `loaded` bench mode (`60%` util + `3x` batch, `16c/64GB`, `1c/4GB`) + Windows `spawn` guards; implemented `CellState`, `LocalView`, `TentativeAllocation`, `randomized_first_fit`, `OmegaScheduler`, `MetricsCollector`; recorded `cProfile` & Gate 1a freeze in `BENCH.md` / `DESIGN.md`.
- **Tests:** `python -m pytest -v` -> all M0+M1 unit & Hypothesis property tests green (after fix to spurious-coarse test expectation).
- **Loaded speeds (`N={1k,5k,12.5k}`):** `969.7` / `173.7` / `63.1` sim_s/wall_s (`demo` `bucket_seconds=900` => 12 buckets; ~40–50 min suite at 4.5× parallel).
- **Assumptions updated:** `A12` (`demo` `bucket_seconds` 900–1800 s).
- **Open issues:** Windows App Control blocks `.venv\Scripts\*.exe` pip shims; use `python -m pytest` / `python -m omegaplus`.
- **Next step:** M2 — Monolithic baselines (single-path, multi-path), `WorkloadSource`, `SyntheticWorkload`, `CsvTraceWorkload`, clusters A/B/C.

## 2026-12-01 — M2: Monolithic Baselines & Workload Layer (Gate 1b)
- **Done:** Implemented `MonolithicScheduler` (`single_path`/`multi_path`, zero-conflict assertion), `prefill_cell_state`, `schedule_job_arrivals` (`job_id % N`), `WorkloadSource` protocol, `DistributionSpec` (`exponential`/`lognormal`/`pareto`/`empirical_cdf`), `SyntheticWorkload`, `CsvTraceWorkload` + `validate_workload_file`, `configs/clusters/{a,b,c}.yaml`, and `data/samples/example_jobs.{csv,yaml}`. Also fixed bit-exact `free_*` restoration on `CellState` gang rollback.
- **Tests:** `python -m pytest -v` -> all 24 M0–M2 tests green (`test_monolithic.py`, `test_workload.py`, plus all M0/M1 unit & Hypothesis tests).
- **Workload stats (7d, `N=1k`, seed 42):** Batch job share `98.7%–99.8%` (`>80%`); Service CPU-s share `67.4%` (A), `71.6%` (B), `76.0%` (C) (`55–80%`); recorded in `CALIBRATION.md`.
- **Assumptions added:** None beyond `A01–A26`.
- **Open issues:** None (awaiting Gate 1b review before M3).
- **Next step:** M3 — metric buckets, `wasted_work.py` / `aggregate.py`, parallel runner, `manifest.json`, `api.run_experiment`, CLI, static HTML report.

## 2026-12-01 — M3: Metrics, Runner, API, CLI & Reporting (Gate 1c)
- **Done:** Implemented `wasted_work.py`, `aggregate.py` (median ± MAD, buckets), `configs/profiles/{demo,full}.yaml`, `experiments/{registry,paper,project,runner}.py` (`ProcessPoolExecutor`, `manifest.json`, `progress.json`, `cancel.flag`), `plots/{style,paper,report}.py` (pure PNG 150dpi + PDF + `report/index.html`), `api.py`, and full §12 `cli.py`. Replaced `pandas` CSV I/O with stdlib `csv` + `numpy` (avoiding Windows App Control block on `pandas._libs.tslibs.conversion`).
- **Tests:** `python -m pytest -v` -> **28 passed in 59.99s** (`test_api.py`, `test_metrics_and_runner.py`, plus all M0–M2 tests).
- **Gate 1c smoke (`P-F5 --profile demo --seeds 1 --jobs 4`):** `27/27` points completed in `56.80 s` (`results/P-F5/20261201_153830/`), figures + `summary.csv` + `buckets.csv` + `manifest.json` + `report/index.html` generated.
- **Open issues:** None (awaiting Gate 1c review before M4).
- **Next step:** M4 — Tier A paper experiments (`P-F2`–`P-F4`, `P-F6`, `P-F8`, `P-F9`, `P-F12`–`P-F14`), `G0b(i)` control, calibration, `PHASE1_REPORT.md` (Gate 2 hard stop).

## 2026-12-02 — M4: Tier A Paper Experiments, Calibration & Gate 2 (Hard Stop)
- **Done:** Implemented & ran all 10 Tier A experiments (`P-F2`–`P-F4`, `P-F5`, `P-F6`, `P-F8`, `P-F9`, `P-F12`–`P-F14`) + `G0b` control on `demo` (`N=1k`, `1h+3h`, `3` seeds); added pure Tier A plotters (`plots/paper.py`) and no-fit early exit in `transaction.py`; wrote `CALIBRATION.md` and `PHASE1_REPORT.md`.
- **Tests:** `python -m pytest -v` -> **33 passed** (`test_phase1_gate2.py` determinism/coarse-vs-fine/G0b, `test_tier_a_smoke.py`, plus all M0–M3 tests).
- **Calibration summary:** `G0b(i)` `conflict_waste=0, reaction_waste=0`; `P-F5/F6` zero HOL blocking; `P-F8` saturation A `~3–4×`, B `~4–5×`, C `~6–8×`; `P-F9` `1→32` `cf` `0→0.82` & `busy` `0.40→0.045`; `P-F14` coarse > fine.
- **Open issues:** `P-F9` `demo` `10×` (`batch_16/32`) took `~5.6h`; high-conflict Phase 2 runs (`G1`–`G6`) should target `3×–4×` on B or `N_batch >= 4`.
- **Next step:** **Gate 2 HARD STOP** — awaiting human review before M5 (Gossip layer).

## 2026-12-02 — M5: Gossip Layer & Reaction Policies (Gate 3a)
- **Done:** Implemented `gossip/{topology,messages,network,policies,protocol}.py` (`GossipConfig`, `Delta`, `Probe`, coalescing `GossipOutbox`, `GossipNetwork`, `no_reaction`/`repair`/`abort_restart` policies, sampled-delta lifecycle, `random_regular`/`ring`/`complete` connected topologies); wired Gossip & conflict-knowledge labels (§9.4) into `OmegaScheduler`, `MetricsCollector`, `ArmConfig` (rejecting `coarse`/`gang`), and `runner.py`.
- **Tests:** `python -m pytest -v` -> **44 passed in 145.84s** (`test_s3_equivalence.py` 4/4 for disabled/`fanout=0`/`loss=1.0`, `test_gossip_properties.py` 1/1, `test_gossip.py` 6/6 covering flood, SpyCellState, release-path, `StateHint`, probes, hand-computed `no_reaction`/`repair`/`abort_restart`).
- **Smoke:** Short `G1_smoke` (`N=200`, `4` batch + `1` service, `0.98 s`) ran `omega` vs `omegaplus_repair` (`1,894` gossip msgs).
- **Open issues:** None (awaiting Gate 3a review before M6).
- **Next step:** M6 — Must-have project experiments (`G0`, `G0b`, `G1`–`G6`), project plotters, `PHASE2_REPORT.md` (Gate 3b).

## 2026-12-03 — M6 (In Progress): Table G Experiments, G0 RCA Remediation & Progress Logging
- **Setback (`G0` resource exhaustion):** Running `G0` (`20261203_040745`, 3/9 pts) hit severe CPU/memory pressure and crashed VS Code (`-36863`). Root cause (`docs/G0_RESOURCE_RCA.md`): `GossipProtocol._maybe_sample_change` & `record_commit_on_machines` ran unconditionally when Gossip was enabled, scanning all historical `delta_samples` (`O(C * S)`) and duplicating `(scheduler_id, time)` tuples per sample.
- **Remediation:** Made lifecycle sampling opt-in (`collect_lifecycle_samples=cfg.gossip_samples_csv`, enabled only for `G2`); replaced `target_commits` scan/list with `O(|machines|)` `_machine_commit_counts` + per-sample `commit_count_baseline` in `gossip/protocol.py` & `runner.py`. Verified other G-series (`G1`–`G6`) have no `O(C * S)` scan.
- **Done:** Implemented `G0`, `G0b`, `G1`–`G6` (`experiments/project.py`), `probe_only` (`G3`), `staleness_cdfs_json` (`G2`), pure project plotters (`plots/project.py`), and throttled terminal progress logging in `experiments/runner.py`.
- **Tests:** `test_gossip.py` + `test_s3_equivalence.py` + `test_table_g.py` -> **22 passed in 15.88s** (including disabled-lifecycle, enabled-lifecycle, and `_CountingDict` zero-scan scaling test). Full suite `53 passed` prior to throttled-log edit.
- **Open issues:** User running `G0` acceptance (`results/G0/20261203_040745/config.yaml`) and `G0b`–`G6` on `demo`.
- **Next step:** Inspect `G0`–`G6` `summary.csv` outputs and write `docs/PHASE2_REPORT.md` (Gate 3b).

## 2026-12-06 — A1 Implementation (WP0–WP4 Code, Experiments & Scripts Complete)
- **Done:** Froze golden fixture (`tests/golden/a1_baseline.json` + `test_a1_golden.py`); implemented WP0 counters + 3 `scripts/diag/` scripts; WP1 connected topology (`gossip_topology` RNG, pairing + ring+matching fallback, `topology_diameter`); WP2 interval-paced probes + G3 delta cross-check + expanded `G3`; WP3 censored waits, saturation flags, `stale_seconds_per_job`/`stale_fraction_excl_capacity`, `G0` `core_trace_hash` & invariants, `G0b` bar labels; WP4 `slot_aware` + `per_attempt` repair & caps (`test_repair_slot.py`); registered `G6_A1`/`G1_A1`/`G4_A1`/`G5_A1`/`G7_A1`, `--set reuse_from`, `scripts/extract_slice.py`, and `docs/RUN_COMMANDS_A1.md`.
- **Assumptions added:** `A27`–`A33` in `docs/ASSUMPTIONS.md`.
- **Tests:** Full suite `.venv\Scripts\python.exe -m pytest -q` -> **107 passed** (exit code 0), including `test_a1_golden.py` (3/3), `test_topology_wp1.py` (35/35), `test_repair_slot.py` (8/8), `test_table_g.py` (14/14).
- **Open issues:** Human to execute Stage A (`diag_*.py`) and Stage B (`G0`, `G0b`, `G6_A1`) per `docs/RUN_COMMANDS_A1.md`.
- **Next step:** Run Stage A & Stage B commands, send outputs for diagnosis verdict & Gate 4 review.

## 2026-12-07 — A1 Follow-up: Cap Split, Quantiles, G6_A1_cap, Saturation & Auto-TTL
- **Done:** Split `repair_cap_hits` into `cap_hits_repairs` and `cap_hits_extension` (`policies.py`, `omega.py`, `collectors.py`, `aggregate.py`); added `repairs_per_attempt_p50/p90/p99` over repaired attempts to `summary.csv` & `scripts/extract_slice.py`; registered `G6_A1_cap` (`max_repairs_per_attempt` ∈ `{0,16,32}` + `reuse_from`); updated `saturated_batch` (`not_started/arrivals > 0.01` only); added `auto_ttl=True` (`effective_ttl = max(ttl, topology_diameter)` in `protocol.py`, `summary.csv`, `manifest.json`, with `auto_ttl=False` preserved for `G3` `ttl=3` ablation).
- **Docs:** Updated `ASSUMPTIONS.md` (`A29`, `A31`, `A32`), `RUN_COMMANDS_A1.md` (added `G6_A1_cap`).
- **Tests:** Targeted suite (`-p no:hypothesispytest`, 67 tests across `test_a1_golden.py`, `test_topology_wp1.py`, `test_gossip.py`, `test_metrics_and_runner.py`, `test_s3_equivalence.py`, `test_table_g.py`) -> **67 passed in 41.68s**, plus all 8 checks in `test_repair_slot.py` passed directly (`hypothesis._native` DLL blocked by Windows App Control for pytest plugin).
- **Next step:** Human runs `G6_A1_cap` + Stage B/C/D per `RUN_COMMANDS_A1.md`.


## 2026-12-07 - A1 Prompt Audit
- Verified WP0-WP5 requested code/docs, including G6_A1_cap, cap counters/quantiles, class-specific saturation, auto-TTL manifest fields, reuse support, G0 trace/invariant output, golden fixture, and slice extraction.
- Three --tiny diagnostics completed successfully (<2 s each); focused suite passed 67 tests. test_repair_slot.py collection is blocked here because App Control denies Hypothesis native DLL; see prior WP4 test note.
- Stage A commands now explicitly use --tiny; full diagnostic output remains in DIAG_A1.md. No experiment or benchmark was run in this audit.
- Next: human runs saved-profile commands in RUN_COMMANDS_A1.md; Gate 4 awaits Stage B results and review.
