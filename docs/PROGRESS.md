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
