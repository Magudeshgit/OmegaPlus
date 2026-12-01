# OmegaPlus Progress Log

*(Append ≤ 15 lines per milestone per PLAN §15.1.)*

## 2026-12-01 — M0: Scaffolding and Benchmark (Gate 0)
- **Done:** Scaffolded `omegaplus/` layout (§6), `pyproject.toml`, `.venv`, docs (`REFERENCE_NOTES.md`, `ASSUMPTIONS.md`, `DESIGN.md`, `BENCH.md`, stubs), `core/types.py`, `core/engine.py`, `core/rng.py`, `core/bench.py`, `api.py`, `cli.py` (`omegaplus bench`).
- **Tests:** `pytest -v` -> `11 passed in 0.87s` (`test_engine.py` 5, `test_rng.py` 4, `test_bench.py` 2).
- **Speeds (`N={1000,5000,12500}`, 600s):** 89.9k / 97.0k / 87.8k events/s; 4,626.8 / 1,012.3 / 363.9 sim_s/wall_s -> proposed `demo` (1k, 1h+3h, 3 seeds) & `full` (5k, 1h+24h, 5 seeds).
- **Assumptions added:** `A01`–`A26` (ledger seeded from §5 + Scala findings + user refinements).
- **Open issues:** None (awaiting Gate 0 review before M1).
- **Next step:** M1 — `CellState`, `LocalView`, OCC validation (`fine`/`coarse` × `incremental`/`gang`), `OmegaScheduler`, and M1 tests.
