# Phase 3 UI Hooks (`omegaplus.api`)

All UI-facing integration conventions (PLAN §13) are active in M3 (no UI code implemented in Phases 1–2):

1. **Single entry point:** `api.run_experiment(config: ExperimentConfig, *, on_progress=None, cancel_flag_path=None) -> RunResult` and `api.list_experiments() -> list[ExperimentInfo]`.
2. **Config as data:** `ExperimentConfig`, `ProfileConfig`, and `ArmConfig` are Pydantic v2 JSON/YAML-serializable models with field descriptions.
3. **Progress & cancel:** Runners write `results/<exp_id>/<run_id>/progress.json` (`{state, completed_points, total_points, updated_at}`) and stop cleanly if `cancel.flag` exists.
4. **Pure plotting & uploads:** `api.plot_run(run_dir)` reads saved CSV/JSON only; `api.validate_workload(csv_path, map_path)` validates uploads into `data/uploads/`.

Verified by `tests/unit/test_api.py`.
