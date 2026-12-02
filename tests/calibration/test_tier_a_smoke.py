"""Calibration smoke tests for workload-only figures (P-F2, P-F3, P-F4)."""

from __future__ import annotations

from pathlib import Path

from omegaplus.api import build_experiment_config, run_experiment


def test_workload_only_experiments_generate_figures(tmp_path: Path) -> None:
    """P-F2, P-F3, and P-F4 run via API and produce PNG + PDF figures."""
    for eid in ("P-F2", "P-F3", "P-F4"):
        cfg = build_experiment_config(eid, profile="demo").model_copy(
            update={"seeds": 1, "out_dir": str(tmp_path)}
        )
        res = run_experiment(cfg)
        assert res.state == "completed"
        assert any(p.endswith(".png") for p in res.figures)
        assert any(p.endswith(".pdf") for p in res.figures)
