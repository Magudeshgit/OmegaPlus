"""API smoke tests for Phase 3 hooks: progress polling, cancel.flag, and pure plotting."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from omegaplus.api import (
    generate_report,
    list_experiments,
    plot_run,
    run_experiment,
)
from omegaplus.experiments.registry import ArmConfig, ExperimentConfig, ProfileConfig


def test_api_run_experiment_progress_and_pure_plot(tmp_path: Path) -> None:
    """Run tiny experiment via API, verify progress.json, manifest, pure plot, and report."""
    exps = list_experiments()
    assert any(e.id == "P-F5" for e in exps)

    seen_progress: list[tuple[int, int]] = []
    cfg = ExperimentConfig(
        id="P-F5",
        profile=ProfileConfig(
            name="tiny",
            machines=50,
            warmup_seconds=20.0,
            measured_seconds=40.0,
            bucket_seconds=20.0,
            seeds=1,
            sweep_points=2,
        ),
        clusters=["b"],
        sweep_param="t_job_service",
        sweep_values=[0.05, 0.2],
        arms=[ArmConfig(name="omega", scheduler_type="omega")],
        seeds=1,
        n_jobs=1,
        out_dir=str(tmp_path),
        per_job=True,
    )

    res = run_experiment(cfg, on_progress=lambda d, t: seen_progress.append((d, t)))
    assert res.state == "completed"
    assert res.completed_points == 2
    assert res.total_points == 2
    assert seen_progress == [(1, 2), (2, 2)]

    run_dir = Path(res.run_dir)
    progress = json.loads((run_dir / "progress.json").read_text(encoding="utf-8"))
    assert progress["state"] == "completed"
    assert progress["completed_points"] == 2

    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["experiment_id"] == "P-F5"
    assert "rng_scheme" in manifest
    assert (run_dir / "data" / "jobs.csv.gz").is_file()

    with Path(res.summary_csv).open("r", encoding="utf-8", newline="") as handle:
        summary_rows = list(csv.DictReader(handle))
    assert len(summary_rows) == 2
    for row in summary_rows:
        bucket_sum = (
            float(row["work_productive"])
            + float(row["work_conflict"])
            + float(row["work_conflict_spurious"])
            + float(row["work_reaction"])
            + float(row["work_capacity"])
        )
        assert float(row["total_work"]) == pytest.approx(bucket_sum)

    # Pure re-plot and HTML report generation.
    fig_paths = plot_run(run_dir)
    assert any(p.suffix == ".png" for p in fig_paths)
    assert any(p.suffix == ".pdf" for p in fig_paths)
    report_path = generate_report(run_dir)
    assert report_path.is_file()
    assert "P-F5" in report_path.read_text(encoding="utf-8")


def test_api_cancel_flag_and_parallel_spawn(tmp_path: Path) -> None:
    """Verify cancel.flag stops execution cleanly and n_jobs=2 works under Windows spawn."""
    flag = tmp_path / "cancel.flag"
    flag.write_text("stop", encoding="utf-8")

    cfg_cancel = ExperimentConfig(
        id="P-F5",
        profile=ProfileConfig(
            name="tiny",
            machines=30,
            warmup_seconds=5.0,
            measured_seconds=10.0,
            bucket_seconds=5.0,
            seeds=1,
            sweep_points=2,
        ),
        clusters=["a"],
        sweep_values=[0.1, 1.0],
        seeds=1,
        out_dir=str(tmp_path / "c"),
    )
    res_cancel = run_experiment(cfg_cancel, cancel_flag_path=flag)
    assert res_cancel.state == "cancelled"
    assert res_cancel.completed_points == 0

    cfg_par = ExperimentConfig(
        id="P-F5",
        profile=ProfileConfig(
            name="tiny",
            machines=40,
            warmup_seconds=5.0,
            measured_seconds=15.0,
            bucket_seconds=5.0,
            seeds=2,
            sweep_points=1,
        ),
        clusters=["b"],
        sweep_values=[0.1],
        seeds=2,
        n_jobs=2,
        out_dir=str(tmp_path / "p"),
    )
    res_par = run_experiment(cfg_par)
    assert res_par.state == "completed"
    assert res_par.completed_points == 2
