"""Programmatic API for OmegaPlus (Phase 3 UI and thin CLI entry point; PLAN §13)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

import yaml

# Import experiment modules so built-in experiments self-register.
import omegaplus.experiments.paper  # noqa: F401
import omegaplus.experiments.project  # noqa: F401
from omegaplus.core.bench import run_benchmark as _run_benchmark
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import BenchConfig, BenchReport, JobKind, OpType
from omegaplus.experiments.registry import (
    ExperimentConfig,
    ExperimentInfo,
    ProfileConfig,
    get_experiment_config,
    list_registered_experiments,
    load_profile,
)
from omegaplus.experiments.runner import RunResult
from omegaplus.experiments.runner import run_experiment as _run_experiment
from omegaplus.plots.paper import plot_experiment_figures
from omegaplus.plots.report import generate_html_report
from omegaplus.workload.csv_trace import CsvTraceWorkload, validate_workload_file
from omegaplus.workload.profiles import load_cluster_profile
from omegaplus.workload.synthetic import SyntheticWorkload


def run_benchmark(config: BenchConfig | None = None) -> BenchReport:
    """Run the M0/Gate 0 micro-benchmark and return structured speed measurements."""
    return _run_benchmark(config)


def list_experiments() -> list[ExperimentInfo]:
    """Return metadata and parameter schemas for all registered experiments."""
    return list_registered_experiments()


def run_experiment(
    config: ExperimentConfig,
    *,
    on_progress: Callable[[int, int], None] | None = None,
    cancel_flag_path: Path | None = None,
) -> RunResult:
    """Run an experiment from a validated `ExperimentConfig` (PLAN §13)."""
    return _run_experiment(
        config,
        on_progress=on_progress,
        cancel_flag_path=cancel_flag_path,
    )


def load_experiment_yaml(path: str | Path, *, profile: str = "demo") -> ExperimentConfig:
    """Load an `ExperimentConfig` YAML file, filling default profile if omitted."""
    p = Path(path)
    raw = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    if "profile" not in raw:
        raw["profile"] = load_profile(profile).model_dump(mode="json")
    elif isinstance(raw["profile"], str):
        raw["profile"] = load_profile(raw["profile"]).model_dump(mode="json")
    return ExperimentConfig.model_validate(raw)


def build_experiment_config(
    exp_id: str,
    *,
    profile: ProfileConfig | str = "demo",
) -> ExperimentConfig:
    """Build a registered `ExperimentConfig` for the given profile."""
    return get_experiment_config(exp_id, profile=profile)


def plot_run(run_dir: str | Path, *, fig_id: str | None = None) -> list[Path]:
    """Pure re-plotting from saved CSV/JSON in `run_dir`."""
    rd = Path(run_dir)
    return plot_experiment_figures(rd, rd / "figures", fig_id=fig_id)


def generate_report(run_dir: str | Path) -> Path:
    """Generate static HTML report `<run_dir>/report/index.html`."""
    return generate_html_report(Path(run_dir))


def validate_workload(
    csv_path: str | Path,
    map_path: str | Path,
    *,
    max_cpu_per_machine: float | None = 16.0,
    max_mem_per_machine: float | None = 64.0,
) -> list[str]:
    """Validate a CSV workload file against a YAML column map."""
    return validate_workload_file(
        csv_path,
        map_path,
        max_cpu_per_machine=max_cpu_per_machine,
        max_mem_per_machine=max_mem_per_machine,
    )


def preview_workload(
    target: str,
    *,
    map_path: str | Path | None = None,
    duration_seconds: float = 3600.0,
    seed: int = 42,
) -> dict[str, Any]:
    """Compute summary statistics for a CSV trace or cluster profile (`a`/`b`/`c`)."""
    rng = RNGManager(seed).stream(OpType.WORKLOAD)
    target_path = Path(target)
    if target_path.is_file():
        if map_path is None:
            raise ValueError("--map is required when previewing a CSV file")
        wl: Any = CsvTraceWorkload(target_path, map_path)
        jobs = list(wl.jobs(0.0, 1e12, rng))
    else:
        prof = load_cluster_profile(target)
        wl = SyntheticWorkload(prof, n_machines=1000)
        jobs = list(wl.jobs(0.0, duration_seconds, rng))

    n_jobs = len(jobs)
    batch = [j for j in jobs if j.kind is JobKind.BATCH]
    service = [j for j in jobs if j.kind is JobKind.SERVICE]
    bat_cpu_s = sum(j.n_tasks * j.cpu * j.duration for j in batch)
    srv_cpu_s = sum(j.n_tasks * j.cpu * j.duration for j in service)
    tot_cpu_s = max(bat_cpu_s + srv_cpu_s, 1e-9)

    return {
        "name": wl.name,
        "total_jobs": n_jobs,
        "batch_jobs": len(batch),
        "service_jobs": len(service),
        "batch_job_share": (len(batch) / n_jobs) if n_jobs else 0.0,
        "service_cpu_sec_share": srv_cpu_s / tot_cpu_s,
    }
