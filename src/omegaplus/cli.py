"""Thin argparse CLI wrapper over `omegaplus.api` (PLAN §12–13)."""

from __future__ import annotations

import argparse
import json
import logging
import multiprocessing
import os
import sys
from pathlib import Path
from typing import Any, Sequence

import yaml

from omegaplus.api import (
    build_experiment_config,
    generate_report,
    list_experiments,
    load_experiment_yaml,
    plot_run,
    preview_workload,
    run_benchmark,
    run_experiment,
    validate_workload,
)
from omegaplus.core.types import BenchConfig
from omegaplus.experiments.registry import ExperimentConfig

logger = logging.getLogger("omegaplus")


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(level=level, format="%(message)s")


def _apply_set_overrides(cfg: ExperimentConfig, overrides: list[str]) -> ExperimentConfig:
    data = cfg.model_dump(mode="python")
    for item in overrides:
        if "=" not in item:
            raise ValueError(f"Invalid --set override {item!r}, expected key=value")
        key_path, raw_val = item.split("=", 1)
        val: Any = yaml.safe_load(raw_val)
        parts = key_path.split(".")
        cursor: Any = data
        for p in parts[:-1]:
            if p not in cursor or not isinstance(cursor[p], dict):
                raise KeyError(f"Unknown config key path: {key_path}")
            cursor = cursor[p]
        if parts[-1] not in cursor:
            raise KeyError(f"Unknown config key path: {key_path}")
        cursor[parts[-1]] = val
    return ExperimentConfig.model_validate(data)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="omegaplus",
        description="OmegaPlus cluster scheduler simulator CLI",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # bench
    bench_p = subparsers.add_parser("bench", help="Run M0/Gate 0 micro-benchmark")
    bench_p.add_argument("--mode", choices=["light", "loaded", "both"], default="both")
    bench_p.add_argument("--machines", type=int, nargs="+", default=[1000, 5000, 12500])
    bench_p.add_argument("--sim-seconds", type=float, default=600.0)
    bench_p.add_argument("--seed", type=int, default=42)
    bench_p.add_argument("--json", action="store_true")

    # exp
    exp_p = subparsers.add_parser("exp", help="List or run registered experiments")
    exp_sub = exp_p.add_subparsers(dest="exp_cmd", required=True)
    exp_sub.add_parser("list", help="List registered experiments")

    exp_run_p = exp_sub.add_parser("run", help="Run registered experiment(s)")
    exp_run_p.add_argument("exp_id", help="Experiment ID or 'all'")
    exp_run_p.add_argument("--profile", default="demo", help="Profile name or YAML path")
    exp_run_p.add_argument("--seeds", type=int, default=None, help="Override seed count")
    exp_run_p.add_argument("--jobs", type=int, default=1, help="Parallel worker processes")
    exp_run_p.add_argument("--out", default="results", help="Output root directory")
    exp_run_p.add_argument("--arm", default=None, help="Filter arms by name or 'all'")
    exp_run_p.add_argument("--per-job", action="store_true", help="Save compressed jobs.csv.gz")
    exp_run_p.add_argument("--set", dest="overrides", action="append", default=[], help="Override key=val")

    # run
    run_p = subparsers.add_parser("run", help="Run single experiment YAML config")
    run_p.add_argument("--config", required=True, help="Path to experiment YAML")
    run_p.add_argument("--jobs", type=int, default=1)
    run_p.add_argument("--out", default=None)

    # plot
    plot_p = subparsers.add_parser("plot", help="Re-plot figures from saved run directory")
    plot_p.add_argument("run_dir", help="Path to results/<exp>/<run_id>")
    plot_p.add_argument("--fig", default=None, help="Optional figure ID override")

    # report
    rep_p = subparsers.add_parser("report", help="Generate static HTML report")
    rep_p.add_argument("run_dir", help="Path to results/<exp>/<run_id>")

    # workload
    wl_p = subparsers.add_parser("workload", help="Validate or preview workload data")
    wl_sub = wl_p.add_subparsers(dest="wl_cmd", required=True)
    wl_val_p = wl_sub.add_parser("validate", help="Validate CSV workload file")
    wl_val_p.add_argument("file", help="CSV file path")
    wl_val_p.add_argument("--map", required=True, help="Column map YAML path")

    wl_prev_p = wl_sub.add_parser("preview", help="Preview CSV file or cluster profile stats")
    wl_prev_p.add_argument("target", help="CSV file path or cluster key (a, b, c)")
    wl_prev_p.add_argument("--map", default=None, help="Column map YAML (required for CSV)")
    wl_prev_p.add_argument("--duration", type=float, default=3600.0)
    wl_prev_p.add_argument("--seed", type=int, default=42)

    return parser


def _cmd_bench(args: argparse.Namespace) -> int:
    config = BenchConfig(
        mode=args.mode,
        machine_counts=args.machines,
        sim_seconds=args.sim_seconds,
        master_seed=args.seed,
    )
    report = run_benchmark(config)
    if args.json:
        logger.info("%s", report.model_dump_json(indent=2))
        return 0
    logger.info(
        "OmegaPlus Benchmark (Python %s, NumPy %s, seed=%d)",
        report.python_version,
        report.numpy_version,
        report.master_seed,
    )
    for row in report.results:
        logger.info(
            "%-7s N=%-6d init=%.2f scale=%.1f wall=%.3fs events=%d (%.1f/s) sim/wall=%.1fx tasks=%d",
            row.mode,
            row.machines,
            row.initial_util,
            row.load_scale,
            row.wall_seconds,
            row.events_processed,
            row.events_per_sec,
            row.sim_sec_per_wall_sec,
            row.tasks_placed,
        )
    return 0


def _cmd_exp(args: argparse.Namespace) -> int:
    if args.exp_cmd == "list":
        for info in list_experiments():
            logger.info("%-8s [%s] %s", info.id, info.tier, info.title)
        return 0

    if args.exp_cmd == "run":
        ids = (
            [e.id for e in list_experiments()]
            if args.exp_id.lower() == "all"
            else [args.exp_id]
        )
        for eid in ids:
            cfg = build_experiment_config(eid, profile=args.profile)
            if args.seeds is not None:
                cfg = cfg.model_copy(update={"seeds": args.seeds})
            cfg = cfg.model_copy(
                update={"n_jobs": args.jobs, "out_dir": args.out, "per_job": args.per_job}
            )
            if args.arm and args.arm != "all":
                filtered = [a for a in cfg.arms if a.name == args.arm]
                if not filtered:
                    raise ValueError(f"Arm {args.arm!r} not found in {eid}")
                cfg = cfg.model_copy(update={"arms": filtered})
            if args.overrides:
                cfg = _apply_set_overrides(cfg, args.overrides)
            res = run_experiment(cfg)
            logger.info(
                "Completed %s (%s): %d/%d points in %.2fs -> %s",
                res.experiment_id,
                res.state,
                res.completed_points,
                res.total_points,
                res.wall_seconds,
                res.run_dir,
            )
        return 0
    return 2


def _cmd_workload(args: argparse.Namespace) -> int:
    if args.wl_cmd == "validate":
        errs = validate_workload(args.file, args.map)
        if errs:
            for e in errs:
                logger.error("%s", e)
            return 1
        logger.info("OK: %s is valid.", args.file)
        return 0
    if args.wl_cmd == "preview":
        stats = preview_workload(args.target, map_path=args.map, duration_seconds=args.duration, seed=args.seed)
        logger.info("%s", json.dumps(stats, indent=2))
        return 0
    return 2


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning process exit code."""
    os.environ.setdefault("OMP_NUM_THREADS", "1")
    parser = _build_parser()
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    _configure_logging(verbose=args.verbose)
    try:
        if args.command == "bench":
            return _cmd_bench(args)
        if args.command == "exp":
            return _cmd_exp(args)
        if args.command == "run":
            cfg = load_experiment_yaml(args.config)
            updates: dict[str, Any] = {"n_jobs": args.jobs}
            if args.out is not None:
                updates["out_dir"] = args.out
            res = run_experiment(cfg.model_copy(update=updates))
            logger.info("Run finished (%s): %s", res.state, res.run_dir)
            return 0
        if args.command == "plot":
            paths = plot_run(args.run_dir, fig_id=args.fig)
            logger.info("Generated %d figure file(s) in %s", len(paths), Path(args.run_dir) / "figures")
            return 0
        if args.command == "report":
            out = generate_report(args.run_dir)
            logger.info("Generated report: %s", out)
            return 0
        if args.command == "workload":
            return _cmd_workload(args)
        logger.error("Unknown command: %s", args.command)
        return 2
    except Exception as exc:  # pragma: no cover - surfaced as non-zero exit
        logger.error("Command failed: %s", exc)
        return 1


if __name__ == "__main__":
    multiprocessing.freeze_support()
    sys.exit(main())
