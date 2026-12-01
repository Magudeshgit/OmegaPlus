"""Thin argparse CLI wrapper over `omegaplus.api` (PLAN §12–13)."""

from __future__ import annotations

import argparse
import logging
import multiprocessing
import os
import sys
from typing import Sequence

from omegaplus.api import run_benchmark
from omegaplus.core.types import BenchConfig

logger = logging.getLogger("omegaplus")


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(level=level, format="%(message)s")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="omegaplus",
        description="OmegaPlus cluster scheduler simulator CLI",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    subparsers = parser.add_subparsers(dest="command", required=True)

    bench_p = subparsers.add_parser(
        "bench",
        help="Run M0/Gate 0 micro-benchmark across machine counts and load modes",
    )
    bench_p.add_argument(
        "--mode",
        choices=["light", "loaded", "both"],
        default="both",
        help="Benchmark mode: light, loaded (~60%% prefill + 3x batch load), or both",
    )
    bench_p.add_argument(
        "--machines",
        type=int,
        nargs="+",
        default=[1000, 5000, 12500],
        help="Machine counts N to benchmark (default: 1000 5000 12500)",
    )
    bench_p.add_argument(
        "--sim-seconds",
        type=float,
        default=600.0,
        help="Virtual seconds simulated per machine count (default: 600.0)",
    )
    bench_p.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Master RNG seed (default: 42)",
    )
    bench_p.add_argument(
        "--json",
        action="store_true",
        help="Log machine-readable JSON benchmark report",
    )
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
        "OmegaPlus Benchmark (Python %s, NumPy %s, seed=%d, machine=%.0fc/%.0fGB, task=%.1fc/%.1fGB)",
        report.python_version,
        report.numpy_version,
        report.master_seed,
        config.cpus_per_machine,
        config.mem_per_machine,
        config.task_cpu,
        config.task_mem,
    )
    logger.info(
        "%-7s  %-8s  %-6s  %-5s  %-8s  %-10s  %-11s  %-14s  %-8s",
        "Mode",
        "Machines",
        "InitU",
        "Scale",
        "WallSec",
        "Events",
        "Events/s",
        "SimSec/WallSec",
        "Tasks",
    )
    for row in report.results:
        logger.info(
            "%-7s  %-8d  %-6.2f  %-5.1f  %-8.3f  %-10d  %-11.1f  %-14.1f  %-8d",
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
        logger.error("Unknown command: %s", args.command)
        return 2
    except Exception as exc:  # pragma: no cover - surfaced as non-zero exit
        logger.error("Command failed: %s", exc)
        return 1


if __name__ == "__main__":
    # Windows spawn safety guard for frozen/CLI multiprocessing entrypoints.
    multiprocessing.freeze_support()
    sys.exit(main())
