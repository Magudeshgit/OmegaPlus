"""Thin argparse CLI wrapper over `omegaplus.api` (PLAN §12–13)."""

from __future__ import annotations

import argparse
import logging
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
        help="Run M0 micro-benchmark across machine counts",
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
        machine_counts=args.machines,
        sim_seconds=args.sim_seconds,
        master_seed=args.seed,
    )
    report = run_benchmark(config)
    if args.json:
        logger.info("%s", report.model_dump_json(indent=2))
        return 0

    logger.info(
        "OmegaPlus M0 Benchmark (Python %s, NumPy %s, seed=%d)",
        report.python_version,
        report.numpy_version,
        report.master_seed,
    )
    logger.info(
        "%-8s  %-9s  %-8s  %-10s  %-12s  %-14s  %-8s",
        "Machines",
        "SimSec",
        "WallSec",
        "Events",
        "Events/s",
        "SimSec/WallSec",
        "Tasks",
    )
    for row in report.results:
        logger.info(
            "%-8d  %-9.1f  %-8.3f  %-10d  %-12.1f  %-14.1f  %-8d",
            row.machines,
            row.sim_seconds,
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
    sys.exit(main())
