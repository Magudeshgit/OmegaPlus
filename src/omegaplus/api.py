"""Programmatic API for OmegaPlus (Phase 3 UI and thin CLI entry point)."""

from __future__ import annotations

from omegaplus.core.bench import run_benchmark as _run_benchmark
from omegaplus.core.types import BenchConfig, BenchReport


def run_benchmark(config: BenchConfig | None = None) -> BenchReport:
    """Run the M0 micro-benchmark and return structured speed measurements."""
    return _run_benchmark(config)
