"""Unit and CLI smoke tests for the M0/Gate 0 micro-benchmark."""

from __future__ import annotations

import json
import logging

from omegaplus.api import run_benchmark
from omegaplus.cli import main
from omegaplus.core.types import BenchConfig, BenchReport


def test_benchmark_determinism_light_and_loaded() -> None:
    """Same BenchConfig and seed produce identical event and placement counts in both modes."""
    cfg = BenchConfig(mode="both", machine_counts=[100, 250], sim_seconds=20.0, master_seed=11)
    rep1 = run_benchmark(cfg)
    rep2 = run_benchmark(cfg)

    assert len(rep1.results) == 4
    assert [r.mode for r in rep1.results] == ["light", "light", "loaded", "loaded"]
    for r1, r2 in zip(rep1.results, rep2.results):
        assert r1.machines == r2.machines
        assert r1.events_processed == r2.events_processed
        assert r1.jobs_completed == r2.jobs_completed
        assert r1.tasks_placed == r2.tasks_placed
        assert r1.conflicts == r2.conflicts
        assert r1.events_per_sec > 0.0
        assert r1.sim_sec_per_wall_sec > 0.0


def test_cli_bench_json_and_error_exit(caplog) -> None:
    """`omegaplus bench --json` succeeds cleanly and invalid commands exit non-zero."""
    with caplog.at_level(logging.INFO, logger="omegaplus"):
        rc = main(
            [
                "bench",
                "--mode",
                "loaded",
                "--machines",
                "100",
                "--sim-seconds",
                "10",
                "--seed",
                "5",
                "--json",
            ]
        )
    assert rc == 0
    payload = json.loads(caplog.records[-1].getMessage())
    parsed = BenchReport.model_validate(payload)
    assert parsed.results[0].mode == "loaded"
    assert parsed.results[0].initial_util == 0.60
    assert parsed.results[0].load_scale == 3.0
    assert parsed.results[0].events_processed > 0

    bad_rc = main(["unknown-subcommand"])
    assert bad_rc != 0
