"""Unit tests for distributions, synthetic cluster profiles A/B/C, and CSV workload loader."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from omegaplus.core.rng import RNGManager
from omegaplus.core.types import JobKind, OpType
from omegaplus.workload.base import CellCapacity
from omegaplus.workload.csv_trace import CsvTraceWorkload, validate_workload_file
from omegaplus.workload.distributions import DistributionSpec
from omegaplus.workload.profiles import load_cluster_profile
from omegaplus.workload.synthetic import SyntheticWorkload

_REPO_ROOT = Path(__file__).resolve().parents[2]


def test_distribution_samplers_and_empirical_cdf(tmp_path: Path) -> None:
    """All supported DistributionSpec families sample valid positive values deterministically."""
    emp_file = tmp_path / "emp.txt"
    emp_file.write_text("# comment\n1.0\n2.0\n4.0\n8.0\n", encoding="utf-8")

    specs = [
        DistributionSpec(kind="exponential", mean=5.0),
        DistributionSpec(kind="lognormal", median=10.0, sigma=0.5),
        DistributionSpec(kind="pareto", scale=2.0, shape=1.5, max_value=100.0),
        DistributionSpec(kind="empirical_cdf", file=str(emp_file), column=0),
    ]
    for spec in specs:
        g1 = np.random.Generator(np.random.PCG64(123))
        g2 = np.random.Generator(np.random.PCG64(123))
        s1 = [spec.sample_positive(g1) for _ in range(10)]
        s2 = [spec.sample_positive(g2) for _ in range(10)]
        assert s1 == s2
        assert all(v > 0.0 for v in s1)


def test_synthetic_workload_reproducibility_and_paper_shares() -> None:
    """Cluster profiles A/B/C reproduce per seed and match >80% batch jobs, 55-80% service resources."""
    for cluster_key in ("a", "b", "c"):
        profile = load_cluster_profile(cluster_key)
        wl = SyntheticWorkload(profile, n_machines=1000)

        j1 = list(wl.jobs(0.0, 3600.0, RNGManager(11).stream(OpType.WORKLOAD)))
        j2 = list(wl.jobs(0.0, 3600.0, RNGManager(11).stream(OpType.WORKLOAD)))
        assert j1 == j2
        assert [j.submit_time for j in j1] == sorted(j.submit_time for j in j1)

        # Measure over 7 simulated days (604,800 s) for stable tail resource share stats.
        long_jobs = list(wl.jobs(0.0, 604800.0, RNGManager(42).stream(OpType.WORKLOAD)))
        batch_jobs = [j for j in long_jobs if j.kind is JobKind.BATCH]
        service_jobs = [j for j in long_jobs if j.kind is JobKind.SERVICE]

        batch_job_frac = len(batch_jobs) / len(long_jobs)
        batch_cpu_sec = sum(j.n_tasks * j.cpu * j.duration for j in batch_jobs)
        service_cpu_sec = sum(j.n_tasks * j.cpu * j.duration for j in service_jobs)
        service_cpu_share = service_cpu_sec / (batch_cpu_sec + service_cpu_sec)

        assert batch_job_frac > 0.80, f"{cluster_key}: batch_job_frac={batch_job_frac:.3f}"
        assert 0.55 <= service_cpu_share <= 0.80, (
            f"{cluster_key}: service_cpu_share={service_cpu_share:.3f}"
        )

        init = wl.initial_tasks(
            CellCapacity(1000, profile.cpus_per_machine, profile.mem_per_machine),
            0.60,
            RNGManager(42).stream(OpType.WORKLOAD, sub_index=99),
        )
        init_util = sum(t.cpu for t in init) / (1000 * profile.cpus_per_machine)
        assert 0.58 <= init_util <= 0.62


def test_csv_trace_workload_valid_and_malformed(tmp_path: Path) -> None:
    """CsvTraceWorkload accepts sample CSV and reports clear errors on malformed files."""
    sample_csv = _REPO_ROOT / "data" / "samples" / "example_jobs.csv"
    sample_map = _REPO_ROOT / "data" / "samples" / "example_jobs_map.yaml"

    errors = validate_workload_file(sample_csv, sample_map, max_cpu_per_machine=16.0, max_mem_per_machine=64.0)
    assert errors == []

    wl = CsvTraceWorkload(sample_csv, sample_map)
    jobs = list(wl.jobs(0.0, 100.0, RNGManager(1).stream(OpType.WORKLOAD)))
    assert len(jobs) == 12
    assert jobs[0].kind is JobKind.SERVICE
    assert wl.describe()["batch_jobs"] == 9
    assert wl.describe()["service_jobs"] == 3

    init = wl.initial_tasks(CellCapacity(4, 16.0, 64.0), 0.60, RNGManager(2).stream(OpType.WORKLOAD))
    assert len(init) > 0

    # Malformed CSV checks: missing column, negative submit_time, unknown kind, duplicate ID.
    bad_cols = tmp_path / "bad_cols.csv"
    bad_cols.write_text("job_id,kind\n0,batch\n", encoding="utf-8")
    col_errs = validate_workload_file(bad_cols, sample_map)
    assert any("Missing required column" in e for e in col_errs)

    bad_rows = tmp_path / "bad_rows.csv"
    bad_rows.write_text(
        "job_id,kind,submit_time,n_tasks,cpu,mem,duration\n"
        "0,batch,-1.0,2,1.0,2.0,10.0\n"
        "1,unknown_type,1.0,2,1.0,2.0,10.0\n"
        "2,batch,2.0,1,32.0,2.0,10.0\n"
        "3,batch,3.0,1,1.0,2.0,10.0\n"
        "3,batch,4.0,1,1.0,2.0,10.0\n",
        encoding="utf-8",
    )
    row_errs = validate_workload_file(bad_rows, sample_map, max_cpu_per_machine=16.0)
    assert any("submit_time" in e for e in row_errs)
    assert any("unknown kind" in e for e in row_errs)
    assert any("exceeds machine capacity" in e for e in row_errs)
    assert any("duplicate job_id" in e for e in row_errs)

    with pytest.raises(ValueError):
        CsvTraceWorkload(bad_rows, sample_map)
