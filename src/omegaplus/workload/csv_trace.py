"""CSV trace WorkloadSource and human-readable file validator (PLAN §7.5, §13)."""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Any, Iterator

import numpy as np
import yaml
from pydantic import BaseModel, Field

from omegaplus.core.types import JobKind
from omegaplus.schedulers.base import JobSpec
from omegaplus.workload.base import CellCapacity, InitialTask


class CsvColumnMap(BaseModel):
    """YAML-configurable mapping from user CSV columns to `JobSpec` fields."""

    job_id: str = Field(default="job_id", description="Column for unique integer job ID.")
    kind: str = Field(default="kind", description="Column for job kind (batch/service).")
    submit_time: str = Field(default="submit_time", description="Submission timestamp column.")
    n_tasks: str = Field(default="n_tasks", description="Task count per job column.")
    cpu: str = Field(default="cpu", description="CPU cores per task column.")
    mem: str = Field(default="mem", description="Memory per task column.")
    duration: str = Field(default="duration", description="Task duration column.")
    delimiter: str = Field(default=",", description="CSV field delimiter.")
    time_unit_seconds: float = Field(default=1.0, gt=0.0, description="Seconds per time unit.")
    mem_unit_gb: float = Field(default=1.0, gt=0.0, description="GB per memory unit.")
    batch_labels: list[str] = Field(
        default_factory=lambda: ["batch", "0"],
        description="Lowercase strings mapped to `batch`.",
    )
    service_labels: list[str] = Field(
        default_factory=lambda: ["service", "1"],
        description="Lowercase strings mapped to `service`.",
    )


def load_column_map(map_source: str | Path | CsvColumnMap) -> CsvColumnMap:
    """Load and validate a `CsvColumnMap` from a YAML file or model instance."""
    if isinstance(map_source, CsvColumnMap):
        return map_source
    path = Path(map_source)
    if not path.is_file():
        raise FileNotFoundError(f"Column map YAML not found: {map_source}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return CsvColumnMap.model_validate(raw or {})


def _parse_csv_rows(
    csv_path: str | Path,
    col_map: CsvColumnMap,
    *,
    max_cpu_per_machine: float | None = None,
    max_mem_per_machine: float | None = None,
    max_errors: int = 25,
) -> tuple[list[JobSpec], list[str]]:
    errors: list[str] = []
    path = Path(csv_path)
    if not path.is_file():
        return [], [f"Workload CSV file not found: {csv_path}"]

    batch_set = {s.strip().lower() for s in col_map.batch_labels}
    service_set = {s.strip().lower() for s in col_map.service_labels}
    required_cols = (
        col_map.job_id,
        col_map.kind,
        col_map.submit_time,
        col_map.n_tasks,
        col_map.cpu,
        col_map.mem,
        col_map.duration,
    )

    jobs: list[JobSpec] = []
    seen_ids: set[int] = set()

    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=col_map.delimiter)
        if reader.fieldnames is None:
            return [], [f"CSV file is empty or missing header row: {csv_path}"]

        missing = [c for c in required_cols if c not in reader.fieldnames]
        if missing:
            return [], [
                f"Missing required column(s) {missing} in {csv_path}; found {list(reader.fieldnames)}"
            ]

        for line_no, row in enumerate(reader, start=2):
            if len(errors) >= max_errors:
                errors.append(f"Stopped after {max_errors} validation errors.")
                break

            try:
                jid_raw = (row[col_map.job_id] or "").strip()
                jid = int(jid_raw)
                if jid < 0:
                    errors.append(f"Line {line_no}: job_id must be >= 0, got {jid}")
                    continue
                if jid in seen_ids:
                    errors.append(f"Line {line_no}: duplicate job_id {jid}")
                    continue
                seen_ids.add(jid)
            except ValueError:
                errors.append(f"Line {line_no}: invalid integer job_id {row[col_map.job_id]!r}")
                continue

            kind_raw = (row[col_map.kind] or "").strip().lower()
            if kind_raw in batch_set:
                kind = JobKind.BATCH
            elif kind_raw in service_set:
                kind = JobKind.SERVICE
            else:
                errors.append(
                    f"Line {line_no}: unknown kind {row[col_map.kind]!r} "
                    f"(expected one of {sorted(batch_set | service_set)})"
                )
                continue

            try:
                submit_time = float(row[col_map.submit_time]) * col_map.time_unit_seconds
                n_tasks = int(row[col_map.n_tasks])
                cpu = float(row[col_map.cpu])
                mem = float(row[col_map.mem]) * col_map.mem_unit_gb
                duration = float(row[col_map.duration]) * col_map.time_unit_seconds
            except (TypeError, ValueError) as exc:
                errors.append(f"Line {line_no}: numeric parse error ({exc})")
                continue

            if not math.isfinite(submit_time) or submit_time < 0.0:
                errors.append(f"Line {line_no}: submit_time must be finite >= 0, got {submit_time}")
                continue
            if n_tasks <= 0:
                errors.append(f"Line {line_no}: n_tasks must be > 0, got {n_tasks}")
                continue
            if not math.isfinite(cpu) or cpu <= 0.0:
                errors.append(f"Line {line_no}: cpu must be finite > 0, got {cpu}")
                continue
            if not math.isfinite(mem) or mem <= 0.0:
                errors.append(f"Line {line_no}: mem must be finite > 0, got {mem}")
                continue
            if not math.isfinite(duration) or duration <= 0.0:
                errors.append(f"Line {line_no}: duration must be finite > 0, got {duration}")
                continue
            if max_cpu_per_machine is not None and cpu > max_cpu_per_machine:
                errors.append(
                    f"Line {line_no}: task cpu {cpu} exceeds machine capacity {max_cpu_per_machine}"
                )
                continue
            if max_mem_per_machine is not None and mem > max_mem_per_machine:
                errors.append(
                    f"Line {line_no}: task mem {mem} exceeds machine capacity {max_mem_per_machine}"
                )
                continue

            jobs.append(
                JobSpec(
                    job_id=jid,
                    kind=kind,
                    submit_time=submit_time,
                    n_tasks=n_tasks,
                    cpu=cpu,
                    mem=mem,
                    duration=duration,
                )
            )

    if not errors and not jobs:
        errors.append(f"CSV file contains header only and 0 job rows: {csv_path}")

    jobs.sort(key=lambda j: (j.submit_time, j.job_id))
    return jobs, errors


def validate_workload_file(
    csv_path: str | Path,
    column_map: str | Path | CsvColumnMap,
    *,
    max_cpu_per_machine: float | None = None,
    max_mem_per_machine: float | None = None,
) -> list[str]:
    """Validate a user-supplied CSV workload and return human-readable errors."""
    try:
        col_map = load_column_map(column_map)
    except Exception as exc:
        return [f"Invalid column map: {exc}"]

    _jobs, errors = _parse_csv_rows(
        csv_path,
        col_map,
        max_cpu_per_machine=max_cpu_per_machine,
        max_mem_per_machine=max_mem_per_machine,
    )
    return errors


class CsvTraceWorkload:
    """`WorkloadSource` backed by a validated job-level CSV trace (PLAN §7.5)."""

    def __init__(
        self,
        csv_path: str | Path,
        column_map: str | Path | CsvColumnMap,
    ) -> None:
        self.csv_path = str(csv_path)
        self.column_map = load_column_map(column_map)
        jobs, errors = _parse_csv_rows(csv_path, self.column_map)
        if errors:
            raise ValueError("Invalid CSV workload:\n" + "\n".join(errors))
        self._jobs = jobs
        self.name = f"csv:{Path(csv_path).name}"

    def initial_tasks(
        self,
        cell_capacity: CellCapacity | tuple[int, float, float],
        target_util: float,
        rng: np.random.Generator,
    ) -> list[InitialTask]:
        """Sample initial prefill tasks from the trace's empirical task pool."""
        if not (0.0 <= target_util <= 1.0):
            raise ValueError(f"target_util must be in [0, 1], got {target_util}")
        if target_util == 0.0:
            return []

        n_machines, cap_cpu, cap_mem = cell_capacity
        cpu_target = float(n_machines) * float(cap_cpu) * float(target_util)
        mem_limit = float(n_machines) * float(cap_mem) * 0.95
        eligible = [j for j in self._jobs if j.cpu <= cap_cpu and j.mem <= cap_mem]
        if not eligible:
            return []

        tasks: list[InitialTask] = []
        used_cpu = 0.0
        used_mem = 0.0
        task_id = 0
        while used_cpu < cpu_target and used_mem < mem_limit:
            src = eligible[int(rng.integers(0, len(eligible)))]
            if used_mem + src.mem > mem_limit:
                break
            residual = float(rng.uniform(1e-3, max(1e-2, src.duration)))
            tasks.append(
                InitialTask(
                    task_id=task_id,
                    kind=src.kind,
                    cpu=src.cpu,
                    mem=src.mem,
                    residual_duration=residual,
                )
            )
            task_id += 1
            used_cpu += src.cpu
            used_mem += src.mem
        return tasks

    def jobs(
        self,
        t_start: float,
        t_end: float,
        rng: np.random.Generator,
    ) -> Iterator[JobSpec]:
        """Yield loaded trace jobs whose `submit_time` lies in `[t_start, t_end)`."""
        del rng  # Trace playback is deterministic from file contents.
        for job in self._jobs:
            if t_start <= job.submit_time < t_end:
                yield job

    def describe(self) -> dict[str, Any]:
        """Return manifest-serializable trace summary."""
        n_batch = sum(1 for j in self._jobs if j.kind is JobKind.BATCH)
        n_service = len(self._jobs) - n_batch
        return {
            "source": "csv_trace",
            "name": self.name,
            "csv_path": self.csv_path,
            "total_jobs": len(self._jobs),
            "batch_jobs": n_batch,
            "service_jobs": n_service,
            "column_map": self.column_map.model_dump(mode="json"),
        }
