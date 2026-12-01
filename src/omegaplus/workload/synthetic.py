"""Synthetic WorkloadSource implementation driven by ClusterProfile specs."""

from __future__ import annotations

from typing import Any, Iterator

import numpy as np

from omegaplus.core.types import JobKind
from omegaplus.schedulers.base import JobSpec
from omegaplus.workload.base import CellCapacity, InitialTask
from omegaplus.workload.profiles import ClusterProfile, WorkloadKindProfile


class SyntheticWorkload:
    """Generates synthetic batch + service workloads matching a `ClusterProfile`."""

    def __init__(
        self,
        profile: ClusterProfile,
        *,
        n_machines: int | None = None,
        batch_lambda_scale: float = 1.0,
        service_lambda_scale: float = 1.0,
    ) -> None:
        if batch_lambda_scale <= 0.0 or service_lambda_scale <= 0.0:
            raise ValueError("Lambda scales must be > 0")
        self.profile = profile
        self.n_machines = n_machines if n_machines is not None else profile.reference_machines
        if self.n_machines <= 0:
            raise ValueError(f"n_machines must be > 0, got {self.n_machines}")
        self.batch_lambda_scale = float(batch_lambda_scale)
        self.service_lambda_scale = float(service_lambda_scale)
        self.name = f"synthetic:{profile.name}"

    def _sample_task_shape(
        self,
        kind_spec: WorkloadKindProfile,
        cap_cpu: float,
        cap_mem: float,
        rng: np.random.Generator,
    ) -> tuple[float, float]:
        cpu = kind_spec.cpu_per_task.sample_positive(rng, upper_cap=cap_cpu)
        mem = kind_spec.mem_per_task.sample_positive(rng, upper_cap=cap_mem)
        return cpu, mem

    def initial_tasks(
        self,
        cell_capacity: CellCapacity | tuple[int, float, float],
        target_util: float,
        rng: np.random.Generator,
    ) -> list[InitialTask]:
        """Generate initial tasks up to ~`target_util` of cluster CPU capacity."""
        if not (0.0 <= target_util <= 1.0):
            raise ValueError(f"target_util must be in [0, 1], got {target_util}")
        if target_util == 0.0:
            return []

        n_machines, cap_cpu, cap_mem = cell_capacity
        total_cpu_target = float(n_machines) * float(cap_cpu) * float(target_util)
        total_mem_limit = float(n_machines) * float(cap_mem) * 0.95
        service_cpu_target = total_cpu_target * self.profile.prefill_service_share

        tasks: list[InitialTask] = []
        used_cpu = 0.0
        used_mem = 0.0
        task_id = 0

        rng_srv, rng_bat = rng.spawn(2)
        for kind, kind_spec, sub_rng, cpu_limit in (
            (JobKind.SERVICE, self.profile.service, rng_srv, service_cpu_target),
            (JobKind.BATCH, self.profile.batch, rng_bat, total_cpu_target),
        ):
            while used_cpu < cpu_limit and used_mem < total_mem_limit:
                cpu, mem = self._sample_task_shape(kind_spec, float(cap_cpu), float(cap_mem), sub_rng)
                if used_cpu + cpu > cpu_limit + 1e-9 and tasks:
                    break
                if used_mem + mem > total_mem_limit:
                    break
                dur = kind_spec.duration.sample_positive(sub_rng)
                # Uniform residual lifetime sampled from the task duration distribution (A17).
                residual = float(sub_rng.uniform(1e-3, max(1e-2, dur)))
                tasks.append(
                    InitialTask(
                        task_id=task_id,
                        kind=kind,
                        cpu=cpu,
                        mem=mem,
                        residual_duration=residual,
                    )
                )
                task_id += 1
                used_cpu += cpu
                used_mem += mem

        return tasks

    def _generate_kind_stream(
        self,
        *,
        kind: JobKind,
        kind_spec: WorkloadKindProfile,
        lambda_scale: float,
        t_start: float,
        t_end: float,
        rng: np.random.Generator,
    ) -> list[tuple[float, JobKind, int, float, float, float]]:
        cluster_scale = self.n_machines / float(self.profile.reference_machines)
        mean_ia = kind_spec.mean_interarrival / (cluster_scale * lambda_scale)
        cap_cpu = self.profile.cpus_per_machine
        cap_mem = self.profile.mem_per_machine

        rows: list[tuple[float, JobKind, int, float, float, float]] = []
        t = float(t_start) + float(rng.exponential(mean_ia))
        while t < t_end:
            n_tasks = kind_spec.tasks_per_job.sample_int(rng, minimum=1)
            cpu, mem = self._sample_task_shape(kind_spec, cap_cpu, cap_mem, rng)
            duration = kind_spec.duration.sample_positive(rng)
            rows.append((t, kind, n_tasks, cpu, mem, duration))
            t += float(rng.exponential(mean_ia))
        return rows

    def jobs(
        self,
        t_start: float,
        t_end: float,
        rng: np.random.Generator,
    ) -> Iterator[JobSpec]:
        """Yield synthetic batch + service `JobSpec`s sorted by `submit_time`."""
        if t_end < t_start:
            raise ValueError(f"t_end ({t_end}) must be >= t_start ({t_start})")

        rng_batch, rng_service = rng.spawn(2)
        raw = self._generate_kind_stream(
            kind=JobKind.BATCH,
            kind_spec=self.profile.batch,
            lambda_scale=self.batch_lambda_scale,
            t_start=t_start,
            t_end=t_end,
            rng=rng_batch,
        )
        raw.extend(
            self._generate_kind_stream(
                kind=JobKind.SERVICE,
                kind_spec=self.profile.service,
                lambda_scale=self.service_lambda_scale,
                t_start=t_start,
                t_end=t_end,
                rng=rng_service,
            )
        )
        # Stable deterministic ordering: submit_time ascending, batch before service on ties.
        raw.sort(key=lambda item: (item[0], 0 if item[1] is JobKind.BATCH else 1))

        for job_id, (submit_time, kind, n_tasks, cpu, mem, duration) in enumerate(raw):
            yield JobSpec(
                job_id=job_id,
                kind=kind,
                submit_time=submit_time,
                n_tasks=n_tasks,
                cpu=cpu,
                mem=mem,
                duration=duration,
            )

    def describe(self) -> dict[str, Any]:
        """Return manifest-serializable workload metadata."""
        return {
            "source": "synthetic",
            "name": self.name,
            "cluster_profile": self.profile.name,
            "n_machines": self.n_machines,
            "reference_machines": self.profile.reference_machines,
            "batch_lambda_scale": self.batch_lambda_scale,
            "service_lambda_scale": self.service_lambda_scale,
            "profile_spec": self.profile.model_dump(mode="json"),
        }
