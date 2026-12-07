"""Bucketed metric aggregation, summary tables, and median ± MAD helpers (PLAN §9.2, §11.1)."""

from __future__ import annotations

import json
import math
from typing import Any

import numpy as np

from omegaplus.core.types import JobKind, OutcomeLabel
from omegaplus.metrics.collectors import JobRecord, MetricsCollector
from omegaplus.metrics.wasted_work import compute_work_breakdown


def mad(values: list[float] | np.ndarray) -> float:
    """Median absolute deviation around the median."""
    arr = np.asarray(values, dtype=np.float64)
    if arr.size == 0:
        return 0.0
    med = float(np.median(arr))
    return float(np.median(np.abs(arr - med)))


def finalize_outcomes(
    collector: MetricsCollector,
    unplaced_by_job: dict[int, int] | None = None,
) -> None:
    """Assign PARTIALLY_PLACED / UNPLACED labels to unfinished jobs at window close."""
    for jid, rec in collector.jobs.items():
        if rec.outcome in (OutcomeLabel.FULLY_PLACED, OutcomeLabel.ABANDONED):
            continue
        if unplaced_by_job is not None and jid in unplaced_by_job:
            rem = unplaced_by_job[jid]
            rec.outcome = (
                OutcomeLabel.PARTIALLY_PLACED if 0 < rem < rec.n_tasks else OutcomeLabel.UNPLACED
            )
        elif rec._productive_t_job_assigned:
            rec.outcome = OutcomeLabel.PARTIALLY_PLACED
        else:
            rec.outcome = OutcomeLabel.UNPLACED


def _safe_percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    return float(np.percentile(np.asarray(values, dtype=np.float64), q))


def _safe_mean(values: list[float]) -> float:
    return float(sum(values) / len(values)) if values else 0.0


def aggregate_run_metrics(
    collector: MetricsCollector,
    *,
    warmup_seconds: float,
    measured_seconds: float,
    bucket_seconds: float,
    n_schedulers: int,
    metadata: dict[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Compute summary row and per-bucket rows for one `(point, seed, arm)` simulation."""
    t_end = warmup_seconds + measured_seconds
    all_jobs = list(collector.jobs.values())
    measured_jobs = [j for j in all_jobs if warmup_seconds <= j.submit_time < t_end]

    # Verify work-accounting identity over ALL completed attempts in collector.
    _full_wb = compute_work_breakdown(
        all_jobs, scheduler_busy_time=collector.scheduler_busy_time
    )
    wb = compute_work_breakdown(measured_jobs)

    def _wait_times(subset: list[JobRecord]) -> list[float]:
        return [
            max(0.0, j.first_attempt_time - j.submit_time)
            for j in subset
            if j.first_attempt_time is not None
        ]

    def _wait_times_censored(subset: list[JobRecord]) -> list[float]:
        return [
            max(0.0, (j.first_attempt_time - j.submit_time) if j.first_attempt_time is not None else (t_end - j.submit_time))
            for j in subset
        ]

    waits_all = _wait_times(measured_jobs)
    batch_measured = [j for j in measured_jobs if j.kind is JobKind.BATCH]
    service_measured = [j for j in measured_jobs if j.kind is JobKind.SERVICE]
    waits_batch = _wait_times(batch_measured)
    waits_service = _wait_times(service_measured)
    waits_batch_censored = _wait_times_censored(batch_measured)
    waits_service_censored = _wait_times_censored(service_measured)

    fully_sched = [
        j
        for j in measured_jobs
        if j.outcome is OutcomeLabel.FULLY_PLACED and j.fully_scheduled_time is not None
    ]
    ttfs = [max(0.0, j.fully_scheduled_time - j.submit_time) for j in fully_sched]  # type: ignore[operator]
    conflict_fraction_job = _safe_mean([float(j.conflicts) for j in fully_sched])

    total_txns = sum(j.attempts for j in measured_jobs)
    failed_txns = sum(j.conflicts for j in measured_jobs)
    succ_txns = max(total_txns - failed_txns, 0)
    conflict_fraction_scala = (failed_txns / succ_txns) if succ_txns > 0 else 0.0

    abandoned = sum(1 for j in measured_jobs if j.outcome is OutcomeLabel.ABANDONED)
    unplaced = sum(1 for j in measured_jobs if j.outcome is OutcomeLabel.UNPLACED)
    partial = sum(1 for j in measured_jobs if j.outcome is OutcomeLabel.PARTIALLY_PLACED)
    not_started_batch = sum(
        1 for j in measured_jobs if j.kind is JobKind.BATCH and j.first_attempt_time is None
    )
    not_started_service = sum(
        1 for j in measured_jobs if j.kind is JobKind.SERVICE and j.first_attempt_time is None
    )
    repair_events = sum(j.repairs for j in measured_jobs)
    attempts_with_repair = sum(j.attempts_with_repair for j in measured_jobs)
    repairs_per_attempt_max = max((j.repairs_per_attempt_max for j in measured_jobs), default=0)
    repaired_claims_sum = sum(j.repaired_claims_total for j in measured_jobs)
    claims_per_repair_event_mean = (
        repaired_claims_sum / repair_events if repair_events > 0 else 0.0
    )
    attempt_extension_total_s = sum(j.attempt_extension_total_s for j in measured_jobs)
    attempt_extension_max_s = max((j.attempt_extension_max_s for j in measured_jobs), default=0.0)
    cap_hits_repairs = sum(j.cap_hits_repairs for j in measured_jobs)
    cap_hits_extension = sum(j.cap_hits_extension for j in measured_jobs)
    repair_cap_hits = cap_hits_repairs + cap_hits_extension
    rep_per_att_vals = [
        float(cnt)
        for sub_t, cnt in collector.repairs_per_attempt_samples
        if warmup_seconds <= sub_t < t_end
    ]

    # Bucketed metrics over [warmup_seconds, t_end).
    n_buckets = max(1, int(math.ceil(measured_seconds / bucket_seconds)))
    bucket_rows: list[dict[str, Any]] = []
    bucket_busyness: list[float] = []
    bucket_busyness_nc: list[float] = []

    for b_idx in range(n_buckets):
        b_start = warmup_seconds + b_idx * bucket_seconds
        b_end = min(t_end, b_start + bucket_seconds)
        b_len = max(b_end - b_start, 1e-9)
        b_jobs = [j for j in measured_jobs if b_start <= j.submit_time < b_end]
        b_wb = compute_work_breakdown(b_jobs)
        b_busy = b_wb.total_work / (b_len * max(n_schedulers, 1))
        b_busy_nc = (b_wb.total_work - b_wb.stale_waste) / (b_len * max(n_schedulers, 1))
        bucket_busyness.append(b_busy)
        bucket_busyness_nc.append(b_busy_nc)

        b_waits = _wait_times(b_jobs)
        b_waits_bat = _wait_times([j for j in b_jobs if j.kind is JobKind.BATCH])
        b_waits_srv = _wait_times([j for j in b_jobs if j.kind is JobKind.SERVICE])
        b_fully = [j for j in b_jobs if j.outcome is OutcomeLabel.FULLY_PLACED]

        bucket_rows.append(
            {
                **metadata,
                "bucket_idx": b_idx,
                "bucket_start": b_start,
                "bucket_end": b_end,
                "n_jobs": len(b_jobs),
                "wait_mean": _safe_mean(b_waits),
                "wait_batch_mean": _safe_mean(b_waits_bat),
                "wait_service_mean": _safe_mean(b_waits_srv),
                "scheduler_busyness": b_busy,
                "busyness_no_conflict": b_busy_nc,
                "conflict_fraction": _safe_mean([float(j.conflicts) for j in b_fully]),
                "stale_waste": b_wb.stale_waste,
                "stale_waste_fraction": b_wb.stale_waste_fraction,
            }
        )

    med_busy = float(np.median(bucket_busyness)) if bucket_busyness else 0.0
    med_busy_nc = float(np.median(bucket_busyness_nc)) if bucket_busyness_nc else 0.0

    summary_row: dict[str, Any] = {
        **metadata,
        "n_jobs": len(measured_jobs),
        "fully_placed_jobs": len(fully_sched),
        "partially_placed_jobs": partial,
        "unplaced_jobs": unplaced,
        "abandoned_jobs": abandoned,
        "wait_mean": _safe_mean(waits_all),
        "wait_p90": _safe_percentile(waits_all, 90.0),
        "wait_batch_mean": _safe_mean(waits_batch),
        "wait_batch_mean_censored": _safe_mean(waits_batch_censored),
        "wait_batch_p90": _safe_percentile(waits_batch, 90.0),
        "wait_batch_n": len(waits_batch),
        "wait_service_mean": _safe_mean(waits_service),
        "wait_service_mean_censored": _safe_mean(waits_service_censored),
        "wait_service_p90": _safe_percentile(waits_service, 90.0),
        "wait_service_n": len(waits_service),
        "jobs_arrived_batch": len(batch_measured),
        "jobs_arrived_service": len(service_measured),
        "jobs_not_started_batch": not_started_batch,
        "jobs_not_started_service": not_started_service,
        "time_to_fully_scheduled_mean": _safe_mean(ttfs),
        "scheduler_busyness_median": med_busy,
        "scheduler_busyness_mad": mad(bucket_busyness),
        "busyness_no_conflict_median": med_busy_nc,
        "conflict_fraction": conflict_fraction_job,
        "conflict_fraction_scala": conflict_fraction_scala,
        "work_productive": wb.productive,
        "work_conflict": wb.conflict_waste,
        "work_conflict_spurious": wb.conflict_spurious,
        "work_reaction": wb.reaction_waste,
        "work_capacity": wb.capacity_work,
        "total_work": wb.total_work,
        "stale_waste": wb.stale_waste,
        "stale_waste_fraction": wb.stale_waste_fraction,
        "stale_seconds_per_job": wb.stale_waste / len(measured_jobs) if measured_jobs else 0.0,
        "stale_fraction_excl_capacity": (
            wb.stale_waste / (wb.productive + wb.stale_waste)
            if (wb.productive + wb.stale_waste) > 0.0
            else 0.0
        ),
        "attempts_per_job": wb.attempts_per_job,
        "aborts_per_job": wb.aborts_per_job,
        "repairs_per_job": wb.repairs_per_job,
        "placements_per_task": wb.placements_per_task,
        "repair_events": repair_events,
        "attempts_with_repair": attempts_with_repair,
        "repairs_per_attempt_p50": _safe_percentile(rep_per_att_vals, 50.0),
        "repairs_per_attempt_p90": _safe_percentile(rep_per_att_vals, 90.0),
        "repairs_per_attempt_p99": _safe_percentile(rep_per_att_vals, 99.0),
        "repairs_per_attempt_max": repairs_per_attempt_max,
        "claims_per_repair_event_mean": claims_per_repair_event_mean,
        "attempt_extension_total_s": attempt_extension_total_s,
        "attempt_extension_max_s": attempt_extension_max_s,
        "cap_hits_repairs": cap_hits_repairs,
        "cap_hits_extension": cap_hits_extension,
        "repair_cap_hits": repair_cap_hits,
        "all_attempts_total_work": _full_wb.total_work,
    }
    if collector.staleness_samples:
        arr = np.asarray(collector.staleness_samples, dtype=np.float64)
        q_grid = [i / 100.0 for i in range(101)]
        summary_row["base_lag_mean"] = float(np.mean(arr[:, 0]))
        summary_row["view_lag_mean"] = float(np.mean(arr[:, 1]))
        summary_row["staleness_age_mean"] = float(np.mean(arr[:, 2]))
        summary_row["staleness_age_max"] = float(np.max(arr[:, 3]))
        summary_row["staleness_cdfs_json"] = json.dumps(
            {
                "q_grid": q_grid,
                "base_lag": [float(x) for x in np.quantile(arr[:, 0], q_grid)],
                "view_lag": [float(x) for x in np.quantile(arr[:, 1], q_grid)],
                "staleness_age_mean": [float(x) for x in np.quantile(arr[:, 2], q_grid)],
            }
        )
    else:
        summary_row["base_lag_mean"] = 0.0
        summary_row["view_lag_mean"] = 0.0
        summary_row["staleness_age_mean"] = 0.0
        summary_row["staleness_age_max"] = 0.0
        summary_row["staleness_cdfs_json"] = ""
    return summary_row, bucket_rows
