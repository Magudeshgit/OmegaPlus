"""Per-job and per-attempt metrics collectors and M1 work accounting (PLAN §9.1, §11.3)."""

from __future__ import annotations

from dataclasses import dataclass, field

from omegaplus.core.types import AttemptTrigger, ConflictKnowledgeLabel, JobKind, OutcomeLabel


@dataclass(slots=True)
class JobRecord:
    """Per-job summary record matching PLAN §11.3 fields."""

    job_id: int
    kind: JobKind
    n_tasks: int
    submit_time: float
    scheduler_id: int
    first_attempt_time: float | None = None
    fully_scheduled_time: float | None = None
    attempts: int = 0
    conflicts: int = 0
    aborts: int = 0
    repairs: int = 0
    attempts_with_repair: int = 0
    repairs_per_attempt_max: int = 0
    repaired_claims_total: int = 0
    attempt_extension_total_s: float = 0.0
    attempt_extension_max_s: float = 0.0
    cap_hits_repairs: int = 0
    cap_hits_extension: int = 0
    work_productive: float = 0.0
    work_conflict: float = 0.0
    work_conflict_spurious: float = 0.0
    work_reaction: float = 0.0
    work_capacity: float = 0.0
    outcome: OutcomeLabel = OutcomeLabel.UNPLACED
    _productive_t_job_assigned: bool = field(default=False, repr=False)

    @property
    def repair_cap_hits(self) -> int:
        """Total repair cap hits across count and extension caps."""
        return self.cap_hits_repairs + self.cap_hits_extension

    @property
    def total_work(self) -> float:
        """Sum of all five exclusive work buckets for this job."""
        return (
            self.work_productive
            + self.work_conflict
            + self.work_conflict_spurious
            + self.work_reaction
            + self.work_capacity
        )


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    """Optional per-attempt debug record matching PLAN §11.3 fields."""

    job_id: int
    scheduler_id: int
    attempt_no: int
    trigger: AttemptTrigger
    start: float
    end: float
    tasks_attempted: int
    accepted: int
    rejected: int
    version_lag: int
    view_lag: int
    staleness_age_mean: float
    staleness_age_max: float


class MetricsCollector:
    """Collects per-job records, scheduler busy time, and optional per-attempt records."""

    def __init__(self, *, record_attempts: bool = False, track_staleness: bool = False) -> None:
        self.record_attempts = record_attempts
        self.track_staleness = track_staleness
        self.jobs: dict[int, JobRecord] = {}
        self.attempts: list[AttemptRecord] = []
        self.staleness_samples: list[tuple[int, int, float, float]] = []
        self.repairs_per_attempt_samples: list[tuple[float, int]] = []
        self.scheduler_busy_time: dict[int, float] = {}
        self.conflict_knowledge: dict[ConflictKnowledgeLabel, int] = {
            lbl: 0 for lbl in ConflictKnowledgeLabel
        }
        self.infeasible_claims_detected: int = 0

    def register_job(
        self,
        job_id: int,
        kind: JobKind,
        n_tasks: int,
        submit_time: float,
        scheduler_id: int,
    ) -> JobRecord:
        """Create and store a `JobRecord` if not already registered."""
        existing = self.jobs.get(job_id)
        if existing is not None:
            return existing
        rec = JobRecord(
            job_id=job_id,
            kind=kind,
            n_tasks=n_tasks,
            submit_time=float(submit_time),
            scheduler_id=scheduler_id,
        )
        self.jobs[job_id] = rec
        return rec

    def record_completed_attempt(
        self,
        *,
        job_id: int,
        scheduler_id: int,
        attempt_no: int,
        trigger: AttemptTrigger,
        start: float,
        end: float,
        t_job: float,
        t_task: float,
        tasks_attempted: int,
        n_accepted: int,
        n_rejected_conflict: int,
        n_rejected_spurious_coarse: int,
        n_replaced_or_dropped: int,
        n_nofit: int,
        repair_extra: float = 0.0,
        repairs_in_attempt: int = 0,
        repaired_claims: int = 0,
        attempt_extension_s: float = 0.0,
        cap_hits_repairs: int = 0,
        cap_hits_extension: int = 0,
        version_lag: int = 0,
        view_lag: int = 0,
        staleness_age_mean: float = 0.0,
        staleness_age_max: float = 0.0,
    ) -> None:
        """Assign every second of a completed attempt to exactly one work bucket (PLAN §9.1)."""
        rec = self.jobs[job_id]
        rec.attempts += 1
        n_rejected = n_rejected_conflict + n_rejected_spurious_coarse
        if n_rejected > 0:
            rec.conflicts += 1

        # Rule 2: repair extra -> reaction_waste.
        d_reaction = float(repair_extra)
        # Rule 3: per-task slots -> productive / conflict / conflict_spurious / reaction / capacity.
        d_productive = float(n_accepted) * t_task
        d_conflict = float(n_rejected_conflict) * t_task
        d_spurious = float(n_rejected_spurious_coarse) * t_task
        d_reaction += float(n_replaced_or_dropped) * t_task
        d_capacity = float(n_nofit) * t_task

        # Rule 4 + Refinement 1: first attempt with >= 1 accepted claim gets productive t_job.
        if n_accepted >= 1 and not rec._productive_t_job_assigned:
            rec._productive_t_job_assigned = True
            d_productive += t_job
        elif trigger is AttemptTrigger.AFTER_CONFLICT or (
            trigger is AttemptTrigger.FIRST and n_rejected > 0
        ):
            d_conflict += t_job
        elif trigger is AttemptTrigger.AFTER_NOFIT or trigger is AttemptTrigger.FIRST:
            d_capacity += t_job
        elif trigger is AttemptTrigger.AFTER_ABORT:
            d_reaction += t_job
        else:  # pragma: no cover
            raise ValueError(f"Unhandled attempt trigger: {trigger}")

        rec.work_productive += d_productive
        rec.work_conflict += d_conflict
        rec.work_conflict_spurious += d_spurious
        rec.work_reaction += d_reaction
        rec.work_capacity += d_capacity

        self._record_repair_stats(
            rec,
            repairs_in_attempt=repairs_in_attempt,
            repaired_claims=repaired_claims,
            attempt_extension_s=attempt_extension_s,
            cap_hits_repairs=cap_hits_repairs,
            cap_hits_extension=cap_hits_extension,
        )

        attempt_total = d_productive + d_conflict + d_spurious + d_reaction + d_capacity
        expected_total = t_job + float(tasks_attempted) * t_task + repair_extra
        assert abs(attempt_total - expected_total) <= 1e-9, (
            f"Work accounting mismatch: {attempt_total} != {expected_total}"
        )

        self.scheduler_busy_time[scheduler_id] = (
            self.scheduler_busy_time.get(scheduler_id, 0.0) + attempt_total
        )

        if self.track_staleness:
            self.staleness_samples.append(
                (version_lag, view_lag, staleness_age_mean, staleness_age_max)
            )

        if self.record_attempts:
            self.attempts.append(
                AttemptRecord(
                    job_id=job_id,
                    scheduler_id=scheduler_id,
                    attempt_no=attempt_no,
                    trigger=trigger,
                    start=start,
                    end=end,
                    tasks_attempted=tasks_attempted,
                    accepted=n_accepted,
                    rejected=n_rejected,
                    version_lag=version_lag,
                    view_lag=view_lag,
                    staleness_age_mean=staleness_age_mean,
                    staleness_age_max=staleness_age_max,
                )
            )

    def _record_repair_stats(
        self,
        rec: JobRecord,
        *,
        repairs_in_attempt: int,
        repaired_claims: int,
        attempt_extension_s: float,
        cap_hits_repairs: int,
        cap_hits_extension: int,
    ) -> None:
        if repairs_in_attempt > 0:
            rec.attempts_with_repair += 1
            if repairs_in_attempt > rec.repairs_per_attempt_max:
                rec.repairs_per_attempt_max = repairs_in_attempt
            self.repairs_per_attempt_samples.append((rec.submit_time, repairs_in_attempt))
        rec.repaired_claims_total += repaired_claims
        rec.attempt_extension_total_s += attempt_extension_s
        if attempt_extension_s > rec.attempt_extension_max_s:
            rec.attempt_extension_max_s = attempt_extension_s
        rec.cap_hits_repairs += cap_hits_repairs
        rec.cap_hits_extension += cap_hits_extension

    def record_aborted_attempt(
        self,
        *,
        job_id: int,
        scheduler_id: int,
        elapsed_busy_time: float,
        repairs_in_attempt: int = 0,
        repaired_claims: int = 0,
        attempt_extension_s: float = 0.0,
        cap_hits_repairs: int = 0,
        cap_hits_extension: int = 0,
    ) -> None:
        """Assign an aborted attempt's entire elapsed busy time to `reaction_waste`."""
        rec = self.jobs[job_id]
        rec.attempts += 1
        rec.aborts += 1
        self._record_repair_stats(
            rec,
            repairs_in_attempt=repairs_in_attempt,
            repaired_claims=repaired_claims,
            attempt_extension_s=attempt_extension_s,
            cap_hits_repairs=cap_hits_repairs,
            cap_hits_extension=cap_hits_extension,
        )
        rec.work_reaction += elapsed_busy_time
        self.scheduler_busy_time[scheduler_id] = (
            self.scheduler_busy_time.get(scheduler_id, 0.0) + elapsed_busy_time
        )
