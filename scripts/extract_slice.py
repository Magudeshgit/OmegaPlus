"""Extract a compact key-column slice CSV from a run directory's summary.csv (Step 5)."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

SLICE_COLUMNS = [
    "experiment_id",
    "arm",
    "sweep_param",
    "sweep_value",
    "seed",
    "reused",
    "n_jobs",
    "work_productive",
    "work_conflict",
    "work_conflict_spurious",
    "work_reaction",
    "work_capacity",
    "total_work",
    "scheduler_busyness_median",
    "conflict_fraction",
    "stale_waste",
    "stale_waste_fraction",
    "stale_seconds_per_job",
    "stale_fraction_excl_capacity",
    "attempts_per_job",
    "wait_batch_mean",
    "wait_batch_mean_censored",
    "wait_service_mean",
    "wait_service_mean_censored",
    "wait_batch_n",
    "wait_service_n",
    "jobs_not_started_batch",
    "jobs_not_started_service",
    "service_queue_len_end",
    "saturated_batch",
    "saturated_service",
    "saturated",
    "repairs_per_job",
    "repair_events",
    "attempts_with_repair",
    "repairs_per_attempt_p50",
    "repairs_per_attempt_p90",
    "repairs_per_attempt_p99",
    "repairs_per_attempt_max",
    "claims_per_repair_event_mean",
    "attempt_extension_total_s",
    "attempt_extension_max_s",
    "cap_hits_repairs",
    "cap_hits_extension",
    "repair_cap_hits",
    "gossip_messages_sent",
    "gossip_deltas_sent",
    "deltas_received",
    "gossip_deltas_applied",
    "topology_diameter",
    "effective_ttl",
    "core_trace_hash",
    "invariant_work_identity_ok",
    "invariant_no_overcommit_ok",
    "wall_seconds",
]


def extract_slice(run_dir: Path, out_path: Path) -> int:
    summary_path = run_dir / "data" / "summary.csv"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing summary.csv: {summary_path}")
    with summary_path.open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=SLICE_COLUMNS)
        writer.writeheader()
        for r in rows:
            writer.writerow({k: r.get(k, "") for k in SLICE_COLUMNS})
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract compact key columns from summary.csv")
    parser.add_argument("run_dir", help="Path to results/<exp>/<run_id>")
    parser.add_argument("--out", required=True, help="Output CSV path")
    args = parser.parse_args()
    n = extract_slice(Path(args.run_dir), Path(args.out))
    print(f"Wrote {n} rows -> {args.out}")


if __name__ == "__main__":
    main()
