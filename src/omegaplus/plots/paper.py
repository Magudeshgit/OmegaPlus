"""Pure paper-replication plotters reading saved CSV/JSON from a run directory."""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path

import numpy as np
import yaml

from omegaplus.metrics.aggregate import mad
from omegaplus.plots.style import SLO_WAIT_SECONDS, cluster_color, plt, save_figure


def _load_run_context(run_dir: Path) -> tuple[list[dict[str, str]], dict, dict]:
    summary_path = run_dir / "data" / "summary.csv"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing summary.csv in {run_dir}")
    with summary_path.open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    cfg = yaml.safe_load((run_dir / "config.yaml").read_text(encoding="utf-8"))
    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    return rows, cfg, manifest


def _group_stats(
    rows: list[dict[str, str]], col_name: str
) -> tuple[list[float], list[float], list[float]]:
    by_x: dict[float, list[float]] = defaultdict(list)
    for r in rows:
        by_x[float(r["sweep_value"])].append(float(r[col_name]))
    xs = sorted(by_x.keys())
    means = [float(np.mean(by_x[x])) for x in xs]
    meds = [float(np.median(by_x[x])) for x in xs]
    mads = [mad(by_x[x]) for x in xs]
    return xs, means, mads


def _group_medians(
    rows: list[dict[str, str]], col_name: str
) -> tuple[list[float], list[float], list[float]]:
    by_x: dict[float, list[float]] = defaultdict(list)
    for r in rows:
        by_x[float(r["sweep_value"])].append(float(r[col_name]))
    xs = sorted(by_x.keys())
    meds = [float(np.median(by_x[x])) for x in xs]
    mads = [mad(by_x[x]) for x in xs]
    return xs, meds, mads


def plot_p_f2(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F2: Batch vs Service shares of J, T, C, R across clusters A, B, C."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    clusters = sorted({r["cluster"] for r in rows})
    metrics = [
        ("J", "batch_job_share", "service_job_share"),
        ("T", "batch_task_share", "service_task_share"),
        ("C", "batch_cpu_sec_share", "service_cpu_sec_share"),
        ("R", "batch_ram_sec_share", "service_ram_sec_share"),
    ]
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    x_pos: list[float] = []
    x_labels: list[str] = []
    pos = 0.0
    for c in clusters:
        c_rows = [r for r in rows if r["cluster"] == c]
        col = cluster_color(c)
        for label, b_key, s_key in metrics:
            b_val = float(np.mean([float(r[b_key]) for r in c_rows]))
            s_val = float(np.mean([float(r[s_key]) for r in c_rows]))
            ax.bar(pos, b_val, width=0.75, color=col, edgecolor="black", linewidth=0.5)
            ax.bar(
                pos, s_val, width=0.75, bottom=b_val, color=col, alpha=0.45,
                hatch="///", edgecolor="black", linewidth=0.5,
            )
            x_pos.append(pos)
            x_labels.append(f"{c.upper()}-{label}")
            pos += 1.0
        pos += 0.6

    ax.set_xticks(x_pos)
    ax.set_xticklabels(x_labels, rotation=45, ha="right", fontsize=8)
    ax.set_ylim(0.0, 1.05)
    ax.set_ylabel("Share (Batch solid, Service hatched)")
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    ax.set_title(f"P-F2: Batch vs Service Workload Shares ({profile_name}, seeds={n_seeds})")
    ax.grid(True, axis="y", linestyle=":", alpha=0.4)
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f2_shares")


def plot_p_f3(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F3: Runtime and inter-arrival CDFs (batch solid, service dashed)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.0, 4.2))
    for r in rows:
        c = r["cluster"]
        col = cluster_color(c)
        cdfs = json.loads(r["cdfs_json"])
        qs = cdfs["q_grid"]
        ax1.plot(np.clip(cdfs["batch_duration"], 1e-3, None), qs, color=col, linestyle="-", label=f"{c.upper()} batch")
        ax1.plot(np.clip(cdfs["service_duration"], 1e-3, None), qs, color=col, linestyle="--", label=f"{c.upper()} service")
        ax2.plot(np.clip(cdfs["batch_interarrival"], 1e-4, None), qs, color=col, linestyle="-", label=f"{c.upper()} batch")
        ax2.plot(np.clip(cdfs["service_interarrival"], 1e-4, None), qs, color=col, linestyle="--", label=f"{c.upper()} service")

    for ax, xlabel in ((ax1, "Job runtime [s]"), (ax2, "Inter-arrival time [s]")):
        ax.set_xscale("log")
        ax.set_xlabel(xlabel)
        ax.set_ylabel("CDF")
        ax.set_ylim(0.0, 1.02)
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=7.5, ncol=2)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"P-F3: Job Runtime & Inter-arrival CDFs ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f3_cdfs")


def plot_p_f4(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F4: Tasks per job CDF and >=95th percentile tail."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.0, 4.2))
    for r in rows:
        c = r["cluster"]
        col = cluster_color(c)
        cdfs = json.loads(r["cdfs_json"])
        ax1.plot(np.clip(cdfs["batch_tasks"], 1.0, None), cdfs["q_grid"], color=col, linestyle="-", label=f"{c.upper()} batch")
        ax1.plot(np.clip(cdfs["service_tasks"], 1.0, None), cdfs["q_grid"], color=col, linestyle="--", label=f"{c.upper()} service")
        ax2.plot(np.clip(cdfs["batch_tasks_tail"], 1.0, None), cdfs["q_tail"], color=col, linestyle="-", label=f"{c.upper()} batch")
        ax2.plot(np.clip(cdfs["service_tasks_tail"], 1.0, None), cdfs["q_tail"], color=col, linestyle="--", label=f"{c.upper()} service")

    ax1.set_ylim(0.0, 1.01)
    ax2.set_ylim(0.95, 1.002)
    for ax in (ax1, ax2):
        ax.set_xscale("log")
        ax.set_xlabel("Tasks per job")
        ax.set_ylabel("CDF")
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=7.5, ncol=2)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"P-F4: Tasks per Job CDF & Tail ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f4_tasks_cdf")


def plot_p_f5(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F5 (mean job wait time vs t_job(service), log axes, 30s SLO)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, axes = plt.subplots(1, len(arms), figsize=(5.4 * len(arms), 4.2), squeeze=False)
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))

    for idx, arm in enumerate(arms):
        ax = axes[0, idx]
        arm_rows = [r for r in rows if r["arm"] == arm]
        for cluster in sorted({r["cluster"] for r in arm_rows}):
            c_rows = [r for r in arm_rows if r["cluster"] == cluster]
            xs, y_bat, _ = _group_stats(c_rows, "wait_batch_mean")
            _, y_srv, _ = _group_stats(c_rows, "wait_service_mean")
            col = cluster_color(cluster)
            ax.plot(xs, np.clip(y_bat, 1e-4, None), color=col, linestyle="-", marker="o", ms=3.5, label=f"{cluster.upper()} batch")
            ax.plot(xs, np.clip(y_srv, 1e-4, None), color=col, linestyle="--", marker="x", ms=3.5, label=f"{cluster.upper()} service")
        ax.axhline(SLO_WAIT_SECONDS, color="black", linestyle=":", lw=1.1, label="30s SLO")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("t_job(service) [s]")
        ax.set_ylabel("Mean job wait time [s]")
        ax.set_title(f"{arm} | {profile_name} | seeds={n_seeds}")
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=7.5, ncol=2)

    fig.suptitle(f"P-F5: Job Wait Time ({profile_name}, seeds={n_seeds})", y=1.02)
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f5_wait_time")


def plot_p_f6(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F6 (scheduler busyness median ± MAD vs t_job(service))."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, ax = plt.subplots(figsize=(6.0, 4.2))
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))

    for cluster in sorted({r["cluster"] for r in rows}):
        c_rows = [r for r in rows if r["cluster"] == cluster]
        xs, meds, mads = _group_medians(c_rows, "scheduler_busyness_median")
        col = cluster_color(cluster)
        ax.errorbar(xs, meds, yerr=mads, color=col, marker="o", ms=3.5, capsize=3, label=f"Cluster {cluster.upper()}")

    ax.set_xscale("log")
    ax.set_ylim(0.0, 1.05)
    ax.set_xlabel("t_job(service) [s]")
    ax.set_ylabel("Scheduler busyness (median ± MAD)")
    ax.set_title(f"P-F6c: Omega Scheduler Busyness ({profile_name}, seeds={n_seeds})")
    ax.grid(True, which="both", linestyle=":", alpha=0.35)
    ax.legend(fontsize=8)
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f6_busyness")


def plot_p_f8(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F8: Wait time and busyness vs relative batch arrival rate."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))

    for cluster in sorted({r["cluster"] for r in rows}):
        c_rows = [r for r in rows if r["cluster"] == cluster]
        xs, w_bat, _ = _group_stats(c_rows, "wait_batch_mean")
        _, w_srv, _ = _group_stats(c_rows, "wait_service_mean")
        _, busy_med, busy_mad = _group_medians(c_rows, "scheduler_busyness_median")
        col = cluster_color(cluster)
        ax1.plot(xs, np.clip(w_bat, 1e-4, None), color=col, linestyle="-", marker="o", ms=3.5, label=f"{cluster.upper()} batch")
        ax1.plot(xs, np.clip(w_srv, 1e-4, None), color=col, linestyle="--", marker="x", ms=3.5, label=f"{cluster.upper()} service")
        ax2.errorbar(xs, busy_med, yerr=busy_mad, color=col, marker="o", ms=3.5, capsize=3, label=f"Cluster {cluster.upper()}")

    ax1.axhline(SLO_WAIT_SECONDS, color="black", linestyle=":", lw=1.1, label="30s SLO")
    ax1.set_yscale("log")
    ax1.set_xlabel("Relative batch arrival rate (x)")
    ax1.set_ylabel("Mean job wait time [s]")
    ax2.set_xlabel("Relative batch arrival rate (x)")
    ax2.set_ylabel("Scheduler busyness (median ± MAD)")
    ax2.set_ylim(0.0, 1.05)
    for ax in (ax1, ax2):
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=7.5)
    fig.suptitle(f"P-F8: Omega Arrival-Rate Scaling ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f8_lambda_scaling")


def plot_p_f9(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F9: Conflict fraction and busyness across N batch schedulers (cluster B)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))

    for arm in list(dict.fromkeys(r["arm"] for r in rows)):
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, cf, _ = _group_stats(a_rows, "conflict_fraction")
        _, busy, _ = _group_stats(a_rows, "scheduler_busyness_median")
        ax1.plot(xs, cf, marker="o", ms=3.5, label=arm)
        ax2.plot(xs, busy, marker="o", ms=3.5, label=arm)

    ax1.set_xlabel("Relative batch arrival rate (x)")
    ax1.set_ylabel("Mean conflict fraction")
    ax2.set_xlabel("Relative batch arrival rate (x)")
    ax2.set_ylabel("Mean scheduler busyness")
    ax2.set_ylim(0.0, 1.05)
    for ax in (ax1, ax2):
        ax.grid(True, linestyle=":", alpha=0.35)
        ax.legend(fontsize=7.5, ncol=2)
    fig.suptitle(f"P-F9: Multi-Scheduler Batch Scaling on Cluster B ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f9_multi_scheduler")


def plot_p_f12(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F12: Wait (avg & p90), conflict fraction, busyness vs no_conflict (lightweight approx)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(14.0, 4.0))
    xs, w_bat, _ = _group_stats(rows, "wait_batch_mean")
    _, w_bat_90, _ = _group_stats(rows, "wait_batch_p90")
    _, w_srv, _ = _group_stats(rows, "wait_service_mean")
    _, w_srv_90, _ = _group_stats(rows, "wait_service_p90")
    _, cf, _ = _group_stats(rows, "conflict_fraction")
    _, busy, _ = _group_stats(rows, "scheduler_busyness_median")
    _, busy_nc, _ = _group_stats(rows, "busyness_no_conflict_median")

    ax1.plot(xs, np.clip(w_bat, 1e-4, None), "b-", marker="o", ms=3, label="Batch avg")
    ax1.plot(xs, np.clip(w_bat_90, 1e-4, None), "b:", marker=".", ms=3, label="Batch 90th")
    ax1.plot(xs, np.clip(w_srv, 1e-4, None), "r--", marker="x", ms=3, label="Service avg")
    ax1.plot(xs, np.clip(w_srv_90, 1e-4, None), "r-.", marker="+", ms=3, label="Service 90th")
    ax1.axhline(SLO_WAIT_SECONDS, color="black", linestyle=":", lw=1.0)
    ax1.set_yscale("log")
    ax1.set_ylabel("Job wait time [s]")

    ax2.plot(xs, cf, "r-o", ms=3.5, label="Conflict fraction")
    ax2.set_ylabel("Mean conflict fraction")

    ax3.plot(xs, busy, "r--o", ms=3.5, label="Busyness (with conflicts)")
    ax3.plot(xs, busy_nc, "k:", lw=1.4, label="No-conflict approx")
    ax3.set_ylim(0.0, 1.05)
    ax3.set_ylabel("Scheduler busyness")

    for ax in (ax1, ax2, ax3):
        ax.set_xscale("log")
        ax.set_xlabel("t_job(service) [s]")
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=7.5)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"P-F12: Cluster B Omega Performance — lightweight-simulator approximation ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f12_cluster_b")


def plot_p_f13(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F13: 3 batch schedulers vs 1 batch scheduler on Cluster C (lightweight approx)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    for arm in list(dict.fromkeys(r["arm"] for r in rows)):
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, busy, _ = _group_stats(a_rows, "scheduler_busyness_median")
        _, w_bat, _ = _group_stats(a_rows, "wait_batch_mean")
        ls = "-" if "3batch" in arm else ":"
        ax1.plot(xs, busy, linestyle=ls, marker="o", ms=3.5, label=arm)
        ax2.plot(xs, np.clip(w_bat, 1e-4, None), linestyle=ls, marker="o", ms=3.5, label=arm)

    ax1.set_ylim(0.0, 1.05)
    ax1.set_ylabel("Scheduler busyness")
    ax2.axhline(SLO_WAIT_SECONDS, color="black", linestyle=":", lw=1.0, label="30s SLO")
    ax2.set_yscale("log")
    ax2.set_ylabel("Batch mean job wait time [s]")
    for ax in (ax1, ax2):
        ax.set_xscale("log")
        ax.set_xlabel("t_job(batch) [s]")
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=8)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"P-F13: 3 Batch Schedulers on Cluster C — lightweight-simulator approximation ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f13_batch_lb")


def plot_p_f14(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F14: Coarse/Fine x Gang/Incr conflict fraction and busyness (lightweight approx)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    for arm in list(dict.fromkeys(r["arm"] for r in rows)):
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, cf, _ = _group_stats(a_rows, "conflict_fraction")
        _, busy, _ = _group_stats(a_rows, "scheduler_busyness_median")
        ax1.plot(xs, cf, marker="o", ms=3.5, label=arm)
        ax2.plot(xs, busy, marker="o", ms=3.5, label=arm)

    ax1.set_ylabel("Mean conflict fraction")
    ax2.set_ylabel("Scheduler busyness")
    ax2.set_ylim(0.0, 1.05)
    for ax in (ax1, ax2):
        ax.set_xscale("log")
        ax.set_xlabel("t_job(service) [s]")
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=8)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"P-F14: OCC Modes on Cluster C — lightweight-simulator approximation ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "p_f14_occ_modes")


def plot_experiment_figures(
    run_dir: Path,
    out_dir: Path | None = None,
    *,
    fig_id: str | None = None,
) -> list[Path]:
    """Dispatch pure figure generation for a saved run directory."""
    target_dir = out_dir or (run_dir / "figures")
    cfg = yaml.safe_load((run_dir / "config.yaml").read_text(encoding="utf-8"))
    exp_id = str(fig_id or cfg.get("id", "")).upper()

    from omegaplus.plots.project import (
        plot_g0,
        plot_g0b,
        plot_g1,
        plot_g2,
        plot_g3,
        plot_g4,
        plot_g5,
        plot_g6,
        plot_g7,
    )

    dispatch = {
        "P-F2": plot_p_f2,
        "P-F3": plot_p_f3,
        "P-F4": plot_p_f4,
        "P-F5": plot_p_f5,
        "P-F6": plot_p_f6,
        "P-F8": plot_p_f8,
        "P-F9": plot_p_f9,
        "P-F12": plot_p_f12,
        "P-F13": plot_p_f13,
        "P-F14": plot_p_f14,
        "G0": plot_g0,
        "G0B": plot_g0b,
        "G1": plot_g1,
        "G1_A1": plot_g1,
        "G2": plot_g2,
        "G3": plot_g3,
        "G4": plot_g4,
        "G4_A1": plot_g4,
        "G5": plot_g5,
        "G5_A1": plot_g5,
        "G6": plot_g6,
        "G6_A1": plot_g6,
        "G6_A1_CAP": plot_g6,
        "G7_A1": plot_g7,
    }
    fn = dispatch.get(exp_id, plot_p_f5)
    return fn(run_dir, target_dir)
