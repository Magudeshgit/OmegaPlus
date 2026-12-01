"""Pure paper-replication plotters reading saved CSV/JSON from a run directory."""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path

import numpy as np
import yaml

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


def plot_p_f5(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot P-F5 (mean job wait time vs t_job(service), log axes, 30s SLO)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []

    arms = list(dict.fromkeys(r["arm"] for r in rows))
    n_panels = len(arms)
    fig, axes = plt.subplots(1, n_panels, figsize=(5.2 * n_panels, 4.2), squeeze=False)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))

    for idx, arm in enumerate(arms):
        ax = axes[0, idx]
        arm_rows = [r for r in rows if r["arm"] == arm]
        clusters = sorted({r["cluster"] for r in arm_rows})

        for cluster in clusters:
            by_x: dict[float, tuple[list[float], list[float]]] = defaultdict(lambda: ([], []))
            for r in arm_rows:
                if r["cluster"] == cluster:
                    xv = float(r["sweep_value"])
                    by_x[xv][0].append(float(r["wait_batch_mean"]))
                    by_x[xv][1].append(float(r["wait_service_mean"]))

            xs = sorted(by_x.keys())
            y_bat = np.clip([float(np.mean(by_x[x][0])) for x in xs], 1e-4, None)
            y_srv = np.clip([float(np.mean(by_x[x][1])) for x in xs], 1e-4, None)
            col = cluster_color(str(cluster))
            ax.plot(xs, y_bat, color=col, linestyle="-", marker="o", markersize=3.5, label=f"{cluster.upper()} batch")
            ax.plot(xs, y_srv, color=col, linestyle="--", marker="x", markersize=3.5, label=f"{cluster.upper()} service")

        ax.axhline(SLO_WAIT_SECONDS, color="black", linestyle=":", linewidth=1.1, label="30s SLO")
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

    if exp_id == "P-F5":
        return plot_p_f5(run_dir, target_dir)
    return plot_p_f5(run_dir, target_dir)
