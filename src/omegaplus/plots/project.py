"""Pure project (OmegaPlus vs Omega) plotters for Table G (PLAN §10.2, §10.3)."""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path

import numpy as np
import yaml

from omegaplus.plots.style import SLO_WAIT_SECONDS, plt, save_figure


def _load_run_context(run_dir: Path) -> tuple[list[dict[str, str]], dict, dict]:
    summary_path = run_dir / "data" / "summary.csv"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing summary.csv in {run_dir}")
    with summary_path.open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    cfg = yaml.safe_load((run_dir / "config.yaml").read_text(encoding="utf-8"))
    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    return rows, cfg, manifest


def _group_mean_minmax(
    rows: list[dict[str, str]], col: str
) -> tuple[list[float], list[float], list[float], list[float]]:
    by_x: dict[float, list[float]] = defaultdict(list)
    for r in rows:
        by_x[float(r["sweep_value"])].append(float(r[col]))
    xs = sorted(by_x.keys())
    means = [float(np.mean(by_x[x])) for x in xs]
    mins = [float(np.min(by_x[x])) for x in xs]
    maxs = [float(np.max(by_x[x])) for x in xs]
    return xs, means, mins, maxs


def plot_g0(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G0: Sanity equivalence across gossip off, fanout=0, and loss=1.0."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.5, 4.0))
    x = np.arange(len(arms))
    cf_means = [float(np.mean([float(r["conflict_fraction"]) for r in rows if r["arm"] == a])) for a in arms]
    sw_means = [float(np.mean([float(r["stale_waste_fraction"]) for r in rows if r["arm"] == a])) for a in arms]
    tw_means = [float(np.mean([float(r["total_work"]) for r in rows if r["arm"] == a])) for a in arms]

    ax1.bar(x - 0.18, cf_means, width=0.35, label="conflict_fraction")
    ax1.bar(x + 0.18, sw_means, width=0.35, label="stale_waste_fraction")
    ax1.set_xticks(x)
    ax1.set_xticklabels(arms, rotation=20, ha="right", fontsize=8)
    ax1.set_ylabel("Fraction")
    ax1.legend(fontsize=8)
    ax1.grid(True, axis="y", linestyle=":", alpha=0.4)

    ax2.bar(x, tw_means, width=0.5, color="#4C72B0")
    ax2.set_xticks(x)
    ax2.set_xticklabels(arms, rotation=20, ha="right", fontsize=8)
    ax2.set_ylabel("Total scheduler work [s]")
    ax2.grid(True, axis="y", linestyle=":", alpha=0.4)

    # WP3: annotate trace-hash equivalence & invariants summary.
    hashes_ok = True
    by_seed: dict[str, set[str]] = defaultdict(set)
    for r in rows:
        h = r.get("core_trace_hash", "")
        if h:
            by_seed[r["seed"]].add(h)
    if by_seed and any(len(hs) > 1 for hs in by_seed.values()):
        hashes_ok = False
    inv_ok = all(
        r.get("invariant_work_identity_ok", "True") == "True"
        and r.get("invariant_no_overcommit_ok", "True") == "True"
        for r in rows
    )
    status = f"core_trace_hash_equal={hashes_ok} | invariants_ok={inv_ok}"

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G0: Non-delivering Gossip Equivalence ({profile_name}, seeds={n_seeds})\n{status}", fontsize=10)
    fig.tight_layout()
    return save_figure(fig, out_dir, "g0_equivalence")


def plot_g0b(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G0b: Strict no-contention vs low-contention controls."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    x = np.arange(len(arms))
    w = 0.2
    for idx, (col, label) in enumerate(
        [
            ("work_conflict", "conflict_waste [s]"),
            ("work_reaction", "reaction_waste [s]"),
            ("work_capacity", "capacity_work [s]"),
            ("stale_waste_fraction", "stale_waste_fraction"),
        ]
    ):
        vals = [float(np.mean([float(r[col]) for r in rows if r["arm"] == a])) for a in arms]
        bars = ax.bar(x + (idx - 1.5) * w, vals, width=w, label=label)
        for b, val in zip(bars, vals):
            ax.text(
                b.get_x() + b.get_width() / 2.0,
                max(val, 0.0) + 0.01,
                f"{val:.3g}",
                ha="center",
                va="bottom",
                fontsize=7,
                rotation=45,
            )
    ax.set_xticks(x)
    ax.set_xticklabels(arms, fontsize=9)
    ax.set_ylabel("Value (seconds or fraction)")
    ymax = max([float(r[c]) for r in rows for c in ("work_conflict", "work_reaction", "work_capacity", "stale_waste_fraction") if c in r] + [0.1])
    ax.set_ylim(0.0, ymax * 1.25)
    ax.legend(fontsize=8)
    ax.grid(True, axis="y", linestyle=":", alpha=0.4)
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    ax.set_title(f"G0b: Strict & Low-Contention Controls ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g0b_controls")


def plot_g1(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G1: Headline Omega vs OmegaPlus (stale waste, conflicts, wait, overhead)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    measured_s = float(cfg.get("profile", {}).get("measured_seconds", 10800.0))

    fig, axes = plt.subplots(2, 2, figsize=(11.0, 8.0))
    ax_sw, ax_cf, ax_wait, ax_ovh = axes.flat

    omega_by_x: dict[float, float] = {}
    for r in rows:
        if r["arm"] == "omega":
            omega_by_x.setdefault(float(r["sweep_value"]), 0.0)
    for x_val in list(omega_by_x.keys()):
        vals = [float(r["stale_waste_fraction"]) for r in rows if r["arm"] == "omega" and float(r["sweep_value"]) == x_val]
        omega_by_x[x_val] = float(np.mean(vals)) if vals else 0.0

    for arm in arms:
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, sw_m, sw_lo, sw_hi = _group_mean_minmax(a_rows, "stale_waste_fraction")
        _, cf_m, _, _ = _group_mean_minmax(a_rows, "conflict_fraction")
        _, ws_m, _, _ = _group_mean_minmax(a_rows, "wait_service_mean")
        _, wall_m, _, _ = _group_mean_minmax(a_rows, "wall_seconds")

        ax_sw.plot(xs, sw_m, marker="o", ms=4, label=arm)
        ax_sw.fill_between(xs, sw_lo, sw_hi, alpha=0.15)
        sat_xs = sorted({
            float(r["sweep_value"])
            for r in a_rows
            if r.get("saturated") == "True"
        })
        if sat_xs:
            sat_ys = [sw_m[xs.index(sx)] for sx in sat_xs if sx in xs]
            ax_sw.scatter(sat_xs, sat_ys, marker="s", s=85, facecolor="none", edgecolor="gray", hatch="///", linewidth=1.5, zorder=7, label=f"{arm} saturated")
        if arm == "omegaplus":
            inc_x = [x for x, y in zip(xs, sw_m) if y > omega_by_x.get(x, 0.0)]
            inc_y = [y for x, y in zip(xs, sw_m) if y > omega_by_x.get(x, 0.0)]
            if inc_x:
                ax_sw.scatter(inc_x, inc_y, marker="X", s=70, color="red", zorder=6, label="waste increased")

        ax_cf.plot(xs, cf_m, marker="s", ms=4, label=arm)
        ax_wait.plot(xs, [max(v, 1e-4) for v in ws_m], marker="o", ms=4, label=arm)
        ax_ovh.plot(xs, wall_m, marker="^", ms=4, label=f"{arm} wall [s]")

    ax_sw.set_ylabel("Stale-state waste fraction")
    ax_cf.set_ylabel("Conflict fraction (separate)")
    ax_wait.set_ylabel("Mean service wait [s]")
    ax_wait.set_yscale("log")
    ax_wait.axhline(SLO_WAIT_SECONDS, color="black", linestyle=":", linewidth=1.0, label="30s SLO")
    ax_ovh.set_ylabel("Wall-clock runtime per seed [s]")

    # Secondary axis on overhead panel for gossip messages/sim-s.
    ax_ovh2 = ax_ovh.twinx()
    for arm in arms:
        if arm == "omega":
            continue
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, msg_m, _, _ = _group_mean_minmax(a_rows, "gossip_messages_sent")
        msg_rate = [m / max(measured_s, 1.0) for m in msg_m]
        ax_ovh2.plot(xs, msg_rate, linestyle="--", marker=".", ms=4, label=f"{arm} msg/sim-s")
    ax_ovh2.set_ylabel("Gossip messages / sim-s")

    for ax in (ax_sw, ax_cf, ax_wait, ax_ovh):
        ax.set_xscale("log")
        ax.set_xlabel("t_job(service) [s]")
        ax.grid(True, which="both", linestyle=":", alpha=0.35)
        ax.legend(fontsize=7)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G1: Omega vs OmegaPlus Headline ({profile_name}, Cluster B 4x, seeds={n_seeds})")
    fig.tight_layout()
    saved = save_figure(fig, out_dir, "g1_headline")

    # Second figure: stale-waste cause breakdown bars.
    fig2, ax2 = plt.subplots(figsize=(10.0, 4.2))
    xs = sorted({float(r["sweep_value"]) for r in rows})
    x_idx = np.arange(len(xs))
    width = 0.8 / max(len(arms), 1)
    for i, arm in enumerate(arms):
        offset = (i - (len(arms) - 1) / 2.0) * width
        wc = [
            float(np.mean([float(r["work_conflict"]) for r in rows if r["arm"] == arm and float(r["sweep_value"]) == xv]))
            for xv in xs
        ]
        wr = [
            float(np.mean([float(r["work_reaction"]) for r in rows if r["arm"] == arm and float(r["sweep_value"]) == xv]))
            for xv in xs
        ]
        ax2.bar(x_idx + offset, wc, width=width, label=f"{arm} conflict")
        ax2.bar(x_idx + offset, wr, width=width, bottom=wc, hatch="///", alpha=0.7, label=f"{arm} reaction")
    ax2.set_xticks(x_idx)
    ax2.set_xticklabels([f"{xv:g}" for xv in xs])
    ax2.set_xlabel("t_job(service) [s]")
    ax2.set_ylabel("Stale-state waste [s]")
    ax2.set_title(f"G1: Stale-Waste Cause Breakdown ({profile_name}, seeds={n_seeds})")
    ax2.legend(fontsize=7, ncol=2)
    ax2.grid(True, axis="y", linestyle=":", alpha=0.35)
    fig2.tight_layout()
    saved.extend(save_figure(fig2, out_dir, "g1_cause_breakdown"))
    return saved


def plot_g2(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G2: Residual-conflict diagnostics (lag/staleness CDFs & conflict-knowledge labels)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.5, 4.2))

    # Panel 1: view_lag and base_lag CDFs from representative point (t_job=1.0 or middle).
    xs = sorted({float(r["sweep_value"]) for r in rows})
    rep_x = 1.0 if 1.0 in xs else xs[len(xs) // 2]
    for arm in arms:
        match = [
            r for r in rows
            if r["arm"] == arm and float(r["sweep_value"]) == rep_x and r.get("staleness_cdfs_json")
        ]
        if match:
            payload = json.loads(match[0]["staleness_cdfs_json"])
            ax1.plot(payload["view_lag"], payload["q_grid"], label=f"{arm} view_lag")
            ax1.plot(payload["base_lag"], payload["q_grid"], linestyle="--", alpha=0.7, label=f"{arm} base_lag")
    ax1.set_xlabel("Lag [machines]")
    ax1.set_ylabel("CDF")
    ax1.set_title(f"Lag CDF (t_job={rep_x:g}s)")
    ax1.grid(True, linestyle=":", alpha=0.35)
    ax1.legend(fontsize=7)

    # Panel 2: Conflict-knowledge labels across arms.
    x_idx = np.arange(len(arms))
    unk = [float(np.mean([float(r["ck_unknown_at_commit"]) for r in rows if r["arm"] == a])) for a in arms]
    kna = [float(np.mean([float(r["ck_known_not_acted"]) for r in rows if r["arm"] == a])) for a in arms]
    ax2.bar(x_idx - 0.18, unk, width=0.35, label="UNKNOWN_AT_COMMIT")
    ax2.bar(x_idx + 0.18, kna, width=0.35, label="KNOWN_NOT_ACTED")
    ax2.set_xticks(x_idx)
    ax2.set_xticklabels(arms, rotation=20, ha="right", fontsize=8)
    ax2.set_ylabel("Rejected claim count")
    ax2.set_title("Conflict-knowledge labels")
    ax2.grid(True, axis="y", linestyle=":", alpha=0.35)
    ax2.legend(fontsize=7)

    # Panel 3: Sampled-delta first-delivery and mean-delivery latency.
    gossip_arms = [a for a in arms if a != "omega"]
    gx = np.arange(len(gossip_arms))
    fd = [float(np.mean([float(r.get("delta_first_delivery_mean", 0.0)) for r in rows if r["arm"] == a])) * 1000.0 for a in gossip_arms]
    md = [float(np.mean([float(r.get("delta_delivery_latency_mean", 0.0)) for r in rows if r["arm"] == a])) * 1000.0 for a in gossip_arms]
    ax3.bar(gx - 0.18, fd, width=0.35, label="First delivery [ms]")
    ax3.bar(gx + 0.18, md, width=0.35, label="Mean delivery [ms]")
    ax3.set_xticks(gx)
    ax3.set_xticklabels(gossip_arms, rotation=20, ha="right", fontsize=8)
    ax3.set_ylabel("Latency from change [ms]")
    ax3.set_title("Sampled-delta lifecycle")
    ax3.grid(True, axis="y", linestyle=":", alpha=0.35)
    ax3.legend(fontsize=7)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G2: Residual-Conflict Diagnostics ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g2_diagnostics")


def plot_g3(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G3: Probe dissemination reach vs time, delay CDF, and T50/T90/T100."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    xs = sorted({float(r["sweep_value"]) for r in rows})
    rep_x = 20.0 if 20.0 in xs else xs[-1]

    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.5, 4.2))
    for arm in arms:
        match = [
            r for r in rows
            if r["arm"] == arm and float(r["sweep_value"]) == rep_x and r.get("probe_cdfs_json")
        ]
        if match:
            payload = json.loads(match[0]["probe_cdfs_json"])
            ax1.plot(payload["t_grid"], payload["reached_curve"], label=arm)
            ax2.plot(payload["delay_cdf"], payload["q_grid"], label=arm)

    ax1.set_xlabel("Time since probe creation [s]")
    ax1.set_ylabel("Fraction of schedulers reached")
    ax1.set_title(f"Reach vs Time (N_sched={int(rep_x)})")
    ax1.grid(True, linestyle=":", alpha=0.35)
    ax1.legend(fontsize=7)

    ax2.set_xlabel("Propagation delay [s]")
    ax2.set_ylabel("CDF")
    ax2.set_title(f"Propagation Delay CDF (N_sched={int(rep_x)})")
    ax2.grid(True, linestyle=":", alpha=0.35)
    ax2.legend(fontsize=7)

    x_idx = np.arange(len(arms))

    def _safe_nanmean_ms(arm_name: str, col: str) -> float:
        vals = [
            float(r[col])
            for r in rows
            if r["arm"] == arm_name and float(r["sweep_value"]) == rep_x and r.get(col) not in (None, "")
        ]
        finite = [v for v in vals if not np.isnan(v)]
        return (float(np.mean(finite)) * 1000.0) if finite else 0.0

    t50 = [_safe_nanmean_ms(a, "probe_t50_mean") for a in arms]
    t90 = [_safe_nanmean_ms(a, "probe_t90_mean") for a in arms]
    dt50 = [_safe_nanmean_ms(a, "delta_t50_mean") for a in arms]
    dt90 = [_safe_nanmean_ms(a, "delta_t90_mean") for a in arms]
    ax3.bar(x_idx - 0.27, t50, width=0.18, label="Probe T50 [ms]")
    ax3.bar(x_idx - 0.09, dt50, width=0.18, hatch="///", alpha=0.8, label="Delta T50 [ms]")
    ax3.bar(x_idx + 0.09, t90, width=0.18, label="Probe T90 [ms]")
    ax3.bar(x_idx + 0.27, dt90, width=0.18, hatch="///", alpha=0.8, label="Delta T90 [ms]")
    ax3.set_xticks(x_idx)
    ax3.set_xticklabels(arms, rotation=25, ha="right", fontsize=7)
    ax3.set_ylabel("Time to reach [ms]")
    ax3.set_title(f"T50 / T90 (N_sched={int(rep_x)})")
    ax3.grid(True, axis="y", linestyle=":", alpha=0.35)
    ax3.legend(fontsize=7)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G3: Probe Dissemination ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g3_probes")


def plot_g4(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G4: Gossip overhead (messages/sim-s) vs stale-waste reduction."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    measured_s = float(cfg.get("profile", {}).get("measured_seconds", 10800.0))
    arms = [a for a in dict.fromkeys(r["arm"] for r in rows) if a != "omega"]
    omega_sw: dict[float, float] = {}
    for xv in sorted({float(r["sweep_value"]) for r in rows}):
        vals = [float(r["stale_waste_fraction"]) for r in rows if r["arm"] == "omega" and float(r["sweep_value"]) == xv]
        omega_sw[xv] = float(np.mean(vals)) if vals else 0.0

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.0, 4.2))
    for arm in arms:
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, sw_m, _, _ = _group_mean_minmax(a_rows, "stale_waste_fraction")
        _, msg_m, _, _ = _group_mean_minmax(a_rows, "gossip_messages_sent")
        red_pct = [
            100.0 * (omega_sw[x] - sw) / max(omega_sw[x], 1e-9) if omega_sw.get(x, 0.0) > 0 else 0.0
            for x, sw in zip(xs, sw_m)
        ]
        msg_rate = [m / max(measured_s, 1.0) for m in msg_m]
        ax1.plot(msg_rate, red_pct, marker="o", ms=4, label=arm)
        ax2.plot(xs, sw_m, marker="o", ms=4, label=arm)

    oxs = sorted(omega_sw.keys())
    ax2.plot(oxs, [omega_sw[x] for x in oxs], linestyle="--", color="black", label="omega")

    ax1.set_xlabel("Gossip messages / simulated second")
    ax1.set_ylabel("Stale-waste fraction reduction [%]")
    ax1.axhline(0.0, color="gray", linestyle=":", linewidth=1.0)
    ax1.grid(True, linestyle=":", alpha=0.35)
    ax1.legend(fontsize=7)

    ax2.set_xlabel("Total schedulers")
    ax2.set_ylabel("Stale-state waste fraction")
    ax2.grid(True, linestyle=":", alpha=0.35)
    ax2.legend(fontsize=7)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G4: Overhead vs Benefit Trade-off ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g4_overhead_tradeoff")


def plot_g5(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G5: Multi-scheduler scaling (conflict fraction & stale-waste fraction)."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    for arm in arms:
        a_rows = [r for r in rows if r["arm"] == arm]
        xs, cf_m, cf_lo, cf_hi = _group_mean_minmax(a_rows, "conflict_fraction")
        _, sw_m, sw_lo, sw_hi = _group_mean_minmax(a_rows, "stale_waste_fraction")
        ax1.plot(xs, cf_m, marker="o", ms=4, label=arm)
        ax1.fill_between(xs, cf_lo, cf_hi, alpha=0.15)
        ax2.plot(xs, sw_m, marker="s", ms=4, label=arm)
        ax2.fill_between(xs, sw_lo, sw_hi, alpha=0.15)

    ax1.set_ylabel("Mean conflict fraction")
    ax2.set_ylabel("Stale-state waste fraction")
    for ax in (ax1, ax2):
        ax.set_xlabel("Number of batch schedulers")
        ax.grid(True, linestyle=":", alpha=0.35)
        ax.legend(fontsize=8)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G5: Multi-Scheduler Scaling on Cluster B 4x ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g5_scaling")


def plot_g6(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G6: Policy & cost-model sensitivity grouped bars."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.0, 4.2))
    x = np.arange(len(arms))

    sw = [float(np.mean([float(r["stale_waste_fraction"]) for r in rows if r["arm"] == a])) for a in arms]
    ppt = [float(np.mean([float(r["placements_per_task"]) for r in rows if r["arm"] == a])) for a in arms]
    ws = [float(np.mean([float(r["wait_service_mean"]) for r in rows if r["arm"] == a])) for a in arms]
    rep = [float(np.mean([float(r["repairs_per_job"]) for r in rows if r["arm"] == a])) for a in arms]
    abt = [float(np.mean([float(r["aborts_per_job"]) for r in rows if r["arm"] == a])) for a in arms]

    ax1.bar(x, sw, width=0.55, color="#4C72B0")
    ax1.set_ylabel("Mean stale-waste fraction")
    ax1.set_title("Stale-state waste")

    ax2.bar(x, ppt, width=0.55, color="#55A868")
    ax2.set_ylabel("Placements per task")
    ax2.set_title("Assumption-free placement work")

    ax3.bar(x - 0.18, rep, width=0.35, label="repairs/job")
    ax3.bar(x + 0.18, abt, width=0.35, label="aborts/job")
    ax3.set_ylabel("Events per job")
    ax3.set_title("Policy counters")
    ax3.legend(fontsize=7)

    for ax in (ax1, ax2, ax3):
        ax.set_xticks(x)
        ax.set_xticklabels(arms, rotation=22, ha="right", fontsize=8)
        ax.grid(True, axis="y", linestyle=":", alpha=0.35)

    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G6: Reaction Policy & Cost Sensitivity ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g6_policies")


def plot_g7(run_dir: Path, out_dir: Path) -> list[Path]:
    """Plot G7_A1: Heatmap / grouped comparison over interval x fanout."""
    rows, cfg, manifest = _load_run_context(run_dir)
    if not rows:
        return []
    arms = list(dict.fromkeys(r["arm"] for r in rows))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.2))
    x = np.arange(len(arms))
    sw = [float(np.mean([float(r["stale_waste"]) for r in rows if r["arm"] == a])) for a in arms]
    cf = [float(np.mean([float(r["conflict_fraction"]) for r in rows if r["arm"] == a])) for a in arms]
    ax1.bar(x, sw, width=0.55, color="#4C72B0")
    ax1.set_ylabel("Stale-state waste [s]")
    ax2.bar(x, cf, width=0.55, color="#DD8452")
    ax2.set_ylabel("Mean conflict fraction")
    for ax in (ax1, ax2):
        ax.set_xticks(x)
        ax.set_xticklabels(arms, rotation=30, ha="right", fontsize=8)
        ax.grid(True, axis="y", linestyle=":", alpha=0.35)
    profile_name = cfg.get("profile", {}).get("name", "custom")
    n_seeds = len(manifest.get("seeds", []))
    fig.suptitle(f"G7_A1: Interval x Fanout Sensitivity ({profile_name}, seeds={n_seeds})")
    fig.tight_layout()
    return save_figure(fig, out_dir, "g7_sensitivity")
