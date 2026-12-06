"""Static HTML report generator (`omegaplus report <run_dir>`, PLAN §8 M3)."""

from __future__ import annotations

import csv
import html
import json
from pathlib import Path


def generate_html_report(run_dir: Path) -> Path:
    """Build `<run_dir>/report/index.html` linking saved PNG figures and summary metrics."""
    report_dir = run_dir / "report"
    report_dir.mkdir(parents=True, exist_ok=True)

    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    with (run_dir / "data" / "summary.csv").open("r", encoding="utf-8", newline="") as handle:
        summary_rows = list(csv.DictReader(handle))

    pngs = sorted((run_dir / "figures").glob("*.png"))
    fig_blocks = "\n".join(
        f'<div class="fig"><h3>{html.escape(p.stem)}</h3>'
        f'<img src="../figures/{html.escape(p.name)}" alt="{html.escape(p.name)}"/></div>'
        for p in pngs
    )
    if not fig_blocks:
        fig_blocks = "<p>No figures generated.</p>"

    desired_cols = (
        "cluster",
        "arm",
        "sweep_param",
        "sweep_value",
        "seed",
        "n_jobs",
        "n_schedulers",
        "wait_batch_mean",
        "wait_service_mean",
        "scheduler_busyness_median",
        "conflict_fraction",
        "stale_waste_fraction",
        "probe_t50_mean",
        "probe_t90_mean",
        "probe_t100_mean",
        "probe_delivery_failure_rate",
    )
    avail = set(summary_rows[0].keys()) if summary_rows else set()
    cols = [c for c in desired_cols if c in avail]

    header_html = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
    body_rows = []
    for row in summary_rows:
        cells = []
        for c in cols:
            raw = row.get(c, "")
            try:
                if c not in ("cluster", "arm", "sweep_param", "seed", "n_jobs"):
                    raw = f"{float(raw):.4f}"
            except ValueError:
                pass
            cells.append(f"<td>{html.escape(str(raw))}</td>")
        body_rows.append(f"<tr>{''.join(cells)}</tr>")
    table_html = f"<table><thead><tr>{header_html}</tr></thead><tbody>{''.join(body_rows)}</tbody></table>"

    doc = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8"/>
  <title>OmegaPlus Report — {html.escape(str(manifest.get("experiment_id", "")))}</title>
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 2rem; color: #222; }}
    table {{ border-collapse: collapse; width: 100%; margin-top: 1rem; font-size: 0.9rem; }}
    th, td {{ border: 1px solid #ccc; padding: 0.35rem 0.55rem; text-align: right; }}
    th {{ background: #f4f4f4; }}
    .meta {{ background: #f8f9fa; padding: 0.75rem 1rem; border-radius: 6px; }}
    .fig img {{ max-width: 100%; border: 1px solid #ddd; }}
  </style>
</head>
<body>
  <h1>OmegaPlus Run Report: {html.escape(str(manifest.get("experiment_id", "")))}</h1>
  <div class="meta">
    <strong>Run ID:</strong> {html.escape(str(manifest.get("run_id", "")))} |
    <strong>State:</strong> {html.escape(str(manifest.get("state", "")))} |
    <strong>Seeds:</strong> {html.escape(str(manifest.get("seeds", [])))} |
    <strong>Wall Time:</strong> {manifest.get("wall_seconds", 0.0):.2f} s |
    <strong>Sim/Wall:</strong> {manifest.get("sim_sec_per_wall_sec", 0.0):.1f}x
  </div>
  <h2>Figures</h2>
  {fig_blocks}
  <h2>Summary Table</h2>
  {table_html}
</body>
</html>
"""
    out_path = report_dir / "index.html"
    out_path.write_text(doc, encoding="utf-8")
    return out_path
