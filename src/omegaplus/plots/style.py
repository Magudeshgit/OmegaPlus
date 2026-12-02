"""Paper-matched Matplotlib style constants and pure save helpers (PLAN §10.3)."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", str(Path(tempfile.gettempdir()) / "omegaplus_mpl"))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.figure import Figure  # noqa: E402

CLUSTER_COLORS: dict[str, str] = {
    "a": "#8B0000",  # dark red
    "b": "#1f77b4",  # blue
    "c": "#ff7f0e",  # orange
}

SLO_WAIT_SECONDS = 30.0


def cluster_color(cluster: str) -> str:
    """Return paper color for cluster A/B/C (fallback neutral grey)."""
    return CLUSTER_COLORS.get(cluster.strip().lower(), "#444444")


def save_figure(fig: Figure, out_dir: Path, stem: str) -> list[Path]:
    """Save figure as PNG (150 dpi) and PDF, closing figure cleanly."""
    out_dir.mkdir(parents=True, exist_ok=True)
    png_path = out_dir / f"{stem}.png"
    pdf_path = out_dir / f"{stem}.pdf"
    fig.savefig(png_path, dpi=150, bbox_inches="tight")
    fig.savefig(pdf_path, bbox_inches="tight")
    plt.close(fig)
    return [png_path, pdf_path]
