"""Regression and smoke tests for Table G experiments (G0, G0b, G1–G6)."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from omegaplus.api import list_experiments, plot_run, run_experiment
from omegaplus.experiments.registry import ProfileConfig, get_experiment_config


def _tiny_profile() -> ProfileConfig:
    return ProfileConfig(
        name="tiny",
        machines=80,
        warmup_seconds=20.0,
        measured_seconds=40.0,
        bucket_seconds=20.0,
        seeds=1,
        sweep_points=1,
    )


def _read_summary(path: str | Path) -> list[dict[str, str]]:
    with Path(path).open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def test_table_g_experiments_registered() -> None:
    ids = {e.id for e in list_experiments()}
    for gid in ("G0", "G0b", "G1", "G2", "G3", "G4", "G5", "G6", "G6_A1", "G6_A1_cap", "G1_A1", "G4_A1", "G5_A1", "G7_A1"):
        assert gid in ids


def test_g0_equivalence_and_plot(tmp_path: Path) -> None:
    cfg = get_experiment_config("G0", _tiny_profile())
    cfg = cfg.model_copy(update={"out_dir": str(tmp_path), "seeds": 1, "n_jobs": 1})
    res = run_experiment(cfg)
    assert res.state == "completed"
    rows = {r["arm"]: r for r in _read_summary(res.summary_csv)}
    assert set(rows) == {"omega", "omegaplus_fanout0", "omegaplus_loss1", "omegaplus_slot_fanout0"}
    base_hash = rows["omega"]["core_trace_hash"]
    assert len(base_hash) == 16
    for arm in ("omegaplus_fanout0", "omegaplus_loss1", "omegaplus_slot_fanout0"):
        assert rows[arm]["core_trace_hash"] == base_hash
        assert rows[arm]["invariant_work_identity_ok"] == "True"
        assert rows[arm]["invariant_no_overcommit_ok"] == "True"
        assert float(rows[arm]["total_work"]) == pytest.approx(float(rows["omega"]["total_work"]))
        assert float(rows[arm]["conflict_fraction"]) == pytest.approx(float(rows["omega"]["conflict_fraction"]))
        assert float(rows[arm]["stale_waste_fraction"]) == pytest.approx(
            float(rows["omega"]["stale_waste_fraction"])
        )
    figs = plot_run(res.run_dir)
    assert any(p.suffix == ".png" for p in figs) and any(p.suffix == ".pdf" for p in figs)


def test_g0b_strict_zero_waste_and_low_contention(tmp_path: Path) -> None:
    cfg = get_experiment_config("G0b", _tiny_profile())
    cfg = cfg.model_copy(update={"out_dir": str(tmp_path), "seeds": 1, "n_jobs": 1})
    res = run_experiment(cfg)
    rows = {r["arm"]: r for r in _read_summary(res.summary_csv)}
    assert float(rows["strict_single"]["work_conflict"]) == 0.0
    assert float(rows["strict_single"]["work_reaction"]) == 0.0
    assert float(rows["strict_single"]["stale_waste_fraction"]) == 0.0
    assert "low_contention_omega" in rows
    figs = plot_run(res.run_dir)
    assert len(figs) == 2


def test_g2_staleness_cdfs_and_gossip_samples(tmp_path: Path) -> None:
    cfg = get_experiment_config("G2", _tiny_profile())
    cfg = cfg.model_copy(
        update={
            "out_dir": str(tmp_path),
            "seeds": 1,
            "n_jobs": 1,
            "sweep_values": [1.0],
        }
    )
    res = run_experiment(cfg)
    rows = _read_summary(res.summary_csv)
    assert len(rows) == 3
    for r in rows:
        payload = json.loads(r["staleness_cdfs_json"])
        assert len(payload["q_grid"]) == 101
        assert len(payload["view_lag"]) == 101
    samples_path = Path(res.run_dir) / "data" / "gossip_samples.csv"
    assert samples_path.is_file()
    figs = plot_run(res.run_dir)
    assert len(figs) == 2


def test_g3_probe_dissemination_and_loss(tmp_path: Path) -> None:
    cfg = get_experiment_config("G3", _tiny_profile())
    cfg = cfg.model_copy(
        update={
            "out_dir": str(tmp_path),
            "seeds": 1,
            "n_jobs": 1,
            "sweep_values": [10.0],
            "probe_trials": 30,
        }
    )
    res = run_experiment(cfg)
    rows = {r["arm"]: r for r in _read_summary(res.summary_csv)}
    assert float(rows["rr_k3_f3"]["probe_delivery_failure_rate"]) <= float(
        rows["rr_k3_f2"]["probe_delivery_failure_rate"]
    )
    assert float(rows["rr_k3_f2_loss30"]["probe_delivery_failure_rate"]) > float(
        rows["rr_k3_f2"]["probe_delivery_failure_rate"]
    )
    payload = json.loads(rows["rr_k3_f2"]["probe_cdfs_json"])
    assert len(payload["t_grid"]) == len(payload["reached_curve"])
    figs = plot_run(res.run_dir)
    assert len(figs) == 2


@pytest.mark.parametrize(
    "exp_id,sweep_vals",
    [
        ("G1", [0.1, 1.0]),
        ("G4", [5.0]),
        ("G5", [2.0]),
        ("G6", [1.0]),
        ("G1_A1", [0.1]),
        ("G4_A1", [5.0]),
        ("G5_A1", [2.0]),
        ("G7_A1", [0.1]),
    ],
)
def test_g1_g4_g5_g6_smoke(tmp_path: Path, exp_id: str, sweep_vals: list[float]) -> None:
    cfg = get_experiment_config(exp_id, _tiny_profile())
    cfg = cfg.model_copy(
        update={
            "out_dir": str(tmp_path),
            "seeds": 1,
            "n_jobs": 1,
            "sweep_values": sweep_vals,
        }
    )
    res = run_experiment(cfg)
    assert res.state == "completed"
    figs = plot_run(res.run_dir)
    assert any(p.suffix == ".png" for p in figs)
    assert any(p.suffix == ".pdf" for p in figs)


def test_g6_a1_reuse_from_and_extract_slice(tmp_path: Path) -> None:
    """Verify --set reuse_from merges earlier rows, flags manifest.json, and runs canary."""
    import sys

    prof = _tiny_profile()
    g6_cfg = get_experiment_config("G6", prof).model_copy(
        update={"out_dir": str(tmp_path), "seeds": 1, "base_seed": 42, "sweep_values": [0.1]}
    )
    g6_res = run_experiment(g6_cfg)

    a1_cfg = get_experiment_config("G6_A1", prof).model_copy(
        update={"out_dir": str(tmp_path), "seeds": 1, "base_seed": 42, "reuse_from": g6_res.run_dir}
    )
    a1_res = run_experiment(a1_cfg)
    rows = _read_summary(a1_res.summary_csv)
    arms_reused = {r["arm"]: r["reused"] for r in rows}
    assert arms_reused["omega_canary"] == "False"
    assert arms_reused["omegaplus_slot_a1"] == "False"
    assert arms_reused["omega"] == "True"
    assert arms_reused["repair_alpha1"] == "True"
    manifest = json.loads(Path(a1_res.manifest_json).read_text(encoding="utf-8"))
    assert manifest["reuse_from"] == g6_res.run_dir
    assert "omega" in manifest["reused_arms"]

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
    from extract_slice import extract_slice

    slice_csv = tmp_path / "g6_a1_slice.csv"
    n_rows = extract_slice(Path(a1_res.run_dir), slice_csv)
    assert n_rows == len(rows)
    assert slice_csv.is_file()
    with slice_csv.open("r", encoding="utf-8", newline="") as handle:
        slice_rows = list(csv.DictReader(handle))
    for col_name in (
        "cap_hits_repairs",
        "cap_hits_extension",
        "repairs_per_attempt_p50",
        "repairs_per_attempt_p90",
        "repairs_per_attempt_p99",
        "effective_ttl",
    ):
        assert col_name in slice_rows[0]

    # Verify G6_A1_cap reuses baseline + cap=8 rows from G6_A1.
    cap_cfg = get_experiment_config("G6_A1_cap", prof).model_copy(
        update={"out_dir": str(tmp_path), "seeds": 1, "base_seed": 42, "reuse_from": a1_res.run_dir}
    )
    cap_res = run_experiment(cap_cfg)
    cap_rows = _read_summary(cap_res.summary_csv)
    cap_arms = {r["arm"]: r["reused"] for r in cap_rows}
    assert cap_arms["omega"] == "True"
    assert cap_arms["omegaplus_slot_a1"] == "True"
    assert cap_arms["omegaplus_slot_a1_cap16"] == "False"
    assert cap_arms["omegaplus_slot_a1_cap32"] == "False"
    assert cap_arms["omegaplus_slot_a1_cap0"] == "False"
    cap_manifest = json.loads(Path(cap_res.manifest_json).read_text(encoding="utf-8"))
    assert "effective_ttl" in cap_manifest
