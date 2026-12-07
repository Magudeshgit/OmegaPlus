# Amendment A1 Run Commands (Windows PowerShell)

Run all commands from `d:\MG\Coding\Omega Plus\omegaplus`. Commands are ordered strictly by dependency (**Stage A → Stage B → Gate 4 Hard Stop → Stage C–E**). Wall-time estimates assume ~100–160 s effective per 4-worker batch at `--jobs 4` (except lightweight CPU/probe tasks).

---

## Stage A — WP0 Diagnostics (Tiny Smoke)

The full Stage A diagnostic outputs are already recorded in `docs/DIAG_A1.md` (2026-12-06). These copy-paste commands only smoke-test the scripts at tiny scale; `--tiny` keeps each under 30 seconds. Do not rerun the full diagnostics as part of this smoke step.

| Step | Command | Est. Wall Time | Output Location | File(s) to Send Back |
|---|---|---|---|---|
| A1 (Topo smoke) | `.venv\Scripts\python.exe scripts\diag\diag_topology.py --tiny` | <1 s | Appends tiny output to `docs\DIAG_A1.md` | `docs\DIAG_A1.md` |
| A2 (Probe vs Delta smoke) | `.venv\Scripts\python.exe scripts\diag\diag_probe_vs_delta.py --tiny` | <5 s | Appends tiny output to `docs\DIAG_A1.md` | `docs\DIAG_A1.md` |
| A3 (Service Wait smoke) | `.venv\Scripts\python.exe scripts\diag\diag_service_wait.py --tiny` | <5 s | Appends tiny output to `docs\DIAG_A1.md` | `docs\DIAG_A1.md` |

Copy-paste Stage A:
```powershell
cd "d:\MG\Coding\Omega Plus\omegaplus"
.venv\Scripts\python.exe scripts\diag\diag_topology.py --tiny
.venv\Scripts\python.exe scripts\diag\diag_probe_vs_delta.py --tiny
.venv\Scripts\python.exe scripts\diag\diag_service_wait.py --tiny
```

---

## Stage B — Equivalence Controls & Decisive Gate 4 Test (**STOP After Stage B**)

| Step | Points Run Fresh | Command | Est. Wall Time | Output Folder | File(s) to Send Back |
|---|---|---|---|---|---|
| B1 (`G0`) | 12 (4 arms × 3 seeds) | `.venv\Scripts\python.exe -m omegaplus exp run G0 --profile demo --jobs 4` | ~5–8 min (3 waves × 100–160 s) | `results\G0\<timestamp>\` | `slice_g0.csv`, `manifest.json` |
| B2 (`G0b`) | 6 (2 arms × 3 seeds) | `.venv\Scripts\python.exe -m omegaplus exp run G0b --profile demo --jobs 4` | ~2–4 min | `results\G0b\<timestamp>\` | `slice_g0b.csv` |
| B3 (`G6_A1`) | 13 (4 slot α arms × 3 seeds + 1 canary) | `.venv\Scripts\python.exe -m omegaplus exp run G6_A1 --profile demo --jobs 4 --set reuse_from=results\G6\20261204_143834` | ~6–11 min (4 waves × 100–160 s) | `results\G6_A1\<timestamp>\` | `slice_g6_a1.csv`, `manifest.json` |
| B4 (`G6_A1_cap`) | 9 (`omegaplus_slot_a1` cap ∈ `{0,16,32}` × 3 seeds; reuses cap=8 & baseline) | `.venv\Scripts\python.exe -m omegaplus exp run G6_A1_cap --profile demo --jobs 4 --set reuse_from=results\G6_A1\<g6_a1_ts>` | ~4–7 min (3 waves × 100–160 s) | `results\G6_A1_cap\<timestamp>\` | `slice_g6_a1_cap.csv`, `manifest.json` |

Extract compact slices after Stage B (replace `<timestamp>` / `<g6_a1_ts>` with each created folder name):
```powershell
cd "d:\MG\Coding\Omega Plus\omegaplus"
.venv\Scripts\python.exe -m omegaplus exp run G0 --profile demo --jobs 4
.venv\Scripts\python.exe -m omegaplus exp run G0b --profile demo --jobs 4
.venv\Scripts\python.exe -m omegaplus exp run G6_A1 --profile demo --jobs 4 --set reuse_from=results\G6\20261204_143834
.venv\Scripts\python.exe -m omegaplus exp run G6_A1_cap --profile demo --jobs 4 --set reuse_from=results\G6_A1\<g6_a1_ts>

.venv\Scripts\python.exe scripts\extract_slice.py results\G0\<timestamp> --out results\G0\<timestamp>\slice_g0.csv
.venv\Scripts\python.exe scripts\extract_slice.py results\G0b\<timestamp> --out results\G0b\<timestamp>\slice_g0b.csv
.venv\Scripts\python.exe scripts\extract_slice.py results\G6_A1\<g6_a1_ts> --out results\G6_A1\<g6_a1_ts>\slice_g6_a1.csv
.venv\Scripts\python.exe scripts\extract_slice.py results\G6_A1_cap\<timestamp> --out results\G6_A1_cap\<timestamp>\slice_g6_a1_cap.csv
```

> **HARD STOP — GATE 4:** Send `docs\DIAG_A1.md`, `slice_g0.csv`, `slice_g0b.csv`, `slice_g6_a1.csv`, `slice_g6_a1_cap.csv`, and `manifest.json` before running Stages C–E.

---

## Stage C — Headline Sweep (After Gate 4 Approval)

| Step | Points Run Fresh | Command | Est. Wall Time | Output Folder | File(s) to Send Back |
|---|---|---|---|---|---|
| C1 (`G1_A1`) | 12 (`omegaplus` × 4 points × 3 seeds; `omega` reused) | `.venv\Scripts\python.exe -m omegaplus exp run G1_A1 --profile demo --jobs 4 --set reuse_from=results\G1\20261203_111035` | ~5–8 min (3 waves × 100–160 s) | `results\G1_A1\<timestamp>\` | `slice_g1_a1.csv`, `manifest.json` |

Extract slice:
```powershell
.venv\Scripts\python.exe scripts\extract_slice.py results\G1_A1\<timestamp> --out results\G1_A1\<timestamp>\slice_g1_a1.csv
```

---

## Stage D — Topology-Dependent Sweeps (After Gate 4 Approval)

| Step | Points Run Fresh | Command | Est. Wall Time | Output Folder | File(s) to Send Back |
|---|---|---|---|---|---|
| D1 (`G3`) | 156 probe pts (13 arms × 4 sizes × 3 seeds) | `.venv\Scripts\python.exe -m omegaplus exp run G3 --profile demo --jobs 4` | ~30–60 s (probe-only) | `results\G3\<timestamp>\` | `results\G3\<timestamp>\data\summary.csv` |
| D2 (`G4_A1`) | 36 (3 arms × 4 sizes × 3 seeds) | `.venv\Scripts\python.exe -m omegaplus exp run G4_A1 --profile demo --jobs 4` | ~15–24 min (9 waves × 100–160 s) | `results\G4_A1\<timestamp>\` | `slice_g4_a1.csv`, `manifest.json` |
| D3 (`G5_A1`) | 18 (`omegaplus` × 6 counts × 3 seeds; `omega` reused) | `.venv\Scripts\python.exe -m omegaplus exp run G5_A1 --profile demo --jobs 4 --set reuse_from=results\G5\20261203_065912` | ~8–13 min (5 waves × 100–160 s) | `results\G5_A1\<timestamp>\` | `slice_g5_a1.csv`, `manifest.json` |

Extract slices:
```powershell
.venv\Scripts\python.exe scripts\extract_slice.py results\G4_A1\<timestamp> --out results\G4_A1\<timestamp>\slice_g4_a1.csv
.venv\Scripts\python.exe scripts\extract_slice.py results\G5_A1\<timestamp> --out results\G5_A1\<timestamp>\slice_g5_a1.csv
```

---

## Stage E — Optional Parameter Sensitivity (If Needed)

| Step | Points Run Fresh | Command | Est. Wall Time | Output Folder | File(s) to Send Back |
|---|---|---|---|---|---|
| E1 (`G7_A1`) | 27 (9 arms × 3 seeds) | `.venv\Scripts\python.exe -m omegaplus exp run G7_A1 --profile demo --jobs 4` | ~12–19 min (7 waves × 100–160 s) | `results\G7_A1\<timestamp>\` | `slice_g7_a1.csv`, `manifest.json` |

Extract slice:
```powershell
.venv\Scripts\python.exe scripts\extract_slice.py results\G7_A1\<timestamp> --out results\G7_A1\<timestamp>\slice_g7_a1.csv
```
