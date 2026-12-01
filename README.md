# OmegaPlus Simulator

Discrete-event simulator in Python (≥ 3.11) for evaluating Omega shared-state cluster scheduling (Phase 1) and Gossip-assisted early reaction (`OmegaPlus`, Phase 2).

## Status
Currently at **Milestone M0** (scaffolding, reference analysis, event engine, RNG substreams, and `omegaplus bench` micro-benchmark).

## Quick Start (M0)
```powershell
python -m venv .venv
.venv\Scripts\pip install -e ".[dev]"
omegaplus bench
pytest
```

## Attribution & References
Implemented independently in Python using semantics referenced from:
- Malte Schwarzkopf, Andy Konwinski, Michael Abd-El-Malek, and John Wilkes. *Omega: flexible, scalable schedulers for large compute clusters.* EuroSys 2013 (`../reference/omega_paper.pdf`).
- Google/UC Berkeley `cluster-scheduler-simulator` (`../reference/cluster-scheduler-simulator/`).
