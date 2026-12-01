"""Property-based tests (Hypothesis) for CellState OCC invariants."""

from __future__ import annotations

import numpy as np
from hypothesis import given, settings
from hypothesis import strategies as st

from omegaplus.core.cellstate import CellState
from omegaplus.core.transaction import TentativeClaim
from omegaplus.core.types import ConflictMode, TxnMode


@st.composite
def occ_scenario(draw: st.DrawFn) -> tuple[int, float, float, list[int], list[tuple[int, float, float, int]]]:
    n_machines = draw(st.integers(min_value=1, max_value=6))
    cap_cpu = draw(st.floats(min_value=2.0, max_value=32.0, allow_nan=False, allow_infinity=False))
    cap_mem = draw(st.floats(min_value=2.0, max_value=64.0, allow_nan=False, allow_infinity=False))
    # Simulate prior seq advances on some machines.
    prior_bumps = draw(st.lists(st.integers(min_value=0, max_value=2), min_size=n_machines, max_size=n_machines))
    n_claims = draw(st.integers(min_value=1, max_value=12))
    claims = []
    for idx in range(n_claims):
        m = draw(st.integers(min_value=0, max_value=n_machines - 1))
        cpu = draw(st.floats(min_value=0.0, max_value=cap_cpu * 1.25, allow_nan=False, allow_infinity=False))
        mem = draw(st.floats(min_value=0.0, max_value=cap_mem * 1.25, allow_nan=False, allow_infinity=False))
        base_seq = draw(st.integers(min_value=0, max_value=2))
        claims.append((m, cpu, mem, base_seq))
    return n_machines, cap_cpu, cap_mem, prior_bumps, claims


@settings(max_examples=100)
@given(
    scenario=occ_scenario(),
    conflict_mode=st.sampled_from([ConflictMode.FINE, ConflictMode.COARSE]),
    txn_mode=st.sampled_from([TxnMode.INCREMENTAL, TxnMode.GANG]),
)
def test_occ_invariants_across_all_modes(
    scenario: tuple[int, float, float, list[int], list[tuple[int, float, float, int]]],
    conflict_mode: ConflictMode,
    txn_mode: TxnMode,
) -> None:
    """Random claim sets never over-commit and respect incremental/gang/coarse semantics."""
    n_machines, cap_cpu, cap_mem, prior_bumps, raw_claims = scenario
    cell = CellState(n_machines, cpus_per_machine=cap_cpu, mem_per_machine=cap_mem, debug=True)
    for m, bumps in enumerate(prior_bumps):
        for _ in range(bumps):
            cell.release(m, 0.0, 0.0, now=0.1)

    pre_cpu = cell.free_cpu.copy()
    pre_mem = cell.free_mem.copy()
    pre_seq = cell.seq.copy()
    pre_counter = cell.change_counter

    claims = [
        TentativeClaim(task_idx=i, machine=m, cpu=cpu, mem=mem, base_seq=bseq)
        for i, (m, cpu, mem, bseq) in enumerate(raw_claims)
    ]

    # Compute ground-truth per-claim acceptance in isolation.
    sim_cpu = pre_cpu.copy()
    sim_mem = pre_mem.copy()
    expected_ok: list[bool] = []
    for c in claims:
        m = c.machine
        cap_ok = bool(sim_cpu[m] >= c.cpu and sim_mem[m] >= c.mem)
        seq_ok = (conflict_mode is ConflictMode.FINE) or (int(pre_seq[m]) == c.base_seq)
        ok = cap_ok and seq_ok
        expected_ok.append(ok)
        if ok:
            sim_cpu[m] -= c.cpu
            sim_mem[m] -= c.mem

    res = cell.apply_claims(claims, conflict_mode, txn_mode, now=1.0)
    cell.assert_invariants()

    if txn_mode is TxnMode.INCREMENTAL:
        assert len(res.accepted) == sum(expected_ok)
        assert len(res.rejected) == len(claims) - sum(expected_ok)
        assert np.allclose(cell.free_cpu, sim_cpu)
        assert np.allclose(cell.free_mem, sim_mem)
    else:
        if all(expected_ok):
            assert len(res.accepted) == len(claims)
            assert len(res.rejected) == 0
            assert np.allclose(cell.free_cpu, sim_cpu)
            assert np.allclose(cell.free_mem, sim_mem)
        else:
            assert len(res.accepted) == 0
            assert len(res.rejected) == len(claims)
            assert np.array_equal(cell.free_cpu, pre_cpu)
            assert np.array_equal(cell.free_mem, pre_mem)
            assert np.array_equal(cell.seq, pre_seq)
            assert cell.change_counter == pre_counter

    if conflict_mode is ConflictMode.COARSE and txn_mode is TxnMode.INCREMENTAL:
        for rej in res.rejected:
            m = rej.claim.machine
            if int(pre_seq[m]) != rej.claim.base_seq:
                assert rej.claim not in res.accepted
