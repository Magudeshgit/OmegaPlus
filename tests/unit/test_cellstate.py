"""Unit tests for CellState, LocalView, and all four OCC mode combinations."""

from __future__ import annotations

import numpy as np
import pytest

from omegaplus.core.cellstate import CellState
from omegaplus.core.transaction import TentativeClaim
from omegaplus.core.types import ClaimStatus, ConflictMode, TxnMode


def test_canonical_conflict_example() -> None:
    """PLAN §2.3: M0 has 8 cores; A claims 6, B claims 5 on stale-free views -> A wins, B rejected."""
    cell = CellState(n_machines=1, cpus_per_machine=8.0, mem_per_machine=32.0)
    view_a = cell.snapshot(0.0)
    view_b = cell.snapshot(0.0)

    claim_a = TentativeClaim(task_idx=0, machine=0, cpu=6.0, mem=4.0, base_seq=int(view_a.seq[0]))
    claim_b = TentativeClaim(task_idx=0, machine=0, cpu=5.0, mem=4.0, base_seq=int(view_b.seq[0]))

    res_a = cell.apply_claims([claim_a], ConflictMode.FINE, TxnMode.INCREMENTAL, now=1.0)
    assert len(res_a.accepted) == 1
    assert len(res_a.rejected) == 0
    assert float(cell.free_cpu[0]) == 2.0
    assert int(cell.seq[0]) == 1
    assert res_a.change_notices[0].seq == 1
    assert res_a.change_notices[0].free_cpu == 2.0

    res_b = cell.apply_claims([claim_b], ConflictMode.FINE, TxnMode.INCREMENTAL, now=1.0)
    assert len(res_b.accepted) == 0
    assert len(res_b.rejected) == 1
    assert res_b.rejected[0].spurious_coarse is False
    assert float(cell.free_cpu[0]) == 2.0
    assert int(cell.seq[0]) == 1
    assert res_b.state_hints[0].seq == 1
    assert res_b.state_hints[0].free_cpu == 2.0


def test_four_occ_combinations_and_spurious_coarse() -> None:
    """Verify fine/coarse x incremental/gang semantics and same-txn multi-claim coarse."""
    # 1) Fine + Gang rolls back cleanly on partial conflict.
    cell = CellState(n_machines=2, cpus_per_machine=8.0, mem_per_machine=32.0)
    cell.apply_claims(
        [TentativeClaim(0, 1, 6.0, 4.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.5
    )
    seq_before = cell.seq.copy()
    free_before = cell.free_cpu.copy()
    cnt_before = cell.change_counter

    gang_claims = [TentativeClaim(0, 0, 4.0, 4.0, 0), TentativeClaim(1, 1, 4.0, 4.0, 0)]
    gang_res = cell.apply_claims(gang_claims, ConflictMode.FINE, TxnMode.GANG, now=1.0)
    assert len(gang_res.accepted) == 0
    assert len(gang_res.rejected) == 2
    assert len(gang_res.change_notices) == 0
    assert len(gang_res.state_hints) == 2
    assert np.array_equal(cell.seq, seq_before)
    assert np.array_equal(cell.free_cpu, free_before)
    assert cell.change_counter == cnt_before

    # 2) Coarse + Incremental: machine 0 changed (seq 0->1) yet still has 6 free cores -> spurious.
    cell2 = CellState(n_machines=2, cpus_per_machine=8.0, mem_per_machine=32.0)
    snap = cell2.snapshot(0.0)
    cell2.apply_claims(
        [TentativeClaim(0, 0, 2.0, 2.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.5
    )
    # Two claims on untouched machine 1 in same txn should both succeed in coarse mode.
    c_m0 = TentativeClaim(0, 0, 2.0, 2.0, int(snap.seq[0]))
    c_m1_a = TentativeClaim(1, 1, 2.0, 2.0, int(snap.seq[1]))
    c_m1_b = TentativeClaim(2, 1, 2.0, 2.0, int(snap.seq[1]))
    res_coarse = cell2.apply_claims(
        [c_m0, c_m1_a, c_m1_b],
        ConflictMode.COARSE,
        TxnMode.INCREMENTAL,
        now=1.0,
        txn_base=snap.seq,
    )
    assert [c.task_idx for c in res_coarse.accepted] == [1, 2]
    assert len(res_coarse.rejected) == 1
    assert res_coarse.rejected[0].claim.task_idx == 0
    assert res_coarse.rejected[0].spurious_coarse is True

    # 3) Coarse + Gang rolls back if any claim fails coarse check.
    cell3 = CellState(n_machines=2, cpus_per_machine=8.0, mem_per_machine=32.0)
    snap3 = cell3.snapshot(0.0)
    cell3.apply_claims(
        [TentativeClaim(0, 0, 1.0, 1.0, 0)], ConflictMode.FINE, TxnMode.INCREMENTAL, now=0.2
    )
    res_cg = cell3.apply_claims(
        [TentativeClaim(0, 1, 2.0, 2.0, 0), TentativeClaim(1, 0, 1.0, 1.0, 0)],
        ConflictMode.COARSE,
        TxnMode.GANG,
        now=0.5,
        txn_base=snap3.seq,
    )
    assert len(res_cg.accepted) == 0
    assert len(res_cg.rejected) == 2
    assert float(cell3.free_cpu[1]) == 8.0
    assert int(cell3.seq[1]) == 0


def test_local_view_isolation_and_release_monotone_seq() -> None:
    """LocalView is isolated from master CellState and applies monotone seq updates only."""
    cell = CellState(n_machines=2, cpus_per_machine=8.0, mem_per_machine=32.0)
    view = cell.snapshot(0.0)
    view.free_cpu[0] = 0.0
    assert float(cell.free_cpu[0]) == 8.0

    notice = cell.release(0, 0.0, 0.0, now=2.0)
    assert notice.seq == 1
    assert view.update_from_delta(0, 1, 8.0, 32.0, 2.0) is True
    assert view.update_from_delta(0, 1, 4.0, 16.0, 2.5) is False
    assert float(view.free_cpu[0]) == 8.0

    with pytest.raises(ValueError):
        cell.apply_claims(
            [TentativeClaim(0, 0, 1.0, 1.0, 0, status=ClaimStatus.REPLACED)],
            ConflictMode.FINE,
            TxnMode.INCREMENTAL,
            now=3.0,
        )
