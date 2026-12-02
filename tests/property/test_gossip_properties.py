"""Hypothesis property tests for LocalView apply rule (monotone seq & idempotence)."""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st

from omegaplus.core.cellstate import CellState


@settings(max_examples=100)
@given(
    updates=st.lists(
        st.tuples(
            st.integers(min_value=0, max_value=3),
            st.integers(min_value=0, max_value=10),
            st.floats(min_value=0.0, max_value=16.0, allow_nan=False, allow_infinity=False),
            st.floats(min_value=0.0, max_value=64.0, allow_nan=False, allow_infinity=False),
            st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False),
        ),
        min_size=1,
        max_size=30,
    )
)
def test_local_view_monotone_seq_and_idempotence(
    updates: list[tuple[int, int, float, float, float]],
) -> None:
    """Older/duplicate deltas are ignored; applied deltas advance seq monotonically."""
    cell = CellState(n_machines=4, cpus_per_machine=16.0, mem_per_machine=64.0)
    view = cell.snapshot(0.0)

    for m, seq, cpu, mem, t in updates:
        prev_seq = int(view.seq[m])
        prev_cpu = float(view.free_cpu[m])
        applied = view.update_from_delta(m, seq, cpu, mem, t)
        if seq > prev_seq:
            assert applied is True
            assert int(view.seq[m]) == seq
            assert float(view.free_cpu[m]) == cpu
            # Applying the exact same delta a second time is idempotent (ignored).
            assert view.update_from_delta(m, seq, cpu, mem, t) is False
        else:
            assert applied is False
            assert int(view.seq[m]) == prev_seq
            assert float(view.free_cpu[m]) == prev_cpu
