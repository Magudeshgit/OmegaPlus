"""Unit tests for RNGManager independent substreams (PLAN §7.0)."""

from __future__ import annotations

import numpy as np
import pytest

from omegaplus.core.rng import OP_TYPE_CODES, RNGManager, describe_rng_scheme
from omegaplus.core.types import OpType


def test_substream_reproducibility_and_isolation() -> None:
    """Identical coordinates reproduce identical draws; repair/gossip never shifts placement."""
    mgr_a = RNGManager(12345)
    mgr_b = RNGManager(12345)

    # Simulate gossip + repair drawing first in mgr_b, then check initial placement & workload.
    _ = mgr_b.stream(OpType.GOSSIP_SELECT, scheduler_id=0, attempt_no=1).integers(0, 10, size=50)
    _ = mgr_b.stream(OpType.PLACE_REPAIR, scheduler_id=0, job_id=7, attempt_no=1).random(50)

    wl_a = mgr_a.stream(OpType.WORKLOAD, sub_index=0).exponential(1.0, size=10)
    wl_b = mgr_b.stream(OpType.WORKLOAD, sub_index=0).exponential(1.0, size=10)
    assert np.array_equal(wl_a, wl_b)

    place_a = mgr_a.stream(OpType.PLACE_INITIAL, scheduler_id=0, job_id=7, attempt_no=1).integers(
        0, 1000, size=20
    )
    place_b = mgr_b.stream(OpType.PLACE_INITIAL, scheduler_id=0, job_id=7, attempt_no=1).integers(
        0, 1000, size=20
    )
    assert np.array_equal(place_a, place_b)


def test_distinct_coordinates_yield_distinct_streams() -> None:
    """Changing any single coordinate produces a different stream."""
    mgr = RNGManager(99)
    base = mgr.stream(OpType.PLACE_INITIAL, scheduler_id=1, job_id=5, attempt_no=1, sub_index=0)
    base_vals = base.random(8)

    variants = [
        mgr.stream(OpType.PLACE_RETRY, scheduler_id=1, job_id=5, attempt_no=1, sub_index=0),
        mgr.stream(OpType.PLACE_REPAIR, scheduler_id=1, job_id=5, attempt_no=1, sub_index=0),
        mgr.stream(OpType.PLACE_INITIAL, scheduler_id=2, job_id=5, attempt_no=1, sub_index=0),
        mgr.stream(OpType.PLACE_INITIAL, scheduler_id=1, job_id=6, attempt_no=1, sub_index=0),
        mgr.stream(OpType.PLACE_INITIAL, scheduler_id=1, job_id=5, attempt_no=2, sub_index=0),
        mgr.stream(OpType.PLACE_INITIAL, scheduler_id=1, job_id=5, attempt_no=1, sub_index=1),
    ]
    for gen in variants:
        assert not np.array_equal(base_vals, gen.random(8))


def test_string_scheduler_ids_and_scheme_description() -> None:
    """String scheduler IDs map deterministically; scheme metadata covers all 10 OpTypes."""
    mgr = RNGManager(7)
    s1 = mgr.entropy_tuple(OpType.GOSSIP_NEIGHBORS, scheduler_id="batch-0")
    s2 = mgr.entropy_tuple("gossip_neighbors", scheduler_id="batch-0")
    s3 = mgr.entropy_tuple(OpType.GOSSIP_NEIGHBORS, scheduler_id="batch-1")
    assert s1 == s2
    assert s1 != s3

    scheme = describe_rng_scheme()
    assert set(scheme["op_type_codes"].keys()) == {op.value for op in OpType}
    assert len(OP_TYPE_CODES) == 10


def test_rng_validation() -> None:
    """Invalid seeds or negative coordinates raise ValueError."""
    with pytest.raises(ValueError):
        RNGManager(-1)
    mgr = RNGManager(0)
    with pytest.raises(ValueError):
        mgr.stream(OpType.WORKLOAD, scheduler_id=-1)
    with pytest.raises(ValueError):
        mgr.stream(OpType.WORKLOAD, attempt_no=-1)
    with pytest.raises(ValueError):
        mgr.stream("not_a_valid_op")
