"""Unit tests for EventEngine deterministic ordering, cancellation, and bounds."""

from __future__ import annotations

import math
import pytest

from omegaplus.core.engine import EventEngine
from omegaplus.core.types import EventKind


def test_same_time_event_class_priority_order() -> None:
    """Same-time events execute strictly in PLAN §7.0 class priority order."""
    engine = EventEngine()
    observed: list[EventKind] = []

    reverse_kinds = [
        EventKind.METRICS_BUCKET,
        EventKind.SYNC_PERIODIC,
        EventKind.GOSSIP_SEND,
        EventKind.JOB_ARRIVAL,
        EventKind.GOSSIP_DELIVER,
        EventKind.COMMIT,
        EventKind.TASK_END,
    ]
    for kind in reverse_kinds:
        engine.schedule_at(
            5.0,
            kind,
            source_id=1,
            handler=lambda k: observed.append(k),
            payload=kind,
        )

    executed = engine.run()
    assert executed == len(reverse_kinds)
    assert observed == [
        EventKind.TASK_END,
        EventKind.COMMIT,
        EventKind.GOSSIP_DELIVER,
        EventKind.JOB_ARRIVAL,
        EventKind.GOSSIP_SEND,
        EventKind.SYNC_PERIODIC,
        EventKind.METRICS_BUCKET,
    ]


def test_extra_gossip_events_never_reorder_core_events() -> None:
    """Inserting Gossip events between core events yields an identical core_trace."""

    def _run_case(*, with_gossip: bool) -> list[tuple[float, EventKind, int, object]]:
        engine = EventEngine(record_trace=True)
        gossip_hits: list[str] = []

        if with_gossip:
            engine.schedule_at(
                10.0, EventKind.GOSSIP_SEND, 2, lambda p: gossip_hits.append(p), "gs1"
            )
            engine.schedule_at(
                10.0, EventKind.GOSSIP_DELIVER, 1, lambda p: gossip_hits.append(p), "gd1"
            )

        engine.schedule_at(10.0, EventKind.COMMIT, 2, lambda _: None, "c_src2_a")

        if with_gossip:
            engine.schedule_at(
                10.0, EventKind.GOSSIP_SEND, 1, lambda p: gossip_hits.append(p), "gs2"
            )

        engine.schedule_at(10.0, EventKind.COMMIT, 1, lambda _: None, "c_src1_a")
        engine.schedule_at(10.0, EventKind.COMMIT, 2, lambda _: None, "c_src2_b")
        engine.schedule_at(10.0, EventKind.TASK_END, 2, lambda _: None, "te_src2")
        engine.schedule_at(10.0, EventKind.TASK_END, 1, lambda _: None, "te_src1")

        if with_gossip:
            engine.schedule_at(
                10.0, EventKind.GOSSIP_DELIVER, 2, lambda p: gossip_hits.append(p), "gd2"
            )

        engine.run()
        if with_gossip:
            assert len(gossip_hits) == 4
        return engine.core_trace

    trace_no_gossip = _run_case(with_gossip=False)
    trace_with_gossip = _run_case(with_gossip=True)
    assert trace_no_gossip == trace_with_gossip
    assert [row[3] for row in trace_no_gossip] == [
        "te_src1",
        "te_src2",
        "c_src1_a",
        "c_src2_a",
        "c_src2_b",
    ]


def test_lazy_token_cancellation() -> None:
    """Cancelled attempt tokens skip pending callbacks without touching active ones."""
    engine = EventEngine()
    fired: list[str] = []

    tok1 = engine.allocate_token()
    tok2 = engine.allocate_token()
    engine.schedule(2.0, EventKind.COMMIT, 1, lambda p: fired.append(p), "cancelled", token=tok1)
    engine.schedule(3.0, EventKind.COMMIT, 1, lambda p: fired.append(p), "active", token=tok2)
    engine.cancel_token(tok1)

    executed = engine.run()
    assert executed == 1
    assert engine.cancelled_skipped == 1
    assert fired == ["active"]


def test_run_until_leaves_post_horizon_events_pending() -> None:
    """`run(until=T)` executes events at t <= T and preserves events with t > T."""
    engine = EventEngine()
    ran: list[float] = []

    engine.schedule_at(5.0, EventKind.JOB_ARRIVAL, 0, lambda t: ran.append(t), 5.0)
    engine.schedule_at(10.0, EventKind.COMMIT, 1, lambda t: ran.append(t), 10.0)
    engine.schedule_at(10.5, EventKind.TASK_END, 0, lambda t: ran.append(t), 10.5)

    executed = engine.run(until=10.0)
    assert executed == 2
    assert ran == [5.0, 10.0]
    assert engine.now == 10.0
    assert engine.pending_count == 1

    assert engine.step() is True
    assert ran == [5.0, 10.0, 10.5]
    assert engine.step() is False


def test_invalid_inputs_rejected() -> None:
    """Negative delays, past timestamps, non-finite times, and bad tokens raise ValueError."""
    engine = EventEngine()
    engine.schedule_at(4.0, EventKind.JOB_ARRIVAL, 0, lambda _: None)
    engine.run()
    assert engine.now == 4.0

    with pytest.raises(ValueError):
        engine.schedule(-0.1, EventKind.COMMIT, 1, lambda _: None)
    with pytest.raises(ValueError):
        engine.schedule(math.nan, EventKind.COMMIT, 1, lambda _: None)
    with pytest.raises(ValueError):
        engine.schedule_at(3.9, EventKind.COMMIT, 1, lambda _: None)
    with pytest.raises(ValueError):
        engine.cancel_token(0)
