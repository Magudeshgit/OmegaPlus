"""Deterministic heapq discrete-event engine with class priority and per-source ordering."""

from __future__ import annotations

import heapq
import math
from typing import Any, Callable

from omegaplus.core.types import EventKind

EventHandler = Callable[[Any], None]
_GOSSIP_EVENT_KINDS = frozenset((int(EventKind.GOSSIP_DELIVER), int(EventKind.GOSSIP_SEND)))


class EventEngine:
    """Priority-queue discrete-event engine using lightweight tuple events.

    Heap ordering key (PLAN §7.0):
        `(time, priority, source_id, source_seq)`
    where `priority = int(EventKind)` and `source_seq` is strictly monotonic per
    `source_id`. Because no global insertion counter is used in the heap key,
    scheduling extra Gossip events cannot reorder same-time core events.
    """

    __slots__ = (
        "now",
        "events_processed",
        "cancelled_skipped",
        "_heap",
        "_source_counters",
        "_cancelled_tokens",
        "_next_token",
        "_record_trace",
        "_core_trace",
    )

    def __init__(self, *, record_trace: bool = False) -> None:
        self.now: float = 0.0
        self.events_processed: int = 0
        self.cancelled_skipped: int = 0
        self._heap: list[tuple[float, int, int, int, int, EventHandler, Any]] = []
        self._source_counters: dict[int, int] = {}
        self._cancelled_tokens: set[int] = set()
        self._next_token: int = 0
        self._record_trace: bool = record_trace
        self._core_trace: list[tuple[float, EventKind, int, Any]] = []

    @property
    def pending_count(self) -> int:
        """Number of queued (possibly cancelled) events currently in the heap."""
        return len(self._heap)

    @property
    def core_trace(self) -> list[tuple[float, EventKind, int, Any]]:
        """Recorded non-Gossip core event trace (populated iff `record_trace=True`)."""
        return list(self._core_trace)

    def allocate_token(self) -> int:
        """Return a fresh positive attempt token for lazy event cancellation."""
        self._next_token += 1
        return self._next_token

    def cancel_token(self, token: int) -> None:
        """Mark all future events carrying `token` as lazily cancelled."""
        if token <= 0:
            raise ValueError(f"Cancellation token must be positive, got {token}")
        self._cancelled_tokens.add(token)

    def schedule(
        self,
        delay: float,
        kind: EventKind,
        source_id: int,
        handler: EventHandler,
        payload: Any = None,
        *,
        token: int = 0,
    ) -> int:
        """Schedule an event at `self.now + delay`."""
        if not math.isfinite(delay) or delay < 0.0:
            raise ValueError(f"Event delay must be finite and >= 0, got {delay!r}")
        return self.schedule_at(
            self.now + float(delay),
            kind,
            source_id,
            handler,
            payload,
            token=token,
        )

    def schedule_at(
        self,
        event_time: float,
        kind: EventKind,
        source_id: int,
        handler: EventHandler,
        payload: Any = None,
        *,
        token: int = 0,
    ) -> int:
        """Schedule an event at absolute virtual timestamp `event_time`."""
        if not math.isfinite(event_time):
            raise ValueError(f"Event time must be finite, got {event_time!r}")
        t = float(event_time)
        if t < self.now:
            raise ValueError(
                f"Cannot schedule event in the past: event_time={t} < now={self.now}"
            )
        seq = self._source_counters.get(source_id, 0) + 1
        self._source_counters[source_id] = seq
        heapq.heappush(
            self._heap,
            (t, int(kind), source_id, seq, token, handler, payload),
        )
        return seq

    def step(self) -> bool:
        """Pop and execute the next non-cancelled event. Returns False when empty."""
        while self._heap:
            event_time, priority, source_id, _seq, token, handler, payload = heapq.heappop(
                self._heap
            )
            if token and token in self._cancelled_tokens:
                self.cancelled_skipped += 1
                continue
            self.now = event_time
            if self._record_trace and priority not in _GOSSIP_EVENT_KINDS:
                self._core_trace.append((event_time, EventKind(priority), source_id, payload))
            self.events_processed += 1
            handler(payload)
            return True
        return False

    def run(
        self,
        until: float | None = None,
        max_events: int | None = None,
    ) -> int:
        """Run queued events up to `until` virtual seconds and/or `max_events`.

        Leaves any events scheduled strictly after `until` untouched in the heap.
        Returns the number of non-cancelled events executed during this call.
        """
        if until is not None and (not math.isfinite(until) or until < self.now):
            raise ValueError(f"Invalid horizon until={until!r} at now={self.now}")
        if max_events is not None and max_events < 0:
            raise ValueError(f"max_events must be >= 0, got {max_events}")

        executed = 0
        heap = self._heap
        cancelled = self._cancelled_tokens
        record_trace = self._record_trace
        trace = self._core_trace

        while heap:
            if max_events is not None and executed >= max_events:
                break
            if until is not None and heap[0][0] > until:
                break
            event_time, priority, source_id, _seq, token, handler, payload = heapq.heappop(heap)
            if token and token in cancelled:
                self.cancelled_skipped += 1
                continue
            self.now = event_time
            if record_trace and priority not in _GOSSIP_EVENT_KINDS:
                trace.append((event_time, EventKind(priority), source_id, payload))
            self.events_processed += 1
            executed += 1
            handler(payload)

        return executed
