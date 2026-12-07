"""Best-effort Gossip dissemination protocol, probes, and lifecycle sampling (PLAN §7.6, §9.3)."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

from omegaplus.core.cellstate import ChangeNotice, StateHint
from omegaplus.core.engine import EventEngine
from omegaplus.core.rng import RNGManager
from omegaplus.core.types import EventKind, GossipContent, OpType
from omegaplus.gossip.messages import Delta, GossipConfig, GossipMessage, GossipOutbox, Probe
from omegaplus.gossip.network import GossipNetwork
from omegaplus.gossip.topology import build_topology, topology_diameter

logger = logging.getLogger("omegaplus")

if TYPE_CHECKING:
    pass


class GossipReceiver(Protocol):
    """Scheduler-side callback interface for Gossip delta delivery."""

    scheduler_id: int

    def on_gossip_deltas(self, deltas: tuple[Delta, ...], now: float) -> int: ...


@dataclass(slots=True)
class DeltaLifecycleSample:
    """Lifecycle timestamps for one sampled ChangeNotice (PLAN §9.3)."""

    sample_id: int
    machine: int
    seq: int
    t_change: float
    t_enqueue: float | None = None
    t_first_send: float | None = None
    deliveries: list[tuple[int, float, bool]] = field(default_factory=list)
    commit_count_baseline: int = 0


class GossipProtocol:
    """Manages scheduler outboxes, peer forwarding, probes, and overhead metrics."""

    def __init__(
        self,
        *,
        config: GossipConfig,
        engine: EventEngine,
        rng_mgr: RNGManager,
        n_schedulers: int,
        collect_lifecycle_samples: bool = False,
    ) -> None:
        self.config = config
        self.engine = engine
        self.rng_mgr = rng_mgr
        self.n_schedulers = n_schedulers
        self.collect_lifecycle_samples = collect_lifecycle_samples

        topo_rng = rng_mgr.stream(OpType.GOSSIP_TOPOLOGY)
        self.adjacency = build_topology(
            n_schedulers,
            config.topology,
            k=config.k,
            rng=topo_rng,
        )
        self.topology_diameter: int = topology_diameter(self.adjacency)
        self.effective_ttl: int = (
            max(config.ttl, self.topology_diameter) if config.auto_ttl else config.ttl
        )
        if n_schedulers > 1 and self.topology_diameter > config.ttl:
            if config.auto_ttl:
                logger.info(
                    "Topology diameter (%d) exceeds configured ttl (%d); raising effective_ttl=%d (n=%d, topology=%s, k=%d)",
                    self.topology_diameter,
                    config.ttl,
                    self.effective_ttl,
                    n_schedulers,
                    config.topology,
                    config.k,
                )
            else:
                logger.warning(
                    "Topology diameter (%d) exceeds gossip ttl (%d) for n=%d, topology=%s, k=%d",
                    self.topology_diameter,
                    config.ttl,
                    n_schedulers,
                    config.topology,
                    config.k,
                )
        self.network = GossipNetwork(config, rng_mgr)
        self._receivers: dict[int, GossipReceiver] = {}
        self._outboxes: dict[int, GossipOutbox] = {i: GossipOutbox() for i in range(n_schedulers)}
        self._probe_outboxes: dict[int, list[Probe]] = {i: [] for i in range(n_schedulers)}
        self._send_pending: dict[int, bool] = {i: False for i in range(n_schedulers)}
        self._send_seq: dict[int, int] = {i: 0 for i in range(n_schedulers)}

        # Probe state (isolated from views and delta outboxes; PLAN §7.6).
        self._next_probe_id: int = 0
        self._probe_seen: dict[int, set[int]] = {i: set() for i in range(n_schedulers)}
        self.probe_reaches: dict[int, dict[int, float]] = {}
        self.probe_messages_sent: int = 0

        # Sampled-delta lifecycle tracking (opt-in; O(1) per machine per commit).
        self._change_seq_counter: int = 0
        self.delta_samples: dict[int, DeltaLifecycleSample] = {}
        self._machine_commit_counts: dict[int, int] = {}

        # Overhead counters (excluding probes).
        self.messages_sent: int = 0
        self.deltas_sent: int = 0
        self.deltas_delivered: int = 0
        self.deltas_applied: int = 0
        self.deltas_redundant: int = 0
        self.virtual_apply_cost: float = 0.0
        self.authoritative_syncs: int = 0

    @property
    def deltas_coalesced(self) -> int:
        return sum(ob.coalesced_count for ob in self._outboxes.values())

    def register_receiver(self, receiver: GossipReceiver) -> None:
        self._receivers[receiver.scheduler_id] = receiver

    def _next_send_time(self, now: float) -> float:
        interval = self.config.interval
        step = math.floor(now / interval + 1e-12) + 1
        return max(now, step * interval)

    def _schedule_send_if_needed(self, scheduler_id: int, now: float) -> None:
        if (
            self._outboxes[scheduler_id].is_empty and not self._probe_outboxes[scheduler_id]
        ) or self._send_pending[scheduler_id]:
            return
        self._send_pending[scheduler_id] = True
        target_t = self._next_send_time(now)
        self.engine.schedule_at(
            target_t,
            EventKind.GOSSIP_SEND,
            10_000 + scheduler_id,
            self._on_send,
            scheduler_id,
        )

    def _maybe_sample_change(self, notice: ChangeNotice) -> int | None:
        if not self.collect_lifecycle_samples:
            return None
        self._change_seq_counter += 1
        if self._change_seq_counter % self.config.delta_sample_rate != 0:
            return None
        sid = self._change_seq_counter
        self.delta_samples[sid] = DeltaLifecycleSample(
            sample_id=sid,
            machine=notice.machine,
            seq=notice.seq,
            t_change=notice.time,
            commit_count_baseline=self._machine_commit_counts.get(notice.machine, 0),
        )
        return sid

    def emit_commit_deltas(
        self,
        scheduler_id: int,
        change_notices: list[ChangeNotice],
        state_hints: list[StateHint],
        now: float,
    ) -> None:
        """Enqueue commit-side ChangeNotices and StateHints into `scheduler_id`'s outbox."""
        if not self.config.enabled:
            return
        outbox = self._outboxes[scheduler_id]
        for notice in change_notices:
            sample_id = self._maybe_sample_change(notice)
            delta = Delta(
                machine=notice.machine,
                seq=notice.seq,
                free_cpu=notice.free_cpu,
                free_mem=notice.free_mem,
                origin_scheduler=scheduler_id,
                hops=0,
                sample_id=sample_id,
            )
            if outbox.add(delta) and sample_id is not None:
                self.delta_samples[sample_id].t_enqueue = now

        for hint in state_hints:
            outbox.add(
                Delta(
                    machine=hint.machine,
                    seq=hint.seq,
                    free_cpu=hint.free_cpu,
                    free_mem=hint.free_mem,
                    origin_scheduler=scheduler_id,
                    hops=0,
                    sample_id=None,
                )
            )
        self._schedule_send_if_needed(scheduler_id, now)

    def emit_release_delta(
        self,
        placing_scheduler_id: int,
        notice: ChangeNotice,
        now: float,
    ) -> None:
        """Enqueue release-side ChangeNotice if `gossip_content == commit+release`."""
        if not self.config.enabled:
            return
        if self.config.gossip_content is not GossipContent.COMMIT_AND_RELEASE:
            return
        sample_id = self._maybe_sample_change(notice)
        delta = Delta(
            machine=notice.machine,
            seq=notice.seq,
            free_cpu=notice.free_cpu,
            free_mem=notice.free_mem,
            origin_scheduler=placing_scheduler_id,
            hops=0,
            sample_id=sample_id,
        )
        lat = self.config.release_notify_latency
        if lat <= 0.0:
            if self._outboxes[placing_scheduler_id].add(delta) and sample_id is not None:
                self.delta_samples[sample_id].t_enqueue = now
            self._schedule_send_if_needed(placing_scheduler_id, now)
        else:
            def _deliver_release(_: None, d: Delta = delta, sid: int = placing_scheduler_id) -> None:
                t_now = self.engine.now
                if self._outboxes[sid].add(d) and d.sample_id is not None:
                    self.delta_samples[d.sample_id].t_enqueue = t_now
                self._schedule_send_if_needed(sid, t_now)

            self.engine.schedule(
                lat,
                EventKind.GOSSIP_SEND,
                10_000 + placing_scheduler_id,
                _deliver_release,
                None,
            )

    def _pick_peers(self, scheduler_id: int) -> list[int]:
        neighbors = self.adjacency[scheduler_id]
        if not neighbors or self.config.fanout <= 0:
            return []
        count = min(self.config.fanout, len(neighbors))
        idx = self._send_seq[scheduler_id]
        self._send_seq[scheduler_id] = idx + 1
        rng = self.rng_mgr.stream(OpType.GOSSIP_SELECT, scheduler_id=scheduler_id, sub_index=idx)
        chosen_idx = rng.choice(len(neighbors), size=count, replace=False)
        return [neighbors[int(i)] for i in chosen_idx]

    def _on_send(self, scheduler_id: int) -> None:
        now = self.engine.now
        self._send_pending[scheduler_id] = False
        outbox = self._outboxes[scheduler_id]
        probe_outbox = self._probe_outboxes[scheduler_id]
        if outbox.is_empty and not probe_outbox:
            return

        # Explicit no-delivery mode (PLAN §7.6): discard outboxes, no messages, no further sends.
        if self.config.fanout == 0:
            outbox.clear()
            probe_outbox.clear()
            return

        deltas = outbox.pop_batch(self.config.max_deltas_per_msg) if not outbox.is_empty else ()
        for d in deltas:
            if d.sample_id is not None:
                samp = self.delta_samples.get(d.sample_id)
                if samp is not None and samp.t_first_send is None:
                    samp.t_first_send = now
        probes = tuple(probe_outbox)
        probe_outbox.clear()

        peers = self._pick_peers(scheduler_id)
        if peers:
            msg = GossipMessage(sender=scheduler_id, deltas=deltas) if deltas else None
            for peer in peers:
                if msg is not None:
                    self.messages_sent += 1
                    self.deltas_sent += len(deltas)
                if probes:
                    self.probe_messages_sent += 1
                delay = self.network.sample_delivery_delay(scheduler_id, peer, now)
                if delay is not None:
                    if msg is not None:
                        self.engine.schedule(
                            delay,
                            EventKind.GOSSIP_DELIVER,
                            20_000 + scheduler_id,
                            self._on_deliver,
                            (peer, msg),
                        )
                    if probes:
                        self.engine.schedule(
                            delay,
                            EventKind.GOSSIP_DELIVER,
                            20_000 + scheduler_id,
                            self._on_probe_deliver,
                            (peer, probes),
                        )

        if not outbox.is_empty or probe_outbox:
            self._schedule_send_if_needed(scheduler_id, now)

    def _on_deliver(self, payload: tuple[int, GossipMessage]) -> None:
        receiver_id, msg = payload
        now = self.engine.now
        self.deltas_delivered += len(msg.deltas)

        receiver = self._receivers[receiver_id]
        applied_count = receiver.on_gossip_deltas(msg.deltas, now)
        redundant_count = len(msg.deltas) - applied_count
        self.deltas_applied += applied_count
        self.deltas_redundant += redundant_count
        if self.config.apply_cost_per_delta > 0.0:
            self.virtual_apply_cost += applied_count * self.config.apply_cost_per_delta

    def forward_from_receiver(self, receiver_id: int, deltas: list[Delta], now: float) -> None:
        """Forward newly applied deltas whose `hops < ttl` (called by receiver)."""
        if self.config.fanout == 0:
            return
        outbox = self._outboxes[receiver_id]
        added = False
        for d in deltas:
            if d.hops < self.effective_ttl:
                if outbox.add(d.forwarded()):
                    added = True
        if added:
            self._schedule_send_if_needed(receiver_id, now)

    def record_sample_delivery(
        self,
        sample_id: int | None,
        scheduler_id: int,
        now: float,
        applied: bool,
    ) -> None:
        if sample_id is None:
            return
        samp = self.delta_samples.get(sample_id)
        if samp is not None:
            samp.deliveries.append((scheduler_id, now, applied))

    def record_commit_on_machines(self, scheduler_id: int, machines: set[int], now: float) -> None:
        """Increment per-machine cumulative commit counts in O(|machines|) when lifecycle tracking is enabled."""
        if not self.collect_lifecycle_samples or not machines:
            return
        for m in machines:
            self._machine_commit_counts[m] = self._machine_commit_counts.get(m, 0) + 1

    def sample_target_commit_count(self, samp: DeltaLifecycleSample) -> int:
        """Return number of commits on `samp.machine` from sample creation through end of run."""
        return max(0, self._machine_commit_counts.get(samp.machine, 0) - samp.commit_count_baseline)

    # --- Measurement-only Probe path (PLAN §7.6, §9.3, A1 WP2) ---

    def send_probe(self, origin_scheduler: int) -> int:
        """Launch a measurement probe via the interval-paced outbox (never touches any view)."""
        now = self.engine.now
        probe_id = self._next_probe_id
        self._next_probe_id += 1
        self.probe_reaches[probe_id] = {origin_scheduler: 0.0}
        self._probe_seen[origin_scheduler].add(probe_id)
        if self.effective_ttl > 0 and self.config.fanout > 0:
            probe = Probe(probe_id=probe_id, origin=origin_scheduler, hops=0, created_at=now)
            self._probe_outboxes[origin_scheduler].append(probe)
            self._schedule_send_if_needed(origin_scheduler, now)
        return probe_id

    def _on_probe_deliver(self, payload: tuple[int, tuple[Probe, ...]]) -> None:
        receiver_id, probes = payload
        now = self.engine.now
        seen = self._probe_seen[receiver_id]
        outbox = self._probe_outboxes[receiver_id]
        added = False
        for probe in probes:
            if probe.probe_id in seen:
                continue
            seen.add(probe.probe_id)
            self.probe_reaches[probe.probe_id][receiver_id] = now - probe.created_at
            if probe.hops + 1 < self.effective_ttl and self.config.fanout > 0:
                outbox.append(
                    Probe(
                        probe_id=probe.probe_id,
                        origin=probe.origin,
                        hops=probe.hops + 1,
                        created_at=probe.created_at,
                    )
                )
                added = True
        if added:
            self._schedule_send_if_needed(receiver_id, now)
