"""Best-effort Gossip network model: lognormal latency, Bernoulli loss, disconnects."""

from __future__ import annotations

import math

from omegaplus.core.rng import RNGManager
from omegaplus.core.types import OpType
from omegaplus.gossip.messages import GossipConfig


class GossipNetwork:
    """Stateless best-effort message delay and drop evaluator (PLAN §7.6)."""

    def __init__(self, config: GossipConfig, rng_mgr: RNGManager) -> None:
        self.config = config
        self.rng_mgr = rng_mgr
        self._send_seq: dict[int, int] = {}

    def is_disconnected(self, scheduler_id: int, now: float) -> bool:
        """Return True if `scheduler_id` is inside any configured disconnect window at `now`."""
        for sid, t0, t1 in self.config.disconnect_windows:
            if sid == scheduler_id and t0 <= now <= t1:
                return True
        return False

    def sample_delivery_delay(self, sender: int, receiver: int, now: float) -> float | None:
        """Return delivery delay in seconds, or `None` if the message is dropped."""
        idx = self._send_seq.get(sender, 0)
        self._send_seq[sender] = idx + 1

        if self.is_disconnected(sender, now):
            return None

        loss_rng = self.rng_mgr.stream(OpType.NET_LOSS, scheduler_id=sender, sub_index=idx)
        if self.config.loss_prob >= 1.0:
            return None
        if self.config.loss_prob > 0.0 and float(loss_rng.random()) < self.config.loss_prob:
            return None

        if self.config.latency_median <= 0.0:
            delay = 0.0
        elif self.config.latency_sigma == 0.0:
            delay = self.config.latency_median
        else:
            lat_rng = self.rng_mgr.stream(OpType.NET_LATENCY, scheduler_id=sender, sub_index=idx)
            delay = float(
                lat_rng.lognormal(
                    mean=math.log(self.config.latency_median),
                    sigma=self.config.latency_sigma,
                )
            )

        if self.is_disconnected(receiver, now + delay):
            return None
        return delay
