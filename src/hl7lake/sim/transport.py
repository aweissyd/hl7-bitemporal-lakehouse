"""Interface-engine transport faults: network jitter, late messages and redelivery.

Real feeds deliver out of event order (store-and-forward queues, a downstream system replaying
its outbox after an outage) and at-least-once (an ACK lost in transit makes the sender resend
the same MSH-10). These profiles turn the event-time-ordered simulator output into the stream a
lake actually receives.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .simulator import HOUR, SimMessage


@dataclass(frozen=True)
class FaultProfile:
    name: str
    jitter_mean_s: float = 90.0  # ordinary interface latency (exponential)
    late_rate: float = 0.0       # share of messages held back by an outage/replay
    late_min_s: int = 2 * HOUR
    late_max_s: int = 48 * HOUR
    dup_rate: float = 0.0        # share of messages redelivered with the same control id
    dup_max_s: int = 6 * HOUR


PROFILES = {
    "clean": FaultProfile("clean", jitter_mean_s=0.0),
    "jitter": FaultProfile("jitter"),
    "moderate": FaultProfile("moderate", late_rate=0.03, dup_rate=0.02),
    "severe": FaultProfile("severe", late_rate=0.10, dup_rate=0.05),
}


@dataclass(frozen=True)
class Delivery:
    arrival_ts: int
    seq: int
    msg: SimMessage
    redelivery: bool = False


def deliver(messages: list[SimMessage], profile: FaultProfile, seed: int = 11) -> list[Delivery]:
    """Return deliveries sorted by arrival time (the order a consumer sees them)."""
    rng = random.Random(seed)
    out: list[Delivery] = []
    seq = 0
    for m in messages:
        delay = rng.expovariate(1 / profile.jitter_mean_s) if profile.jitter_mean_s else 0.0
        if profile.late_rate and rng.random() < profile.late_rate:
            delay += rng.uniform(profile.late_min_s, profile.late_max_s)
        arrival = int(m.event_ts + delay)
        out.append(Delivery(arrival, seq, m))
        seq += 1
        if profile.dup_rate and rng.random() < profile.dup_rate:
            out.append(Delivery(arrival + rng.randint(60, profile.dup_max_s), seq, m, redelivery=True))
            seq += 1
    out.sort(key=lambda d: (d.arrival_ts, d.seq))
    return out


def disorder(deliveries: list[Delivery]) -> float:
    """Share of deliveries that arrive after a message with a later event time (inversions vs predecessor max)."""
    hi, inv = -1, 0
    for d in deliveries:
        if d.msg.event_ts < hi:
            inv += 1
        hi = max(hi, d.msg.event_ts)
    return inv / max(1, len(deliveries))
