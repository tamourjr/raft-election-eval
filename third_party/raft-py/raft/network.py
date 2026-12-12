"""Deterministic simulated network for Raft testing.

Time is virtual: nothing happens until `tick()` is called. Each tick advances
the world by one unit of virtual time. Messages have a per-link latency; if a
partition is in effect they are silently dropped.

Determinism: all randomness uses a fixed seed so tests are reproducible.
"""
from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass, field
from typing import Iterable

from raft.rpc import Message


@dataclass
class _InFlight:
    src: int
    dst: int
    msg: Message
    deliver_at: int   # virtual time


class Network:
    """Tick-driven in-process message bus.

    Usage:
        net = Network(node_ids=[1, 2, 3])
        net.send(1, 2, msg)
        ...
        net.tick()                  # advance virtual time by 1
        net.deliver_to(2)           # -> [msg] for node 2 if its deliver_at <= now
    """

    def __init__(self, node_ids: Iterable[int], latency: int = 1,
                 drop_rate: float = 0.0, seed: int = 0) -> None:
        self.node_ids: list[int] = list(node_ids)
        self._inflight: deque[_InFlight] = deque()
        self._inbox: dict[int, deque[Message]] = {n: deque() for n in self.node_ids}
        self._partitions: list[set[int]] | None = None     # None => no partition
        self._latency: int = latency
        self._drop_rate: float = drop_rate
        self._rng: random.Random = random.Random(seed)
        self.now: int = 0

    # --- send / deliver ------------------------------------------------------

    def send(self, src: int, dst: int, msg: Message) -> None:
        """Enqueue a message. If src and dst are in different partition groups
        it is silently dropped, modelling unreachability."""
        if not self._reachable(src, dst):
            return
        if self._drop_rate and self._rng.random() < self._drop_rate:
            return
        self._inflight.append(_InFlight(src, dst, msg,
                                        self.now + self._latency))

    def deliver_to(self, node_id: int) -> list[Message]:
        """Drain and return all messages currently in `node_id`'s inbox."""
        inbox = self._inbox[node_id]
        drained = list(inbox)
        inbox.clear()
        return drained

    # --- time advancement ----------------------------------------------------

    def tick(self) -> None:
        """Advance virtual time by 1; deposit any matured in-flight messages."""
        self.now += 1
        # Walk in-flight, move matured to inboxes. Order preserved.
        still: deque[_InFlight] = deque()
        while self._inflight:
            it = self._inflight.popleft()
            if it.deliver_at <= self.now:
                # Recheck reachability at delivery time (partition may have
                # appeared while in flight).
                if self._reachable(it.src, it.dst):
                    self._inbox[it.dst].append(it.msg)
            else:
                still.append(it)
        self._inflight = still

    # --- failure injection ---------------------------------------------------

    def partition(self, groups: list[Iterable[int]]) -> None:
        """Install a partition. `groups` must be a partition (in the set sense)
        of self.node_ids: every node appears in exactly one group. Within a
        group messages flow; across groups they are dropped."""
        flat: list[int] = []
        for g in groups:
            flat.extend(g)
        if sorted(flat) != sorted(self.node_ids):
            raise ValueError("partition groups must cover all nodes exactly once")
        self._partitions = [set(g) for g in groups]

    def heal(self) -> None:
        """Remove any active partition."""
        self._partitions = None

    def isolate(self, node_id: int) -> None:
        """Convenience: put `node_id` alone in its own group, rest together."""
        others = [n for n in self.node_ids if n != node_id]
        self.partition([[node_id], others])

    def set_drop_rate(self, p: float) -> None:
        self._drop_rate = p

    # --- internals -----------------------------------------------------------

    def _reachable(self, src: int, dst: int) -> bool:
        if self._partitions is None:
            return True
        for grp in self._partitions:
            if src in grp:
                return dst in grp
        return False

    # --- introspection -------------------------------------------------------

    def stats(self) -> dict:
        return {
            "now": self.now,
            "inflight": len(self._inflight),
            "partitioned": self._partitions is not None,
            "drop_rate": self._drop_rate,
        }
