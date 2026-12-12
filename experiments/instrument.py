"""Measurement hooks around the reused implementation.

Nothing in third_party/raft-py is changed. Two of its classes are subclassed,
and each override calls the original method first and only records what
happened:

- RecordingNetwork(Network) logs every message: sent, delivered, or dropped.
- RecordingNode(Node) logs every moment a node becomes leader.

The overrides read some of the simulator's internal fields (_inflight,
_reachable, _latency) but never write them.
"""
from __future__ import annotations

from dataclasses import dataclass

from raft import Network, Node, Role


@dataclass
class Event:
    time: int        # tick at which the message was sent
    src: int
    dst: int
    kind: str        # RequestVote, RequestVoteReply, AppendEntries, ...
    outcome: str     # "sent", "delivered", "dropped_at_send", "dropped_in_flight"
    term: int
    at: int          # tick of the outcome: the send tick, or the delivery tick


class RecordingNetwork(Network):
    """The simulator's network, with a record of every message.

    A message is logged as "sent" when a node sends it. The simulator then
    either delivers it, or drops it: at send time if the destination is
    unreachable, or at delivery time if a partition appeared while it was in
    flight. Every outcome is logged under the tick the message was sent, so a
    window of ticks counts the same messages whichever outcome is asked for.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.events: list[Event] = []

    def send(self, src, dst, msg) -> None:
        kind = type(msg).__name__
        self.events.append(Event(self.now, src, dst, kind, "sent", msg.term, self.now))
        if not self._reachable(src, dst):
            self.events.append(Event(self.now, src, dst, kind, "dropped_at_send",
                                     msg.term, self.now))
        super().send(src, dst, msg)

    def tick(self) -> None:
        # The simulator moves every message due at the next tick into its
        # receiver's inbox, unless the receiver is unreachable by then. Look
        # at those messages first, without changing them, and log the outcome
        # the simulator is about to give each one.
        due = self.now + 1
        for item in self._inflight:
            if item.deliver_at <= due:
                outcome = "delivered" if self._reachable(item.src, item.dst) else "dropped_in_flight"
                self.events.append(Event(item.deliver_at - self._latency, item.src, item.dst,
                                         type(item.msg).__name__, outcome, item.msg.term, due))
        super().tick()


class RecordingNode(Node):
    """The simulator's node, with a record of every leadership it takes.

    `_become_leader` is the one place where raft-py makes a node leader. The
    override runs it unchanged, then appends (tick, term, node id) to a list
    shared by the cluster. This catches every leader, including one that
    would step down again within the same tick.
    """

    def __init__(self, *args, leader_log: list, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._leader_log = leader_log

    def _become_leader(self) -> None:
        super()._become_leader()
        self._leader_log.append((self.net.now, self.current_term, self.id))


def leaders_by_term(leader_log) -> dict[int, set[int]]:
    out: dict[int, set[int]] = {}
    for _, term, node in leader_log:
        out.setdefault(term, set()).add(node)
    return out


def safety_violations(leader_log) -> dict[int, set[int]]:
    """Election safety: at most one leader per term, over the whole run."""
    return {t: ids for t, ids in leaders_by_term(leader_log).items() if len(ids) > 1}


def converged_leader(nodes):
    """Return the leader if the given nodes agree on one, otherwise None.

    Agreement means: exactly one of them is leader, and every other node is
    a follower of that same term and names it as leader. A node only learns
    the leader's identity from its first AppendEntries, so this is reached
    one message delay after the leader wins its votes.
    """
    leaders = [n for n in nodes if n.role == Role.LEADER]
    if len(leaders) != 1:
        return None
    leader = leaders[0]
    for n in nodes:
        if n is leader:
            continue
        if n.role != Role.FOLLOWER or n.current_term != leader.current_term:
            return None
        if n.leader_id != leader.id:
            return None
    return leader
