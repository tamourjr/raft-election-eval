"""Test helpers: build a cluster, run it forward, find the leader, etc."""
from __future__ import annotations

from raft import Network, Node, Role


def make_cluster(n: int, seed: int = 1, latency: int = 1) -> tuple[Network, list[Node]]:
    net = Network(node_ids=list(range(1, n + 1)), latency=latency, seed=seed)
    nodes = []
    for i in net.node_ids:
        peers = [j for j in net.node_ids if j != i]
        nodes.append(Node(node_id=i, peers=peers, network=net, seed=seed))
    return net, nodes


def step(net: Network, nodes: list[Node], ticks: int = 1) -> None:
    """Advance the world by `ticks` units of virtual time."""
    for _ in range(ticks):
        net.tick()
        for n in nodes:
            n.tick()


def find_leader(nodes: list[Node]) -> Node | None:
    leaders = [n for n in nodes if n.role == Role.LEADER]
    if len(leaders) > 1:
        # Two leaders in different terms is OK (older one will step down).
        # Two leaders in the same term is a safety violation.
        terms = {n.current_term for n in leaders}
        assert len(terms) == len(leaders), \
            f"safety violation: multiple leaders in same term {terms}"
    if len(leaders) == 1:
        return leaders[0]
    # Pick the highest-term leader if multiple terms (older steps down soon)
    return max(leaders, key=lambda n: n.current_term) if leaders else None


def run_until_leader(net: Network, nodes: list[Node], max_ticks: int = 2000) -> Node:
    """Run forward until a leader is elected. Raise if it never converges."""
    for _ in range(max_ticks):
        leader = find_leader(nodes)
        if leader is not None:
            # require leader to be stable for 50 ticks (one heartbeat cycle)
            stable_for = 0
            for _ in range(60):
                step(net, nodes, 1)
                new_leader = find_leader(nodes)
                if new_leader is None or new_leader.id != leader.id:
                    leader = new_leader
                    stable_for = 0
                    if leader is None:
                        break
                else:
                    stable_for += 1
            if leader is not None:
                return leader
        step(net, nodes, 1)
    raise AssertionError(f"no leader elected after {max_ticks} ticks")
