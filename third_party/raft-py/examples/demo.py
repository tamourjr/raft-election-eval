"""5-node Raft cluster: elect a leader, replicate some entries, kill the
leader, watch a new election, verify all state machines converge."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from raft import Network, Node, Role


def snapshot(nodes):
    return [(n.id, n.role.value, n.current_term,
             n.log.last_index(), n.commit_index, len(n.state_machine))
            for n in nodes]


def print_snapshot(label, nodes, at):
    print(f"  t={at:4d}  {label}")
    print(f"    {'id':>2}  {'role':<10} {'term':>4} {'log':>4} {'commit':>6} {'applied':>7}")
    for row in snapshot(nodes):
        print(f"    {row[0]:>2}  {row[1]:<10} {row[2]:>4} {row[3]:>4} {row[4]:>6} {row[5]:>7}")


def main():
    net = Network(node_ids=[1, 2, 3, 4, 5], latency=2, seed=42)
    nodes = [Node(node_id=i, peers=[j for j in net.node_ids if j != i],
                  network=net, seed=42) for i in net.node_ids]

    def find_leader():
        for n in nodes:
            if n.role == Role.LEADER:
                return n
        return None

    def step(k=1):
        for _ in range(k):
            net.tick()
            for n in nodes:
                n.tick()

    print("=" * 72)
    print(" raft-py demo - 5-node cluster")
    print("=" * 72)
    print("\n[1] Cold start: run until a leader emerges")
    while find_leader() is None:
        step()
    leader = find_leader()
    print_snapshot(f"leader elected -> node {leader.id} (term {leader.current_term})",
                   nodes, net.now)

    print("\n[2] Client submits 5 commands via the leader")
    for i in range(5):
        leader.submit(f"x := {i}")
    # let replication and apply propagate
    step(200)
    print_snapshot("after replication settles", nodes, net.now)

    print("\n[3] Network partition: isolate the leader")
    isolated_id = leader.id
    net.isolate(isolated_id)
    print(f"    -> node {isolated_id} is now alone, others form a quorum")
    # let the majority elect a new leader
    new_leader = None
    while True:
        step()
        cands = [n for n in nodes if n.id != isolated_id and n.role == Role.LEADER
                 and n.current_term > leader.current_term]
        if cands:
            new_leader = cands[0]
            break
    print_snapshot(f"new leader -> node {new_leader.id} (term {new_leader.current_term})",
                   nodes, net.now)

    print("\n[4] New leader commits more entries on the majority side")
    for i in range(5, 10):
        new_leader.submit(f"x := {i}")
    step(300)
    print_snapshot("majority caught up; isolated node is stale", nodes, net.now)

    print("\n[5] Heal the partition -> isolated node catches up")
    net.heal()
    step(500)
    print_snapshot("converged", nodes, net.now)

    print("\n[done]")
    print(f"    All nodes applied: {[len(n.state_machine) for n in nodes]} entries")
    # Sanity: state machines agree on the common prefix
    common = min(len(n.state_machine) for n in nodes)
    sm0 = nodes[0].state_machine[:common]
    for n in nodes:
        assert n.state_machine[:common] == sm0, (
            f"divergence on node {n.id}: {n.state_machine[:common]} vs {sm0}"
        )
    print(f"    State-machine consistency verified across all 5 nodes "
          f"(common prefix len = {common})")


if __name__ == "__main__":
    main()
