"""Partition-tolerance tests."""
from __future__ import annotations

from raft import Role
from tests.helpers import make_cluster, run_until_leader, step


def test_minority_cannot_elect():
    """A 2-node minority partition (out of 5) cannot elect a leader."""
    net, nodes = make_cluster(n=5, seed=20)
    leader = run_until_leader(net, nodes)

    # Pick two nodes including the leader and isolate them as a minority of 2
    minority_ids = {leader.id, next(n.id for n in nodes if n.id != leader.id)}
    majority_ids = {n.id for n in nodes} - minority_ids
    net.partition([list(minority_ids), list(majority_ids)])

    minority = [n for n in nodes if n.id in minority_ids]
    majority = [n for n in nodes if n.id in majority_ids]

    # Run forward; majority side must elect, minority side must not
    for _ in range(2000):
        step(net, nodes, 1)

    maj_leaders = [n for n in majority if n.role == Role.LEADER]
    min_leaders = [n for n in minority if n.role == Role.LEADER]

    assert len(maj_leaders) == 1, f"majority should elect exactly one leader, got {len(maj_leaders)}"
    # Old leader in the minority either stepped down or stays leader of stale term
    # but its term must be <= the new leader's term (since it can't get votes)
    if min_leaders:
        for ml in min_leaders:
            assert ml.current_term <= maj_leaders[0].current_term


def test_majority_continues_to_make_progress():
    """During partition, majority side still commits new entries."""
    net, nodes = make_cluster(n=5, seed=21)
    leader = run_until_leader(net, nodes)

    # Isolate one follower
    victim = next(n for n in nodes if n.id != leader.id)
    net.isolate(victim.id)

    # Submit through the (still-connected) leader
    cur_leader = leader
    if cur_leader.id == victim.id:
        # very rare; pick any majority leader
        cur_leader = run_until_leader(net, [n for n in nodes if n.id != victim.id])
    cur_leader.submit("majority-commit")

    # Run forward; majority should commit
    for _ in range(500):
        step(net, nodes, 1)
        majority_nodes = [n for n in nodes if n.id != victim.id]
        if all(n.commit_index >= 1 for n in majority_nodes):
            break

    majority_nodes = [n for n in nodes if n.id != victim.id]
    for n in majority_nodes:
        assert n.commit_index >= 1
        assert "majority-commit" in n.state_machine


def test_partition_heal_catches_up_lagging_node():
    """When a partition heals, the previously-isolated node catches up the log."""
    net, nodes = make_cluster(n=5, seed=22)
    leader = run_until_leader(net, nodes)

    # Isolate one follower
    victim = next(n for n in nodes if n.id != leader.id)
    net.isolate(victim.id)

    # Leader keeps making progress on the majority side
    cur_leader = leader
    for i in range(5):
        # Find live leader (could have changed if old leader had bad luck)
        cur_leader = next((n for n in nodes
                           if n.role == Role.LEADER and n.id != victim.id),
                          cur_leader)
        cur_leader.submit(f"entry-{i}")
        step(net, nodes, 10)

    step(net, nodes, 100)
    # Victim is still behind
    assert victim.log.last_index() < cur_leader.log.last_index()

    # Heal partition
    net.heal()

    # Now victim should catch up
    for _ in range(1000):
        step(net, nodes, 1)
        if victim.log.last_index() >= cur_leader.log.last_index():
            break

    assert victim.log.last_index() >= 5
    # State machines should converge on the common prefix
    for i in range(min(victim.log.last_index(), cur_leader.log.last_index())):
        assert victim.log.get(i + 1).command == cur_leader.log.get(i + 1).command
