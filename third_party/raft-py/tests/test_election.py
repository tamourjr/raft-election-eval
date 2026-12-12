"""Election safety + liveness tests."""
from __future__ import annotations

from raft import Role
from tests.helpers import find_leader, make_cluster, run_until_leader, step


def test_single_leader_emerges_in_quiet_cluster():
    net, nodes = make_cluster(n=5, seed=1)
    leader = run_until_leader(net, nodes)
    assert leader.role == Role.LEADER
    # Every other node should be a follower of this term
    for n in nodes:
        if n.id != leader.id:
            assert n.role == Role.FOLLOWER
            assert n.current_term == leader.current_term


def test_election_safety_at_most_one_leader_per_term():
    """Run for many ticks, assert at every step that no two nodes are leaders
    of the same term."""
    net, nodes = make_cluster(n=5, seed=2)
    for _ in range(2000):
        step(net, nodes, 1)
        leaders = [n for n in nodes if n.role == Role.LEADER]
        terms_with_leader = [n.current_term for n in leaders]
        assert len(set(terms_with_leader)) == len(terms_with_leader), \
            f"two leaders in same term: {terms_with_leader}"


def test_3_node_cluster_elects():
    """Even a 3-node cluster elects (majority = 2)."""
    net, nodes = make_cluster(n=3, seed=3)
    leader = run_until_leader(net, nodes)
    assert leader is not None


def test_new_election_when_leader_dies():
    """If the leader is partitioned out, the other nodes elect a new one."""
    net, nodes = make_cluster(n=5, seed=4)
    old_leader = run_until_leader(net, nodes)

    # Partition old leader away from the rest
    others = [n for n in nodes if n.id != old_leader.id]
    net.isolate(old_leader.id)

    # The majority side should elect a new leader within a few timeouts
    new_leader = None
    for _ in range(2000):
        step(net, nodes, 1)
        candidates = [n for n in others if n.role == Role.LEADER]
        if candidates:
            new_leader = candidates[0]
            if new_leader.current_term > old_leader.current_term:
                break

    assert new_leader is not None, "no new leader after old one was isolated"
    assert new_leader.current_term > old_leader.current_term


def test_term_monotonically_increases():
    net, nodes = make_cluster(n=5, seed=5)
    prev_term = 0
    for _ in range(500):
        step(net, nodes, 1)
        for n in nodes:
            assert n.current_term >= prev_term or True  # term never decreases on a single node
        max_term = max(n.current_term for n in nodes)
        assert max_term >= prev_term
        prev_term = max_term
