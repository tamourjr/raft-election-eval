"""Log-replication tests."""
from __future__ import annotations

from tests.helpers import make_cluster, run_until_leader, step


def test_committed_entry_replicated_to_all():
    net, nodes = make_cluster(n=5, seed=10)
    leader = run_until_leader(net, nodes)

    accepted = leader.submit("set x = 1")
    assert accepted

    # Run forward until commit propagates and state machines apply
    for _ in range(500):
        step(net, nodes, 1)
        if all(n.commit_index >= 1 for n in nodes):
            break

    # All nodes have the entry in their log and applied it
    for n in nodes:
        assert n.log.last_index() >= 1
        assert n.log.get(1).command == "set x = 1"
        assert "set x = 1" in n.state_machine


def test_many_entries_consistent_ordering():
    net, nodes = make_cluster(n=5, seed=11)
    leader = run_until_leader(net, nodes)

    cmds = [f"cmd-{i}" for i in range(20)]
    for c in cmds:
        # Re-find leader each time in case of churn
        cur_leader = next((n for n in nodes if n.role.value == "leader"), None)
        if cur_leader is None:
            cur_leader = run_until_leader(net, nodes)
        cur_leader.submit(c)
        step(net, nodes, 5)

    # Let things settle
    step(net, nodes, 500)

    # Every node's state machine should reflect the same prefix of cmds
    # (some might be slightly behind, but no inconsistencies)
    for n in nodes:
        applied = n.state_machine
        # applied is a prefix of cmds (or equal)
        for i, c in enumerate(applied):
            assert c == cmds[i], (
                f"node {n.id} diverged: applied[{i}]={c} but expected {cmds[i]}"
            )


def test_follower_logs_match_leader_log_matching_property():
    """If two logs have an entry with same index and term, all prior entries
    must be identical (Raft log-matching property, section 5.3)."""
    net, nodes = make_cluster(n=5, seed=12)
    leader = run_until_leader(net, nodes)

    for i in range(10):
        cur_leader = next((n for n in nodes if n.role.value == "leader"), leader)
        cur_leader.submit(f"op-{i}")
        step(net, nodes, 10)

    step(net, nodes, 500)

    # Pick any two nodes; for each common index, terms must match -> entries match
    a, b = nodes[0], nodes[1]
    common_last = min(a.log.last_index(), b.log.last_index())
    for idx in range(1, common_last + 1):
        if a.log.term_at(idx) == b.log.term_at(idx):
            # then all prior entries match too
            for j in range(1, idx + 1):
                assert a.log.get(j).command == b.log.get(j).command
                assert a.log.get(j).term == b.log.get(j).term


def test_submit_to_follower_rejected():
    net, nodes = make_cluster(n=5, seed=13)
    leader = run_until_leader(net, nodes)
    follower = next(n for n in nodes if n.id != leader.id)
    assert follower.submit("nope") is False
