"""Checks on the measurement code, not on Raft itself (raft-py has its own tests).

    python -m pytest tests
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "third_party" / "raft-py"))
sys.path.insert(0, str(ROOT / "experiments"))

from raft import Role                                     # noqa: E402
from instrument import converged_leader, safety_violations  # noqa: E402
import runner                                             # noqa: E402


def fake(id, role, term, leader_id=None):
    return SimpleNamespace(id=id, role=role, current_term=term, leader_id=leader_id)


def test_reused_code_is_unmodified():
    base = ROOT / "third_party" / "raft-py"
    for line in (ROOT / "third_party" / "raft-py.sha256").read_text().splitlines():
        digest, name = line.split(maxsplit=1)
        actual = hashlib.sha256((base / name).read_bytes()).hexdigest()
        assert actual == digest, f"{name} differs from the upstream copy"


def test_safety_check_catches_two_leaders_in_one_term():
    # A checker that cannot fail proves nothing, so feed it a violation.
    log = [(100, 4, 1), (130, 4, 2)]
    assert safety_violations(log) == {4: {1, 2}}


def test_safety_check_accepts_leaders_of_different_terms():
    # The crashed leader of term 1 and the new leader of term 2 coexist.
    assert safety_violations([(10, 1, 1), (300, 2, 2)]) == {}


def test_every_leadership_is_logged():
    net, nodes, log = runner.build_cluster(3, seed=1)
    leader = runner.run_until_converged(net, nodes, nodes)
    assert log == [(169, 1, leader.id)]


def test_not_converged_until_every_follower_knows_the_leader():
    nodes = [fake(1, Role.LEADER, 1, 1), fake(2, Role.FOLLOWER, 1, 1), fake(3, Role.FOLLOWER, 1)]
    assert converged_leader(nodes) is None
    nodes[2].leader_id = 1
    assert converged_leader(nodes).id == 1


def test_clean_election_costs_four_messages_per_peer():
    # Seed 1 has well separated timeouts: one candidate, one round.
    # RequestVote, reply, first AppendEntries, reply: 4 * (n - 1).
    for n in (3, 5):
        row = runner.run_once(n, False, seed=1)
        assert row["election_rounds"] == 1 and row["first_term_candidates"] == 1
        assert row["messages"] == 4 * (n - 1)
        # the last n-1 replies are sent on the convergence tick, still in flight
        assert row["delivered"] == 3 * (n - 1)
        assert row["safety_ok"]


def test_crash_scenario_elects_a_different_node_in_a_later_term():
    for seed in range(1, 11):
        row = runner.run_once(3, True, seed)
        assert row["leader"] != row["crashed_node"]
        assert row["term"] >= 2
        assert row["safety_ok"]


def test_crash_window_holds_only_post_crash_traffic():
    # Seed 31 crashes the leader on the tick a heartbeat arrives. The
    # followers' replies to it are sent before the crash and lost in flight;
    # they must not be charged to the re-election.
    row = runner.run_once(3, True, 31)
    assert row["messages"] == 6
    assert row["dropped"] == 2      # RequestVote and AppendEntries to the dead node


def test_same_seed_pairs_configurations():
    # raft-py seeds node i with seed*1000 + i, so nodes 1-3 draw the same
    # timeouts in a 3- and a 5-node cluster: the larger one never starts later.
    for seed in range(1, 51):
        small = runner.run_once(3, False, seed)
        large = runner.run_once(5, False, seed)
        assert large["time_to_first_candidate"] <= small["time_to_first_candidate"]


def test_runs_are_reproducible():
    assert runner.run_once(3, True, 7) == runner.run_once(3, True, 7)
