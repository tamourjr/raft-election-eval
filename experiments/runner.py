"""Runs every configuration and writes one row per run.

    python experiments/runner.py             # everything, RUNS seeds each
    python experiments/runner.py --runs 20   # quicker check

Writes results/runs.csv (the three scenarios of the brief), and
results/size_sweep.csv, timeout_sweep.csv and latency_sweep.csv (the
extensions), and latency_check.csv (a confirmation on fresh seeds).
The protocol code is imported unchanged from third_party/raft-py.
"""
from __future__ import annotations

import argparse
import csv
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "third_party" / "raft-py"))
sys.path.insert(0, str(ROOT / "experiments"))

import settings as S                                       # noqa: E402
from instrument import (RecordingNetwork, RecordingNode,   # noqa: E402
                        converged_leader, safety_violations)

FIELDS = [
    "experiment", "config", "replicas", "timeout_lo", "timeout_hi", "latency", "seed",
    "crashed_node", "converged",
    "election_time", "time_to_first_candidate", "time_to_leader",
    "messages", "delivered", "request_vote", "request_vote_reply",
    "append_entries", "append_entries_reply",
    "dropped", "sent_by_crashed_node",
    "first_term_candidates", "election_rounds", "leader", "term", "safety_ok",
]


def build_cluster(n: int, seed: int, timeout=None, latency=None):
    """n nodes on one simulated network, all seeded from the run's seed.

    raft-py seeds node i with seed * 1000 + i. So with the same seed, node 1
    draws the same timeouts in every configuration, node 2 likewise, and so
    on: configurations run with the same seed are paired (common random
    numbers), which the analysis takes into account.
    """
    ids = list(range(1, n + 1))
    net = RecordingNetwork(node_ids=ids, latency=latency or S.LATENCY, seed=seed)
    leader_log: list[tuple[int, int, int]] = []
    nodes = [RecordingNode(node_id=i, peers=[j for j in ids if j != i], network=net,
                           election_timeout=timeout or S.ELECTION_TIMEOUT,
                           heartbeat_interval=S.HEARTBEAT_INTERVAL, seed=seed,
                           leader_log=leader_log)
             for i in ids]
    return net, nodes, leader_log


def step(net, nodes) -> None:
    """One tick of the world, in the order of raft-py's own tests/helpers.py:
    the network first, then every node in id order."""
    net.tick()
    for n in nodes:
        n.tick()


def run_until_converged(net, nodes, live, above_term=0):
    """Advance until the live nodes agree on a leader newer than above_term."""
    while net.now < S.MAX_TICKS:
        step(net, nodes)
        leader = converged_leader(live)
        if leader is not None and leader.current_term > above_term:
            return leader
    return None


def measure(net, start, end, live_ids, crashed):
    """Message counts for the window (start, end].

    The start tick itself is excluded. In the crash scenario the node is cut
    off only after every node has finished that tick, so anything sent during
    it is ordinary traffic from before the crash. In the other scenarios
    start is 0 and nothing is sent at tick 0.

    Only messages sent by live nodes are counted as the cost of the election.
    In the crash scenario the isolated old leader keeps sending heartbeats
    that never arrive; those are reported apart, in sent_by_crashed_node.
    """
    window = [e for e in net.events if start < e.time <= end]
    sent = [e for e in window if e.outcome == "sent" and e.src in live_ids]
    votes = [e for e in sent if e.kind == "RequestVote"]
    first_term = min((e.term for e in votes), default=None)
    by_kind = {k: sum(1 for e in sent if e.kind == k)
               for k in ("RequestVote", "RequestVoteReply",
                         "AppendEntries", "AppendEntriesReply")}
    return {
        "messages": len(sent),
        "delivered": sum(1 for e in window if e.outcome == "delivered"
                         and e.src in live_ids and e.at <= end),
        "request_vote": by_kind["RequestVote"],
        "request_vote_reply": by_kind["RequestVoteReply"],
        "append_entries": by_kind["AppendEntries"],
        "append_entries_reply": by_kind["AppendEntriesReply"],
        "dropped": sum(1 for e in window if e.outcome.startswith("dropped")
                       and e.src in live_ids),
        "sent_by_crashed_node": sum(1 for e in window
                                    if e.outcome == "sent" and e.src == crashed),
        "first_term_candidates": len({e.src for e in votes if e.term == first_term}),
        "election_rounds": len({e.term for e in votes}),
        "first_vote_request": min((e.time for e in votes), default=None),
    }


def run_once(replicas: int, crash_leader: bool, seed: int, timeout=None,
             experiment: str = "", config: str = "", latency=None) -> dict:
    timeout = timeout or S.ELECTION_TIMEOUT
    latency = latency or S.LATENCY
    net, nodes, leader_log = build_cluster(replicas, seed, timeout, latency)
    live = list(nodes)
    leader = run_until_converged(net, nodes, live)
    start, crashed = 0, None

    if crash_leader and leader is not None:
        # Run normally for a while, then crash the leader. isolate() is the
        # simulator's own way of taking a node away (it is what the
        # implementation's leader-failure test uses): the node is cut off
        # from every peer in both directions.
        jitter = random.Random(seed).randrange(S.CRASH_JITTER)
        crash_at = net.now + S.CRASH_DELAY + jitter
        while net.now < crash_at:
            step(net, nodes)
        crashed = leader.id
        net.isolate(crashed)
        start = net.now
        live = [n for n in nodes if n.id != crashed]
        leader = run_until_converged(net, nodes, live, above_term=leader.current_term)

    end = net.now
    m = measure(net, start, end, {n.id for n in live}, crashed)
    first = m.pop("first_vote_request")
    row = {
        "experiment": experiment, "config": config, "replicas": replicas,
        "timeout_lo": timeout[0], "timeout_hi": timeout[1], "latency": latency, "seed": seed,
        "crashed_node": crashed if crashed is not None else "",
        "converged": leader is not None,
        "election_time": end - start if leader is not None else "",
        "time_to_first_candidate": first - start if first is not None else "",
        "time_to_leader": "",
        "leader": leader.id if leader is not None else "",
        "term": leader.current_term if leader is not None else max(n.current_term for n in live),
        "safety_ok": not safety_violations(leader_log),
        **m,
    }
    if leader is not None:
        won = [t for t, term, node in leader_log
               if term == leader.current_term and node == leader.id]
        row["time_to_leader"] = won[0] - start
    return row


def write(rows, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=S.RUNS)
    parser.add_argument("--out", default=str(ROOT / "results"))
    args = parser.parse_args()
    out = Path(args.out)
    seeds = range(1, args.runs + 1)

    main_rows = [run_once(cfg["replicas"], cfg["crash_leader"], s,
                          experiment="main", config=name)
                 for name, cfg in S.SCENARIOS.items() for s in seeds]
    size_rows = [run_once(n, False, s, experiment="size", config=f"n={n}")
                 for n in S.SIZE_SWEEP for s in seeds]
    timeout_rows = [run_once(3, True, s, timeout=t, experiment="timeout",
                             config=f"{t[0]}-{t[1]}")
                    for t in S.TIMEOUT_SWEEP for s in seeds]

    latency_rows = [run_once(3, True, s, latency=d, experiment="latency",
                             config=f"latency={d}")
                    for d in S.LATENCY_SWEEP for s in seeds]

    check_rows = [run_once(3, True, s, latency=d, experiment="latency_check",
                           config=f"latency={d}")
                  for d in S.CHECK_LATENCIES for s in S.CHECK_SEEDS]

    for rows, name in ((main_rows, "runs.csv"), (size_rows, "size_sweep.csv"),
                       (timeout_rows, "timeout_sweep.csv"),
                       (latency_rows, "latency_sweep.csv"),
                       (check_rows, "latency_check.csv")):
        write(rows, out / name)
        stuck = sum(1 for r in rows if not r["converged"])
        unsafe = sum(1 for r in rows if not r["safety_ok"])
        print(f"{name}: {len(rows)} runs, not converged {stuck}, safety violations {unsafe}")


if __name__ == "__main__":
    main()
