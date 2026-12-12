"""Checks the theory against the simulator itself, draw by draw.

On a small timeout range every combination of timer values can be tried. For
each one the test sets the nodes' timers, runs the unmodified simulator, and
compares what happened with what experiments/theory.py assumes happens. The
averages over all combinations must then equal the theory's formulas exactly.
"""
from __future__ import annotations

import itertools
import sys
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "third_party" / "raft-py"))
sys.path.insert(0, str(ROOT / "experiments"))

import runner                     # noqa: E402
import settings as S              # noqa: E402
import theory as T                # noqa: E402

L = S.LATENCY


def first_round_with_timers(n, lo, hi, timers):
    """Cold start with each node's first timer set by hand (test only)."""
    net, nodes, log = runner.build_cluster(n, seed=1, timeout=(lo, hi))
    for node, t in zip(nodes, timers):
        node._election_deadline = t
    runner.run_until_converged(net, nodes, nodes)
    return runner.measure(net, 0, net.now, {x.id for x in nodes}, None), net.now


def check_cold_start(n, lo, hi):
    combos = list(itertools.product(range(lo, hi + 1), repeat=n))
    p = Fraction(1, len(combos))
    extra = split = ok = Fraction(0)
    time = msgs = Fraction(0)
    for timers in combos:
        m, end = first_round_with_timers(n, lo, hi, timers)
        rivals = sum(1 for t in timers if t < min(timers) + L)
        assert m["first_term_candidates"] == rivals          # fact 1
        if rivals > 1:
            extra += p
        if m["election_rounds"] > 1:
            split += p
            continue
        assert end == min(timers) + 3 * L
        assert m["messages"] == 4 * (n - 1) + 2 * (n - 1) * (rivals - 1)
        ok += p
        time += p * end
        msgs += p * m["messages"]
    th = T.cold_start(n, lo, hi, L)
    assert abs(th["p_extra_candidate"] - float(extra)) < 1e-12
    assert abs(th["p_split"] - float(split)) < 1e-12
    assert abs(th["time"] - float(time / ok)) < 1e-9
    assert abs(th["messages"] - float(msgs / ok)) < 1e-9


def test_cold_start_three_nodes_every_draw():
    check_cold_start(3, 20, 25)


def test_cold_start_five_nodes_every_draw():
    check_cold_start(5, 20, 23)


def test_reelection_first_round_every_draw():
    lo, hi = 20, 25
    lost = Fraction(0)
    pairs = list(itertools.product(range(lo, hi + 1), repeat=2))
    for a, b in pairs:
        net, nodes, log = runner.build_cluster(3, seed=1, timeout=(lo, hi))
        leader = runner.run_until_converged(net, nodes, nodes)
        net.isolate(leader.id)
        crash = net.now
        live = [x for x in nodes if x.id != leader.id]
        live[0]._election_deadline, live[1]._election_deadline = crash + a, crash + b
        runner.run_until_converged(net, nodes, live, above_term=leader.current_term)
        m = runner.measure(net, crash, net.now, {x.id for x in live}, leader.id)
        if abs(a - b) < L:
            assert m["election_rounds"] > 1
            lost += Fraction(1, len(pairs))
        else:
            assert m["election_rounds"] == 1
            assert net.now - crash == min(a, b) + 3 * L
            assert m["messages"] == 6
    assert abs(T.reelection_3(lo, hi, L, 0)["p_split"] - float(lost)) < 1e-12


def test_reelection_recursion_solved_correctly():
    # Iterate the recursion of the docstring numerically and compare with the
    # exact solution of the linear system.
    lo, hi = 10, 13
    g = {d: 0.0 for d in range(L)}
    for _ in range(2000):
        new = {}
        for d in range(L):
            total = 0.0
            for a in range(lo, hi + 1):
                for b in range(lo, hi + 1):
                    p = 1 / (hi - lo + 1) ** 2
                    gap = abs(d + b - a)
                    total += p * (min(a, d + b) + (g[gap] if gap < L else 0))
            new[d] = total
        g = new
    first = 0.0
    for a in range(lo, hi + 1):
        for b in range(lo, hi + 1):
            p = 1 / (hi - lo + 1) ** 2
            gap = abs(a - b)
            first += p * (min(a, b) + (g[gap] if gap < L else 0))
    assert abs(T.reelection_3(lo, hi, L, 0)["time"] - (first + 3 * L)) < 1e-6


def test_no_randomness_never_elects():
    assert T.reelection_3(150, 150, L, 0)["time"] == float("inf")


def test_expected_min_matches_enumeration():
    lo, hi = 3, 8
    for k in (1, 2, 3):
        combos = list(itertools.product(range(lo, hi + 1), repeat=k))
        assert abs(T.expected_min(k, lo, hi) - sum(map(min, combos)) / len(combos)) < 1e-12


def test_distribution_agrees_with_the_means():
    for n in (3, 5, 9):
        mean = T.cold_start(n, 150, 300, L)
        dist = T.cold_start_distribution(n, 150, 300, L)
        assert abs(sum(dist["time"].values()) - 1) < 1e-12
        assert abs(sum(dist["messages"].values()) - 1) < 1e-12
        assert abs(sum(t * p for t, p in dist["time"].items()) - mean["time"]) < 1e-9
        assert abs(sum(c * p for c, p in dist["messages"].items()) - mean["messages"]) < 1e-9
        assert abs(dist["p_ok"] - (1 - mean["p_split"])) < 1e-12


def test_distribution_matches_every_draw():
    # the exact probability of each election time, against the simulator
    lo, hi, n = 20, 25, 3
    combos = list(itertools.product(range(lo, hi + 1), repeat=n))
    counts: dict[int, int] = {}
    for timers in combos:
        m, end = first_round_with_timers(n, lo, hi, timers)
        if m["election_rounds"] == 1:
            counts[end] = counts.get(end, 0) + 1
    total = sum(counts.values())
    dist = T.cold_start_distribution(n, lo, hi, L)["time"]
    assert set(counts) == set(dist)
    for t, c in counts.items():
        assert abs(dist[t] - c / total) < 1e-12


def test_reelection_first_round_with_other_delays():
    # fact 1 for message delays other than the default
    lo, hi = 20, 27
    for delay in (1, 3, 5):
        lost = 0
        pairs = list(itertools.product(range(lo, hi + 1), repeat=2))
        for a, b in pairs:
            net, nodes, log = runner.build_cluster(3, seed=1, timeout=(lo, hi), latency=delay)
            leader = runner.run_until_converged(net, nodes, nodes)
            net.isolate(leader.id)
            crash = net.now
            live = [x for x in nodes if x.id != leader.id]
            live[0]._election_deadline, live[1]._election_deadline = crash + a, crash + b
            runner.run_until_converged(net, nodes, live, above_term=leader.current_term)
            m = runner.measure(net, crash, net.now, {x.id for x in live}, leader.id)
            if m["election_rounds"] > 1:
                lost += 1
            else:
                assert net.now - crash == min(a, b) + 3 * delay
        assert abs(T.reelection_3(lo, hi, delay, 0)["p_split"] - lost / len(pairs)) < 1e-12
