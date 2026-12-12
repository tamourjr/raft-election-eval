"""What theory predicts for each configuration, computed exactly.

Timeouts are drawn uniformly from the integers lo..hi and every message takes
exactly L ticks, as in the simulator. The derivations follow the protocol
step by step; tests/test_theory.py checks each formula against a brute-force
enumeration of every possible draw on small ranges.

Two facts about the simulator are used throughout:

1. A node handles its inbox before it checks its own timer. So if a
   RequestVote arrives on the very tick its timer would expire, it votes
   instead of standing. A node therefore stands as a rival candidate only if
   its timer expires strictly less than L ticks after the first candidate's.
2. Within a tick, nodes act in id order and the network delivers in send
   order. A voter that receives several RequestVotes on the same tick grants
   the one from the lowest id. All voters therefore back the same candidate.
"""
from __future__ import annotations

from fractions import Fraction
from math import comb, inf


def _width(lo: int, hi: int) -> int:
    return hi - lo + 1


def expected_min(k: int, lo: int, hi: int) -> float:
    """Mean of the smallest of k independent timeouts drawn from lo..hi.

    E[min] = lo + sum over t in (lo, hi] of P(all k draws >= t)."""
    w = _width(lo, hi)
    return lo + sum(((hi - t + 1) / w) ** k for t in range(lo + 1, hi + 1))


def majority(n: int) -> int:
    return n // 2 + 1


def _first_term_outcomes(n: int, lo: int, hi: int, L: int):
    """Every way the first term of a cold start can go, with its probability.

    Let m be the earliest timer. Every node whose timer is below m + L stands
    in term 1 before any RequestVote reaches it; call their number k. The
    other n - k nodes all vote for the lowest-id candidate that stood at m
    (fact 2), which wins if 1 + (n - k) reaches a majority. Then the election
    ends at m + 3L (RequestVote out, votes back, first heartbeat out), and it
    costs 4(n-1) messages for the winner plus 2(n-1) for each rival: its
    RequestVotes and their refusals.

    Yields (probability, m, k, won).
    """
    w = _width(lo, hi)
    for m in range(lo, hi + 1):
        span = min(L, hi - m + 1)                 # timer values m .. m+span-1
        q = (hi - (m + L) + 1) / w if m + L <= hi else 0.0
        for k in range(1, n + 1):
            # k draws in [m, m+span-1], at least one exactly at m, rest >= m+L
            p = comb(n, k) * ((span / w) ** k - ((span - 1) / w) ** k) * q ** (n - k)
            if p > 0.0:
                yield p, m, k, 1 + (n - k) >= majority(n)


def cold_start(n: int, lo: int, hi: int, L: int) -> dict:
    """First election of a cluster of n nodes that all start at tick 0.

    Returns the probability that more than one node stands, the probability
    that no one wins the first term (split vote), and the expected election
    time and messages given that the first term does elect a leader.
    """
    p_extra = p_split = p_ok = e_time = e_msgs = 0.0
    for p, m, k, won in _first_term_outcomes(n, lo, hi, L):
        if k >= 2:
            p_extra += p
        if won:
            p_ok += p
            e_time += p * (m + 3 * L)
            e_msgs += p * (4 * (n - 1) + 2 * (n - 1) * (k - 1))
        else:
            p_split += p
    return {
        "p_extra_candidate": p_extra,
        "p_split": p_split,
        "time": e_time / p_ok,
        "messages": e_msgs / p_ok,
    }


def cold_start_distribution(n: int, lo: int, hi: int, L: int) -> dict:
    """The whole distribution, not just the mean: probability of each
    election time and of each message count, given that the first term
    elects a leader."""
    time: dict[int, float] = {}
    msgs: dict[int, float] = {}
    p_ok = 0.0
    for p, m, k, won in _first_term_outcomes(n, lo, hi, L):
        if not won:
            continue
        p_ok += p
        time[m + 3 * L] = time.get(m + 3 * L, 0.0) + p
        c = 4 * (n - 1) + 2 * (n - 1) * (k - 1)
        msgs[c] = msgs.get(c, 0.0) + p
    return {"time": {t: v / p_ok for t, v in sorted(time.items())},
            "messages": {c: v / p_ok for c, v in sorted(msgs.items())},
            "p_ok": p_ok}


def _pairs(lo: int, hi: int):
    w = _width(lo, hi)
    p = Fraction(1, w * w)
    for a in range(lo, hi + 1):
        for b in range(lo, hi + 1):
            yield a, b, p


def reelection_3(lo: int, hi: int, L: int, mean_phase: float) -> dict:
    """Re-election in a 3-node cluster after the leader crashes.

    The two survivors received the last heartbeat on the same tick, so their
    timers expire at h + Ua and h + Ub; the crash happens mean_phase ticks
    after h on average. Each needs the other's vote (majority 2 of 3).

    A round succeeds if the two timers are at least L apart: the later node
    receives the RequestVote before it stands (fact 1). Otherwise both stand
    in the same term, each has only its own vote, and the term is lost. Each
    then waits for its new timer, drawn when it stood; the next round starts
    at the earlier of the two, and the offset d between them (0..L-1) is all
    that carries over. So the extra time after a lost round with offset d is

        g(d) = E[min(Ua, d + Ub)] + sum over lost outcomes of P * g(d'),

    a small linear system solved exactly here. A lost round costs 6 messages
    (two RequestVotes each, one to the dead node, and one refusal each); the
    winning round costs 6 as well (RequestVote x2, one vote, heartbeat x2,
    one reply). If no round can ever succeed, the time is infinite.
    """
    # transition from a lost round with offset d
    trans = {d: {} for d in range(L)}       # d -> {d': probability}
    step_time = {d: Fraction(0) for d in range(L)}
    for d in range(L):
        for a, b, p in _pairs(lo, hi):
            step_time[d] += p * min(a, d + b)
            gap = abs(d + b - a)
            if gap < L:
                trans[d][gap] = trans[d].get(gap, 0) + p

    # first round, from the heartbeat
    first_lost = {}
    first_min = Fraction(0)
    for a, b, p in _pairs(lo, hi):
        first_min += p * min(a, b)
        gap = abs(a - b)
        if gap < L:
            first_lost[gap] = first_lost.get(gap, 0) + p
    p_first_split = sum(first_lost.values(), Fraction(0))

    # solve x = c + A x for g (time) and r (number of lost rounds)
    g = _solve(trans, step_time, L)
    r = _solve(trans, {d: sum(trans[d].values(), Fraction(0)) for d in range(L)}, L)
    if g is None:
        return {"p_split": float(p_first_split), "time": inf, "messages": inf,
                "lost_rounds": inf}
    extra_time = sum(p * g[d] for d, p in first_lost.items())
    lost_rounds = sum(p * (1 + r[d]) for d, p in first_lost.items())
    return {
        "p_split": float(p_first_split),
        "time": float(first_min) - mean_phase + float(extra_time) + 3 * L,
        "lost_rounds": float(lost_rounds),
        "messages": 6 + 6 * float(lost_rounds),
    }


def _solve(trans, const, L):
    """Solve x = const + A x exactly, A[d][d'] = trans[d][d']. None if singular."""
    size = L
    a = [[(1 if i == j else 0) - trans[i].get(j, 0) for j in range(size)] for i in range(size)]
    b = [const[i] for i in range(size)]
    # Gauss-Jordan elimination over fractions
    for col in range(size):
        pivot = next((r for r in range(col, size) if a[r][col] != 0), None)
        if pivot is None:
            return None
        a[col], a[pivot] = a[pivot], a[col]
        b[col], b[pivot] = b[pivot], b[col]
        for r in range(size):
            if r != col and a[r][col] != 0:
                f = a[r][col] / a[col][col]
                a[r] = [x - f * y for x, y in zip(a[r], a[col])]
                b[r] -= f * b[col]
    return {i: b[i] / a[i][i] for i in range(size)}
