"""One correct election, printed message by message and drawn as a
space-time diagram.

    python experiments/example_trace.py            # 3 replicas, seed 1
    python experiments/example_trace.py --crash    # then crash the leader

Writes results/example_trace.txt (or example_trace_crash.txt) and, for the
plain election, results/example_spacetime.png.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "third_party" / "raft-py"))
sys.path.insert(0, str(ROOT / "experiments"))

import settings as S                                              # noqa: E402
from instrument import converged_leader, leaders_by_term, safety_violations  # noqa: E402
from runner import build_cluster, step                            # noqa: E402

SHORT = {"RequestVote": "RequestVote",
         "RequestVoteReply": "VoteReply",
         "AppendEntries": "AppendEntries (heartbeat)",
         "AppendEntriesReply": "AppendEntriesReply"}


def describe(node) -> str:
    return f"node {node.id}: {node.role.value:<9} term {node.current_term}"


def run(replicas: int, seed: int, crash: bool, lines: list[str]):
    net, nodes, leader_log = build_cluster(replicas, seed)
    say = lines.append
    roles_seen: list[tuple[int, int, str, int]] = []   # (tick, node, role, term)

    say(f"{replicas} replicas, seed {seed}, latency {S.LATENCY} ticks, "
        f"election timeout {S.ELECTION_TIMEOUT}, heartbeat {S.HEARTBEAT_INTERVAL}")
    say("Election deadlines drawn at start: " +
        ", ".join(f"node {n.id} -> t={n._election_deadline}" for n in nodes))
    say("")

    def advance_until(live, above_term):
        seen = len(net.events)
        roles = {n.id: (n.role, n.current_term) for n in nodes}
        while net.now < S.MAX_TICKS:
            step(net, nodes)
            # A node changes role while handling its inbox and only then
            # sends, so role changes are printed before the tick's messages.
            for n in nodes:
                if roles[n.id] != (n.role, n.current_term):
                    say(f"t={net.now:4d}  * {describe(n)}")
                    roles[n.id] = (n.role, n.current_term)
                    roles_seen.append((net.now, n.id, n.role.value, n.current_term))
            for e in net.events[seen:]:
                if e.outcome == "sent":
                    say(f"t={e.time:4d}  {e.src} -> {e.dst}  {SHORT[e.kind]:<26} term {e.term}")
                elif e.outcome == "dropped_at_send":
                    say(f"t={e.time:4d}  {e.src} -> {e.dst}  {SHORT[e.kind]:<26} DROPPED (unreachable)")
                elif e.outcome == "dropped_in_flight":
                    say(f"t={e.at:4d}  {e.src} -> {e.dst}  {SHORT[e.kind]:<26} "
                        f"DROPPED in flight (sent at t={e.time})")
            seen = len(net.events)
            leader = converged_leader(live)
            if leader is not None and leader.current_term > above_term:
                return leader
        return None

    leader = advance_until(nodes, 0)
    converged_at = net.now
    say("")
    say(f"Converged at t={net.now}: node {leader.id} leads term {leader.current_term}, "
        f"every follower names it as leader.")

    if crash:
        crash_at = net.now + S.CRASH_DELAY
        while net.now < crash_at:
            step(net, nodes)
        net.isolate(leader.id)
        say("")
        say(f"t={net.now:4d}  CRASH: node {leader.id} isolated from all peers "
            f"(heartbeats between t={crash_at - S.CRASH_DELAY} and now not shown)")
        say("")
        live = [n for n in nodes if n.id != leader.id]
        old = leader
        leader = advance_until(live, old.current_term)
        say("")
        say(f"Re-converged at t={net.now}: node {leader.id} leads term {leader.current_term}.")
        say(f"Node {old.id} still believes it leads term {old.current_term}; it cannot hear the "
            f"new leader. Two leaders exist at once, but in different terms, which Raft allows.")

    say("")
    say(f"Election safety (at most one leader per term): "
        f"{'holds' if not safety_violations(leader_log) else 'VIOLATED'}; leaders by term = "
        f"{ {t: sorted(ids) for t, ids in sorted(leaders_by_term(leader_log).items())} }")
    return net, nodes, roles_seen, converged_at


def draw_spacetime(net, nodes, roles_seen, converged_at, out: Path) -> None:
    """Space-time diagram of the first election: one horizontal line per
    node, one arrow per message from its send tick to its delivery tick."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D

    colours = {"RequestVote": "#257de0", "RequestVoteReply": "#f47230",
               "AppendEntries": "#00a888", "AppendEntriesReply": "#6a4ce2"}
    labels = {"RequestVote": "RequestVote", "RequestVoteReply": "vote granted",
              "AppendEntries": "AppendEntries (heartbeat)",
              "AppendEntriesReply": "AppendEntries reply"}
    first = min(e.time for e in net.events)
    start, end = first - 3, converged_at + 3
    y = {n.id: len(nodes) - i for i, n in enumerate(nodes)}

    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10})
    fig, ax = plt.subplots(figsize=(10, 3.0), dpi=200)
    for n in nodes:
        ax.hlines(y[n.id], start, end, color="#9a9a9a", linewidth=1.2, zorder=1)
        ax.text(start - 0.4, y[n.id], f"node {n.id}", ha="right", va="center", fontsize=10)
        ax.text(start + 0.1, y[n.id] + 0.12, f"timer {n.id}: {first_deadline[n.id]}",
                fontsize=8, color="#666666")

    for e in net.events:
        if e.outcome != "delivered" or e.time > converged_at:
            continue
        ax.annotate("", xy=(e.at, y[e.dst]), xytext=(e.time, y[e.src]),
                    arrowprops={"arrowstyle": "-|>", "color": colours[e.kind], "lw": 1.6,
                                "shrinkA": 0, "shrinkB": 0}, zorder=3)
    in_flight = [e for e in net.events if e.outcome == "sent" and e.time == converged_at]
    for e in in_flight:
        ax.annotate("", xy=(e.time + S.LATENCY, y[e.dst]), xytext=(e.time, y[e.src]),
                    arrowprops={"arrowstyle": "-|>", "color": colours[e.kind], "lw": 1.6,
                                "linestyle": (0, (2, 2)), "shrinkA": 0, "shrinkB": 0}, zorder=3)

    for t, node, role, term in roles_seen:
        if t > converged_at:
            continue
        ax.plot(t, y[node], "o", color="#191919", markersize=4.5, zorder=4)
        # arrows leave the top line downwards and reach the others from above,
        # so the label goes where no arrow passes
        above = y[node] == len(nodes)
        ax.annotate(f"{role} T{term}", (t, y[node]), xytext=(-2 if above else 2, 7 if above else -11),
                    textcoords="offset points", fontsize=8, color="#191919",
                    ha="right" if above else "left")

    ax.axvline(converged_at, color="#191919", linewidth=1, linestyle=(0, (4, 3)), zorder=0)
    ax.text(converged_at + 0.15, len(nodes) + 0.45, "every node follows node "
            f"{converged_leader(nodes).id}", fontsize=8.5, va="center")
    ax.set_xlim(start - 0.3, end)
    ax.set_ylim(0.4, len(nodes) + 0.65)
    ax.set_yticks([])
    ax.set_xticks(range(start, end + 1))
    ax.set_xlabel(f"tick (nothing is sent before t={first}: every node is waiting for its timer)")
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    handles = [Line2D([], [], color=c, linewidth=2, label=labels[k]) for k, c in colours.items()]
    handles.append(Line2D([], [], color="#666666", linewidth=2, linestyle=(0, (2, 2)),
                          label="sent, still in flight"))
    ax.legend(handles=handles, loc="upper center", bbox_to_anchor=(0.5, -0.32), ncol=5,
              frameon=False, fontsize=8.5)
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


first_deadline: dict[int, int] = {}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--replicas", type=int, default=3)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--crash", action="store_true")
    args = p.parse_args()

    lines: list[str] = []
    probe, probe_nodes, _ = build_cluster(args.replicas, args.seed)
    first_deadline.update({n.id: n._election_deadline for n in probe_nodes})
    net, nodes, roles_seen, converged_at = run(args.replicas, args.seed, args.crash, lines)
    text = "\n".join(lines)
    print(text)
    out = ROOT / "results" / ("example_trace_crash.txt" if args.crash else "example_trace.txt")
    out.parent.mkdir(exist_ok=True)
    out.write_text(text + "\n")
    if not args.crash:
        draw_spacetime(net, nodes, roles_seen, converged_at, ROOT / "results" / "example_spacetime.png")


if __name__ == "__main__":
    main()
