---
title: "Raft Leader Election under Cluster Growth and Leader Loss"
author: "Aya Muhammed, Group 11. SDIS 2026-2027, Simulation of Distributed Algorithms, Assignment 9"
---

**Repository:** `github.com/tamourjr/raft-election-eval`  **Reused implementation:** `sauloduttra/raft-py` at commit `22a7f69`, unmodified

## 1. Question and hypothesis

Raft keeps a group of replicas consistent by letting exactly one of them lead
at a time. Before it can do anything useful, the group has to agree on who
that leader is, and it has to do it again every time the leader disappears.
This report measures what that agreement costs.

**Research question.** How do cluster size and loss of the leader affect
election convergence?

**Hypothesis.** A larger cluster raises the message cost of an election in
proportion to its size but does not make it slower, and losing the leader
costs about one election timeout. The reasoning: every message round goes to
every peer, so going from 3 to 5 replicas should double the messages. But an
election starts when the *first* of n random timers expires, and almost all
of an election is spent waiting for that, so more replicas should if anything
be slightly faster, and a re-election after a crash should take about as long
as a cold start, with fewer messages because fewer peers are alive.

## 2. The algorithm

Every replica is a *follower*, a *candidate* or the *leader*. Time is divided
into *terms*, numbered 1, 2, 3, and each term has at most one leader.

1. A follower expects a heartbeat (an empty AppendEntries) from the leader. If
   none arrives within its *election timeout*, a random value between 150 and
   300 ticks, it assumes the leader is gone.
2. It becomes a candidate: it moves to the next term, votes for itself and
   sends RequestVote to every other replica.
3. A replica grants its vote if it has not voted in that term yet and the
   candidate's log is at least as up to date as its own. One vote per term.
4. A candidate with votes from a majority becomes leader and at once sends
   AppendEntries to all. Each follower learns the leader's identity from it.
5. Any message carrying a higher term makes the receiver step down to
   follower in that term. A candidate that gets no majority waits for a new
   random timeout and tries again in the next term.

**Why it is correct.** A leader needs a majority, and every replica votes at
most once per term. Any two majorities of the same cluster share at least one
replica, and that replica cannot have voted for both candidates. So two
leaders can never be elected in the same term. The argument does not depend
on timing; timing only decides how fast an election finishes.

**Cost.** A clean election is four rounds to n−1 peers: RequestVote, the
replies, the first AppendEntries and its replies, so 4(n−1) messages, linear
in n. The rounds run in parallel, so after the first timeout the election
takes three one-way message delays whatever the size. The expensive part is
the wait: the first timer to expire is the smallest of n random values, whose
mean for a uniform range [a, b] is about a + (b−a)/(n+1), smaller for larger n.
If two candidates split the votes so nobody reaches a majority, the term is
lost and the wait is paid again; random timeouts make that unlikely.

## 3. Implementation and setup

**Reused code.** I used **raft-py** (S. Duttra, v0.1.0, MIT licence), the
starting point suggested in the brief. It follows Figure 2 of the Raft paper
and runs all replicas in one process over a simulated network. I did not
change it: a checksum of every file is kept in the repository, and a test
fails if any file differs from upstream. Its assumptions, which I kept:

- Time is virtual: nothing happens until the simulator advances one *tick*.
  The 150-300 tick timeouts mirror the 150-300 ms of the paper, so a tick can
  be read as about a millisecond. Heartbeats every 50 ticks.
- Every message takes a fixed 2 ticks (the delay of the implementation's own
  demo), is never lost, and each link delivers in order.
- All randomness comes from a seed: a run with the same seed is identical.
- A replica is taken away with `Network.isolate()`, which cuts it off from
  all peers in both directions. This is how the implementation's own
  leader-failure test models a crash. The isolated node keeps running.

**What I added** wraps the simulator without changing its behaviour. Two of
its classes are subclassed, and each override calls the original first and
only records: `RecordingNetwork` logs every message and its outcome (sent,
delivered or dropped), and `RecordingNode` logs every moment a node becomes
leader, by wrapping `_become_leader`, the one place raft-py makes a leader.
The runner advances the world in the same order as raft-py's own test helper
(network, then nodes in id order).

**Runs and pairing.** Every configuration runs with seeds 1 to [[x.runs]].
The brief asks for five; split votes occur in about 2% of re-elections, so a
thousand runs are needed to measure their rate. raft-py seeds node i with
seed·1000 + i, so with the same seed node 1 draws the same timers in every
configuration. The comparisons are therefore *paired* (common random
numbers): the 5-node cluster of seed s is the 3-node cluster of seed s plus
two nodes. I keep this deliberately, as it removes noise from the comparison,
and analyse the differences run by run.

**How time and messages are counted.** Election time is in simulated ticks,
from the start of the window (tick 0, or the crash) until every live replica
is a follower of one leader in one term and names it as leader. A message is
counted when a live replica *sends* it inside the window; no client commands
are sent, so every AppendEntries is a heartbeat. In a cold start, delivered is
lower by exactly the n−1 replies sent on the convergence tick, still in flight. In the
crash scenario, messages to the dead node are sent but dropped, and the
crashed leader's own heartbeats are reported apart. **Correctness:** every
leadership is logged with its term, and a run fails if any term has two
leaders. A test feeds the check a fabricated violation to make sure it fails.

**Theory.** Every prediction in this report is computed exactly from the same
settings (`experiments/theory.py`). It uses two facts about the simulator: a
node handles its inbox before its timer, so a node only stands as a rival if
its timer expires less than one message delay after the first candidate's;
and all voters receive requests in the same order, so they back the same
candidate. Tests check both facts against the simulator for every possible
combination of timer values on small ranges, and check that the formulas
then give exactly the averages the simulator produces.

## 4. A worked example

Three replicas, seed 1. The timers drawn at start are 165, 283 and 277 ticks,
so node 1 expires first. Figure 1 shows every message, drawn from the run.

![Figure 1. The first election of seed 1. Nothing is sent before tick 165. Node 1 stands for term 1, both peers grant their vote, node 1 leads at 169 and its heartbeat reaches everyone at 171.](../results/example_spacetime.png)

Eight messages, 4(n−1), and 171 ticks, of which 165 were waiting for the
first timer and 6 were three message delays. In the `--crash` continuation,
node 1 is cut off at t = 271, node 2's timer expires at t = 492, node 3
votes for it, and by t = 498 node 2 leads term 2. Node 1 still believes it
leads term 1, as it cannot hear anyone: two leaders at once, in different
terms, which is exactly what Raft allows.

## 5. Scenarios and results

| | Replicas | What happens | Window |
|---|---|---|---|
| Baseline | 3 | cold start, normal election | from tick 0 |
| Scenario 1 | 5 | cold start, normal election | from tick 0 |
| Scenario 2 | 3 | leader crashed after the cluster settles | from the crash |

In Scenario 2 the leader is cut off 100 ticks after the cluster settles, plus
0-49 ticks drawn from the seed, so the crash falls at a random point of the
50-tick heartbeat cycle, as in the Raft paper's own experiment.

__MAIN_TABLE__

![Figure 2. Left: election time of every run (1000 dots per scenario), its mean (black) and the prediction (orange). Right: mean control messages per election against the prediction.](../results/comparison.png)

**Messages match theory within their confidence intervals.** A clean election costs
4(n−1): 8 and 16. The means are a little higher, [[main.baseline.msgs_mean:.2f]]
and [[main.scenario_1.msgs_mean:.2f]], and theory predicts that excess
exactly ([[main.baseline.msgs_theory:.2f]] and [[main.scenario_1.msgs_theory:.2f]]).
It comes from rival candidates: a node whose timer expires before the first
RequestVote reaches it stands in the same term, is refused, and costs 2(n−1)
extra messages. This happened in [[main.baseline.extra_rate:.1%]] of baseline
runs and [[main.scenario_1.extra_rate:.1%]] with five replicas, against
predicted [[main.baseline.extra_theory:.1%]] and [[main.scenario_1.extra_theory:.1%]].
A rival costs messages but almost never a round, because the remaining voters
all back the first candidate. Only once in [[x.runs]] baseline runs did all
three nodes stand together and lose the term (predicted
[[main.baseline.split_theory:.2%]]).

**More replicas elect faster, not slower.** The mean drops from
[[main.baseline.time_mean:.1f]] to [[main.scenario_1.time_mean:.1f]] ticks,
against predictions of [[main.baseline.time_theory:.1f]] and
[[main.scenario_1.time_theory:.1f]]. Run by run, the 5-node cluster was
faster in [[paired.all.five_faster:d]] seeds, equal in [[paired.all.equal:d]]
and slower in [[paired.all.five_slower:d]]. Equal means the first timer to
expire belonged to one of the three shared nodes; the two extra nodes can
only bring that moment earlier. The mean gain is [[paired.all.diff_mean:.1f]]
± [[paired.all.diff_ci:.1f]] ticks, predicted [[paired.all.diff_theory:.1f]].
The decomposition shows why: waiting for the first timer takes
[[main.baseline.wait_mean:.1f]] and [[main.scenario_1.wait_mean:.1f]] ticks,
while the rest stays at about 6 ticks, three message delays, at any size.

**Losing the leader costs one timeout, and a third of the messages are
wasted.** The median re-election takes [[main.scenario_2.time_median:g]] ticks,
close to the baseline median of [[main.baseline.time_median:g]]. Some runs are
shorter than the lowest timeout (minimum [[main.scenario_2.time_min:g]]),
because the survivors' timers started at the last heartbeat, before the crash.
A clean re-election takes 6 messages: the candidate still addresses both
peers, but one is dead, so its RequestVote and heartbeat are lost and only one
reply comes back. The crashed leader, unaware, sent [[main.scenario_2.crashed_sent_mean:.1f]]
heartbeats into the void per window.

**Split votes are almost only a crash problem.** With two survivors, each must vote
for the other. If both timers expire within one message delay, each votes for
itself and the term is lost. Theory gives [[main.scenario_2.split_theory:.2%]]
for the first round; [[x.s2_splits]] of [[x.runs]] runs lost a round
([[main.scenario_2.split_rate:.1%]]), costing [[x.s2_split_min]]-[[x.s2_split_max]]
ticks instead of a median of [[main.scenario_2.time_median:g]]. Including
them, the predicted mean is [[main.scenario_2.time_theory:.1f]] against
[[main.scenario_2.time_mean:.1f]] measured, and [[main.scenario_2.msgs_theory:.2f]]
messages against [[main.scenario_2.msgs_mean:.2f]]. In the full cluster a third
replica breaks such ties; after the crash there is none.

**Correctness.** At most one leader per term held in all [[x.all_runs]] runs
of this report, including every extension. In every Scenario 2 run a
different node won, in a higher term.

**Against the hypothesis.** The part on cluster size holds on both counts:
messages grow linearly and elections get shorter by the amount the minimum of
more timers predicts. The part on leader loss holds for the typical case:
re-election takes about one timeout and fewer messages. It misses the tail:
after a crash, split votes that almost never happen in a full cluster cost a
whole extra timeout in [[main.scenario_2.split_rate:.1%]] of runs.

## 6. Extensions beyond the brief

The three scenarios above are what the brief asks for. Three further sweeps,
with the same code and settings, test the parameters behind the results.

![Figure 3. A and B: cluster sizes 3 to 9, cold start. C: the election timeout ranges of Figure 16 of the Raft paper, applied to Scenario 2. Error bars are 95% confidence intervals; most are smaller than the dots.](../results/extensions.png)

**A. Cluster size from 3 to 9.** Messages rise from [[size.3.msgs_mean:.1f]] to
[[size.9.msgs_mean:.1f]], just above the 4(n−1) line by the predicted share of rivals, and the election time falls from
[[size.3.time_mean:.1f]] to [[size.9.time_mean:.1f]] ticks, every prediction inside the 95%
interval of its measurement. Two points could not show a trend; four show it is
linear in messages and a slowly flattening gain in time, as a + (b−a)/(n+1)
says.

**B. How random must the timeout be?** Section 9.3 of the Raft paper tests
this with the ranges below, crashing the leader within its heartbeat interval,
1000 times per range (100 for the range without randomness). I ran the same ranges on the Scenario 2 set-up.

__TIMEOUT_TABLE__

With no randomness, the two survivors always expire on the same tick, stand
together, lose the term and repeat: no leader in any run within 10,000 ticks,
[[timeout.150-150.rounds_without_leader:.0f]] terms lost each, and theory
says never. One tick of randomness elects eventually, after
[[timeout.150-151.lost_rounds_mean:.1f]] lost rounds on average. Five ticks
already bring the median to [[timeout.150-155.time_median:g]]. Beyond 25 ticks, wider
ranges trade speed for fewer splits: 150-200 has the lowest mean, while 150-300
has the fewest splits and the shortest worst case. The paper reports the same
shape on its own five-server cluster: elections without
randomness took longer than 10 seconds, and with 50 ms of randomness the worst
case over 1000 trials was 513 ms. Here, with 50 ticks, it is
[[timeout.150-200.time_max:g]] ticks. Theory follows the measurements from 158
to almost 1,200 ticks.

**C. How slow may the network be?** The paper requires broadcast time to be
much smaller than the election timeout. Rerunning Scenario 2 with message
delays of 1 to 20 ticks shows why: the first-round split rate rises from
[[latency.1.split_rate:.1%]] to [[latency.20.split_rate:.1%]] (theory
[[latency.1.split_theory:.1%]] to [[latency.20.split_theory:.1%]]), and the mean
re-election time from [[latency.1.time_mean:.0f]] to [[latency.20.time_mean:.0f]] ticks.

**How well does theory hold overall?** Of the [[x.n_compared]] predicted means in
this report (time and messages), [[x.n_outside]] fall outside their 95%
interval, all at the two ends of the delay sweep; two of them share one cause,
extra split votes at 20 ticks. About two are expected by chance alone. Rerun
on [[x.check_seeds]] fresh seeds, both ends land on theory: [[check.20.time_mean:.1f]]
ticks against [[check.20.time_theory:.1f]] and [[check.20.split_rate:.1%]] splits
against [[check.20.split_theory:.1%]] at 20 ticks, [[check.1.msgs_mean:.2f]] messages
against [[check.1.msgs_theory:.2f]] at 1 tick.

## 7. Limitations

- Time is simulated and every message takes exactly 2 ticks. Variable delay
  on a real network widens the window for two candidates to collide; the
  timeout sweep shows how sensitive the split rate is to that window.
- The crash is a network isolation, the simulator's own mechanism. The old
  leader keeps running and sending; its messages are counted apart, so the
  election figures are not affected.
- No client commands were sent, as the brief puts log replication out of
  scope. With empty logs the up-to-date rule never refuses a vote.
- Runs are paired across configurations by design (Section 3). Each
  configuration's mean is still an unbiased estimate; only the comparisons
  are run by run.
- The re-election theory covers 3-node clusters, the case of the brief. One
  run with the 150-151 range had not converged at 10,000 ticks and is left
  out of that row's mean. The cost is measured until the cluster converges;
  the steady heartbeat cost afterwards, 2(n−1) messages every 50 ticks, is not
  included.

## 8. A use in the V2X system

In the V2X system I built earlier, the cloud service has a rule that no
single RSU can apply: two different vehicles braking hard on the same segment
within 30 seconds. That rule needs one owner of the 30-second window. Running
several consumers on the SQS queue would remove the single point of failure
but split the events between them, so no consumer would see both brakes.

Raft fits this. Three replicas of the cloud alert service form a Raft group;
only the elected leader evaluates the cross-RSU rule and publishes alerts to
SNS. Each alert decision goes into the replicated log first, so a new leader
knows which alerts have already gone out and neither repeats nor skips one.
The experiments size the cost: after a crash the service is silent for a
median of [[main.scenario_2.time_median:g]] ticks, about 0.2 s, and at most
[[main.scenario_2.time_max:g]] in [[x.runs]] runs. Against a 30-second window
that is harmless; for the millisecond braking warnings the RSUs raise it is
not, which is why those stay at the edge and Raft stays in the cloud. Five
replicas would survive two failures at twice the control traffic and no
penalty in time, and the timeout range should keep real randomness: the
sweep shows what happens without it.

## 9. Conclusions

The number of replicas sets the message cost of a Raft election: 4(n−1) for a
clean election plus a predictable share of rival candidates, measured to
within its confidence interval at every size. The timeout sets the clock:
almost all of an election is waiting for the first timer, so a larger cluster
is slightly faster. Losing the leader costs one timeout in the usual case,
but removes the replica that breaks ties, so the slow re-elections all come
from split votes, and the randomness of the timeout decides how often they
happen. Safety held in every run, as the majority argument says it must.

## Reused code and use of generative AI

The Raft implementation in `third_party/raft-py` is by S. Duttra (MIT
licence) and is used unchanged. The measurement, runner, theory, analysis and
test code in `experiments/` and `tests/` was written for this assignment with
the help of a generative AI assistant (Claude, Anthropic), which was also used
to help draft and edit this report. I ran the experiments and checked the
results against the theory, and I am responsible for the content.

**References.** D. Ongaro and J. Ousterhout, "In Search of an Understandable
Consensus Algorithm (Extended Version)", 2014, Section 9.3 and Figure 16.
S. Duttra, raft-py v0.1.0, github.com/sauloduttra/raft-py, 2026.
