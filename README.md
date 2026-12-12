# Raft leader election: experimental evaluation

SDIS 2026-2027, Simulation of Distributed Algorithms, Assignment 9.
Aya Muhammed, Group 11.

Research question: how do cluster size and loss of the leader affect
election convergence in Raft?

The protocol is not reimplemented. The experiments run an existing,
unmodified Raft simulator, measure it from the outside, and compare every
measurement with an exact prediction computed from the same settings. The
report is `report/raft-election-report.pdf`.

## Reused implementation

`third_party/raft-py/` is [sauloduttra/raft-py](https://github.com/sauloduttra/raft-py),
commit `22a7f69`, MIT licence, the starting point suggested in the brief. It
follows Figure 2 of Ongaro and Ousterhout (2014). See `third_party/UPSTREAM.md`;
a test checks every file against the checksums taken at clone time.

Its main assumptions, which these experiments keep:

- Time is virtual. Nothing happens until the simulator advances one tick.
- Every message takes the same fixed number of ticks (here 2). Nothing is lost
  unless a partition is installed, and each link delivers in send order.
- Election timeouts are drawn uniformly from 150-300 ticks, heartbeats every
  50 ticks. All randomness comes from the seed, so a run is reproducible.
- A node is taken away with `Network.isolate()`, which cuts it off from every
  peer. This is how the implementation's own leader-failure test models a
  crash. The node keeps running but can neither send nor receive.
- State is in memory only. There is no pre-vote and no membership change.

How the measurement code attaches to it: `RecordingNetwork` subclasses
`raft.Network` and `RecordingNode` subclasses `raft.Node`. Each override
calls the original method first and only records what happened (every
message and its outcome; every moment a node becomes leader). The runner
advances the world in the same order as raft-py's own `tests/helpers.py`.

## Repeating the runs

Python 3.10 or later. The simulator, runner and theory use only the standard
library; the analysis needs pandas and matplotlib.

```
pip install -r requirements.txt
python -m pytest tests third_party/raft-py/tests   # 19 + 12 tests
python experiments/runner.py                       # every configuration, 38,000 runs
python experiments/analyse.py                      # tables and figures
python experiments/example_trace.py                # one election, message by message
python experiments/example_trace.py --crash        # the same, then a leader crash
```

`run_all.sh` does all of the above in about a minute.

`raft_experiments.ipynb` is the full study as a notebook, for Colab or
Jupyter: the unchanged simulator, one election message by message, a direct
check of the rule the theory rests on, the scenarios and extensions, a
comparison of whole distributions (not only means) with theory, and every
check in one table at the end. It recomputes everything it shows.

The GitHub Actions workflow in `.github/workflows/reproduce.yml` reruns
everything, executes the notebook, and fails if any number in `results/`
changes.

The report is rebuilt from the results with `python report/render.py` (needs
pandoc, node and Playwright's Chromium). No number in it is typed by hand:
each one is filled in from the files in `results/`.

## What runs

The three configurations of the brief, seeds 1 to 1000 each:

| | Replicas | Event | Window measured |
|---|---|---|---|
| Baseline | 3 | cold start, normal election | from t = 0 |
| Scenario 1 | 5 | cold start, normal election | from t = 0 |
| Scenario 2 | 3 | leader crashed after the cluster settles | from the crash |

In Scenario 2 the leader is crashed 100 ticks after the cluster settles plus
0-49 ticks drawn from the seed, so the crash falls at a random point of the
50-tick heartbeat cycle.

Two extensions beyond the brief, same code and settings:

- A. Cluster size 3, 5, 7 and 9, cold start.
- B. The election timeout ranges of Figure 16 of the Raft paper (150-150 to
  150-300), applied to the Scenario 2 set-up.
- C. The one-way message delay, 1 to 20 ticks, on the Scenario 2 set-up.
- A confirmation run: the two ends of C again on 10,000 fresh seeds
  (1001-11000), to tell chance from a fault in the theory.

All settings are in `experiments/settings.py`.

Runs are paired across configurations. raft-py seeds node i with
seed·1000 + i, so with the same seed node 1 draws the same timers in every
configuration (common random numbers). The analysis compares configurations
run by run (`results/paired.csv`).

## What is measured, and how

- **Election time**, in simulated ticks: from the start of the window until
  every live replica is a follower of one leader in the same term and names
  it as leader. The time until the first RequestVote (waiting for the first
  timer) and until the leader wins are recorded as well.
- **Control messages**: every message a live replica sends inside the
  window. No client commands are submitted, so every AppendEntries is a
  heartbeat. Delivered messages are recorded too: in a cold start they are
  exactly n-1 fewer, the replies sent on the convergence tick. In Scenario 2,
  messages addressed to the crashed node are counted as sent and reported in
  `dropped`; the crashed leader's own heartbeats are reported apart, in
  `sent_by_crashed_node`.
- **Correctness**: election safety, at most one leader per term. Every
  leadership is logged with its term as it happens, and a run fails if any
  term has two leaders. A test feeds the check a fabricated violation.

## Theory

`experiments/theory.py` computes the expected election time, messages, rate
of rival candidates and rate of lost terms exactly, for any cluster size and
timeout range (cold start), and for a 3-node cluster after a leader crash
(including repeated split votes, solved as a small linear system).
`tests/test_theory.py` checks its two assumptions about the simulator
against the simulator itself, for every combination of timer values on
small ranges, and checks that the formulas give exactly the averages the
simulator produces there.

## Results

From `results/summary.md`, `size_summary.md`, `timeout_summary.md` and
`latency_summary.md` (95% confidence intervals):

| Scenario | Runs | Election time, mean [95% CI] | Theory | Median [min-max] | Wait for 1st timeout + rest | Messages, mean [95% CI] | Theory | Rival candidate: measured / theory | Split vote: measured / theory | One leader per term |
|---|---|---|---|---|---|---|---|---|---|---|
| Baseline (3) | 1000 | 192.7 [±1.9] | 193.2 | 185 [156-470] | 186.6 + 6.2 | 8.12 [±0.05] | 8.12 | 2.9% / 3.0% | 0.1% / 0.03% | 1000/1000 |
| Scenario 1 (5) | 1000 | 180.1 [±1.3] | 180.7 | 174 [156-283] | 174.1 + 6.0 | 16.42 [±0.11] | 16.40 | 5.2% / 4.9% | 0.0% / 0.00% | 1000/1000 |
| Scenario 2 (3, leader crash) | 1000 | 186.8 [±3.1] | 185.4 | 180 [107-508] | 177.4 + 9.4 | 6.10 [±0.05] | 6.12 | 1.7% / 2.0% | 1.7% / 1.98% | 1000/1000 |

![comparison](results/comparison.png)

| Replicas | Election time, mean [95% CI] | Theory | Messages, mean [95% CI] | Theory | 4(n-1) | Rival candidate: measured / theory | One leader per term |
|---|---|---|---|---|---|---|---|
| 3 | 192.7 [±1.9] | 193.2 | 8.12 [±0.05] | 8.12 | 8 | 2.9% / 3.0% | 1000/1000 |
| 5 | 180.1 [±1.3] | 180.7 | 16.42 [±0.11] | 16.40 | 16 | 5.2% / 4.9% | 1000/1000 |
| 7 | 173.9 [±1.1] | 174.4 | 24.71 [±0.18] | 24.84 | 24 | 5.6% / 6.8% | 1000/1000 |
| 9 | 170.1 [±0.9] | 170.6 | 33.25 [±0.28] | 33.43 | 32 | 7.4% / 8.6% | 1000/1000 |

| Timeout range | Converged | Re-election time, mean [95% CI] | Theory | Median [max] | Split in 1st round: measured / theory | Lost rounds per run | Messages, mean | Theory | One leader per term |
|---|---|---|---|---|---|---|---|---|---|
| 150-150 | 0/1000 | none within 10,000 ticks | never | - | 100% / 100% | 66 lost, no leader | - | never | 1000/1000 |
| 150-151 | 999/1000 | 1195.2 [±59.3] | 1184.5 | 897 [8540] | 100.0% / 100.0% | 7.07 | 48.41 | 48.00 | 1000/1000 |
| 150-155 | 1000/1000 | 250.5 [±10.8] | 250.7 | 153 [1199] | 44.4% / 44.4% | 0.77 | 10.63 | 10.65 | 1000/1000 |
| 150-175 | 1000/1000 | 159.3 [±4.0] | 159.7 | 143 [770] | 10.2% / 11.2% | 0.12 | 6.73 | 6.76 | 1000/1000 |
| 150-200 | 1000/1000 | 157.9 [±2.9] | 158.3 | 149 [530] | 5.4% / 5.8% | 0.06 | 6.34 | 6.37 | 1000/1000 |
| 150-300 | 1000/1000 | 186.8 [±3.1] | 185.4 | 180 [508] | 1.7% / 2.0% | 0.02 | 6.10 | 6.12 | 1000/1000 |

![extensions](results/extensions.png)

| Message delay (ticks) | Re-election time, mean [95% CI] | Theory | Split in 1st round: measured / theory | Messages, mean | Theory | One leader per term |
|---|---|---|---|---|---|---|
| 1 | 180.8 [±2.6] | 179.7 | 0.2% / 0.7% | 6.01 | 6.04 | 1000/1000 |
| 2 | 186.8 [±3.1] | 185.4 | 1.7% / 2.0% | 6.10 | 6.12 | 1000/1000 |
| 5 | 204.9 [±4.3] | 202.9 | 5.7% / 5.9% | 6.35 | 6.37 | 1000/1000 |
| 10 | 237.0 [±6.3] | 233.3 | 12.2% / 12.2% | 6.87 | 6.83 | 1000/1000 |
| 20 | 313.5 [±9.9] | 299.9 | 27.4% / 24.2% | 8.20 | 7.90 | 1000/1000 |

Of the 34 predicted means above (time and messages), 3 fall outside their 95%
interval, all at the two ends of the delay sweep; about two are expected by
chance. On 10,000 fresh seeds (`results/latency_check_summary.md`):

| Message delay (ticks) | Re-election time, mean [95% CI] | Theory | Split in 1st round: measured / theory | Messages, mean | Theory | One leader per term |
|---|---|---|---|---|---|---|
| 1 | 179.7 [±0.8] | 179.7 | 0.7% / 0.7% | 6.04 | 6.04 | 10000/10000 |
| 20 | 299.5 [±2.9] | 299.9 | 24.0% / 24.2% | 7.88 | 7.90 | 10000/10000 |

## Layout

```
third_party/raft-py/       reused simulator, unmodified (checksums in raft-py.sha256)
experiments/settings.py    every parameter of every run
experiments/instrument.py  recording subclasses, safety check, convergence test
experiments/runner.py      runs every configuration, writes results/*.csv
experiments/theory.py      exact predictions
experiments/analyse.py     summary tables, paired comparison, figures
experiments/example_trace.py
tests/                     checks on the measurement code and on the theory
results/                   per-run data, tables, figures, example traces
report/                    report source (report.md), renderer and the PDF
```

## References

- D. Ongaro and J. Ousterhout, "In Search of an Understandable Consensus
  Algorithm (Extended Version)", 2014. Section 9.3 and Figure 16.
- S. Duttra, raft-py v0.1.0, https://github.com/sauloduttra/raft-py, 2026.
