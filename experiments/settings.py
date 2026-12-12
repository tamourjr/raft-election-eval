"""Experiment settings. Every run of every experiment reads from here.

Timing values are the defaults of the reused implementation (raft/node.py),
so the protocol runs exactly as its authors configured it. The link latency
is the value used in the implementation's own demo (examples/demo.py).
"""

# Simulated time is counted in ticks. The timeouts follow the 150-300 ms
# range of the Raft paper, so a tick can be read as roughly one millisecond.
ELECTION_TIMEOUT = (150, 300)   # follower waits a random value in this range
HEARTBEAT_INTERVAL = 50         # leader sends AppendEntries this often
LATENCY = 2                     # one-way delay of every message, fixed

# Seeds 1..RUNS are used for every configuration. The brief asks for at least
# five runs. Split votes happen in about 2% of re-elections, so a thousand
# runs are needed to see them often enough to compare their rate with theory,
# the same number of trials the Raft paper used for its Figure 16.
RUNS = 1000

# The leader is crashed a fixed 100 ticks after the cluster has settled, plus
# a random 0-49 ticks drawn from the run's seed. Heartbeats arrive every 50
# ticks, so the random part spreads the crash evenly over one heartbeat
# period instead of always hitting the same point of the cycle.
CRASH_DELAY = 100
CRASH_JITTER = HEARTBEAT_INTERVAL

# Safety limit. A run that has not converged by then is recorded as not
# converged rather than looping forever. 10,000 ticks is about fifty election
# timeouts, and matches the "longer than 10 seconds" the Raft paper reports
# for elections without randomness.
MAX_TICKS = 10_000

# The three configurations the brief asks for.
SCENARIOS = {
    "baseline":   {"replicas": 3, "crash_leader": False},
    "scenario_1": {"replicas": 5, "crash_leader": False},
    "scenario_2": {"replicas": 3, "crash_leader": True},
}

LABELS = {
    "baseline":   "Baseline\n3 replicas",
    "scenario_1": "Scenario 1\n5 replicas",
    "scenario_2": "Scenario 2\n3 replicas,\nleader crash",
}

# Extension A, beyond the brief: more cluster sizes, cold start.
SIZE_SWEEP = [3, 5, 7, 9]

# Extension B, beyond the brief: the timeout ranges of Figure 16 (top) of the
# Raft paper, applied to the Scenario 2 set-up (3 replicas, leader crashed).
TIMEOUT_SWEEP = [(150, 150), (150, 151), (150, 155), (150, 175), (150, 200), (150, 300)]

# Extension C, beyond the brief: the one-way message delay, on the Scenario 2
# set-up with the default timeouts. The Raft paper's timing requirement is
# broadcast time << election timeout; this sweep shows what that buys.
LATENCY_SWEEP = [1, 2, 5, 10, 20]

# Confirmation runs. With many configurations at 95% confidence, about one in
# twenty means falls outside its interval by chance alone. The two ends of the
# delay sweep are rerun on 10,000 fresh seeds (1001-11000), not used anywhere
# else, to tell chance from a fault in the theory.
CHECK_LATENCIES = [1, 20]
CHECK_SEEDS = range(1001, 11001)
