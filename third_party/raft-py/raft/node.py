"""Raft node state machine.

Follows Ongaro 2014, *In Search of an Understandable Consensus Algorithm*,
Figure 2 verbatim:

  - Followers respond to RPCs; if no heartbeat by election timeout -> Candidate
  - Candidates: increment term, vote self, RequestVote to all peers.
      -> majority votes  =>  Leader
      -> AppendEntries with higher term  =>  Follower
      -> election timeout again  =>  new election
  - Leaders: send heartbeats, replicate log entries, advance commitIndex
    when a majority of matchIndex covers the entry AND the entry is of the
    current term (the *current-term commit rule*, section 5.4.2).

All randomness (election timeout) is drawn from a per-node RNG seeded
deterministically -> tests reproduce exactly.
"""
from __future__ import annotations

import random
from enum import Enum
from typing import Any

from raft.log import Log, LogEntry
from raft.network import Network
from raft.rpc import (
    AppendEntries,
    AppendEntriesReply,
    RequestVote,
    RequestVoteReply,
)


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


# Default timing (in virtual ticks). Election timeouts are randomized in this
# range; heartbeats are fixed and must be << min election timeout.
DEFAULT_ELECTION_TIMEOUT = (150, 300)
DEFAULT_HEARTBEAT_INTERVAL = 50


class Node:
    """One Raft node. Construct, then drive forward with .tick()."""

    def __init__(self, node_id: int, peers: list[int], network: Network,
                 election_timeout: tuple[int, int] = DEFAULT_ELECTION_TIMEOUT,
                 heartbeat_interval: int = DEFAULT_HEARTBEAT_INTERVAL,
                 seed: int = 0) -> None:
        self.id: int = node_id
        self.peers: list[int] = list(peers)
        self.net: Network = network

        # --- Persistent state (Figure 2) -----------------------------------
        self.current_term: int = 0
        self.voted_for: int | None = None
        self.log: Log = Log()

        # --- Volatile state ------------------------------------------------
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.role: Role = Role.FOLLOWER
        self.leader_id: int | None = None

        # --- Leader-only state --------------------------------------------
        # nextIndex[i] = index of the next log entry to send to peer i
        # matchIndex[i] = highest index known to be replicated on peer i
        self.next_index: dict[int, int] = {}
        self.match_index: dict[int, int] = {}

        # --- Election bookkeeping -----------------------------------------
        self.votes_received: set[int] = set()
        self.rng: random.Random = random.Random(seed * 1000 + node_id)
        self._election_timeout_range = election_timeout
        self._heartbeat_interval = heartbeat_interval
        self._election_deadline: int = self._draw_election_deadline()
        self._next_heartbeat: int = 0

        # --- State machine ------------------------------------------------
        # Applied commands. In a real system this would be the in-memory
        # state of whatever service Raft is replicating (key-value store, etc.)
        self.state_machine: list[Any] = []

    # ========================================================================
    #  Public API
    # ========================================================================

    def tick(self) -> None:
        """Drive the node forward one virtual time unit."""
        # 1. Drain inbox and process every message.
        for msg in self.net.deliver_to(self.id):
            self._handle_message(msg)

        now = self.net.now

        # 2. Time-driven transitions.
        if self.role == Role.LEADER:
            if now >= self._next_heartbeat:
                self._broadcast_append_entries()
                self._next_heartbeat = now + self._heartbeat_interval
        else:
            if now >= self._election_deadline:
                self._start_election()

        # 3. Apply newly-committed entries to the state machine.
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log.get(self.last_applied)
            self.state_machine.append(entry.command)

    def submit(self, command: Any) -> bool:
        """Client submits a command. Only leaders accept; returns True on accept.
        For a real impl this would return a future, here we just append."""
        if self.role != Role.LEADER:
            return False
        self.log.append(LogEntry(term=self.current_term, command=command))
        # Update our own match_index so the majority calc includes us
        self.match_index[self.id] = self.log.last_index()
        # Trigger immediate replication
        self._broadcast_append_entries()
        return True

    # ========================================================================
    #  Internals - state transitions
    # ========================================================================

    def _become_follower(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = Role.FOLLOWER
        self.leader_id = None
        self._reset_election_deadline()

    def _become_candidate(self) -> None:
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes_received = {self.id}
        self.leader_id = None
        self._reset_election_deadline()

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.id
        # Reinitialize leader state (Figure 2)
        last = self.log.last_index()
        self.next_index = {p: last + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.match_index[self.id] = self.log.last_index()
        self._next_heartbeat = self.net.now  # send heartbeat immediately

    # ========================================================================
    #  Election
    # ========================================================================

    def _start_election(self) -> None:
        self._become_candidate()
        rv = RequestVote(
            term=self.current_term,
            candidate_id=self.id,
            last_log_index=self.log.last_index(),
            last_log_term=self.log.last_term(),
        )
        for peer in self.peers:
            self.net.send(self.id, peer, rv)

    def _handle_request_vote(self, rv: RequestVote) -> None:
        # Rule: if RPC has term > currentTerm, step down
        if rv.term > self.current_term:
            self._become_follower(rv.term)

        grant = False
        if rv.term == self.current_term:
            # Have we already voted for someone else this term?
            already_voted = self.voted_for is not None and self.voted_for != rv.candidate_id
            # Is candidate's log at least as up-to-date as ours? (section 5.4.1)
            our_last_term = self.log.last_term()
            our_last_index = self.log.last_index()
            up_to_date = (rv.last_log_term > our_last_term) or (
                rv.last_log_term == our_last_term and rv.last_log_index >= our_last_index
            )
            if not already_voted and up_to_date:
                grant = True
                self.voted_for = rv.candidate_id
                self._reset_election_deadline()

        self.net.send(self.id, rv.candidate_id, RequestVoteReply(
            term=self.current_term,
            vote_granted=grant,
            voter_id=self.id,
        ))

    def _handle_request_vote_reply(self, rvr: RequestVoteReply) -> None:
        if rvr.term > self.current_term:
            self._become_follower(rvr.term)
            return
        if self.role != Role.CANDIDATE or rvr.term != self.current_term:
            return
        if rvr.vote_granted:
            self.votes_received.add(rvr.voter_id)
            if len(self.votes_received) >= self._majority():
                self._become_leader()

    # ========================================================================
    #  Log replication
    # ========================================================================

    def _broadcast_append_entries(self) -> None:
        for peer in self.peers:
            self._send_append_entries(peer)

    def _send_append_entries(self, peer: int) -> None:
        ni = self.next_index[peer]
        prev_index = ni - 1
        prev_term = self.log.term_at(prev_index)
        entries = tuple(self.log.slice_from(ni))
        ae = AppendEntries(
            term=self.current_term,
            leader_id=self.id,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=self.commit_index,
        )
        self.net.send(self.id, peer, ae)

    def _handle_append_entries(self, ae: AppendEntries) -> None:
        # Step down if we see a higher term
        if ae.term > self.current_term:
            self._become_follower(ae.term)

        success = False
        match_idx = 0

        if ae.term == self.current_term:
            # Valid leader for this term; reset election timer
            self._become_follower(self.current_term)
            self.leader_id = ae.leader_id

            # Log matching: prev_log_index/term must match locally
            if self.log.matches(ae.prev_log_index, ae.prev_log_term):
                # Append entries, dropping conflicts
                idx = ae.prev_log_index
                for entry in ae.entries:
                    idx += 1
                    if idx <= self.log.last_index():
                        existing = self.log.get(idx)
                        if existing.term != entry.term:
                            # Conflict -> truncate and re-append from here
                            self.log.truncate_from(idx)
                            self.log.append(entry)
                    else:
                        self.log.append(entry)
                success = True
                match_idx = ae.prev_log_index + len(ae.entries)

                # Advance commit index per leader
                if ae.leader_commit > self.commit_index:
                    self.commit_index = min(ae.leader_commit, self.log.last_index())

        self.net.send(self.id, ae.leader_id, AppendEntriesReply(
            term=self.current_term,
            success=success,
            follower_id=self.id,
            match_index=match_idx,
        ))

    def _handle_append_entries_reply(self, r: AppendEntriesReply) -> None:
        if r.term > self.current_term:
            self._become_follower(r.term)
            return
        if self.role != Role.LEADER or r.term != self.current_term:
            return

        if r.success:
            self.match_index[r.follower_id] = max(self.match_index.get(r.follower_id, 0),
                                                  r.match_index)
            self.next_index[r.follower_id] = self.match_index[r.follower_id] + 1
            self._maybe_advance_commit()
        else:
            # Back off and retry. Production code would use a fast-back-off hint;
            # here we just decrement (still correct, just slower convergence).
            self.next_index[r.follower_id] = max(1, self.next_index[r.follower_id] - 1)

    def _maybe_advance_commit(self) -> None:
        """Section 5.4.2: leader can only commit an entry from its current term
        once it sees a majority of matchIndex >= that entry's index.
        Older-term entries get committed transitively (Figure 8 anomaly)."""
        # Find the largest N > commit_index such that majority(match_index >= N)
        # AND log[N].term == current_term.
        last = self.log.last_index()
        for N in range(last, self.commit_index, -1):
            entry_term = self.log.term_at(N)
            if entry_term != self.current_term:
                continue
            replicas = 1 + sum(1 for p in self.peers if self.match_index.get(p, 0) >= N)
            if replicas >= self._majority():
                self.commit_index = N
                break

    # ========================================================================
    #  Dispatch
    # ========================================================================

    def _handle_message(self, msg: Any) -> None:
        if isinstance(msg, RequestVote):
            self._handle_request_vote(msg)
        elif isinstance(msg, RequestVoteReply):
            self._handle_request_vote_reply(msg)
        elif isinstance(msg, AppendEntries):
            self._handle_append_entries(msg)
        elif isinstance(msg, AppendEntriesReply):
            self._handle_append_entries_reply(msg)
        # Unknown messages are silently dropped (forward-compat).

    # ========================================================================
    #  Misc
    # ========================================================================

    def _majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _draw_election_deadline(self) -> int:
        lo, hi = self._election_timeout_range
        return self.net.now + self.rng.randint(lo, hi)

    def _reset_election_deadline(self) -> None:
        self._election_deadline = self._draw_election_deadline()

    def __repr__(self) -> str:
        return (f"Node(id={self.id}, role={self.role.value}, "
                f"term={self.current_term}, log_len={self.log.last_index()}, "
                f"commit={self.commit_index})")
