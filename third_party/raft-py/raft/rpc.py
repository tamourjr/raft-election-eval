"""Raft RPC message types (Ongaro 2014, Figure 2)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RequestVote:
    """Invoked by candidates to gather votes (section 5.2)."""
    term: int            # candidate's term
    candidate_id: int    # candidate requesting vote
    last_log_index: int  # index of candidate's last log entry
    last_log_term: int   # term of candidate's last log entry


@dataclass(frozen=True)
class RequestVoteReply:
    term: int            # currentTerm of replier, for candidate to update itself
    vote_granted: bool   # true means candidate received vote
    voter_id: int        # who replied


@dataclass(frozen=True)
class AppendEntries:
    """Invoked by leader to replicate log entries and as heartbeat (section 5.3).

    An empty `entries` list is the heartbeat case.
    """
    term: int                    # leader's term
    leader_id: int               # so follower can redirect clients
    prev_log_index: int          # index of log entry immediately preceding new ones
    prev_log_term: int           # term of prev_log_index entry
    entries: tuple = field(default_factory=tuple)  # log entries to store
    leader_commit: int = 0       # leader's commitIndex


@dataclass(frozen=True)
class AppendEntriesReply:
    term: int            # currentTerm of replier
    success: bool        # true if follower contained entry matching prev_log_*
    follower_id: int     # who replied
    # Hint for the leader's nextIndex on failure - speeds up log catch-up.
    match_index: int = 0  # last log index now matching leader (for nextIndex bookkeeping)


# Type alias used for in-flight messages on the network.
Message = Any
