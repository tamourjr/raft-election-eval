"""Raft replicated log.

Convention: log indices are **1-based** (Ongaro 2014, Figure 2). Index 0 is
the sentinel "before-first" position. last_index() == 0 means the log is empty.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class LogEntry:
    term: int            # term when the entry was received by the leader
    command: Any         # state-machine command (opaque to Raft)


class Log:
    """Append-only-by-the-leader, possibly truncated-by-the-leader log."""

    def __init__(self) -> None:
        # _entries[i] corresponds to log index (i+1) since we are 1-based.
        self._entries: list[LogEntry] = []

    # --- size / indexing -----------------------------------------------------

    def last_index(self) -> int:
        return len(self._entries)

    def last_term(self) -> int:
        return self._entries[-1].term if self._entries else 0

    def term_at(self, index: int) -> int:
        """Return the term of the entry at 1-based `index`, or 0 if index==0."""
        if index == 0:
            return 0
        if index < 1 or index > len(self._entries):
            raise IndexError(f"log index {index} out of range [1, {len(self._entries)}]")
        return self._entries[index - 1].term

    def get(self, index: int) -> LogEntry:
        if index < 1 or index > len(self._entries):
            raise IndexError(f"log index {index} out of range")
        return self._entries[index - 1]

    def slice_from(self, start_index: int) -> list[LogEntry]:
        """Entries from `start_index` (1-based) to the end."""
        if start_index < 1:
            start_index = 1
        return list(self._entries[start_index - 1:])

    # --- mutation ------------------------------------------------------------

    def append(self, entry: LogEntry) -> int:
        """Append a new entry and return its (1-based) index."""
        self._entries.append(entry)
        return len(self._entries)

    def truncate_from(self, index: int) -> None:
        """Delete all entries with index >= `index` (1-based)."""
        if index < 1:
            self._entries.clear()
            return
        del self._entries[index - 1:]

    # --- raft invariant helpers ---------------------------------------------

    def matches(self, index: int, term: int) -> bool:
        """True iff the entry at `index` exists and has the given `term`.
        Index 0 always matches term 0 (sentinel)."""
        if index == 0:
            return term == 0
        if index < 1 or index > len(self._entries):
            return False
        return self._entries[index - 1].term == term

    def __len__(self) -> int:
        return len(self._entries)

    def __repr__(self) -> str:
        return f"Log(len={len(self._entries)}, last_term={self.last_term()})"
