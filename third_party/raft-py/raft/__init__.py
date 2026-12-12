"""raft-py - Pure-Python Raft consensus (Ongaro 2014) with a simulated network.

The public surface is intentionally small:

    from raft import Node, Network, Role

    network = Network(node_ids=[1, 2, 3, 4, 5])
    nodes = [Node(i, peers=[j for j in network.node_ids if j != i],
                  network=network) for i in network.node_ids]
    # run the world
    for _ in range(1000):
        network.tick()
        for n in nodes:
            n.tick()
"""
from raft.log import Log, LogEntry
from raft.network import Network
from raft.node import Node, Role
from raft.rpc import (
    AppendEntries,
    AppendEntriesReply,
    RequestVote,
    RequestVoteReply,
)

__all__ = [
    "Log",
    "LogEntry",
    "Network",
    "Node",
    "Role",
    "RequestVote",
    "RequestVoteReply",
    "AppendEntries",
    "AppendEntriesReply",
]

__version__ = "0.1.0"
