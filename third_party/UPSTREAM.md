# Reused implementation

`raft-py/` is a copy of https://github.com/sauloduttra/raft-py at commit
`22a7f69e4e4d2cd60d37cfe18ec5451511744ec7` (v0.1.0, 23 May 2026, Saulo Duttra),
MIT licence (see `raft-py/LICENSE`). It is the starting point suggested in the
assignment brief.

The copy is unmodified. `raft-py.sha256` holds the checksum of every file as
cloned, and `tests/test_experiments.py` fails if any of them has changed.
All measurement code is in `experiments/` and only subclasses or reads the
classes in this folder.
