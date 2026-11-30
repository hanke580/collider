"""Collider: collision-based testing of database engines for narrowing bugs.

A narrowing bug occurs when an engine holds an integer from its interface in a
narrower internal type and handles a value that does not fit differently from
what its documentation specifies. Collider asks each place where an integer
enters the engine (a slot) about a base value N and its partner N + 2^w: a
correct engine tells them apart, so a slot that answers both alike (a
collision) likely narrows the value to w bits.

  values.py     the values: pairs N, N + 2^w and the neighbours of the widths
  surfaces/     the slots: an engine's catalog, its regression tests and a few
                context patterns
  oracles.py    the checkers (collision, monotonic, read-back, equivalence,
                arithmetic) and the guards against false positives
  gate.py       bisection to the value where an answer goes wrong
  report.py     grouping of findings into alarms
  engines.py    adapters that run statements on each engine
  campaign.py   runs every slot through the checkers and writes the record
  cli.py        the command line: python3 -m collider ENGINE ...
"""
