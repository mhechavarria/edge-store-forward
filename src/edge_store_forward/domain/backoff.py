"""Reconnect backoff: exponential with full jitter and a cap (D18).

Pure policy: no I/O and no clock. It only answers "how long to wait before the
next attempt"; the caller (the forwarder's reconnect logic, T14) turns that
into a deadline on the monotonic clock (D8), so that a wall-clock step does not
trigger or delay a reconnect.

Full jitter (D18a): the delay is uniform in [0, ceiling], where the ceiling
doubles per failed attempt up to `cap_s`. The first connect after start is
jittered too (D18b), which spreads the reconnect times of a fleet that reboots
together after a power cut.
"""

from __future__ import annotations

from typing import Protocol

_NOT_IMPLEMENTED = "T11 not implemented"


class Uniform(Protocol):
    """`random.Random` satisfies it; tests inject a deterministic one."""

    def uniform(self, a: float, b: float) -> float: ...


class Backoff:
    def __init__(self, rng: Uniform, base_s: float = 1.0, cap_s: float = 300.0) -> None:
        self._rng = rng
        self._base = base_s
        self._cap = cap_s
        self._attempt = 0

    def first_delay(self) -> float:
        """Delay before the first connect after start: uniform in [0, base] (D18b).
        It does not count as a failed attempt."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def next_delay(self) -> float:
        """Delay after a failed attempt: uniform in [0, min(cap, base * 2**n)],
        where n counts the failures since the last reset (D18a)."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def reset(self) -> None:
        """After a successful connect: the next failure starts from `base` again."""
        raise NotImplementedError(_NOT_IMPLEMENTED)
