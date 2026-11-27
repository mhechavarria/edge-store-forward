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



class Uniform(Protocol):
    """`random.Random` satisfies it; tests inject a deterministic one."""

    def uniform(self, a: float, b: float) -> float: ...


class Backoff:
    def __init__(self, rng: Uniform, base_s: float = 1.0, cap_s: float = 300.0) -> None:
        if not 0 < base_s <= cap_s:
            raise ValueError(f"need 0 < base_s <= cap_s, got {base_s}, {cap_s}")
        self._rng = rng
        self._base = base_s
        self._cap = cap_s
        self._ceiling = base_s  # doubles per failure, stops at the cap: never overflows

    def first_delay(self) -> float:
        """Delay before the first connect after start: uniform in [0, base] (D18b).
        It does not count as a failed attempt."""
        return self._rng.uniform(0.0, self._base)

    def next_delay(self) -> float:
        """Delay after a failed attempt: uniform in [0, min(cap, base * 2**n)],
        where n counts the failures since the last reset (D18a). The ceiling is
        kept, not recomputed from n, so any positive base reaches the cap and
        a long outage cannot overflow."""
        ceiling = self._ceiling
        self._ceiling = min(self._cap, ceiling * 2)
        return self._rng.uniform(0.0, ceiling)

    def reset(self) -> None:
        """After a successful connect: the next failure starts from `base` again."""
        self._ceiling = self._base
