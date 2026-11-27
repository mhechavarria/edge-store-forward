"""Clock port for stamping messages (D8).

Durations (token bucket, backoff, hysteresis) never use the wall clock: they
use a monotonic clock. The wall clock is only a date: `created_at` says roughly
when a message was produced and is never used to order or time anything. Order
comes from the queue `seq`. `boot_id` and `boottime_ns` are raw fields so the
cloud can correct timestamps taken before the device clock was synced.
"""

from __future__ import annotations

from typing import Protocol


class DeviceClock(Protocol):
    def wall_time(self) -> float:
        """Seconds since the epoch; may be wrong until the clock is synced."""
        ...

    def clock_synced(self) -> bool:
        """True once the wall clock has been synchronized."""
        ...

    def boot_id(self) -> str:
        """Identifier of the current boot; changes on every reboot."""
        ...

    def boottime_ns(self) -> int:
        """Monotonic nanoseconds since boot, including suspend."""
        ...


class MonotonicClock(Protocol):
    """Seconds on a clock that never steps back (D8, D19a).

    Production: `time.monotonic`. Tests: a fake advanced by hand. Used for
    deadlines (reconnect backoff), never for dates.
    """

    def monotonic(self) -> float: ...
