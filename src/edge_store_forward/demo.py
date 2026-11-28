"""Demo entrypoint: two deterministic scenes over the fake broker (T16).

Run as `python -m edge_store_forward.demo cut|priority`. This is an
adapter/entrypoint, not domain: it wires the real `SqliteQueue` (in a temporary
directory), the `FakeBroker`, a simulated clock and a seeded jitter source into
a `Forwarder`, drives it with `step()` calls, and records what happened.

Scenes (T16 design points 1, 2, 4, 5):
  cut       a link cut with a batch partly delivered: the same ids are resent
            on the next generation; the broker records the duplicate and the
            idempotent consumer absorbs it (the fake broker does not dedupe,
            D16h).
  priority  an alert enqueued behind queued logs is delivered through the next
            free window slot, before the remaining queued logs. Strict
            priority only; in-flight logs are not recalled.

Result of one scene: a structured trace (one dict per event, in simulated
time), the idempotent consumer's view, and one counters snapshot. Time is
simulated, so the trace carries no real timestamps and no temp paths. The
`queue_epoch` differs on every run (it names a freshly created database), so
it is the only value, and anything containing it, that is not reproducible.

RED stage: every body below raises NotImplementedError.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

SCENES = ("cut", "priority")

SEED = 0
"""Seed of the jitter source. Provisional: GREEN fixes it and prints the draws;
it is not chosen to hide a draw near zero."""

BOOT_ID = "demo-boot-1"
"""Fixed boot id of the simulated device (T16 point 5)."""

WALL_BASE = 1_000_000_000.0
"""Fixed wall-clock base: `wall_time()` is this plus the simulated time."""


class SimulatedClock:
    """One object for both clock ports (`MonotonicClock` and `DeviceClock`).

    Time moves only through `advance`. `wall_time` is a fixed base plus the
    simulated time, `clock_synced` is True and `boot_id` is fixed (T16 point 5);
    `boottime_ns` comes from the same simulated source. All fields die with the
    process: nothing here is persisted except the stamps the queue copies into
    its own database.
    """

    def monotonic(self) -> float:
        raise NotImplementedError

    def wall_time(self) -> float:
        raise NotImplementedError

    def clock_synced(self) -> bool:
        raise NotImplementedError

    def boot_id(self) -> str:
        raise NotImplementedError

    def boottime_ns(self) -> int:
        raise NotImplementedError

    def advance(self, seconds: float) -> None:
        raise NotImplementedError


class RecordingUniform:
    """Seeded `Uniform` (see `domain.backoff`) that records every call.

    `calls` holds `(low, high, draw)` per call, the draw being the value
    returned to the backoff. The trace reads from this record; no second
    draw is made to log (F98), which would change the sequence.
    """

    def __init__(self, seed: int) -> None:
        raise NotImplementedError

    @property
    def calls(self) -> Tuple[Tuple[float, float, float], ...]:
        raise NotImplementedError

    def uniform(self, a: float, b: float) -> float:
        raise NotImplementedError


@dataclass(frozen=True)
class SceneResult:
    """What one scene produced.

    trace: event dicts in simulated time, each with at least `t` (simulated
        seconds) and `event` (name). Events the tests rely on:
        `enqueue` (`class`); `publish` (device side: the forwarder handed
        `message_id` to the link; `class`, `message_id`, `generation`);
        `delivery` (broker side: the broker received it; same fields);
        `puback_released` (one event per released message id, carrying that
        `message_id`); `backoff_draw` (`low`, `high`, `draw`). A `message_id`
        is `{"device_id", "queue_epoch", "seq"}`. `backoff_draw` events are
        emitted from `rng_calls`, one per call, in order.
    rng_calls: the `RecordingUniform.calls` of the scene, `(low, high, draw)`.
    consumer_view: the distinct message ids the idempotent consumer sees, in
        first-delivery order, in the same dict form.
    counters: the end-of-scene snapshot in five groups: `persistent_queue`
        (includes `queue_epoch`), `configured_limits`, `process_counters`,
        `process_state`, `fake_broker_observation` (`deliveries`,
        `unique_ids`, `duplicate_deliveries`, `stale_pubacks_dropped`).
    """

    trace: List[Dict[str, Any]]
    rng_calls: List[Tuple[float, float, float]]
    consumer_view: List[Dict[str, Any]]
    counters: Dict[str, Dict[str, Any]]


def run_scene(name: str, workdir: str) -> SceneResult:
    """Run scene `name` (one of `SCENES`) with its database under `workdir`.

    `workdir` is only a place for the SQLite file; its path is not part of
    the result.
    """
    raise NotImplementedError


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI: run one scene in a temporary directory, print one JSON line per
    trace event, then the counters line. Returns the exit status."""
    raise NotImplementedError


if __name__ == "__main__":
    raise SystemExit(main())
