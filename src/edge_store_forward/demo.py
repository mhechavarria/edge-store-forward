"""Demo entrypoint: two deterministic scenes over the fake broker (T16).

Run as `python -m edge_store_forward.demo cut|priority`. This is an
adapter/entrypoint, not domain: it wires the real `SqliteQueue` (in a temporary
directory), the `FakeBroker`, a simulated clock and a seeded jitter source into
a `Forwarder`, drives it with `start()` and `step()` only (never `run()`), and
records what happened.

Scenes (T16 design points 1, 2, 4, 5):
  cut       a link cut with a batch partly delivered: the same ids are resent
            on the next generation; the broker records the duplicate and the
            idempotent consumer absorbs it (the fake broker does not dedupe,
            D16h).
  priority  an alert enqueued behind queued logs is delivered through the next
            free window slot, before the remaining queued logs. Strict
            priority only; in-flight logs are not recalled.

Each trace event is either observed or a labeled stimulus (`scene_action`,
`connect_attempt`). A `RecordingTransport` wraps the broker
and records each `publish()` call and each event `poll()` returns; `delivery`
events are the new entries of the broker's public `deliveries`; `enqueue`
events are what the queue returned; `backoff_draw` events are the recorded
calls of the one jitter source. The transport flushes these observers after
each delegated call that returns, so a delivery follows the publish that
caused it.
A scene script calls `start()`, `step()`, `_Run.enqueue` and `_Run.act`; the
latter logs each wire control (hold, release, cut) as a `scene_action`, the
operator's stimulus, kept apart from what was observed.

Time is simulated, so the trace carries no real timestamps and no temp paths.
Each scene needs a fresh workdir and a fresh broker (`run_scene` refuses
others), so the `queue_epoch`, which names the freshly created database, and
anything containing it, is the only value that differs between runs.
"""

from __future__ import annotations

import json
import os
import random
import sys
import tempfile
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from edge_store_forward.adapters.fake_broker import FakeBroker
from edge_store_forward.adapters.sqlite_queue import SqliteQueue
from edge_store_forward.config import Config
from edge_store_forward.domain.backoff import Backoff
from edge_store_forward.domain.forwarder import Forwarder
from edge_store_forward.domain.message import MessageClass, MessageId
from edge_store_forward.domain.scheduler import StrictPriorityScheduler
from edge_store_forward.ports.transport import Event, LinkDown, LinkUp, PubAck

SCENES = ("cut", "priority")

SEED = 0
"""Seed of the jitter source, a fixed literal: the draws appear in the output
as they come, whatever their size."""

BOOT_ID = "demo-boot-1"
"""Fixed boot id of the simulated device (T16 point 5)."""

WALL_BASE = 1_000_000_000.0
"""Fixed wall-clock base: `wall_time()` is this plus the simulated time."""

DEVICE_ID = "demo-device"
DB_FILENAME = "queue.db"
"""Name of the SQLite file `run_scene` creates inside the caller's workdir."""

TICK = 0.5
"""Timeout handed to each `step()`; the fake broker's `poll` never waits."""


class SimulatedClock:
    """One object for both clock ports (`MonotonicClock` and `DeviceClock`).

    Time moves only through `advance`. `wall_time` is a fixed base plus the
    simulated time, `clock_synced` is True and `boot_id` is fixed (T16 point 5);
    `boottime_ns` comes from the same simulated source. All fields die with the
    process: nothing here is persisted except the stamps the queue copies into
    its own database.
    """

    def __init__(self) -> None:
        self._now = 0.0

    def monotonic(self) -> float:
        return self._now

    def wall_time(self) -> float:
        return WALL_BASE + self._now

    def clock_synced(self) -> bool:
        return True

    def boot_id(self) -> str:
        return BOOT_ID

    def boottime_ns(self) -> int:
        return round(self._now * 1_000_000_000)

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("simulated time does not run backwards")
        self._now += seconds


class RecordingUniform:
    """Seeded `Uniform` (see `domain.backoff`) that records every call.

    `calls` holds `(low, high, draw)` per call, the draw being the value
    returned to the backoff. The trace reads from this record; no second
    draw is made to log (F98), which would change the sequence.
    """

    def __init__(self, seed: int) -> None:
        self._rng = random.Random(seed)
        self._calls: List[Tuple[float, float, float]] = []

    @property
    def calls(self) -> Tuple[Tuple[float, float, float], ...]:
        return tuple(self._calls)

    def uniform(self, a: float, b: float) -> float:
        draw = self._rng.uniform(a, b)
        self._calls.append((a, b, draw))
        return draw


def _id(message_id: MessageId) -> Dict[str, Any]:
    return {
        "device_id": message_id.device_id,
        "queue_epoch": message_id.queue_epoch,
        "seq": message_id.seq,
    }


class RecordingTransport:
    """The public `Transport` port over a `FakeBroker`, recording what crosses it.

    Device side only: a `publish` event for each call the broker accepted, and
    one event for each item `poll()` returns. It does not decide anything and
    returns exactly what the broker returned. `generation` is the last
    `LinkUp` this side has seen.
    """

    def __init__(
        self,
        inner: FakeBroker,
        now: Callable[[], float],
        trace: List[Dict[str, Any]],
        class_of: Dict[int, str],
        observe: Callable[[], None],
    ) -> None:
        self._inner = inner
        self._now = now
        self._trace = trace
        self._class_of = class_of
        self._observe = observe  # flushes broker deliveries and draws after each call that returns
        self._generation = 0

    def connect(self) -> None:
        self._trace.append({"t": self._now(), "event": "connect_attempt"})
        self._inner.connect()
        self._observe()

    def publish(self, message_id: MessageId, payload: bytes) -> None:
        self._inner.publish(message_id, payload)  # raises LinkUnavailable: nothing recorded
        self._trace.append(
            {
                "t": self._now(),
                "event": "publish",
                "class": self._class_of[message_id.seq],
                "message_id": _id(message_id),
                "generation": self._generation,
            }
        )
        self._observe()  # a delivery this publish caused follows it, before the next publish

    def poll(self, timeout: float) -> List[Event]:
        events = self._inner.poll(timeout)
        for event in events:
            entry: Dict[str, Any] = {"t": self._now(), "generation": event.generation}
            if isinstance(event, PubAck):
                entry.update(event="puback_released", message_id=_id(event.message_id))
            elif isinstance(event, LinkUp):
                self._generation = event.generation
                entry["event"] = "link_up"
            elif isinstance(event, LinkDown):
                entry["event"] = "link_down"
            self._trace.append(entry)
        self._observe()
        return events


@dataclass(frozen=True)
class SceneResult:
    """What one scene produced.

    trace: event dicts in simulated time, each with at least `t` (simulated
        seconds) and `event` (name). Events: `scene_action` (`action`: the
        operator's stimulus, logged before it is applied); `enqueue` (`class`, `seq`,
        `message_id`); `connect_attempt`; `link_up` and `link_down`
        (`generation`); `publish` (device side: the forwarder handed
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


class _Run:
    """The wiring of one scene plus the helpers its script uses."""

    def __init__(self, workdir: str, broker: Optional[FakeBroker], config: Config) -> None:
        self.config = config
        self.broker = broker if broker is not None else FakeBroker()
        self.trace: List[Dict[str, Any]] = []
        self._class_of: Dict[int, str] = {}
        self._deliveries_seen = len(self.broker.deliveries)
        self._draws_seen = 0
        self.clock = SimulatedClock()
        self.rng = RecordingUniform(SEED)
        self.queue = SqliteQueue(os.path.join(workdir, DB_FILENAME), self.clock, config=config)
        transport = RecordingTransport(
            self.broker, self.clock.monotonic, self.trace, self._class_of, self.sync
        )
        self.forwarder = Forwarder(
            DEVICE_ID,
            self.queue,
            transport,
            StrictPriorityScheduler(self.queue),
            config.inflight_window,
            self.clock,
            Backoff(self.rng),
        )

    def enqueue(self, message_class: MessageClass, payloads: Sequence[bytes]) -> None:
        seqs = self.queue.enqueue_batch([(message_class, p) for p in payloads])
        for seq in seqs:
            self._class_of[seq] = message_class.name
            message_id = MessageId(DEVICE_ID, self.queue.queue_epoch, seq)
            self.trace.append(
                {"t": self.clock.monotonic(), "event": "enqueue", "class": message_class.name,
                 "seq": seq, "message_id": _id(message_id)}
            )

    def start(self) -> None:
        self.forwarder.start()
        self.sync()

    def step(self) -> None:
        self.forwarder.step(TICK)
        self.sync()

    def reconnect(self) -> None:
        """Wait out the delay just drawn, then connect: one step calls
        `connect()`, the next one reads `LinkUp` and fills the window."""
        self.clock.advance(self.rng.calls[-1][2])
        self.step()
        self.step()

    def sync(self) -> None:
        """Append what the observers hold and the trace does not yet: new
        jitter draws and new broker deliveries."""
        now = self.clock.monotonic()
        for low, high, draw in self.rng.calls[self._draws_seen:]:
            self.trace.append({"t": now, "event": "backoff_draw", "low": low, "high": high, "draw": draw})
        self._draws_seen = len(self.rng.calls)
        for delivery in self.broker.deliveries[self._deliveries_seen:]:
            self.trace.append(
                {"t": now, "event": "delivery", "class": self._class_of[delivery.message_id.seq],
                 "message_id": _id(delivery.message_id), "generation": delivery.generation}
            )
        self._deliveries_seen = len(self.broker.deliveries)

    def act(self, action: str, control: Callable[[], None]) -> None:
        """Record a scene action (the operator's stimulus, labeled as such),
        apply it to the broker, then record what it caused."""
        self.trace.append({"t": self.clock.monotonic(), "event": "scene_action", "action": action})
        control()
        self.sync()

    def expect(self, condition: bool, what: str) -> None:
        if not condition:
            raise RuntimeError(f"scene precondition not built: {what}")

    def counters(self) -> Dict[str, Dict[str, Any]]:
        fwd, broker, queue, cfg = self.forwarder, self.broker, self.queue, self.config
        drops = queue.drop_counters()
        unique = len(broker.consumer_ids())
        by_class = lambda mapping: {c.name: mapping[c] for c in MessageClass}  # noqa: E731
        return {
            "persistent_queue": {
                "queue_epoch": queue.queue_epoch,
                "logs_dropped": drops.logs_dropped,
                "log_bytes_dropped": drops.log_bytes_dropped,
                "queued_payload_bytes": by_class(queue.usage()),
                "queued_messages": by_class(queue.count_by_class()),
            },
            "configured_limits": {
                "inflight_window": cfg.inflight_window,
                "payload_cap_bytes": {
                    "ALERT": cfg.alert_cap_bytes,
                    "REPORT": cfg.report_cap_bytes,
                    "LOG": cfg.log_cap_bytes,
                },
            },
            "process_counters": {
                "scope": "process lifetime: reset by a restart",
                "ack_failures": fwd.ack_failures,
                "foreign_pubacks": fwd.foreign_pubacks,
            },
            "process_state": {
                "scope": "process lifetime: reset by a restart",
                "generation": fwd.generation,
                "link_up": fwd.link_up,
                "in_flight": len(fwd.in_flight),
                "delete_pending": len(fwd.delete_pending),
            },
            "fake_broker_observation": {
                "scope": "this broker instance, not device telemetry",
                "deliveries": len(broker.deliveries),
                "unique_ids": unique,
                "duplicate_deliveries": len(broker.deliveries) - unique,
                "stale_pubacks_dropped": broker.stale_pubacks_dropped,
            },
        }


def _cut_scene(run: _Run) -> None:
    """Three messages out, message 1 reaches the broker, then the link is cut."""
    broker = run.broker
    run.start()
    run.reconnect()
    run.act("hold deliveries on the wire", broker.hold_deliveries)
    run.act("hold PUBACKs", broker.hold_pubacks)
    run.enqueue(MessageClass.REPORT, [b"report-1", b"report-2", b"report-3"])
    run.step()  # all three are published, none has reached the broker
    run.expect(len(run.forwarder.in_flight) == 3 and not broker.deliveries, "3 in flight, none delivered")
    # Message 1 arrives; its PUBACK stays held.
    run.act("release 1 delivery", lambda: broker.release_deliveries(1))
    # Messages 2 and 3 are lost on the wire; the held PUBACK is now stale.
    run.act("cut the link", broker.cut)
    run.step()  # LinkDown: in-flight cleared, rows stay queued, next delay drawn
    run.expect(run.queue.count_by_class()[MessageClass.REPORT] == 3, "3 rows still queued after the cut")
    # Message 1's PUBACK is from a dead generation: dropped.
    run.act("release held PUBACKs", broker.release_pubacks)
    run.act("stop holding PUBACKs", broker.resume_pubacks)
    run.act("stop holding deliveries", broker.resume_deliveries)
    run.reconnect()  # LinkUp on the next generation: all three resent with the same ids
    run.step()  # the PUBACKs of generation 2 arrive; the rows are deleted


def _priority_scene(run: _Run) -> None:
    """Window of 2 full of logs, an alert arrives, one PUBACK frees one slot."""
    broker = run.broker
    run.enqueue(MessageClass.LOG, [b"log-1", b"log-2", b"log-3"])
    run.act("hold PUBACKs", broker.hold_pubacks)  # slots stay occupied
    run.start()
    run.reconnect()  # the window fills with log 1 and log 2
    run.expect(len(run.forwarder.in_flight) == 2, "both slots hold logs")
    run.enqueue(MessageClass.ALERT, [b"alert-1"])
    run.act("release 1 PUBACK", lambda: broker.release_pubacks(1))  # log 1; the next step frees its slot
    run.step()  # the alert takes it, ahead of log 3
    run.expect(len(run.forwarder.in_flight) == 2, "the freed slot was refilled, not both")
    run.act("release 1 PUBACK", lambda: broker.release_pubacks(1))  # log 2
    run.step()  # log 3 goes out
    run.act("stop holding PUBACKs", broker.resume_pubacks)
    run.act("release held PUBACKs", broker.release_pubacks)
    run.step()  # the rest are acknowledged and deleted


_SCENE_SCRIPTS: Dict[str, Tuple[Callable[[_Run], None], Config]] = {
    "cut": (_cut_scene, Config()),
    "priority": (_priority_scene, Config(inflight_window=2)),
}


def run_scene(name: str, workdir: str, broker: Optional[FakeBroker] = None) -> SceneResult:
    """Run scene `name` (one of `SCENES`) with its database under `workdir`.

    `workdir` is only a place for the SQLite file (`DB_FILENAME`); its path is
    not part of the result and it is never deleted here. `broker` lets the
    caller inject a fresh `FakeBroker` and observe it independently; when None
    the scene builds its own. A used broker or a workdir that already holds a
    database is refused (ValueError): either would make the result disagree
    with itself or with a previous run.
    """
    if name not in _SCENE_SCRIPTS:
        raise ValueError(f"unknown scene {name!r}; choose one of {SCENES}")
    if broker is not None and (broker.deliveries or broker.stale_pubacks_dropped):
        raise ValueError("run_scene needs a fresh FakeBroker")
    if os.path.exists(os.path.join(workdir, DB_FILENAME)):
        raise ValueError(f"workdir already holds {DB_FILENAME}; use a fresh one")
    script, config = _SCENE_SCRIPTS[name]
    run = _Run(workdir, broker, config)
    try:
        script(run)
        counters = run.counters()
    finally:
        run.queue.close()
    return SceneResult(
        trace=run.trace,
        rng_calls=list(run.rng.calls),
        consumer_view=[_id(m) for m in run.broker.consumer_ids()],
        counters=counters,
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI: run one scene in a temporary directory and print JSON lines.

    Output: one line per trace event, in order, then one line
    `{"counters": {...}}`. Each line is `json.dumps(obj, sort_keys=True)`
    (default separators). Returns 0, or 2 on a missing or unknown scene (usage
    on stderr).
    """
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 1 or args[0] not in SCENES:
        print(f"usage: python -m edge_store_forward.demo {'|'.join(SCENES)}", file=sys.stderr)
        return 2
    with tempfile.TemporaryDirectory() as workdir:
        result = run_scene(args[0], workdir)
    for event in result.trace:
        print(json.dumps(event, sort_keys=True))
    print(json.dumps({"counters": result.counters}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
