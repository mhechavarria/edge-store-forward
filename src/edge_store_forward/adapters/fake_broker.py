"""Fully scripted fake broker and transport for tests and the simulator (D16i).

One object plays both sides: the `Transport` port the forwarder uses
(`publish`, `poll`) and the broker the test scripts (`connect`, `cut`,
`hold_*`, `release_*`, `reboot`). Single-threaded by design: no threads, no
locks, no sleeping, no real clock (D8). The forwarder thread is the only
caller; a real adapter owns thread safety (D16e).

Model of one publish, with the scriptable step after each arrow:

    publish -> [wire] -> deliver to broker -> [held PUBACK] -> PubAck event

- `publish` raises `LinkUnavailable` while the link is down (D16g).
- Wire: with `hold_deliveries()` a publish waits on the wire. `cut()` loses
  everything still on the wire (never reached the broker).
- Broker: every delivery is recorded, duplicates included. The fake does NOT
  dedupe (D16h). `consumer_ids()` is the idempotent consumer's view of D1.
- PUBACK: with `hold_pubacks()` a PUBACK waits tagged with the generation it
  was produced on. Released PUBACKs are dropped (counted in
  `stale_pubacks_dropped`, never put in the event stream) unless the link is up
  and the tag equals the current generation (D16d). The filter lives here, on
  the transport side, because the real adapter will own it too.
- Events (`PubAck`, `LinkDown`, `LinkUp`) share one list in the order they
  happened (D16b). `cut()` does not erase events already queued: an ack the
  forwarder has not polled yet survives, ahead of the `LinkDown`.
- Generation: 0 before the first success, then +1 per successful `connect()`.
  `reboot()` resets it to 0, like a real adapter restarting (D16k).
- `connect()` is a port call (D16j). While up it is a no-op; with the network
  switch off (`set_network_available(False)`) it emits `LinkDown(n)` with the
  generation unchanged; otherwise `LinkUp(n+1)`. `cut()` while down is a no-op.
- No D9 quotas (window, rate): the forwarder owns them (D16k).
- A PUBACK already returned by `poll` is never re-emitted; a cut before the
  forwarder's `queue.ack` leaves the row queued, T14 resends it and the
  consumer view counts the duplicate once.

Memory: `deliveries` grows by one record per publish and is never trimmed
(poll drains the event list, deliveries are kept for the consumer view). That is
fine for tests; T16 (simulator) must not run it unbounded for long runs.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple

from edge_store_forward.domain.message import MessageId
from edge_store_forward.ports.transport import (
    Event,
    LinkDown,
    LinkUnavailable,
    LinkUp,
    PubAck,
)


@dataclass(frozen=True)
class Delivery:
    """One message the broker received: the same id can appear many times."""

    message_id: MessageId
    payload: bytes
    generation: int


def _check_count(count: Optional[int]) -> None:
    if count is not None and count < 0:
        raise ValueError("count must not be negative")


class FakeBroker:
    def __init__(self) -> None:
        self._generation = 0
        self._up = False
        self._network_available = True
        self._events: List[Event] = []
        self._wire: List[Tuple[MessageId, bytes, int]] = []
        self._held_pubacks: List[Tuple[MessageId, int]] = []
        self._hold_deliveries = False
        self._hold_pubacks = False
        self._deliveries: List[Delivery] = []
        self._stale_dropped = 0

    # --- Transport port -------------------------------------------------

    def publish(self, message_id: MessageId, payload: bytes) -> None:
        if not self._up:
            raise LinkUnavailable("link is down")
        if self._hold_deliveries:
            self._wire.append((message_id, payload, self._generation))
        else:
            self._deliver(message_id, payload, self._generation)

    def poll(self, timeout: float) -> List[Event]:
        """Drain every pending event. Never waits, whatever `timeout`; a
        negative `timeout` raises ValueError."""
        if timeout < 0:
            raise ValueError("timeout must not be negative")
        events, self._events = self._events, []
        return events

    def connect(self) -> None:
        """Port call. Up: no-op. Network off: `LinkDown(n)`. Else `LinkUp(n+1)`."""
        if self._up:
            return
        if not self._network_available:
            self._events.append(LinkDown(self._generation))
            return
        self._generation += 1
        self._up = True
        self._events.append(LinkUp(self._generation))

    # --- Scripting: link ------------------------------------------------

    def set_network_available(self, available: bool) -> None:
        """Scripting switch: whether connection attempts can succeed."""
        self._network_available = available

    def cut(self) -> None:
        """Take the link down: `LinkDown(generation)`, wire lost. No-op if down."""
        if not self._up:
            return
        self._up = False
        self._wire.clear()
        self._events.append(LinkDown(self._generation))

    def reboot(self) -> None:
        """Device process restart (D16k). Dies with the process: link up,
        generation (back to 0), wire, held PUBACKs, unpolled events. Lives
        outside the device and survives: `deliveries` (the broker), the
        network switch, the hold flags (they script the link and the broker)
        and `stale_pubacks_dropped` (the test's observation)."""
        self._up = False
        self._generation = 0
        self._wire.clear()
        self._held_pubacks.clear()
        self._events.clear()

    # --- Scripting: steps -----------------------------------------------

    def hold_deliveries(self) -> None:
        self._hold_deliveries = True

    def resume_deliveries(self) -> None:
        """Stop holding: later publishes go straight to the broker. Messages
        already on the wire stay there until `release_deliveries`."""
        self._hold_deliveries = False

    def release_deliveries(self, count: Optional[int] = None) -> None:
        """Deliver the oldest `count` messages on the wire (all when None)."""
        _check_count(count)
        batch = self._wire[:count]
        del self._wire[: len(batch)]
        for message_id, payload, generation in batch:
            self._deliver(message_id, payload, generation)

    def hold_pubacks(self) -> None:
        self._hold_pubacks = True

    def resume_pubacks(self) -> None:
        """Stop holding: later PUBACKs reach the stream at once. PUBACKs
        already held stay held until `release_pubacks` / `release_puback`."""
        self._hold_pubacks = False

    def release_pubacks(self, count: Optional[int] = None) -> None:
        """Release the oldest `count` held PUBACKs, in publish order (all when
        None). Stale ones count toward `count` but are dropped (D16d)."""
        _check_count(count)
        batch = self._held_pubacks[:count]
        del self._held_pubacks[: len(batch)]
        for message_id, generation in batch:
            self._emit_puback(message_id, generation)

    def release_puback(self, message_id: MessageId) -> None:
        """Release the oldest held PUBACK for `message_id`, out of FIFO order
        (D16d filter applies). KeyError if none is held."""
        for index, (held_id, generation) in enumerate(self._held_pubacks):
            if held_id == message_id:
                del self._held_pubacks[index]
                self._emit_puback(held_id, generation)
                return
        raise KeyError(message_id)

    # --- Observation ----------------------------------------------------

    @property
    def deliveries(self) -> Tuple[Delivery, ...]:
        """Every delivery in arrival order, duplicates included (D16h)."""
        return tuple(self._deliveries)

    def consumer_ids(self) -> List[MessageId]:
        """Distinct ids in first-delivery order: the idempotent consumer (D1)."""
        return list(dict.fromkeys(d.message_id for d in self._deliveries))

    @property
    def stale_pubacks_dropped(self) -> int:
        return self._stale_dropped

    # --- Internals ------------------------------------------------------

    def _deliver(self, message_id: MessageId, payload: bytes, generation: int) -> None:
        self._deliveries.append(Delivery(message_id, payload, generation))
        if self._hold_pubacks:
            self._held_pubacks.append((message_id, generation))
        else:
            self._emit_puback(message_id, generation)

    def _emit_puback(self, message_id: MessageId, generation: int) -> None:
        """The D16d filter: only the current connection's PUBACKs reach the stream."""
        if self._up and generation == self._generation:
            self._events.append(PubAck(message_id, generation))
        else:
            self._stale_dropped += 1
