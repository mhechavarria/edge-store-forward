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

Memory: `deliveries` and the event list grow by one small record per publish
and are never trimmed; poll drains events. Fine for tests and the simulator.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple

from edge_store_forward.domain.message import MessageId
from edge_store_forward.ports.transport import Event


@dataclass(frozen=True)
class Delivery:
    """One message the broker received: the same id can appear many times."""

    message_id: MessageId
    payload: bytes
    generation: int


_NOT_IMPLEMENTED = "T12 not implemented"


class FakeBroker:
    # --- Transport port -------------------------------------------------

    def publish(self, message_id: MessageId, payload: bytes) -> None:
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def poll(self, timeout: float) -> List[Event]:
        """Drain every pending event. Never waits, whatever `timeout`; a
        negative `timeout` raises ValueError."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    # --- Scripting: link ------------------------------------------------

    def connect(self) -> None:
        """Port call. Up: no-op. Network off: `LinkDown(n)`. Else `LinkUp(n+1)`."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def set_network_available(self, available: bool) -> None:
        """Scripting switch: whether connection attempts can succeed."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def cut(self) -> None:
        """Take the link down: `LinkDown(generation)`, wire lost. No-op if down."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def reboot(self) -> None:
        """Device process restart: link down, generation 0; wire, held PUBACKs
        and unpolled events are lost. Broker-side `deliveries` survive."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    # --- Scripting: steps -----------------------------------------------

    def release_puback(self, message_id: MessageId) -> None:
        """Release the oldest held PUBACK for `message_id`, out of FIFO order
        (D16d filter applies). KeyError if none is held."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def hold_deliveries(self) -> None:
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def release_deliveries(self, count: Optional[int] = None) -> None:
        """Deliver the oldest `count` messages on the wire (all when None)."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def hold_pubacks(self) -> None:
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def release_pubacks(self, count: Optional[int] = None) -> None:
        """Release the oldest `count` held PUBACKs, in publish order (all when
        None). Stale ones count toward `count` but are dropped (D16d)."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    # --- Observation ----------------------------------------------------

    @property
    def deliveries(self) -> Tuple[Delivery, ...]:
        """Every delivery in arrival order, duplicates included (D16h)."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def consumer_ids(self) -> List[MessageId]:
        """Distinct ids in first-delivery order: the idempotent consumer (D1)."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    @property
    def stale_pubacks_dropped(self) -> int:
        raise NotImplementedError(_NOT_IMPLEMENTED)
