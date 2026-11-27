"""Forwarder: drain the queue to the transport, delete only on PUBACK (D1, D17).

Single-threaded: the forwarder thread owns the queue connection and drains the
transport's event stream (D16e). `step(timeout)` is one loop iteration and what
tests drive; `run(stop)` is a thin loop for the simulator (T16).

One `step`, in this order (D17c, e, g, i):
  1. `transport.poll(timeout)`.
  2. Events in stream order. `PubAck` of this device and queue_epoch for a seq
     in flight at that moment: collected. `PubAck` with a foreign device_id or
     queue_epoch: counted in `foreign_pubacks`, never acked. `PubAck` of an
     unknown seq: ignored. `LinkDown`: in-flight cleared (uncertain, not failed;
     rows stay), link down. `LinkUp(n)`: link up, generation n.
  3. attempt = delete_pending | collected. If non-empty, ONE `queue.ack`.
     Success: attempt leaves in_flight and delete_pending. Failure
     (`Exception`): delete_pending |= attempt, in_flight -= attempt.
  4. If the link is up and delete_pending is empty: fill the free window slots
     from the scheduler (exclude = in_flight | delete_pending), publishing each
     as MessageId(device_id, queue.queue_epoch, seq). `LinkUnavailable` stops
     the fill; that message is not in flight.
T13 calls `transport.connect()` once, in `start()`; reconnect is T14.

Relies on the transport's stale-generation filtering (D16d): `LinkDown` clears
in-flight whatever its generation, and `generation` is recorded but unused in
T13 (T14 may use it). `window >= 1` is a precondition validated by `Config`
(D9), not checked here.
"""

from __future__ import annotations

from typing import FrozenSet, Protocol, Set

from edge_store_forward.domain.scheduler import Scheduler
from edge_store_forward.ports.queue import MessageQueue
from edge_store_forward.ports.transport import Transport

_NOT_IMPLEMENTED = "T13 not implemented"


class StopSignal(Protocol):
    """`threading.Event` satisfies it."""

    def is_set(self) -> bool: ...


class Forwarder:
    def __init__(
        self,
        device_id: str,
        queue: MessageQueue,
        transport: Transport,
        scheduler: Scheduler,
        window: int,
    ) -> None:
        self._device_id = device_id
        self._queue = queue
        self._transport = transport
        self._scheduler = scheduler
        self._window = window
        # Every field below dies with the process (D17f).
        self._in_flight: Set[int] = set()
        self._delete_pending: Set[int] = set()
        self._link_up = False
        self._generation = 0
        self._foreign_pubacks = 0

    @property
    def in_flight(self) -> FrozenSet[int]:
        return frozenset(self._in_flight)

    @property
    def delete_pending(self) -> FrozenSet[int]:
        return frozenset(self._delete_pending)

    @property
    def link_up(self) -> bool:
        return self._link_up

    @property
    def generation(self) -> int:
        """Last `LinkUp` generation seen; 0 before the first one."""
        return self._generation

    @property
    def foreign_pubacks(self) -> int:
        """PubAcks with a foreign device_id or queue_epoch (D17b)."""
        return self._foreign_pubacks

    def start(self) -> None:
        """Call `transport.connect()` once (D17c). T14 owns reconnects."""
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def step(self, timeout: float) -> None:
        raise NotImplementedError(_NOT_IMPLEMENTED)

    def run(self, stop: StopSignal, tick: float = 0.5) -> None:
        """`start()`, then `step(tick)` until `stop.is_set()` (checked before
        each step)."""
        raise NotImplementedError(_NOT_IMPLEMENTED)
