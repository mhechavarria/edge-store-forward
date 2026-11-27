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
Reconnect with backoff is T14 (D19); until its GREEN, `start()` does not connect.

Relies on the transport's stale-generation filtering (D16d): `LinkDown` clears
in-flight whatever its generation, and `generation` is recorded but unused in
T13 (T14 may use it). `window >= 1` is a precondition validated by `Config`
(D9), not checked here.
"""

from __future__ import annotations

from typing import FrozenSet, List, Protocol, Set

from edge_store_forward.domain.backoff import Backoff
from edge_store_forward.domain.message import MessageId
from edge_store_forward.domain.scheduler import Scheduler
from edge_store_forward.ports.clock import MonotonicClock
from edge_store_forward.ports.queue import MessageQueue
from edge_store_forward.ports.transport import (
    Event,
    LinkDown,
    LinkUnavailable,
    LinkUp,
    PubAck,
    Transport,
)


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
        clock: MonotonicClock,
        backoff: Backoff,
    ) -> None:
        self._device_id = device_id
        self._queue = queue
        self._transport = transport
        self._scheduler = scheduler
        self._window = window
        self._clock = clock
        self._backoff = backoff
        # T14 RED scaffold: reconnect logic runs only after start(); GREEN removes it.
        self._started = False
        # Every field below dies with the process (D17f).
        self._in_flight: Set[int] = set()
        self._delete_pending: Set[int] = set()
        self._link_up = False
        self._generation = 0
        self._foreign_pubacks = 0
        self._ack_failures = 0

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

    @property
    def ack_failures(self) -> int:
        """Steps whose `queue.ack` raised (D4 signal; the seqs stay parked, D17e)."""
        return self._ack_failures

    def start(self) -> None:
        """T14 RED: only marks the forwarder started. GREEN schedules the first
        attempt at now + `first_delay()` instead of connecting at once (D19b)."""
        self._started = True

    def step(self, timeout: float) -> None:
        if self._started:
            timeout = self._bound_timeout(timeout)
        events = self._transport.poll(timeout)
        acked = self._apply(events)
        self._ack(acked)
        if self._started:
            self._reconnect()
        if self._link_up and not self._delete_pending:
            self._fill()

    def run(self, stop: StopSignal, tick: float = 0.5) -> None:
        """`start()`, then `step(tick)` until `stop.is_set()` (checked before
        each step)."""
        self.start()
        while not stop.is_set():
            self.step(tick)

    def _bound_timeout(self, timeout: float) -> float:
        """T14 stub: `timeout` capped at the next deadline, never below 0 (D17g, D19b)."""
        raise NotImplementedError("T14: bound poll by the reconnect deadline")

    def _reconnect(self) -> None:
        """T14 stub: deadline, pending attempt, failure counting (D19b-d)."""
        raise NotImplementedError("T14: reconnect with backoff")

    def _apply(self, events: List[Event]) -> Set[int]:
        """Apply events in stream order; return the seqs the broker accepted.

        A PubAck counts only for a seq in flight at that moment, so
        `[PubAck, LinkDown]` keeps the ack and `[LinkDown, PubAck]` drops it.
        """
        acked: Set[int] = set()
        for event in events:
            if isinstance(event, PubAck):
                mid = event.message_id
                if (mid.device_id, mid.queue_epoch) != (self._device_id, self._queue.queue_epoch):
                    self._foreign_pubacks += 1
                elif mid.seq in self._in_flight:
                    acked.add(mid.seq)
            elif isinstance(event, LinkDown):
                self._in_flight.clear()
                self._link_up = False
            elif isinstance(event, LinkUp):
                self._link_up = True
                self._generation = event.generation
        return acked

    def _ack(self, acked: Set[int]) -> None:
        """ONE `queue.ack` for the retry set plus the new acks (D17e)."""
        attempt = self._delete_pending | acked
        if not attempt:
            return
        try:
            self._queue.ack(sorted(attempt))
        except Exception:
            self._ack_failures += 1
            self._delete_pending = attempt  # delivered, delete failed: keep, retry next step
        else:
            self._delete_pending = set()
        self._in_flight -= attempt

    def _fill(self) -> None:
        free = self._window - len(self._in_flight)
        if free < 1:
            return
        batch = self._scheduler.next_batch(free, self._in_flight | self._delete_pending)
        epoch = self._queue.queue_epoch
        for message in batch:
            try:
                self._transport.publish(
                    MessageId(self._device_id, epoch, message.seq), message.payload
                )
            except LinkUnavailable:
                return  # the LinkDown event owns the link state; this one is not in flight
            self._in_flight.add(message.seq)
