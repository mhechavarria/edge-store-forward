"""Forwarder: drain the queue to the transport, delete only on PUBACK (D1, D17).

Single-threaded: the forwarder thread owns the queue connection and drains the
transport's event stream (D16e). `step(timeout)` is one loop iteration and what
tests and the simulator (T16) drive; `run(stop)` is a thin loop for the
production process, and containing step errors there is T6.

One `step`, in this order (D17c, e, g, i; D19):
  1. `transport.poll(timeout)`, with `timeout` capped at the reconnect deadline
     and floored at 0 (D17g). While a connect attempt is pending there is no
     deadline, so poll waits the caller's full timeout (D19e).
  2. Events in stream order. `PubAck` of this device and queue_epoch for a seq
     in flight at that moment: collected. `PubAck` with a foreign device_id or
     queue_epoch: counted in `foreign_pubacks`, never acked. `PubAck` of an
     unknown seq: ignored. `LinkDown`: in-flight cleared (uncertain, not failed;
     rows stay), link down; if the link was up or an attempt was pending this
     is a failure and the next attempt is scheduled `next_delay()` away (D19c).
     `LinkUp(n)`: link up, generation n, backoff reset, no deadline (D19b).
  3. attempt = delete_pending | collected. If non-empty, ONE `queue.ack`.
     Success: attempt leaves in_flight and delete_pending. Failure
     (`Exception`): delete_pending |= attempt, in_flight -= attempt.
  4. If the link is up and delete_pending is empty: fill the free window slots
     from the scheduler (exclude = in_flight | delete_pending), publishing each
     as MessageId(device_id, queue.queue_epoch, seq). `LinkUnavailable` stops
     the fill; that message is not in flight.
Between 3 and 4: if the link is down, no attempt is pending and the deadline has
passed (`>=`), call `transport.connect()` and clear the deadline (D19b, e). If
`connect()` raises, that is a failed attempt: schedule the next one, do not
raise (D19d).

`start()` schedules the first attempt `first_delay()` away; it does not connect
at once (D19b, D18b). Time is `MonotonicClock`, never the wall clock (D8).

Relies on the transport's stale-generation filtering (D16d): `LinkDown` clears
in-flight whatever its generation, and `generation` is recorded but not used. `window >= 1` is a precondition validated by `Config`
(D9), not checked here.
"""

from __future__ import annotations

from typing import FrozenSet, List, Optional, Protocol, Set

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
        # Every field below dies with the process (D17f, D19).
        self._deadline: Optional[float] = None  # next connect attempt; None = none scheduled
        self._attempt_pending = False  # connect() called, no LinkUp/LinkDown yet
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
        """Schedule the first connect `first_delay()` from now (D19b)."""
        self._deadline = self._clock.monotonic() + self._backoff.first_delay()

    def step(self, timeout: float) -> None:
        if self._deadline is not None:
            timeout = max(0.0, min(timeout, self._deadline - self._clock.monotonic()))
        events = self._transport.poll(timeout)
        acked = self._apply(events)
        self._ack(acked)
        self._connect_if_due()
        if self._link_up and not self._delete_pending:
            self._fill()

    def run(self, stop: StopSignal, tick: float = 0.5) -> None:
        """`start()`, then `step(tick)` until `stop.is_set()` (checked before
        each step)."""
        self.start()
        while not stop.is_set():
            self.step(tick)

    def _connect_if_due(self) -> None:
        if self._link_up or self._attempt_pending or self._deadline is None:
            return
        if self._clock.monotonic() < self._deadline:
            return
        self._deadline = None  # pending: poll waits the full tick (D19e)
        self._attempt_pending = True
        try:
            self._transport.connect()
        except Exception:
            self._schedule_retry()  # an adapter bug is a failed attempt, not a crash (D19d)

    def _schedule_retry(self) -> None:
        self._attempt_pending = False
        self._deadline = self._clock.monotonic() + self._backoff.next_delay()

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
                if self._link_up or self._attempt_pending:  # a duplicate is not a failure (D19c)
                    self._schedule_retry()
                self._link_up = False
            elif isinstance(event, LinkUp):
                self._link_up = True
                self._generation = event.generation
                self._attempt_pending = False
                self._deadline = None
                self._backoff.reset()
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
