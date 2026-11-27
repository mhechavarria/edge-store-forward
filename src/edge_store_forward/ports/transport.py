"""Transport port: non-blocking publish plus one ordered event stream (D16).

The forwarder owns the queue connection and runs on one thread (D16e). It calls
`publish` and drains `poll`; a real adapter receives PUBACKs on its own network
thread and only enqueues events, it never touches SQLite (D2, D16e).

Scope choices for T12:
- No topic or QoS in the port. How the adapter picks them is undecided and
  belongs to T18 (D1 requires QoS 1).
- `connect()` is on the port (D16j): the forwarder calls it, so the backoff
  (T11) is ours. Every attempt ends in `LinkUp(n+1)` or `LinkDown(n)` with the
  generation unchanged; the connect timeout is the adapter's.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Protocol, Union

from edge_store_forward.domain.message import MessageId


class LinkUnavailable(Exception):
    """`publish` was called while the link is down (D16g).

    The message never entered flight and stays in the queue.
    """


@dataclass(frozen=True)
class PubAck:
    """The broker accepted `message_id` on connection `generation` (D1, D16a)."""

    message_id: MessageId
    generation: int


@dataclass(frozen=True)
class LinkDown:
    """Connection `generation` went down; its in-flight messages are uncertain."""

    generation: int


@dataclass(frozen=True)
class LinkUp:
    """Connection `generation` is up. The generation grows on every connection."""

    generation: int


Event = Union[PubAck, LinkDown, LinkUp]


class Transport(Protocol):
    def connect(self) -> None:
        """Start a connection attempt and return at once (D16j).

        The outcome arrives in the event stream: `LinkUp(n+1)` on success,
        `LinkDown(n)` (generation unchanged) on failure. A no-op while the link
        is already up (D16k).
        """
        ...

    def publish(self, message_id: MessageId, payload: bytes) -> None:
        """Hand one message to the link and return at once (D16, D16g).

        Raises `LinkUnavailable` when the link is down. Otherwise the outcome
        arrives later as a `PubAck`, or never (a cut): uncertain, not failed.
        """
        ...

    def poll(self, timeout: float) -> List[Event]:
        """Return the events since the last call, in the order they happened.

        Waits at most `timeout` seconds when there are none (D16, D16b);
        a negative timeout raises `ValueError` (D16k). A `PubAck` of an older
        generation never appears AFTER a newer `LinkUp` in the stream
        (D16d); `[PubAck(1), LinkDown(1), LinkUp(2)]` is valid, since that ack
        happened before the cut.
        """
        ...
