"""Domain types for queued messages."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum


class MessageClass(IntEnum):
    """Priority class of a message. A lower value means a higher priority."""

    ALERT = 0
    REPORT = 1
    LOG = 2


@dataclass(frozen=True)
class StoredMessage:
    """A message as persisted in the queue.

    `seq` is the delivery order (D8). The dedupe identity is `MessageId`
    `(device_id, queue_epoch, seq)` (D1, D13c), not `seq` alone. `created_at` is a
    wall-clock date only; `boot_id` and `boottime_ns` are the raw monotonic
    context so the cloud can correct timestamps taken before the clock synced.
    """

    seq: int
    message_class: MessageClass
    payload: bytes
    created_at: float
    clock_synced: bool
    boot_id: str
    boottime_ns: int


@dataclass(frozen=True)
class MessageId:
    """Identity of a published message, stable across resends (D1, D13c).

    `(device_id, queue_epoch, seq)`: `seq` alone restarts when the database is
    recreated, so `queue_epoch` is part of the key (F10). The forwarder (T13)
    builds it when it publishes; `StoredMessage` does not carry it (D13c).
    """

    device_id: str
    queue_epoch: str
    seq: int
