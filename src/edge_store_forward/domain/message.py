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

    `seq` is the delivery order and the dedupe id (D1, D8). `created_at` is a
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
