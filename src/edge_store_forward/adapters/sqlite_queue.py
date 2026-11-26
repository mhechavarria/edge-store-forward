"""Persistent on-device message queue backed by SQLite.

Durability (D6): the database runs in WAL mode with `synchronous=FULL`. With
NORMAL, the last commits can be lost on power loss, which would break the
"accepted" promise of D3 (enqueue returned, message gone). The price is one
fsync per commit, so the cost is bounded by batching: logs and reports go in
through `enqueue_batch` (one transaction per batch), while an alert is written
alone and immediately with `enqueue`.
"""

from __future__ import annotations

import os
import sqlite3
from typing import Sequence

from edge_store_forward.domain.message import MessageClass, StoredMessage
from edge_store_forward.ports.clock import DeviceClock

# AUTOINCREMENT on purpose: seq is the dedupe id (D1/D8) and must never be
# reused, even after the highest row is deleted. A plain rowid can reuse it.
_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    message_class INTEGER NOT NULL,
    payload BLOB NOT NULL,
    created_at REAL NOT NULL,
    clock_synced INTEGER NOT NULL,
    boot_id TEXT NOT NULL,
    boottime_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_class_seq ON messages (message_class, seq);
"""

_INSERT = (
    "INSERT INTO messages "
    "(message_class, payload, created_at, clock_synced, boot_id, boottime_ns) "
    "VALUES (?, ?, ?, ?, ?, ?)"
)


class SqliteQueue:
    def __init__(self, path: str | os.PathLike, clock: DeviceClock) -> None:
        raise NotImplementedError

    def enqueue(self, message_class: MessageClass, payload: bytes) -> int:
        """Persist one message in its own transaction and return its seq."""
        raise NotImplementedError

    def enqueue_batch(
        self, items: Sequence[tuple[MessageClass, bytes]]
    ) -> list[int]:
        """Persist all items in one transaction (one fsync); all or nothing."""
        raise NotImplementedError

    def get(self, seq: int) -> StoredMessage | None:
        raise NotImplementedError

    def count_by_class(self) -> dict[MessageClass, int]:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    def __enter__(self) -> SqliteQueue:
        raise NotImplementedError

    def __exit__(self, *exc_info: object) -> None:
        raise NotImplementedError
