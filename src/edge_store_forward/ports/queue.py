"""Queue port: what the forwarder and the scheduler need from the store (D1, D6).

`SqliteQueue` satisfies it structurally. The domain depends on this interface,
never on the SQLite adapter, so a fake or another store can stand in.
"""

from __future__ import annotations

from typing import Collection, Iterable, List, Optional, Protocol

from edge_store_forward.domain.message import MessageClass, StoredMessage


class MessageQueue(Protocol):
    @property
    def queue_epoch(self) -> str:
        """One value per database (D13b); part of every published `MessageId`."""
        ...

    def select_batch(
        self, limit: int, classes: Optional[Collection[MessageClass]] = None
    ) -> List[StoredMessage]:
        """Up to `limit` pending messages, strict priority then seq; no delete."""
        ...

    def ack(self, seqs: Iterable[int]) -> int:
        """Delete `seqs` in one transaction; return the rows deleted (D1, D6)."""
        ...
