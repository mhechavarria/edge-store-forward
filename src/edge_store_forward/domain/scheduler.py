"""Scheduler seam and the in-flight-aware selection helper (D17a, D17d).

The forwarder asks a `Scheduler` for the next messages to publish. T13 ships
strict priority; T7 replaces it with the every-N starvation rule (D7) without
touching the forwarder. Until T7 lands, logs can starve under a sustained
report stream (D17a).

Lives in `domain/` because the package layout names scheduling as pure policy;
it depends only on the `MessageQueue` port, never on SQLite.
"""

from __future__ import annotations

from typing import Collection, Iterable, List, Optional, Protocol

from edge_store_forward.domain.message import MessageClass, StoredMessage
from edge_store_forward.ports.queue import MessageQueue


def select(
    queue: MessageQueue,
    limit: int,
    classes: Optional[Collection[MessageClass]],
    exclude: Iterable[int],
) -> List[StoredMessage]:
    """Up to `limit` pending messages whose seq is not in `exclude` (D17d).

    Over-fetches `limit + len(distinct exclude)` from `queue.select_batch`,
    drops the excluded seqs and truncates to `limit`: at most len(exclude)
    rows of any prefix are excluded, so `limit` candidates survive when they
    exist. `exclude` is consumed once (a generator is fine) and never mutated.
    `limit` < 1 is a ValueError, as in `select_batch`. Read-only.
    """
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}")
    excluded = frozenset(exclude)
    candidates = queue.select_batch(limit + len(excluded), classes)
    return [m for m in candidates if m.seq not in excluded][:limit]


class Scheduler(Protocol):
    def next_batch(self, limit: int, exclude: Collection[int]) -> List[StoredMessage]:
        """The next `limit` messages to publish, never one whose seq is in
        `exclude` (in flight or delete-pending). Read-only and stateless
        across calls, so a retry returns the same messages."""
        ...


class StrictPriorityScheduler:
    """Alert, then report, then log; seq order within a class (D1, D7 later)."""

    def __init__(self, queue: MessageQueue) -> None:
        self._queue = queue

    def next_batch(self, limit: int, exclude: Collection[int]) -> List[StoredMessage]:
        return select(self._queue, limit, None, exclude)
