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
import uuid
from dataclasses import dataclass
from typing import Callable, Collection, Iterable, Mapping, Sequence

from edge_store_forward.config import Config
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
CREATE TABLE IF NOT EXISTS class_usage (
    message_class INTEGER PRIMARY KEY,
    bytes INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS queue_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    queue_epoch TEXT NOT NULL,
    logs_dropped INTEGER NOT NULL,
    log_bytes_dropped INTEGER NOT NULL
);
"""

_SCHEMA_OBJECTS = {"messages", "idx_messages_class_seq", "class_usage", "queue_meta"}

_INSERT = (
    "INSERT INTO messages "
    "(message_class, payload, created_at, clock_synced, boot_id, boottime_ns) "
    "VALUES (?, ?, ?, ?, ?, ?)"
)


@dataclass(frozen=True)
class AckTotals:
    """What one ack removed for one class: row count and payload bytes."""

    count: int
    payload_bytes: int


# Called inside the ack transaction, after the rows are deleted and before
# COMMIT, with the same connection and the totals of the rows actually deleted
# (classes with no deleted rows are absent). Whatever the hook writes commits
# or rolls back together with the delete (D2); if it raises, nothing is acked.
AckHook = Callable[[sqlite3.Connection, Mapping[MessageClass, AckTotals]], None]


class PayloadTooLargeError(ValueError):
    """A payload is larger than `Config.max_message_bytes` (D9)."""


class QueueFullError(Exception):
    """A batch was rejected because its class has no room (D11, D14, D15).

    Deliberately NOT a ValueError: PayloadTooLargeError and the mixed-class
    ValueError mean the caller built an invalid batch (retrying the same
    batch can never work), while this is backpressure from the queue's state:
    the producer may retry after the forwarder drained the class, send a
    smaller batch, or wait. Nothing was written and nothing was evicted when
    it is raised. For a log batch larger than the whole log cap it can never
    succeed as is (`requested_bytes > cap_bytes`).
    """

    def __init__(
        self,
        message_class: MessageClass,
        requested_bytes: int,
        used_bytes: int,
        cap_bytes: int,
    ) -> None:
        super().__init__(
            f"{message_class.name} batch of {requested_bytes} bytes does not fit: "
            f"{used_bytes} of {cap_bytes} bytes in use"
        )
        self.message_class = message_class
        self.requested_bytes = requested_bytes
        self.used_bytes = used_bytes
        self.cap_bytes = cap_bytes


@dataclass(frozen=True)
class DropCounters:
    """Cumulative, persistent, never-reset loss of evicted logs (D13a)."""

    logs_dropped: int
    log_bytes_dropped: int


class SqliteQueue:
    def __init__(
        self,
        path: str | os.PathLike,
        clock: DeviceClock,
        ack_hook: AckHook | None = None,
        config: Config | None = None,
    ) -> None:
        self._clock = clock
        self._config = config if config is not None else Config()
        self._ack_hook = ack_hook
        # isolation_level=None: autocommit, so transactions are explicit below.
        self._conn = sqlite3.connect(os.fspath(path), isolation_level=None)
        try:
            self._configure()
        except BaseException:
            self._conn.close()
            raise

    def _configure(self) -> None:
        mode = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            raise RuntimeError(f"could not enable WAL journal mode (got {mode!r})")
        self._conn.execute("PRAGMA synchronous=FULL")
        if self._conn.execute("PRAGMA synchronous").fetchone()[0] != 2:
            raise RuntimeError("could not set synchronous=FULL")
        # Only create what is missing: a healthy database is opened with reads
        # only (D4), and executescript would also issue an implicit COMMIT.
        present = {
            name for (name,) in self._conn.execute("SELECT name FROM sqlite_master")
        }
        if not _SCHEMA_OBJECTS <= present:
            self._conn.executescript(_SCHEMA)
        self._epoch = self._load_or_create_epoch()
        self._verify_usage()

    def _load_or_create_epoch(self) -> str:
        """Read the queue_meta row; create it only when it is missing (D13b).

        The row is missing only on a new database or one created before
        queue_meta existed: that is a new series for the cloud (new epoch,
        counters at zero). A healthy open takes the read path and writes
        nothing (D4).
        """
        row = self._conn.execute(
            "SELECT queue_epoch FROM queue_meta WHERE id = 1"
        ).fetchone()
        if row is not None:
            return row[0]
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            # OR IGNORE: another process may have created the row meanwhile.
            self._conn.execute(
                "INSERT OR IGNORE INTO queue_meta "
                "(id, queue_epoch, logs_dropped, log_bytes_dropped) VALUES (1, ?, 0, 0)",
                (str(uuid.uuid4()),),
            )
            row = self._conn.execute(
                "SELECT queue_epoch FROM queue_meta WHERE id = 1"
            ).fetchone()
            self._conn.execute("COMMIT")
        except BaseException:
            self._rollback_if_open()
            raise
        return row[0]

    def _verify_usage(self) -> None:
        """Check class_usage against the stored payloads; repair only if needed.

        A healthy database is opened with reads only, so a full disk cannot
        turn every restart into a crash loop (D4). The repair, when the rows
        are missing or differ (D12 self-heal), runs in its own BEGIN IMMEDIATE
        transaction; if it fails the error propagates, never a silent
        fallback (the full-disk-and-drifted case is T6's).
        """
        if self._read_usage_state() is None:
            return
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            # Recompute under the write lock: the verified snapshot is stale.
            actual = self._actual_usage()
            self._conn.execute("DELETE FROM class_usage")
            for message_class, total in actual.items():
                self._conn.execute(
                    "INSERT INTO class_usage (message_class, bytes) VALUES (?, ?)",
                    (int(message_class), total),
                )
            self._conn.execute("COMMIT")
        except BaseException:
            self._rollback_if_open()
            raise

    def _read_usage_state(self) -> dict[MessageClass, int] | None:
        """Return the correct usage if class_usage is inconsistent, else None.

        One deferred read transaction, so both queries see the same snapshot
        and no write lock is taken.
        """
        self._conn.execute("BEGIN")
        try:
            actual = self._actual_usage()
            stored = dict(
                self._conn.execute("SELECT message_class, bytes FROM class_usage")
            )
            self._conn.execute("COMMIT")
        except BaseException:
            self._rollback_if_open()
            raise
        consistent = stored == {int(c): n for c, n in actual.items()}
        return None if consistent else actual

    def _actual_usage(self) -> dict[MessageClass, int]:
        actual = {message_class: 0 for message_class in MessageClass}
        for value, total in self._conn.execute(
            "SELECT message_class, SUM(LENGTH(payload)) FROM messages "
            "GROUP BY message_class"
        ):
            actual[MessageClass(value)] = total
        return actual

    def _add_usage(self, message_class: MessageClass, delta: int) -> None:
        self._conn.execute(
            "UPDATE class_usage SET bytes = bytes + ? WHERE message_class = ?",
            (delta, int(message_class)),
        )

    def enqueue(self, message_class: MessageClass, payload: bytes) -> int:
        """Persist one message in its own transaction and return its seq."""
        return self.enqueue_batch([(message_class, payload)])[0]

    def enqueue_batch(
        self, items: Sequence[tuple[MessageClass, bytes]]
    ) -> list[int]:
        """Persist all items in one transaction (one fsync); all or nothing.

        Every item must be of the same class (ValueError otherwise, D15), and
        every payload at most `config.max_message_bytes` (PayloadTooLargeError,
        a ValueError, D9). A rejected batch writes nothing.

        Admission against the class cap (D11, D14, D15), all or nothing:
        ALERT and REPORT batches that would exceed their cap raise
        QueueFullError (cap reached exactly is accepted). A LOG batch evicts
        the oldest logs already queued (by seq) until it fits, in the same
        transaction, counted in drop_counters(); a log batch larger than the
        log cap on its own raises QueueFullError with nothing evicted.
        Validation errors (ValueError) take precedence over QueueFullError.
        """
        items = list(items)
        for message_class, payload in items:
            _validate(message_class, payload)
        if not items:
            return []
        # All admission checks run before BEGIN, so a rejected batch writes nothing.
        first_class = items[0][0]
        for message_class, payload in items:
            if message_class != first_class:
                raise ValueError("a batch must contain a single message class")
            if len(payload) > self._config.max_message_bytes:
                raise PayloadTooLargeError(
                    f"payload of {len(payload)} bytes exceeds "
                    f"max_message_bytes ({self._config.max_message_bytes})"
                )
        seqs: list[int] = []
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            # Admission runs here, under the write lock: checking before BEGIN
            # would let another connection fill the class in between. Raising
            # rolls back, so a rejected batch writes nothing and consumes no seq.
            incoming = sum(len(payload) for _, payload in items)
            used = self.usage()[first_class]
            cap = self._cap_for(first_class)
            # A batch bigger than the whole cap can never fit. Otherwise logs
            # make room by evicting the oldest queued logs; alerts and reports
            # are rejected whole (D14, D15).
            overflow = used + incoming - cap
            if incoming > cap or (overflow > 0 and first_class is not MessageClass.LOG):
                raise QueueFullError(first_class, incoming, used, cap)
            freed = self._evict_oldest_logs(overflow)
            for message_class, payload in items:
                cursor = self._conn.execute(
                    _INSERT,
                    (
                        int(message_class),
                        payload,
                        self._clock.wall_time(),
                        int(self._clock.clock_synced()),
                        self._clock.boot_id(),
                        self._clock.boottime_ns(),
                    ),
                )
                seqs.append(cursor.lastrowid)
            self._add_usage(first_class, incoming - freed)
            # COMMIT inside the try: it can fail too (disk full, busy), and a
            # failed COMMIT may leave the transaction open, which would block
            # every later BEGIN on this connection.
            self._conn.execute("COMMIT")
        except BaseException:
            self._rollback_if_open()
            raise
        return seqs

    def _cap_for(self, message_class: MessageClass) -> int:
        return {
            MessageClass.ALERT: self._config.alert_cap_bytes,
            MessageClass.REPORT: self._config.report_cap_bytes,
            MessageClass.LOG: self._config.log_cap_bytes,
        }[message_class]

    def _evict_oldest_logs(self, needed: int) -> int:
        """Delete the oldest queued logs (by seq) until at least `needed` bytes
        are freed; count them as dropped. Runs inside the caller's transaction
        (D13a, D15). Returns the bytes freed; the caller adjusts class_usage.

        Memory is O(1): one pass over the logs in seq order (the
        idx_messages_class_seq index) that keeps only the running count, bytes
        and the last seq, stops as soon as `needed` is reached, then one
        set-based DELETE up to that seq. Strictly oldest first: a 0-byte log
        ahead of the threshold is evicted and counted too (intended: the rule
        is by age, not by size).
        """
        if needed <= 0:
            return 0
        count = freed = 0
        last_seq = None
        cursor = self._conn.execute(
            "SELECT seq, LENGTH(payload) FROM messages "
            "WHERE message_class = ? ORDER BY seq",
            (int(MessageClass.LOG),),
        )
        try:
            for seq, size in cursor:
                if freed >= needed:
                    break
                count += 1
                freed += size
                last_seq = seq
        finally:
            cursor.close()
        if last_seq is None:
            return 0
        self._conn.execute(
            "DELETE FROM messages WHERE message_class = ? AND seq <= ?",
            (int(MessageClass.LOG), last_seq),
        )
        self._conn.execute(
            "UPDATE queue_meta SET logs_dropped = logs_dropped + ?, "
            "log_bytes_dropped = log_bytes_dropped + ? WHERE id = 1",
            (count, freed),
        )
        return freed

    @property
    def queue_epoch(self) -> str:
        """uuid4 string created once with the database and reused on every open
        (D13b). A database created before queue_meta existed is upgraded on
        open and receives a NEW epoch: to the cloud it is a new series, since
        the counters start at zero. A healthy open issues no write."""
        return self._epoch

    def drop_counters(self) -> DropCounters:
        """Cumulative logs_dropped and log_bytes_dropped (D13a).

        Persistent and monotonic: updated in the same transaction as the
        eviction, survive reopen, never touched by ack (delivery is not loss).
        """
        logs, size = self._conn.execute(
            "SELECT logs_dropped, log_bytes_dropped FROM queue_meta WHERE id = 1"
        ).fetchone()
        return DropCounters(logs_dropped=logs, log_bytes_dropped=size)

    def _rollback_if_open(self) -> None:
        if not self._conn.in_transaction:
            return
        try:
            self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            # Keep the original exception; this one would only hide it.
            pass

    def select_batch(
        self, limit: int, classes: Collection[MessageClass] | None = None
    ) -> list[StoredMessage]:
        """Return up to `limit` pending messages without deleting them.

        `classes=None` selects across all classes in strict priority (alert,
        report, log), then seq ascending. A non-empty collection restricts
        selection to those classes, still ordered priority then seq; an empty
        one is a ValueError. `limit` must be >= 1 (ValueError otherwise).

        The every-N starvation rule (D7, T7) lives in the scheduler above this
        method: after N report sends it calls `select_batch(1, {LOG})` to get
        the oldest waiting log even under a sustained report backlog.
        """
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}")
        sql = (
            "SELECT seq, message_class, payload, created_at, clock_synced, "
            "boot_id, boottime_ns FROM messages"
        )
        params: list[int] = []
        if classes is not None:
            wanted = sorted({int(c) for c in classes})
            if not wanted:
                raise ValueError("classes must not be empty (use None for all)")
            sql += " WHERE message_class IN (%s)" % ",".join("?" * len(wanted))
            params.extend(wanted)
        # MessageClass is an IntEnum where a lower value means a higher
        # priority, stored as that integer, so a numeric ORDER BY is the
        # priority order. idx_messages_class_seq serves exactly this scan.
        sql += " ORDER BY message_class, seq LIMIT ?"
        params.append(limit)
        return [_row_to_message(row) for row in self._conn.execute(sql, params)]

    def ack(self, seqs: Iterable[int]) -> int:
        """Delete the given seqs in one transaction and return how many rows
        were deleted (D1, D6).

        All or nothing: if the ack hook raises or the commit fails, no row is
        deleted. Unknown or already-deleted seqs are an idempotent no-op (a
        PUBACK can be replayed after a reconnect); duplicates in `seqs` count
        once. `seqs` is consumed once, so a generator is fine. The hook runs
        only when at least one row was deleted.
        """
        unique = set(seqs)  # single pass over the argument
        if not unique:
            return 0
        totals: dict[MessageClass, list[int]] = {}
        deleted = 0
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            for seq in sorted(unique):
                row = self._conn.execute(
                    "SELECT message_class, LENGTH(payload) FROM messages WHERE seq = ?",
                    (seq,),
                ).fetchone()
                if row is None:
                    continue
                self._conn.execute("DELETE FROM messages WHERE seq = ?", (seq,))
                entry = totals.setdefault(MessageClass(row[0]), [0, 0])
                entry[0] += 1
                entry[1] += row[1]
                deleted += 1
            # Usage first, then the hook: the hook sees the final counters.
            for message_class, (_, size) in totals.items():
                self._add_usage(message_class, -size)
            if deleted and self._ack_hook is not None:
                self._ack_hook(
                    self._conn,
                    {c: AckTotals(count=n, payload_bytes=b) for c, (n, b) in totals.items()},
                )
            # COMMIT inside the try, same reason as enqueue_batch.
            self._conn.execute("COMMIT")
        except BaseException:
            self._rollback_if_open()
            raise
        return deleted

    def get(self, seq: int) -> StoredMessage | None:
        row = self._conn.execute(
            "SELECT seq, message_class, payload, created_at, clock_synced, "
            "boot_id, boottime_ns FROM messages WHERE seq = ?",
            (seq,),
        ).fetchone()
        return None if row is None else _row_to_message(row)

    def usage(self) -> dict[MessageClass, int]:
        """Queued payload bytes per class (LENGTH(payload), D12), every class
        present, zero when empty.

        Backed by the `class_usage(message_class INTEGER PRIMARY KEY, bytes
        INTEGER NOT NULL)` table: updated inside the same transaction as
        enqueue_batch and ack (before the ack hook runs), and verified against
        SUM(LENGTH(payload)) when the queue is opened: repaired only if
        inconsistent, so drift self-heals and a healthy open writes nothing.
        """
        usage = {message_class: 0 for message_class in MessageClass}
        for value, total in self._conn.execute(
            "SELECT message_class, bytes FROM class_usage"
        ):
            usage[MessageClass(value)] = total
        return usage

    def count_by_class(self) -> dict[MessageClass, int]:
        counts = {message_class: 0 for message_class in MessageClass}
        rows = self._conn.execute(
            "SELECT message_class, COUNT(*) FROM messages GROUP BY message_class"
        )
        for value, count in rows:
            counts[MessageClass(value)] = count
        return counts

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> SqliteQueue:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


def _validate(message_class: object, payload: object) -> None:
    if not isinstance(message_class, MessageClass):
        raise TypeError(
            f"message_class must be a MessageClass, got {type(message_class).__name__}"
        )
    if not isinstance(payload, bytes):
        raise TypeError(f"payload must be bytes, got {type(payload).__name__}")


def _row_to_message(row: Sequence) -> StoredMessage:
    return StoredMessage(
        seq=row[0],
        message_class=MessageClass(row[1]),
        payload=bytes(row[2]),
        created_at=row[3],
        clock_synced=bool(row[4]),
        boot_id=row[5],
        boottime_ns=row[6],
    )
