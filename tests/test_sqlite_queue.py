import sqlite3

import pytest

from edge_store_forward.adapters.sqlite_queue import SqliteQueue
from edge_store_forward.domain.message import MessageClass, StoredMessage


class FakeClock:
    """Deterministic DeviceClock; every field can be set by the test."""

    def __init__(self) -> None:
        self.now = 1_700_000_000.0
        self.synced = True
        self.boot = "boot-A"
        self.boottime = 1_000

    def wall_time(self) -> float:
        value = self.now
        self.now += 1.0
        return value

    def clock_synced(self) -> bool:
        return self.synced

    def boot_id(self) -> str:
        return self.boot

    def boottime_ns(self) -> int:
        value = self.boottime
        self.boottime += 10
        return value


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "queue.db"


@pytest.fixture
def queue(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        yield q


def _pragma(path, name):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(f"PRAGMA {name}").fetchone()[0]
    finally:
        conn.close()


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_opening_the_queue_enables_wal_journal_mode(queue, db_path):
    assert _pragma(db_path, "journal_mode") == "wal"


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_queue_connection_uses_synchronous_full(queue):
    # synchronous is per connection, so read it from the queue's own connection.
    assert queue._conn.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_enqueue_returns_increasing_seqs(queue):
    first = queue.enqueue(MessageClass.ALERT, b"a")
    second = queue.enqueue(MessageClass.LOG, b"b")

    assert second > first


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_get_returns_the_message_with_its_stamped_fields(queue, clock):
    seq = queue.enqueue(MessageClass.REPORT, b"payload")

    assert queue.get(seq) == StoredMessage(
        seq=seq,
        message_class=MessageClass.REPORT,
        payload=b"payload",
        created_at=1_700_000_000.0,
        clock_synced=True,
        boot_id="boot-A",
        boottime_ns=1_000,
    )


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_get_returns_none_for_an_unknown_seq(queue):
    assert queue.get(999) is None


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_an_empty_payload_is_a_valid_message(queue):
    seq = queue.enqueue(MessageClass.REPORT, b"")

    assert queue.get(seq).payload == b""


class _CommitFailsOnce:
    """Connection proxy whose first COMMIT fails, as SQLITE_FULL or BUSY would.

    The real COMMIT never runs, so the transaction is left open exactly as a
    failed commit can leave it.
    """

    def __init__(self, conn):
        self._conn = conn
        self.failed = False

    def execute(self, sql, *args):
        if sql == "COMMIT" and not self.failed:
            self.failed = True
            raise sqlite3.OperationalError("database or disk is full")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_a_failed_commit_leaves_no_open_transaction(queue):
    real_conn = queue._conn
    queue._conn = _CommitFailsOnce(real_conn)

    with pytest.raises(sqlite3.OperationalError, match="disk is full"):
        queue.enqueue_batch([(MessageClass.LOG, b"lost")])

    assert not real_conn.in_transaction
    assert queue.count_by_class()[MessageClass.LOG] == 0
    # The queue keeps working: the next enqueue is not blocked by a stale BEGIN.
    seq = queue.enqueue(MessageClass.ALERT, b"after")
    assert queue.get(seq).payload == b"after"


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_messages_survive_close_and_reopen(db_path, clock):
    first = SqliteQueue(db_path, clock)
    seq = first.enqueue(MessageClass.ALERT, b"keep me")
    first.close()

    # WAL is persistent in the file: it is still on with no connection open.
    assert _pragma(db_path, "journal_mode") == "wal"

    with SqliteQueue(db_path, clock) as reopened:
        message = reopened.get(seq)

        assert message is not None
        assert message.payload == b"keep me"
        assert reopened.enqueue(MessageClass.LOG, b"next") > seq


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_seq_is_never_reused_after_the_highest_row_is_deleted(queue, db_path):
    seq = queue.enqueue(MessageClass.LOG, b"x")
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM messages WHERE seq = ?", (seq,))
    conn.commit()
    conn.close()

    assert queue.enqueue(MessageClass.LOG, b"y") > seq


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_batch_returns_seqs_in_input_order(queue):
    items = [
        (MessageClass.LOG, b"1"),
        (MessageClass.REPORT, b"2"),
        (MessageClass.LOG, b"3"),
    ]

    seqs = queue.enqueue_batch(items)

    assert seqs == sorted(seqs)
    assert [queue.get(s).payload for s in seqs] == [b"1", b"2", b"3"]
    assert [queue.get(s).message_class for s in seqs] == [
        MessageClass.LOG,
        MessageClass.REPORT,
        MessageClass.LOG,
    ]


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_batch_commits_once_for_all_items(db_path, clock):
    statements: list[str] = []
    with SqliteQueue(db_path, clock) as q:
        q._conn.set_trace_callback(statements.append)
        q.enqueue_batch([(MessageClass.LOG, bytes([i])) for i in range(5)])
        q._conn.set_trace_callback(None)

    commits = [s for s in statements if s.strip().upper().startswith("COMMIT")]
    assert len(commits) == 1


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_batch_with_an_invalid_item_inserts_nothing(queue):
    with pytest.raises(TypeError):
        queue.enqueue_batch([(MessageClass.LOG, b"ok"), (MessageClass.LOG, "bad")])

    assert queue.count_by_class() == {
        MessageClass.ALERT: 0,
        MessageClass.REPORT: 0,
        MessageClass.LOG: 0,
    }


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_batch_rolls_back_when_a_row_fails_mid_transaction(queue):
    # The second item passes validation but its payload cannot be stored.
    class BadClock:
        def __init__(self, inner):
            self.inner = inner
            self.calls = 0

        def wall_time(self):
            self.calls += 1
            if self.calls == 2:
                raise RuntimeError("clock failed")
            return self.inner.wall_time()

        def clock_synced(self):
            return self.inner.clock_synced()

        def boot_id(self):
            return self.inner.boot_id()

        def boottime_ns(self):
            return self.inner.boottime_ns()

    queue._clock = BadClock(queue._clock)

    with pytest.raises(RuntimeError):
        queue.enqueue_batch([(MessageClass.LOG, b"1"), (MessageClass.LOG, b"2")])

    assert queue.count_by_class()[MessageClass.LOG] == 0


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_empty_batch_returns_an_empty_list(queue):
    assert queue.enqueue_batch([]) == []


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
@pytest.mark.parametrize("bad_class", [0, 1, True, "ALERT", None])
def test_enqueue_rejects_a_message_class_that_is_not_a_messageclass(queue, bad_class):
    with pytest.raises(TypeError):
        queue.enqueue(bad_class, b"x")


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
@pytest.mark.parametrize("bad_payload", ["text", bytearray(b"x"), None, 5])
def test_enqueue_rejects_a_payload_that_is_not_bytes(queue, bad_payload):
    with pytest.raises(TypeError):
        queue.enqueue(MessageClass.LOG, bad_payload)


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_batch_rejects_a_bool_as_message_class(queue):
    with pytest.raises(TypeError):
        queue.enqueue_batch([(True, b"x")])


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_count_by_class_reports_every_class_with_zeros(queue):
    assert queue.count_by_class() == {
        MessageClass.ALERT: 0,
        MessageClass.REPORT: 0,
        MessageClass.LOG: 0,
    }

    queue.enqueue_batch([(MessageClass.LOG, b"1"), (MessageClass.LOG, b"2")])
    queue.enqueue(MessageClass.ALERT, b"3")

    assert queue.count_by_class() == {
        MessageClass.ALERT: 1,
        MessageClass.REPORT: 0,
        MessageClass.LOG: 2,
    }


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_pre_sync_message_keeps_the_unsynced_flag_and_boot_context(queue, clock):
    clock.synced = False
    clock.boot = "boot-B"
    clock.boottime = 42

    seq = queue.enqueue(MessageClass.REPORT, b"early")
    message = queue.get(seq)

    assert message.clock_synced is False
    assert message.boot_id == "boot-B"
    assert message.boottime_ns == 42


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_each_batch_item_is_stamped_by_its_own_clock_reading(queue):
    seqs = queue.enqueue_batch([(MessageClass.LOG, b"1"), (MessageClass.LOG, b"2")])
    first, second = (queue.get(s) for s in seqs)

    assert second.created_at > first.created_at
    assert second.boottime_ns > first.boottime_ns


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="not implemented yet")
def test_closing_twice_is_harmless(db_path, clock):
    q = SqliteQueue(db_path, clock)
    q.close()
    q.close()
