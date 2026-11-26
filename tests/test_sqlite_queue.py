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


def test_opening_the_queue_enables_wal_journal_mode(queue, db_path):
    assert _pragma(db_path, "journal_mode") == "wal"


def test_queue_connection_uses_synchronous_full(queue):
    # synchronous is per connection, so read it from the queue's own connection.
    assert queue._conn.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL


def test_enqueue_returns_increasing_seqs(queue):
    first = queue.enqueue(MessageClass.ALERT, b"a")
    second = queue.enqueue(MessageClass.LOG, b"b")

    assert second > first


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


def test_get_returns_none_for_an_unknown_seq(queue):
    assert queue.get(999) is None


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


def test_seq_is_never_reused_after_the_highest_row_is_deleted(queue, db_path):
    seq = queue.enqueue(MessageClass.LOG, b"x")
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM messages WHERE seq = ?", (seq,))
    conn.commit()
    conn.close()

    assert queue.enqueue(MessageClass.LOG, b"y") > seq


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


def test_batch_commits_once_for_all_items(db_path, clock):
    statements: list[str] = []
    with SqliteQueue(db_path, clock) as q:
        q._conn.set_trace_callback(statements.append)
        q.enqueue_batch([(MessageClass.LOG, bytes([i])) for i in range(5)])
        q._conn.set_trace_callback(None)

    commits = [s for s in statements if s.strip().upper().startswith("COMMIT")]
    assert len(commits) == 1


def test_batch_with_an_invalid_item_inserts_nothing(queue):
    with pytest.raises(TypeError):
        queue.enqueue_batch([(MessageClass.LOG, b"ok"), (MessageClass.LOG, "bad")])

    assert queue.count_by_class() == {
        MessageClass.ALERT: 0,
        MessageClass.REPORT: 0,
        MessageClass.LOG: 0,
    }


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


def test_empty_batch_returns_an_empty_list(queue):
    assert queue.enqueue_batch([]) == []


@pytest.mark.parametrize("bad_class", [0, 1, True, "ALERT", None])
def test_enqueue_rejects_a_message_class_that_is_not_a_messageclass(queue, bad_class):
    with pytest.raises(TypeError):
        queue.enqueue(bad_class, b"x")


@pytest.mark.parametrize("bad_payload", ["text", bytearray(b"x"), None, 5])
def test_enqueue_rejects_a_payload_that_is_not_bytes(queue, bad_payload):
    with pytest.raises(TypeError):
        queue.enqueue(MessageClass.LOG, bad_payload)


def test_batch_rejects_a_bool_as_message_class(queue):
    with pytest.raises(TypeError):
        queue.enqueue_batch([(True, b"x")])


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


def test_pre_sync_message_keeps_the_unsynced_flag_and_boot_context(queue, clock):
    clock.synced = False
    clock.boot = "boot-B"
    clock.boottime = 42

    seq = queue.enqueue(MessageClass.REPORT, b"early")
    message = queue.get(seq)

    assert message.clock_synced is False
    assert message.boot_id == "boot-B"
    assert message.boottime_ns == 42


def test_each_batch_item_is_stamped_by_its_own_clock_reading(queue):
    seqs = queue.enqueue_batch([(MessageClass.LOG, b"1"), (MessageClass.LOG, b"2")])
    first, second = (queue.get(s) for s in seqs)

    assert second.created_at > first.created_at
    assert second.boottime_ns > first.boottime_ns


def test_closing_twice_is_harmless(db_path, clock):
    q = SqliteQueue(db_path, clock)
    q.close()
    q.close()


# --- T4: selection and atomic batch ack.

from edge_store_forward.adapters.sqlite_queue import AckTotals  # noqa: E402


class _HookBoom(Exception):
    """Distinct from RuntimeError: NotImplementedError is a RuntimeError."""


def _seed_mixed(queue):
    """Enqueue out of priority order; return seqs by name."""
    return {
        "log1": queue.enqueue(MessageClass.LOG, b"l1"),
        "rep1": queue.enqueue(MessageClass.REPORT, b"r1"),
        "alert1": queue.enqueue(MessageClass.ALERT, b"a1"),
        "log2": queue.enqueue(MessageClass.LOG, b"l2"),
        "alert2": queue.enqueue(MessageClass.ALERT, b"a2"),
        "rep2": queue.enqueue(MessageClass.REPORT, b"r2"),
    }


def test_select_orders_by_class_then_seq(queue):
    s = _seed_mixed(queue)

    batch = queue.select_batch(10)

    assert [m.seq for m in batch] == [
        s["alert1"], s["alert2"], s["rep1"], s["rep2"], s["log1"], s["log2"],
    ]


def test_select_returns_full_stored_messages(queue):
    seq = queue.enqueue(MessageClass.REPORT, b"payload")

    assert queue.select_batch(1) == [queue.get(seq)]


def test_select_honors_the_batch_limit_in_priority_order(queue):
    s = _seed_mixed(queue)

    batch = queue.select_batch(3)

    assert [m.seq for m in batch] == [s["alert1"], s["alert2"], s["rep1"]]


def test_select_limit_larger_than_the_queue_returns_everything(queue):
    _seed_mixed(queue)

    assert len(queue.select_batch(1000)) == 6


def test_select_on_an_empty_queue_returns_an_empty_list(queue):
    assert queue.select_batch(5) == []


def test_select_does_not_delete_and_is_repeatable(queue):
    _seed_mixed(queue)

    first = queue.select_batch(4)
    second = queue.select_batch(4)

    assert first == second
    assert sum(queue.count_by_class().values()) == 6


@pytest.mark.parametrize("bad_limit", [0, -1])
def test_select_rejects_a_limit_below_one(queue, bad_limit):
    with pytest.raises(ValueError):
        queue.select_batch(bad_limit)


def test_ack_removes_exactly_the_given_seqs(queue):
    s = _seed_mixed(queue)

    deleted = queue.ack([s["alert1"], s["log2"], s["rep1"]])

    assert deleted == 3
    for gone in ("alert1", "log2", "rep1"):
        assert queue.get(s[gone]) is None
    for kept in ("alert2", "rep2", "log1"):
        assert queue.get(s[kept]) is not None


def test_acked_messages_are_no_longer_selected(queue):
    s = _seed_mixed(queue)

    queue.ack([s["alert1"]])

    assert s["alert1"] not in [m.seq for m in queue.select_batch(10)]


def test_ack_of_unknown_and_already_deleted_seqs_is_a_no_op(queue):
    s = _seed_mixed(queue)
    assert queue.ack([s["alert1"]]) == 1

    assert queue.ack([s["alert1"], 99_999]) == 0
    assert sum(queue.count_by_class().values()) == 5


def test_ack_mixing_known_and_unknown_seqs_deletes_the_known_ones(queue):
    s = _seed_mixed(queue)

    assert queue.ack([s["log1"], 99_999]) == 1
    assert queue.get(s["log1"]) is None


def test_ack_counts_duplicate_seqs_once(queue):
    s = _seed_mixed(queue)

    assert queue.ack([s["log1"], s["log1"]]) == 1


def test_ack_of_nothing_returns_zero(queue):
    _seed_mixed(queue)

    assert queue.ack([]) == 0
    assert sum(queue.count_by_class().values()) == 6


def test_ack_survives_close_and_reopen(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        s = _seed_mixed(q)
        q.ack([s["alert1"], s["rep2"]])

    with SqliteQueue(db_path, clock) as reopened:
        assert reopened.get(s["alert1"]) is None
        assert reopened.get(s["rep2"]) is None
        assert reopened.count_by_class() == {
            MessageClass.ALERT: 1,
            MessageClass.REPORT: 1,
            MessageClass.LOG: 2,
        }


def test_hook_receives_per_class_totals_of_the_deleted_rows(db_path, clock):
    seen = []
    with SqliteQueue(db_path, clock, ack_hook=lambda conn, t: seen.append(dict(t))) as q:
        a = q.enqueue(MessageClass.ALERT, b"12345")
        r1 = q.enqueue(MessageClass.REPORT, b"123")
        r2 = q.enqueue(MessageClass.REPORT, b"1234567")
        q.enqueue(MessageClass.LOG, b"not acked")

        q.ack([a, r1, r2, 99_999])

    assert seen == [
        {
            MessageClass.ALERT: AckTotals(count=1, payload_bytes=5),
            MessageClass.REPORT: AckTotals(count=2, payload_bytes=10),
        }
    ]


def test_hook_is_not_called_when_nothing_was_deleted(db_path, clock):
    calls = []
    with SqliteQueue(db_path, clock, ack_hook=lambda conn, t: calls.append(t)) as q:
        q.enqueue(MessageClass.LOG, b"x")

        q.ack([99_999])
        q.ack([])

    assert calls == []


def test_hook_runs_inside_the_transaction_after_the_delete(db_path, clock):
    observed = {}

    def hook(conn, totals):
        observed["in_transaction"] = conn.in_transaction
        observed["rows_left"] = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]

    with SqliteQueue(db_path, clock, ack_hook=hook) as q:
        a = q.enqueue(MessageClass.ALERT, b"a")
        q.enqueue(MessageClass.LOG, b"l")

        q.ack([a])

    assert observed == {"in_transaction": True, "rows_left": 1}


def test_hook_writes_commit_together_with_the_delete(db_path, clock):
    def hook(conn, totals):
        conn.execute("UPDATE budget SET used = used + ?", (totals[MessageClass.LOG].payload_bytes,))

    with SqliteQueue(db_path, clock, ack_hook=hook) as q:
        q._conn.execute("CREATE TABLE budget (used INTEGER NOT NULL)")
        q._conn.execute("INSERT INTO budget VALUES (0)")
        seq = q.enqueue(MessageClass.LOG, b"abcd")

        q.ack([seq])

        assert q._conn.execute("SELECT used FROM budget").fetchone()[0] == 4
        assert q.get(seq) is None


def test_a_failing_hook_rolls_back_the_delete_and_its_own_writes(db_path, clock):
    def hook(conn, totals):
        conn.execute("UPDATE budget SET used = used + 100")
        raise _HookBoom("budget write failed")

    with SqliteQueue(db_path, clock, ack_hook=hook) as q:
        q._conn.execute("CREATE TABLE budget (used INTEGER NOT NULL)")
        q._conn.execute("INSERT INTO budget VALUES (0)")
        a = q.enqueue(MessageClass.ALERT, b"a")
        log = q.enqueue(MessageClass.LOG, b"l")

        with pytest.raises(_HookBoom):
            q.ack([a, log])

        assert q.get(a) is not None
        assert q.get(log) is not None
        assert q._conn.execute("SELECT used FROM budget").fetchone()[0] == 0
        assert not q._conn.in_transaction


def test_a_failed_commit_during_ack_deletes_nothing_and_leaves_no_open_transaction(queue):
    seq = queue.enqueue(MessageClass.ALERT, b"a")
    real = queue._conn
    queue._conn = _CommitFailsOnce(real)

    with pytest.raises(sqlite3.OperationalError):
        queue.ack([seq])

    assert not real.in_transaction
    assert queue.ack([seq]) == 1  # the connection is usable and the row survived


def test_select_can_filter_to_logs_under_a_report_backlog(queue):
    for i in range(5):
        queue.enqueue(MessageClass.REPORT, b"r%d" % i)
    queue.enqueue(MessageClass.ALERT, b"a")
    oldest_log = queue.enqueue(MessageClass.LOG, b"l1")
    queue.enqueue(MessageClass.LOG, b"l2")

    batch = queue.select_batch(1, classes={MessageClass.LOG})

    assert [m.seq for m in batch] == [oldest_log]


def test_select_class_subset_keeps_priority_then_seq_order(queue):
    s = _seed_mixed(queue)

    batch = queue.select_batch(10, classes={MessageClass.LOG, MessageClass.REPORT})

    assert [m.seq for m in batch] == [s["rep1"], s["rep2"], s["log1"], s["log2"]]


def test_select_with_a_class_filter_does_not_delete(queue):
    _seed_mixed(queue)

    queue.select_batch(10, classes=[MessageClass.LOG])

    assert sum(queue.count_by_class().values()) == 6


def test_select_with_a_filter_matching_nothing_returns_empty(queue):
    queue.enqueue(MessageClass.ALERT, b"a")

    assert queue.select_batch(5, classes={MessageClass.LOG}) == []


@pytest.mark.parametrize("empty", [set(), [], ()])
def test_select_rejects_an_empty_class_filter(queue, empty):
    with pytest.raises(ValueError):
        queue.select_batch(5, classes=empty)


def test_ack_accepts_a_one_shot_generator(db_path, clock):
    seen = []
    with SqliteQueue(db_path, clock, ack_hook=lambda conn, t: seen.append(dict(t))) as q:
        a = q.enqueue(MessageClass.ALERT, b"abc")
        r = q.enqueue(MessageClass.REPORT, b"12")
        keep = q.enqueue(MessageClass.LOG, b"keep")

        deleted = q.ack(s for s in [a, r, 99_999, r])

        assert deleted == 2
        assert q.get(a) is None and q.get(r) is None
        assert q.get(keep) is not None
    assert seen == [
        {
            MessageClass.ALERT: AckTotals(count=1, payload_bytes=3),
            MessageClass.REPORT: AckTotals(count=1, payload_bytes=2),
        }
    ]


class _HookAbort(BaseException):
    """Not an Exception: like KeyboardInterrupt, `except Exception` misses it."""


def test_a_base_exception_from_the_hook_rolls_back_and_propagates(db_path, clock):
    def hook(conn, totals):
        raise _HookAbort

    with SqliteQueue(db_path, clock, ack_hook=hook) as q:
        seq = q.enqueue(MessageClass.ALERT, b"a")

        with pytest.raises(_HookAbort):
            q.ack([seq])

        assert q.get(seq) is not None
        assert not q._conn.in_transaction


def test_acking_nothing_opens_no_transaction(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.ALERT, b"a")
        statements = []
        q._conn.set_trace_callback(statements.append)

        assert q.ack([]) == 0

        q._conn.set_trace_callback(None)
    assert not [s for s in statements if s.strip().upper().startswith(("BEGIN", "COMMIT"))]
