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
    # Single class: mixed-class batches are forbidden (D15).
    items = [
        (MessageClass.REPORT, b"1"),
        (MessageClass.REPORT, b"2"),
        (MessageClass.REPORT, b"3"),
    ]

    seqs = queue.enqueue_batch(items)

    assert seqs == sorted(seqs)
    assert [queue.get(s).payload for s in seqs] == [b"1", b"2", b"3"]
    assert all(queue.get(s).message_class == MessageClass.REPORT for s in seqs)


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


# --- T5a: class usage accounting (D12), 128 KB ceiling (D9), single-class
# batches (D15).

import itertools  # noqa: E402
import random  # noqa: E402

from edge_store_forward.adapters.sqlite_queue import PayloadTooLargeError  # noqa: E402
from edge_store_forward.config import Config  # noqa: E402

_ZERO = {MessageClass.ALERT: 0, MessageClass.REPORT: 0, MessageClass.LOG: 0}


def _sum_per_class(q):
    totals = dict(_ZERO)
    for value, total in q._conn.execute(
        "SELECT message_class, SUM(LENGTH(payload)) FROM messages GROUP BY message_class"
    ):
        totals[MessageClass(value)] = total
    return totals


def test_usage_of_an_empty_queue_is_zero_for_every_class(queue):
    assert queue.usage() == _ZERO


def test_usage_counts_payload_bytes_per_class(queue):
    queue.enqueue(MessageClass.ALERT, b"12345")
    queue.enqueue_batch([(MessageClass.REPORT, b"123"), (MessageClass.REPORT, b"4567")])
    queue.enqueue(MessageClass.LOG, b"")

    assert queue.usage() == {
        MessageClass.ALERT: 5,
        MessageClass.REPORT: 7,
        MessageClass.LOG: 0,
    }


def test_ack_decrements_usage_by_the_deleted_payloads(queue):
    a = queue.enqueue(MessageClass.ALERT, b"12345")
    queue.enqueue(MessageClass.ALERT, b"123")
    queue.ack([a, 99_999])

    assert queue.usage()[MessageClass.ALERT] == 3


def test_acking_a_duplicate_seq_decrements_usage_once(queue):
    seq = queue.enqueue(MessageClass.REPORT, b"12345")
    queue.enqueue(MessageClass.REPORT, b"123")
    assert queue.usage()[MessageClass.REPORT] == 8

    queue.ack([seq, seq])

    assert queue.usage()[MessageClass.REPORT] == 3


def test_usage_is_updated_before_the_ack_hook_runs(db_path, clock):
    seen = {}

    def hook(conn, totals):
        seen["bytes"] = conn.execute(
            "SELECT bytes FROM class_usage WHERE message_class = ?",
            (int(MessageClass.LOG),),
        ).fetchone()[0]

    with SqliteQueue(db_path, clock, ack_hook=hook) as q:
        keep = q.enqueue(MessageClass.LOG, b"keep")
        gone = q.enqueue(MessageClass.LOG, b"12345")
        assert q.usage()[MessageClass.LOG] == 9

        q.ack([gone])

    assert seen == {"bytes": 4}


def test_a_failing_ack_hook_rolls_usage_back_too(db_path, clock):
    def hook(conn, totals):
        raise _HookBoom

    with SqliteQueue(db_path, clock, ack_hook=hook) as q:
        seq = q.enqueue(MessageClass.REPORT, b"12345")
        assert q.usage()[MessageClass.REPORT] == 5

        with pytest.raises(_HookBoom):
            q.ack([seq])

        assert q.usage()[MessageClass.REPORT] == 5


def test_usage_survives_close_and_reopen(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.REPORT, b"123456")
    with SqliteQueue(db_path, clock) as reopened:
        assert reopened.usage()[MessageClass.REPORT] == 6


def test_usage_always_equals_the_sum_of_the_stored_payloads(queue):
    rng = random.Random(20261126)
    live = []
    for _ in range(300):
        if live and rng.random() < 0.4:
            picked = rng.sample(live, k=min(len(live), rng.randint(1, 4)))
            queue.ack(picked + [99_999_999])
            live = [s for s in live if s not in picked]
        else:
            message_class = rng.choice(list(MessageClass))
            items = [
                (message_class, bytes(rng.randint(0, 40)))
                for _ in range(rng.randint(1, 3))
            ]
            live += queue.enqueue_batch(items)
        assert queue.usage() == _sum_per_class(queue)


def test_corrupted_usage_is_rebuilt_when_the_queue_is_opened(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.ALERT, b"12345")
        q.enqueue(MessageClass.LOG, b"123")
        assert q.usage()[MessageClass.ALERT] == 5
        q._conn.execute("UPDATE class_usage SET bytes = 999")
    with SqliteQueue(db_path, clock) as reopened:
        assert reopened.usage() == {
            MessageClass.ALERT: 5,
            MessageClass.REPORT: 0,
            MessageClass.LOG: 3,
        }


def test_a_missing_usage_row_is_rebuilt_when_the_queue_is_opened(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.REPORT, b"1234")
        assert q.usage()[MessageClass.REPORT] == 4
        q._conn.execute("DELETE FROM class_usage")
    with SqliteQueue(db_path, clock) as reopened:
        assert reopened.usage()[MessageClass.REPORT] == 4


# --- 128 KB ceiling (D9)

def test_a_payload_exactly_at_the_ceiling_is_accepted(db_path, clock):
    config = Config(max_message_bytes=100)
    with SqliteQueue(db_path, clock, config=config) as q:
        seq = q.enqueue(MessageClass.LOG, bytes(100))

        assert q.get(seq) is not None


def test_a_payload_over_the_ceiling_is_rejected_and_nothing_is_written(db_path, clock):
    config = Config(max_message_bytes=100)
    with SqliteQueue(db_path, clock, config=config) as q:
        with pytest.raises(PayloadTooLargeError):
            q.enqueue(MessageClass.LOG, bytes(101))

        assert q.count_by_class() == _ZERO


@pytest.mark.parametrize("oversize_first", [False, True])
def test_one_oversize_item_rejects_the_whole_batch(db_path, clock, oversize_first):
    config = Config(max_message_bytes=100)
    items = [(MessageClass.LOG, b"ok"), (MessageClass.LOG, bytes(101))]
    if oversize_first:
        items.reverse()
    with SqliteQueue(db_path, clock, config=config) as q:
        with pytest.raises(PayloadTooLargeError):
            q.enqueue_batch(items)

        assert q.count_by_class() == _ZERO


def test_the_default_ceiling_is_128_kb(queue):
    queue.enqueue(MessageClass.REPORT, bytes(128 * 1024))
    with pytest.raises(PayloadTooLargeError):
        queue.enqueue(MessageClass.REPORT, bytes(128 * 1024 + 1))


def test_payload_too_large_is_a_value_error():
    assert issubclass(PayloadTooLargeError, ValueError)


# --- single-class batches (D15)

@pytest.mark.parametrize(
    "first, second", list(itertools.permutations(MessageClass, 2))
)
def test_a_mixed_class_batch_is_rejected_and_nothing_is_written(queue, first, second):
    with pytest.raises(ValueError):
        queue.enqueue_batch([(first, b"a"), (second, b"l")])

    assert queue.count_by_class() == _ZERO


def test_a_single_class_batch_is_accepted(queue):
    seqs = queue.enqueue_batch([(MessageClass.REPORT, b"1"), (MessageClass.REPORT, b"2")])

    assert len(seqs) == 2


def test_a_mid_batch_failure_leaves_messages_and_usage_unchanged(queue):
    class FailsOnSecondRow:
        def __init__(self, inner):
            self.inner = inner
            self.calls = 0

        def wall_time(self):
            self.calls += 1
            if self.calls == 3:  # first row of the failing batch is already inserted
                raise _HookBoom("clock failed")
            return self.inner.wall_time()

        def clock_synced(self):
            return self.inner.clock_synced()

        def boot_id(self):
            return self.inner.boot_id()

        def boottime_ns(self):
            return self.inner.boottime_ns()

    queue.enqueue(MessageClass.LOG, b"before")  # wall_time call 1
    usage_before = queue.usage()
    counts_before = queue.count_by_class()
    queue._clock = FailsOnSecondRow(queue._clock)
    queue._clock.calls = 1

    with pytest.raises(_HookBoom):
        queue.enqueue_batch([(MessageClass.LOG, b"12345"), (MessageClass.LOG, b"67890")])

    assert queue.count_by_class() == counts_before
    assert queue.usage() == usage_before


def test_a_mixed_batch_is_rejected_wherever_the_odd_item_sits(queue):
    items = [
        (MessageClass.REPORT, b"1"),
        (MessageClass.REPORT, b"2"),
        (MessageClass.LOG, b"3"),
    ]

    with pytest.raises(ValueError):
        queue.enqueue_batch(items)

    assert queue.count_by_class() == _ZERO


class _FailsOnUsageUpdate:
    """Connection proxy whose class_usage UPDATE fails, as a full disk could."""

    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql, *args):
        if sql.lstrip().upper().startswith("UPDATE CLASS_USAGE"):
            raise sqlite3.OperationalError("database or disk is full")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_a_failed_usage_update_during_enqueue_commits_no_message(queue):
    real = queue._conn
    queue._conn = _FailsOnUsageUpdate(real)

    with pytest.raises(sqlite3.OperationalError):
        queue.enqueue(MessageClass.REPORT, b"12345")

    queue._conn = real
    assert queue.count_by_class() == _ZERO
    assert queue.usage() == _ZERO
    assert not real.in_transaction


def test_a_failed_usage_update_during_ack_deletes_nothing(queue):
    seq = queue.enqueue(MessageClass.REPORT, b"12345")
    real = queue._conn
    queue._conn = _FailsOnUsageUpdate(real)

    with pytest.raises(sqlite3.OperationalError):
        queue.ack([seq])

    queue._conn = real
    assert queue.get(seq) is not None
    assert queue.usage()[MessageClass.REPORT] == 5
    assert not real.in_transaction


_T4_ERA_SCHEMA = """
CREATE TABLE messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    message_class INTEGER NOT NULL,
    payload BLOB NOT NULL,
    created_at REAL NOT NULL,
    clock_synced INTEGER NOT NULL,
    boot_id TEXT NOT NULL,
    boottime_ns INTEGER NOT NULL
);
CREATE INDEX idx_messages_class_seq ON messages (message_class, seq);
"""


def test_a_database_from_before_class_usage_is_upgraded_when_opened(db_path, clock):
    # Schema exactly as at commit 1890891: no class_usage table.
    conn = sqlite3.connect(db_path)
    conn.executescript(_T4_ERA_SCHEMA)
    rows = [
        (MessageClass.ALERT, b"12345"),
        (MessageClass.REPORT, b"123"),
        (MessageClass.REPORT, b"4567"),
        (MessageClass.LOG, b"12"),
    ]
    for message_class, payload in rows:
        conn.execute(
            "INSERT INTO messages (message_class, payload, created_at, clock_synced, "
            "boot_id, boottime_ns) VALUES (?, ?, 1.0, 1, 'old-boot', 1)",
            (int(message_class), payload),
        )
    conn.commit()
    conn.close()

    with SqliteQueue(db_path, clock) as q:
        assert q.usage() == {
            MessageClass.ALERT: 5,
            MessageClass.REPORT: 7,
            MessageClass.LOG: 2,
        }

        new = q.enqueue(MessageClass.LOG, b"123")
        assert q.usage()[MessageClass.LOG] == 5

        assert q.ack([new, 1]) == 2
        assert q.usage() == {
            MessageClass.ALERT: 0,
            MessageClass.REPORT: 7,
            MessageClass.LOG: 2,
        }


# --- D4: opening a healthy database must not write (a full disk must not
# turn every restart into a crash loop).
#
# Fault injection: a SQLite authorizer on the queue's own connection denies
# every statement that writes. It works at the engine level, so it also covers
# statements run inside executescript and PRAGMAs, which a Python-level
# connection proxy cannot see. The cost: the error is "not authorized" (a
# sqlite3.DatabaseError), not the "disk is full" OperationalError.

_WRITE_ACTIONS = {
    sqlite3.SQLITE_INSERT,
    sqlite3.SQLITE_UPDATE,
    sqlite3.SQLITE_DELETE,
    sqlite3.SQLITE_CREATE_TABLE,
    sqlite3.SQLITE_CREATE_INDEX,
    sqlite3.SQLITE_DROP_TABLE,
    sqlite3.SQLITE_DROP_INDEX,
    sqlite3.SQLITE_ALTER_TABLE,
}


def _deny_writes(action, *_args):
    return sqlite3.SQLITE_DENY if action in _WRITE_ACTIONS else sqlite3.SQLITE_OK


@pytest.fixture
def instrument_connect(monkeypatch):
    """Patch sqlite3.connect so the next opens get a hook installed before
    any statement runs. Returns a setter: `set(authorizer=..., trace=...)`."""
    real_connect = sqlite3.connect
    state = {"authorizer": None, "trace": None}

    def connect(*args, **kwargs):
        conn = real_connect(*args, **kwargs)
        if state["authorizer"] is not None:
            conn.set_authorizer(state["authorizer"])
        if state["trace"] is not None:
            conn.set_trace_callback(state["trace"])
        return conn

    monkeypatch.setattr(sqlite3, "connect", connect)

    def set_hooks(authorizer=None, trace=None):
        state["authorizer"] = authorizer
        state["trace"] = trace

    return set_hooks


def _healthy_db(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.ALERT, b"12345")
        q.enqueue_batch([(MessageClass.LOG, b"12"), (MessageClass.LOG, b"345")])


def test_a_healthy_database_opens_when_every_write_fails(
    db_path, clock, instrument_connect
):
    _healthy_db(db_path, clock)
    instrument_connect(authorizer=_deny_writes)

    with SqliteQueue(db_path, clock) as q:
        assert q.usage() == {
            MessageClass.ALERT: 5,
            MessageClass.REPORT: 0,
            MessageClass.LOG: 5,
        }


def test_the_fault_injection_really_blocks_writes(db_path, clock, instrument_connect):
    # Guards test 1: with writes denied, a write must fail, so a pass above
    # means the open path wrote nothing rather than the injection being inert.
    _healthy_db(db_path, clock)
    instrument_connect(authorizer=_deny_writes)

    with SqliteQueue(db_path, clock) as q:
        with pytest.raises(sqlite3.DatabaseError):
            q.enqueue(MessageClass.LOG, b"x")


def test_reopening_a_healthy_database_issues_no_write_statement(
    db_path, clock, instrument_connect
):
    _healthy_db(db_path, clock)
    statements = []
    instrument_connect(trace=statements.append)

    with SqliteQueue(db_path, clock):
        pass

    writes = [
        s
        for s in statements
        if s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "BEGIN IMMEDIATE"))
    ]
    assert writes == []


def test_drift_that_needs_repair_fails_explicitly_when_writes_fail(
    db_path, clock, instrument_connect
):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.REPORT, b"1234")
        q._conn.execute("UPDATE class_usage SET bytes = 999")
    instrument_connect(authorizer=_deny_writes)

    with pytest.raises(sqlite3.DatabaseError):
        SqliteQueue(db_path, clock)


def _cap_pages_at_current_size(monkeypatch, db_path):
    """Make SQLite itself raise SQLITE_FULL on any growth of the database."""
    probe = sqlite3.connect(db_path)
    pages = probe.execute("PRAGMA page_count").fetchone()[0]
    probe.close()
    real_connect = sqlite3.connect

    def connect(*args, **kwargs):
        conn = real_connect(*args, **kwargs)
        conn.execute(f"PRAGMA max_page_count = {pages}")
        return conn

    monkeypatch.setattr(sqlite3, "connect", connect)


def test_a_healthy_database_opens_under_a_real_sqlite_full(db_path, clock, monkeypatch):
    """The page limit is real SQLITE_FULL raised by SQLite, not an injected fault.

    Limitation: `max_page_count` caps the main database file only. It does not
    cover creating the -wal and -shm files, so this does not prove that open
    survives a full filesystem. That case is T6 (an open failure becomes
    retryable with backoff in the supervisor).
    """
    _healthy_db(db_path, clock)
    _cap_pages_at_current_size(monkeypatch, db_path)

    with SqliteQueue(db_path, clock) as q:
        assert q.usage() == {
            MessageClass.ALERT: 5,
            MessageClass.REPORT: 0,
            MessageClass.LOG: 5,
        }
        # Guard: the limit is live, so growth on this same connection fails.
        with pytest.raises(sqlite3.OperationalError, match="full"):
            q.enqueue(MessageClass.LOG, bytes(20_000))


def test_usage_repair_under_a_real_sqlite_full_rewrites_in_place(
    db_path, clock, monkeypatch
):
    """Drift variant. The repair rewrites three tiny rows and needs no new
    page, so it succeeds even when the database cannot grow. (Same limitation
    as above: only the main file is capped.)"""
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.REPORT, b"1234")
        q._conn.execute("UPDATE class_usage SET bytes = 999")
    _cap_pages_at_current_size(monkeypatch, db_path)

    with SqliteQueue(db_path, clock) as q:
        assert q.usage()[MessageClass.REPORT] == 4
        with pytest.raises(sqlite3.OperationalError, match="full"):
            q.enqueue(MessageClass.LOG, bytes(20_000))


# --- T5b: cap enforcement at enqueue (D11, D14, D15), loss counters (D13a),
# queue_epoch (D13b).

import uuid  # noqa: E402

from edge_store_forward.adapters.sqlite_queue import (  # noqa: E402
    DropCounters,
    QueueFullError,
)

_CAPPED = [MessageClass.ALERT, MessageClass.REPORT]


def _small_config(alert=20, report=20, log=20):
    return Config(
        max_message_bytes=10,
        alert_cap_bytes=alert,
        report_cap_bytes=report,
        log_cap_bytes=log,
    )


@pytest.fixture
def small(db_path, clock):
    """A queue with 20-byte caps per class and a 10-byte message ceiling."""
    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        yield q


def _bytes(n, tag=0):
    return bytes([65 + tag]) * n


def _rows(q):
    return list(q._conn.execute("SELECT seq, message_class, payload FROM messages ORDER BY seq"))


def _no_drops():
    return DropCounters(logs_dropped=0, log_bytes_dropped=0)


def _snapshot(q):
    return _rows(q), q.usage(), q.drop_counters()


# -- exception hierarchy (D15): callers can tell the three rejections apart.


def test_queue_full_is_not_a_value_error():
    # Invalid batch (ValueError) vs backpressure (QueueFullError): different
    # recovery, so a caller's `except ValueError` must not swallow a full queue.
    assert not issubclass(QueueFullError, ValueError)
    assert issubclass(QueueFullError, Exception)


def test_the_two_value_errors_are_not_queue_full(small):
    with pytest.raises(PayloadTooLargeError) as too_large:
        small.enqueue(MessageClass.REPORT, _bytes(11))
    assert not isinstance(too_large.value, QueueFullError)
    with pytest.raises(ValueError) as mixed:
        small.enqueue_batch([(MessageClass.REPORT, b"1"), (MessageClass.LOG, b"2")])
    assert not isinstance(mixed.value, QueueFullError)


def test_a_validation_error_wins_over_a_full_queue(small):
    small.enqueue_batch([(MessageClass.REPORT, _bytes(10)), (MessageClass.REPORT, _bytes(10))])

    with pytest.raises(PayloadTooLargeError):
        small.enqueue(MessageClass.REPORT, _bytes(11))
    with pytest.raises(ValueError) as mixed:
        small.enqueue_batch([(MessageClass.REPORT, b"1"), (MessageClass.LOG, b"2")])
    assert not isinstance(mixed.value, QueueFullError)
    assert small.drop_counters() == _no_drops()


def test_queue_full_error_carries_the_numbers():
    err = QueueFullError(MessageClass.REPORT, requested_bytes=11, used_bytes=10, cap_bytes=20)

    assert (err.message_class, err.requested_bytes, err.used_bytes, err.cap_bytes) == (
        MessageClass.REPORT,
        11,
        10,
        20,
    )


# -- alert and report admission (D14, D15): rejected whole, boundary exact.


@pytest.mark.parametrize("message_class", _CAPPED)
@pytest.mark.parametrize("second, expected", [(10, 20), (9, 19)], ids=["at-cap", "just-under"])
def test_a_batch_that_fits_the_cap_is_accepted(small, message_class, second, expected):
    seqs = small.enqueue_batch([(message_class, _bytes(10)), (message_class, _bytes(second))])

    assert len(seqs) == 2
    assert small.usage()[message_class] == expected


@pytest.mark.parametrize("message_class", _CAPPED)
def test_a_batch_one_byte_over_the_cap_is_rejected(small, message_class):
    small.enqueue_batch([(message_class, _bytes(10)), (message_class, _bytes(10))])

    with pytest.raises(QueueFullError):
        small.enqueue(message_class, b"x")


@pytest.mark.parametrize("message_class", _CAPPED)
def test_a_rejected_batch_writes_nothing_and_consumes_no_seq(small, message_class):
    first = small.enqueue(message_class, _bytes(10))
    before = _snapshot(small)

    with pytest.raises(QueueFullError) as info:
        small.enqueue_batch([(message_class, _bytes(6)), (message_class, _bytes(5))])

    assert _snapshot(small) == before
    assert not small._conn.in_transaction
    assert (info.value.message_class, info.value.requested_bytes) == (message_class, 11)
    assert (info.value.used_bytes, info.value.cap_bytes) == (10, 20)
    # AUTOINCREMENT was not advanced: the rejection rolled back, and
    # sqlite_sequence rolls back with it, so no seq was consumed.
    assert small.enqueue(message_class, b"x") == first + 1


@pytest.mark.parametrize("message_class", _CAPPED)
def test_a_batch_that_never_fits_is_rejected_on_an_empty_queue(small, message_class):
    items = [(message_class, _bytes(10)), (message_class, _bytes(10)), (message_class, b"x")]

    with pytest.raises(QueueFullError):
        small.enqueue_batch(items)

    assert _rows(small) == []
    assert small.usage() == _ZERO


@pytest.mark.parametrize("message_class", _CAPPED)
def test_a_full_class_accepts_again_after_an_ack(small, message_class):
    seqs = small.enqueue_batch([(message_class, _bytes(10)), (message_class, _bytes(10))])
    with pytest.raises(QueueFullError):
        small.enqueue(message_class, _bytes(10))

    small.ack([seqs[0]])
    small.enqueue(message_class, _bytes(10))

    assert small.usage()[message_class] == 20


@pytest.mark.parametrize("message_class", _CAPPED)
def test_a_rejected_alert_or_report_never_evicts_or_deletes_anything(small, message_class):
    small.enqueue_batch([(MessageClass.LOG, _bytes(10, 1)), (MessageClass.LOG, _bytes(10, 2))])
    small.enqueue_batch([(message_class, _bytes(10)), (message_class, _bytes(10))])
    before = _snapshot(small)

    with pytest.raises(QueueFullError):
        small.enqueue(message_class, b"x")

    assert _snapshot(small) == before
    assert small.drop_counters() == _no_drops()


def test_caps_are_independent_per_class(small):
    small.enqueue_batch([(MessageClass.REPORT, _bytes(10)), (MessageClass.REPORT, _bytes(10))])
    with pytest.raises(QueueFullError):
        small.enqueue(MessageClass.REPORT, b"x")

    # A full report class does not use up the alert or log room (D11).
    small.enqueue_batch([(MessageClass.ALERT, _bytes(10)), (MessageClass.ALERT, _bytes(10))])
    small.enqueue_batch([(MessageClass.LOG, _bytes(10)), (MessageClass.LOG, _bytes(10))])
    assert small.usage() == {
        MessageClass.ALERT: 20,
        MessageClass.REPORT: 20,
        MessageClass.LOG: 20,
    }


def test_an_empty_batch_is_accepted_on_a_full_class(small):
    small.enqueue_batch([(MessageClass.REPORT, _bytes(10)), (MessageClass.REPORT, _bytes(10))])

    assert small.enqueue_batch([]) == []


# -- log admission (D13a, D15): evict the oldest queued logs, all in one commit.


def test_logs_that_fit_evict_nothing_and_count_nothing(small):
    small.enqueue_batch([(MessageClass.LOG, _bytes(10)), (MessageClass.LOG, _bytes(9))])

    assert small.drop_counters() == _no_drops()
    assert len(_rows(small)) == 2


def test_logs_that_reach_the_log_cap_exactly_evict_nothing(small):
    small.enqueue_batch([(MessageClass.LOG, _bytes(10)), (MessageClass.LOG, _bytes(5))])
    small.enqueue(MessageClass.LOG, _bytes(5))

    assert small.usage()[MessageClass.LOG] == 20
    assert small.drop_counters() == _no_drops()


def test_one_byte_over_the_log_cap_evicts_the_oldest_log(small):
    seqs = small.enqueue_batch([(MessageClass.LOG, _bytes(5, i)) for i in range(4)])

    new = small.enqueue(MessageClass.LOG, b"x")

    assert [row[0] for row in _rows(small)] == [*seqs[1:], new]
    assert small.usage()[MessageClass.LOG] == 16
    assert small.drop_counters() == DropCounters(logs_dropped=1, log_bytes_dropped=5)


def test_eviction_removes_exactly_as_many_logs_as_needed(small):
    seqs = small.enqueue_batch([(MessageClass.LOG, _bytes(4, i)) for i in range(5)])

    # 20 queued, 9 incoming, cap 20: 9 bytes must go. Two logs free 8 (not
    # enough), three free 12.
    new = small.enqueue_batch([(MessageClass.LOG, _bytes(9, 7))])

    assert [row[0] for row in _rows(small)] == [*seqs[3:], *new]
    assert small.usage()[MessageClass.LOG] == 17
    assert small.drop_counters() == DropCounters(logs_dropped=3, log_bytes_dropped=12)


def test_a_victim_that_frees_exactly_the_needed_bytes_is_the_last_one(small):
    seqs = small.enqueue_batch([(MessageClass.LOG, _bytes(10, i)) for i in range(2)])

    # 20 queued, 10 incoming: exactly 10 bytes must go. The first log frees
    # exactly that, so the second (older than the incoming batch) must stay.
    new = small.enqueue(MessageClass.LOG, _bytes(10, 5))

    assert [row[0] for row in _rows(small)] == [seqs[1], new]
    assert small.drop_counters() == DropCounters(logs_dropped=1, log_bytes_dropped=10)


def test_eviction_goes_by_seq_not_by_size(small):
    seqs = small.enqueue_batch(
        [(MessageClass.LOG, _bytes(10, 0))]
        + [(MessageClass.LOG, _bytes(2, i)) for i in range(1, 6)]
    )

    # 20 queued, 3 incoming: one byte... three bytes must go. The two-byte logs
    # would free it in two evictions, but the OLDEST log (10 bytes) goes first.
    small.enqueue(MessageClass.LOG, _bytes(3, 9))

    remaining = [row[0] for row in _rows(small)]
    assert seqs[0] not in remaining
    assert remaining[:5] == seqs[1:]
    assert small.drop_counters() == DropCounters(logs_dropped=1, log_bytes_dropped=10)


def test_eviction_never_touches_alerts_or_reports_even_when_older(small):
    alert = small.enqueue(MessageClass.ALERT, _bytes(10))
    report = small.enqueue(MessageClass.REPORT, _bytes(10))
    logs = small.enqueue_batch([(MessageClass.LOG, _bytes(10, 1)), (MessageClass.LOG, _bytes(10, 2))])

    small.enqueue(MessageClass.LOG, _bytes(10, 3))

    remaining = [row[0] for row in _rows(small)]
    assert alert in remaining and report in remaining
    assert logs[0] not in remaining and logs[1] in remaining
    assert small.usage()[MessageClass.ALERT] == 10
    assert small.usage()[MessageClass.REPORT] == 10
    assert small.drop_counters() == DropCounters(logs_dropped=1, log_bytes_dropped=10)


def test_the_incoming_log_batch_is_never_evicted_to_make_room_for_itself(small):
    old = small.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(10, 1))])

    new = small.enqueue_batch([(MessageClass.LOG, _bytes(10, 2)), (MessageClass.LOG, _bytes(10, 3))])

    assert [row[0] for row in _rows(small)] == new
    assert not set(old) & {row[0] for row in _rows(small)}
    assert small.usage()[MessageClass.LOG] == 20
    assert small.drop_counters() == DropCounters(logs_dropped=2, log_bytes_dropped=20)


def test_a_log_batch_larger_than_the_log_cap_is_rejected_and_evicts_nothing(small):
    small.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(5, 1))])
    before = _snapshot(small)

    with pytest.raises(QueueFullError) as info:
        small.enqueue_batch(
            [(MessageClass.LOG, _bytes(10)), (MessageClass.LOG, _bytes(10)), (MessageClass.LOG, b"x")]
        )

    assert _snapshot(small) == before
    assert not small._conn.in_transaction
    assert info.value.requested_bytes > info.value.cap_bytes


def test_a_log_batch_exactly_the_size_of_the_cap_is_accepted(small):
    small.enqueue(MessageClass.LOG, _bytes(10, 0))

    new = small.enqueue_batch([(MessageClass.LOG, _bytes(10, 1)), (MessageClass.LOG, _bytes(10, 2))])

    assert [row[0] for row in _rows(small)] == new
    assert small.drop_counters() == DropCounters(logs_dropped=1, log_bytes_dropped=10)


def test_drop_counters_accumulate_across_evictions(small):
    small.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(10, 1))])
    small.enqueue(MessageClass.LOG, _bytes(10, 2))
    small.enqueue(MessageClass.LOG, _bytes(7, 3))

    assert small.drop_counters() == DropCounters(logs_dropped=2, log_bytes_dropped=20)


def test_drop_counters_and_usage_survive_close_and_reopen(db_path, clock):
    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        q.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(10, 1))])
        q.enqueue(MessageClass.LOG, _bytes(10, 2))
        expected = DropCounters(logs_dropped=1, log_bytes_dropped=10)
        assert q.drop_counters() == expected

    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        assert q.drop_counters() == expected
        assert q.usage()[MessageClass.LOG] == 20
        q.enqueue(MessageClass.LOG, _bytes(10, 3))  # keeps counting from the stored value
        assert q.drop_counters() == DropCounters(logs_dropped=2, log_bytes_dropped=20)


def test_ack_does_not_touch_the_drop_counters(small):
    seqs = small.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(10, 1))])
    new = small.enqueue(MessageClass.LOG, _bytes(10, 2))  # evicts seqs[0]
    before = small.drop_counters()

    # Acking a delivered log, and a log that was already evicted, is not loss.
    assert small.ack([seqs[0], seqs[1], new]) == 2

    assert small.drop_counters() == before == DropCounters(1, 10)


def test_a_fresh_queue_starts_the_counters_at_zero(small):
    assert small.drop_counters() == _no_drops()


# -- atomicity (D15): a failure anywhere in an evicting enqueue changes nothing.


def _evicting_setup(q):
    q.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(10, 1))])
    return _snapshot(q)


def test_a_failed_commit_of_an_evicting_batch_restores_rows_usage_and_counters(small):
    before = _evicting_setup(small)
    real = small._conn
    small._conn = _CommitFailsOnce(real)

    with pytest.raises(sqlite3.OperationalError, match="disk is full"):
        small.enqueue_batch([(MessageClass.LOG, _bytes(10, 2)), (MessageClass.LOG, _bytes(10, 3))])

    small._conn = real
    assert not real.in_transaction
    assert _snapshot(small) == before


class _FailsOnCounterUpdate:
    """Connection proxy whose queue_meta UPDATE fails (the drop counters)."""

    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql, *args):
        stripped = sql.lstrip().upper()
        if stripped.startswith("UPDATE") and "QUEUE_META" in stripped:
            raise sqlite3.OperationalError("database or disk is full")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_a_failed_counter_update_leaves_the_evicted_logs_in_place(small):
    before = _evicting_setup(small)
    real = small._conn
    small._conn = _FailsOnCounterUpdate(real)

    with pytest.raises(sqlite3.OperationalError):
        small.enqueue(MessageClass.LOG, _bytes(10, 2))

    small._conn = real
    assert not real.in_transaction
    assert _snapshot(small) == before


class _FailsOnLastRow:
    """Clock that fails on the final stamp of a batch, after eviction began."""

    def __init__(self, inner, fail_on_call):
        self.inner = inner
        self.calls = 0
        self.fail_on_call = fail_on_call

    def wall_time(self):
        self.calls += 1
        if self.calls == self.fail_on_call:
            raise _HookBoom("clock failed")
        return self.inner.wall_time()

    def clock_synced(self):
        return self.inner.clock_synced()

    def boot_id(self):
        return self.inner.boot_id()

    def boottime_ns(self):
        return self.inner.boottime_ns()


def test_a_failure_while_inserting_after_eviction_restores_everything(small):
    before = _evicting_setup(small)
    small._clock = _FailsOnLastRow(small._clock, fail_on_call=2)  # second row of the batch

    with pytest.raises(_HookBoom):
        small.enqueue_batch([(MessageClass.LOG, _bytes(10, 2)), (MessageClass.LOG, _bytes(10, 3))])

    assert not small._conn.in_transaction
    assert _snapshot(small) == before


def test_the_queue_still_works_after_a_failed_evicting_batch(small):
    _evicting_setup(small)
    real = small._conn
    small._conn = _CommitFailsOnce(real)
    with pytest.raises(sqlite3.OperationalError):
        small.enqueue(MessageClass.LOG, _bytes(10, 2))
    small._conn = real

    small.enqueue(MessageClass.LOG, _bytes(10, 2))

    assert small.drop_counters() == DropCounters(logs_dropped=1, log_bytes_dropped=10)


# -- model-based invariant: rows, usage and counters agree after every outcome.


@pytest.mark.parametrize("seed", range(5))
def test_rows_usage_and_counters_agree_with_a_model_after_every_operation(db_path, clock, seed):
    rng = random.Random(seed)
    caps = {MessageClass.ALERT: 20, MessageClass.REPORT: 20, MessageClass.LOG: 20}
    model = {c: [] for c in MessageClass}  # class -> [(seq, payload)] in seq order
    dropped = [0, 0]
    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        for step in range(150):
            if rng.random() < 0.25 and any(model.values()):
                victims = [s for c in MessageClass for s, _ in model[c] if rng.random() < 0.5]
                q.ack(victims)
                for c in MessageClass:
                    model[c] = [(s, p) for s, p in model[c] if s not in victims]
            else:
                message_class = rng.choice(list(MessageClass))
                items = [
                    (message_class, _bytes(rng.randint(1, 10), rng.randint(0, 20)))
                    for _ in range(rng.randint(1, 3))
                ]
                incoming = sum(len(p) for _, p in items)
                used = sum(len(p) for _, p in model[message_class])
                cap = caps[message_class]
                if message_class is MessageClass.LOG and incoming <= cap:
                    evicted = []
                    while used + incoming > cap:
                        evicted.append(model[message_class].pop(0))
                        used -= len(evicted[-1][1])
                    dropped[0] += len(evicted)
                    dropped[1] += sum(len(p) for _, p in evicted)
                    fits = True
                else:
                    fits = used + incoming <= cap
                try:
                    seqs = q.enqueue_batch(items)
                except QueueFullError:
                    assert not fits, f"step {step}: rejected a batch that fits"
                else:
                    assert fits, f"step {step}: accepted a batch that does not fit"
                    model[message_class] += [(s, p) for s, (_, p) in zip(seqs, items)]
            expected_rows = sorted(
                (s, int(c), p) for c in MessageClass for s, p in model[c]
            )
            assert _rows(q) == expected_rows, f"step {step}"
            assert q.usage() == {c: sum(len(p) for _, p in model[c]) for c in MessageClass}
            assert q.usage() == _sum_per_class(q)
            assert q.drop_counters() == DropCounters(*dropped)


# -- queue_epoch (D13b)


def test_the_epoch_is_a_uuid4_string(small):
    parsed = uuid.UUID(small.queue_epoch)

    assert parsed.version == 4
    assert small.queue_epoch == str(parsed)


def test_the_epoch_is_stable_across_reopens(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        first = q.queue_epoch
        q.enqueue(MessageClass.LOG, b"x")
    for _ in range(2):
        with SqliteQueue(db_path, clock) as q:
            assert q.queue_epoch == first


def test_a_new_database_gets_a_different_epoch(tmp_path, clock):
    with SqliteQueue(tmp_path / "a.db", clock) as a, SqliteQueue(tmp_path / "b.db", clock) as b:
        assert a.queue_epoch != b.queue_epoch


def test_the_epoch_does_not_change_with_traffic_eviction_or_ack(db_path, clock):
    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        epoch = q.queue_epoch
        seqs = q.enqueue_batch([(MessageClass.LOG, _bytes(10, 0)), (MessageClass.LOG, _bytes(10, 1))])
        q.enqueue(MessageClass.LOG, _bytes(10, 2))
        q.ack(seqs)
        assert q.queue_epoch == epoch


def test_queue_meta_holds_exactly_one_row(db_path, clock):
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.LOG, b"x")
    with SqliteQueue(db_path, clock) as q:
        epoch = q.queue_epoch  # stub raises here; the table is read after
        (count,) = q._conn.execute("SELECT COUNT(*) FROM queue_meta").fetchone()
        (stored,) = q._conn.execute("SELECT queue_epoch FROM queue_meta").fetchone()
        assert count == 1
        assert stored == epoch


_T5A_ERA_SCHEMA = _T4_ERA_SCHEMA + """
CREATE TABLE class_usage (
    message_class INTEGER PRIMARY KEY,
    bytes INTEGER NOT NULL
);
INSERT INTO class_usage VALUES (0, 5), (1, 3), (2, 0);
"""


def _make_t5a_db(db_path):
    """Schema exactly as at commit e179134: class_usage but no queue_meta."""
    conn = sqlite3.connect(db_path)
    conn.executescript(_T5A_ERA_SCHEMA)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executemany(
        "INSERT INTO messages (message_class, payload, created_at, clock_synced, "
        "boot_id, boottime_ns) VALUES (?, ?, 1.0, 1, 'old-boot', 1)",
        [(0, b"12345"), (1, b"123")],
    )
    conn.commit()
    conn.close()


def test_a_database_from_before_queue_meta_is_upgraded_with_a_new_epoch(db_path, clock):
    # A pre-epoch database is a NEW series from the cloud's point of view: it
    # has no identity and no loss history, so it gets a fresh epoch and zeroed
    # counters. Its rows and seqs are kept.
    _make_t5a_db(db_path)

    with SqliteQueue(db_path, clock) as q:
        epoch = q.queue_epoch
        assert uuid.UUID(epoch).version == 4
        assert q.drop_counters() == _no_drops()
        assert [row[0] for row in _rows(q)] == [1, 2]
        assert q.usage()[MessageClass.ALERT] == 5
        new = q.enqueue(MessageClass.LOG, b"z")
        assert new == 3

    with SqliteQueue(db_path, clock) as q:
        assert q.queue_epoch == epoch


def test_reopening_an_upgraded_database_issues_no_write_statement(
    db_path, clock, instrument_connect
):
    _make_t5a_db(db_path)
    with SqliteQueue(db_path, clock) as q:
        epoch = q.queue_epoch
    statements = []
    instrument_connect(trace=statements.append)

    with SqliteQueue(db_path, clock) as q:
        assert q.queue_epoch == epoch
        assert q.drop_counters() == _no_drops()

    writes = [
        s
        for s in statements
        if s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "BEGIN IMMEDIATE", "CREATE"))
    ]
    assert writes == []


# -- D4 (T5a lesson): reading the epoch and counters on a healthy open writes
# nothing.


def test_a_healthy_open_that_reads_the_epoch_and_counters_issues_no_write(
    db_path, clock, instrument_connect
):
    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        q.enqueue_batch([(MessageClass.LOG, _bytes(10)), (MessageClass.LOG, _bytes(10))])
        q.enqueue(MessageClass.LOG, _bytes(10, 1))
        epoch, counters = q.queue_epoch, q.drop_counters()
    statements = []
    instrument_connect(trace=statements.append)

    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        assert (q.queue_epoch, q.drop_counters()) == (epoch, counters)

    writes = [
        s
        for s in statements
        if s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "BEGIN IMMEDIATE", "CREATE"))
    ]
    assert writes == []


def test_a_healthy_database_opens_and_is_readable_when_every_write_fails(
    db_path, clock, instrument_connect
):
    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        q.enqueue_batch([(MessageClass.LOG, _bytes(10)), (MessageClass.LOG, _bytes(10))])
        q.enqueue(MessageClass.LOG, _bytes(10, 1))
        epoch, counters = q.queue_epoch, q.drop_counters()
    instrument_connect(authorizer=_deny_writes)

    with SqliteQueue(db_path, clock, config=_small_config()) as q:
        assert q.queue_epoch == epoch
        assert q.drop_counters() == counters
        assert counters == DropCounters(1, 10)


class _InterleaveBeforeBegin:
    """Connection proxy: on the first BEGIN IMMEDIATE it runs `action` (another
    connection's commit) and only then forwards the BEGIN. This is the exact
    window between "read usage" and "take the write lock" a TOCTOU bug leaves
    open, hit deterministically with no threads."""

    def __init__(self, conn, action):
        self._conn = conn
        self._action = action
        self.fired = False

    def execute(self, sql, *args):
        if sql == "BEGIN IMMEDIATE" and not self.fired:
            self.fired = True
            self._action()
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.parametrize("message_class", _CAPPED)
def test_a_commit_between_the_cap_check_and_the_write_lock_cannot_overflow(
    db_path, clock, message_class
):
    # Each batch fits alone (12 <= 20); together (24) they do not. A commits
    # while B is about to take the write lock, so B's cap check is only correct
    # if it runs after BEGIN IMMEDIATE.
    with SqliteQueue(db_path, clock, config=_small_config()) as a, SqliteQueue(
        db_path, clock, config=_small_config()
    ) as b:
        real = b._conn
        interleave = _InterleaveBeforeBegin(
            real,
            lambda: a.enqueue_batch([(message_class, _bytes(6, 0)), (message_class, _bytes(6, 1))]),
        )
        b._conn = interleave

        with pytest.raises(QueueFullError):
            b.enqueue_batch([(message_class, _bytes(6, 2)), (message_class, _bytes(6, 3))])

        b._conn = real
        assert interleave.fired
        assert not real.in_transaction
        assert a.usage()[message_class] == b.usage()[message_class] == 12
        assert len(_rows(a)) == 2


def test_the_epoch_is_created_with_the_database_not_on_first_read(
    db_path, clock, instrument_connect
):
    # A database created and closed without anyone reading the epoch must
    # already hold it: a later open on a full disk cannot create it (D4).
    with SqliteQueue(db_path, clock) as q:
        q.enqueue(MessageClass.LOG, b"x")
    instrument_connect(authorizer=_deny_writes)

    with SqliteQueue(db_path, clock) as q:
        assert uuid.UUID(q.queue_epoch).version == 4
        assert q.drop_counters() == _no_drops()


def test_a_zero_byte_log_ahead_of_the_threshold_is_evicted_and_counted(small):
    # Strictly oldest first: age decides, not size. An empty log (allowed, D9)
    # in front of the victims goes first and counts as a dropped message.
    seqs = small.enqueue_batch([(MessageClass.LOG, b""), (MessageClass.LOG, _bytes(10, 1))])
    small.enqueue(MessageClass.LOG, _bytes(10, 2))
    small.enqueue(MessageClass.LOG, _bytes(5, 3))  # 20 + 5 > 20: 5 bytes must go

    assert seqs[0] not in [row[0] for row in _rows(small)]
    assert small.drop_counters() == DropCounters(logs_dropped=2, log_bytes_dropped=10)
