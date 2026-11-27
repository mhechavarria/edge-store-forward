"""T13: the forwarder happy path and the decisions behind it (D1, D9, D13c, D17).

The link comes up through `FakeBroker.connect()` in the test body. The D17(f)
lifecycle table is reasoning in the decisions doc, not one test per cell.
"""

import sqlite3

import pytest

from edge_store_forward.adapters.fake_broker import FakeBroker
from edge_store_forward.adapters.sqlite_queue import SqliteQueue
from edge_store_forward.config import Config
from edge_store_forward.domain.forwarder import Forwarder
from edge_store_forward.domain.message import MessageClass, MessageId
from edge_store_forward.domain.scheduler import StrictPriorityScheduler
from edge_store_forward.ports.transport import PubAck

ALERT, REPORT, LOG = MessageClass.ALERT, MessageClass.REPORT, MessageClass.LOG
DEVICE = "dev-1"
DISK_FULL = sqlite3.OperationalError("database or disk is full")


class FakeClock:
    def __init__(self):
        self.now = 1_700_000_000.0

    def wall_time(self):
        self.now += 1.0
        return self.now

    def clock_synced(self):
        return True

    def boot_id(self):
        return "boot-A"

    def boottime_ns(self):
        return 1


class SpyQueue:
    """Real queue underneath; records each ack call so tests can count them."""

    def __init__(self, inner):
        self.inner = inner
        self.ack_calls = []

    @property
    def queue_epoch(self):
        return self.inner.queue_epoch

    def select_batch(self, limit, classes=None):
        return self.inner.select_batch(limit, classes)

    def ack(self, seqs):
        seqs = sorted(seqs)
        self.ack_calls.append(seqs)
        return self.inner.ack(seqs)


class CutsOnNthPublish(FakeBroker):
    """The link drops between the forwarder's check and its publish (D16g)."""

    def __init__(self, nth):
        super().__init__()
        self.nth, self.calls = nth, 0

    def publish(self, message_id, payload):
        self.calls += 1
        if self.calls == self.nth:
            self.cut()
        super().publish(message_id, payload)


class InjectingBroker(FakeBroker):
    """Lets a test put an event on the stream that a correct broker never sends."""

    def inject(self, event):
        self._events.append(event)


class Rig:
    def __init__(self, tmp_path, window=10, config=None, broker=None, device=DEVICE):
        self.path, self.config, self.clock = tmp_path / "q.db", config, FakeClock()
        self.ack_error = None
        self.broker = broker or FakeBroker()
        self.raw = SqliteQueue(self.path, self.clock, ack_hook=self._hook, config=config)
        self.queue = SpyQueue(self.raw)
        self.fwd = Forwarder(
            device, self.queue, self.broker, StrictPriorityScheduler(self.queue), window
        )
        self.extra = []

    def _hook(self, conn, totals):
        if self.ack_error is not None:
            raise self.ack_error

    def put(self, message_class, n):
        return self.raw.enqueue_batch([(message_class, b"m%d" % i) for i in range(n)])

    def step_up(self):
        self.broker.connect()
        self.fwd.step(0)

    def delivered(self):
        return [d.message_id.seq for d in self.broker.deliveries]

    def rows(self):
        return [m.seq for m in self.raw.select_batch(1000)]

    def close(self):
        for q in [self.raw, *self.extra]:
            q.close()


@pytest.fixture
def make_rig(tmp_path):
    rigs = []

    def factory(**kw):
        rigs.append(Rig(tmp_path, **kw))
        return rigs[-1]

    yield factory
    for rig in rigs:
        rig.close()


def test_drain_is_alert_then_report_then_log_and_seq_order_within_a_class(make_rig):
    """Strict priority (D1, D17a): enqueue order must not decide the publish order."""
    rig = make_rig()
    log1 = rig.put(LOG, 1)[0]
    rep1 = rig.put(REPORT, 1)[0]
    alert1 = rig.put(ALERT, 1)[0]
    rep2 = rig.put(REPORT, 1)[0]
    alert2 = rig.put(ALERT, 1)[0]
    rig.step_up()
    assert rig.delivered() == [alert1, alert2, rep1, rep2, log1]


def test_window_is_never_exceeded_and_refills_exactly_as_pubacks_arrive(make_rig):
    """D9 window of 10: freed slots are refilled with the NEXT seqs, never with in-flight ones."""
    rig = make_rig()
    rows = rig.put(REPORT, 25)
    rig.broker.hold_pubacks()
    rig.step_up()
    rig.fwd.step(0)
    assert rig.delivered() == rows[:10]
    rig.broker.release_pubacks(3)
    rig.fwd.step(0)
    assert rig.delivered() == rows[:13]
    assert len(rig.fwd.in_flight) == 10


def test_a_row_is_deleted_only_by_its_puback_and_all_acks_of_a_step_share_one_call(make_rig):
    """D1 and D6: delete on PUBACK only, in ONE queue.ack per step (one fsync)."""
    rig = make_rig()
    rows = rig.put(REPORT, 4)
    rig.broker.hold_pubacks()
    rig.step_up()
    assert rig.rows() == rows and rig.queue.ack_calls == []
    rig.broker.release_pubacks(3)
    assert rig.rows() == rows  # released, but nobody has stepped yet
    rig.fwd.step(0)
    assert rig.queue.ack_calls == [rows[:3]]
    assert rig.rows() == rows[3:]


def test_every_publish_carries_device_epoch_and_seq(make_rig):
    """D13c: the forwarder stamps (device_id, queue_epoch, seq); StoredMessage does not."""
    rig = make_rig(device="dev-A")
    rig.put(REPORT, 1)
    seq = rig.put(ALERT, 1)[0]
    rig.step_up()
    expected = MessageId("dev-A", rig.raw.queue_epoch, seq)
    assert rig.broker.deliveries[0].message_id == expected
    assert all(d.message_id.queue_epoch == rig.raw.queue_epoch for d in rig.broker.deliveries)
    assert rig.broker.deliveries[0].payload == rig.raw.get(seq).payload


def test_a_link_cut_clears_in_flight_keeps_the_rows_and_resends_the_same_ids(make_rig):
    """D16c: in flight means uncertain, not failed. Nothing is deleted; duplicates are expected."""
    rig = make_rig(window=3)
    rows = rig.put(REPORT, 5)
    rig.broker.hold_pubacks()
    rig.step_up()
    rig.broker.cut()
    rig.fwd.step(0)
    assert rig.fwd.in_flight == frozenset() and rig.rows() == rows
    rig.broker.connect()
    rig.fwd.step(0)
    assert rig.delivered() == [*rows[:3], *rows[:3]]
    assert len(rig.broker.consumer_ids()) == 3


def test_an_ack_failure_parks_the_seqs_blocks_new_publishes_then_retries_without_resend(make_rig):
    """D17c/e/i: delivered rows go to delete_pending, nothing new is sent meanwhile,
    and the retry deletes them and fills in the same step."""
    rig = make_rig(window=3)
    rows = rig.put(REPORT, 8)
    rig.broker.hold_pubacks()
    rig.step_up()
    rig.broker.release_pubacks(2)
    rig.ack_error = DISK_FULL
    rig.fwd.step(0)
    rig.fwd.step(0)
    assert rig.fwd.delete_pending == frozenset(rows[:2])
    assert rig.rows() == rows and rig.delivered() == rows[:3]
    assert rig.fwd.ack_failures == 2  # the D4 signal: a parked ack is never silent
    rig.ack_error = None
    rig.fwd.step(0)
    assert rig.rows() == rows[2:] and rig.fwd.delete_pending == frozenset()
    assert rig.delivered() == rows[:5]  # rows[:2] were not sent a second time


@pytest.mark.parametrize("who", ["epoch", "device"])
def test_a_foreign_puback_is_counted_and_never_acked(make_rig, who):
    """D17b: an ack for another device or queue_epoch must not delete our row."""
    rig = make_rig(broker=InjectingBroker())
    seq = rig.put(REPORT, 1)[0]
    rig.broker.hold_pubacks()
    rig.step_up()
    epoch = "other-epoch" if who == "epoch" else rig.raw.queue_epoch
    device = DEVICE if who == "epoch" else "other-device"
    rig.broker.inject(PubAck(MessageId(device, epoch, seq), 1))
    rig.fwd.step(0)
    assert rig.fwd.foreign_pubacks == 1
    assert rig.queue.ack_calls == [] and rig.rows() == [seq]


def test_the_puback_of_a_log_evicted_by_the_producer_acks_nothing_and_does_not_crash(make_rig):
    """D17h/h': the log reached the cloud but its row is gone (D15 cap); D2 undercounts, accepted."""
    cfg = Config(max_message_bytes=10, alert_cap_bytes=20, report_cap_bytes=20, log_cap_bytes=20)
    rig = make_rig(config=cfg)
    old, _ = rig.raw.enqueue_batch([(LOG, b"0123456789"), (LOG, b"abcdefghij")])
    rig.broker.hold_pubacks()
    rig.step_up()
    producer = SqliteQueue(rig.path, rig.clock, config=cfg)
    rig.extra.append(producer)
    producer.enqueue(LOG, b"ABCDEFGHIJ")  # over the log cap: evicts the oldest log, which is in flight
    assert old not in rig.rows()
    rig.broker.release_pubacks()
    rig.fwd.step(0)
    assert rig.fwd.delete_pending == frozenset() and rig.fwd.foreign_pubacks == 0
    assert old not in rig.fwd.in_flight and old not in rig.rows()


def test_link_unavailable_stops_the_fill_and_that_message_is_not_in_flight(make_rig):
    """D16g: a publish refused by a dropped link never entered flight and stays queued."""
    rig = make_rig(window=3, broker=CutsOnNthPublish(2))
    rows = rig.put(REPORT, 3)
    rig.step_up()
    assert rig.fwd.in_flight == frozenset(rows[:1])
    assert rig.delivered() == rows[:1]  # the third publish was not even attempted
    assert rig.rows() == rows


def test_a_puback_polled_before_a_cut_still_deletes_its_row(make_rig):
    """D17c: events apply in stream order, so [PubAck, LinkDown, LinkUp] keeps the ack
    even though LinkDown clears in-flight before the ack is written."""
    rig = make_rig(window=2)
    rows = rig.put(REPORT, 3)
    rig.step_up()  # both published, PubAcks queued unpolled
    rig.broker.cut()
    rig.broker.connect()
    rig.fwd.step(0)
    assert rig.rows() == rows[2:]
    assert rig.delivered() == rows  # the acked two are not resent; the third is new


def test_a_puback_after_a_link_down_in_the_same_poll_is_ignored(make_rig):
    """D17c, the other half: with [LinkDown, PubAck] the seq is no longer in flight,
    so the ack is dropped, the row stays and is resent (uncertain, not failed).
    A correct broker never sends this order (D16d); the forwarder does not rely on it."""
    rig = make_rig(window=1, broker=InjectingBroker())
    seq = rig.put(REPORT, 1)[0]
    rig.broker.hold_pubacks()
    rig.step_up()
    rig.broker.cut()
    rig.broker.inject(PubAck(MessageId(DEVICE, rig.raw.queue_epoch, seq), 1))
    rig.fwd.step(0)
    assert rig.queue.ack_calls == [] and rig.rows() == [seq]
    rig.broker.resume_pubacks()
    rig.step_up()
    assert rig.delivered() == [seq, seq]
