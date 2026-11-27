"""T13: the forwarder happy path and the decisions behind it (D1, D9, D13c, D17).
T14: reconnect with backoff on a hand-advanced monotonic clock (D18, D19).

T13 tests bring the link up through `FakeBroker.connect()` in the test body and
never call `start()`. T14 tests call `start()` and let the forwarder connect.
The D17(f) lifecycle table is reasoning in the decisions doc, not one test per cell.
"""

import sqlite3

import pytest

from edge_store_forward.adapters.fake_broker import FakeBroker
from edge_store_forward.adapters.sqlite_queue import SqliteQueue
from edge_store_forward.config import Config
from edge_store_forward.domain.backoff import Backoff
from edge_store_forward.domain.forwarder import Forwarder
from edge_store_forward.domain.message import MessageClass, MessageId
from edge_store_forward.domain.scheduler import StrictPriorityScheduler
from edge_store_forward.ports.transport import LinkDown, PubAck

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


class FakeMonotonic:
    """Advanced by hand: the only way time passes in a T14 test (D8)."""

    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


class CeilingRng:
    """Always the top of the range, so delays are the exact ceilings 1, 2, 4, ..."""

    def uniform(self, a, b):
        return b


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


class ConnectLog(InjectingBroker):
    """Records when `connect()` is called and the `poll` timeouts. With `fail`
    set, `connect()` raises, like a buggy adapter (D19d). With `silent` set, it
    queues no event: the attempt stays unanswered (D16j)."""

    def __init__(self, mono):
        super().__init__()
        self.mono, self.fail, self.silent = mono, False, False
        self.connect_times, self.poll_timeouts = [], []

    def connect(self):
        self.connect_times.append(self.mono.now)
        if self.fail:
            raise RuntimeError("adapter bug")
        if not self.silent:
            super().connect()

    def poll(self, timeout):
        self.poll_timeouts.append(timeout)
        return super().poll(timeout)


class Rig:
    def __init__(self, tmp_path, window=10, config=None, broker=None, device=DEVICE, mono=None):
        self.path, self.config, self.clock = tmp_path / "q.db", config, FakeClock()
        self.mono = mono or FakeMonotonic()
        self.ack_error = None
        self.broker = broker or FakeBroker()
        self.raw = SqliteQueue(self.path, self.clock, ack_hook=self._hook, config=config)
        self.queue = SpyQueue(self.raw)
        self.fwd = Forwarder(
            device,
            self.queue,
            self.broker,
            StrictPriorityScheduler(self.queue),
            window,
            self.mono,
            Backoff(CeilingRng()),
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


# --- T14: reconnect with backoff (D18, D19). Delays are 1, 2, 4, ... (CeilingRng). ---

TICK = 0.25
stub = pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="T14 GREEN")


def tick(rig, dt=0.0):
    rig.mono.now += dt
    rig.fwd.step(0)


def wait_for_connect(rig):
    """Advance in TICKs until the forwarder calls connect(); return the seconds
    waited. A second tick(0) then applies the outcome the broker queued."""
    seen, start = len(rig.broker.connect_times), rig.mono.now
    while len(rig.broker.connect_times) == seen:
        assert rig.mono.now - start < 600, "the forwarder never connected"
        tick(rig, TICK)
    tick(rig)
    return rig.mono.now - start


def make_t14_rig(make_rig, **kw):
    mono = FakeMonotonic()
    return make_rig(broker=ConnectLog(mono), mono=mono, **kw)


@stub
def test_start_does_not_connect_at_once_it_connects_after_the_jittered_first_delay(make_rig):
    """D18b/D19b: jitter spreads the first reconnects of a fleet that reboots together."""
    rig = make_t14_rig(make_rig)
    rig.fwd.start()
    tick(rig)
    tick(rig, 0.5)
    assert rig.broker.connect_times == []
    tick(rig, 1.0)
    assert len(rig.broker.connect_times) == 1
    tick(rig)
    assert rig.fwd.link_up
    tick(rig, 60)
    assert len(rig.broker.connect_times) == 1  # an up link is not reconnected


@stub
def test_after_a_cut_the_forwarder_reconnects_by_itself_and_resends_the_same_ids(make_rig):
    """The T14 contract: no caller action after the first start(); ids are stable (D13c, D16c)."""
    rig = make_t14_rig(make_rig)
    rows = rig.put(REPORT, 3)
    rig.broker.hold_pubacks()
    rig.fwd.start()
    wait_for_connect(rig)
    tick(rig)
    assert rig.delivered() == rows
    rig.broker.cut()
    tick(rig)
    assert len(rig.broker.connect_times) == 1  # the retry waits for its delay
    wait_for_connect(rig)
    tick(rig)
    assert rig.delivered() == [*rows, *rows]
    assert len(rig.broker.consumer_ids()) == 3


@stub
def test_failed_connects_wait_longer_each_time_and_a_link_up_starts_over_from_the_base(make_rig):
    """D18a: exponential while the network is off; reset on LinkUp, or a good link
    would pay a long wait for its next cut."""
    rig = make_t14_rig(make_rig)
    rig.broker.set_network_available(False)
    rig.fwd.start()
    wait_for_connect(rig)  # the first attempt, after first_delay
    gaps = [wait_for_connect(rig) for _ in range(3)]
    for gap, delay in zip(gaps, [1.0, 2.0, 4.0]):
        assert delay <= gap <= delay + TICK
    rig.broker.set_network_available(True)
    wait_for_connect(rig)
    assert rig.fwd.link_up
    rig.broker.cut()
    tick(rig)
    assert 1.0 <= wait_for_connect(rig) <= 1.0 + TICK


@stub
def test_a_duplicate_link_down_does_not_grow_the_backoff(make_rig):
    """D19c: only a transition is a failure; a repeated LinkDown must not double the wait."""
    rig = make_t14_rig(make_rig)
    rig.fwd.start()
    wait_for_connect(rig)
    rig.broker.cut()
    rig.broker.inject(LinkDown(1))
    tick(rig)
    tick(rig, 0.5)
    rig.broker.inject(LinkDown(1))
    # The first LinkDown set the deadline (cut + 1.0); the duplicate keeps it.
    # Doubling would give 2.0, resetting it at the duplicate would give 1.0 from here.
    assert 0.5 <= wait_for_connect(rig) <= 0.5 + TICK


@stub
def test_a_connect_that_raises_is_a_failed_attempt_not_a_crash_or_a_retry_burst(make_rig):
    """D19d: with a broken adapter step() must keep running and back off, not spin."""
    rig = make_t14_rig(make_rig)
    rig.broker.fail = True
    rig.fwd.start()
    wait_for_connect(rig)
    for _ in range(3):
        tick(rig)
    assert len(rig.broker.connect_times) == 1
    rig.broker.fail = False
    assert 1.0 <= wait_for_connect(rig) <= 1.0 + TICK
    assert rig.fwd.link_up


@stub
def test_while_a_connect_is_unanswered_poll_waits_the_full_tick_and_connect_is_not_repeated(make_rig):
    """D19e: calling connect() clears the deadline, so an adapter that answers late
    does not turn the loop into a busy spin (timeout 0) or a second connect()."""
    rig = make_t14_rig(make_rig)
    rig.broker.silent = True
    rig.fwd.start()
    wait_for_connect(rig)
    for _ in range(3):
        rig.mono.now += 5.0
        rig.fwd.step(30)
        assert rig.broker.poll_timeouts[-1] == 30
    assert len(rig.broker.connect_times) == 1


@stub
def test_poll_waits_at_most_until_the_next_deadline_and_not_below_zero(make_rig):
    """D17g/D19b: a long tick must not delay a reconnect; a past deadline must not
    hand poll a negative timeout (it raises, D16k)."""
    rig = make_t14_rig(make_rig)
    rig.fwd.start()  # first attempt due in 1.0 s
    tick(rig, 0.25)
    rig.fwd.step(30)
    assert rig.broker.poll_timeouts[-1] == pytest.approx(0.75)
    tick(rig, 5.0)  # the deadline passed while nobody was stepping
    assert rig.broker.poll_timeouts[-1] >= 0
    tick(rig)  # the late connect has happened; the link is up and no deadline is left
    assert rig.fwd.link_up
    rig.fwd.step(30)
    assert rig.broker.poll_timeouts[-1] == 30
