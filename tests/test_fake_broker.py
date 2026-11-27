"""T12: the scripted fake broker and the transport port (D1, D16).

Each docstring names the wrong implementation the test kills.
"""

import queue
import select
import threading
import time

import pytest

from edge_store_forward.adapters.fake_broker import FakeBroker
from edge_store_forward.domain.message import MessageId
from edge_store_forward.ports.transport import LinkDown, LinkUnavailable, LinkUp, PubAck


def mid(seq, device="dev-1", epoch="epoch-A"):
    return MessageId(device, epoch, seq)


@pytest.fixture
def broker():
    return FakeBroker()


def connected(broker):
    """Connect and drain the LinkUp (generation 1).

    A helper called in the test body, not a fixture: a fixture failure shows as
    an ERROR in setup instead of in the test that needs the link. Every
    scenario with a link needs `connect()` as its first step, so the tests that target connect()
    itself are test_connect_* below.
    """
    broker.connect()
    assert broker.poll(0) == [LinkUp(1)]
    return broker


# --- publish while down (D16g) -------------------------------------------


def test_publish_before_any_connect_raises_and_records_nothing(broker):
    """Kills a fake that is up by default, or that records before checking the link."""
    with pytest.raises(LinkUnavailable):
        broker.publish(mid(1), b"x")
    assert broker.deliveries == ()
    assert broker.poll(0) == []


def test_publish_after_cut_raises_and_nothing_is_buffered_for_reconnect(broker):
    """Kills a fake that accepts silently and flushes on reconnect (the library
    buffering D16g rejects) and one that records the delivery before the check."""
    up = connected(broker)
    up.cut()
    up.poll(0)
    with pytest.raises(LinkUnavailable):
        up.publish(mid(1), b"x")
    up.connect()
    up.release_deliveries()
    up.release_pubacks()
    assert up.deliveries == ()
    assert up.poll(0) == [LinkUp(2)]


# --- PUBACK identity and generation --------------------------------------


def test_puback_carries_the_full_d13c_id_and_generation(broker):
    """Kills an ack keyed by seq alone or (device_id, seq): ids that differ only
    in epoch or device must come back exactly as published."""
    up = connected(broker)
    ids = [mid(5), mid(5, epoch="epoch-B"), mid(5, device="dev-2")]
    for message_id in ids:
        up.publish(message_id, b"x")
    assert up.poll(0) == [PubAck(i, 1) for i in ids]


@pytest.mark.parametrize("reconnects", [1, 2, 3])
def test_every_connect_bumps_the_generation_by_one(broker, reconnects):
    """Kills a constant generation, a generation reset on cut, or +2 steps."""
    broker.connect()
    for _ in range(reconnects):
        broker.cut()
        broker.connect()
    ups = [e for e in broker.poll(0) if isinstance(e, LinkUp)]
    assert [e.generation for e in ups] == list(range(1, reconnects + 2))


def test_link_down_names_the_generation_that_went_down(broker):
    """Kills a LinkDown carrying the next generation or a counter."""
    broker.connect()
    broker.cut()
    broker.connect()
    broker.cut()
    downs = [e for e in broker.poll(0) if isinstance(e, LinkDown)]
    assert downs == [LinkDown(1), LinkDown(2)]


def test_puback_after_reconnect_carries_the_new_generation(broker):
    """Kills an ack stamped with the first generation forever."""
    up = connected(broker)
    up.cut()
    up.connect()
    up.poll(0)
    up.publish(mid(1), b"x")
    assert up.poll(0) == [PubAck(mid(1), 2)]


# --- held PUBACK, cuts, stale drop (D16c, D16d) --------------------------


def test_held_puback_then_cut_gives_link_down_and_no_puback(broker):
    """Kills a fake that releases held PUBACKs on cut, or fabricates a failure
    event for the in-flight message: the cut leaves it uncertain (D16c)."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.release_pubacks()
    assert up.poll(0) == [LinkDown(1)]
    assert [d.message_id for d in up.deliveries] == [mid(1)]


def test_held_puback_released_while_link_still_down_is_dropped(broker):
    """Kills a drop rule that only compares generations: after a cut the
    generation has not changed yet, but the link is down."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.poll(0)
    up.release_pubacks()
    assert up.poll(0) == []
    assert up.stale_pubacks_dropped == 1


def test_stale_puback_from_previous_generation_is_dropped_after_reconnect(broker):
    """Kills a fake with no generation filter (n-1 accepted)."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.poll(0)
    up.release_pubacks()
    assert up.poll(0) == []
    assert up.stale_pubacks_dropped == 1


def test_stale_puback_two_generations_back_is_dropped(broker):
    """Kills a filter that only rejects exactly current-1 (n-2 must go too)."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    for _ in range(2):
        up.cut()
        up.connect()
    up.poll(0)
    up.release_pubacks()
    assert up.poll(0) == []
    assert up.stale_pubacks_dropped == 1


def test_current_generation_puback_is_delivered_equal_boundary(broker):
    """Kills an off-by-one filter that drops generation == current."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    assert up.poll(0) == []
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(1), 1)]
    assert up.stale_pubacks_dropped == 0


def test_packet_id_reuse_across_generations_acks_the_new_publish_once(broker):
    """Kills a fake without the generation filter AND a fake that matches acks
    by id alone: the same id published in gen 1 and gen 2, both held, must
    produce exactly one PubAck, stamped with generation 2."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.poll(0)
    up.publish(mid(1), b"x")
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(1), 2)]
    assert up.stale_pubacks_dropped == 1


def test_stale_ack_first_in_the_held_queue_does_not_stop_later_fresh_acks(broker):
    """Kills a release loop that stops (or clears the queue) at the first stale
    entry: held order is [stale(gen1), fresh(gen2), fresh(gen2)]."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.poll(0)
    up.publish(mid(2), b"x")
    up.publish(mid(3), b"x")
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(2), 2), PubAck(mid(3), 2)]


@pytest.mark.parametrize(
    "count, expected", [(0, []), (1, [1]), (2, [1, 2]), (3, [1, 2, 3]), (4, [1, 2, 3])]
)
def test_release_pubacks_count_is_fifo_and_clamped(broker, count, expected):
    """Kills LIFO release, count off by one (0, exact, +1) and an error when
    count exceeds what is held. First, middle and last positions are covered."""
    up = connected(broker)
    up.hold_pubacks()
    for seq in (1, 2, 3):
        up.publish(mid(seq), b"x")
    up.release_pubacks(count)
    assert up.poll(0) == [PubAck(mid(s), 1) for s in expected]
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(s), 1) for s in (1, 2, 3) if s not in expected]


# --- wire loss versus broker receipt (D16c: uncertain either way) --------


def test_cut_before_broker_receipt_loses_the_message(broker):
    """Kills a cut that still delivers what is on the wire, and a fake that
    delivers wire messages after the reconnect."""
    up = connected(broker)
    up.hold_deliveries()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.release_deliveries()
    assert up.deliveries == ()
    assert up.poll(0) == [LinkDown(1), LinkUp(2)]


@pytest.mark.parametrize(
    "count, expected", [(0, []), (1, [1]), (2, [1, 2]), (3, [1, 2, 3]), (4, [1, 2, 3])]
)
def test_release_deliveries_count_is_fifo_clamped_and_acks_follow(broker, count, expected):
    """Kills LIFO delivery, an ignored count, off-by-one at 0, exact and +1, an
    error above what is on the wire, and a fake that records the delivery but
    never produces the PUBACK (the PubAck events are asserted)."""
    up = connected(broker)
    up.hold_deliveries()
    for seq in (1, 2, 3):
        up.publish(mid(seq), b"x")
    assert up.poll(0) == []
    up.release_deliveries(count)
    assert [d.message_id for d in up.deliveries] == [mid(s) for s in expected]
    assert up.poll(0) == [PubAck(mid(s), 1) for s in expected]
    up.release_deliveries()
    rest = [s for s in (1, 2, 3) if s not in expected]
    assert up.poll(0) == [PubAck(mid(s), 1) for s in rest]


def test_stale_held_pubacks_consume_the_release_count(broker):
    """Kills a release that skips stale entries without counting them: held
    [stale(gen1), fresh B, fresh C], release(1) consumes only the stale one."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.poll(0)
    up.publish(mid(2), b"x")
    up.publish(mid(3), b"x")
    up.release_pubacks(1)
    assert up.poll(0) == []
    up.release_pubacks(1)
    assert up.poll(0) == [PubAck(mid(2), 2)]


def test_pubacks_can_be_released_out_of_publish_order(broker):
    """Kills a fake that can only release FIFO: T13 must handle acks arriving
    out of publish order (3, 1, 2), and a missing id is a script error."""
    up = connected(broker)
    up.hold_pubacks()
    for seq in (1, 2, 3):
        up.publish(mid(seq), b"x")
    up.release_puback(mid(3))
    up.release_puback(mid(1))
    assert up.poll(0) == [PubAck(mid(3), 1), PubAck(mid(1), 1)]
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(2), 1)]
    with pytest.raises(KeyError):
        up.release_puback(mid(9))


def test_released_by_id_stale_puback_is_dropped(broker):
    """Kills a by-id release that bypasses the generation filter (D16d)."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.poll(0)
    up.release_puback(mid(1))
    assert up.poll(0) == []
    assert up.stale_pubacks_dropped == 1


def test_cut_mid_batch_keeps_delivered_and_acked_and_loses_the_rest(broker):
    """Kills a cut that is all-or-nothing: of wire [1, 2, 3], 1 and 2 reached
    the broker and were acked, 3 is lost; nothing is delivered after reconnect."""
    up = connected(broker)
    up.hold_deliveries()
    for seq in (1, 2, 3):
        up.publish(mid(seq), b"x")
    up.release_deliveries(2)
    up.cut()
    up.connect()
    up.release_deliveries()
    assert up.poll(0) == [
        PubAck(mid(1), 1),
        PubAck(mid(2), 1),
        LinkDown(1),
        LinkUp(2),
    ]
    assert up.consumer_ids() == [mid(1), mid(2)]


def test_ack_already_polled_is_not_re_emitted_after_a_cut(broker):
    """C3, port level: the forwarder polled PubAck(1) and the link cut before
    its queue.ack committed. Kills a fake that re-emits delivered acks on cut or
    reconnect. The row stays in the queue (T14), is resent, and the broker
    records a duplicate that the consumer view counts once."""
    up = connected(broker)
    up.publish(mid(1), b"x")
    assert up.poll(0) == [PubAck(mid(1), 1)]
    up.cut()
    up.connect()
    assert up.poll(0) == [LinkDown(1), LinkUp(2)]
    up.publish(mid(1), b"x")
    assert up.poll(0) == [PubAck(mid(1), 2)]
    assert len(up.deliveries) == 2
    assert up.consumer_ids() == [mid(1)]


# --- connect on the port (D16j, D16k) --------------------------------------


def test_connect_when_network_is_unavailable_emits_link_down_with_same_generation(broker):
    """Kills a failure that bumps the generation, emits nothing, or emits
    LinkUp. Before any success the generation is 0; then back on, n+1."""
    broker.set_network_available(False)
    broker.connect()
    assert broker.poll(0) == [LinkDown(0)]
    with pytest.raises(LinkUnavailable):
        broker.publish(mid(1), b"x")
    broker.set_network_available(True)
    broker.connect()
    assert broker.poll(0) == [LinkUp(1)]


def test_failed_reconnect_keeps_the_generation_of_the_last_connection(broker):
    """Kills a failure that reports LinkDown(n+1) or resets to 0 once a
    connection existed: success 1, cut, failure -> LinkDown(1) twice, then
    LinkUp(2)."""
    up = connected(broker)
    up.cut()
    up.set_network_available(False)
    up.connect()
    up.connect()
    assert up.poll(0) == [LinkDown(1), LinkDown(1), LinkDown(1)]
    up.set_network_available(True)
    up.connect()
    assert up.poll(0) == [LinkUp(2)]


def test_connect_while_up_is_a_noop(broker):
    """Kills a second connect that bumps the generation or emits an event
    (it can race a pending LinkUp, D16k)."""
    up = connected(broker)
    up.connect()
    assert up.poll(0) == []
    up.publish(mid(1), b"x")
    assert up.poll(0) == [PubAck(mid(1), 1)]


def test_cut_while_down_is_a_noop(broker):
    """Kills a second cut that emits another LinkDown."""
    up = connected(broker)
    up.cut()
    up.cut()
    assert up.poll(0) == [LinkDown(1)]
    broker.reboot()
    broker.cut()
    assert broker.poll(0) == []


def test_connect_while_up_does_not_succeed_when_network_is_off_either(broker):
    """Kills a connect that checks the network before the link state: while up
    it is a no-op even if the switch is off (no LinkDown for a live link)."""
    up = connected(broker)
    up.set_network_available(False)
    up.connect()
    assert up.poll(0) == []
    up.publish(mid(1), b"x")
    assert up.poll(0) == [PubAck(mid(1), 1)]


def test_negative_poll_timeout_raises_value_error(broker):
    """Kills a poll that accepts a negative timeout (D16k); 0 stays valid."""
    up = connected(broker)
    with pytest.raises(ValueError):
        up.poll(-0.001)
    assert up.poll(0) == []


# --- duplicates and the consumer view (D1, D16h) -------------------------


def test_resend_after_cut_records_a_duplicate_and_consumer_counts_it_once(broker):
    """Kills a fake that dedupes deliveries (hides the duplicate) and a consumer
    view that counts deliveries instead of distinct ids. PUBACK held, so the
    first delivery happened and was never acknowledged."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.connect()
    up.poll(0)
    up.publish(mid(1), b"x")
    assert [(d.message_id, d.generation) for d in up.deliveries] == [
        (mid(1), 1),
        (mid(1), 2),
    ]
    assert up.consumer_ids() == [mid(1)]


def test_duplicate_in_the_same_generation_is_recorded_and_acked_twice(broker):
    """Kills a fake that dedupes by id inside one connection."""
    up = connected(broker)
    up.publish(mid(1), b"x")
    up.publish(mid(1), b"x")
    assert len(up.deliveries) == 2
    assert up.poll(0) == [PubAck(mid(1), 1), PubAck(mid(1), 1)]


def test_consumer_view_is_distinct_in_first_delivery_order(broker):
    """Kills a set (loses order), keep-last dedupe and sort by seq: delivery
    order A, B, A, C must give [A, B, C] with the duplicate in the middle."""
    up = connected(broker)
    for seq in (3, 1, 3, 2):
        up.publish(mid(seq), b"x")
    assert up.consumer_ids() == [mid(3), mid(1), mid(2)]


def test_consumer_view_keeps_ids_that_differ_only_in_epoch_or_device(broker):
    """Kills the F10 bug at the consumer: (device_id, seq) as the dedupe key
    would merge a recreated database's messages into the old ones."""
    up = connected(broker)
    ids = [mid(1), mid(1, epoch="epoch-B"), mid(1, device="dev-2")]
    for message_id in ids:
        up.publish(message_id, b"x")
    assert up.consumer_ids() == ids


def test_deliveries_record_payload_bytes_and_generation(broker):
    """Kills a record that loses the payload or the connection it arrived on."""
    up = connected(broker)
    up.publish(mid(1), b"\x00\xffabc")
    up.cut()
    up.connect()
    up.publish(mid(2), b"")
    assert [(d.payload, d.generation) for d in up.deliveries] == [
        (b"\x00\xffabc", 1),
        (b"", 2),
    ]


# --- ordering and poll (D16b, D16i) --------------------------------------


def test_events_come_out_in_the_order_they_happened(broker):
    """Kills two separate queues (acks first, link events after) and a sort by
    type: acks and link changes interleave."""
    broker.connect()
    broker.publish(mid(1), b"x")
    broker.cut()
    broker.connect()
    broker.publish(mid(2), b"x")
    assert broker.poll(0) == [
        LinkUp(1),
        PubAck(mid(1), 1),
        LinkDown(1),
        LinkUp(2),
        PubAck(mid(2), 2),
    ]


def test_ack_not_yet_polled_survives_a_cut_ahead_of_link_down(broker):
    """Kills a cut that clears the pending event list: ack-before-cut must be
    visible to the forwarder, in order (T14 relies on it)."""
    up = connected(broker)
    up.publish(mid(1), b"x")
    up.cut()
    assert up.poll(0) == [PubAck(mid(1), 1), LinkDown(1)]


def test_poll_drains_events_once(broker):
    """Kills a poll that returns the same events again (double ack)."""
    up = connected(broker)
    up.publish(mid(1), b"x")
    assert up.poll(0) == [PubAck(mid(1), 1)]
    assert up.poll(0) == []


def test_poll_returns_a_list_the_caller_may_keep(broker):
    """Kills returning the internal list: a later publish would mutate the
    caller's snapshot."""
    up = connected(broker)
    up.publish(mid(1), b"x")
    first = up.poll(0)
    up.publish(mid(2), b"x")
    assert first == [PubAck(mid(1), 1)]


def test_poll_with_a_long_timeout_never_waits_or_starts_threads(broker, monkeypatch):
    """Kills a fake that honors the timeout by any means (D16i, D8):
    time.sleep, Event.wait, Condition.wait, Queue.get, select or a worker
    thread. Deterministic: each primitive is patched to raise, so there is no
    wall-clock bound to flake on."""

    def fail(*_args, **_kwargs):
        raise AssertionError("the fake must not wait or spawn threads")

    monkeypatch.setattr(time, "sleep", fail)
    monkeypatch.setattr(threading.Event, "wait", fail)
    monkeypatch.setattr(threading.Condition, "wait", fail)
    monkeypatch.setattr(threading.Thread, "start", fail)
    monkeypatch.setattr(queue.Queue, "get", fail)
    monkeypatch.setattr(select, "select", fail)
    up = connected(broker)
    assert up.poll(3600.0) == []
    assert up.poll(0) == []


# --- reboot and volume ---------------------------------------------------


def test_reboot_loses_device_side_state_but_the_broker_keeps_its_records(broker):
    """Kills a reboot that forgets deliveries (the broker is not on the device),
    keeps held PUBACKs or unpolled events (they died with the process), or
    leaves the link up."""
    up = connected(broker)
    up.publish(mid(1), b"x")
    up.hold_pubacks()
    up.publish(mid(2), b"x")
    up.reboot()
    assert up.poll(0) == []
    with pytest.raises(LinkUnavailable):
        up.publish(mid(3), b"x")
    up.connect()
    up.release_pubacks()
    assert up.poll(0) == [LinkUp(1)]
    assert [d.message_id for d in up.deliveries] == [mid(1), mid(2)]


def test_reboot_loses_traffic_still_on_the_wire(broker):
    """Kills a reboot that keeps held wire traffic (D16k): it died with the
    process, so a later release must not deliver it."""
    up = connected(broker)
    up.hold_deliveries()
    up.publish(mid(1), b"x")
    up.reboot()
    up.connect()
    up.release_deliveries()
    assert up.deliveries == ()
    assert up.poll(0) == [LinkUp(1)]


def test_reboot_resets_the_generation_to_zero(broker):
    """Kills a reboot that keeps the counter (D16k): the first connect after
    it is generation 1 again, like a real adapter restarting."""
    up = connected(broker)
    up.cut()
    up.connect()
    up.poll(0)
    up.reboot()
    up.connect()
    assert up.poll(0) == [LinkUp(1)]


# --- lifecycle inventory: every field across reboot and cut (F53-F55) ---
#
# Dies with the process (reboot): link up, generation, wire, held PUBACKs,
# unpolled events (tests above). Lives outside the device and survives a
# reboot: the scripted network switch, the hold flags (broker/link behavior),
# the broker's deliveries and the test-side stale counter (tests below).


def test_reboot_keeps_the_hold_flags(broker):
    """Kills a reboot that resets hold_deliveries / hold_pubacks: they script
    the link and the broker, not the device."""
    up = connected(broker)
    up.hold_deliveries()
    up.hold_pubacks()
    up.reboot()
    up.connect()
    up.poll(0)
    up.publish(mid(1), b"x")
    assert up.deliveries == ()
    up.release_deliveries()
    assert [d.message_id for d in up.deliveries] == [mid(1)]
    assert up.poll(0) == []
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(1), 1)]


def test_reboot_keeps_the_network_switch(broker):
    """Kills a reboot that turns the network back on: the network is outside
    the device."""
    up = connected(broker)
    up.set_network_available(False)
    up.reboot()
    up.connect()
    assert up.poll(0) == [LinkDown(0)]


def test_reboot_keeps_the_stale_puback_counter(broker):
    """Kills a reboot that zeroes stale_pubacks_dropped: it is the test's
    observation, not device state."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.cut()
    up.release_pubacks()
    assert up.stale_pubacks_dropped == 1
    up.reboot()
    assert up.stale_pubacks_dropped == 1


def test_cut_keeps_the_hold_flags_and_the_network_switch(broker):
    """Kills a cut that resets the hold flags or flips the network switch."""
    up = connected(broker)
    up.hold_deliveries()
    up.hold_pubacks()
    up.cut()
    up.connect()
    up.poll(0)
    up.publish(mid(1), b"x")
    assert up.deliveries == ()
    up.set_network_available(False)
    up.cut()
    up.connect()
    assert up.poll(0) == [LinkDown(2), LinkDown(2)]


def test_resume_deliveries_turns_holding_off_without_releasing(broker):
    """Kills a resume that also releases the wire, or that does not turn the
    hold off for later publishes."""
    up = connected(broker)
    up.hold_deliveries()
    up.publish(mid(1), b"x")
    up.resume_deliveries()
    assert up.deliveries == ()
    up.publish(mid(2), b"x")
    assert [d.message_id for d in up.deliveries] == [mid(2)]
    up.release_deliveries()
    assert [d.message_id for d in up.deliveries] == [mid(2), mid(1)]


def test_resume_pubacks_turns_holding_off_without_releasing(broker):
    """Kills a resume that also releases held PUBACKs, or that does not turn
    the hold off for later deliveries."""
    up = connected(broker)
    up.hold_pubacks()
    up.publish(mid(1), b"x")
    up.resume_pubacks()
    assert up.poll(0) == []
    up.publish(mid(2), b"x")
    assert up.poll(0) == [PubAck(mid(2), 1)]
    up.release_pubacks()
    assert up.poll(0) == [PubAck(mid(1), 1)]


def test_volume_keeps_order_and_counts(broker):
    """Volume of 5000 publishes: order of first and last event, and the count
    of events, deliveries and distinct ids. Not a performance claim."""
    up = connected(broker)
    n = 5000
    for seq in range(1, n + 1):
        up.publish(mid(seq), b"p")
    events = up.poll(0)
    assert len(events) == n
    assert events[0] == PubAck(mid(1), 1)
    assert events[-1] == PubAck(mid(n), 1)
    assert len(up.deliveries) == n
    assert len(up.consumer_ids()) == n
