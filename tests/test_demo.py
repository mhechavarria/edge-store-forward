"""T16: the demo scenes, tested through their structured trace.

Three tests, one per central use case (process change 10): the cut scene, the
priority scene, determinism.
"""

import json
import os
import tempfile
import time

from edge_store_forward.adapters.fake_broker import FakeBroker
from edge_store_forward.demo import BOOT_ID, DB_FILENAME, WALL_BASE, SimulatedClock, main, run_scene

YEAR = 365 * 24 * 3600


def _of(result, event):
    return [e for e in result.trace if e["event"] == event]


def _key(message_id):
    return (message_id["device_id"], message_id["queue_epoch"], message_id["seq"])


def _generations_per_id(events):
    per_id = {}
    for event in events:
        per_id.setdefault(_key(event["message_id"]), []).append(event["generation"])
    return per_id


def test_cut_resends_the_same_ids_and_the_consumer_sees_each_once(tmp_path):
    """The broker records the duplicate and the idempotent consumer absorbs it.

    Catches: a resend that changes the id (new queue_epoch or seq), so the
    consumer cannot absorb the duplicate (duplicates, lifecycle); a forwarder
    that drops the unacked rows at the cut, or resends only message 1, or
    resends 2 and 3 but not 1 (position: first versus the rest); a scene that
    delivers all three before the cut (precondition not built: the delivery
    counts, 4 with 1 duplicate, and messages 2 and 3 delivered only after the
    cut prove the split); a trace that is fabricated or reordered instead of
    observed (it must equal an injected broker's own `deliveries`, one by
    one); a scene that deletes the caller's workdir (the database file must
    still be there)."""
    broker = FakeBroker()
    result = run_scene("cut", str(tmp_path), broker=broker)
    # The trace agrees, one delivery at a time, with an observer the demo does not control.
    assert [(_key(e["message_id"]), e["generation"]) for e in _of(result, "delivery")] == [
        ((d.message_id.device_id, d.message_id.queue_epoch, d.message_id.seq), d.generation)
        for d in broker.deliveries
    ]
    epoch = result.counters["persistent_queue"]["queue_epoch"]
    delivered = _generations_per_id(_of(result, "delivery"))
    published = _generations_per_id(_of(result, "publish"))

    assert len(delivered) == 3
    first, second, third = sorted(delivered, key=lambda key: key[2])
    assert {key[:2] for key in delivered} == {(first[0], epoch)}
    before, after = delivered[first]
    assert before != after
    # Device side: all three ids go out on both generations.
    assert published == {first: [before, after], second: [before, after], third: [before, after]}
    # Broker side: message 1 arrived before the cut; 2 and 3 were lost on the wire.
    assert delivered[second] == [after] and delivered[third] == [after]
    # Real order on generation 2: each delivery right after the publish that caused it.
    resend = [(e["event"], e["message_id"]["seq"]) for e in result.trace
              if e["event"] in ("publish", "delivery") and e["generation"] == after]
    assert resend == [(kind, k[2]) for k in (first, second, third) for kind in ("publish", "delivery")]
    assert [_key(m) for m in result.consumer_view] == [first, second, third]
    observed = result.counters["fake_broker_observation"]
    assert (observed["deliveries"], observed["unique_ids"]) == (4, 3)
    assert observed["duplicate_deliveries"] == 1
    # The caller's workdir is not deleted and holds the database.
    assert os.path.exists(os.path.join(str(tmp_path), DB_FILENAME))


def test_alert_takes_the_next_free_slot_ahead_of_queued_logs(tmp_path):
    """Strict priority only (not every-N); the alert uses the next free slot.

    Catches: a FIFO scheduler that sends the alert after the queued logs
    (position); a fill that ignores the window and sends the alert at once
    (borders: W=2 equal, third in flight); a release that frees both slots on
    one PUBACK, so the alert and the third log go out together (borders: one
    slot, off by one; asserted by the second release before the third log);
    a scene whose queue holds fewer than three logs or whose slots are not
    full when the alert arrives (precondition not built). The assertions are
    on the effect, the delivery order after each release, not on the
    stimulus (the releases alone)."""
    result = run_scene("priority", str(tmp_path))
    events = result.trace
    first_out = next(i for i, e in enumerate(events) if e["event"] in ("publish", "delivery"))
    log_enqueues = [i for i, e in enumerate(events) if e["event"] == "enqueue" and e["class"] == "LOG"]
    alert_enqueue = next(i for i, e in enumerate(events) if e["event"] == "enqueue" and e["class"] == "ALERT")
    deliveries = [(i, e) for i, e in enumerate(events) if e["event"] == "delivery"]
    releases = [(i, e) for i, e in enumerate(events) if e["event"] == "puback_released"]

    # Setup: three or more logs queued first, both slots filled with logs, then the alert.
    assert len([i for i in log_enqueues if i < first_out]) >= 3
    before_alert = [e for i, e in deliveries if i < alert_enqueue]
    assert len(before_alert) == 2 and all(e["class"] == "LOG" for e in before_alert)
    # Effect: one release, the alert goes out, a second release, then the third log.
    logs = sorted((e for _, e in deliveries if e["class"] == "LOG"), key=lambda e: e["message_id"]["seq"])
    alert_delivery = next(i for i, e in deliveries if e["class"] == "ALERT")
    third_log = next(i for i, e in deliveries if e is logs[2])
    assert [i for i, _ in releases if i < alert_delivery] == [releases[0][0]]
    assert releases[0][1]["message_id"] == logs[0]["message_id"]
    between = [e for i, e in releases if alert_delivery < i < third_log]
    assert [e["message_id"] for e in between] == [logs[1]["message_id"]]
    assert alert_enqueue < alert_delivery < third_log
    # Device side mirrors it: the alert is published before the third log.
    published = [e for e in events if e["event"] == "publish"]
    order = [(e["class"], e["message_id"]["seq"]) for e in published]
    alert_seq = next(e["message_id"]["seq"] for _, e in deliveries if e["class"] == "ALERT")
    assert order.index(("ALERT", alert_seq)) < order.index(("LOG", logs[2]["message_id"]["seq"]))


def _masked(value, epoch):
    return json.dumps(value, sort_keys=True).replace(epoch, "<epoch>")


def _numbers(value):
    if isinstance(value, dict):
        for item in value.values():
            yield from _numbers(item)
    elif isinstance(value, list):
        for item in value:
            yield from _numbers(item)
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        yield value


def test_each_scene_reproduces_exactly_apart_from_the_queue_epoch(tmp_path, capsys):
    """Same trace, consumer view and counters on every run once every
    queue_epoch occurrence is masked.

    Catches: an unseeded or wall-clock jitter, or a temp path, in the output
    (determinism); a log line that draws a second time, so the draw count is
    off (exact counts: priority 1, cut 2: first_delay at start(), next_delay
    on LinkDown, each emitted from one recorded call, in order); a simulated
    clock that returns another boot id, a different wall base or an unsynced
    flag (lifecycle: the clock class is pinned directly at the top of the
    test; that run_scene injects it into the queue is checked by reading, not
    here). The "no number within a year of
    time.time()" check is only a leak guard against a real timestamp; it does
    not prove determinism. The CLI output is compared with the serialized
    scene result (a `main` that prints another run or another format)."""
    clock = SimulatedClock()
    boot_start = clock.boottime_ns()
    clock.advance(5.0)
    assert clock.boottime_ns() - boot_start == 5_000_000_000  # same simulated source
    assert clock.boot_id() == BOOT_ID
    assert clock.clock_synced() is True
    assert clock.wall_time() == WALL_BASE + clock.monotonic()
    now = time.time()
    assert abs(WALL_BASE - now) > YEAR

    expected_draws = {"cut": 2, "priority": 1}
    for scene, count in expected_draws.items():
        one, two = tmp_path / scene / "one", tmp_path / scene / "two"
        one.mkdir(parents=True), two.mkdir(parents=True)
        runs = [run_scene(scene, str(one)), run_scene(scene, str(two))]
        for run in runs:
            epoch = run.counters["persistent_queue"]["queue_epoch"]
            whole = {"trace": run.trace, "view": run.consumer_view, "counters": run.counters}
            text = _masked(whole, epoch)
            for leaked in (str(one), str(two), tempfile.gettempdir()):
                assert leaked not in text
            assert all(abs(n - now) > YEAR for n in _numbers(whole))
            draws = [e for e in run.trace if e["event"] == "backoff_draw"]
            assert len(draws) == count == len(run.rng_calls)
            assert [(e["low"], e["high"], e["draw"]) for e in draws] == list(run.rng_calls)
            assert all(e["low"] == 0.0 and 0.0 <= e["draw"] <= e["high"] for e in draws)
        masked = [
            _masked(
                {"trace": r.trace, "view": r.consumer_view, "counters": r.counters},
                r.counters["persistent_queue"]["queue_epoch"],
            )
            for r in runs
        ]
        assert masked[0] == masked[1]
        # The CLI prints one JSON line per trace event, then the counters line.
        run = run_scene(scene, str(tmp_path / scene))
        capsys.readouterr()
        assert main([scene]) == 0
        printed = capsys.readouterr().out
        epoch = json.loads(printed.splitlines()[-1])["counters"]["persistent_queue"]["queue_epoch"]
        lines = [json.dumps(e, sort_keys=True) for e in run.trace]
        lines.append(json.dumps({"counters": run.counters}, sort_keys=True))
        expected = "\n".join(lines) + "\n"
        assert printed.replace(epoch, "<epoch>") == expected.replace(
            run.counters["persistent_queue"]["queue_epoch"], "<epoch>"
        )
