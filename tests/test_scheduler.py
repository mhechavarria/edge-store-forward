"""T13 RED: the selection helper and the strict-priority scheduler (D17a, D17d).

Every test is xfail(strict) against stubs that raise NotImplementedError; the
markers are removed in the GREEN commit.
"""

import pytest

from edge_store_forward.adapters.sqlite_queue import SqliteQueue
from edge_store_forward.domain.message import MessageClass
from edge_store_forward.domain.scheduler import StrictPriorityScheduler, select

pytestmark = pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="T13 RED")

REPORT, LOG = MessageClass.REPORT, MessageClass.LOG


class FakeClock:
    def wall_time(self):
        return 1_700_000_000.0

    def clock_synced(self):
        return True

    def boot_id(self):
        return "boot-A"

    def boottime_ns(self):
        return 1


@pytest.fixture
def queue(tmp_path):
    with SqliteQueue(tmp_path / "q.db", FakeClock()) as q:
        yield q


def put(queue, message_class, n):
    return queue.enqueue_batch([(message_class, b"p%d" % i) for i in range(n)])


def test_select_skips_excluded_seqs_and_still_returns_limit_new_candidates(queue):
    """D17d: over-fetch by len(exclude), so in-flight rows never shrink the batch."""
    rows = put(queue, REPORT, 10)
    batch = select(queue, 5, None, {rows[0], rows[2]})
    assert [m.seq for m in batch] == [rows[1], rows[3], rows[4], rows[5], rows[6]]


def test_select_finds_the_next_log_when_the_oldest_log_is_in_flight(queue):
    """D17d and D7 (T7): the every-N log is select(1, {LOG}, exclude); it must not come back empty."""
    put(queue, REPORT, 3)
    logs = put(queue, LOG, 3)
    assert [m.seq for m in select(queue, 1, {LOG}, {logs[0]})] == [logs[1]]


def test_strict_priority_starves_logs_under_a_sustained_report_stream(queue):
    """D17a: no every-N rule until T7; this test is the one T7 flips."""
    reports = put(queue, REPORT, 25)
    put(queue, LOG, 1)
    batch = StrictPriorityScheduler(queue).next_batch(20, set())
    assert [m.seq for m in batch] == reports[:20]
