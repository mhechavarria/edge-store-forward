"""T11: reconnect backoff, exponential with full jitter and a cap (D18)."""

import pytest

from edge_store_forward.domain.backoff import Backoff

class RecordingRng:
    """Returns the upper bound of each draw and records the range asked for,
    so a test sees both the ceiling and that the floor is 0 (full jitter)."""

    def __init__(self):
        self.ranges = []

    def uniform(self, a, b):
        self.ranges.append((a, b))
        return b


def test_ceilings_double_per_failure_up_to_the_cap():
    """D18a: 1, 2, 4, ... then flat at the cap, so a long outage does not back off forever."""
    backoff = Backoff(RecordingRng(), base_s=1.0, cap_s=10.0)
    assert [backoff.next_delay() for _ in range(6)] == [1.0, 2.0, 4.0, 8.0, 10.0, 10.0]


def test_every_delay_is_full_jitter_from_zero():
    """D18a: the floor is 0, not half the ceiling (full jitter spreads a fleet the most)."""
    rng = RecordingRng()
    backoff = Backoff(rng, base_s=1.0, cap_s=10.0)
    backoff.next_delay()
    backoff.next_delay()
    assert rng.ranges == [(0.0, 1.0), (0.0, 2.0)]


def test_reset_after_a_successful_connect_starts_again_from_base():
    """D18a: one good connection forgives the past outage."""
    backoff = Backoff(RecordingRng(), base_s=1.0, cap_s=10.0)
    for _ in range(4):
        backoff.next_delay()
    backoff.reset()
    assert backoff.next_delay() == 1.0


def test_the_first_connect_after_start_is_jittered_too():
    """D18b: spreads the reconnects of robots rebooted together by a power cut; it is
    not a failure, so the first real failure still waits from base."""
    rng = RecordingRng()
    backoff = Backoff(rng, base_s=2.0, cap_s=10.0)
    assert backoff.first_delay() == 2.0
    assert backoff.next_delay() == 2.0
    assert rng.ranges == [(0.0, 2.0), (0.0, 2.0)]


def test_a_very_long_outage_stays_at_the_cap_without_overflowing():
    """D18a: 2**n overflows a float near n=1024, and a tiny base must still reach the
    cap; a field outage can last that many attempts."""
    for base in (1.0, 1e-300):
        backoff = Backoff(RecordingRng(), base_s=base, cap_s=300.0)
        delays = [backoff.next_delay() for _ in range(2000)]
        assert delays[-1] == 300.0


@pytest.mark.parametrize("base, cap", [(0.0, 1.0), (2.0, 1.0)])
def test_a_zero_base_or_a_cap_below_base_is_rejected(base, cap):
    """D18a: a zero base would retry in a tight loop and spend SIM data on every attempt."""
    with pytest.raises(ValueError):
        Backoff(RecordingRng(), base_s=base, cap_s=cap)
