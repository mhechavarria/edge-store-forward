import dataclasses

import pytest

from edge_store_forward.config import (
    AWS_MAX_INFLIGHT,
    AWS_MAX_PAYLOAD_BYTES,
    AWS_MAX_PUBLISH_RATE_PER_S,
    Config,
    ConfigError,
)


def test_defaults_are_valid_and_match_the_decisions():
    config = Config()

    assert config.max_message_bytes == AWS_MAX_PAYLOAD_BYTES
    assert config.inflight_window == 10
    assert config.publish_rate_per_s == 90
    assert config.starvation_every_n == 10


def test_config_is_immutable():
    config = Config()

    with pytest.raises(dataclasses.FrozenInstanceError):
        config.inflight_window = 50  # type: ignore[misc]


@pytest.mark.xfail(strict=True, raises=pytest.fail.Exception, reason="validation not implemented yet")
@pytest.mark.parametrize(
    "field, value",
    [
        ("max_message_bytes", 0),
        ("max_message_bytes", AWS_MAX_PAYLOAD_BYTES + 1),
        ("inflight_window", 0),
        ("inflight_window", -1),
        ("inflight_window", AWS_MAX_INFLIGHT + 1),
        ("publish_rate_per_s", 0),
        ("publish_rate_per_s", AWS_MAX_PUBLISH_RATE_PER_S + 1),
        ("starvation_every_n", 0),
    ],
)
def test_out_of_range_values_are_rejected(field, value):
    with pytest.raises(ConfigError, match=field):
        Config(**{field: value})


@pytest.mark.parametrize(
    "field, value",
    [
        ("max_message_bytes", AWS_MAX_PAYLOAD_BYTES),
        ("inflight_window", AWS_MAX_INFLIGHT),
        ("publish_rate_per_s", AWS_MAX_PUBLISH_RATE_PER_S),
        ("starvation_every_n", 1),
    ],
)
def test_boundary_values_are_accepted(field, value):
    assert getattr(Config(**{field: value}), field) == value


@pytest.mark.xfail(strict=True, raises=pytest.fail.Exception, reason="validation not implemented yet")
@pytest.mark.parametrize("value", ["10", 10.0, True])
def test_non_integer_values_are_rejected(value):
    with pytest.raises(ConfigError, match="inflight_window"):
        Config(inflight_window=value)


def test_config_error_is_a_value_error():
    assert issubclass(ConfigError, ValueError)
