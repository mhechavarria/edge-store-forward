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


@pytest.mark.parametrize("value", ["10", 10.0, True])
def test_non_integer_values_are_rejected(value):
    with pytest.raises(ConfigError, match="inflight_window"):
        Config(inflight_window=value)


def test_config_error_is_a_value_error():
    assert issubclass(ConfigError, ValueError)


# --- T5a: per-class byte caps (D11). Validation is a stub, so the rejection
# tests are RED: strict xfail on the failed pytest.raises (Failed/AssertionError),
# never on a TypeError or an unrelated error.

from edge_store_forward.config import MB  # noqa: E402

_t5a_red = pytest.mark.xfail(
    strict=True, raises=(pytest.fail.Exception, AssertionError), reason="T5a validation"
)
_CAPS = ["alert_cap_bytes", "report_cap_bytes", "log_cap_bytes"]


def test_cap_defaults_follow_d11_with_one_mb_as_1024_squared():
    config = Config()

    assert MB == 1024 * 1024
    assert config.alert_cap_bytes == 1 * MB
    assert config.report_cap_bytes == 256 * MB
    assert config.log_cap_bytes == 64 * MB


@pytest.mark.parametrize("field", _CAPS)
def test_a_cap_equal_to_max_message_bytes_is_accepted(field):
    assert getattr(Config(**{field: AWS_MAX_PAYLOAD_BYTES}), field) == AWS_MAX_PAYLOAD_BYTES


@_t5a_red
@pytest.mark.parametrize("field", _CAPS)
@pytest.mark.parametrize("value", [0, -1])
def test_non_positive_caps_are_rejected(field, value):
    with pytest.raises(ConfigError, match=field):
        Config(**{field: value})


@_t5a_red
@pytest.mark.parametrize("field", _CAPS)
@pytest.mark.parametrize("value", ["1024", 1024.0, True])
def test_non_integer_caps_are_rejected(field, value):
    with pytest.raises(ConfigError, match=field):
        Config(**{field: value})


@_t5a_red
@pytest.mark.parametrize("field", _CAPS)
def test_a_cap_below_max_message_bytes_is_rejected(field):
    # Such a cap could never admit a maximum-size message.
    with pytest.raises(ConfigError, match=field):
        Config(**{field: AWS_MAX_PAYLOAD_BYTES - 1})


@pytest.mark.parametrize("field", _CAPS)
def test_a_cap_below_a_lowered_max_message_bytes_is_what_is_compared(field):
    # Lowering max_message_bytes makes a small cap valid again.
    config = Config(max_message_bytes=100, **{field: 100})

    assert getattr(config, field) == 100
