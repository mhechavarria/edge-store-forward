"""Agent configuration, validated at construction.

Three limits come from AWS IoT Core quotas (D9) and are hard ceilings here, so a
misconfiguration fails on the device instead of in the cloud. The broker reacts
differently to each one:
    payload size     a larger publish is rejected
    publish rate     publishes over the rate are discarded
    in-flight QoS 1  at the limit, no new publish is accepted until a PUBACK
These three quotas are not adjustable.
Source: https://docs.aws.amazon.com/general/latest/gr/iot-core.html
"""

from __future__ import annotations

from dataclasses import dataclass, fields

AWS_MAX_PAYLOAD_BYTES = 128 * 1024
"""Max MQTT publish payload. Larger publishes are rejected by the broker."""

AWS_MAX_INFLIGHT = 100
"""Max unacknowledged QoS 1 publishes per connection."""

AWS_MAX_PUBLISH_RATE_PER_S = 100
"""Max publishes per second per connection. Excess is discarded by the broker."""


class ConfigError(ValueError):
    """A configuration value is out of its allowed range."""


# field name -> (minimum, maximum or None for unbounded)
_BOUNDS: dict[str, tuple[int, int | None]] = {
    "max_message_bytes": (1, AWS_MAX_PAYLOAD_BYTES),
    "inflight_window": (1, AWS_MAX_INFLIGHT),
    "publish_rate_per_s": (1, AWS_MAX_PUBLISH_RATE_PER_S),
    "starvation_every_n": (1, None),
    "alert_cap_bytes": (1, None),
    "report_cap_bytes": (1, None),
    "log_cap_bytes": (1, None),
}

_CAP_FIELDS = ("alert_cap_bytes", "report_cap_bytes", "log_cap_bytes")

MB = 1024 * 1024
"""One megabyte is 1024 * 1024 bytes everywhere in this project."""


@dataclass(frozen=True)
class Config:
    max_message_bytes: int = AWS_MAX_PAYLOAD_BYTES
    """Ceiling on the serialized payload, checked at enqueue (D9)."""

    inflight_window: int = 10
    """Publishes awaiting PUBACK at once; well under the AWS quota (D9)."""

    publish_rate_per_s: int = 90
    """Below the AWS quota, which counts inbound and outbound together (D9)."""

    starvation_every_n: int = 10
    """After this many report sends, a waiting log goes next (D7)."""

    alert_cap_bytes: int = 1 * MB
    """Cap on queued alert payload bytes (D11). Hypothesis, not a measurement."""

    report_cap_bytes: int = 256 * MB
    """Cap on queued report payload bytes (D11)."""

    log_cap_bytes: int = 64 * MB
    """Cap on queued log payload bytes (D11)."""

    def __post_init__(self) -> None:
        for field in fields(self):
            _check_bounds(field.name, getattr(self, field.name))
        # A cap below one maximum-size message could never admit that message.
        for name in _CAP_FIELDS:
            value = getattr(self, name)
            if value < self.max_message_bytes:
                raise ConfigError(
                    f"{name} must be >= max_message_bytes "
                    f"({self.max_message_bytes}), got {value}"
                )


def _check_bounds(name: str, value: object) -> None:
    minimum, maximum = _BOUNDS[name]
    # bool is an int subclass; reject it explicitly.
    if not isinstance(value, int) or isinstance(value, bool):
        raise ConfigError(f"{name} must be an integer, got {value!r}")
    if value < minimum or (maximum is not None and value > maximum):
        upper = "" if maximum is None else f" and <= {maximum}"
        raise ConfigError(f"{name} must be >= {minimum}{upper}, got {value}")
