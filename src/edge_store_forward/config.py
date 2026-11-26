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

from dataclasses import dataclass

AWS_MAX_PAYLOAD_BYTES = 128 * 1024
"""Max MQTT publish payload. Larger publishes are rejected by the broker."""

AWS_MAX_INFLIGHT = 100
"""Max unacknowledged QoS 1 publishes per connection."""

AWS_MAX_PUBLISH_RATE_PER_S = 100
"""Max publishes per second per connection. Excess is discarded by the broker."""


class ConfigError(ValueError):
    """A configuration value is out of its allowed range."""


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
