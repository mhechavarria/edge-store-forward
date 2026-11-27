"""Pure data of the transport port: these pass today (no stub involved)."""

import dataclasses

import pytest

from edge_store_forward.domain.message import MessageId
from edge_store_forward.ports.transport import LinkDown, LinkUnavailable, LinkUp, PubAck


def test_message_id_distinguishes_every_field():
    """Kills an equality that ignores queue_epoch (F10) or device_id."""
    base = MessageId("dev-1", "epoch-A", 7)
    assert base == MessageId("dev-1", "epoch-A", 7)
    assert base != MessageId("dev-1", "epoch-B", 7)
    assert base != MessageId("dev-2", "epoch-A", 7)
    assert base != MessageId("dev-1", "epoch-A", 8)
    assert len({base, MessageId("dev-1", "epoch-A", 7), MessageId("dev-1", "epoch-B", 7)}) == 2


@pytest.mark.parametrize(
    "event",
    [
        PubAck(MessageId("d", "e", 1), 1),
        LinkDown(1),
        LinkUp(1),
        MessageId("d", "e", 1),
    ],
)
def test_events_and_ids_are_immutable(event):
    """Kills a mutable event a consumer could rewrite after it was queued."""
    field = dataclasses.fields(event)[0].name
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(event, field, None)


def test_link_unavailable_is_not_a_value_error():
    """Kills a subclass of ValueError: callers would confuse a link state with
    an invalid message (same reasoning as QueueFullError)."""
    assert not issubclass(LinkUnavailable, ValueError)
