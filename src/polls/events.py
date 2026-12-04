import json
from dataclasses import dataclass

EVENT_VERSION = 1


@dataclass(frozen=True)
class VoteEvent:
    event_id: int
    poll_id: int
    option_id: int
    created_at_ms: int


def event_key(poll_id: int) -> bytes:
    text = str(poll_id)
    return text.encode()


def encode_event(event: VoteEvent) -> bytes:
    body = {
        "v": EVENT_VERSION,
        "event_id": event.event_id,
        "poll_id": event.poll_id,
        "option_id": event.option_id,
        "created_at_ms": event.created_at_ms,
    }
    text = json.dumps(body, separators=(",", ":"))
    return text.encode()


def decode_event(raw: bytes) -> VoteEvent:
    body = json.loads(raw)
    version = body.get("v")
    if version != EVENT_VERSION:
        raise ValueError(f"Unsupported event version {version}")
    return VoteEvent(body["event_id"], body["poll_id"], body["option_id"], body["created_at_ms"])
