from dataclasses import dataclass

import pytest

from polls.aggregator import decode_batch
from polls.events import VoteEvent, decode_event, encode_event, event_key


@dataclass
class Record:
    value: bytes
    partition: int = 0
    offset: int = 0


def test_event_round_trip():
    event = VoteEvent(10, 1001, 2, 1_800_000_000_000)

    encoded = encode_event(event)
    decoded = decode_event(encoded)

    assert decoded == event


def test_key_is_poll_id_so_one_poll_stays_in_one_partition():
    assert event_key(1001) == b"1001"


def test_unknown_version_is_rejected():
    with pytest.raises(ValueError):
        decode_event(b'{"v":99,"event_id":1,"poll_id":1,"option_id":1,"created_at_ms":1}')


def test_poison_message_is_skipped_and_the_rest_is_kept():
    good = VoteEvent(1, 5, 1, 0)
    encoded = encode_event(good)
    records = [Record(b"not json"), Record(encoded), Record(b'{"v":1}')]

    events = decode_batch(records)

    assert events == [good]
