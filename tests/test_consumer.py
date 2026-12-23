import json

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from consumer import Shutdown, consume, format_line, format_partitions

EVENT = {
    "wiki": "trwiktionary",
    "type": "categorize",
    "title": "Kategori:Portekizce çekimli eylemler",
    "user": "CavlakBOT",
    "bot": True,
}


def value(event):
    return json.dumps(event, ensure_ascii=False).encode("utf-8")


def test_line_has_partition_offset_key_type_user_title():
    line = format_line(2, 1234, b"trwiktionary", value(EVENT))
    assert line.startswith("p2 @1234 ")
    for part in ("trwiktionary", "categorize", "CavlakBOT", "Kategori:Portekizce çekimli eylemler"):
        assert part in line
    assert line.endswith("CavlakBOT -> Kategori:Portekizce çekimli eylemler")


def test_columns_line_up_across_messages():
    a = format_line(0, 7, b"enwiki", value({"type": "edit", "user": "A", "title": "T"}))
    b = format_line(1, 123456, b"commonswiki", value({"type": "log", "user": "B", "title": "T"}))
    assert a.index("edit") == b.index("log")


def test_missing_key_and_fields_show_placeholders():
    line = format_line(0, 5, None, value({}))
    assert line == f"p0 @{5:<8} {'-':<14} {'?':<10} ? -> ?"


def test_non_json_value_still_formats():
    line = format_line(1, 9, b"enwiki", b"not json")
    assert line.startswith("p1 @9 ")
    assert "enwiki" in line
    assert "not a JSON object, 8 bytes" in line


def test_json_that_is_not_an_object_still_formats():
    assert "not a JSON object, 2 bytes" in format_line(0, 0, None, b"[]")


def test_none_value_still_formats():
    assert "not a JSON object, 0 bytes" in format_line(0, 0, b"enwiki", None)


def test_invalid_utf8_in_key_does_not_raise():
    line = format_line(0, 0, b"\xffwiki", value(EVENT))
    assert "wiki" in line


def test_format_partitions_groups_and_sorts():
    parts = [TopicPartition("recentchange", 2), TopicPartition("recentchange", 0)]
    assert format_partitions(parts) == "recentchange[0,2]"


# --- commit errors during a rebalance ---------------------------------------


class FakeMessage:
    def __init__(self, partition, offset):
        self._partition, self._offset = partition, offset

    def error(self):
        return None

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def key(self):
        return b"enwiki"

    def value(self):
        return value({"type": "edit", "user": "U", "title": "T"})


class FakeConsumer:
    """Hands out `messages` from poll(); commit() raises the next item of `commit_errors`
    (None means succeed) and records the offsets that did commit."""

    def __init__(self, messages, commit_errors):
        self.messages = list(messages)
        self.commit_errors = list(commit_errors)
        self.committed = []

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, message, asynchronous):
        assert asynchronous is False
        error = self.commit_errors.pop(0) if self.commit_errors else None
        if error is not None:
            raise error
        self.committed.append(message.offset())


def commit_error(code, text):
    return KafkaException(KafkaError(code, f"Commit failed: {text}"))


ILLEGAL_GENERATION = commit_error(
    KafkaError.ILLEGAL_GENERATION, "Broker: Specified group generation id is not valid"
)


def test_rebalance_commit_error_is_skipped_and_loop_keeps_going(capsys):
    fake = FakeConsumer(
        [FakeMessage(0, 10), FakeMessage(0, 11), FakeMessage(0, 12)],
        [None, ILLEGAL_GENERATION, None],
    )

    printed = consume(fake, Shutdown(), count=3)

    assert printed == 3
    assert fake.committed == [10, 12]  # 11 was skipped; committing 12 covers it anyway
    out = capsys.readouterr().out
    skipped = [line for line in out.splitlines() if line.startswith("[commit skipped]")]
    assert len(skipped) == 1
    assert "p0 @11" in skipped[0] and "ILLEGAL_GENERATION" in skipped[0]


@pytest.mark.parametrize(
    "code", [KafkaError.UNKNOWN_MEMBER_ID, KafkaError.REBALANCE_IN_PROGRESS]
)
def test_other_rebalance_commit_errors_are_skipped_too(code):
    fake = FakeConsumer([FakeMessage(1, 5), FakeMessage(1, 6)], [commit_error(code, "x"), None])
    assert consume(fake, Shutdown(), count=2) == 2
    assert fake.committed == [6]


def test_unrelated_commit_error_still_propagates():
    error = commit_error(KafkaError._MSG_TIMED_OUT, "Local: Message timed out")
    fake = FakeConsumer([FakeMessage(0, 1), FakeMessage(0, 2)], [error])

    with pytest.raises(KafkaException) as raised:
        consume(fake, Shutdown(), count=2)

    assert raised.value.args[0].code() == KafkaError._MSG_TIMED_OUT
    assert len(fake.messages) == 1  # the loop stopped at the first message
