import json

from confluent_kafka import TopicPartition

from consumer import format_line, format_partitions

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
