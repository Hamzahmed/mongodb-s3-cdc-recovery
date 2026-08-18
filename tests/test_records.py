from datetime import datetime, timezone

from mongo_s3_cdc.records import build_record, parse_timestamp, stable_hash


def test_timestamp_parsing() -> None:
    expected = datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc)
    assert parse_timestamp("2026-01-02T03:04:00Z") == expected
    assert parse_timestamp(1767323040000) == expected


def test_record_shape_and_hash() -> None:
    record = build_record(
        operation_type="insert",
        document_id="abc",
        document={"b": 2, "a": 1},
        cluster_seconds=10,
        cluster_increment=4,
    )
    assert record["mongo_retrieval_id"] == "abc"
    assert record["content_hash"] == stable_hash({"a": 1, "b": 2})
