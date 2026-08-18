import gzip
import json
from pathlib import Path

from mongo_s3_cdc.state import RecoveryState, StateStore
from mongo_s3_cdc.storage import LocalObjectStore
from mongo_s3_cdc.writer import BufferedObjectWriter


def test_writer_commits_object_metadata_and_state(tmp_path: Path) -> None:
    object_store = LocalObjectStore(tmp_path / "objects")
    state_store = StateStore(tmp_path / "state", "customers")
    writer = BufferedObjectWriter(
        collection_name="customers",
        prefix_root="stream",
        timestamp_field="updated_at",
        batch_size=2,
        flush_interval_seconds=999,
        object_store=object_store,
        state_store=state_store,
    )
    writer.append(
        {
            "operationType": "insert",
            "mongo_retrieval_id": "1",
            "document": {"updated_at": "2026-01-01T00:00:00Z"},
        },
        RecoveryState(resume_token={"token": "1"}),
    )
    key = writer.flush()
    assert key is not None
    compressed = object_store.get_bytes(key)
    assert compressed is not None
    rows = [json.loads(line) for line in gzip.decompress(compressed).splitlines()]
    assert rows[0]["mongo_retrieval_id"] == "1"
    assert state_store.load().resume_token == {"token": "1"}

    metadata_key = "stream/customers/metadata=customers/validation_metadata.json"
    metadata = json.loads(object_store.get_bytes(metadata_key) or b"{}")
    assert metadata["validations"][0]["records_processed"] == 1


def test_writer_flushes_an_idle_partial_batch(tmp_path: Path) -> None:
    object_store = LocalObjectStore(tmp_path / "objects")
    state_store = StateStore(tmp_path / "state", "customers")
    writer = BufferedObjectWriter(
        collection_name="customers",
        prefix_root="stream",
        timestamp_field=None,
        batch_size=10,
        flush_interval_seconds=1,
        object_store=object_store,
        state_store=state_store,
    )
    writer.append(
        {"operationType": "insert", "mongo_retrieval_id": "1", "document": {}},
        RecoveryState(resume_token={"token": "1"}),
    )
    writer.last_flush -= 2
    assert writer.flush_if_due() is not None
    assert writer.records == []
