from __future__ import annotations

import gzip
import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from .records import parse_timestamp, sha256_bytes
from .state import RecoveryState, StateStore
from .storage import ObjectStore

LOGGER = logging.getLogger(__name__)


class BufferedObjectWriter:
    def __init__(
        self,
        *,
        collection_name: str,
        prefix_root: str,
        timestamp_field: str | None,
        batch_size: int,
        flush_interval_seconds: int,
        object_store: ObjectStore,
        state_store: StateStore,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if flush_interval_seconds < 1:
            raise ValueError("flush_interval_seconds must be at least 1")
        self.collection_name = collection_name
        self.prefix_root = prefix_root.strip("/")
        self.timestamp_field = timestamp_field
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        self.object_store = object_store
        self.state_store = state_store
        self.records: list[dict[str, Any]] = []
        self.pending_state = state_store.load()
        self.last_flush = time.monotonic()
        self.lock = threading.Lock()
        self.flush_lock = threading.Lock()

    def append(self, record: dict[str, Any], state_candidate: RecoveryState) -> None:
        with self.lock:
            self.records.append(record)
            self.pending_state = self.pending_state.merge(state_candidate)
            due_to_size = len(self.records) >= self.batch_size
            due_to_time = (time.monotonic() - self.last_flush) >= self.flush_interval_seconds
        if due_to_size or due_to_time:
            self.flush()

    def flush_if_due(self) -> str | None:
        """Flush an idle partial batch once its age reaches the configured interval."""
        with self.lock:
            due = bool(self.records) and (
                time.monotonic() - self.last_flush
            ) >= self.flush_interval_seconds
        return self.flush() if due else None

    def set_committed_state(self, state: RecoveryState) -> None:
        """Synchronize in-memory state after an explicit out-of-band commit."""
        with self.lock:
            if self.records:
                raise RuntimeError("cannot replace writer state while records are buffered")
            self.pending_state = state

    def _metadata_key(self) -> str:
        return (
            f"{self.prefix_root}/{self.collection_name}/"
            f"metadata={self.collection_name}/validation_metadata.json"
        )

    def _load_metadata(self) -> dict[str, Any]:
        raw = self.object_store.get_bytes(self._metadata_key())
        if raw is None:
            return {"collection_name": self.collection_name, "validations": []}
        return json.loads(raw.decode("utf-8"))

    def flush(self) -> str | None:
        # Only one flush may snapshot and acknowledge the buffer at a time.
        with self.flush_lock:
            with self.lock:
                if not self.records:
                    return None
                records = list(self.records)
                state_to_commit = self.pending_state

            raw_jsonl = b"".join(
                json.dumps(
                    record,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8")
                + b"\n"
                for record in records
            )
            size_kb = len(raw_jsonl) / 1024
            compression_level = 1 if size_kb < 100 else 5 if size_kb < 1000 else 9
            compressed = gzip.compress(raw_jsonl, compresslevel=compression_level)

            now = datetime.now(timezone.utc)
            batch_id = f"{int(now.timestamp() * 1000)}_{uuid.uuid4()}"
            key = (
                f"{self.prefix_root}/{self.collection_name}/"
                f"collection={self.collection_name}/"
                f"year={now:%Y}/month={now:%m}/day={now:%d}/"
                f"batch_{batch_id}.jsonl.gz"
            )

            timestamps = []
            if self.timestamp_field:
                for record in records:
                    timestamp = parse_timestamp(
                        (record.get("document") or {}).get(self.timestamp_field)
                    )
                    if timestamp:
                        timestamps.append(timestamp)

            validation = {
                "collection_name": self.collection_name,
                "partition_path": key,
                "records_processed": len(records),
                "start_timestamp": min(timestamps).isoformat() if timestamps else None,
                "end_timestamp": max(timestamps).isoformat() if timestamps else None,
                "sha256_uncompressed": sha256_bytes(raw_jsonl),
                "sha256_gzip": sha256_bytes(compressed),
                "compression": "gzip",
                "compression_level": compression_level,
                "created_at": now.isoformat(),
                "errors": [],
            }

            # The recovery-state acknowledgement is intentionally last. If the
            # object or metadata write fails, records remain buffered and the
            # committed token/watermarks do not advance.
            self.object_store.put_bytes(key, compressed, "application/gzip")
            metadata = self._load_metadata()
            metadata.setdefault("validations", []).append(validation)
            self.object_store.put_bytes(
                self._metadata_key(),
                json.dumps(metadata, indent=2, sort_keys=True).encode("utf-8"),
                "application/json",
            )
            self.state_store.save(state_to_commit)

            with self.lock:
                # Remove only records included in this flush. New records may
                # have arrived while the object was being written.
                del self.records[: len(records)]
                self.last_flush = time.monotonic()

            LOGGER.info("wrote records=%s key=%s", len(records), key)
            return key
