from __future__ import annotations

import logging
import time
from typing import Any

from pymongo import ASCENDING, MongoClient

from .config import CollectionConfig, Settings
from .records import build_record, parse_timestamp, sanitize
from .state import RecoveryState, StateStore
from .storage import ObjectStore
from .writer import BufferedObjectWriter

LOGGER = logging.getLogger(__name__)


class BatchLoader:
    def __init__(
        self,
        *,
        config: CollectionConfig,
        settings: Settings,
        object_store: ObjectStore,
    ) -> None:
        self.config = config
        self.client = MongoClient(config.mongo_uri, serverSelectionTimeoutMS=30_000)
        self.collection = self.client[config.database_name][config.collection_name]
        self.state_store = StateStore(settings.state_dir / "batch", config.collection_name)
        self.object_store = object_store
        self.writer = BufferedObjectWriter(
            collection_name=config.collection_name,
            prefix_root="batch",
            timestamp_field=config.timestamp_field,
            batch_size=config.initial_batch_size,
            flush_interval_seconds=60,
            object_store=object_store,
            state_store=self.state_store,
        )

    def run(self) -> int:
        try:
            state = self.state_store.load()
            query: dict[str, Any] = {}
            if (
                self.config.incremental
                and self.config.timestamp_field
                and state.last_timestamp
            ):
                parsed = parse_timestamp(state.last_timestamp)
                if parsed:
                    query = {self.config.timestamp_field: {"$gt": parsed}}
            elif not self.config.incremental:
                self.object_store.delete_prefix(f"batch/{self.config.collection_name}/")

            cursor = self.collection.find(query).sort("_id", ASCENDING)
            count = 0
            for document in cursor:
                document_id = document["_id"]
                now = int(time.time())
                timestamp = None
                if self.config.timestamp_field:
                    parsed = parse_timestamp(document.get(self.config.timestamp_field))
                    timestamp = parsed.isoformat() if parsed else None
                record = build_record(
                    operation_type="batch",
                    document_id=str(document_id),
                    document=sanitize(document),
                    cluster_seconds=now,
                )
                self.writer.append(
                    record,
                    RecoveryState(
                        last_object_id=str(document_id),
                        last_timestamp=timestamp,
                    ),
                )
                count += 1
            self.writer.flush()
            LOGGER.info(
                "[%s] batch complete records=%s",
                self.config.collection_name,
                count,
            )
            return count
        finally:
            self.client.close()
