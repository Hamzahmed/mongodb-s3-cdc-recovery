from __future__ import annotations

import csv
import time
from pathlib import Path
from typing import Iterable

from bson.objectid import ObjectId
from pymongo import MongoClient

from .config import CollectionConfig, Settings
from .records import build_record, parse_timestamp, sanitize
from .state import RecoveryState, StateStore
from .storage import ObjectStore
from .writer import BufferedObjectWriter


def read_ids(path: Path) -> list[str]:
    with path.open(newline="", encoding="utf-8") as handle:
        rows = csv.reader(handle)
        values = []
        for row in rows:
            if row and row[0].strip() and row[0].strip().lower() not in {"id", "_id"}:
                values.append(row[0].strip())
        return values


def _id_candidates(value: str) -> list[object]:
    candidates: list[object] = [value]
    try:
        candidates.append(ObjectId(value))
    except Exception:
        pass
    return candidates


class PatchLoader:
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
        self.writer = BufferedObjectWriter(
            collection_name=config.collection_name,
            prefix_root="patch",
            timestamp_field=config.timestamp_field,
            batch_size=config.cdc_batch_size,
            flush_interval_seconds=30,
            object_store=object_store,
            state_store=StateStore(settings.state_dir / "patch", config.collection_name),
        )

    def _write_documents(self, documents: Iterable[dict]) -> int:
        count = 0
        for document in documents:
            document_id = document["_id"]
            record = build_record(
                operation_type="patch",
                document_id=str(document_id),
                document=sanitize(document),
                cluster_seconds=int(time.time()),
            )
            self.writer.append(record, RecoveryState(last_object_id=str(document_id)))
            count += 1
        self.writer.flush()
        return count

    def by_ids(self, values: list[str]) -> int:
        candidates = [candidate for value in values for candidate in _id_candidates(value)]
        return self._write_documents(self.collection.find({"_id": {"$in": candidates}}))

    def by_date_range(self, start: str, end: str) -> int:
        if not self.config.timestamp_field:
            raise ValueError("collection does not define timestamp_field")
        start_at = parse_timestamp(start)
        end_at = parse_timestamp(end)
        if start_at is None or end_at is None:
            raise ValueError("start and end must be ISO-8601 dates or timestamps")
        query = {self.config.timestamp_field: {"$gte": start_at, "$lt": end_at}}
        return self._write_documents(self.collection.find(query))

    def close(self) -> None:
        self.client.close()

