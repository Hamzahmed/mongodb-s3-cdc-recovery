from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class CollectionConfig:
    collection_name: str
    database_name: str
    mongo_uri: str
    mode: str = "stream"
    timestamp_field: str | None = None
    initial_batch_size: int = 1000
    cdc_batch_size: int = 1000
    flush_interval_seconds: int = 600
    incremental: bool = False

    @classmethod
    def from_mapping(cls, value: dict[str, Any]) -> "CollectionConfig":
        uri_env = str(value.get("mongo_uri_env", "MONGO_URI"))
        mongo_uri = os.getenv(uri_env)
        if not mongo_uri:
            raise ValueError(f"environment variable {uri_env!r} is required")
        timestamp_field = str(value.get("timestamp_field") or "").strip() or None
        mode = str(value.get("mode", "stream")).lower()
        initial_batch_size = int(value.get("initial_batch_size", 1000))
        cdc_batch_size = int(value.get("cdc_batch_size", 1000))
        flush_interval_seconds = int(value.get("flush_interval_seconds", 600))
        if mode not in {"stream", "batch"}:
            raise ValueError(f"unsupported collection mode: {mode}")
        if min(initial_batch_size, cdc_batch_size, flush_interval_seconds) < 1:
            raise ValueError("batch sizes and flush interval must be positive")
        return cls(
            collection_name=str(value["collection_name"]),
            database_name=str(value["database_name"]),
            mongo_uri=mongo_uri,
            mode=mode,
            timestamp_field=timestamp_field,
            initial_batch_size=initial_batch_size,
            cdc_batch_size=cdc_batch_size,
            flush_interval_seconds=flush_interval_seconds,
            incremental=bool(value.get("incremental", False)),
        )


@dataclass(frozen=True)
class Settings:
    collections_config: Path
    state_dir: Path
    object_store_backend: str
    local_object_store_root: Path
    s3_bucket: str | None
    aws_region: str
    s3_endpoint_url: str | None
    log_level: str

    @classmethod
    def from_env(cls) -> "Settings":
        bucket = os.getenv("S3_BUCKET", "").strip() or None
        endpoint = os.getenv("S3_ENDPOINT_URL", "").strip() or None
        return cls(
            collections_config=Path(
                os.getenv("COLLECTIONS_CONFIG", "./config/collections.example.json")
            ),
            state_dir=Path(os.getenv("STATE_DIR", "./data/state")),
            object_store_backend=os.getenv("OBJECT_STORE_BACKEND", "local").lower(),
            local_object_store_root=Path(
                os.getenv("LOCAL_OBJECT_STORE_ROOT", "./data/object_store")
            ),
            s3_bucket=bucket,
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            s3_endpoint_url=endpoint,
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )


def load_collection_configs(path: Path) -> list[CollectionConfig]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError("collections config must be a JSON array")
    return [CollectionConfig.from_mapping(item) for item in payload]
