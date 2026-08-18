from __future__ import annotations

import json
from typing import Any

from .storage import ObjectStore


def collection_summary(object_store: ObjectStore, collection_name: str) -> dict[str, Any]:
    metadata_key = (
        f"stream/{collection_name}/metadata={collection_name}/validation_metadata.json"
    )
    raw = object_store.get_bytes(metadata_key)
    if raw is None:
        return {
            "collection_name": collection_name,
            "objects": object_store.list_keys(f"stream/{collection_name}/"),
            "validations": [],
        }
    metadata = json.loads(raw.decode("utf-8"))
    metadata["objects"] = object_store.list_keys(f"stream/{collection_name}/")
    return metadata
