import pytest

from mongo_s3_cdc.config import CollectionConfig


def test_collection_config_rejects_unknown_mode(monkeypatch) -> None:
    monkeypatch.setenv("MONGO_URI", "mongodb://example.test")
    with pytest.raises(ValueError, match="unsupported collection mode"):
        CollectionConfig.from_mapping(
            {
                "collection_name": "customers",
                "database_name": "portfolio",
                "mode": "sometimes",
            }
        )
