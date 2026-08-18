from __future__ import annotations

import json
import os
from pathlib import Path

import streamlit as st


root = Path(os.getenv("LOCAL_OBJECT_STORE_ROOT", "./data/object_store"))
st.set_page_config(page_title="MongoDB CDC status", layout="wide")
st.title("MongoDB CDC status")

metadata_files = sorted(root.glob("stream/*/metadata=*/validation_metadata.json"))
if not metadata_files:
    st.info("No stream validation metadata has been written yet.")

for path in metadata_files:
    payload = json.loads(path.read_text(encoding="utf-8"))
    validations = payload.get("validations", [])
    st.subheader(payload.get("collection_name", path.parts[-3]))
    if validations:
        latest = validations[-1]
        col1, col2, col3 = st.columns(3)
        col1.metric("Latest records", latest.get("records_processed", 0))
        col2.metric("Batches", len(validations))
        col3.metric("Latest object", Path(latest.get("partition_path", "")).name)
        st.dataframe(validations, use_container_width=True)
