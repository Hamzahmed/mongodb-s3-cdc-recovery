# MongoDB CDC to S3 with Recovery and Backfill

A configurable Python ingestion service for moving MongoDB snapshots, change-stream events, scheduled collections, and targeted repair records into partitioned object storage.

This is an anonymized reference implementation based on a production system I designed and built. The repository preserves the original recovery and operational ideas while replacing product names, infrastructure identifiers, and source data with a local demonstration.

## What it demonstrates

- initial snapshot plus continuous MongoDB change streams
- configurable stream and batch collection modes
- partitioned GZIP JSONL output
- SHA-256 validation metadata
- S3 multipart uploads through the boto3 transfer manager
- local object-store mode for a zero-cloud demo
- resume token, cluster time, ObjectId, and timestamp recovery state
- state acknowledgement only after a successful object flush
- ObjectId and timestamp backfills
- patching by ID, CSV, or date range
- optional Streamlit operations view

## Architecture

```mermaid
flowchart LR
    M[(MongoDB)] --> B[Capture stream boundary]
    B --> S[Initial snapshot]
    B --> C[Change stream]
    S --> W[Buffered JSONL writer]
    C --> W
    P[Patch / backfill] --> W
    W --> G[GZIP + checksums]
    G --> O[(Local store or Amazon S3)]
    O --> V[Validation metadata]
    V --> R[Commit recovery state]
```

Recovery state is committed only after the data object and its validation metadata have been written. A restart can therefore replay from the last durable boundary rather than acknowledging records that never reached object storage.

## Run locally

The local demo writes objects under `./data/object_store` and does not require AWS credentials.

```bash
cp .env.example .env
docker compose up --build -d

docker compose run --rm pipeline python scripts/seed_demo.py
docker compose run --rm pipeline mongo-s3-cdc batch
docker compose logs -f pipeline
```

Apply changes after the stream is running:

```bash
docker compose run --rm pipeline python scripts/mutate_demo.py
```

Inspect written objects and metadata:

```bash
find data/object_store -type f | sort
python -m mongo_s3_cdc.cli inspect --collection customers
```

## Amazon S3 mode

Set:

```text
OBJECT_STORE_BACKEND=s3
S3_BUCKET=your-bucket
AWS_REGION=us-east-1
```

`S3_ENDPOINT_URL` is optional and supports S3-compatible endpoints. Standard AWS credential resolution is used; credentials are never stored in repository configuration.

## Commands

```bash
mongo-s3-cdc stream
mongo-s3-cdc batch
mongo-s3-cdc patch --collection customers --id customer-001
mongo-s3-cdc patch --collection customers --ids-file examples/ids.csv
mongo-s3-cdc patch --collection customers --start 2026-01-01 --end 2026-01-31
mongo-s3-cdc inspect --collection customers
```

## Object layout

```text
stream/customers/collection=customers/year=2026/month=08/day=17/
  batch_<timestamp>_<uuid>.jsonl.gz

stream/customers/metadata=customers/
  validation_metadata.json
```

Batch collections use the same shape under `batch/`.

## Delivery model

The stream is **at least once**. Resume state advances only after a flush succeeds, so a process failure may replay records from the previous committed batch. Every record carries MongoDB identity and ordering fields so downstream readers can deduplicate deterministically.

## Tests

```bash
python -m pip install -e '.[dev]'
pytest
```

The test suite covers local object writes, checksums, atomic state, timestamp parsing, record construction, and recovery strategy selection.
