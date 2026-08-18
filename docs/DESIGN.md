# Design notes

## Durable flush boundary

The worker keeps the newest resume token and fallback markers in memory while records are buffered. A flush performs these steps in order:

1. serialize records as newline-delimited JSON;
2. compress the payload with GZIP;
3. write the data object;
4. append validation metadata containing counts and checksums;
5. atomically persist recovery state;
6. remove flushed records from memory.

If a failure occurs before step 5, the committed resume state does not advance. The next process can replay from the previous durable point.

## Recovery hierarchy

The supplied system maintained several complementary recovery markers. The public implementation keeps the same hierarchy:

1. resume token for exact change-stream continuation;
2. cluster time when a token is unavailable;
3. ObjectId backfill for collections whose identifiers are time ordered;
4. configured timestamp-field backfill;
5. resumable initial snapshot when no completed snapshot exists.

ObjectId and timestamp backfills are repair mechanisms and can overlap. Downstream consumers should deduplicate by MongoDB identity plus event ordering fields.

## Validation metadata

Each object records:

- collection and object key;
- record count;
- best-effort minimum and maximum source timestamp;
- SHA-256 of uncompressed JSONL;
- SHA-256 of the GZIP object;
- compression level and creation time.

## Public refactor

The original scripts used machine-specific paths, product-specific collections, direct environment JSON, and a separate operations dashboard. The public repository moves configuration to environment variables and a sample collection file, adds a local object store, makes state writes atomic, and packages stream, batch, patch, inspection, and dashboard behavior under one CLI.

## Snapshot restart safety

The captured boundary and latest snapshot ObjectId are persisted during the initial load, but `snapshot_complete` remains false. A restart resumes the scan after the last committed identifier and does not open CDC until the full snapshot has completed.
