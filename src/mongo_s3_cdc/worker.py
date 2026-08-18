from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any

from bson import json_util
from bson.objectid import ObjectId
from bson.timestamp import Timestamp
from pymongo import ASCENDING, MongoClient
from pymongo.errors import OperationFailure, PyMongoError

from .config import CollectionConfig, Settings
from .records import build_record, parse_timestamp, sanitize
from .recovery import RecoveryStrategy, choose_recovery_strategy
from .state import RecoveryState, StateStore
from .storage import ObjectStore
from .writer import BufferedObjectWriter

LOGGER = logging.getLogger(__name__)
INVALID_RESUME_CODES = {260, 286, 40573}


class CollectionWorker(threading.Thread):
    def __init__(
        self,
        *,
        config: CollectionConfig,
        settings: Settings,
        object_store: ObjectStore,
    ) -> None:
        super().__init__(name=f"cdc-{config.collection_name}", daemon=True)
        self.config = config
        self.client = MongoClient(config.mongo_uri, serverSelectionTimeoutMS=30_000)
        self.collection = self.client[config.database_name][config.collection_name]
        self.stop_event = threading.Event()
        self.state_store = StateStore(settings.state_dir, config.collection_name)
        self.writer = BufferedObjectWriter(
            collection_name=config.collection_name,
            prefix_root="stream",
            timestamp_field=config.timestamp_field,
            batch_size=config.cdc_batch_size,
            flush_interval_seconds=config.flush_interval_seconds,
            object_store=object_store,
            state_store=self.state_store,
        )

    @staticmethod
    def _token_to_json(token: dict[str, Any]) -> dict[str, Any]:
        return json.loads(json_util.dumps(token))

    @staticmethod
    def _token_from_json(token: dict[str, Any]) -> dict[str, Any]:
        return json_util.loads(json.dumps(token))

    @staticmethod
    def _cluster_time(value: Timestamp) -> dict[str, int]:
        return {"time": int(value.time), "inc": int(value.inc)}

    def stop(self) -> None:
        self.stop_event.set()

    def _capture_boundary(self) -> Timestamp:
        with self.collection.watch(
            full_document="updateLookup", max_await_time_ms=500
        ) as stream:
            stream.try_next()
            boundary = stream.operation_time
        if boundary is None:
            boundary = self.client.admin.command("hello").get("operationTime")
        if not isinstance(boundary, Timestamp):
            raise RuntimeError("MongoDB did not provide an operation-time boundary")
        return boundary

    def _state_candidate(
        self,
        *,
        resume_token: dict[str, Any] | None,
        cluster_time: Timestamp | None,
        document_id: Any,
        document: dict[str, Any] | None,
        snapshot_complete: bool = True,
    ) -> RecoveryState:
        timestamp = None
        if self.config.timestamp_field and document:
            parsed = parse_timestamp(document.get(self.config.timestamp_field))
            timestamp = parsed.isoformat() if parsed else None
        return RecoveryState(
            resume_token=self._token_to_json(resume_token) if resume_token else None,
            cluster_time=self._cluster_time(cluster_time) if cluster_time else None,
            last_object_id=str(document_id) if document_id is not None else None,
            last_timestamp=timestamp,
            snapshot_complete=snapshot_complete,
        )

    def _initial_snapshot(
        self, boundary: Timestamp, lower_object_id: str | None = None
    ) -> bool:
        LOGGER.info("[%s] initial snapshot starting", self.config.collection_name)
        query: dict[str, Any] = {}
        if lower_object_id:
            lower_value: Any = lower_object_id
            try:
                lower_value = ObjectId(lower_object_id)
            except Exception:
                pass
            query = {"_id": {"$gt": lower_value}}
            LOGGER.info(
                "[%s] resuming snapshot after _id=%s",
                self.config.collection_name,
                lower_object_id,
            )
        cursor = (
            self.collection.find(query, no_cursor_timeout=True)
            .sort("_id", ASCENDING)
            .batch_size(self.config.initial_batch_size)
        )
        count = 0
        completed = True
        try:
            for document in cursor:
                if self.stop_event.is_set():
                    completed = False
                    break
                document_id = document.get("_id")
                record = build_record(
                    operation_type="initial_load",
                    document_id=str(document_id),
                    document=sanitize(document),
                    cluster_seconds=boundary.time,
                    cluster_increment=boundary.inc,
                )
                candidate = self._state_candidate(
                    resume_token=None,
                    cluster_time=boundary,
                    document_id=document_id,
                    document=document,
                    snapshot_complete=False,
                ).merge(
                    RecoveryState(snapshot_boundary=self._cluster_time(boundary))
                )
                self.writer.append(record, candidate)
                count += 1
        finally:
            cursor.close()
        self.writer.flush()
        if not completed:
            LOGGER.info(
                "[%s] initial snapshot interrupted records=%s",
                self.config.collection_name,
                count,
            )
            return False

        completed_state = self.state_store.load().merge(
            RecoveryState(
                cluster_time=self._cluster_time(boundary),
                snapshot_boundary=self._cluster_time(boundary),
                snapshot_complete=True,
            )
        )
        self.state_store.save(completed_state)
        self.writer.set_committed_state(completed_state)
        LOGGER.info(
            "[%s] initial snapshot complete records=%s",
            self.config.collection_name,
            count,
        )
        return True

    def _process_change(self, change: dict[str, Any]) -> None:
        operation = change.get("operationType")
        if operation not in {"insert", "update", "replace", "delete"}:
            return
        cluster_time = change.get("clusterTime")
        if not isinstance(cluster_time, Timestamp):
            raise RuntimeError("change event is missing clusterTime")

        if operation == "delete":
            document = None
            document_id = change["documentKey"]["_id"]
        else:
            document = change.get("fullDocument")
            if not isinstance(document, dict):
                raise RuntimeError(f"{operation} event is missing fullDocument")
            document_id = document.get("_id")

        record = build_record(
            operation_type=operation,
            document_id=str(document_id),
            document=sanitize(document) if document is not None else None,
            cluster_seconds=cluster_time.time,
            cluster_increment=cluster_time.inc,
        )
        candidate = self._state_candidate(
            resume_token=change.get("_id"),
            cluster_time=cluster_time,
            document_id=document_id,
            document=document,
        )
        self.writer.append(record, candidate)

    def _backfill_from_object_id(self, lower_id: str) -> None:
        lower: Any = lower_id
        try:
            lower = ObjectId(lower_id)
        except Exception:
            # String identifiers can still be ordered by MongoDB.
            pass
        LOGGER.info(
            "[%s] identifier backfill from %s",
            self.config.collection_name,
            lower_id,
        )
        for document in self.collection.find({"_id": {"$gt": lower}}).sort(
            "_id", ASCENDING
        ):
            document_id = document["_id"]
            record = build_record(
                operation_type="recovery_backfill",
                document_id=str(document_id),
                document=sanitize(document),
                cluster_seconds=int(time.time()),
            )
            candidate = self._state_candidate(
                resume_token=None,
                cluster_time=None,
                document_id=document_id,
                document=document,
            )
            self.writer.append(record, candidate)
        self.writer.flush()

    def _backfill_from_timestamp(self, lower_timestamp: str) -> None:
        if not self.config.timestamp_field:
            return
        parsed = parse_timestamp(lower_timestamp)
        if parsed is None:
            return
        LOGGER.info(
            "[%s] timestamp backfill from %s",
            self.config.collection_name,
            parsed.isoformat(),
        )
        query = {self.config.timestamp_field: {"$gt": parsed}}
        for document in self.collection.find(query).sort(
            self.config.timestamp_field, ASCENDING
        ):
            document_id = document["_id"]
            record = build_record(
                operation_type="recovery_backfill",
                document_id=str(document_id),
                document=sanitize(document),
                cluster_seconds=int(time.time()),
            )
            candidate = self._state_candidate(
                resume_token=None,
                cluster_time=None,
                document_id=document_id,
                document=document,
            )
            self.writer.append(record, candidate)
        self.writer.flush()

    def _run_marker_backfill(self, state: RecoveryState) -> None:
        if state.last_object_id:
            self._backfill_from_object_id(state.last_object_id)
        elif self.config.timestamp_field and state.last_timestamp:
            self._backfill_from_timestamp(state.last_timestamp)

    def _watch_options(self, state: RecoveryState) -> dict[str, Any]:
        options: dict[str, Any] = {
            "full_document": "updateLookup",
            "max_await_time_ms": 2_000,
        }
        strategy = choose_recovery_strategy(
            state, timestamp_field=self.config.timestamp_field
        )
        if strategy == RecoveryStrategy.RESUME_TOKEN:
            options["resume_after"] = self._token_from_json(state.resume_token or {})
        elif state.cluster_time:
            options["start_at_operation_time"] = Timestamp(
                int(state.cluster_time["time"]), int(state.cluster_time["inc"])
            )
        return options

    def _recover_from_marker(self, state: RecoveryState) -> RecoveryState:
        """Bridge legacy ObjectId/timestamp state to a new stream boundary."""
        boundary = self._capture_boundary()
        bridged = RecoveryState(
            cluster_time=self._cluster_time(boundary),
            last_object_id=state.last_object_id,
            last_timestamp=state.last_timestamp,
            snapshot_boundary=state.snapshot_boundary,
            snapshot_complete=True,
        )
        self.state_store.save(bridged)
        self.writer.set_committed_state(bridged)
        self._run_marker_backfill(bridged)
        return self.state_store.load()

    def _recover_after_invalid_token(self, state: RecoveryState) -> RecoveryState:
        # Commit records already accepted from the stream before replacing the
        # in-memory token. This also guarantees set_committed_state is safe.
        self.writer.flush()
        state = self.state_store.load()

        # First fall back to the event's committed cluster time. If that
        # operation time is also outside the oplog on the next attempt, capture
        # a fresh boundary and use bounded identifier/timestamp repair.
        cluster_time = state.cluster_time
        if not state.resume_token:
            cluster_time = self._cluster_time(self._capture_boundary())

        recovered = RecoveryState(
            cluster_time=cluster_time,
            last_object_id=state.last_object_id,
            last_timestamp=state.last_timestamp,
            snapshot_boundary=state.snapshot_boundary,
            snapshot_complete=state.snapshot_complete,
        )
        self.state_store.save(recovered)
        self.writer.set_committed_state(recovered)
        self._run_marker_backfill(recovered)
        return self.state_store.load()

    def run(self) -> None:
        try:
            state = self.state_store.load()
            strategy = choose_recovery_strategy(
                state, timestamp_field=self.config.timestamp_field
            )
            if strategy == RecoveryStrategy.INITIAL_SNAPSHOT:
                if state.snapshot_boundary:
                    boundary = Timestamp(
                        int(state.snapshot_boundary["time"]),
                        int(state.snapshot_boundary["inc"]),
                    )
                else:
                    boundary = self._capture_boundary()
                    state = state.merge(
                        RecoveryState(snapshot_boundary=self._cluster_time(boundary))
                    )
                    self.state_store.save(state)
                    self.writer.set_committed_state(state)
                snapshot_completed = self._initial_snapshot(
                    boundary, lower_object_id=state.last_object_id
                )
                if not snapshot_completed:
                    return
                state = self.state_store.load()
            elif strategy in {RecoveryStrategy.OBJECT_ID, RecoveryStrategy.TIMESTAMP}:
                state = self._recover_from_marker(state)

            while not self.stop_event.is_set():
                try:
                    options = self._watch_options(state)
                    LOGGER.info(
                        "[%s] opening change stream strategy=%s",
                        self.config.collection_name,
                        choose_recovery_strategy(
                            state, timestamp_field=self.config.timestamp_field
                        ).value,
                    )
                    with self.collection.watch(**options) as stream:
                        while not self.stop_event.is_set():
                            change = stream.try_next()
                            if change is None:
                                self.writer.flush_if_due()
                                time.sleep(0.05)
                                continue
                            self._process_change(change)
                            state = self.writer.pending_state
                except OperationFailure as exc:
                    if exc.code in INVALID_RESUME_CODES:
                        LOGGER.warning(
                            "[%s] stream boundary is no longer usable; running fallback recovery",
                            self.config.collection_name,
                        )
                        state = self._recover_after_invalid_token(state)
                        continue
                    raise
                except PyMongoError:
                    LOGGER.exception(
                        "[%s] change stream failed; retrying from committed state",
                        self.config.collection_name,
                    )
                    self.writer.flush()
                    state = self.state_store.load()
                    time.sleep(3)
        finally:
            try:
                self.writer.flush()
            finally:
                self.client.close()
