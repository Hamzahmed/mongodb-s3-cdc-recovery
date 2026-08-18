from __future__ import annotations

from enum import Enum

from .state import RecoveryState


class RecoveryStrategy(str, Enum):
    RESUME_TOKEN = "resume_token"
    CLUSTER_TIME = "cluster_time"
    OBJECT_ID = "object_id_backfill"
    TIMESTAMP = "timestamp_backfill"
    INITIAL_SNAPSHOT = "initial_snapshot"


def choose_recovery_strategy(
    state: RecoveryState,
    *,
    timestamp_field: str | None,
) -> RecoveryStrategy:
    if not state.snapshot_complete:
        return RecoveryStrategy.INITIAL_SNAPSHOT
    if state.resume_token:
        return RecoveryStrategy.RESUME_TOKEN
    if state.cluster_time:
        return RecoveryStrategy.CLUSTER_TIME
    if state.last_object_id:
        return RecoveryStrategy.OBJECT_ID
    if timestamp_field and state.last_timestamp:
        return RecoveryStrategy.TIMESTAMP
    return RecoveryStrategy.INITIAL_SNAPSHOT
