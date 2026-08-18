from pathlib import Path

from mongo_s3_cdc.recovery import RecoveryStrategy, choose_recovery_strategy
from mongo_s3_cdc.state import RecoveryState, StateStore


def test_state_round_trip(tmp_path: Path) -> None:
    store = StateStore(tmp_path, "customers")
    state = RecoveryState(
        resume_token={"token": "abc"},
        cluster_time={"time": 10, "inc": 2},
        last_object_id="507f1f77bcf86cd799439011",
    )
    store.save(state)
    assert store.load() == state


def test_recovery_precedence() -> None:
    state = RecoveryState(
        resume_token={"token": "abc"},
        cluster_time={"time": 10, "inc": 2},
        last_object_id="507f1f77bcf86cd799439011",
        last_timestamp="2026-01-01T00:00:00+00:00",
        snapshot_complete=True,
    )
    assert choose_recovery_strategy(state, timestamp_field="updated_at") == RecoveryStrategy.RESUME_TOKEN
    assert choose_recovery_strategy(
        RecoveryState(cluster_time=state.cluster_time, snapshot_complete=True), timestamp_field="updated_at"
    ) == RecoveryStrategy.CLUSTER_TIME
