from __future__ import annotations

import json
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class RecoveryState:
    resume_token: dict[str, Any] | None = None
    cluster_time: dict[str, int] | None = None
    last_object_id: str | None = None
    last_timestamp: str | None = None
    snapshot_boundary: dict[str, int] | None = None
    snapshot_complete: bool = False

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "RecoveryState":
        return cls(
            resume_token=value.get("resume_token"),
            cluster_time=value.get("cluster_time"),
            last_object_id=value.get("last_object_id"),
            last_timestamp=value.get("last_timestamp"),
            snapshot_boundary=value.get("snapshot_boundary"),
            snapshot_complete=bool(value.get("snapshot_complete", False)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {key: value for key, value in asdict(self).items() if value is not None}

    def merge(self, candidate: "RecoveryState") -> "RecoveryState":
        return RecoveryState(
            resume_token=candidate.resume_token or self.resume_token,
            cluster_time=candidate.cluster_time or self.cluster_time,
            last_object_id=candidate.last_object_id or self.last_object_id,
            last_timestamp=candidate.last_timestamp or self.last_timestamp,
            snapshot_boundary=candidate.snapshot_boundary or self.snapshot_boundary,
            snapshot_complete=self.snapshot_complete or candidate.snapshot_complete,
        )


class StateStore:
    def __init__(self, root: Path, collection_name: str) -> None:
        self.directory = root / collection_name
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / "recovery_state.json"

    def load(self) -> RecoveryState:
        if not self.path.exists():
            return RecoveryState()
        try:
            return RecoveryState.from_dict(
                json.loads(self.path.read_text(encoding="utf-8"))
            )
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"unable to read recovery state {self.path}: {exc}") from exc

    def save(self, state: RecoveryState) -> None:
        payload = json.dumps(state.to_dict(), sort_keys=True, separators=(",", ":"))
        fd, temporary = tempfile.mkstemp(
            prefix=f".{self.path.name}.", dir=self.directory, text=True
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
        except Exception:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
            raise
