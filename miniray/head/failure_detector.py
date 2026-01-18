from dataclasses import dataclass
from typing import Dict, List
import time

HEARTBEAT_INTERVAL = 1.0  # seconds
HEARTBEAT_TIMEOUT = 3.0  # seconds


@dataclass
class WorkerHeartbeatState:
    """Tracks heartbeat state for a single worker."""
    worker_id: str
    last_seen: float


class FailureDetector:
    """Detects failed workers based on missed heartbeats."""

    def __init__(self, timeout: float = HEARTBEAT_TIMEOUT) -> None:
        self._workers: Dict[str, WorkerHeartbeatState] = {}
        self._timeout = timeout

    def update(self, worker_id: str) -> None:
        """Record a heartbeat from a worker."""
        now = time.time()
        self._workers[worker_id] = WorkerHeartbeatState(
            worker_id=worker_id,
            last_seen=now
        )

    def dead_workers(self) -> List[str]:
        """Return list of workers that have missed heartbeats."""
        now = time.time()
        return [
            wid
            for wid, state in self._workers.items()
            if now - state.last_seen > self._timeout
        ]

    def remove(self, worker_id: str) -> None:
        """Remove a worker from tracking."""
        self._workers.pop(worker_id, None)