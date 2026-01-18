from dataclasses import dataclass, field
from typing import Dict, Optional, List

Resources = Dict[str, float]


@dataclass
class WorkerRecord:
    """Represents a registered worker in the cluster."""
    worker_id: str
    ip: str
    port: int
    total: Resources
    available: Resources = field(default_factory=dict)

    def __post_init__(self):
        if not self.available:
            self.available = dict(self.total)

    def can_run(self, required: Resources) -> bool:
        """Check if this worker can satisfy a resource request."""
        for k, v in required.items():
            if self.available.get(k, 0.0) < v:
                return False
        return True

    def allocate(self, required: Resources) -> None:
        """Allocate resources for a task or actor."""
        for k, v in required.items():
            self.available[k] = self.available.get(k, 0.0) - v

    def release(self, required: Resources) -> None:
        """Release resources after task completion."""
        for k, v in required.items():
            self.available[k] = min(
                self.available.get(k, 0.0) + v,
                self.total.get(k, 0.0)
            )


class WorkerTable:
    """Registry of all workers in the cluster."""

    def __init__(self) -> None:
        self._workers: Dict[str, WorkerRecord] = {}

    def register(self, record: WorkerRecord) -> bool:
        """Register a new worker."""
        self._workers[record.worker_id] = record
        return True

    def get(self, worker_id: str) -> Optional[WorkerRecord]:
        """Get a worker by ID."""
        return self._workers.get(worker_id)

    def all_workers(self) -> List[WorkerRecord]:
        """Get all registered workers."""
        return list(self._workers.values())

    def remove(self, worker_id: str) -> None:
        """Remove a worker from the registry."""
        self._workers.pop(worker_id, None)

    def update_available_resources(self, worker_id: str, available: Resources) -> None:
        """Update a worker's available resources from a heartbeat."""
        worker = self._workers.get(worker_id)
        if worker:
            worker.available = available