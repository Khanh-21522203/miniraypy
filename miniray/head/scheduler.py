import asyncio
from typing import Dict, List, Optional
from miniray.head.worker_table import WorkerRecord

Resources = Dict[str, float]


class Scheduler:
    """Round-robin scheduler with resource constraints."""

    def __init__(self) -> None:
        self._workers: List[WorkerRecord] = []
        self._lock = asyncio.Lock()
        self._cursor = 0

    def add_worker(self, worker: WorkerRecord) -> None:
        """Add a worker to the scheduling pool."""
        self._workers.append(worker)

    def remove_worker(self, worker_id: str) -> None:
        """Remove a worker from the scheduling pool."""
        self._workers = [w for w in self._workers if w.worker_id != worker_id]

    async def schedule_task(self, required: Resources) -> Optional[WorkerRecord]:
        """Schedule a task on a worker with sufficient resources."""
        async with self._lock:
            if not self._workers:
                return None

            start = self._cursor
            tried = 0
            n = len(self._workers)

            while tried < n:
                idx = self._cursor
                self._cursor = (self._cursor + 1) % n
                worker = self._workers[idx]

                if worker.can_run(required):
                    worker.allocate(required)
                    return worker

                tried += 1

            return None

    async def release_resources(self, worker_id: str, used: Resources) -> None:
        """Release resources after task completion."""
        async with self._lock:
            for worker in self._workers:
                if worker.worker_id == worker_id:
                    worker.release(used)
                    break