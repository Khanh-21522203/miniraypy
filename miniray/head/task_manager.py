from dataclasses import dataclass
from typing import Dict


@dataclass
class TaskState:
    task_id: str
    attempt: int
    max_retries: int
    worker_id: Optional[str]


class TaskManager:
    """Manages task lifecycle and retries."""

    def __init__(self, max_retries: int = 3) -> None:
        self._tasks: Dict[str, TaskState] = {}
        self._max_retries = max_retries

    def register_task(self, task_id: str) -> None:
        """Register a new task."""
        self._tasks[task_id] = TaskState(
            task_id=task_id,
            attempt=0,
            max_retries=self._max_retries,
            worker_id=None
        )

    def should_retry(self, task_id: str) -> bool:
        """Check if a task should be retried."""
        state = self._tasks.get(task_id)
        if state is None:
            return False
        return state.attempt < state.max_retries

    def record_attempt(self, task_id: str, worker_id: str) -> None:
        """Record a task execution attempt."""
        state = self._tasks[task_id]
        state.attempt += 1
        state.worker_id = worker_id

    def mark_complete(self, task_id: str) -> None:
        """Mark a task as complete."""
        self._tasks.pop(task_id, None)