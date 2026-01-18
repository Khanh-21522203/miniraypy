from dataclasses import dataclass
from typing import Dict, Optional
from miniray.common.errors import MinirayActorError


@dataclass
class ActorRecord:
    """Metadata for a single actor."""
    actor_id: str
    worker_id: str
    alive: bool = True


class ActorDirectory:
    """Tracks actor locations and liveness."""

    def __init__(self) -> None:
        self._actors: Dict[str, ActorRecord] = {}

    def register(self, actor_id: str, worker_id: str) -> None:
        """Register a new actor."""
        self._actors[actor_id] = ActorRecord(
            actor_id=actor_id,
            worker_id=worker_id,
            alive=True
        )

    def get_location(self, actor_id: str) -> Optional[str]:
        """Get the worker ID hosting an actor."""
        record = self._actors.get(actor_id)
        if record and record.alive:
            return record.worker_id
        return None

    def mark_dead_by_worker(self, worker_id: str) -> None:
        """Mark all actors on a worker as dead."""
        for record in self._actors.values():
            if record.worker_id == worker_id:
                record.alive = False

    def ensure_alive(self, actor_id: str) -> None:
        """Raise an error if an actor is dead."""
        record = self._actors.get(actor_id)
        if not record or not record.alive:
            raise MinirayActorError(f"Actor {actor_id} is dead or does not exist")