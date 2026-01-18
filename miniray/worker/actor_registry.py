from typing import Dict
from miniray.worker.actor_runtime import ActorRuntime, ActorMessage


class ActorRegistry:
    """Registry of all actors running on this worker."""

    def __init__(self) -> None:
        self._actors: Dict[str, ActorRuntime] = {}

    def register(self, runtime: ActorRuntime) -> None:
        """Register a new actor runtime."""
        self._actors[runtime.actor_id] = runtime

    def get(self, actor_id: str) -> ActorRuntime:
        """Get an actor runtime by ID."""
        return self._actors[actor_id]

    def contains(self, actor_id: str) -> bool:
        """Check if an actor exists."""
        return actor_id in self._actors

    async def dispatch(self, actor_id: str, msg: ActorMessage) -> None:
        """Dispatch a method call to an actor."""
        runtime = self._actors[actor_id]
        await runtime.enqueue(msg)