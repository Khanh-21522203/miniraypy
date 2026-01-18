import asyncio
from dataclasses import dataclass
from typing import Any, Dict
from miniray.common.serialization import deserialize
from miniray.worker.object_store import ObjectStore


@dataclass
class ActorMessage:
    """A message representing an actor method call."""
    request_id: str
    method_name: str
    pickled_args: bytes
    pickled_kwargs: bytes
    return_object_id: str


class ActorRuntime:
    """Runtime for a single actor instance."""

    def __init__(
            self,
            actor_id: str,
            instance: Any,
            object_store: ObjectStore
    ) -> None:
        self.actor_id = actor_id
        self._instance = instance
        self._object_store = object_store
        self._inbox: asyncio.Queue[ActorMessage] = asyncio.Queue()
        self._running = True

    async def enqueue(self, msg: ActorMessage) -> None:
        """Add a method call to the actor's inbox."""
        await self._inbox.put(msg)

    async def _handle_message(self, msg: ActorMessage) -> None:
        """Execute a single method call."""
        try:
            # Get method
            method = getattr(self._instance, msg.method_name)

            # Deserialize arguments
            args = deserialize(msg.pickled_args)
            kwargs = deserialize(msg.pickled_kwargs)

            # Invoke method
            result = method(*args, **kwargs)

            # Handle async methods
            if asyncio.iscoroutine(result):
                result = await result

            # Store result
            await self._object_store.put(msg.return_object_id, result)
        except Exception as e:
            # Store exception
            await self._object_store.put(msg.return_object_id, e)

    async def run(self) -> None:
        """Main message processing loop."""
        while self._running:
            try:
                msg = await asyncio.wait_for(self._inbox.get(), timeout=0.1)
                await self._handle_message(msg)
                self._inbox.task_done()
            except asyncio.TimeoutError:
                continue

    def stop(self) -> None:
        """Stop the actor runtime."""
        self._running = False