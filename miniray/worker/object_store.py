from typing import Any, Dict, Optional
import asyncio
from miniray.common.serialization import serialize, deserialize


class ObjectStore:
    """In-memory key-value store for task and actor results."""

    def __init__(self) -> None:
        self._storage: Dict[str, bytes] = {}
        self._locks: Dict[str, asyncio.Lock] = {}
        self._ready_events: Dict[str, asyncio.Event] = {}

    async def put(self, object_id: str, value: Any) -> None:
        """Store a value under the given object ID."""
        data = serialize(value)
        self._storage[object_id] = data

        # Signal that the object is ready
        if object_id in self._ready_events:
            self._ready_events[object_id].set()

    async def get(self, object_id: str) -> Any:
        """Retrieve and deserialize a value by object ID."""
        if object_id not in self._storage:
            raise KeyError(f"Object {object_id} not found in local store")
        data = self._storage[object_id]
        return deserialize(data)

    async def wait_for_object(self, object_id: str, timeout: Optional[float] = None) -> bool:
        """Wait until an object is available."""
        if object_id in self._storage:
            return True

        if object_id not in self._ready_events:
            self._ready_events[object_id] = asyncio.Event()

        try:
            await asyncio.wait_for(self._ready_events[object_id].wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def contains(self, object_id: str) -> bool:
        """Check if an object exists in the store."""
        return object_id in self._storage