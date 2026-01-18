from concurrent.futures import ProcessPoolExecutor
from typing import Any, Callable, Tuple, Dict
import asyncio
from miniray.object_ref import ObjectRef
from miniray.worker.object_store import ObjectStore


class LocalBackend:
    """Local execution backend using ProcessPoolExecutor."""

    def __init__(self, max_workers: int = 4) -> None:
        self._pool = ProcessPoolExecutor(max_workers=max_workers)
        self._object_store = ObjectStore()
        self._loop = asyncio.get_event_loop()

    def submit_task(
            self,
            fn: Callable[..., Any],
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
    ) -> ObjectRef[Any]:
        """Submit a task for execution and return an ObjectRef."""
        ref = ObjectRef[Any].new(owner_worker_id=None)

        # Submit to process pool
        future = self._loop.run_in_executor(self._pool, fn, *args, **kwargs)

        # When complete, store result in object store
        self._loop.create_task(self._resolve_future(ref, future))

        return ref

    async def _resolve_future(self, ref: ObjectRef[Any], future) -> None:
        """Wait for a future to complete and store its result."""
        try:
            value = await asyncio.wrap_future(future)
            await self._object_store.put(ref.object_id, value)
        except Exception as e:
            # Store the exception as the result
            await self._object_store.put(ref.object_id, e)

    async def get(self, ref: ObjectRef[Any]) -> Any:
        """Retrieve the value for an ObjectRef."""
        await self._object_store.wait_for_object(ref.object_id)
        value = await self._object_store.get(ref.object_id)

        # Re-raise if the result was an exception
        if isinstance(value, Exception):
            raise value

        return value

    def shutdown(self) -> None:
        """Shutdown the process pool."""
        self._pool.shutdown(wait=True)