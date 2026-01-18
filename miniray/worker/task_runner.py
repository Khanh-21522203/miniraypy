import asyncio
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Callable, Dict, Tuple
from miniray.common.serialization import serialize, deserialize
from miniray.worker.object_store import ObjectStore


class TaskRunner:
    """Executes remote functions in a process pool."""

    def __init__(self, object_store: ObjectStore, max_workers: int = 4) -> None:
        self._object_store = object_store
        self._pool = ProcessPoolExecutor(max_workers=max_workers)
        self._loop = asyncio.get_event_loop()

    async def run_task(
            self,
            fn: Callable[..., Any],
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
            return_object_id: str
    ) -> None:
        """Execute a task and store its result."""
        try:
            # Submit to process pool
            future = self._loop.run_in_executor(self._pool, fn, *args, **kwargs)
            result = await asyncio.wrap_future(future)

            # Store result
            await self._object_store.put(return_object_id, result)
        except Exception as e:
            # Store exception as result
            await self._object_store.put(return_object_id, e)

    def shutdown(self) -> None:
        """Shutdown the process pool."""
        self._pool.shutdown(wait=True)