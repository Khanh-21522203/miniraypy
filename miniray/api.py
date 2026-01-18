from __future__ import annotations
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple, Type, TypeVar, Generic
import asyncio
from miniray.object_ref import ObjectRef
from miniray.actor import ActorHandle

T = TypeVar("T")
R = TypeVar("R")

# Global backend instance (will be initialized by miniray.init())
_backend: Optional[Any] = None


def init(backend: Any) -> None:
    """Initialize the miniray runtime with a backend."""
    global _backend
    _backend = backend


def get_backend() -> Any:
    """Get the current backend."""
    if _backend is None:
        raise RuntimeError("miniray not initialized. Call miniray.init() first.")
    return _backend


@dataclass
class RemoteFunction(Generic[R]):
    """Wrapper for a remote function."""
    fn: Callable[..., R]
    num_gpus: float

    def remote(self, *args: Any, **kwargs: Any) -> ObjectRef[R]:
        """Submit the function for remote execution."""
        backend = get_backend()
        return backend.submit_task(self.fn, args, kwargs)


@dataclass
class RemoteClass:
    """Wrapper for a remote actor class."""
    cls: Type[Any]
    num_gpus: float

    def remote(self, *args: Any, **kwargs: Any) -> ActorHandle:
        """Create an actor instance."""
        backend = get_backend()
        return backend.create_actor(self.cls, args, kwargs, resources={"GPU": self.num_gpus})


def remote(num_gpus: float = 0.0) -> Callable[[Callable[..., Any]], Any]:
    """Decorator to mark a function or class as remote."""

    def decorator(obj: Callable[..., Any]) -> Any:
        if isinstance(obj, type):
            return RemoteClass(cls=obj, num_gpus=num_gpus)
        return RemoteFunction(fn=obj, num_gpus=num_gpus)

    return decorator


def get(refs: List[ObjectRef[T]]) -> List[T]:
    """Block until all ObjectRefs are ready and return their values."""
    backend = get_backend()
    loop = asyncio.get_event_loop()

    async def _get_all():
        return await asyncio.gather(*[backend.get(ref) for ref in refs])

    return loop.run_until_complete(_get_all())


def wait(
        refs: List[ObjectRef[Any]],
        num_returns: int = 1,
        timeout: Optional[float] = None
) -> Tuple[List[ObjectRef[Any]], List[ObjectRef[Any]]]:
    """Wait for a subset of ObjectRefs to be ready."""
    backend = get_backend()
    loop = asyncio.get_event_loop()

    async def _wait_async():
        ready = []
        pending = list(refs)
        start = loop.time()

        while len(ready) < num_returns and pending:
            # Check timeout
            if timeout is not None and (loop.time() - start) > timeout:
                break

            # Try to get each pending ref (non-blocking check)
            for ref in list(pending):
                try:
                    # This is a simplified check; real implementation would query readiness
                    await asyncio.wait_for(backend.get(ref), timeout=0.01)
                    ready.append(ref)
                    pending.remove(ref)
                except asyncio.TimeoutError:
                    continue
                except Exception:
                    # Object ready but failed
                    ready.append(ref)
                    pending.remove(ref)

            await asyncio.sleep(0.01)

        return ready, pending

    return loop.run_until_complete(_wait_async())