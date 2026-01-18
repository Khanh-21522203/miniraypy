from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from miniray.object_ref import ObjectRef


@dataclass
class ActorHandle:
    """Handle to a remote actor instance."""
    actor_id: str
    worker_id: str

    def __getattr__(self, method_name: str) -> Any:
        """Return a callable that submits an actor method call."""

        def method_wrapper(*args: Any, **kwargs: Any) -> ObjectRef[Any]:
            from miniray.api import get_backend
            backend = get_backend()
            return backend.call_actor_method(
                self.actor_id,
                method_name,
                args,
                kwargs
            )

        return method_wrapper


class ActorProxy:
    """Proxy that makes actor method calls look like regular method calls."""

    def __init__(self, handle: ActorHandle) -> None:
        self._handle = handle

    def __getattr__(self, method_name: str) -> Any:
        """Forward attribute access to the handle."""
        return getattr(self._handle, method_name)
