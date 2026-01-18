from __future__ import annotations
from dataclasses import dataclass
from typing import Generic, TypeVar, Optional
import uuid

T = TypeVar("T")

@dataclass(frozen=True)
class ObjectRef(Generic[T]):
    """A typed future-like handle representing a remote computation result."""
    object_id: str
    owner_worker_id: Optional[str]

    @staticmethod
    def new(owner_worker_id: Optional[str] = None) -> ObjectRef[T]:
        return ObjectRef(object_id=str(uuid.uuid4()), owner_worker_id=owner_worker_id)