from typing import Dict, List, Set
from collections import defaultdict


class ObjectDirectory:
    """Tracks which workers hold copies of each object."""

    def __init__(self) -> None:
        self._locations: Dict[str, Set[str]] = defaultdict(set)
        self._refcounts: Dict[str, int] = defaultdict(int)

    def add_location(self, object_id: str, worker_id: str) -> None:
        """Record that a worker holds an object."""
        self._locations[object_id].add(worker_id)
        self._refcounts[object_id] += 1

    def get_locations(self, object_id: str) -> List[str]:
        """Get all workers that hold an object."""
        return list(self._locations[object_id])

    def remove_worker(self, worker_id: str) -> None:
        """Remove all objects from a dead worker."""
        for object_id in list(self._locations.keys()):
            if worker_id in self._locations[object_id]:
                self._locations[object_id].remove(worker_id)
                if not self._locations[object_id]:
                    del self._locations[object_id]

    def drop_ref(self, object_id: str) -> bool:
        """Decrement reference count. Returns True if count reaches zero."""
        if object_id not in self._refcounts:
            return False

        self._refcounts[object_id] -= 1
        if self._refcounts[object_id] <= 0:
            del self._refcounts[object_id]
            del self._locations[object_id]
            return True

        return False