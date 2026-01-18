import pickle
from typing import Any

def serialize(obj: Any) -> bytes:
    """Serialize a Python object to bytes using pickle."""
    return pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)

def deserialize(data: bytes) -> Any:
    """Deserialize bytes to a Python object using pickle."""
    return pickle.loads(data)