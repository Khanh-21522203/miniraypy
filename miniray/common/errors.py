class MinirayError(Exception):
    """Base exception for miniray errors."""
    pass

class MinirayTaskError(MinirayError):
    """Exception raised when a task fails."""
    pass

class MinirayActorError(MinirayError):
    """Exception raised when an actor operation fails."""
    pass

class MinirayObjectError(MinirayError):
    """Exception raised when an object operation fails."""
    pass