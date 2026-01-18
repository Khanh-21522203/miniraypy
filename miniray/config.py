import os


class Config:
    """Global configuration."""

    # Head configuration
    HEAD_PORT = int(os.getenv("MINIRAY_HEAD_PORT", "50051"))
    HEARTBEAT_TIMEOUT = float(os.getenv("MINIRAY_HEARTBEAT_TIMEOUT", "3.0"))
    MAX_RETRIES = int(os.getenv("MINIRAY_MAX_RETRIES", "3"))

    # Worker configuration
    HEAD_ADDRESS = os.getenv("MINIRAY_HEAD_ADDRESS", "localhost:50051")
    WORKER_PORT = int(os.getenv("MINIRAY_WORKER_PORT", "50052"))
    HEARTBEAT_INTERVAL = float(os.getenv("MINIRAY_HEARTBEAT_INTERVAL", "1.0"))

    # Resource configuration
    DEFAULT_CPU = int(os.getenv("MINIRAY_CPU", "4"))
    DEFAULT_GPU = int(os.getenv("MINIRAY_GPU", "0"))

    # Object store configuration
    CHUNK_SIZE = int(os.getenv("MINIRAY_CHUNK_SIZE", str(4 * 1024 * 1024)))