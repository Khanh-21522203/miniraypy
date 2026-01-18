import asyncio
import subprocess
import time
import pytest


@pytest.mark.integration
def test_worker_registration():
    """Test that a worker can register with the Head."""
    # Start Head
    head_proc = subprocess.Popen(
        ["python", "-m", "miniray.head.main"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(2)  # Wait for Head to start

    # Start Worker
    worker_proc = subprocess.Popen(
        ["python", "-m", "miniray.worker.main", "test-worker"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(3)  # Wait for registration and heartbeats

    # Cleanup
    worker_proc.terminate()
    head_proc.terminate()
    worker_proc.wait()
    head_proc.wait()

    # Check that worker registered (look for log output)
    head_output = head_proc.stdout.read().decode()
    assert "test-worker" in head_output