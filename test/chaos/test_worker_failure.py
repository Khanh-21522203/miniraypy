import pytest
import subprocess
import time
import random
import signal
import sys


@pytest.mark.chaos
def test_task_retry_on_worker_failure():
    """Test that tasks are retried when a worker dies."""
    # Start Head
    head_proc = subprocess.Popen(
        [sys.executable, "-m", "miniray.head.main"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(2)

    # Start multiple workers
    worker_procs = []
    for i in range(3):
        proc = subprocess.Popen(
            [sys.executable, "-m", "miniray.worker.main", f"worker-{i}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        worker_procs.append(proc)

    time.sleep(2)

    # Submit long-running tasks
    client_code = """
import miniray
from miniray import remote, get
import time

miniray.init(miniray.DistributedBackend("localhost:50051"))

@remote()
def slow_task(x):
    time.sleep(5)
    return x * 2

refs = [slow_task.remote(i) for i in range(10)]

# Give tasks time to start
time.sleep(1)

# Results will be retrieved after worker failure
results = get(refs)
print(f"RESULTS:{sorted(results)}")
"""

    client_proc = subprocess.Popen(
        [sys.executable, "-c", client_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    # Kill a random worker after 2 seconds
    time.sleep(2)
    victim = random.choice(worker_procs)
    victim.terminate()
    print(f"Killed worker {victim.pid}")

    # Wait for client to complete
    stdout, stderr = client_proc.communicate(timeout=30)

    # Cleanup
    for proc in worker_procs:
        if proc.poll() is None:
            proc.terminate()
    head_proc.terminate()

    # Verify all tasks completed despite worker failure
    output = stdout.decode()
    assert "RESULTS:[0, 2, 4, 6, 8, 10, 12, 14, 16, 18]" in output