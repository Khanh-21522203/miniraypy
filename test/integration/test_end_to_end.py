import pytest
import subprocess
import time
import sys


@pytest.mark.integration
def test_task_execution_end_to_end():
    """Test that a task can be submitted and executed on a real cluster."""
    # Start Head
    head_proc = subprocess.Popen(
        [sys.executable, "-m", "miniray.head.main"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(2)

    # Start Worker
    worker_proc = subprocess.Popen(
        [sys.executable, "-m", "miniray.worker.main", "test-worker"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(2)

    # Run client code
    client_code = """
import miniray
from miniray import remote, get

miniray.init(miniray.DistributedBackend("localhost:50051"))

@remote()
def add(a, b):
    return a + b

ref = add.remote(2, 3)
result = get([ref])[0]
print(f"RESULT:{result}")
"""

    client_proc = subprocess.Popen(
        [sys.executable, "-c", client_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    stdout, stderr = client_proc.communicate(timeout=10)

    # Cleanup
    worker_proc.terminate()
    head_proc.terminate()
    worker_proc.wait()
    head_proc.wait()

    # Check result
    output = stdout.decode()
    assert "RESULT:5" in output


@pytest.mark.integration
def test_actor_creation_and_method_call():
    """Test that an actor can be created and called."""
    # Start Head
    head_proc = subprocess.Popen(
        [sys.executable, "-m", "miniray.head.main"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(2)

    # Start Worker
    worker_proc = subprocess.Popen(
        [sys.executable, "-m", "miniray.worker.main", "test-worker"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    time.sleep(2)

    # Run client code
    client_code = """
import miniray
from miniray import remote, get, ActorProxy

miniray.init(miniray.DistributedBackend("localhost:50051"))

@remote()
class Counter:
    def __init__(self):
        self.count = 0

    def increment(self):
        self.count += 1
        return self.count

handle = Counter.remote()
counter = ActorProxy(handle)

ref1 = counter.increment()
ref2 = counter.increment()

results = get([ref1, ref2])
print(f"RESULTS:{results}")
"""

    client_proc = subprocess.Popen(
        [sys.executable, "-c", client_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

    stdout, stderr = client_proc.communicate(timeout=10)

    # Cleanup
    worker_proc.terminate()
    head_proc.terminate()
    worker_proc.wait()
    head_proc.wait()

    # Execute and verify results contain [1, 2]
    output = stdout.decode()
    assert "RESULTS:[1, 2]" in output
