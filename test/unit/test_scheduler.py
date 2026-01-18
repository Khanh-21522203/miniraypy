import pytest
import asyncio
from miniray.head.scheduler import Scheduler
from miniray.head.worker_table import WorkerRecord


@pytest.mark.asyncio
async def test_round_robin_scheduling():
    """Test that scheduler uses round-robin."""
    scheduler = Scheduler()

    w1 = WorkerRecord("w1", "127.0.0.1", 5001, {"CPU": 4}, {"CPU": 4})
    w2 = WorkerRecord("w2", "127.0.0.1", 5002, {"CPU": 4}, {"CPU": 4})

    scheduler.add_worker(w1)
    scheduler.add_worker(w2)

    # First task should go to w1
    worker = await scheduler.schedule_task({"CPU": 1})
    assert worker.worker_id == "w1"

    # Second task should go to w2
    worker = await scheduler.schedule_task({"CPU": 1})
    assert worker.worker_id == "w2"

    # Third task should go back to w1
    worker = await scheduler.schedule_task({"CPU": 1})
    assert worker.worker_id == "w1"


@pytest.mark.asyncio
async def test_resource_constraints():
    """Test that scheduler respects resource constraints."""
    scheduler = Scheduler()

    w1 = WorkerRecord("w1", "127.0.0.1", 5001, {"CPU": 2, "GPU": 0}, {"CPU": 2, "GPU": 0})
    w2 = WorkerRecord("w2", "127.0.0.1", 5002, {"CPU": 4, "GPU": 1}, {"CPU": 4, "GPU": 1})

    scheduler.add_worker(w1)
    scheduler.add_worker(w2)

    # Task requiring GPU should go to w2
    worker = await scheduler.schedule_task({"GPU": 1})
    assert worker.worker_id == "w2"

    # Task requiring only CPU can go to w1
    worker = await scheduler.schedule_task({"CPU": 1})
    assert worker.worker_id == "w1"


@pytest.mark.asyncio
async def test_resource_exhaustion():
    """Test that scheduler returns None when resources exhausted."""
    scheduler = Scheduler()

    w1 = WorkerRecord("w1", "127.0.0.1", 5001, {"CPU": 2}, {"CPU": 2})
    scheduler.add_worker(w1)

    # Allocate all resources
    worker = await scheduler.schedule_task({"CPU": 2})
    assert worker is not None

    # Next task should fail
    worker = await scheduler.schedule_task({"CPU": 1})
    assert worker is None

    # Release resources
    await scheduler.release_resources("w1", {"CPU": 2})

    # Now task should succeed
    worker = await scheduler.schedule_task({"CPU": 1})
    assert worker is not None