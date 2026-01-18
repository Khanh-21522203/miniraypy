import pytest
import asyncio
from miniray.worker.actor_runtime import ActorRuntime, ActorMessage
from miniray.worker.object_store import ObjectStore
from miniray.common.serialization import serialize


class TestActor:
    def __init__(self, value: int):
        self.value = value

    def increment(self) -> int:
        self.value += 1
        return self.value


@pytest.mark.asyncio
async def test_actor_runtime_executes_methods():
    store = ObjectStore()
    instance = TestActor(10)
    runtime = ActorRuntime("actor1", instance, store)

    # Start runtime in background
    task = asyncio.create_task(runtime.run())

    # Send message
    msg = ActorMessage(
        request_id="req1",
        method_name="increment",
        pickled_args=serialize(()),
        pickled_kwargs=serialize({}),
        return_object_id="result1"
    )
    await runtime.enqueue(msg)

    # Wait for result
    await store.wait_for_object("result1", timeout=1.0)
    result = await store.get("result1")

    assert result == 11

    # Cleanup
    runtime.stop()
    await task