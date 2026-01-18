import pytest
import asyncio
from miniray.worker.object_store import ObjectStore


@pytest.mark.asyncio
async def test_put_and_get():
    store = ObjectStore()
    await store.put("obj1", {"data": "test"})

    result = await store.get("obj1")
    assert result == {"data": "test"}


@pytest.mark.asyncio
async def test_wait_for_object():
    store = ObjectStore()

    async def put_later():
        await asyncio.sleep(0.1)
        await store.put("obj1", "value")

    asyncio.create_task(put_later())

    ready = await store.wait_for_object("obj1", timeout=1.0)
    assert ready is True

    result = await store.get("obj1")
    assert result == "value"