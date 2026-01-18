import pytest
import asyncio
from miniray import remote, get, init, LocalBackend


@pytest.fixture
def setup_miniray():
    backend = LocalBackend(max_workers=2)
    init(backend)
    yield
    backend.shutdown()


def test_simple_remote_function(setup_miniray):
    @remote()
    def add(a: int, b: int) -> int:
        return a + b

    ref = add.remote(2, 3)
    result = get([ref])
    assert result[0] == 5


def test_multiple_tasks(setup_miniray):
    @remote()
    def square(x: int) -> int:
        return x * x

    refs = [square.remote(i) for i in range(5)]
    results = get(refs)
    assert results == [0, 1, 4, 9, 16]