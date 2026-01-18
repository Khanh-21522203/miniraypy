import asyncio
import grpc
from typing import AsyncIterator, Dict, Optional
from miniray.proto import (
    node_manager_pb2, node_manager_pb2_grpc,
    task_service_pb2_grpc,
    object_service_pb2_grpc
)
from miniray.worker.services import WorkerTaskServicer, WorkerObjectServicer
from miniray.worker.task_runner import TaskRunner
from miniray.worker.actor_registry import ActorRegistry
from miniray.worker.object_store import ObjectStore


class WorkerNode:
    """Main Worker node process."""

    def __init__(
            self,
            worker_id: str,
            head_address: str = "localhost:50051",
            port: int = 50052,
            resources: Dict[str, float] = None
    ) -> None:
        self.worker_id = worker_id
        self.head_address = head_address
        self.port = port
        self.resources = resources or {"CPU": 4, "GPU": 0}
        self.available_resources = dict(self.resources)

        # Core components
        self.object_store = ObjectStore()
        self.actor_registry = ActorRegistry()
        self.task_runner = TaskRunner(self.object_store)

        self._running = True
        self.server: Optional[grpc.aio.Server] = None

    async def start(self) -> None:
        """Start the Worker node."""
        # Start gRPC server
        await self._start_server()

        # Connect to Head
        asyncio.create_task(self._connect_to_head())

        # Wait for termination
        await self.server.wait_for_termination()

    async def _start_server(self) -> None:
        """Start the worker's gRPC server."""
        self.server = grpc.aio.server()

        # Add services
        task_servicer = WorkerTaskServicer(
            self.task_runner,
            self.actor_registry,
            self.object_store
        )
        task_service_pb2_grpc.add_TaskServicer_to_server(task_servicer, self.server)

        object_servicer = WorkerObjectServicer(self.object_store)
        object_service_pb2_grpc.add_ObjectServicer_to_server(object_servicer, self.server)

        # Bind to port
        self.server.add_insecure_port(f"[::]:{self.port}")
        await self.server.start()
        print(f"Worker {self.worker_id} server started on port {self.port}")

    async def _connect_to_head(self) -> None:
        """Connect to Head and maintain heartbeat."""
        async with grpc.aio.insecure_channel(self.head_address) as channel:
            stub = node_manager_pb2_grpc.NodeManagerStub(channel)

            # Register
            await self._register(stub)

            # Heartbeat loop
            await self._heartbeat_loop(stub)

    async def _register(self, stub) -> None:
        """Register this worker with the Head."""
        request = node_manager_pb2.RegisterWorkerRequest(
            worker_id=self.worker_id,
            ip="127.0.0.1",
            port=self.port,
            total_resources=self.resources
        )

        response = await stub.RegisterWorker(request)
        if response.accepted:
            print(f"Worker {self.worker_id} registered successfully")
        else:
            raise RuntimeError("Worker registration rejected")
    async def _heartbeat_loop(self, stub) -> None:
        """Send periodic heartbeats to the Head."""

        async def request_iterator() -> AsyncIterator[node_manager_pb2.HeartbeatRequest]:
            while self._running:
                yield node_manager_pb2.HeartbeatRequest(
                    worker_id=self.worker_id,
                    available_resources=self.available_resources
                )
                await asyncio.sleep(1.0)

        async for response in stub.Heartbeat(request_iterator()):
            if not response.ok:
                print(f"Heartbeat failed for worker {self.worker_id}")

    def stop(self) -> None:
        """Stop the worker."""
        self._running = False
        self.task_runner.shutdown()


def main():
    """Entry point for Worker node."""
    import sys
    worker_id = sys.argv[1] if len(sys.argv) > 1 else "worker-1"

    worker = WorkerNode(
        worker_id=worker_id,
        resources={"CPU": 4, "GPU": 1}
    )

    try:
        asyncio.run(worker.start())
    except KeyboardInterrupt:
        worker.stop()


if __name__ == "__main__":
    main()