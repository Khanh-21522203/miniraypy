import asyncio
from typing import Optional

import grpc

from miniray.head.actor_directory import ActorDirectory
from miniray.head.scheduler import Scheduler
from miniray.proto import node_manager_pb2_grpc, task_service_pb2_grpc
from miniray.head.services import NodeManagerServicer, TaskServicer
from miniray.head.worker_table import WorkerTable
from miniray.head.failure_detector import FailureDetector


class HeadNode:
    """Main Head node process."""

    def __init__(self, port: int = 50051) -> None:
        self.port = port
        self.worker_table = WorkerTable()
        self.failure_detector = FailureDetector()
        self.server: Optional[grpc.aio.Server] = None
        self.scheduler = Scheduler()
        self.actor_directory = ActorDirectory()

    async def start(self) -> None:
        """Start the Head node gRPC server."""
        self.server = grpc.aio.server()

        # Add NodeManager service
        node_manager_servicer = NodeManagerServicer(
            self.worker_table,
            self.failure_detector
        )
        node_manager_pb2_grpc.add_NodeManagerServicer_to_server(
            node_manager_servicer,
            self.server
        )

        task_servicer = TaskServicer(
            self.scheduler,
            self.actor_directory
        )
        task_service_pb2_grpc.add_TaskServiceServicer_to_server(
            task_servicer,
            self.server
        )

        # Bind to port
        self.server.add_insecure_port(f"[::]:{self.port}")

        await self.server.start()
        print(f"Head node started on port {self.port}")

        # Start failure detection loop
        asyncio.create_task(self._failure_detection_loop())

        await self.server.wait_for_termination()

    async def _failure_detection_loop(self) -> None:
        """Periodically check for dead workers."""
        while True:
            await asyncio.sleep(1.0)

            dead = self.failure_detector.dead_workers()
            for worker_id in dead:
                print(f"Worker {worker_id} detected as dead")
                self.worker_table.remove(worker_id)
                self.scheduler.remove_worker(worker_id)
                self.actor_directory.mark_dead_by_worker(worker_id)
                self.failure_detector.remove(worker_id)


def main():
    """Entry point for Head node."""
    head = HeadNode(port=50051)
    asyncio.run(head.start())


if __name__ == "__main__":
    main()