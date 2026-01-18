import asyncio
import grpc
from typing import AsyncIterator
from miniray.proto import node_manager_pb2, node_manager_pb2_grpc
from miniray.head.worker_table import WorkerTable, WorkerRecord
from miniray.head.failure_detector import FailureDetector
from miniray.proto import task_service_pb2, task_service_pb2_grpc
from miniray.head.scheduler import Scheduler
from miniray.head.actor_directory import ActorDirectory
import uuid

class NodeManagerServicer(node_manager_pb2_grpc.NodeManagerServicer):
    """gRPC service for worker registration and heartbeats."""

    def __init__(self, worker_table: WorkerTable, failure_detector: FailureDetector) -> None:
        self._worker_table = worker_table
        self._failure_detector = failure_detector

    async def RegisterWorker(
            self,
            request: node_manager_pb2.RegisterWorkerRequest,
            context: grpc.aio.ServicerContext
    ) -> node_manager_pb2.RegisterWorkerResponse:
        """Handle worker registration."""
        record = WorkerRecord(
            worker_id=request.worker_id,
            ip=request.ip,
            port=request.port,
            total=dict(request.total_resources),
        )

        accepted = self._worker_table.register(record)
        self._failure_detector.update(request.worker_id)

        print(f"Worker {request.worker_id} registered with resources {record.total}")

        return node_manager_pb2.RegisterWorkerResponse(accepted=accepted)

    async def Heartbeat(
            self,
            request_iterator: AsyncIterator[node_manager_pb2.HeartbeatRequest],
            context: grpc.aio.ServicerContext
    ) -> AsyncIterator[node_manager_pb2.HeartbeatResponse]:
        """Handle streaming heartbeats from a worker."""
        async for request in request_iterator:
            # Update failure detector
            self._failure_detector.update(request.worker_id)

            # Update available resources
            self._worker_table.update_available_resources(
                request.worker_id,
                dict(request.available_resources)
            )

            # Send response
            yield node_manager_pb2.HeartbeatResponse(ok=True)


class TaskServicer(task_service_pb2_grpc.TaskServicer):
    """gRPC service for task and actor submission."""

    def __init__(
            self,
            scheduler: Scheduler,
            actor_directory: ActorDirectory
    ) -> None:
        self._scheduler = scheduler
        self._actor_directory = actor_directory

    async def PushTask(
            self,
            request: task_service_pb2.PushTaskRequest,
            context: grpc.aio.ServicerContext
    ) -> task_service_pb2.PushTaskResponse:
        """Schedule and dispatch a task."""
        required = dict(request.required_resources)

        # Schedule on a worker
        worker = await self._scheduler.schedule_task(required)
        if worker is None:
            context.set_code(grpc.StatusCode.RESOURCE_EXHAUSTED)
            context.set_details("No worker available with required resources")
            return task_service_pb2.PushTaskResponse(accepted=False)

        # Forward to worker
        async with grpc.aio.insecure_channel(f"{worker.ip}:{worker.port}") as channel:
            stub = task_service_pb2_grpc.TaskServiceStub(channel)
            response = await stub.PushTask(request)

        return response

    async def PushActorConstructor(
            self,
            request: task_service_pb2.PushActorConstructorRequest,
            context: grpc.aio.ServicerContext
    ) -> task_service_pb2.PushActorConstructorResponse:
        """Schedule and create an actor."""
        required = dict(request.required_resources)

        # Schedule on a worker (actors hold resources for their lifetime)
        worker = await self._scheduler.schedule_task(required)
        if worker is None:
            context.set_code(grpc.StatusCode.RESOURCE_EXHAUSTED)
            context.set_details("No worker available with required resources")
            return task_service_pb2.PushActorConstructorResponse(accepted=False, worker_id="")

        # Register actor location
        self._actor_directory.register(request.actor_id, worker.worker_id)

        # Forward to worker
        async with grpc.aio.insecure_channel(f"{worker.ip}:{worker.port}") as channel:
            stub = task_service_pb2_grpc.TaskServiceStub(channel)
            response = await stub.PushActorConstructor(request)

        return task_service_pb2.PushActorConstructorResponse(
            accepted=response.accepted,
            worker_id=worker.worker_id
        )

    async def PushActorMethod(
            self,
            request: task_service_pb2.PushActorMethodRequest,
            context: grpc.aio.ServicerContext
    ) -> task_service_pb2.PushActorMethodResponse:
        """Route an actor method call to the correct worker."""
        # Look up actor location
        worker_id = self._actor_directory.get_location(request.actor_id)
        if worker_id is None:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"Actor {request.actor_id} not found or dead")
            return task_service_pb2.PushActorMethodResponse(accepted=False)

        # Get worker info
        worker = None
        for w in self._scheduler._workers:
            if w.worker_id == worker_id:
                worker = w
                break

        if worker is None:
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details(f"Worker {worker_id} not available")
            return task_service_pb2.PushActorMethodResponse(accepted=False)

        # Forward to worker
        async with grpc.aio.insecure_channel(f"{worker.ip}:{worker.port}") as channel:
            stub = task_service_pb2_grpc.TaskServiceStub(channel)
            response = await stub.PushActorMethod(request)

        return response