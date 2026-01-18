import asyncio
import grpc
import uuid
from typing import Any, Callable, Dict, List, Tuple, Type
from miniray.object_ref import ObjectRef
from miniray.actor import ActorHandle
from miniray.common.serialization import serialize, deserialize
from miniray.proto import (
    task_service_pb2, task_service_pb2_grpc,
    object_service_pb2, object_service_pb2_grpc,
    object_directory_pb2, object_directory_pb2_grpc
)


class DistributedBackend:
    """Backend for distributed execution via Head node."""

    def __init__(self, head_address: str = "localhost:50051") -> None:
        self.head_address = head_address
        self._local_cache: Dict[str, Any] = {}

    def submit_task(
            self,
            fn: Callable[..., Any],
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
            resources: Dict[str, float] = None
    ) -> ObjectRef[Any]:
        """Submit a task to the cluster."""
        ref = ObjectRef[Any].new(owner_worker_id=None)

        # Submit asynchronously
        loop = asyncio.get_event_loop()
        loop.create_task(self._submit_task_async(fn, args, kwargs, resources or {}, ref))

        return ref

    async def _submit_task_async(
            self,
            fn: Callable[..., Any],
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
            resources: Dict[str, float],
            ref: ObjectRef[Any]
    ) -> None:
        """Submit a task via gRPC."""
        async with grpc.aio.insecure_channel(self.head_address) as channel:
            stub = task_service_pb2_grpc.TaskServiceStub(channel)

            request = task_service_pb2.PushTaskRequest(
                function_name=fn.__name__,
                pickled_args=serialize(args),
                pickled_kwargs=serialize(kwargs),
                required_resources=resources,
                return_object_id=ref.object_id
            )

            response = await stub.PushTask(request)
            if not response.accepted:
                raise RuntimeError("Task submission rejected")

    def create_actor(
            self,
            cls: Type[Any],
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
            resources: Dict[str, float]
    ) -> ActorHandle:
        """Create an actor on the cluster."""
        actor_id = str(uuid.uuid4())

        # Submit synchronously and wait for placement
        loop = asyncio.get_event_loop()
        worker_id = loop.run_until_complete(
            self._create_actor_async(cls, args, kwargs, resources, actor_id)
        )

        return ActorHandle(actor_id=actor_id, worker_id=worker_id)

    async def _create_actor_async(
            self,
            cls: Type[Any],
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
            resources: Dict[str, float],
            actor_id: str
    ) -> str:
        """Create an actor via gRPC."""
        async with grpc.aio.insecure_channel(self.head_address) as channel:
            stub = task_service_pb2_grpc.TaskServiceStub(channel)

            request = task_service_pb2.PushActorConstructorRequest(
                actor_id=actor_id,
                class_name=cls.__name__,
                pickled_args=serialize(args),
                pickled_kwargs=serialize(kwargs),
                required_resources=resources
            )

            response = await stub.PushActorConstructor(request)
            if not response.accepted:
                raise RuntimeError("Actor creation rejected")

            return response.worker_id

    def call_actor_method(
            self,
            actor_id: str,
            method_name: str,
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any]
    ) -> ObjectRef[Any]:
        """Call a method on an actor."""
        ref = ObjectRef[Any].new(owner_worker_id=None)

        # Submit asynchronously
        loop = asyncio.get_event_loop()
        loop.create_task(
            self._call_actor_method_async(actor_id, method_name, args, kwargs, ref)
        )

        return ref

    async def _call_actor_method_async(
            self,
            actor_id: str,
            method_name: str,
            args: Tuple[Any, ...],
            kwargs: Dict[str, Any],
            ref: ObjectRef[Any]
    ) -> None:
        """Call an actor method via gRPC."""
        async with grpc.aio.insecure_channel(self.head_address) as channel:
            stub = task_service_pb2_grpc.TaskServiceStub(channel)

            request = task_service_pb2.PushActorMethodRequest(
                actor_id=actor_id,
                method_name=method_name,
                pickled_args=serialize(args),
                pickled_kwargs=serialize(kwargs),
                return_object_id=ref.object_id
            )

            response = await stub.PushActorMethod(request)
            if not response.accepted:
                raise RuntimeError("Actor method call rejected")

    async def get(self, ref: ObjectRef[Any]) -> Any:
        """Retrieve the value for an ObjectRef."""
        # Check local cache
        if ref.object_id in self._local_cache:
            return self._local_cache[ref.object_id]

        # Query object directory for locations
        locations = await self._get_object_locations(ref.object_id)
        if not locations:
            raise RuntimeError(f"Object {ref.object_id} not found")

        # Fetch from first available worker
        value = await self._fetch_from_worker(locations[0], ref.object_id)

        # Cache locally
        self._local_cache[ref.object_id] = value

        # Re-raise if the result was an exception
        if isinstance(value, Exception):
            raise value

        return value

    async def _get_object_locations(self, object_id: str) -> List[str]:
        """Query the Head for object locations."""
        async with grpc.aio.insecure_channel(self.head_address) as channel:
            stub = object_directory_pb2_grpc.ObjectDirectoryStub(channel)

            request = object_directory_pb2.GetObjectLocationsRequest(
                object_id=object_id
            )

            response = await stub.GetObjectLocations(request)
            return list(response.worker_ids)

    async def _fetch_from_worker(self, worker_address: str, object_id: str) -> Any:
        """Fetch an object from a worker via streaming RPC."""
        async with grpc.aio.insecure_channel(worker_address) as channel:
            stub = object_service_pb2_grpc.ObjectServiceStub(channel)

            request = object_service_pb2.PullObjectRequest(object_id=object_id)

            chunks = []
            async for chunk in stub.PullObject(request):
                chunks.append(chunk.data)
                if chunk.eof:
                    break

            data = b"".join(chunks)
            return deserialize(data)