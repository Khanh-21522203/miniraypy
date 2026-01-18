import asyncio
import grpc
from miniray.proto import task_service_pb2, task_service_pb2_grpc
from miniray.worker.task_runner import TaskRunner
from miniray.worker.actor_registry import ActorRegistry
from miniray.worker.actor_runtime import ActorRuntime, ActorMessage
from miniray.worker.object_store import ObjectStore
from miniray.common.serialization import deserialize
import importlib
import uuid
from miniray.proto import object_service_pb2, object_service_pb2_grpc
from typing import AsyncIterator

class WorkerTaskServicer(task_service_pb2_grpc.TaskServicer):
    """gRPC service for executing tasks and actors on a worker."""

    def __init__(
            self,
            task_runner: TaskRunner,
            actor_registry: ActorRegistry,
            object_store: ObjectStore,
            user_module: str = "__main__"
    ) -> None:
        self._task_runner = task_runner
        self._actor_registry = actor_registry
        self._object_store = object_store
        self._user_module = user_module

    async def PushTask(
            self,
            request: task_service_pb2.PushTaskRequest,
            context: grpc.aio.ServicerContext
    ) -> task_service_pb2.PushTaskResponse:
        """Execute a task."""
        try:
            # Resolve function
            fn = self._resolve_function(request.function_name)

            # Deserialize arguments
            args = deserialize(request.pickled_args)
            kwargs = deserialize(request.pickled_kwargs)

            # Run task
            asyncio.create_task(
                self._task_runner.run_task(fn, args, kwargs, request.return_object_id)
            )

            return task_service_pb2.PushTaskResponse(accepted=True)
        except Exception as e:
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(str(e))
            return task_service_pb2.PushTaskResponse(accepted=False)

    async def PushActorConstructor(
            self,
            request: task_service_pb2.PushActorConstructorRequest,
            context: grpc.aio.ServicerContext
    ) -> task_service_pb2.PushActorConstructorResponse:
        """Create an actor instance."""
        try:
            # Resolve class
            cls = self._resolve_class(request.class_name)

            # Deserialize arguments
            args = deserialize(request.pickled_args)
            kwargs = deserialize(request.pickled_kwargs)

            # Instantiate actor
            instance = cls(*args, **kwargs)

            # Create runtime
            runtime = ActorRuntime(request.actor_id, instance, self._object_store)
            self._actor_registry.register(runtime)

            # Start actor loop in background
            asyncio.create_task(runtime.run())

            return task_service_pb2.PushActorConstructorResponse(accepted=True)
        except Exception as e:
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(str(e))
            return task_service_pb2.PushActorConstructorResponse(accepted=False)

    async def PushActorMethod(
            self,
            request: task_service_pb2.PushActorMethodRequest,
            context: grpc.aio.ServicerContext
    ) -> task_service_pb2.PushActorMethodResponse:
        """Execute an actor method call."""
        try:
            if not self._actor_registry.contains(request.actor_id):
                context.set_code(grpc.StatusCode.NOT_FOUND)
                context.set_details(f"Actor {request.actor_id} not found")
                return task_service_pb2.PushActorMethodResponse(accepted=False)

            # Create message
            msg = ActorMessage(
                request_id=str(uuid.uuid4()),
                method_name=request.method_name,
                pickled_args=request.pickled_args,
                pickled_kwargs=request.pickled_kwargs,
                return_object_id=request.return_object_id
            )

            # Dispatch to actor
            await self._actor_registry.dispatch(request.actor_id, msg)

            return task_service_pb2.PushActorMethodResponse(accepted=True)
        except Exception as e:
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(str(e))
            return task_service_pb2.PushActorMethodResponse(accepted=False)

    def _resolve_function(self, function_name: str):
        """Resolve a function by name from the user module."""
        module = importlib.import_module(self._user_module)
        return getattr(module, function_name)

    def _resolve_class(self, class_name: str):
        """Resolve a class by name from the user module."""
        module = importlib.import_module(self._user_module)
        return getattr(module, class_name)


CHUNK_SIZE = 4 * 1024 * 1024  # 4MB


class WorkerObjectServicer(object_service_pb2_grpc.ObjectServicer):
    """gRPC service for serving objects to other workers."""

    def __init__(self, object_store: ObjectStore) -> None:
        self._object_store = object_store

    async def PullObject(
            self,
            request: object_service_pb2.PullObjectRequest,
            context: grpc.aio.ServicerContext
    ) -> AsyncIterator[object_service_pb2.ObjectChunk]:
        """Stream an object in chunks."""
        try:
            # Wait for object to be ready
            ready = await self._object_store.wait_for_object(request.object_id, timeout=30.0)
            if not ready:
                context.set_code(grpc.StatusCode.DEADLINE_EXCEEDED)
                context.set_details(f"Object {request.object_id} not ready")
                return

            # Get serialized data
            value = await self._object_store.get(request.object_id)
            from miniray.common.serialization import serialize
            data = serialize(value)

            # Stream in chunks
            offset = 0
            size = len(data)

            while offset < size:
                chunk_data = data[offset:offset + CHUNK_SIZE]
                offset += len(chunk_data)

                yield object_service_pb2.ObjectChunk(
                    object_id=request.object_id,
                    data=chunk_data,
                    eof=(offset >= size)
                )

                await asyncio.sleep(0)  # Yield control
        except Exception as e:
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(str(e))