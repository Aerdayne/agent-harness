import shutil
import socket
import subprocess
from collections.abc import AsyncIterator, Iterator
from uuid import uuid4

import pytest
import pytest_asyncio
from google.protobuf.duration_pb2 import Duration
from redis.asyncio import Redis
from temporalio.api.workflowservice.v1 import RegisterNamespaceRequest
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment

from tests.support.scripted_models.scripted_anthropic import ScriptedAnthropic
from tests.support.scripted_models.scripted_model import ScriptedModel
from tests.support.scripted_models.scripted_openai import ScriptedOpenAI


@pytest_asyncio.fixture(scope="session")
async def temporal_environment() -> AsyncIterator[WorkflowEnvironment]:
    temporal_path = shutil.which("temporal")
    if temporal_path is None:
        raise RuntimeError("No temporal binary on the path; run the specs through mise")
    async with await WorkflowEnvironment.start_local(
        data_converter=pydantic_data_converter,
        dev_server_existing_path=temporal_path,
    ) as environment:
        yield environment


@pytest.fixture(scope="session")
def redis_port() -> Iterator[int]:
    with socket.socket() as free_socket:
        free_socket.bind(("127.0.0.1", 0))
        port = free_socket.getsockname()[1]
    process = subprocess.Popen(
        ["redis-server", "--port", str(port), "--save", "", "--appendonly", "no"],
        stdout=subprocess.DEVNULL,
    )
    yield port
    process.terminate()
    process.wait()


@pytest_asyncio.fixture
async def redis(redis_port: int) -> AsyncIterator[Redis]:
    async with Redis(host="127.0.0.1", port=redis_port) as redis:
        yield redis
    redis.connection_pool.reset()


@pytest_asyncio.fixture
async def client(temporal_environment: WorkflowEnvironment) -> Client:
    namespace = f"spec-{uuid4()}"
    await temporal_environment.client.workflow_service.register_namespace(
        RegisterNamespaceRequest(namespace=namespace, workflow_execution_retention_period=Duration(seconds=86_400))
    )
    return Client(
        temporal_environment.client.service_client, namespace=namespace, data_converter=pydantic_data_converter
    )


@pytest.fixture(params=[ScriptedAnthropic, ScriptedOpenAI])
def scripted_model_class(request: pytest.FixtureRequest) -> type[ScriptedModel]:
    return request.param
