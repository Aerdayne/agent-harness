import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import Protocol
from uuid import uuid4

import pytest
import pytest_asyncio
from k8s_agent_sandbox.async_sandbox import AsyncSandbox
from k8s_agent_sandbox.async_sandbox_client import AsyncSandboxClient
from k8s_agent_sandbox.models import SandboxdPodTunnelConnectionConfig
from kubernetes_asyncio import config
from redis.asyncio import Redis
from temporalio.client import Client, WithStartWorkflowOperation
from temporalio.common import WorkflowIDConflictPolicy

from demo.workflows.analyst import Analyst
from harness.agents.activities.compact_messages import CompactMessages
from harness.agents.activities.generate_model_response import GenerateModelResponse
from harness.agents.workflows.conversation_workflow import ConversationInput
from harness.event_streams.activities.publish_stream_event import PublishStreamEvent
from harness.event_streams.events import ResponseCompleted
from harness.event_streams.redis_event_stream import RedisEventStream
from harness.model_client.middlewares.publish_middleware import PublishMiddleware
from harness.model_client.middlewares.temporal_context_middleware import TemporalContextMiddleware
from harness.model_client.model_client import ModelClient
from harness.sandboxes.activities.create_sandbox import CreateSandbox
from harness.sandboxes.activities.delete_sandbox import DeleteSandbox
from harness.sandboxes.activities.read_file import ReadFile
from harness.sandboxes.activities.run_command import RunCommand
from harness.sandboxes.activities.write_file import WriteFile
from harness.sandboxes.kubernetes_sandboxes import KubernetesSandboxes
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.factories.replies import use_tool
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import Say, ScriptedModel

pytestmark = pytest.mark.cluster


def describe_analyst_with_sandboxes_in_kubernetes() -> None:
    class BuildWorker(Protocol):
        def __call__(self, scripted_model: ScriptedModel) -> AbstractAsyncContextManager[None]: ...

    class Ask(Protocol):
        async def __call__(self, scripted_model: ScriptedModel, text: str) -> str: ...

    @pytest.fixture
    def task_queue() -> str:
        return f"analyst-{uuid4()}"

    @pytest.fixture
    def conversation_id() -> str:
        return f"conversation-{uuid4()}"

    @pytest_asyncio.fixture
    async def sandbox_client() -> AsyncIterator[AsyncSandboxClient[AsyncSandbox]]:
        api_client = await config.new_client_from_config(context=os.environ["KUBERNETES_CONTEXT"])
        async with AsyncSandboxClient[AsyncSandbox](
            connection_config=SandboxdPodTunnelConnectionConfig(), cleanup=False, api_client=api_client
        ) as sandbox_client:
            yield sandbox_client
        await api_client.close()

    @pytest_asyncio.fixture
    async def sandboxes(
        sandbox_client: AsyncSandboxClient[AsyncSandbox], conversation_id: str
    ) -> AsyncIterator[KubernetesSandboxes]:
        sandboxes = KubernetesSandboxes(sandbox_client, namespace="agent-sandboxes", warm_pool="python")
        yield sandboxes
        await sandboxes.delete(conversation_id)

    @pytest.fixture
    def event_stream(redis: Redis) -> RedisEventStream:
        return RedisEventStream(redis)

    @pytest.fixture
    def worker(
        client: Client, task_queue: str, sandboxes: KubernetesSandboxes, event_stream: RedisEventStream
    ) -> BuildWorker:
        def build(scripted_model: ScriptedModel) -> AbstractAsyncContextManager[None]:
            model_client = ModelClient(
                {
                    scripted_model.provider: [
                        TemporalContextMiddleware(),
                        PublishMiddleware(event_stream),
                        scripted_model.execution_middleware(),
                    ]
                }
            )
            return running_workers(
                Workers(
                    client,
                    workflow_task_queue=task_queue,
                    workflows=[Analyst],
                    activities=[
                        GenerateModelResponse(model_client).execute,
                        CompactMessages(model_client).execute,
                        PublishStreamEvent(event_stream).execute,
                        CreateSandbox(sandboxes).execute,
                        DeleteSandbox(sandboxes).execute,
                        RunCommand(sandboxes).execute,
                        WriteFile(sandboxes).execute,
                        ReadFile(sandboxes).execute,
                    ],
                    activity_slots=dict.fromkeys(TaskQueue, 10),
                    graceful_shutdown_timeout=timedelta(0),
                )
            )

        return build

    @pytest.fixture
    def ask(client: Client, task_queue: str, conversation_id: str, event_stream: RedisEventStream) -> Ask:
        last_entry_id = "0"

        async def send_message_and_wait_for_the_answer(scripted_model: ScriptedModel, text: str) -> str:
            nonlocal last_entry_id
            await client.execute_update_with_start_workflow(
                Analyst.send_message,
                text,
                start_workflow_operation=WithStartWorkflowOperation(
                    Analyst.run,
                    ConversationInput(tenant_id="acme", idle_timeout=timedelta(seconds=1)),
                    id=conversation_id,
                    task_queue=task_queue,
                    id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                    memo={"model": scripted_model.model},
                ),
            )
            async with asyncio.timeout(40):
                async for entry_id, event in event_stream.read(conversation_id, last_entry_id):
                    last_entry_id = entry_id
                    if isinstance(event, ResponseCompleted) and not event.message.tool_calls:
                        return event.message.text
            raise AssertionError("unreachable")

        return send_message_and_wait_for_the_answer

    async def it_runs_what_the_model_writes_in_a_pod_and_deletes_the_pod_when_idle(
        scripted_model_class: type[ScriptedModel],
        worker: BuildWorker,
        ask: Ask,
        conversation_id: str,
        sandbox_client: AsyncSandboxClient[AsyncSandbox],
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("WriteFile", path="sum.py", content="print(19 + 23)")],
                [use_tool("RunCommand", command="python3 sum.py")],
                [Say(text="42")],
                [use_tool("ReadFile", path="sum.py")],
                [Say(text="The file is gone.")],
            ]
        )

        async with worker(scripted_model):
            await ask(scripted_model, "What is 19 + 23?")
            while await sandbox_client.k8s_helper.get_sandbox_claim(conversation_id, "agent-sandboxes"):
                await asyncio.sleep(0.2)
            await ask(scripted_model, "Show me the code.")

        assert scripted_model.sent_tool_results(2)[-1].content == '{"exit_code":0,"output":"42\\n"}'
        assert scripted_model.sent_tool_results(4)[-1].content == "No file sum.py"
