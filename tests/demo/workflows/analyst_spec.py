import asyncio
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from pathlib import Path
from typing import Protocol
from uuid import uuid4

import pytest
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
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.factories.replies import use_tool
from tests.support.fake_sandboxes import FakeSandboxes
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import Say, ScriptedModel


def describe_analyst() -> None:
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

    @pytest.fixture
    def sandboxes(tmp_path: Path) -> FakeSandboxes:
        return FakeSandboxes(tmp_path)

    @pytest.fixture
    def event_stream(redis: Redis) -> RedisEventStream:
        return RedisEventStream(redis)

    @pytest.fixture
    def worker(
        client: Client, task_queue: str, sandboxes: FakeSandboxes, event_stream: RedisEventStream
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
            async with asyncio.timeout(20):
                async for entry_id, event in event_stream.read(conversation_id, last_entry_id):
                    last_entry_id = entry_id
                    if isinstance(event, ResponseCompleted) and not event.message.tool_calls:
                        return event.message.text
            raise AssertionError("unreachable")

        return send_message_and_wait_for_the_answer

    async def it_runs_what_the_model_writes_in_the_sandbox_of_the_conversation(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, ask: Ask, conversation_id: str
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("WriteFile", path="sum.py", content="print(19 + 23)")],
                [use_tool("RunCommand", command="python3 sum.py", sandbox_id="another-conversation")],
                [Say(text="42")],
            ]
        )

        async with worker(scripted_model):
            await ask(scripted_model, "What is 19 + 23?")

        (command_result,) = scripted_model.sent_tool_results(2)[1:]
        assert command_result.content == '{"exit_code":0,"output":"42\\n"}'
        assert "sandbox_id" not in str(scripted_model.requests[0]["tools"])

    async def it_deletes_an_idle_sandbox_and_creates_a_new_one_for_the_next_turn(
        scripted_model_class: type[ScriptedModel],
        worker: BuildWorker,
        ask: Ask,
        conversation_id: str,
        sandboxes: FakeSandboxes,
        client: Client,
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("WriteFile", path="notes.txt", content="remember")],
                [Say(text="Saved.")],
                [use_tool("ReadFile", path="notes.txt")],
                [Say(text="The notes are gone.")],
            ]
        )

        async with worker(scripted_model):
            await ask(scripted_model, "Save a note.")
            handle = client.get_workflow_handle(conversation_id)
            while not sandboxes.deleted:
                await handle.describe()
            await ask(scripted_model, "Read the note.")

        assert sandboxes.created == [conversation_id, conversation_id]
        assert sandboxes.deleted == [conversation_id]
        assert scripted_model.sent_tool_results(3)[-1].content == "No file notes.txt"
