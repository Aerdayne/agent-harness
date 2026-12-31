from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import Any, Protocol
from uuid import uuid4

import pytest
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ActivityError, ApplicationError

from demo.activities.get_order import GetOrder
from demo.activities.refund_order import RefundOrder
from demo.workflows.order_agent import OrderAgent, OrderAgentInput, OrderAgentOutput
from harness.agents.activities.compact_messages import CompactMessages
from harness.agents.activities.generate_model_response import GenerateModelResponse
from harness.model_client.middlewares.temporal_context_middleware import TemporalContextMiddleware
from harness.model_client.middlewares.usage_middleware import UsageMiddleware
from harness.model_client.model_client import ModelClient
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.factories.orders import create_paid_order
from tests.factories.replies import use_tool
from tests.support.fake_order_repository import FakeOrderRepository
from tests.support.recording_usage_recorder import RecordingUsageRecorder
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import Say, ScriptedModel, SentToolResult, Think


def describe_agent_loop() -> None:
    def describe_when_the_input_passes_the_compaction_threshold() -> None:
        class BuildWorker(Protocol):
            def __call__(self, scripted_model: ScriptedModel) -> AbstractAsyncContextManager[None]: ...

        class StartOrderAgent(Protocol):
            async def __call__(self, scripted_model: ScriptedModel) -> WorkflowHandle[OrderAgent, OrderAgentOutput]: ...

        @pytest.fixture
        def task_queue() -> str:
            return f"agent-loop-{uuid4()}"

        @pytest.fixture
        def usage_recorder() -> RecordingUsageRecorder:
            return RecordingUsageRecorder()

        @pytest.fixture
        def worker(client: Client, task_queue: str, usage_recorder: RecordingUsageRecorder) -> BuildWorker:
            def build(scripted_model: ScriptedModel) -> AbstractAsyncContextManager[None]:
                model_client = ModelClient(
                    {
                        scripted_model.provider: [
                            TemporalContextMiddleware(),
                            UsageMiddleware(usage_recorder),
                            scripted_model.execution_middleware(),
                        ]
                    }
                )
                order_repository = FakeOrderRepository([create_paid_order("A1")])
                return running_workers(
                    Workers(
                        client,
                        workflow_task_queue=task_queue,
                        workflows=[OrderAgent],
                        activities=[
                            GenerateModelResponse(model_client).execute,
                            CompactMessages(model_client).execute,
                            GetOrder(order_repository).execute,
                            RefundOrder(order_repository).execute,
                        ],
                        activity_slots=dict.fromkeys(TaskQueue, 10),
                        graceful_shutdown_timeout=timedelta(0),
                    )
                )

            return build

        @pytest.fixture
        def start(client: Client, task_queue: str) -> StartOrderAgent:
            async def start_order_agent(scripted_model: ScriptedModel) -> WorkflowHandle[OrderAgent, OrderAgentOutput]:
                return await client.start_workflow(
                    OrderAgent.run,
                    OrderAgentInput(tenant_id=str(uuid4()), model=scripted_model.model, prompt="Where are A1 and B2?"),
                    id=str(uuid4()),
                    task_queue=task_queue,
                )

            return start_order_agent

        async def it_asks_for_a_summary_of_the_older_messages_before_the_next_step(
            scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
        ) -> None:
            scripted_model = scripted_model_class(
                [
                    [Think(), Say(text="Let me look."), use_tool("GetOrder", order_id="A1")],
                    [Think(), use_tool("GetOrder", order_id="B2")],
                    [Say(text="A1 is paid.")],
                    [Say(text="A1 is paid and there is no B2.")],
                ],
                input_tokens=[10, 200_000],
            )

            async with worker(scripted_model):
                await (await start(scripted_model)).result()

            assert scripted_model.sent_history(2)[:-1] == scripted_model.sent_history(1)
            assert scripted_model.sent_user_texts(2)[-1].startswith("Summarize the conversation")
            assert _without_history(scripted_model.requests[2]) == _without_history(scripted_model.requests[1])

        async def it_continues_from_the_summary_and_the_newest_messages(
            scripted_model_class: type[ScriptedModel],
            worker: BuildWorker,
            start: StartOrderAgent,
            usage_recorder: RecordingUsageRecorder,
        ) -> None:
            scripted_model = scripted_model_class(
                [
                    [Think(), Say(text="Let me look."), use_tool("GetOrder", order_id="A1")],
                    [Think(), use_tool("GetOrder", order_id="B2")],
                    [Say(text="A1 is paid.")],
                    [Say(text="A1 is paid and there is no B2.")],
                ],
                input_tokens=[10, 200_000],
            )

            async with worker(scripted_model):
                output = await (await start(scripted_model)).result()

            assert output.text == "A1 is paid and there is no B2."
            assert scripted_model.sent_user_texts(3) == ["Summary of the earlier conversation:\n\nA1 is paid."]
            assert scripted_model.sent_tool_call_ids(3) == ["call_GetOrder_B2"]
            assert scripted_model.sent_tool_results(3) == [
                SentToolResult(call_id="call_GetOrder_B2", content="No order B2")
            ]
            assert scripted_model.sent_reasoning(3) == []
            assert len(usage_recorder.usage_records) == 4

        async def it_summarizes_an_earlier_summary_with_what_followed_it(
            scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
        ) -> None:
            scripted_model = scripted_model_class(
                [
                    [use_tool("GetOrder", order_id="A1")],
                    [use_tool("GetOrder", order_id="B2")],
                    [Say(text="A1 is paid.")],
                    [use_tool("GetOrder", order_id="C3")],
                    [Say(text="A1 is paid and there is no B2.")],
                    [Say(text="Only A1 exists.")],
                ],
                input_tokens=[10, 200_000, 10, 200_000],
            )

            async with worker(scripted_model):
                output = await (await start(scripted_model)).result()

            assert output.text == "Only A1 exists."
            assert scripted_model.sent_user_texts(4)[0] == "Summary of the earlier conversation:\n\nA1 is paid."
            assert scripted_model.sent_user_texts(5) == [
                "Summary of the earlier conversation:\n\nA1 is paid and there is no B2."
            ]
            assert scripted_model.sent_tool_call_ids(5) == ["call_GetOrder_C3"]

        async def it_fails_when_the_model_calls_a_tool_instead_of_summarizing(
            scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
        ) -> None:
            scripted_model = scripted_model_class(
                [
                    [use_tool("GetOrder", order_id="A1")],
                    [use_tool("GetOrder", order_id="B2")],
                    [use_tool("GetOrder", order_id="A1")],
                ],
                input_tokens=[10, 200_000],
            )

            async with worker(scripted_model):
                with pytest.raises(WorkflowFailureError) as failure:
                    await (await start(scripted_model)).result()

            assert isinstance(failure.value.cause, ActivityError)
            assert isinstance(failure.value.cause.cause, ApplicationError)
            assert failure.value.cause.cause.type == "NoSummaryError"
            assert failure.value.cause.cause.non_retryable


def _without_history(request: dict[str, Any]) -> dict[str, Any]:
    return {field: value for field, value in request.items() if field not in ("messages", "input")}
