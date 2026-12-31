from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import Protocol
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from temporalio.client import Client, WorkflowHandle

from demo.activities.get_order import GetOrder
from demo.activities.refund_order import RefundOrder
from demo.repositories.order_repository import OrderRepository
from demo.workflows.order_agent import OrderAgent, OrderAgentInput, OrderAgentOutput
from harness.agents.activities.compact_messages import CompactMessages
from harness.agents.activities.generate_model_response import GenerateModelResponse
from harness.model_client.middlewares.rate_limit_middleware import RateLimitMiddleware
from harness.model_client.middlewares.temporal_context_middleware import TemporalContextMiddleware
from harness.model_client.middlewares.usage_middleware import UsageMiddleware
from harness.model_client.model_client import ModelClient
from harness.model_client.rate_limiters.rate_limiter import RateLimiter
from harness.model_client.rate_limiters.redis_rate_limiter import RedisRateLimiter
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.factories.orders import create_paid_order
from tests.factories.replies import use_tool
from tests.support.fake_order_repository import FakeOrderRepository
from tests.support.fake_stalling_order_repository import FakeStallingOrderRepository
from tests.support.recording_usage_recorder import RecordingUsageRecorder
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import Say, ScriptedModel, SentToolResult, Think


def describe_order_agent() -> None:
    class BuildWorker(Protocol):
        def __call__(
            self, scripted_model: ScriptedModel, order_repository: OrderRepository
        ) -> AbstractAsyncContextManager[None]: ...

    class StartOrderAgent(Protocol):
        async def __call__(
            self, scripted_model: ScriptedModel, prompt: str
        ) -> WorkflowHandle[OrderAgent, OrderAgentOutput]: ...

    @pytest.fixture
    def task_queue() -> str:
        return f"order-agent-{uuid4()}"

    @pytest.fixture
    def usage_recorder() -> RecordingUsageRecorder:
        return RecordingUsageRecorder()

    @pytest.fixture
    def rate_limiter(redis: Redis) -> RedisRateLimiter:
        return RedisRateLimiter(redis, limit=100, period=timedelta(minutes=1))

    @pytest.fixture
    def worker(
        client: Client, task_queue: str, usage_recorder: RecordingUsageRecorder, rate_limiter: RateLimiter
    ) -> BuildWorker:
        def build(
            scripted_model: ScriptedModel, order_repository: OrderRepository
        ) -> AbstractAsyncContextManager[None]:
            model_client = ModelClient(
                {
                    scripted_model.provider: [
                        TemporalContextMiddleware(),
                        RateLimitMiddleware(rate_limiter),
                        UsageMiddleware(usage_recorder),
                        scripted_model.execution_middleware(),
                    ]
                }
            )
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
        async def start_order_agent(
            scripted_model: ScriptedModel, prompt: str
        ) -> WorkflowHandle[OrderAgent, OrderAgentOutput]:
            return await client.start_workflow(
                OrderAgent.run,
                OrderAgentInput(tenant_id=str(uuid4()), model=scripted_model.model, prompt=prompt),
                id=str(uuid4()),
                task_queue=task_queue,
            )

        return start_order_agent

    async def it_answers_after_reading_a_tool_result(
        scripted_model_class: type[ScriptedModel],
        worker: BuildWorker,
        start: StartOrderAgent,
        usage_recorder: RecordingUsageRecorder,
    ) -> None:
        scripted_model = scripted_model_class([[use_tool("GetOrder", order_id="A1")], [Say(text="Order A1 is paid.")]])

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            output = await (await start(scripted_model, "Where is A1?")).result()

        assert output.text == "Order A1 is paid."
        (tool_result,) = scripted_model.sent_tool_results(1)
        assert tool_result.call_id == "call_GetOrder_A1"
        assert '"status":"PAID"' in tool_result.content
        assert [usage_record.attempt for usage_record in usage_recorder.usage_records] == [1, 1]

    async def it_gives_the_model_a_tool_error_to_read(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
    ) -> None:
        scripted_model = scripted_model_class(
            [[use_tool("GetOrder", order_id="B2")], [Say(text="There is no order B2.")]]
        )

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            output = await (await start(scripted_model, "Where is B2?")).result()

        assert output.text == "There is no order B2."
        assert scripted_model.sent_tool_results(1) == [
            SentToolResult(call_id="call_GetOrder_B2", content="No order B2")
        ]

    async def it_gives_the_model_an_error_for_an_argument_the_tool_does_not_take(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
    ) -> None:
        scripted_model = scripted_model_class(
            [[use_tool("GetOrder", order_id="A1", include_items=True)], [Say(text="Order A1 is paid.")]]
        )
        order_repository = FakeOrderRepository([create_paid_order("A1")])

        async with worker(scripted_model, order_repository):
            await (await start(scripted_model, "Where is A1?")).result()

        (tool_result,) = scripted_model.sent_tool_results(1)
        assert "include_items" in tool_result.content
        assert "Extra inputs are not permitted" in tool_result.content
        assert order_repository.find_count == 0

    async def it_returns_the_results_of_parallel_tool_calls_in_call_order(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("GetOrder", order_id="A1"), use_tool("GetOrder", order_id="B2")],
                [Say(text="A1 is paid.")],
            ]
        )

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            await (await start(scripted_model, "Where are A1 and B2?")).result()

        tool_results = scripted_model.sent_tool_results(1)
        assert [tool_result.call_id for tool_result in tool_results] == ["call_GetOrder_A1", "call_GetOrder_B2"]
        assert tool_results[1].content == "No order B2"

    async def it_sends_the_model_its_own_output_back_unchanged(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [Think(), Say(text="Let me look."), use_tool("GetOrder", order_id="A1")],
                [Say(text="Order A1 is paid.")],
            ]
        )

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            await (await start(scripted_model, "Where is A1?")).result()

        assert scripted_model.replayed_output(1) == scripted_model.outputs[0]

    def describe_when_the_tenant_is_over_its_limit() -> None:
        @pytest.fixture
        def rate_limiter(redis: Redis) -> RedisRateLimiter:
            return RedisRateLimiter(redis, limit=1, period=timedelta(seconds=2))

        async def it_leaves_the_wait_to_temporal_and_sends_no_request(
            scripted_model_class: type[ScriptedModel],
            worker: BuildWorker,
            start: StartOrderAgent,
            usage_recorder: RecordingUsageRecorder,
        ) -> None:
            scripted_model = scripted_model_class(
                [[use_tool("GetOrder", order_id="A1")], [Say(text="Order A1 is paid.")]]
            )

            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                handle = await start(scripted_model, "Where is A1?")
                await handle.result()

            assert len(scripted_model.requests) == 2
            assert [usage_record.attempt for usage_record in usage_recorder.usage_records] == [1, 2]
            retried = [
                event.activity_task_started_event_attributes
                async for event in handle.fetch_history_events()
                if event.activity_task_started_event_attributes.attempt == 2
            ]
            assert [started.last_failure.application_failure_info.type for started in retried] == ["RateLimitedError"]
            assert (
                0 < retried[0].last_failure.application_failure_info.next_retry_delay.ToTimedelta().total_seconds() <= 2
            )

    def describe_when_the_worker_stops_during_a_tool_call() -> None:
        async def it_runs_a_repeat_safe_tool_again_without_calling_the_model_again(
            scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
        ) -> None:
            scripted_model = scripted_model_class(
                [[use_tool("GetOrder", order_id="A1")], [Say(text="Order A1 is paid.")]]
            )
            fake_stalling_order_repository = FakeStallingOrderRepository()
            order_repository = FakeOrderRepository([create_paid_order("A1")])

            async with worker(scripted_model, fake_stalling_order_repository):
                handle = await start(scripted_model, "Where is A1?")
                await fake_stalling_order_repository.has_started.wait()
            async with worker(scripted_model, order_repository):
                output = await handle.result()

            assert output.text == "Order A1 is paid."
            assert len(scripted_model.requests) == 2
            assert fake_stalling_order_repository.find_count == 1
            assert order_repository.find_count == 1

        async def it_tells_the_model_that_the_outcome_of_an_unsafe_tool_is_unknown(
            scripted_model_class: type[ScriptedModel], worker: BuildWorker, start: StartOrderAgent
        ) -> None:
            scripted_model = scripted_model_class(
                [[use_tool("RefundOrder", order_id="A1")], [Say(text="Please check A1.")]]
            )
            fake_stalling_order_repository = FakeStallingOrderRepository()
            order_repository = FakeOrderRepository([create_paid_order("A1")])

            async with worker(scripted_model, fake_stalling_order_repository):
                handle = await start(scripted_model, "Refund A1.")
                await fake_stalling_order_repository.has_started.wait()
            async with worker(scripted_model, order_repository):
                output = await handle.result()

            assert output.text == "Please check A1."
            assert len(scripted_model.requests) == 2
            assert fake_stalling_order_repository.refund_count == 1
            assert order_repository.refund_count == 0
            assert scripted_model.sent_tool_results(1) == [
                SentToolResult(
                    call_id="call_RefundOrder_A1",
                    content="The call did not finish. Whether it took effect is unknown.",
                )
            ]
