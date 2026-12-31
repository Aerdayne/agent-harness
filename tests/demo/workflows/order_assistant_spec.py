import asyncio
import shutil
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import Protocol
from uuid import uuid4

import pytest
import pytest_asyncio
from redis.asyncio import Redis
from temporalio.client import Client, WithStartWorkflowOperation
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment

from demo.activities.get_order import GetOrder
from demo.activities.refund_order import RefundOrder
from demo.repositories.order_repository import OrderRepository
from demo.workflows.order_assistant import OrderAssistant
from harness.agents.activities.compact_messages import CompactMessages
from harness.agents.activities.generate_model_response import GenerateModelResponse
from harness.agents.workflows.conversation_workflow import ConversationInput
from harness.event_streams.activities.publish_stream_event import PublishStreamEvent
from harness.event_streams.events import ResponseCompleted, ResponseStarted, StreamEvent, TextDelta, TurnFailed
from harness.event_streams.redis_event_stream import RedisEventStream
from harness.event_streams.shown_response import ShownResponse
from harness.model_client.middlewares.publish_middleware import PublishMiddleware
from harness.model_client.middlewares.temporal_context_middleware import TemporalContextMiddleware
from harness.model_client.model_client import ModelClient
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.factories.orders import create_paid_order
from tests.factories.replies import use_tool
from tests.support.fake_gated_order_repository import FakeGatedOrderRepository
from tests.support.fake_order_repository import FakeOrderRepository
from tests.support.fake_stalling_order_repository import FakeStallingOrderRepository
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import (
    Cut,
    Reject,
    Say,
    ScriptedModel,
    SentToolResult,
    Stall,
)


def describe_order_assistant() -> None:
    class BuildWorker(Protocol):
        def __call__(
            self, scripted_model: ScriptedModel, order_repository: OrderRepository
        ) -> AbstractAsyncContextManager[None]: ...

    class SendMessage(Protocol):
        async def __call__(self, scripted_model: ScriptedModel, text: str) -> None: ...

    class ReadUntilTurnsEnd(Protocol):
        async def __call__(self, count: int, after: str = "0") -> list[tuple[str, StreamEvent]]: ...

    class Show(Protocol):
        def __call__(self, events: list[StreamEvent]) -> ShownResponse: ...

    @pytest.fixture
    def task_queue() -> str:
        return f"order-assistant-{uuid4()}"

    @pytest.fixture
    def conversation_id() -> str:
        return f"conversation-{uuid4()}"

    @pytest.fixture
    def event_stream(redis: Redis) -> RedisEventStream:
        return RedisEventStream(redis)

    @pytest.fixture
    def worker(client: Client, task_queue: str, event_stream: RedisEventStream) -> BuildWorker:
        def build(
            scripted_model: ScriptedModel, order_repository: OrderRepository
        ) -> AbstractAsyncContextManager[None]:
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
                    workflows=[OrderAssistant],
                    activities=[
                        GenerateModelResponse(model_client).execute,
                        CompactMessages(model_client).execute,
                        PublishStreamEvent(event_stream).execute,
                        GetOrder(order_repository).execute,
                        RefundOrder(order_repository).execute,
                    ],
                    activity_slots=dict.fromkeys(TaskQueue, 10),
                    graceful_shutdown_timeout=timedelta(0),
                )
            )

        return build

    @pytest.fixture
    def send(client: Client, task_queue: str, conversation_id: str) -> SendMessage:
        async def send_message(scripted_model: ScriptedModel, text: str) -> None:
            await client.execute_update_with_start_workflow(
                OrderAssistant.send_message,
                text,
                start_workflow_operation=WithStartWorkflowOperation(
                    OrderAssistant.run,
                    ConversationInput(tenant_id="acme"),
                    id=conversation_id,
                    task_queue=task_queue,
                    id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                    memo={"model": scripted_model.model},
                ),
            )

        return send_message

    @pytest.fixture
    def read(event_stream: RedisEventStream, conversation_id: str) -> ReadUntilTurnsEnd:
        async def read_until_turns_end(count: int, after: str = "0") -> list[tuple[str, StreamEvent]]:
            entries: list[tuple[str, StreamEvent]] = []
            async with asyncio.timeout(20):
                async for entry_id, event in event_stream.read(conversation_id, after):
                    entries.append((entry_id, event))
                    is_answer = isinstance(event, ResponseCompleted) and not event.message.tool_calls
                    count -= is_answer or isinstance(event, TurnFailed)
                    if count == 0:
                        break
            return entries

        return read_until_turns_end

    @pytest.fixture
    def show() -> Show:
        def show_events(events: list[StreamEvent]) -> ShownResponse:
            shown_response = ShownResponse()
            for event in events:
                shown_response.apply(event)
            return shown_response

        return show_events

    async def it_publishes_the_answer_while_the_model_writes_it(
        scripted_model_class: type[ScriptedModel],
        worker: BuildWorker,
        send: SendMessage,
        read: ReadUntilTurnsEnd,
        show: Show,
    ) -> None:
        scripted_model = scripted_model_class([[Say(text="Order A1 is paid.")]])

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            await send(scripted_model, "Where is A1?")
            events = [event for _, event in await read(1)]

        assert [type(event) for event in events] == [
            ResponseStarted,
            TextDelta,
            TextDelta,
            TextDelta,
            TextDelta,
            ResponseCompleted,
        ]
        shown_response = show(events)
        assert shown_response.message is not None
        assert shown_response.text == shown_response.message.text == "Order A1 is paid."

    async def it_lets_a_reader_continue_from_the_last_entry_it_saw(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, send: SendMessage, read: ReadUntilTurnsEnd
    ) -> None:
        scripted_model = scripted_model_class([[Say(text="Order A1 is paid.")]])

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            await send(scripted_model, "Where is A1?")
            entries = await read(1)
        last_seen_entry_id = entries[2][0]

        missed_events = [event for _, event in await read(1, after=last_seen_entry_id)]
        assert [type(event) for event in missed_events] == [TextDelta, TextDelta, ResponseCompleted]

    async def it_starts_the_text_over_when_the_model_call_is_retried(
        scripted_model_class: type[ScriptedModel],
        worker: BuildWorker,
        send: SendMessage,
        read: ReadUntilTurnsEnd,
        show: Show,
    ) -> None:
        scripted_model = scripted_model_class([Cut(text="Order A1 was "), [Say(text="Order A1 is paid.")]])

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            await send(scripted_model, "Where is A1?")
            events = [event for _, event in await read(1)]

        response_ids = [event.response_id for event in events if isinstance(event, ResponseStarted)]
        assert [response_id.rpartition("/")[2] for response_id in response_ids] == ["1", "2"]
        assert "".join(event.text for event in events if isinstance(event, TextDelta)).startswith("Order A1 was ")
        assert show(events).text == "Order A1 is paid."

    async def it_gives_the_model_a_message_that_arrives_during_a_turn(
        scripted_model_class: type[ScriptedModel], worker: BuildWorker, send: SendMessage, read: ReadUntilTurnsEnd
    ) -> None:
        scripted_model = scripted_model_class(
            [[use_tool("GetOrder", order_id="A1")], [Say(text="Order A1 is paid. No order B2.")]]
        )
        order_repository = FakeGatedOrderRepository([create_paid_order("A1")])

        async with worker(scripted_model, order_repository):
            await send(scripted_model, "Where is A1?")
            await order_repository.has_started.wait()
            await send(scripted_model, "And B2?")
            order_repository.gate.set()
            await read(1)

        assert len(scripted_model.requests) == 2
        assert scripted_model.sent_user_texts(1) == ["Where is A1?", "And B2?"]
        assert [tool_result.call_id for tool_result in scripted_model.sent_tool_results(1)] == ["call_GetOrder_A1"]

    async def it_ends_with_all_messages_when_the_conversation_is_closed(
        scripted_model_class: type[ScriptedModel],
        worker: BuildWorker,
        send: SendMessage,
        read: ReadUntilTurnsEnd,
        client: Client,
        conversation_id: str,
    ) -> None:
        scripted_model = scripted_model_class([[Say(text="Order A1 is paid.")]])

        async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
            await send(scripted_model, "Where is A1?")
            await read(1)
            handle = client.get_workflow_handle_for(OrderAssistant.run, conversation_id)
            await handle.signal(OrderAssistant.close)
            output = await handle.result()

        assert [message.text for message in output.messages] == ["Where is A1?", "Order A1 is paid."]

    def describe_when_a_turn_starts_above_the_compaction_threshold() -> None:
        async def it_continues_from_a_summary_that_the_reader_does_not_see(
            scripted_model_class: type[ScriptedModel], worker: BuildWorker, send: SendMessage, read: ReadUntilTurnsEnd
        ) -> None:
            scripted_model = scripted_model_class(
                [
                    [Say(text="Order A1 is paid.")],
                    [Say(text="The user asked about A1, which is paid.")],
                    [Say(text="There is no order B2.")],
                ],
                input_tokens=[200_000],
            )

            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                await send(scripted_model, "Where is A1?")
                await read(1)
                await send(scripted_model, "And B2?")
                events = [event for _, event in await read(2)]

            assert scripted_model.sent_user_texts(2) == [
                "Summary of the earlier conversation:\n\nThe user asked about A1, which is paid.",
                "And B2?",
            ]
            assert [event.message.text for event in events if isinstance(event, ResponseCompleted)] == [
                "Order A1 is paid.",
                "There is no order B2.",
            ]

    def describe_when_the_server_suggests_a_new_run() -> None:
        @pytest_asyncio.fixture
        async def client() -> AsyncIterator[Client]:
            temporal_path = shutil.which("temporal")
            if temporal_path is None:
                raise RuntimeError("No temporal binary on the path; run the specs through mise")
            async with await WorkflowEnvironment.start_local(
                data_converter=pydantic_data_converter,
                dev_server_existing_path=temporal_path,
                dev_server_extra_args=["--dynamic-config-value", "limit.historyCount.suggestContinueAsNew=1"],
            ) as environment:
                yield environment.client

        async def it_continues_in_a_new_run_with_the_messages_and_the_model(
            scripted_model_class: type[ScriptedModel],
            worker: BuildWorker,
            send: SendMessage,
            read: ReadUntilTurnsEnd,
            client: Client,
            conversation_id: str,
        ) -> None:
            scripted_model = scripted_model_class(
                [[Say(text="Order A1 is paid.")], [Say(text="There is no order B2.")]]
            )

            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                await send(scripted_model, "Where is A1?")
                await read(1)
                async with asyncio.timeout(10):
                    while True:
                        description = await client.get_workflow_handle(conversation_id).describe()
                        if description.raw_description.workflow_execution_info.first_run_id != description.run_id:
                            break
                        await asyncio.sleep(0.05)
                await send(scripted_model, "And B2?")
                await read(2)

            assert scripted_model.sent_user_texts(1) == ["Where is A1?", "And B2?"]

    def describe_when_a_turn_is_interrupted_during_a_model_call() -> None:
        @pytest.fixture
        def scripted_model(scripted_model_class: type[ScriptedModel]) -> ScriptedModel:
            return scripted_model_class([Stall(text="Let me "), [Say(text="Order A1 is paid.")]])

        class Interrupt(Protocol):
            async def __call__(self) -> None: ...

        @pytest.fixture
        def interrupt_after_the_first_text(
            scripted_model: ScriptedModel,
            send: SendMessage,
            client: Client,
            conversation_id: str,
            event_stream: RedisEventStream,
        ) -> Interrupt:
            async def interrupt() -> None:
                await send(scripted_model, "Tell me everything about A1.")
                async for _, event in event_stream.read(conversation_id):
                    if isinstance(event, TextDelta):
                        break
                await client.get_workflow_handle(conversation_id).signal(OrderAssistant.interrupt)

            return interrupt

        async def it_takes_the_next_message_without_the_unfinished_answer(
            scripted_model: ScriptedModel,
            worker: BuildWorker,
            send: SendMessage,
            read: ReadUntilTurnsEnd,
            interrupt_after_the_first_text: Interrupt,
        ) -> None:
            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                await interrupt_after_the_first_text()
                await send(scripted_model, "Just the status.")
                await read(1)

            assert scripted_model.sent_user_texts(1) == ["Tell me everything about A1.", "Just the status."]
            assert "Let me" not in str(scripted_model.requests[1])

        async def it_shows_only_the_answer_to_the_next_message(
            scripted_model: ScriptedModel,
            worker: BuildWorker,
            send: SendMessage,
            read: ReadUntilTurnsEnd,
            show: Show,
            interrupt_after_the_first_text: Interrupt,
        ) -> None:
            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                await interrupt_after_the_first_text()
                await send(scripted_model, "Just the status.")
                events = [event for _, event in await read(1)]

            assert show(events).text == "Order A1 is paid."

        async def it_stops_the_model_call_within_the_heartbeat_timeout(
            scripted_model: ScriptedModel, worker: BuildWorker, interrupt_after_the_first_text: Interrupt
        ) -> None:
            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                await interrupt_after_the_first_text()

                async with asyncio.timeout(5):
                    await scripted_model.has_stopped_stalling.wait()

    def describe_when_a_turn_is_interrupted_during_a_tool_call() -> None:
        class InterruptedToolResult(Protocol):
            async def __call__(self, scripted_model: ScriptedModel, request: str) -> SentToolResult: ...

        @pytest.fixture
        def order_repository() -> FakeStallingOrderRepository:
            return FakeStallingOrderRepository()

        @pytest.fixture
        def interrupted_tool_result(
            worker: BuildWorker,
            send: SendMessage,
            read: ReadUntilTurnsEnd,
            client: Client,
            conversation_id: str,
            order_repository: FakeStallingOrderRepository,
        ) -> InterruptedToolResult:
            async def interrupt_the_tool_call(scripted_model: ScriptedModel, request: str) -> SentToolResult:
                async with worker(scripted_model, order_repository):
                    await send(scripted_model, request)
                    await order_repository.has_started.wait()
                    await client.get_workflow_handle(conversation_id).signal(OrderAssistant.interrupt)
                    await send(scripted_model, "What happened?")
                    await read(1)
                assert scripted_model.sent_user_texts(1) == [request, "What happened?"]
                (tool_result,) = scripted_model.sent_tool_results(1)
                return tool_result

            return interrupt_the_tool_call

        async def it_tells_the_model_that_the_outcome_of_an_unsafe_tool_is_unknown(
            scripted_model_class: type[ScriptedModel],
            interrupted_tool_result: InterruptedToolResult,
            order_repository: FakeStallingOrderRepository,
        ) -> None:
            scripted_model = scripted_model_class(
                [[use_tool("RefundOrder", order_id="A1")], [Say(text="Please check A1.")]]
            )

            tool_result = await interrupted_tool_result(scripted_model, "Refund A1.")

            assert tool_result == SentToolResult(
                call_id="call_RefundOrder_A1",
                content="The call was interrupted. Whether it took effect is unknown.",
            )
            assert order_repository.refund_count == 1

        async def it_tells_the_model_that_a_repeat_safe_tool_was_interrupted(
            scripted_model_class: type[ScriptedModel], interrupted_tool_result: InterruptedToolResult
        ) -> None:
            scripted_model = scripted_model_class(
                [[use_tool("GetOrder", order_id="A1")], [Say(text="I did not get to look.")]]
            )

            tool_result = await interrupted_tool_result(scripted_model, "Where is A1?")

            assert tool_result == SentToolResult(call_id="call_GetOrder_A1", content="The call was interrupted.")

    def describe_when_a_turn_fails() -> None:
        async def it_tells_the_reader_and_takes_the_next_message(
            scripted_model_class: type[ScriptedModel],
            worker: BuildWorker,
            send: SendMessage,
            read: ReadUntilTurnsEnd,
            show: Show,
        ) -> None:
            scripted_model = scripted_model_class(
                [Reject(message="The prompt is too long"), [Say(text="Order A1 is paid.")]]
            )

            async with worker(scripted_model, FakeOrderRepository([create_paid_order("A1")])):
                await send(scripted_model, "Where is A1?")
                failed_turn = [event for _, event in await read(1)]
                await send(scripted_model, "Try again.")
                both_turns = [event for _, event in await read(2)]

            failure = show(failed_turn).failure
            assert failure is not None
            assert "The prompt is too long" in failure
            assert scripted_model.sent_user_texts(1) == ["Where is A1?", "Try again."]
            assert show(both_turns).text == "Order A1 is paid."
            assert show(both_turns).failure is None
