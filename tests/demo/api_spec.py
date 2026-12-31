import asyncio
import os
import signal
import socket
import sys
import time
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import timedelta
from pathlib import Path
from typing import Protocol
from uuid import uuid4

import httpx2
import pytest
import uvicorn
from redis.asyncio import Redis
from temporalio.client import Client
from temporalio.service import RPCError

from demo.api import build_api
from demo.worker import build_workers
from harness.event_streams.events import (
    ResponseCompleted,
    ResponseStarted,
    StreamEvent,
    TextDelta,
    TurnFailed,
    stream_event_adapter,
)
from harness.event_streams.redis_event_stream import RedisEventStream
from harness.model_client.rate_limiters.redis_rate_limiter import RedisRateLimiter
from harness.temporal.task_queues import TaskQueue
from tests.factories.orders import create_paid_order
from tests.factories.replies import use_tool
from tests.support.fake_order_repository import FakeOrderRepository
from tests.support.fake_refund_review_repository import FakeRefundReviewRepository
from tests.support.fake_sandboxes import FakeSandboxes
from tests.support.recording_event_stream import RecordingEventStream
from tests.support.recording_usage_recorder import RecordingUsageRecorder
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_anthropic import ScriptedAnthropic
from tests.support.scripted_models.scripted_model import Say, ScriptedModel, Stall


def describe_api() -> None:
    class Serve(Protocol):
        def __call__(self, scripted_model: ScriptedModel) -> AbstractAsyncContextManager[httpx2.AsyncClient]: ...

    class ReadUntilTurnEnds(Protocol):
        async def __call__(
            self, http_client: httpx2.AsyncClient, path: str, last_event_id: str | None = None
        ) -> list[tuple[str, StreamEvent]]: ...

    @pytest.fixture
    def conversation_id() -> str:
        return f"conversation-{uuid4()}"

    @pytest.fixture
    def tenant_id() -> str:
        return f"tenant-{uuid4()}"

    @pytest.fixture
    def event_stream(redis: Redis) -> RecordingEventStream:
        return RecordingEventStream(RedisEventStream(redis))

    @pytest.fixture
    def serve(client: Client, redis: Redis, event_stream: RecordingEventStream, tmp_path: Path) -> Serve:
        @asynccontextmanager
        async def serve_api_with_workers(scripted_model: ScriptedModel) -> AsyncGenerator[httpx2.AsyncClient]:
            task_queue = f"api-{uuid4()}"
            workers = build_workers(
                client,
                workflow_task_queue=task_queue,
                activity_slots=dict.fromkeys(TaskQueue, 10),
                execution_middlewares={scripted_model.provider: scripted_model.execution_middleware()},
                rate_limiter=RedisRateLimiter(redis, limit=100, period=timedelta(minutes=1)),
                usage_recorder=RecordingUsageRecorder(),
                event_stream=event_stream,
                sandboxes=FakeSandboxes(tmp_path),
                order_repository=FakeOrderRepository([create_paid_order("A1")]),
                refund_review_repository=FakeRefundReviewRepository(),
            )
            server = uvicorn.Server(
                uvicorn.Config(
                    build_api(client, task_queue=task_queue, model=scripted_model.model, event_stream=event_stream),
                    host="127.0.0.1",
                    port=0,
                    log_level="warning",
                )
            )
            async with running_workers(workers):
                serving = asyncio.create_task(server.serve())
                while not server.started:
                    await asyncio.sleep(0.01)
                port = server.servers[0].sockets[0].getsockname()[1]
                try:
                    async with httpx2.AsyncClient(base_url=f"http://127.0.0.1:{port}") as http_client:
                        yield http_client
                finally:
                    server.should_exit = True
                    await serving

        return serve_api_with_workers

    @pytest.fixture
    def read() -> ReadUntilTurnEnds:
        async def read_until_turn_ends(
            http_client: httpx2.AsyncClient, path: str, last_event_id: str | None = None
        ) -> list[tuple[str, StreamEvent]]:
            entries: list[tuple[str, StreamEvent]] = []
            fields: dict[str, str] = {}
            headers = {"Last-Event-ID": last_event_id} if last_event_id else {}
            async with asyncio.timeout(20), http_client.stream("GET", path, headers=headers) as response:
                assert response.status_code == 200
                assert response.headers["content-type"].startswith("text/event-stream")
                async for line in response.aiter_lines():
                    if line:
                        name, _, value = line.partition(": ")
                        fields[name] = value
                        continue
                    event = stream_event_adapter.validate_json(fields["data"])
                    assert fields["event"] == event.type
                    entries.append((fields["id"], event))
                    is_answer = isinstance(event, ResponseCompleted) and not event.message.tool_calls
                    if is_answer or isinstance(event, TurnFailed):
                        break
            return entries

        return read_until_turn_ends

    async def it_starts_a_conversation_and_streams_the_answer(
        scripted_model_class: type[ScriptedModel],
        serve: Serve,
        read: ReadUntilTurnEnds,
        conversation_id: str,
        tenant_id: str,
    ) -> None:
        scripted_model = scripted_model_class([[use_tool("GetOrder", order_id="A1")], [Say(text="Order A1 is paid.")]])

        async with serve(scripted_model) as http_client:
            response = await http_client.post(
                f"/order-assistant/conversations/{conversation_id}/messages",
                json={"tenant_id": tenant_id, "text": "Where is A1?"},
            )
            entries = await read(http_client, f"/order-assistant/conversations/{conversation_id}/events")

        assert response.status_code == 202
        events = [event for _, event in entries]
        assert isinstance(events[0], ResponseStarted)
        assert isinstance(events[-1], ResponseCompleted)
        assert events[-1].message.text == "Order A1 is paid."
        assert [tool_result.call_id for tool_result in scripted_model.sent_tool_results(1)] == ["call_GetOrder_A1"]

    async def it_continues_after_the_last_event_a_reader_saw(
        serve: Serve, read: ReadUntilTurnEnds, conversation_id: str, tenant_id: str
    ) -> None:
        scripted_model = ScriptedAnthropic([[Say(text="Order A1 is paid.")]])
        path = f"/order-assistant/conversations/{conversation_id}"

        async with serve(scripted_model) as http_client:
            await http_client.post(f"{path}/messages", json={"tenant_id": tenant_id, "text": "Where is A1?"})
            entries = await read(http_client, f"{path}/events")
            missed_entries = await read(http_client, f"{path}/events", last_event_id=entries[2][0])

        assert [type(event) for _, event in entries] == [
            ResponseStarted,
            TextDelta,
            TextDelta,
            TextDelta,
            TextDelta,
            ResponseCompleted,
        ]
        assert missed_entries == entries[3:]

    async def it_stops_reading_the_stream_when_the_reader_disconnects(
        serve: Serve, event_stream: RecordingEventStream, conversation_id: str, tenant_id: str
    ) -> None:
        scripted_model = ScriptedAnthropic([[Say(text="Order A1 is paid.")]])
        path = f"/order-assistant/conversations/{conversation_id}"

        async with serve(scripted_model) as http_client:
            await http_client.post(f"{path}/messages", json={"tenant_id": tenant_id, "text": "Where is A1?"})
            async with http_client.stream("GET", f"{path}/events") as response:
                await anext(response.aiter_lines())
                assert event_stream.active_read_count == 1
            async with asyncio.timeout(5):
                while event_stream.active_read_count:
                    await asyncio.sleep(0.05)

    async def it_interrupts_the_running_turn(serve: Serve, conversation_id: str, tenant_id: str) -> None:
        scripted_model = ScriptedAnthropic([Stall(text="Order A1 ")])
        path = f"/order-assistant/conversations/{conversation_id}"

        async with serve(scripted_model) as http_client:
            await http_client.post(f"{path}/messages", json={"tenant_id": tenant_id, "text": "Where is A1?"})
            while not scripted_model.requests:
                await asyncio.sleep(0.05)
            response = await http_client.post(f"{path}/interrupt")
            async with asyncio.timeout(10):
                await scripted_model.has_stopped_stalling.wait()

        assert response.status_code == 202

    async def it_answers_not_found_when_an_unknown_conversation_is_interrupted(
        serve: Serve, conversation_id: str
    ) -> None:
        async with serve(ScriptedAnthropic([])) as http_client:
            response = await http_client.post(f"/order-assistant/conversations/{conversation_id}/interrupt")

        assert response.status_code == 404

    async def it_rejects_a_message_without_a_tenant_and_starts_no_conversation(
        client: Client, serve: Serve, conversation_id: str
    ) -> None:
        async with serve(ScriptedAnthropic([])) as http_client:
            response = await http_client.post(
                f"/order-assistant/conversations/{conversation_id}/messages", json={"text": "Where is A1?"}
            )

        assert response.status_code == 422
        assert "tenant_id" in response.text
        with pytest.raises(RPCError, match="not found"):
            await client.get_workflow_handle(conversation_id).describe()

    async def it_starts_the_workflow_that_the_path_names(
        client: Client, serve: Serve, read: ReadUntilTurnEnds, conversation_id: str, tenant_id: str
    ) -> None:
        scripted_model = ScriptedAnthropic(
            [
                [use_tool("WriteFile", path="sum.py", content="print(19 + 23)")],
                [use_tool("RunCommand", command="python3 sum.py")],
                [Say(text="42")],
            ]
        )
        path = f"/analyst/conversations/{conversation_id}"

        async with serve(scripted_model) as http_client:
            await http_client.post(f"{path}/messages", json={"tenant_id": tenant_id, "text": "What is 19 + 23?"})
            await read(http_client, f"{path}/events")
            description = await client.get_workflow_handle(conversation_id).describe()

        assert description.workflow_type == "Analyst"
        assert "42" in scripted_model.sent_tool_results(2)[-1].content

    def describe_when_started_as_a_process() -> None:
        async def it_serves_a_reader_and_stops_on_a_signal_while_the_reader_is_connected(
            client: Client, redis_port: int, conversation_id: str
        ) -> None:
            with socket.socket() as free_socket:
                free_socket.bind(("127.0.0.1", 0))
                port = free_socket.getsockname()[1]
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "demo.api",
                cwd=Path(__file__).parents[2],
                env={
                    "PATH": os.environ["PATH"],
                    "TEMPORAL_ADDRESS": client.service_client.config.target_host,
                    "WORKFLOW_TASK_QUEUE": "api-process",
                    "REDIS_URL": f"redis://127.0.0.1:{redis_port}",
                    "MODEL": ScriptedAnthropic.model,
                    "API_PORT": str(port),
                },
            )

            try:
                async with asyncio.timeout(30), httpx2.AsyncClient(base_url=f"http://127.0.0.1:{port}") as http_client:
                    while True:
                        try:
                            reader = http_client.stream(
                                "GET", f"/order-assistant/conversations/{conversation_id}/events"
                            )
                            response = await reader.__aenter__()
                            break
                        except httpx2.ConnectError:
                            await asyncio.sleep(0.1)
                    status_code = response.status_code
                    process.send_signal(signal.SIGTERM)
                    signalled_at = time.monotonic()
                    exit_code = await process.wait()
                    stopped_at = time.monotonic()
            finally:
                if process.returncode is None:
                    process.kill()

            assert status_code == 200
            assert exit_code == -signal.SIGTERM
            assert stopped_at - signalled_at < 10
