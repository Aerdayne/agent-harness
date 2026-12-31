import asyncio
import os

import uvicorn
from pydantic import ValidationError
from redis.asyncio import Redis
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Mount, Route
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.service import RPCError, RPCStatusCode

from demo.endpoints.interrupt_conversation import InterruptConversation
from demo.endpoints.read_events import ReadEvents
from demo.endpoints.send_message import SendMessage
from demo.workflows.analyst import Analyst
from demo.workflows.order_assistant import OrderAssistant
from harness.event_streams.event_stream import EventStream
from harness.event_streams.redis_event_stream import RedisEventStream


def build_api(client: Client, task_queue: str, model: str, event_stream: EventStream) -> Starlette:
    async def reject_invalid_input(request: Request, error: Exception) -> Response:
        return PlainTextResponse(str(error), status_code=422)

    async def report_missing_workflow(request: Request, error: Exception) -> Response:
        if not isinstance(error, RPCError) or error.status != RPCStatusCode.NOT_FOUND:
            raise error
        return PlainTextResponse(error.message, status_code=404)

    return Starlette(
        routes=[
            Mount(
                path,
                routes=[
                    Route(
                        "/conversations/{conversation_id}/messages",
                        SendMessage(client, workflow, task_queue, model).handle,
                        methods=["POST"],
                    ),
                    Route("/conversations/{conversation_id}/events", ReadEvents(event_stream).handle),
                    Route(
                        "/conversations/{conversation_id}/interrupt",
                        InterruptConversation(client).handle,
                        methods=["POST"],
                    ),
                ],
            )
            for path, workflow in {"/order-assistant": OrderAssistant, "/analyst": Analyst}.items()
        ],
        exception_handlers={ValidationError: reject_invalid_input, RPCError: report_missing_workflow},
    )


async def main() -> None:
    client = await Client.connect(os.environ["TEMPORAL_ADDRESS"], data_converter=pydantic_data_converter)
    async with Redis.from_url(os.environ["REDIS_URL"]) as redis:
        api = build_api(
            client,
            task_queue=os.environ["WORKFLOW_TASK_QUEUE"],
            model=os.environ["MODEL"],
            event_stream=RedisEventStream(redis),
        )
        await uvicorn.Server(
            uvicorn.Config(api, host="127.0.0.1", port=int(os.environ["API_PORT"]), timeout_graceful_shutdown=5)
        ).serve()


if __name__ == "__main__":
    asyncio.run(main())
