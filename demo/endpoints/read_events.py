from collections.abc import AsyncIterator

from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from harness.event_streams.event_stream import EventStream


class ReadEvents:
    _event_stream: EventStream

    def __init__(self, event_stream: EventStream) -> None:
        self._event_stream = event_stream

    async def handle(self, request: Request) -> Response:
        return StreamingResponse(
            self._server_sent_events(request.path_params["conversation_id"], request.headers.get("last-event-id", "0")),
            media_type="text/event-stream",
        )

    async def _server_sent_events(self, conversation_id: str, after: str) -> AsyncIterator[str]:
        async for entry_id, event in self._event_stream.read(conversation_id, after):
            yield f"id: {entry_id}\nevent: {event.type}\ndata: {event.model_dump_json()}\n\n"
