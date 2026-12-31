import asyncio
import json
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any, ClassVar, override

import httpx2
from pydantic import BaseModel

from harness.model_client.middlewares.model_middleware import ModelMiddleware
from harness.model_client.types import Provider


class Say(BaseModel):
    text: str


class UseTool(BaseModel):
    name: str
    arguments: dict[str, Any]
    call_id: str


class Think(BaseModel):
    pass


class Cut(BaseModel):
    text: str


class Stall(BaseModel):
    text: str


class Reject(BaseModel):
    message: str


Step = Say | UseTool | Think
Reply = list[Step] | Cut | Stall | Reject


class SentToolResult(BaseModel):
    call_id: str
    content: str


class _Body(httpx2.AsyncByteStream):
    _events: list[bytes]
    _reply: Reply
    _filler: bytes
    _has_stopped_stalling: asyncio.Event

    def __init__(self, events: list[bytes], reply: Reply, filler: bytes, has_stopped_stalling: asyncio.Event) -> None:
        self._events = events
        self._reply = reply
        self._filler = filler
        self._has_stopped_stalling = has_stopped_stalling

    @override
    async def __aiter__(self) -> AsyncIterator[bytes]:
        for event in self._events:
            yield event
        if isinstance(self._reply, Cut):
            raise httpx2.ReadError("The connection was cut")
        try:
            while isinstance(self._reply, Stall):
                await asyncio.sleep(0.05)
                yield self._filler
        finally:
            self._has_stopped_stalling.set()


class ScriptedModel(ABC):
    provider: ClassVar[Provider]
    model: ClassVar[str]

    requests: list[dict[str, Any]]
    has_stopped_stalling: asyncio.Event
    outputs: list[list[dict[str, Any]]]
    _replies: Iterator[Reply]
    _input_tokens: Sequence[int]
    _transport: httpx2.MockTransport

    def __init__(self, replies: list[Reply], input_tokens: Sequence[int] = ()) -> None:
        self.requests = []
        self.outputs = []
        self.has_stopped_stalling = asyncio.Event()
        self._replies = iter(replies)
        self._input_tokens = input_tokens
        self._transport = httpx2.MockTransport(self._respond)

    def _respond(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(json.loads(request.content))
        request_index = len(self.requests) - 1
        answered_call_ids = {tool_result.call_id for tool_result in self.sent_tool_results(request_index)}
        unanswered_call_ids = set(self.sent_tool_call_ids(request_index)) - answered_call_ids
        if unanswered_call_ids:
            return self._rejection(f"Tool calls without a result: {sorted(unanswered_call_ids)}")
        uncalled_result_ids = answered_call_ids - set(self.sent_tool_call_ids(request_index))
        if uncalled_result_ids:
            return self._rejection(f"Tool results without a call: {sorted(uncalled_result_ids)}")
        reply = next(self._replies)
        if isinstance(reply, Reject):
            return self._rejection(reply.message)
        if isinstance(reply, Cut | Stall):
            self.outputs.append([])
            events = self._opening_events(reply.text)
        else:
            self.outputs.append([self._output(step) for step in reply])
            events = self._events(self.outputs[-1])
        return httpx2.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=_Body(events, reply, self._text_delta_event("."), self.has_stopped_stalling),
        )

    def _rejection(self, message: str) -> httpx2.Response:
        return httpx2.Response(
            400, json={"type": "error", "error": {"type": "invalid_request_error", "message": message}}
        )

    def _reported_input_tokens(self) -> int:
        request_index = len(self.requests) - 1
        return self._input_tokens[request_index] if request_index < len(self._input_tokens) else 10

    def _server_sent_event(self, event: dict[str, Any]) -> bytes:
        return f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()

    @abstractmethod
    def execution_middleware(self) -> ModelMiddleware: ...

    @abstractmethod
    def sent_tool_results(self, request_index: int) -> list[SentToolResult]: ...

    @abstractmethod
    def sent_tool_call_ids(self, request_index: int) -> list[str]: ...

    @abstractmethod
    def sent_user_texts(self, request_index: int) -> list[str]: ...

    @abstractmethod
    def replayed_output(self, request_index: int) -> list[dict[str, Any]]: ...

    @abstractmethod
    def sent_history(self, request_index: int) -> list[dict[str, Any]]: ...

    @abstractmethod
    def sent_reasoning(self, request_index: int) -> list[dict[str, Any]]: ...

    @abstractmethod
    def _output(self, step: Step) -> dict[str, Any]: ...

    @abstractmethod
    def _events(self, output: list[dict[str, Any]]) -> list[bytes]: ...

    @abstractmethod
    def _opening_events(self, text: str) -> list[bytes]: ...

    @abstractmethod
    def _text_delta_event(self, text: str) -> bytes: ...
