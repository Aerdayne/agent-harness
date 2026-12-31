import json
import re
from typing import Any, ClassVar, override

from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient

from harness.model_client.middlewares.anthropic.anthropic_execution_middleware import AnthropicExecutionMiddleware
from harness.model_client.middlewares.model_middleware import ModelMiddleware
from harness.model_client.types import Provider
from tests.support.scripted_models.scripted_model import Say, ScriptedModel, SentToolResult, Step, Think, UseTool


class ScriptedAnthropic(ScriptedModel):
    provider: ClassVar[Provider] = Provider.ANTHROPIC
    model: ClassVar[str] = "claude-opus-5-6"

    @override
    def execution_middleware(self) -> ModelMiddleware:
        return AnthropicExecutionMiddleware(
            AsyncAnthropic(
                api_key="none",
                max_retries=0,
                http_client=DefaultAsyncHttpxClient(transport=self._transport),
            )
        )

    @override
    def sent_tool_results(self, request_index: int) -> list[SentToolResult]:
        return [
            SentToolResult(call_id=block["tool_use_id"], content=block["content"])
            for message in self.requests[request_index]["messages"]
            for block in message["content"]
            if block["type"] == "tool_result"
        ]

    @override
    def sent_tool_call_ids(self, request_index: int) -> list[str]:
        return [
            block["id"]
            for message in self.requests[request_index]["messages"]
            for block in message["content"]
            if block["type"] == "tool_use"
        ]

    @override
    def sent_user_texts(self, request_index: int) -> list[str]:
        return [
            block["text"]
            for message in self.requests[request_index]["messages"]
            if message["role"] == "user"
            for block in message["content"]
            if block["type"] == "text"
        ]

    @override
    def replayed_output(self, request_index: int) -> list[dict[str, Any]]:
        return self.requests[request_index]["messages"][-2]["content"]

    @override
    def sent_history(self, request_index: int) -> list[dict[str, Any]]:
        return self.requests[request_index]["messages"]

    @override
    def sent_reasoning(self, request_index: int) -> list[dict[str, Any]]:
        return [
            block
            for message in self.requests[request_index]["messages"]
            for block in message["content"]
            if block["type"] == "thinking"
        ]

    @override
    def _output(self, step: Step) -> dict[str, Any]:
        match step:
            case Say():
                return {"type": "text", "text": step.text}
            case UseTool():
                return {"type": "tool_use", "id": step.call_id, "name": step.name, "input": step.arguments}
            case Think():
                return {"type": "thinking", "thinking": "", "signature": "signed"}

    @override
    def _events(self, output: list[dict[str, Any]]) -> list[bytes]:
        is_tool_use = any(block["type"] == "tool_use" for block in output)
        events = [self._message_start()]
        for index, block in enumerate(output):
            events.append(self._block_start(index, block))
            events.extend(self._block_delta(index, delta) for delta in self._deltas(block))
            events.append(self._server_sent_event({"type": "content_block_stop", "index": index}))
        events.append(
            self._server_sent_event(
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "tool_use" if is_tool_use else "end_turn", "stop_sequence": None},
                    "usage": {"output_tokens": 5},
                }
            )
        )
        events.append(self._server_sent_event({"type": "message_stop"}))
        return events

    @override
    def _opening_events(self, text: str) -> list[bytes]:
        return [self._message_start(), self._block_start(0, {"type": "text"}), self._text_delta_event(text)]

    @override
    def _text_delta_event(self, text: str) -> bytes:
        return self._block_delta(0, {"type": "text_delta", "text": text})

    def _message_start(self) -> bytes:
        return self._server_sent_event(
            {
                "type": "message_start",
                "message": {
                    "id": f"msg_{len(self.requests)}",
                    "type": "message",
                    "role": "assistant",
                    "model": self.model,
                    "content": [],
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {"input_tokens": self._reported_input_tokens(), "output_tokens": 0},
                },
            }
        )

    def _block_start(self, index: int, block: dict[str, Any]) -> bytes:
        match block["type"]:
            case "text":
                content_block: dict[str, Any] = {"type": "text", "text": ""}
            case "tool_use":
                content_block = {**block, "input": {}}
            case "thinking":
                content_block = {"type": "thinking", "thinking": "", "signature": ""}
            case _:
                raise ValueError(f"Unknown block type {block['type']}")
        return self._server_sent_event({"type": "content_block_start", "index": index, "content_block": content_block})

    def _block_delta(self, index: int, delta: dict[str, Any]) -> bytes:
        return self._server_sent_event({"type": "content_block_delta", "index": index, "delta": delta})

    def _deltas(self, block: dict[str, Any]) -> list[dict[str, Any]]:
        match block["type"]:
            case "text":
                return [{"type": "text_delta", "text": text} for text in re.findall(r"\S+\s*", block["text"])]
            case "tool_use":
                return [{"type": "input_json_delta", "partial_json": json.dumps(block["input"])}]
            case "thinking":
                return [{"type": "signature_delta", "signature": block["signature"]}]
            case _:
                raise ValueError(f"Unknown block type {block['type']}")
