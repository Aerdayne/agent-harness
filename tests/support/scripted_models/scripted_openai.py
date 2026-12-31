import json
import re
from typing import Any, ClassVar, override

from openai import AsyncOpenAI, DefaultAsyncHttpxClient

from harness.model_client.middlewares.model_middleware import ModelMiddleware
from harness.model_client.middlewares.openai.openai_execution_middleware import OpenAIExecutionMiddleware
from harness.model_client.types import Provider
from tests.support.scripted_models.scripted_model import Say, ScriptedModel, SentToolResult, Step, Think, UseTool


class ScriptedOpenAI(ScriptedModel):
    provider: ClassVar[Provider] = Provider.OPENAI
    model: ClassVar[str] = "gpt-6.3-astra"

    @override
    def execution_middleware(self) -> ModelMiddleware:
        return OpenAIExecutionMiddleware(
            AsyncOpenAI(
                api_key="none",
                max_retries=0,
                http_client=DefaultAsyncHttpxClient(transport=self._transport),
            )
        )

    @override
    def sent_tool_results(self, request_index: int) -> list[SentToolResult]:
        return [
            SentToolResult(call_id=item["call_id"], content=item["output"])
            for item in self.requests[request_index]["input"]
            if item.get("type") == "function_call_output"
        ]

    @override
    def sent_tool_call_ids(self, request_index: int) -> list[str]:
        return [
            item["call_id"] for item in self.requests[request_index]["input"] if item.get("type") == "function_call"
        ]

    @override
    def sent_user_texts(self, request_index: int) -> list[str]:
        return [item["content"] for item in self.requests[request_index]["input"] if item.get("role") == "user"]

    @override
    def replayed_output(self, request_index: int) -> list[dict[str, Any]]:
        return [
            item
            for item in self.requests[request_index]["input"]
            if item.get("type") in ("reasoning", "message", "function_call")
        ]

    @override
    def sent_history(self, request_index: int) -> list[dict[str, Any]]:
        return self.requests[request_index]["input"]

    @override
    def sent_reasoning(self, request_index: int) -> list[dict[str, Any]]:
        return [item for item in self.requests[request_index]["input"] if item.get("type") == "reasoning"]

    @override
    def _output(self, step: Step) -> dict[str, Any]:
        item_number = sum(len(output) for output in self.outputs)
        match step:
            case Say():
                return {
                    "id": f"msg_{item_number}",
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "phase": "commentary",
                    "content": [{"type": "output_text", "text": step.text, "annotations": []}],
                }
            case UseTool():
                return {
                    "id": f"fc_{item_number}",
                    "type": "function_call",
                    "call_id": step.call_id,
                    "name": step.name,
                    "arguments": json.dumps(step.arguments),
                    "status": "completed",
                }
            case Think():
                return {"id": f"rs_{item_number}", "type": "reasoning", "summary": [], "encrypted_content": "encrypted"}

    @override
    def _events(self, output: list[dict[str, Any]]) -> list[bytes]:
        events = [
            self._text_delta_event(text)
            for item in output
            if item["type"] == "message"
            for text in re.findall(r"\S+\s*", item["content"][0]["text"])
        ]
        events.append(
            self._server_sent_event(
                {
                    "type": "response.completed",
                    "sequence_number": len(events),
                    "response": {
                        "id": f"resp_{len(self.requests)}",
                        "object": "response",
                        "created_at": 0,
                        "model": self.model,
                        "status": "completed",
                        "output": output,
                        "parallel_tool_calls": True,
                        "tool_choice": "auto",
                        "tools": [],
                        "usage": {
                            "input_tokens": self._reported_input_tokens(),
                            "input_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 0},
                            "output_tokens": 5,
                            "output_tokens_details": {"reasoning_tokens": 0},
                            "total_tokens": self._reported_input_tokens() + 5,
                        },
                    },
                }
            )
        )
        return events

    @override
    def _opening_events(self, text: str) -> list[bytes]:
        return [self._text_delta_event(text)]

    @override
    def _text_delta_event(self, text: str) -> bytes:
        return self._server_sent_event(
            {
                "type": "response.output_text.delta",
                "sequence_number": 0,
                "item_id": "msg_0",
                "output_index": 0,
                "content_index": 0,
                "delta": text,
                "logprobs": [],
            }
        )
