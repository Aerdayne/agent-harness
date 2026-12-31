import json
from datetime import timedelta
from typing import Literal, cast

import openai
from openai.types.responses import FunctionToolParam, ResponseInputItemParam, ResponseOutputItem

from harness.model_client.errors import ModelRequestRejectedError, ModelStoppedEarlyError, RateLimitedError
from harness.model_client.middlewares.model_middleware import NextChain
from harness.model_client.types import (
    CallContext,
    Message,
    ModelRequest,
    ModelResponse,
    Part,
    ProviderPart,
    Role,
    Text,
    ToolCall,
    ToolDefinition,
    ToolResult,
    Usage,
)


class OpenAIExecutionMiddleware:
    _openai_client: openai.AsyncOpenAI

    def __init__(self, openai_client: openai.AsyncOpenAI) -> None:
        self._openai_client = openai_client

    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse:
        response = None
        try:
            events = await self._openai_client.responses.create(
                model=request.model,
                max_output_tokens=request.max_tokens,
                instructions=request.system,
                tools=[self._tool_param(tool) for tool in request.tools],
                input=[self._input_item(message, part) for message in request.messages for part in message.parts],
                store=False,
                stream=True,
            )
            async for event in events:
                match event.type:
                    case "response.output_text.delta":
                        await context.notify_of_delta(event.delta)
                    case "response.completed" | "response.incomplete" | "response.failed":
                        response = event.response
                    case _:
                        pass
        except (
            openai.BadRequestError,
            openai.AuthenticationError,
            openai.PermissionDeniedError,
            openai.NotFoundError,
        ) as error:
            raise ModelRequestRejectedError(error.message) from error
        except openai.RateLimitError as error:
            retry_after = error.response.headers.get("retry-after")
            if retry_after is None:
                raise
            raise RateLimitedError(error.message, timedelta(seconds=float(retry_after))) from error
        if response is None:
            raise RuntimeError("The stream ended without a final response")
        if response.status != "completed":
            raise ModelStoppedEarlyError(f"Model stopped with {response.status}")
        if response.usage is None:
            raise RuntimeError("Completed response without usage")
        return ModelResponse(
            message=Message(role=Role.ASSISTANT, parts=[self._part(item) for item in response.output]),
            usage=Usage(input_tokens=response.usage.input_tokens, output_tokens=response.usage.output_tokens),
        )

    def _tool_param(self, tool: ToolDefinition) -> FunctionToolParam:
        return {
            "type": "function",
            "name": tool.name,
            "description": tool.description,
            "parameters": tool.input_schema,
            "strict": False,
        }

    def _input_item(self, message: Message, part: Part) -> ResponseInputItemParam:
        match part:
            case Text(provider_data=dict() as data) | ToolCall(provider_data=dict() as data) | ProviderPart(data=data):
                return cast(ResponseInputItemParam, cast(object, data))
            case Text():
                return {"role": self._role(message.role), "content": part.text}
            case ToolCall():
                return {
                    "type": "function_call",
                    "call_id": part.id,
                    "name": part.name,
                    "arguments": json.dumps(part.arguments),
                }
            case ToolResult():
                return {"type": "function_call_output", "call_id": part.tool_call_id, "output": part.content}

    def _role(self, role: Role) -> Literal["user", "assistant"]:
        match role:
            case Role.USER:
                return "user"
            case Role.ASSISTANT:
                return "assistant"

    def _part(self, item: ResponseOutputItem) -> Part:
        provider_data = item.model_dump(mode="json", exclude_unset=True)
        match item.type:
            case "message":
                if any(content.type == "refusal" for content in item.content):
                    raise ModelStoppedEarlyError("Model refused")
                text = "".join(content.text for content in item.content if content.type == "output_text")
                return Text(text=text, provider_data=provider_data)
            case "function_call":
                return ToolCall(
                    id=item.call_id,
                    name=item.name,
                    arguments=json.loads(item.arguments),
                    provider_data=provider_data,
                )
            case _:
                return ProviderPart(data=provider_data)
