from datetime import timedelta
from typing import Literal, cast

import anthropic
from anthropic.types import ContentBlock, ContentBlockParam, MessageParam, ToolParam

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


class AnthropicExecutionMiddleware:
    _anthropic_client: anthropic.AsyncAnthropic

    def __init__(self, anthropic_client: anthropic.AsyncAnthropic) -> None:
        self._anthropic_client = anthropic_client

    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse:
        try:
            async with self._anthropic_client.messages.stream(
                model=request.model,
                max_tokens=request.max_tokens,
                system=request.system,
                tools=[self._tool_param(tool) for tool in request.tools],
                messages=[self._message_param(message) for message in request.messages],
            ) as stream:
                async for text in stream.text_stream:
                    await context.notify_of_delta(text)
                message = await stream.get_final_message()
        except (
            anthropic.BadRequestError,
            anthropic.AuthenticationError,
            anthropic.PermissionDeniedError,
            anthropic.NotFoundError,
        ) as error:
            raise ModelRequestRejectedError(error.message) from error
        except anthropic.RateLimitError as error:
            retry_after = error.response.headers.get("retry-after")
            if retry_after is None:
                raise
            raise RateLimitedError(error.message, timedelta(seconds=float(retry_after))) from error
        if message.stop_reason not in ("end_turn", "tool_use"):
            raise ModelStoppedEarlyError(f"Model stopped with {message.stop_reason}")
        return ModelResponse(
            message=Message(role=Role.ASSISTANT, parts=[self._part(block) for block in message.content]),
            usage=Usage(input_tokens=message.usage.input_tokens, output_tokens=message.usage.output_tokens),
        )

    def _tool_param(self, tool: ToolDefinition) -> ToolParam:
        return {"name": tool.name, "description": tool.description, "input_schema": tool.input_schema}

    def _message_param(self, message: Message) -> MessageParam:
        return {"role": self._role(message.role), "content": [self._block_param(part) for part in message.parts]}

    def _role(self, role: Role) -> Literal["user", "assistant"]:
        match role:
            case Role.USER:
                return "user"
            case Role.ASSISTANT:
                return "assistant"

    def _block_param(self, part: Part) -> ContentBlockParam:
        match part:
            case Text():
                return {"type": "text", "text": part.text}
            case ToolCall():
                return {"type": "tool_use", "id": part.id, "name": part.name, "input": part.arguments}
            case ToolResult():
                return {
                    "type": "tool_result",
                    "tool_use_id": part.tool_call_id,
                    "content": part.content,
                    "is_error": part.is_error,
                }
            case ProviderPart():
                return cast(ContentBlockParam, cast(object, part.data))

    def _part(self, block: ContentBlock) -> Part:
        match block.type:
            case "text":
                return Text(text=block.text)
            case "tool_use":
                return ToolCall(id=block.id, name=block.name, arguments=block.input)
            case _:
                return ProviderPart(data=block.model_dump(mode="json", exclude_unset=True))
