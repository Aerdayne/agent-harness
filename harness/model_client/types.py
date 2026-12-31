from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field


class Provider(StrEnum):
    ANTHROPIC = "ANTHROPIC"
    OPENAI = "OPENAI"

    @classmethod
    def for_model(cls, model: str) -> Provider:
        if model.startswith("claude-"):
            return cls.ANTHROPIC
        if model.startswith("gpt-"):
            return cls.OPENAI
        raise ValueError(f"No provider for model {model}")


class Role(StrEnum):
    USER = "USER"
    ASSISTANT = "ASSISTANT"


class Text(BaseModel):
    type: Literal["TEXT"] = "TEXT"
    text: str
    provider_data: dict[str, Any] | None = None


class ToolCall(BaseModel):
    type: Literal["TOOL_CALL"] = "TOOL_CALL"
    id: str
    name: str
    arguments: dict[str, Any]
    provider_data: dict[str, Any] | None = None


class ToolResult(BaseModel):
    type: Literal["TOOL_RESULT"] = "TOOL_RESULT"
    tool_call_id: str
    content: str
    is_error: bool = False


class ProviderPart(BaseModel):
    type: Literal["PROVIDER_PART"] = "PROVIDER_PART"
    data: dict[str, Any]


Part = Annotated[Text | ToolCall | ToolResult | ProviderPart, Field(discriminator="type")]


class Message(BaseModel):
    role: Role
    parts: list[Part]

    @property
    def text(self) -> str:
        return "".join(part.text for part in self.parts if isinstance(part, Text))

    @property
    def tool_calls(self) -> list[ToolCall]:
        return [part for part in self.parts if isinstance(part, ToolCall)]

    def without_provider_data(self) -> Message:
        parts: list[Part] = []
        for part in self.parts:
            match part:
                case Text() | ToolCall():
                    parts.append(part.model_copy(update={"provider_data": None}))
                case ToolResult():
                    parts.append(part)
                case ProviderPart():
                    pass
        return Message(role=self.role, parts=parts)


class ToolDefinition(BaseModel):
    name: str
    description: str
    input_schema: dict[str, Any]


class ModelRequest(BaseModel):
    model: str
    system: str
    messages: list[Message]
    tools: list[ToolDefinition]
    max_tokens: int = 16000


class Usage(BaseModel):
    input_tokens: int
    output_tokens: int


class ModelResponse(BaseModel):
    message: Message
    usage: Usage


@dataclass
class CallContext:
    tenant_id: str
    stream_key: str | None = None
    workflow_id: str | None = None
    activity_id: str | None = None
    attempt: int | None = None
    call_id: str | None = None
    delta_listeners: list[Callable[[str], Awaitable[None]]] = field(default_factory=list)

    async def notify_of_delta(self, text: str) -> None:
        for delta_listener in self.delta_listeners:
            await delta_listener(text)
