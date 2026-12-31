import asyncio
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any, Final

from pydantic import BaseModel, ValidationError
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

from harness.agents.activities.compact_messages import CompactMessages, CompactMessagesInput
from harness.agents.activities.generate_model_response import GenerateModelResponse, GenerateModelResponseInput
from harness.agents.tool_activity import ToolActivity
from harness.event_streams.activities.publish_stream_event import PublishStreamEvent, PublishStreamEventInput
from harness.event_streams.events import StreamEvent
from harness.model_client.types import Message, ModelRequest, Role, Text, ToolCall, ToolResult
from harness.temporal.base_workflow import BaseWorkflow

type Tool = type[ToolActivity[Any, Any]]
type Tools = Mapping[str, Tool]
type ToolOutcome = tuple[ToolResult, BaseModel | None]


class _RetryPolicies:
    MODEL: Final = RetryPolicy(maximum_attempts=5)
    REPEAT_SAFE_TOOL: Final = RetryPolicy(maximum_attempts=3)
    SINGLE_ATTEMPT_TOOL: Final = RetryPolicy(maximum_attempts=1)


class _Compaction:
    KEPT_SHARE: Final = 0.1
    SUMMARY_PREFIX: Final = "Summary of the earlier conversation:\n\n"


class AgentLoop:
    _workflow: BaseWorkflow[Any, Any]
    _model: str
    _system: str
    _tools: Tools
    _tenant_id: str
    _stream_key: str | None
    _tool_context: Mapping[str, Any]
    _max_steps: int
    _compaction_threshold: int
    _input_tokens: int

    def __init__(
        self,
        workflow: BaseWorkflow[Any, Any],
        model: str,
        system: str,
        tools: Sequence[Tool],
        tenant_id: str,
        stream_key: str | None = None,
        tool_context: Mapping[str, Any] | None = None,
        max_steps: int = 50,
        compaction_threshold: int = 150_000,
    ) -> None:
        self._workflow = workflow
        self._model = model
        self._system = system
        self._tools = {tool.__name__: tool for tool in tools}
        self._tenant_id = tenant_id
        self._stream_key = stream_key
        self._tool_context = tool_context or {}
        self._max_steps = max_steps
        self._compaction_threshold = compaction_threshold
        self._input_tokens = 0

    async def run(self, messages: list[Message], inbox: list[Message] | None = None) -> Message:
        for _ in range(self._max_steps):
            if inbox:
                messages.extend(inbox)
                inbox.clear()
            message, _ = await self._step(messages, self._tools)
            if not message.tool_calls and not inbox:
                return message
        raise self._out_of_steps()

    async def run_until[TOutput: BaseModel](
        self, finish: type[ToolActivity[Any, TOutput]], messages: list[Message]
    ) -> TOutput:
        tools = {**self._tools, finish.__name__: finish}
        for _ in range(self._max_steps):
            message, tool_outputs = await self._step(messages, tools)
            for tool_output in tool_outputs:
                if isinstance(tool_output, finish.output_type()):
                    return tool_output
            if not message.tool_calls:
                messages.append(Message(role=Role.USER, parts=[Text(text=f"Call {finish.__name__} to finish.")]))
        raise self._out_of_steps()

    async def publish(self, event: StreamEvent) -> None:
        if self._stream_key is None:
            return
        await self._workflow.execute_activity(
            PublishStreamEvent,
            PublishStreamEventInput(stream_key=self._stream_key, event=event),
            start_to_close_timeout=timedelta(seconds=10),
        )

    async def _step(self, messages: list[Message], tools: Tools) -> tuple[Message, list[BaseModel]]:
        if self._input_tokens > self._compaction_threshold:
            await self._compact(messages, tools)
        output = await self._workflow.execute_activity(
            GenerateModelResponse,
            GenerateModelResponseInput(
                request=self._request(messages, tools),
                tenant_id=self._tenant_id,
                stream_key=self._stream_key,
            ),
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=timedelta(seconds=5),
            retry_policy=_RetryPolicies.MODEL,
        )
        self._input_tokens = output.response.usage.input_tokens
        message = output.response.message
        tool_runs = [asyncio.create_task(self._run_tool(tools, tool_call)) for tool_call in message.tool_calls]
        try:
            outcomes = await asyncio.gather(*tool_runs)
        except asyncio.CancelledError:
            self._record(messages, message, await asyncio.gather(*tool_runs))
            raise
        self._record(messages, message, outcomes)
        return message, [tool_output for _, tool_output in outcomes if tool_output is not None]

    def _record(self, messages: list[Message], message: Message, outcomes: Sequence[ToolOutcome]) -> None:
        messages.append(message)
        if outcomes:
            messages.append(Message(role=Role.USER, parts=[tool_result for tool_result, _ in outcomes]))

    def _request(self, messages: list[Message], tools: Tools) -> ModelRequest:
        return ModelRequest(
            model=self._model,
            system=self._system,
            messages=messages,
            tools=[tool.definition(hidden_fields=self._tool_context.keys()) for tool in tools.values()],
        )

    async def _compact(self, messages: list[Message], tools: Tools) -> None:
        kept_count = max(1, int(len(messages) * _Compaction.KEPT_SHARE))
        while kept_count < len(messages) and any(isinstance(part, ToolResult) for part in messages[-kept_count].parts):
            kept_count += 1
        if kept_count >= len(messages):
            return
        output = await self._workflow.execute_activity(
            CompactMessages,
            CompactMessagesInput(request=self._request(messages[:-kept_count], tools), tenant_id=self._tenant_id),
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=timedelta(seconds=5),
            retry_policy=_RetryPolicies.MODEL,
        )
        messages[:] = [
            Message(role=Role.USER, parts=[Text(text=_Compaction.SUMMARY_PREFIX + output.summary)]),
            *(message.without_provider_data() for message in messages[-kept_count:]),
        ]
        self._input_tokens = 0

    async def _run_tool(self, tools: Tools, tool_call: ToolCall) -> ToolOutcome:
        tool = tools.get(tool_call.name)
        if tool is None:
            return self._failure(tool_call, f"Unknown tool {tool_call.name}")
        input_type = tool.input_type()
        context = {field: value for field, value in self._tool_context.items() if field in input_type.model_fields}
        try:
            tool_input = input_type.model_validate({**tool_call.arguments, **context})
        except ValidationError as error:
            return self._failure(tool_call, str(error))
        try:
            tool_output = await self._workflow.execute_activity(
                tool,
                tool_input,
                retry_policy=_RetryPolicies.REPEAT_SAFE_TOOL
                if tool.is_repeat_safe
                else _RetryPolicies.SINGLE_ATTEMPT_TOOL,
            )
        except ActivityError as error:
            if is_cancelled_exception(error):
                return self._failure(tool_call, self._interruption(tool))
            if isinstance(error.cause, ApplicationError) and error.cause.non_retryable:
                return self._failure(tool_call, error.cause.message)
            return self._failure(tool_call, "The call did not finish. Whether it took effect is unknown.")
        return ToolResult(tool_call_id=tool_call.id, content=tool_output.model_dump_json()), tool_output

    def _interruption(self, tool: Tool) -> str:
        if tool.is_repeat_safe:
            return "The call was interrupted."
        return "The call was interrupted. Whether it took effect is unknown."

    def _failure(self, tool_call: ToolCall, content: str) -> tuple[ToolResult, None]:
        return ToolResult(tool_call_id=tool_call.id, content=content, is_error=True), None

    def _out_of_steps(self) -> ApplicationError:
        return ApplicationError(f"No end after {self._max_steps} steps", type="MaxStepsExceeded", non_retryable=True)
