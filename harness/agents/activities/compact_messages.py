from typing import ClassVar, Final, override

from pydantic import BaseModel

from harness.agents.errors import NoSummaryError
from harness.model_client.model_client import ModelClient
from harness.model_client.types import CallContext, Message, ModelRequest, Role, Text
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class _Prompts:
    SUMMARY: Final = (
        "Summarize the conversation up to this point for the model that continues it. "
        "Keep names and identifiers, decisions, the results of tool calls and open questions. "
        "Do not call tools. Answer with the summary only."
    )


class CompactMessagesInput(BaseInput):
    request: ModelRequest
    tenant_id: str


class CompactMessagesOutput(BaseModel):
    summary: str


class CompactMessages(BaseActivity[CompactMessagesInput, CompactMessagesOutput]):
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _model_client: ModelClient

    def __init__(self, model_client: ModelClient) -> None:
        self._model_client = model_client

    @override
    async def execute(self, input: CompactMessagesInput) -> CompactMessagesOutput:
        instruction = Message(role=Role.USER, parts=[Text(text=_Prompts.SUMMARY)])
        request = input.request.model_copy(update={"messages": [*input.request.messages, instruction]})
        response = await self._model_client.generate(request, CallContext(tenant_id=input.tenant_id))
        if response.message.tool_calls or not response.message.text:
            raise NoSummaryError("The model gave no summary")
        return CompactMessagesOutput(summary=response.message.text)
