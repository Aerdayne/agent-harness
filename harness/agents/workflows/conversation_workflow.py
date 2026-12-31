import asyncio
from abc import ABC
from datetime import timedelta
from typing import final

from pydantic import BaseModel, Field
from temporalio import workflow
from temporalio.exceptions import ApplicationError, FailureError, is_cancelled_exception

from harness.agents.agent_loop import AgentLoop
from harness.event_streams.events import TurnFailed
from harness.model_client.types import Message, Role, Text
from harness.temporal.base_input import BaseInput
from harness.temporal.base_workflow import BaseWorkflow


class ConversationInput(BaseInput):
    tenant_id: str
    idle_timeout: timedelta = timedelta(minutes=15)
    messages: list[Message] = Field(default_factory=list)
    inbox: list[Message] = Field(default_factory=list)


class ConversationOutput(BaseModel):
    messages: list[Message]


class ConversationWorkflow(BaseWorkflow[ConversationInput, ConversationOutput], ABC):
    _inbox: list[Message]
    _turn: asyncio.Task[Message] | None
    _is_interrupted: bool
    _is_closed: bool

    def __init__(self) -> None:
        self._inbox = []
        self._turn = None
        self._is_interrupted = False
        self._is_closed = False

    @workflow.update
    def send_message(self, text: str) -> None:
        self._inbox.append(Message(role=Role.USER, parts=[Text(text=text)]))

    @send_message.validator
    def _reject_when_closed(self, text: str) -> None:
        if self._is_closed:
            raise ApplicationError("The conversation is closed", type="ConversationClosed")

    @workflow.signal
    def interrupt(self) -> None:
        if self._turn is not None and not self._turn.done():
            self._is_interrupted = True
            self._turn.cancel()

    @workflow.signal
    def close(self) -> None:
        self._is_closed = True

    async def before_turn(self) -> None:
        pass

    async def on_idle(self) -> None:
        pass

    def _has_work(self) -> bool:
        return bool(self._inbox) or self._is_closed

    @final
    async def converse(self, input: ConversationInput, agent_loop: AgentLoop) -> ConversationOutput:
        messages = input.messages
        self._inbox[:0] = input.inbox
        while True:
            try:
                await workflow.wait_condition(self._has_work, timeout=input.idle_timeout)
            except TimeoutError:
                await self.on_idle()
                await workflow.wait_condition(self._has_work)
            if self._is_closed:
                await self.on_idle()
                return ConversationOutput(messages=messages)
            await self.before_turn()
            self._turn = asyncio.create_task(agent_loop.run(messages, self._inbox))
            try:
                await self._turn
            except (asyncio.CancelledError, FailureError) as error:
                if not is_cancelled_exception(error):
                    await agent_loop.publish(TurnFailed(reason=str(error.__cause__ or error)))
                elif not self._is_interrupted:
                    raise
                self._is_interrupted = False
            if workflow.info().is_continue_as_new_suggested():
                await workflow.wait_condition(workflow.all_handlers_finished)
                workflow.continue_as_new(input.model_copy(update={"messages": messages, "inbox": self._inbox}))
