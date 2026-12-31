from datetime import timedelta
from typing import ClassVar, override

from harness.agents.tool_activity import ToolActivity
from harness.sandboxes.sandboxes import CommandResult, Sandboxes
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class RunCommandInput(BaseInput):
    sandbox_id: str
    command: str


class RunCommand(ToolActivity[RunCommandInput, CommandResult]):
    description: ClassVar[str] = "Run a shell command in the working directory and return its output."
    is_repeat_safe: ClassVar[bool] = False
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _sandboxes: Sandboxes

    def __init__(self, sandboxes: Sandboxes) -> None:
        self._sandboxes = sandboxes

    @override
    async def execute(self, input: RunCommandInput) -> CommandResult:
        return await self._sandboxes.run(input.sandbox_id, input.command, timeout=timedelta(minutes=4))
