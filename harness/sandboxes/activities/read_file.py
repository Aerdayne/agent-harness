from typing import ClassVar, override

from pydantic import BaseModel

from harness.agents.tool_activity import ToolActivity
from harness.sandboxes.sandboxes import Sandboxes
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class ReadFileInput(BaseInput):
    sandbox_id: str
    path: str


class ReadFileOutput(BaseModel):
    content: str


class ReadFile(ToolActivity[ReadFileInput, ReadFileOutput]):
    description: ClassVar[str] = "Read a text file."
    is_repeat_safe: ClassVar[bool] = True
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _sandboxes: Sandboxes

    def __init__(self, sandboxes: Sandboxes) -> None:
        self._sandboxes = sandboxes

    @override
    async def execute(self, input: ReadFileInput) -> ReadFileOutput:
        return ReadFileOutput(content=await self._sandboxes.read_file(input.sandbox_id, input.path))
