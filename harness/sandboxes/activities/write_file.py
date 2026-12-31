from typing import ClassVar, override

from pydantic import BaseModel

from harness.agents.tool_activity import ToolActivity
from harness.sandboxes.sandboxes import Sandboxes
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class WriteFileInput(BaseInput):
    sandbox_id: str
    path: str
    content: str


class WriteFileOutput(BaseModel):
    path: str


class WriteFile(ToolActivity[WriteFileInput, WriteFileOutput]):
    description: ClassVar[str] = "Write a text file, replacing it if it exists."
    is_repeat_safe: ClassVar[bool] = True
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _sandboxes: Sandboxes

    def __init__(self, sandboxes: Sandboxes) -> None:
        self._sandboxes = sandboxes

    @override
    async def execute(self, input: WriteFileInput) -> WriteFileOutput:
        await self._sandboxes.write_file(input.sandbox_id, input.path, input.content)
        return WriteFileOutput(path=input.path)
