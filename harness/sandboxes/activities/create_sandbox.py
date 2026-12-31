from typing import ClassVar, override

from harness.sandboxes.sandboxes import Sandboxes
from harness.sandboxes.types import SandboxReference
from harness.temporal.base_activity import BaseActivity
from harness.temporal.task_queues import TaskQueue


class CreateSandbox(BaseActivity[SandboxReference, SandboxReference]):
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _sandboxes: Sandboxes

    def __init__(self, sandboxes: Sandboxes) -> None:
        self._sandboxes = sandboxes

    @override
    async def execute(self, input: SandboxReference) -> SandboxReference:
        await self._sandboxes.create(input.sandbox_id)
        return input
