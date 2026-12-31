from collections.abc import Mapping, Sequence
from typing import ClassVar, override

from pydantic import BaseModel

from harness.maintenance.maintenance_task import MaintenanceTask
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class ProcessBatchInput(BaseInput):
    task: str
    cursor: str | None


class ProcessBatchOutput(BaseModel):
    cursor: str | None
    processed: int


class ProcessBatch(BaseActivity[ProcessBatchInput, ProcessBatchOutput]):
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_15_MINUTES

    _maintenance_tasks: Mapping[str, MaintenanceTask]

    def __init__(self, maintenance_tasks: Sequence[MaintenanceTask]) -> None:
        self._maintenance_tasks = {type(task).__name__: task for task in maintenance_tasks}

    @override
    async def execute(self, input: ProcessBatchInput) -> ProcessBatchOutput:
        maintenance_task = self._maintenance_tasks[input.task]
        keys = await maintenance_task.collection(after=input.cursor, limit=maintenance_task.batch_size)
        if not keys:
            return ProcessBatchOutput(cursor=None, processed=0)
        await maintenance_task.process(keys)
        return ProcessBatchOutput(cursor=keys[-1], processed=len(keys))
