from datetime import timedelta
from typing import override

from temporalio import workflow

from harness.maintenance.activities.process_batch import ProcessBatch, ProcessBatchInput
from harness.temporal.base_input import BaseInput
from harness.temporal.base_workflow import BaseWorkflow


class MaintenanceProgress(BaseInput):
    task: str
    cursor: str | None = None
    processed: int = 0
    pause_between_batches: timedelta = timedelta(0)
    is_paused: bool = False


class RunMaintenanceTask(BaseWorkflow[MaintenanceProgress, MaintenanceProgress]):
    _progress: MaintenanceProgress

    @workflow.init
    def __init__(self, input: MaintenanceProgress) -> None:
        self._progress = input

    @workflow.signal
    def pause(self) -> None:
        self._progress.is_paused = True

    @workflow.signal
    def resume(self) -> None:
        self._progress.is_paused = False

    @workflow.query
    def progress(self) -> MaintenanceProgress:
        return self._progress

    @override
    async def run(self, input: MaintenanceProgress) -> MaintenanceProgress:
        progress = self._progress
        while True:
            await workflow.wait_condition(lambda: not progress.is_paused)
            batch = await self.execute_activity(
                ProcessBatch, ProcessBatchInput(task=progress.task, cursor=progress.cursor)
            )
            progress.processed += batch.processed
            if batch.cursor is None:
                return progress
            progress.cursor = batch.cursor
            if workflow.info().is_continue_as_new_suggested():
                workflow.continue_as_new(progress)
            await workflow.sleep(progress.pause_between_batches)
