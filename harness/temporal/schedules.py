from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleSpec,
    ScheduleUpdate,
    ScheduleUpdateInput,
)
from temporalio.service import RPCError, RPCStatusCode

from harness.temporal.base_input import BaseInput
from harness.temporal.base_workflow import BaseWorkflow


@dataclass(frozen=True)
class ScheduledWorkflow:
    name: str
    workflow: type[BaseWorkflow[Any, Any]]
    input: BaseInput
    cron: str
    task_queue: str


class Schedules:
    _client: Client
    _prefix: str

    def __init__(self, client: Client, prefix: str) -> None:
        self._client = client
        self._prefix = prefix

    async def reconcile(self, declared: Sequence[ScheduledWorkflow]) -> None:
        for scheduled_workflow in declared:
            try:
                await self._client.get_schedule_handle(self._prefix + scheduled_workflow.name).update(
                    lambda update_input, scheduled_workflow=scheduled_workflow: self._update(
                        update_input, scheduled_workflow
                    )
                )
            except RPCError as error:
                if error.status != RPCStatusCode.NOT_FOUND:
                    raise
                await self._client.create_schedule(
                    self._prefix + scheduled_workflow.name,
                    Schedule(action=self._action(scheduled_workflow), spec=self._spec(scheduled_workflow)),
                )
        declared_ids = {self._prefix + scheduled_workflow.name for scheduled_workflow in declared}
        async for schedule in await self._client.list_schedules():
            if schedule.id.startswith(self._prefix) and schedule.id not in declared_ids:
                await self._client.get_schedule_handle(schedule.id).delete()

    def _update(self, update_input: ScheduleUpdateInput, scheduled_workflow: ScheduledWorkflow) -> ScheduleUpdate:
        schedule = update_input.description.schedule
        schedule.action = self._action(scheduled_workflow)
        schedule.spec = self._spec(scheduled_workflow)
        return ScheduleUpdate(schedule=schedule)

    def _action(self, scheduled_workflow: ScheduledWorkflow) -> ScheduleActionStartWorkflow:
        return ScheduleActionStartWorkflow(
            scheduled_workflow.workflow.run,
            scheduled_workflow.input,
            id=self._prefix + scheduled_workflow.name,
            task_queue=scheduled_workflow.task_queue,
        )

    def _spec(self, scheduled_workflow: ScheduledWorkflow) -> ScheduleSpec:
        return ScheduleSpec(cron_expressions=[scheduled_workflow.cron])
