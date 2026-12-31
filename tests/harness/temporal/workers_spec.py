from typing import ClassVar, override

import pytest
from temporalio import activity
from temporalio.client import Client

from harness.maintenance.workflows.run_maintenance_task import RunMaintenanceTask
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers


def describe_workers() -> None:
    class Input(BaseInput):
        pass

    class SendReminder(BaseActivity[Input, None]):
        task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_1_MINUTE

        @override
        async def execute(self, input: Input) -> None:
            pass

    async def it_refuses_an_activity_whose_task_queue_gets_no_worker(client: Client) -> None:
        with pytest.raises(ValueError, match="SendReminder runs on within-1-minute, which has no worker"):
            Workers(
                client,
                workflow_task_queue="workflows",
                workflows=[RunMaintenanceTask],
                activities=[SendReminder().execute],
                activity_slots={TaskQueue.WITHIN_5_SECONDS: 1},
            )

    async def it_accepts_activities_whose_task_queues_all_get_a_worker(client: Client) -> None:
        Workers(
            client,
            workflow_task_queue="workflows",
            workflows=[RunMaintenanceTask],
            activities=[SendReminder().execute],
            activity_slots={TaskQueue.WITHIN_1_MINUTE: 1},
        )

    async def it_refuses_an_activity_that_is_no_base_activity(client: Client) -> None:
        @activity.defn
        async def send_reminder() -> None:
            pass

        with pytest.raises(TypeError, match="send_reminder is not the execute method of a BaseActivity"):
            Workers(
                client,
                workflow_task_queue="workflows",
                workflows=[RunMaintenanceTask],
                activities=[send_reminder],
                activity_slots={TaskQueue.WITHIN_1_MINUTE: 1},
            )
