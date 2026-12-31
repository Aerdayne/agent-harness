import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Protocol
from uuid import uuid4

import pytest
import pytest_asyncio
from temporalio.client import Client, ScheduleHandle
from temporalio.service import RPCError, RPCStatusCode

from harness.maintenance.workflows.run_maintenance_task import MaintenanceProgress, RunMaintenanceTask
from harness.temporal.schedules import ScheduledWorkflow, Schedules


def describe_schedules() -> None:
    class ListScheduleIds(Protocol):
        async def __call__(self) -> list[str]: ...

    @pytest.fixture
    def prefix() -> str:
        return f"{uuid4()}/"

    @pytest_asyncio.fixture
    async def schedules(client: Client, prefix: str) -> AsyncIterator[Schedules]:
        schedules = Schedules(client, prefix=prefix)
        yield schedules
        await schedules.reconcile([])

    @pytest.fixture
    def archiving_at_three() -> ScheduledWorkflow:
        return ScheduledWorkflow(
            name="archive-orders",
            workflow=RunMaintenanceTask,
            input=MaintenanceProgress(task="FakeArchiveOrders", pause_between_batches=timedelta(seconds=1)),
            cron="0 3 * * *",
            task_queue="maintenance",
        )

    @pytest.fixture
    def archiving_at_four() -> ScheduledWorkflow:
        return ScheduledWorkflow(
            name="archive-orders",
            workflow=RunMaintenanceTask,
            input=MaintenanceProgress(task="FakeArchiveOrders", pause_between_batches=timedelta(seconds=1)),
            cron="0 4 * * *",
            task_queue="maintenance",
        )

    @pytest.fixture
    def handle(client: Client, prefix: str) -> ScheduleHandle:
        return client.get_schedule_handle(prefix + "archive-orders")

    @pytest.fixture
    def listed_ids(client: Client, prefix: str) -> ListScheduleIds:
        async def list_schedule_ids() -> list[str]:
            return [schedule.id async for schedule in await client.list_schedules() if schedule.id.startswith(prefix)]

        return list_schedule_ids

    async def it_creates_what_is_declared_and_deletes_what_no_longer_is(
        schedules: Schedules,
        archiving_at_three: ScheduledWorkflow,
        handle: ScheduleHandle,
        listed_ids: ListScheduleIds,
        prefix: str,
    ) -> None:
        await schedules.reconcile([archiving_at_three])
        await handle.describe()
        while await listed_ids() != [prefix + "archive-orders"]:
            await asyncio.sleep(0.1)

        await schedules.reconcile([])

        with pytest.raises(RPCError) as raised:
            await handle.describe()
        assert raised.value.status == RPCStatusCode.NOT_FOUND

    async def it_changes_the_time_of_a_paused_schedule_and_leaves_it_paused(
        schedules: Schedules,
        archiving_at_three: ScheduledWorkflow,
        archiving_at_four: ScheduledWorkflow,
        handle: ScheduleHandle,
    ) -> None:
        await schedules.reconcile([archiving_at_three])
        await handle.pause(note="Paused during the migration")

        await schedules.reconcile([archiving_at_four])

        description = await handle.describe()
        assert [calendar.hour[0].start for calendar in description.schedule.spec.calendars] == [4]
        assert description.schedule.state.paused
        assert description.schedule.state.note == "Paused during the migration"
