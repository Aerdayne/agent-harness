from collections.abc import AsyncIterator
from typing import Protocol
from uuid import uuid4

import pytest
import pytest_asyncio
from temporalio.client import Client, WorkflowHandle

from harness.maintenance.activities.process_batch import ProcessBatch
from harness.maintenance.workflows.run_maintenance_task import MaintenanceProgress, RunMaintenanceTask
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.support.fake_archive_orders import FakeArchiveOrders
from tests.support.running_workers import running_workers


def describe_run_maintenance_task() -> None:
    class StartArchiving(Protocol):
        async def __call__(
            self, *, is_paused: bool = False
        ) -> WorkflowHandle[RunMaintenanceTask, MaintenanceProgress]: ...

    @pytest.fixture
    def order_ids() -> list[str]:
        return [f"order-{number:03}" for number in range(25)]

    @pytest.fixture
    def archive_orders(order_ids: list[str]) -> FakeArchiveOrders:
        return FakeArchiveOrders(order_ids)

    @pytest.fixture
    def workflow_task_queue() -> str:
        return f"maintenance-{uuid4()}"

    @pytest_asyncio.fixture(autouse=True)
    async def workers(
        client: Client, workflow_task_queue: str, archive_orders: FakeArchiveOrders
    ) -> AsyncIterator[None]:
        archiving_workers = Workers(
            client,
            workflow_task_queue=workflow_task_queue,
            workflows=[RunMaintenanceTask],
            activities=[ProcessBatch([archive_orders]).execute],
            activity_slots={TaskQueue.WITHIN_15_MINUTES: 1},
        )
        async with running_workers(archiving_workers):
            yield

    @pytest.fixture
    def start(client: Client, workflow_task_queue: str) -> StartArchiving:
        async def start_archiving(
            *, is_paused: bool = False
        ) -> WorkflowHandle[RunMaintenanceTask, MaintenanceProgress]:
            return await client.start_workflow(
                RunMaintenanceTask.run,
                MaintenanceProgress(task="FakeArchiveOrders", is_paused=is_paused),
                id=str(uuid4()),
                task_queue=workflow_task_queue,
            )

        return start_archiving

    async def it_walks_the_collection_in_batches_by_cursor(
        start: StartArchiving, archive_orders: FakeArchiveOrders
    ) -> None:
        handle = await start()
        progress = await handle.result()

        assert progress.processed == 25
        assert [len(batch) for batch in archive_orders.batches] == [10, 10, 5]
        scheduled = [
            event.activity_task_scheduled_event_attributes.task_queue.name
            async for event in handle.fetch_history_events()
            if event.HasField("activity_task_scheduled_event_attributes")
        ]
        assert scheduled == ["within-15-minutes"] * 4

    async def it_waits_while_paused_and_reports_its_cursor(start: StartArchiving) -> None:
        handle = await start(is_paused=True)
        paused = await handle.query(RunMaintenanceTask.progress)
        await handle.signal(RunMaintenanceTask.resume)
        progress = await handle.result()

        assert (paused.processed, paused.cursor) == (0, None)
        assert (progress.processed, progress.cursor) == (25, "order-024")

    def describe_when_a_batch_fails() -> None:
        @pytest.fixture
        def archive_orders(order_ids: list[str]) -> FakeArchiveOrders:
            return FakeArchiveOrders(order_ids, failures=1)

        async def it_repeats_only_the_batch_that_failed(
            start: StartArchiving, archive_orders: FakeArchiveOrders, order_ids: list[str]
        ) -> None:
            progress = await (await start()).result()

            assert progress.processed == 25
            assert archive_orders.batches == [order_ids[:10], order_ids[10:20], order_ids[20:]]
            assert archive_orders.archived == set(order_ids)
