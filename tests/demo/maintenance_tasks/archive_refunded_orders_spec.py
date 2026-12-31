import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
import pytest_asyncio
from temporalio.client import Client

from demo.maintenance_tasks.archive_refunded_orders import ArchiveRefundedOrders
from demo.repositories.in_memory_order_repository import InMemoryOrderRepository
from demo.types import Order
from harness.maintenance.activities.process_batch import ProcessBatch
from harness.maintenance.workflows.run_maintenance_task import MaintenanceProgress, RunMaintenanceTask
from harness.temporal.schedules import ScheduledWorkflow, Schedules
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.support.running_workers import running_workers


def describe_archive_refunded_orders() -> None:
    @pytest.fixture
    def order_repository() -> InMemoryOrderRepository:
        return InMemoryOrderRepository(
            [
                Order(order_id="A1", status="PAID", total_cents=4_200),
                Order(order_id="B2", status="REFUNDED", total_cents=25_000),
                Order(order_id="C3", status="REFUNDED", total_cents=1_900),
                Order(order_id="D4", status="REFUNDED", total_cents=700),
            ]
        )

    @pytest.fixture
    def archive_refunded_orders(order_repository: InMemoryOrderRepository) -> ArchiveRefundedOrders:
        return ArchiveRefundedOrders(order_repository)

    async def it_collects_refunded_orders_after_the_cursor(archive_refunded_orders: ArchiveRefundedOrders) -> None:
        assert await archive_refunded_orders.collection(after=None, limit=2) == ["B2", "C3"]
        assert await archive_refunded_orders.collection(after="C3", limit=2) == ["D4"]

    async def it_leaves_nothing_to_collect_after_processing(archive_refunded_orders: ArchiveRefundedOrders) -> None:
        await archive_refunded_orders.process(["B2", "C3", "D4"])
        await archive_refunded_orders.process(["B2"])

        assert await archive_refunded_orders.collection(after=None, limit=10) == []

    def describe_run_by_the_maintenance_workflow() -> None:
        @pytest.fixture
        def workflow_task_queue() -> str:
            return f"maintenance-{uuid4()}"

        @pytest_asyncio.fixture(autouse=True)
        async def workers(
            client: Client, workflow_task_queue: str, archive_refunded_orders: ArchiveRefundedOrders
        ) -> AsyncIterator[None]:
            archiving_workers = Workers(
                client,
                workflow_task_queue=workflow_task_queue,
                workflows=[RunMaintenanceTask],
                activities=[ProcessBatch([archive_refunded_orders]).execute],
                activity_slots={TaskQueue.WITHIN_15_MINUTES: 1},
            )
            async with running_workers(archiving_workers):
                yield

        async def it_archives_every_refunded_order_and_no_other(
            client: Client, workflow_task_queue: str, order_repository: InMemoryOrderRepository
        ) -> None:
            progress = await client.execute_workflow(
                RunMaintenanceTask.run,
                MaintenanceProgress(task="ArchiveRefundedOrders"),
                id=str(uuid4()),
                task_queue=workflow_task_queue,
            )

            assert progress.processed == 3
            statuses = {
                order_id: order.status
                for order_id in ("A1", "B2", "C3", "D4")
                if (order := await order_repository.find(order_id))
            }
            assert statuses == {"A1": "PAID", "B2": "ARCHIVED", "C3": "ARCHIVED", "D4": "ARCHIVED"}

        def describe_declared_as_a_schedule() -> None:
            @pytest.fixture
            def prefix() -> str:
                return f"{uuid4()}/"

            @pytest_asyncio.fixture
            async def schedules(client: Client, prefix: str) -> AsyncIterator[Schedules]:
                schedules = Schedules(client, prefix=prefix)
                yield schedules
                await schedules.reconcile([])

            @pytest.fixture
            def nightly_archiving(workflow_task_queue: str) -> ScheduledWorkflow:
                return ScheduledWorkflow(
                    name="archive-refunded-orders",
                    workflow=RunMaintenanceTask,
                    input=MaintenanceProgress(task="ArchiveRefundedOrders"),
                    cron="0 3 * * *",
                    task_queue=workflow_task_queue,
                )

            async def it_archives_when_the_schedule_is_triggered(
                client: Client,
                prefix: str,
                schedules: Schedules,
                nightly_archiving: ScheduledWorkflow,
                order_repository: InMemoryOrderRepository,
            ) -> None:
                await schedules.reconcile([nightly_archiving])
                await client.get_schedule_handle(prefix + "archive-refunded-orders").trigger()

                async with asyncio.timeout(20):
                    while await order_repository.find_refunded_ids(after=None, limit=1):
                        await asyncio.sleep(0.1)
                assert await order_repository.find("A1") == Order(order_id="A1", status="PAID", total_cents=4_200)
