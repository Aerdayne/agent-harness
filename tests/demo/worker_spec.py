import asyncio
import os
import signal
import sys
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from redis.asyncio import Redis
from temporalio.api.enums.v1 import TaskQueueType
from temporalio.api.taskqueue.v1 import TaskQueue as TaskQueueName
from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from demo.worker import build_workers
from demo.workflows.refund_review import RefundReview, RefundReviewInput
from harness.event_streams.redis_event_stream import RedisEventStream
from harness.maintenance.workflows.run_maintenance_task import MaintenanceProgress, RunMaintenanceTask
from harness.model_client.rate_limiters.redis_rate_limiter import RedisRateLimiter
from harness.temporal.schedules import Schedules
from harness.temporal.task_queues import TaskQueue
from tests.factories.orders import create_paid_order, create_refunded_order
from tests.factories.replies import use_tool
from tests.support.fake_order_repository import FakeOrderRepository
from tests.support.fake_refund_review_repository import FakeRefundReviewRepository
from tests.support.fake_sandboxes import FakeSandboxes
from tests.support.recording_usage_recorder import RecordingUsageRecorder
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import Say, ScriptedModel


def describe_worker() -> None:
    async def it_runs_a_refund_review_and_records_the_usage_of_its_model_calls(
        scripted_model_class: type[ScriptedModel], client: Client, redis: Redis, tmp_path: Path
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Within 30 days")],
                [Say(text="Your refund is on its way.")],
            ]
        )
        order_repository = FakeOrderRepository([create_paid_order("A1")])
        refund_review_repository = FakeRefundReviewRepository()
        usage_recorder = RecordingUsageRecorder()
        task_queue = f"worker-{uuid4()}"
        tenant_id = f"tenant-{uuid4()}"
        workers = build_workers(
            client,
            workflow_task_queue=task_queue,
            activity_slots=dict.fromkeys(TaskQueue, 10),
            execution_middlewares={scripted_model.provider: scripted_model.execution_middleware()},
            rate_limiter=RedisRateLimiter(redis, limit=100, period=timedelta(minutes=1)),
            usage_recorder=usage_recorder,
            event_stream=RedisEventStream(redis),
            sandboxes=FakeSandboxes(tmp_path),
            order_repository=order_repository,
            refund_review_repository=refund_review_repository,
        )

        async with running_workers(workers):
            handle = await client.start_workflow(
                RefundReview.run,
                RefundReviewInput(tenant_id=tenant_id, model=scripted_model.model, request="Please refund A1."),
                id=f"refund-review-{uuid4()}",
                task_queue=task_queue,
            )
            output = await handle.result()
            scheduled_activities = [
                event.activity_task_scheduled_event_attributes
                async for event in handle.fetch_history_events()
                if event.HasField("activity_task_scheduled_event_attributes")
            ]

        assert output.reply == "Your refund is on its way."
        assert order_repository.refund_count == 1
        assert refund_review_repository.save_count == 1
        assert [usage_record.tenant_id for usage_record in usage_recorder.usage_records] == [tenant_id, tenant_id]
        assert {(activity.activity_type.name, activity.task_queue.name) for activity in scheduled_activities} == {
            ("GenerateModelResponse", "within-5-seconds"),
            ("SubmitRefundDecision", "within-5-seconds"),
            ("GetOrder", "within-5-seconds"),
            ("RefundOrder", "within-5-seconds"),
            ("RecordRefundReview", "within-1-minute"),
        }

    async def it_runs_the_maintenance_task_that_archives_refunded_orders(
        scripted_model_class: type[ScriptedModel], client: Client, redis: Redis, tmp_path: Path
    ) -> None:
        scripted_model = scripted_model_class([])
        order_repository = FakeOrderRepository([create_paid_order("A1"), create_refunded_order("B2")])
        task_queue = f"worker-{uuid4()}"
        workers = build_workers(
            client,
            workflow_task_queue=task_queue,
            activity_slots=dict.fromkeys(TaskQueue, 10),
            execution_middlewares={scripted_model.provider: scripted_model.execution_middleware()},
            rate_limiter=RedisRateLimiter(redis, limit=100, period=timedelta(minutes=1)),
            usage_recorder=RecordingUsageRecorder(),
            event_stream=RedisEventStream(redis),
            sandboxes=FakeSandboxes(tmp_path),
            order_repository=order_repository,
            refund_review_repository=FakeRefundReviewRepository(),
        )

        async with running_workers(workers):
            progress = await client.execute_workflow(
                RunMaintenanceTask.run,
                MaintenanceProgress(task="ArchiveRefundedOrders"),
                id=f"maintenance-{uuid4()}",
                task_queue=task_queue,
            )

        assert progress.processed == 1
        assert await order_repository.find_refunded_ids(after=None, limit=10) == []

    def describe_when_started_as_a_process() -> None:
        async def it_declares_its_schedules_polls_for_work_and_stops_on_a_signal(
            client: Client, redis_port: int, tmp_path: Path
        ) -> None:
            kubernetes_configuration = tmp_path / "kubernetes-configuration.yaml"
            kubernetes_configuration.write_text(
                "\n".join(
                    [
                        "apiVersion: v1",
                        "kind: Config",
                        "clusters: [{name: spec, cluster: {server: 'https://127.0.0.1:1'}}]",
                        "users: [{name: spec, user: {token: none}}]",
                        "contexts: [{name: spec, context: {cluster: spec, user: spec}}]",
                    ]
                )
            )
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "demo.worker",
                cwd=Path(__file__).parents[2],
                env={
                    "PATH": os.environ["PATH"],
                    "TEMPORAL_ADDRESS": client.service_client.config.target_host,
                    "WORKFLOW_TASK_QUEUE": "worker-process",
                    "REDIS_URL": f"redis://127.0.0.1:{redis_port}",
                    "KUBECONFIG": str(kubernetes_configuration),
                    "KUBERNETES_CONTEXT": "spec",
                    "ANTHROPIC_API_KEY": "none",
                    "ANTHROPIC_BASE_URL": "http://127.0.0.1:1",
                    "OPENAI_API_KEY": "none",
                    "OPENAI_BASE_URL": "http://127.0.0.1:1",
                },
            )

            default_namespace = Client(
                client.service_client, namespace="default", data_converter=pydantic_data_converter
            )

            try:
                async with asyncio.timeout(20):
                    for task_queue, task_queue_type in [
                        ("worker-process", TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW),
                        *((task_queue, TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY) for task_queue in TaskQueue),
                    ]:
                        while not (
                            await client.workflow_service.describe_task_queue(
                                DescribeTaskQueueRequest(
                                    namespace="default",
                                    task_queue=TaskQueueName(name=task_queue),
                                    task_queue_type=task_queue_type,
                                )
                            )
                        ).pollers:
                            await asyncio.sleep(0.1)
                    schedule = await default_namespace.get_schedule_handle("demo/archive-refunded-orders").describe()
                    process.send_signal(signal.SIGTERM)
                    exit_code = await process.wait()
            finally:
                if process.returncode is None:
                    process.kill()
                await Schedules(default_namespace, prefix="demo/").reconcile([])

            assert exit_code == 0
            assert [calendar.hour[0].start for calendar in schedule.schedule.spec.calendars] == [3]
