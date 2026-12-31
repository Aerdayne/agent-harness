import asyncio
import os
import signal
from collections.abc import Mapping
from datetime import timedelta

import anthropic
import openai
from k8s_agent_sandbox.async_sandbox import AsyncSandbox
from k8s_agent_sandbox.async_sandbox_client import AsyncSandboxClient
from k8s_agent_sandbox.models import SandboxdPodTunnelConnectionConfig
from kubernetes_asyncio import config
from redis.asyncio import Redis
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from demo.activities.get_order import GetOrder
from demo.activities.record_refund_review import RecordRefundReview
from demo.activities.refund_order import RefundOrder
from demo.activities.submit_refund_decision import SubmitRefundDecision
from demo.in_memory_usage_recorder import InMemoryUsageRecorder
from demo.maintenance_tasks.archive_refunded_orders import ArchiveRefundedOrders
from demo.repositories.in_memory_order_repository import InMemoryOrderRepository
from demo.repositories.in_memory_refund_review_repository import InMemoryRefundReviewRepository
from demo.repositories.order_repository import OrderRepository
from demo.repositories.refund_review_repository import RefundReviewRepository
from demo.types import Order
from demo.workflows.analyst import Analyst
from demo.workflows.order_agent import OrderAgent
from demo.workflows.order_assistant import OrderAssistant
from demo.workflows.refund_review import RefundReview
from harness.agents.activities.compact_messages import CompactMessages
from harness.agents.activities.generate_model_response import GenerateModelResponse
from harness.event_streams.activities.publish_stream_event import PublishStreamEvent
from harness.event_streams.event_stream import EventStream
from harness.event_streams.redis_event_stream import RedisEventStream
from harness.maintenance.activities.process_batch import ProcessBatch
from harness.maintenance.workflows.run_maintenance_task import MaintenanceProgress, RunMaintenanceTask
from harness.model_client.middlewares.anthropic.anthropic_execution_middleware import AnthropicExecutionMiddleware
from harness.model_client.middlewares.model_middleware import ModelMiddleware
from harness.model_client.middlewares.openai.openai_execution_middleware import OpenAIExecutionMiddleware
from harness.model_client.middlewares.publish_middleware import PublishMiddleware
from harness.model_client.middlewares.rate_limit_middleware import RateLimitMiddleware
from harness.model_client.middlewares.temporal_context_middleware import TemporalContextMiddleware
from harness.model_client.middlewares.usage_middleware import UsageMiddleware
from harness.model_client.model_client import ModelClient
from harness.model_client.rate_limiters.rate_limiter import RateLimiter
from harness.model_client.rate_limiters.redis_rate_limiter import RedisRateLimiter
from harness.model_client.types import Provider
from harness.model_client.usage_recorder import UsageRecorder
from harness.sandboxes.activities.create_sandbox import CreateSandbox
from harness.sandboxes.activities.delete_sandbox import DeleteSandbox
from harness.sandboxes.activities.read_file import ReadFile
from harness.sandboxes.activities.run_command import RunCommand
from harness.sandboxes.activities.write_file import WriteFile
from harness.sandboxes.kubernetes_sandboxes import KubernetesSandboxes
from harness.sandboxes.sandboxes import Sandboxes
from harness.temporal.schedules import ScheduledWorkflow, Schedules
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers


def build_workers(
    client: Client,
    workflow_task_queue: str,
    activity_slots: Mapping[str, int],
    execution_middlewares: Mapping[Provider, ModelMiddleware],
    rate_limiter: RateLimiter,
    usage_recorder: UsageRecorder,
    event_stream: EventStream,
    sandboxes: Sandboxes,
    order_repository: OrderRepository,
    refund_review_repository: RefundReviewRepository,
) -> Workers:
    model_client = ModelClient(
        {
            provider: [
                TemporalContextMiddleware(),
                RateLimitMiddleware(rate_limiter),
                PublishMiddleware(event_stream),
                UsageMiddleware(usage_recorder),
                execution_middleware,
            ]
            for provider, execution_middleware in execution_middlewares.items()
        }
    )
    return Workers(
        client,
        workflow_task_queue=workflow_task_queue,
        workflows=[OrderAgent, OrderAssistant, Analyst, RefundReview, RunMaintenanceTask],
        activities=[
            GenerateModelResponse(model_client).execute,
            CompactMessages(model_client).execute,
            PublishStreamEvent(event_stream).execute,
            CreateSandbox(sandboxes).execute,
            DeleteSandbox(sandboxes).execute,
            RunCommand(sandboxes).execute,
            WriteFile(sandboxes).execute,
            ReadFile(sandboxes).execute,
            GetOrder(order_repository).execute,
            RefundOrder(order_repository).execute,
            SubmitRefundDecision(order_repository).execute,
            RecordRefundReview(refund_review_repository).execute,
            ProcessBatch([ArchiveRefundedOrders(order_repository)]).execute,
        ],
        activity_slots=activity_slots,
    )


async def main() -> None:
    client = await Client.connect(os.environ["TEMPORAL_ADDRESS"], data_converter=pydantic_data_converter)
    await Schedules(client, prefix="demo/").reconcile(
        [
            ScheduledWorkflow(
                name="archive-refunded-orders",
                workflow=RunMaintenanceTask,
                input=MaintenanceProgress(task="ArchiveRefundedOrders"),
                cron="0 3 * * *",
                task_queue=os.environ["WORKFLOW_TASK_QUEUE"],
            )
        ]
    )
    kubernetes_client = await config.new_client_from_config(context=os.environ["KUBERNETES_CONTEXT"])
    async with (
        kubernetes_client,
        Redis.from_url(os.environ["REDIS_URL"]) as redis,
        AsyncSandboxClient[AsyncSandbox](
            connection_config=SandboxdPodTunnelConnectionConfig(), cleanup=False, api_client=kubernetes_client
        ) as sandbox_client,
    ):
        workers = build_workers(
            client,
            workflow_task_queue=os.environ["WORKFLOW_TASK_QUEUE"],
            activity_slots={
                TaskQueue.WITHIN_5_SECONDS: 100,
                TaskQueue.WITHIN_1_MINUTE: 20,
                TaskQueue.WITHIN_15_MINUTES: 5,
            },
            execution_middlewares={
                Provider.ANTHROPIC: AnthropicExecutionMiddleware(anthropic.AsyncAnthropic(max_retries=0)),
                Provider.OPENAI: OpenAIExecutionMiddleware(openai.AsyncOpenAI(max_retries=0)),
            },
            rate_limiter=RedisRateLimiter(redis, limit=60, period=timedelta(minutes=1)),
            usage_recorder=InMemoryUsageRecorder(),
            event_stream=RedisEventStream(redis),
            sandboxes=KubernetesSandboxes(sandbox_client, namespace="agent-sandboxes", warm_pool="python"),
            order_repository=InMemoryOrderRepository(
                [
                    Order(order_id="A1", status="PAID", total_cents=4_200),
                    Order(order_id="B2", status="PAID", total_cents=25_000),
                    Order(order_id="C3", status="REFUNDED", total_cents=1_900),
                ]
            ),
            refund_review_repository=InMemoryRefundReviewRepository(),
        )
        shutdown_requested = asyncio.Event()
        for signal_number in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(signal_number, shutdown_requested.set)
        running = asyncio.create_task(workers.run())
        running.add_done_callback(lambda _: shutdown_requested.set())
        await shutdown_requested.wait()
        await workers.shutdown()
        await running


if __name__ == "__main__":
    asyncio.run(main())
