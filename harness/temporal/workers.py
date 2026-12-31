import asyncio
from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from typing import Any

from temporalio.client import Client
from temporalio.worker import Worker

from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_workflow import BaseWorkflow


class Workers:
    _workers: list[Worker]

    def __init__(
        self,
        client: Client,
        workflow_task_queue: str,
        workflows: Sequence[type[BaseWorkflow[Any, Any]]],
        activities: Sequence[Callable[..., Any]],
        activity_slots: Mapping[str, int],
        graceful_shutdown_timeout: timedelta = timedelta(seconds=20),
    ) -> None:
        for execute in activities:
            owner = getattr(execute, "__self__", None)
            if not isinstance(owner, BaseActivity):
                raise TypeError(f"{getattr(execute, '__name__', execute)} is not the execute method of a BaseActivity")
            if owner.task_queue not in activity_slots:
                raise ValueError(f"{type(owner).__name__} runs on {owner.task_queue}, which has no worker")
        self._workers = [
            Worker(client, task_queue=workflow_task_queue, workflows=workflows),
            *(
                Worker(
                    client,
                    task_queue=task_queue,
                    activities=activities,
                    max_concurrent_activities=slots,
                    graceful_shutdown_timeout=graceful_shutdown_timeout,
                )
                for task_queue, slots in activity_slots.items()
            ),
        ]

    async def run(self) -> None:
        await asyncio.gather(*(worker.run() for worker in self._workers))

    async def shutdown(self) -> None:
        await asyncio.gather(*(worker.shutdown() for worker in self._workers))
