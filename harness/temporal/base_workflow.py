from abc import ABC, abstractmethod
from datetime import timedelta
from typing import final

from pydantic import BaseModel
from temporalio import workflow
from temporalio.common import RetryPolicy

from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput


class BaseWorkflow[TInput: BaseInput, TOutput: BaseModel](ABC):
    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        if "run" not in cls.__dict__:
            return
        workflow.run(cls.run)
        workflow.defn(name=cls.__name__)(cls)

    @abstractmethod
    async def run(self, input: TInput) -> TOutput: ...

    @final
    async def execute_activity[TActivityInput: BaseInput, TActivityOutput: BaseModel | None](
        self,
        activity_class: type[BaseActivity[TActivityInput, TActivityOutput]],
        input: TActivityInput,
        *,
        task_queue: str | None = None,
        start_to_close_timeout: timedelta = timedelta(minutes=5),
        heartbeat_timeout: timedelta | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> TActivityOutput:
        return await workflow.execute_activity_method(
            activity_class.execute,
            input,
            task_queue=task_queue or activity_class.task_queue,
            start_to_close_timeout=start_to_close_timeout,
            heartbeat_timeout=heartbeat_timeout,
            retry_policy=retry_policy,
        )
