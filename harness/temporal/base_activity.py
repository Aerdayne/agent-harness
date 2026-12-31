from abc import ABC, abstractmethod
from functools import wraps
from typing import ClassVar, Self

from pydantic import BaseModel
from temporalio import activity
from temporalio.exceptions import ApplicationError

from harness.errors import PermanentError, RetryLaterError
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class BaseActivity[TInput: BaseInput, TOutput: BaseModel | None](ABC):
    task_queue: ClassVar[TaskQueue]

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        if "execute" not in cls.__dict__:
            return
        if not hasattr(cls, "task_queue"):
            raise TypeError(f"{cls.__name__} must declare task_queue")
        execute = cls.execute

        @wraps(execute)
        async def execute_at_activity_boundary(self: Self, input: TInput) -> TOutput:
            try:
                return await execute(self, input)
            except PermanentError as error:
                raise ApplicationError(str(error), type=type(error).__name__, non_retryable=True) from error
            except RetryLaterError as error:
                raise ApplicationError(str(error), type=type(error).__name__, next_retry_delay=error.delay) from error

        cls.execute = activity.defn(name=cls.__name__)(execute_at_activity_boundary)

    @abstractmethod
    async def execute(self, input: TInput) -> TOutput: ...
