from abc import ABC
from typing import ClassVar, override

import pytest

from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


def describe_base_activity() -> None:
    class Input(BaseInput):
        pass

    def it_refuses_an_activity_that_declares_no_task_queue() -> None:
        with pytest.raises(TypeError, match="Undeclared must declare task_queue"):

            class Undeclared(BaseActivity[Input, None]):
                @override
                async def execute(self, input: Input) -> None:
                    pass

    def it_accepts_an_activity_that_declares_its_task_queue() -> None:
        class Declared(BaseActivity[Input, None]):
            task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_1_MINUTE

            @override
            async def execute(self, input: Input) -> None:
                pass

        assert Declared.task_queue == "within-1-minute"

    def it_accepts_a_base_class_that_leaves_the_task_queue_to_its_subclasses() -> None:
        class Base(BaseActivity[Input, None], ABC):
            pass

        assert not hasattr(Base, "task_queue")
