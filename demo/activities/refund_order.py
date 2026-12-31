from typing import ClassVar, override

from demo.repositories.order_repository import OrderRepository
from demo.types import Order
from harness.agents.tool_activity import ToolActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class RefundOrderInput(BaseInput):
    order_id: str


class RefundOrder(ToolActivity[RefundOrderInput, Order]):
    description: ClassVar[str] = "Refund one order in full."
    is_repeat_safe: ClassVar[bool] = False
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _order_repository: OrderRepository

    def __init__(self, order_repository: OrderRepository) -> None:
        self._order_repository = order_repository

    @override
    async def execute(self, input: RefundOrderInput) -> Order:
        return await self._order_repository.refund(input.order_id)
