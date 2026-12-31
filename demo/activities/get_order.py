from typing import ClassVar, override

from demo.errors import OrderNotFoundError
from demo.repositories.order_repository import OrderRepository
from demo.types import Order
from harness.agents.tool_activity import ToolActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class GetOrderInput(BaseInput):
    order_id: str


class GetOrder(ToolActivity[GetOrderInput, Order]):
    description: ClassVar[str] = "Look up one order by its identifier."
    is_repeat_safe: ClassVar[bool] = True
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _order_repository: OrderRepository

    def __init__(self, order_repository: OrderRepository) -> None:
        self._order_repository = order_repository

    @override
    async def execute(self, input: GetOrderInput) -> Order:
        order = await self._order_repository.find(input.order_id)
        if order is None:
            raise OrderNotFoundError(f"No order {input.order_id}")
        return order
