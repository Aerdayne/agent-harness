from typing import ClassVar, override

from demo.repositories.order_repository import OrderRepository
from harness.agents.errors import ToolError
from harness.agents.tool_activity import ToolActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class RefundDecision(BaseInput):
    order_id: str
    is_approved: bool
    reason: str


class SubmitRefundDecision(ToolActivity[RefundDecision, RefundDecision]):
    description: ClassVar[str] = "Submit the decision on the refund request. This ends the review."
    is_repeat_safe: ClassVar[bool] = True
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _order_repository: OrderRepository

    def __init__(self, order_repository: OrderRepository) -> None:
        self._order_repository = order_repository

    @override
    async def execute(self, input: RefundDecision) -> RefundDecision:
        order = await self._order_repository.find(input.order_id)
        if order is None:
            raise ToolError(f"No order {input.order_id}")
        if input.is_approved and order.status != "PAID":
            raise ToolError(f"Order {order.order_id} is {order.status} and cannot be refunded")
        return input
