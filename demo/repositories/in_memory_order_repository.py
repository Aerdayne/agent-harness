from collections.abc import Sequence

from demo.errors import OrderNotFoundError
from demo.types import Order


class InMemoryOrderRepository:
    _orders: dict[str, Order]

    def __init__(self, orders: Sequence[Order]) -> None:
        self._orders = {order.order_id: order for order in orders}

    async def find(self, order_id: str) -> Order | None:
        return self._orders.get(order_id)

    async def refund(self, order_id: str) -> Order:
        order = self._orders.get(order_id)
        if order is None:
            raise OrderNotFoundError(f"No order {order_id}")
        self._orders[order_id] = order.model_copy(update={"status": "REFUNDED"})
        return self._orders[order_id]

    async def find_refunded_ids(self, after: str | None, limit: int) -> list[str]:
        refunded_ids = sorted(order.order_id for order in self._orders.values() if order.status == "REFUNDED")
        return [order_id for order_id in refunded_ids if after is None or order_id > after][:limit]

    async def archive(self, order_ids: Sequence[str]) -> None:
        for order_id in order_ids:
            self._orders[order_id] = self._orders[order_id].model_copy(update={"status": "ARCHIVED"})
