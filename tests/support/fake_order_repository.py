from collections.abc import Sequence

from demo.types import Order


class FakeOrderRepository:
    find_count: int
    refund_count: int

    _orders: dict[str, Order]

    def __init__(self, orders: Sequence[Order]) -> None:
        self.find_count = 0
        self.refund_count = 0
        self._orders = {order.order_id: order for order in orders}

    async def find(self, order_id: str) -> Order | None:
        self.find_count += 1
        return self._orders.get(order_id)

    async def refund(self, order_id: str) -> Order:
        self.refund_count += 1
        self._orders[order_id] = self._orders[order_id].model_copy(update={"status": "REFUNDED"})
        return self._orders[order_id]

    async def find_refunded_ids(self, after: str | None, limit: int) -> list[str]:
        refunded_ids = sorted(order.order_id for order in self._orders.values() if order.status == "REFUNDED")
        return [order_id for order_id in refunded_ids if after is None or order_id > after][:limit]

    async def archive(self, order_ids: Sequence[str]) -> None:
        for order_id in order_ids:
            self._orders[order_id] = self._orders[order_id].model_copy(update={"status": "ARCHIVED"})
