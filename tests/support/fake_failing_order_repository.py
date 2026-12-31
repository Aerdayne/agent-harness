from typing import final, override

from demo.types import Order
from tests.support.fake_order_repository import FakeOrderRepository


@final
class FakeFailingOrderRepository(FakeOrderRepository):
    @override
    async def refund(self, order_id: str) -> Order:
        self.refund_count += 1
        raise RuntimeError("The payment provider did not answer")
