import asyncio
from typing import final, override

from demo.types import Order
from tests.support.fake_order_repository import FakeOrderRepository


@final
class FakeStallingOrderRepository(FakeOrderRepository):
    has_started: asyncio.Event

    def __init__(self) -> None:
        super().__init__([])
        self.has_started = asyncio.Event()

    @override
    async def find(self, order_id: str) -> Order | None:
        self.find_count += 1
        return await self._stall()

    @override
    async def refund(self, order_id: str) -> Order:
        self.refund_count += 1
        return await self._stall()

    async def _stall(self) -> Order:
        self.has_started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")
