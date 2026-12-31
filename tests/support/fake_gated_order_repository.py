import asyncio
from collections.abc import Sequence
from typing import final, override

from demo.types import Order
from tests.support.fake_order_repository import FakeOrderRepository


@final
class FakeGatedOrderRepository(FakeOrderRepository):
    has_started: asyncio.Event
    gate: asyncio.Event

    def __init__(self, orders: Sequence[Order]) -> None:
        super().__init__(orders)
        self.has_started = asyncio.Event()
        self.gate = asyncio.Event()

    @override
    async def find(self, order_id: str) -> Order | None:
        self.has_started.set()
        await self.gate.wait()
        return await super().find(order_id)
