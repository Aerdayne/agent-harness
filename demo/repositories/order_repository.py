from collections.abc import Sequence
from typing import Protocol

from demo.types import Order


class OrderRepository(Protocol):
    async def find(self, order_id: str) -> Order | None: ...

    async def refund(self, order_id: str) -> Order: ...

    async def find_refunded_ids(self, after: str | None, limit: int) -> list[str]: ...

    async def archive(self, order_ids: Sequence[str]) -> None: ...
