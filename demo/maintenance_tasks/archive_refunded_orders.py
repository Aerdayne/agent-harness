from typing import ClassVar, override

from demo.repositories.order_repository import OrderRepository
from harness.maintenance.maintenance_task import MaintenanceTask


class ArchiveRefundedOrders(MaintenanceTask):
    batch_size: ClassVar[int] = 500

    _order_repository: OrderRepository

    def __init__(self, order_repository: OrderRepository) -> None:
        self._order_repository = order_repository

    @override
    async def collection(self, after: str | None, limit: int) -> list[str]:
        return await self._order_repository.find_refunded_ids(after=after, limit=limit)

    @override
    async def process(self, keys: list[str]) -> None:
        await self._order_repository.archive(keys)
