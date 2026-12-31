from typing import ClassVar, override

from harness.maintenance.maintenance_task import MaintenanceTask


class FakeArchiveOrders(MaintenanceTask):
    batch_size: ClassVar[int] = 10

    _failures: int

    _order_ids: list[str]
    batches: list[list[str]]
    archived: set[str]

    def __init__(self, order_ids: list[str], failures: int = 0) -> None:
        self._order_ids = sorted(order_ids)
        self._failures = failures
        self.batches = []
        self.archived = set()

    @override
    async def collection(self, after: str | None, limit: int) -> list[str]:
        return [order_id for order_id in self._order_ids if after is None or order_id > after][:limit]

    @override
    async def process(self, keys: list[str]) -> None:
        self.batches.append(keys)
        if len(self.batches) == 2 and self._failures > 0:
            self._failures -= 1
            self.batches.pop()
            self.archived.update(keys[:5])
            raise ConnectionError("The database went away")
        self.archived.update(keys)
