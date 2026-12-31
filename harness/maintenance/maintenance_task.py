from abc import ABC, abstractmethod
from typing import ClassVar


class MaintenanceTask(ABC):
    batch_size: ClassVar[int] = 1000

    @abstractmethod
    async def collection(self, after: str | None, limit: int) -> list[str]: ...

    @abstractmethod
    async def process(self, keys: list[str]) -> None: ...
