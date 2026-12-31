from collections.abc import AsyncIterator
from typing import Protocol

from harness.event_streams.events import StreamEvent


class EventStream(Protocol):
    async def publish(self, key: str, event: StreamEvent) -> None: ...

    def read(self, key: str, after: str = "0") -> AsyncIterator[tuple[str, StreamEvent]]: ...
