from collections.abc import AsyncIterator

from harness.event_streams.event_stream import EventStream
from harness.event_streams.events import StreamEvent


class RecordingEventStream:
    active_read_count: int

    _event_stream: EventStream

    def __init__(self, event_stream: EventStream) -> None:
        self.active_read_count = 0
        self._event_stream = event_stream

    async def publish(self, key: str, event: StreamEvent) -> None:
        await self._event_stream.publish(key, event)

    async def read(self, key: str, after: str = "0") -> AsyncIterator[tuple[str, StreamEvent]]:
        self.active_read_count += 1
        try:
            async for entry in self._event_stream.read(key, after):
                yield entry
        finally:
            self.active_read_count -= 1
