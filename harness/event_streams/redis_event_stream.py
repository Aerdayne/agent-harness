from collections.abc import AsyncIterator
from typing import cast

from redis.asyncio import Redis

from harness.event_streams.events import StreamEvent, stream_event_adapter


class RedisEventStream:
    _redis: Redis
    _max_length: int

    def __init__(self, redis: Redis, max_length: int = 10_000) -> None:
        self._redis = redis
        self._max_length = max_length

    async def publish(self, key: str, event: StreamEvent) -> None:
        await self._redis.xadd(
            f"stream:{key}",
            {"event": stream_event_adapter.dump_json(event)},
            maxlen=self._max_length,
            approximate=True,
        )

    async def read(self, key: str, after: str = "0") -> AsyncIterator[tuple[str, StreamEvent]]:
        while True:
            streams = await self._redis.xread({f"stream:{key}": after}, block=1000)
            for _, entries in cast(list[tuple[bytes, list[tuple[bytes, dict[bytes, bytes]]]]], streams):
                for entry_id, fields in entries:
                    after = entry_id.decode()
                    yield after, stream_event_adapter.validate_json(fields[b"event"])
