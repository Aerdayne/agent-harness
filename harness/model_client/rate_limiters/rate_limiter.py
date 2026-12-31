from datetime import timedelta
from typing import Protocol


class RateLimiter(Protocol):
    async def time_until_allowed(self, key: str) -> timedelta | None: ...
