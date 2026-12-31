from datetime import timedelta
from typing import Final, cast

from redis.asyncio import Redis
from redis.commands.core import AsyncScript


class RedisRateLimiter:
    _SCRIPT: Final = """
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local interval = tonumber(ARGV[1])
    local tolerance = tonumber(ARGV[2])
    local arrival = math.max(tonumber(redis.call('GET', KEYS[1]) or now), now)
    if arrival - now > tolerance then
      return arrival - now - tolerance
    end
    redis.call('SET', KEYS[1], arrival + interval, 'PX', tolerance + interval)
    return 0
    """

    _acquire: AsyncScript
    _interval: timedelta
    _tolerance: timedelta

    def __init__(self, redis: Redis, limit: int, period: timedelta) -> None:
        self._acquire = redis.register_script(self._SCRIPT)
        self._interval = period / limit
        self._tolerance = period - self._interval

    async def time_until_allowed(self, key: str) -> timedelta | None:
        milliseconds = await self._acquire(
            keys=[f"rate-limit:{key}"],
            args=[int(self._interval / timedelta(milliseconds=1)), int(self._tolerance / timedelta(milliseconds=1))],
        )
        return timedelta(milliseconds=cast(int, milliseconds)) if milliseconds else None
