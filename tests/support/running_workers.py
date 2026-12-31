import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from harness.temporal.workers import Workers


@asynccontextmanager
async def running_workers(workers: Workers) -> AsyncGenerator[None]:
    running = asyncio.create_task(workers.run())
    try:
        yield
    finally:
        await workers.shutdown()
        await running
