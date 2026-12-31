import asyncio
from datetime import timedelta
from typing import Final

from temporalio import activity

from harness.model_client.middlewares.model_middleware import NextChain
from harness.model_client.types import CallContext, ModelRequest, ModelResponse


class TemporalContextMiddleware:
    HEARTBEAT_INTERVAL: Final = timedelta(seconds=1)

    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse:
        info = activity.info()
        context.workflow_id = info.workflow_id
        context.activity_id = info.activity_id
        context.attempt = info.attempt
        context.call_id = f"{info.workflow_run_id}/{info.activity_id}/{info.attempt}"
        heartbeats = asyncio.create_task(self._heartbeat())
        try:
            return await next_chain(request, context)
        finally:
            heartbeats.cancel()

    async def _heartbeat(self) -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(self.HEARTBEAT_INTERVAL.total_seconds())
