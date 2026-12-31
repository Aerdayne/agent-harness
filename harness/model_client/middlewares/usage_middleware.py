from harness.model_client.middlewares.model_middleware import NextChain
from harness.model_client.types import CallContext, ModelRequest, ModelResponse
from harness.model_client.usage_recorder import UsageRecord, UsageRecorder


class UsageMiddleware:
    _usage_recorder: UsageRecorder

    def __init__(self, usage_recorder: UsageRecorder) -> None:
        self._usage_recorder = usage_recorder

    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse:
        response = await next_chain(request, context)
        await self._usage_recorder.record(
            UsageRecord(
                tenant_id=context.tenant_id,
                model=request.model,
                workflow_id=context.workflow_id,
                activity_id=context.activity_id,
                attempt=context.attempt,
                usage=response.usage,
            )
        )
        return response
