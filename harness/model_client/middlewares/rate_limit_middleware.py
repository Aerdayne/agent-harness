from harness.model_client.errors import RateLimitedError
from harness.model_client.middlewares.model_middleware import NextChain
from harness.model_client.rate_limiters.rate_limiter import RateLimiter
from harness.model_client.types import CallContext, ModelRequest, ModelResponse


class RateLimitMiddleware:
    _rate_limiter: RateLimiter

    def __init__(self, rate_limiter: RateLimiter) -> None:
        self._rate_limiter = rate_limiter

    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse:
        delay = await self._rate_limiter.time_until_allowed(f"{context.tenant_id}:{request.model}")
        if delay is not None:
            raise RateLimitedError(f"Tenant {context.tenant_id} is over its limit for {request.model}", delay)
        return await next_chain(request, context)
