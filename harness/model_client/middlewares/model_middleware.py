from collections.abc import Sequence
from typing import Protocol

from harness.model_client.types import CallContext, ModelRequest, ModelResponse


class NextChain:
    _middlewares: Sequence[ModelMiddleware]
    _index: int

    def __init__(self, middlewares: Sequence[ModelMiddleware], index: int) -> None:
        self._middlewares = middlewares
        self._index = index

    async def __call__(self, request: ModelRequest, context: CallContext) -> ModelResponse:
        if self._index >= len(self._middlewares):
            raise RuntimeError("Middleware chain ended without a response")
        middleware = self._middlewares[self._index]
        return await middleware(request, context, NextChain(self._middlewares, self._index + 1))


class ModelMiddleware(Protocol):
    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse: ...
