from collections.abc import Mapping, Sequence

from harness.model_client.middlewares.model_middleware import ModelMiddleware, NextChain
from harness.model_client.types import CallContext, ModelRequest, ModelResponse, Provider


class ModelClient:
    _chains: Mapping[Provider, Sequence[ModelMiddleware]]

    def __init__(self, chains: Mapping[Provider, Sequence[ModelMiddleware]]) -> None:
        self._chains = chains

    async def generate(self, request: ModelRequest, context: CallContext) -> ModelResponse:
        middlewares = self._chains[Provider.for_model(request.model)]
        return await NextChain(middlewares, 0)(request, context)
