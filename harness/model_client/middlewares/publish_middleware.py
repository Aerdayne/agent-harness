from harness.event_streams.event_stream import EventStream
from harness.event_streams.events import ResponseCompleted, ResponseStarted, TextDelta
from harness.model_client.middlewares.model_middleware import NextChain
from harness.model_client.types import CallContext, ModelRequest, ModelResponse


class PublishMiddleware:
    _event_stream: EventStream

    def __init__(self, event_stream: EventStream) -> None:
        self._event_stream = event_stream

    async def __call__(self, request: ModelRequest, context: CallContext, next_chain: NextChain) -> ModelResponse:
        stream_key = context.stream_key
        if stream_key is None:
            return await next_chain(request, context)
        response_id = context.call_id
        if response_id is None:
            raise RuntimeError("PublishMiddleware needs the identifier of the call in the context")

        async def publish_delta(text: str) -> None:
            await self._event_stream.publish(stream_key, TextDelta(response_id=response_id, text=text))

        await self._event_stream.publish(stream_key, ResponseStarted(response_id=response_id))
        context.delta_listeners.append(publish_delta)
        response = await next_chain(request, context)
        await self._event_stream.publish(
            stream_key, ResponseCompleted(response_id=response_id, message=response.message)
        )
        return response
