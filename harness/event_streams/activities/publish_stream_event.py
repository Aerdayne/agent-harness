from typing import ClassVar, override

from harness.event_streams.event_stream import EventStream
from harness.event_streams.events import StreamEvent
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class PublishStreamEventInput(BaseInput):
    stream_key: str
    event: StreamEvent


class PublishStreamEvent(BaseActivity[PublishStreamEventInput, None]):
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _event_stream: EventStream

    def __init__(self, event_stream: EventStream) -> None:
        self._event_stream = event_stream

    @override
    async def execute(self, input: PublishStreamEventInput) -> None:
        await self._event_stream.publish(input.stream_key, input.event)
