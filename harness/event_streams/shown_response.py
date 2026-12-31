from harness.event_streams.events import ResponseCompleted, ResponseStarted, StreamEvent, TextDelta, TurnFailed
from harness.model_client.types import Message


class ShownResponse:
    text: str
    message: Message | None
    failure: str | None

    _response_id: str | None

    def __init__(self) -> None:
        self.text = ""
        self.message = None
        self.failure = None
        self._response_id = None

    def apply(self, event: StreamEvent) -> None:
        match event:
            case ResponseStarted():
                self._response_id = event.response_id
                self.text = ""
                self.message = None
                self.failure = None
            case TextDelta():
                if event.response_id == self._response_id:
                    self.text += event.text
            case ResponseCompleted():
                if event.response_id == self._response_id:
                    self.message = event.message
            case TurnFailed():
                self.failure = event.reason
