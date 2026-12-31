import pytest

from harness.event_streams.events import ResponseCompleted, ResponseStarted, TextDelta, TurnFailed
from harness.event_streams.shown_response import ShownResponse
from harness.model_client.types import Message, Role, Text


def describe_shown_response() -> None:
    @pytest.fixture
    def shown_response() -> ShownResponse:
        return ShownResponse()

    @pytest.fixture
    def answer() -> Message:
        return Message(role=Role.ASSISTANT, parts=[Text(text="Order A1 is paid.")])

    def it_joins_the_text_of_the_response_that_started_last(shown_response: ShownResponse) -> None:
        shown_response.apply(ResponseStarted(response_id="first"))
        shown_response.apply(TextDelta(response_id="first", text="Order A1 was "))
        shown_response.apply(ResponseStarted(response_id="second"))
        shown_response.apply(TextDelta(response_id="second", text="Order A1 "))
        shown_response.apply(TextDelta(response_id="second", text="is paid."))

        assert shown_response.text == "Order A1 is paid."

    def it_drops_what_an_earlier_response_still_publishes(shown_response: ShownResponse, answer: Message) -> None:
        shown_response.apply(ResponseStarted(response_id="first"))
        shown_response.apply(ResponseStarted(response_id="second"))
        shown_response.apply(TextDelta(response_id="first", text="Let me "))
        shown_response.apply(TextDelta(response_id="second", text="Order A1 is paid."))
        shown_response.apply(ResponseCompleted(response_id="first", message=answer))

        assert shown_response.text == "Order A1 is paid."
        assert shown_response.message is None

    def it_keeps_the_message_of_the_completed_response(shown_response: ShownResponse, answer: Message) -> None:
        shown_response.apply(ResponseStarted(response_id="first"))
        shown_response.apply(ResponseCompleted(response_id="first", message=answer))

        assert shown_response.message == answer

    def it_keeps_the_reason_of_a_failed_turn_until_the_next_response_starts(shown_response: ShownResponse) -> None:
        shown_response.apply(ResponseStarted(response_id="first"))
        shown_response.apply(TurnFailed(reason="The prompt is too long"))
        failure = shown_response.failure
        shown_response.apply(ResponseStarted(response_id="second"))

        assert failure == "The prompt is too long"
        assert shown_response.failure is None
