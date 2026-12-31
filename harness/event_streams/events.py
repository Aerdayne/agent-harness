from typing import Annotated, Literal

from pydantic import BaseModel, Field, TypeAdapter

from harness.model_client.types import Message


class ResponseStarted(BaseModel):
    type: Literal["RESPONSE_STARTED"] = "RESPONSE_STARTED"
    response_id: str


class TextDelta(BaseModel):
    type: Literal["TEXT_DELTA"] = "TEXT_DELTA"
    response_id: str
    text: str


class ResponseCompleted(BaseModel):
    type: Literal["RESPONSE_COMPLETED"] = "RESPONSE_COMPLETED"
    response_id: str
    message: Message


class TurnFailed(BaseModel):
    type: Literal["TURN_FAILED"] = "TURN_FAILED"
    reason: str


type StreamEvent = Annotated[ResponseStarted | TextDelta | ResponseCompleted | TurnFailed, Field(discriminator="type")]
stream_event_adapter: TypeAdapter[StreamEvent] = TypeAdapter(StreamEvent)
