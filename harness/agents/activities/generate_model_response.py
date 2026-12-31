from typing import ClassVar, override

from pydantic import BaseModel

from harness.model_client.model_client import ModelClient
from harness.model_client.types import CallContext, ModelRequest, ModelResponse
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class GenerateModelResponseInput(BaseInput):
    request: ModelRequest
    tenant_id: str
    stream_key: str | None = None


class GenerateModelResponseOutput(BaseModel):
    response: ModelResponse


class GenerateModelResponse(BaseActivity[GenerateModelResponseInput, GenerateModelResponseOutput]):
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_5_SECONDS

    _model_client: ModelClient

    def __init__(self, model_client: ModelClient) -> None:
        self._model_client = model_client

    @override
    async def execute(self, input: GenerateModelResponseInput) -> GenerateModelResponseOutput:
        response = await self._model_client.generate(
            input.request, CallContext(tenant_id=input.tenant_id, stream_key=input.stream_key)
        )
        return GenerateModelResponseOutput(response=response)
