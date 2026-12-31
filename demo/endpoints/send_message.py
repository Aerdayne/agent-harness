from starlette.requests import Request
from starlette.responses import Response
from temporalio.client import Client, WithStartWorkflowOperation
from temporalio.common import WorkflowIDConflictPolicy

from harness.agents.workflows.conversation_workflow import ConversationInput, ConversationWorkflow
from harness.temporal.base_input import BaseInput


class SendMessageInput(BaseInput):
    tenant_id: str
    text: str


class SendMessage:
    _client: Client
    _workflow: type[ConversationWorkflow]
    _task_queue: str
    _model: str

    def __init__(self, client: Client, workflow: type[ConversationWorkflow], task_queue: str, model: str) -> None:
        self._client = client
        self._workflow = workflow
        self._task_queue = task_queue
        self._model = model

    async def handle(self, request: Request) -> Response:
        input = SendMessageInput.model_validate_json(await request.body())
        await self._client.execute_update_with_start_workflow(
            self._workflow.send_message,
            input.text,
            start_workflow_operation=WithStartWorkflowOperation(
                self._workflow.run,
                ConversationInput(tenant_id=input.tenant_id),
                id=request.path_params["conversation_id"],
                task_queue=self._task_queue,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                memo={"model": self._model},
            ),
        )
        return Response(status_code=202)
