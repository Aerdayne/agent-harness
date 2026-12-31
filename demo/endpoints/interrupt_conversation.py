from starlette.requests import Request
from starlette.responses import Response
from temporalio.client import Client

from harness.agents.workflows.conversation_workflow import ConversationWorkflow


class InterruptConversation:
    _client: Client

    def __init__(self, client: Client) -> None:
        self._client = client

    async def handle(self, request: Request) -> Response:
        await self._client.get_workflow_handle(request.path_params["conversation_id"]).signal(
            ConversationWorkflow.interrupt
        )
        return Response(status_code=202)
