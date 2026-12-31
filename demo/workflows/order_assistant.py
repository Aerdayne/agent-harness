from typing import override

from temporalio import workflow

from demo.activities.get_order import GetOrder
from demo.activities.refund_order import RefundOrder
from harness.agents.agent_loop import AgentLoop
from harness.agents.workflows.conversation_workflow import ConversationInput, ConversationOutput, ConversationWorkflow


class OrderAssistant(ConversationWorkflow):
    @override
    async def run(self, input: ConversationInput) -> ConversationOutput:
        return await self.converse(
            input,
            AgentLoop(
                workflow=self,
                model=workflow.memo_value("model"),
                system="You answer questions about orders and refund them on request.",
                tools=[GetOrder, RefundOrder],
                tenant_id=input.tenant_id,
                stream_key=workflow.info().workflow_id,
            ),
        )
