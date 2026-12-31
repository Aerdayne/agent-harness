from typing import override

from pydantic import BaseModel

from demo.activities.get_order import GetOrder
from demo.activities.refund_order import RefundOrder
from harness.agents.agent_loop import AgentLoop
from harness.model_client.types import Message, Role, Text
from harness.temporal.base_input import BaseInput
from harness.temporal.base_workflow import BaseWorkflow


class OrderAgentInput(BaseInput):
    tenant_id: str
    model: str
    prompt: str


class OrderAgentOutput(BaseModel):
    text: str


class OrderAgent(BaseWorkflow[OrderAgentInput, OrderAgentOutput]):
    @override
    async def run(self, input: OrderAgentInput) -> OrderAgentOutput:
        agent_loop = AgentLoop(
            workflow=self,
            model=input.model,
            system="You answer questions about orders and refund them on request.",
            tools=[GetOrder, RefundOrder],
            tenant_id=input.tenant_id,
        )
        answer = await agent_loop.run([Message(role=Role.USER, parts=[Text(text=input.prompt)])])
        return OrderAgentOutput(text=answer.text)
