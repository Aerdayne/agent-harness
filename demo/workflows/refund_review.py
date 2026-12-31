from datetime import timedelta
from typing import override

from pydantic import BaseModel
from temporalio import workflow
from temporalio.common import RetryPolicy

from demo.activities.get_order import GetOrder, GetOrderInput
from demo.activities.record_refund_review import RecordRefundReview, RecordRefundReviewInput
from demo.activities.refund_order import RefundOrder, RefundOrderInput
from demo.activities.submit_refund_decision import RefundDecision, SubmitRefundDecision
from demo.types import RefundReviewRecord
from harness.agents.agent_loop import AgentLoop
from harness.model_client.types import Message, Role, Text
from harness.temporal.base_input import BaseInput
from harness.temporal.base_workflow import BaseWorkflow


class RefundReviewInput(BaseInput):
    tenant_id: str
    model: str
    request: str
    approval_above_cents: int = 10_000
    approval_timeout: timedelta = timedelta(days=2)


class RefundReviewOutput(BaseModel):
    decision: RefundDecision
    reply: str


class RefundReview(BaseWorkflow[RefundReviewInput, RefundReviewOutput]):
    _is_approved_by_a_person: bool | None

    def __init__(self) -> None:
        self._is_approved_by_a_person = None

    @workflow.signal
    def submit_approval(self, is_approved: bool) -> None:
        self._is_approved_by_a_person = is_approved

    @override
    async def run(self, input: RefundReviewInput) -> RefundReviewOutput:
        reviewer = AgentLoop(
            workflow=self,
            model=input.model,
            system="You review refund requests.",
            tools=[GetOrder],
            tenant_id=input.tenant_id,
        )
        decision = await reviewer.run_until(
            SubmitRefundDecision, [Message(role=Role.USER, parts=[Text(text=input.request)])]
        )

        if decision.is_approved:
            order = await self.execute_activity(GetOrder, GetOrderInput(order_id=decision.order_id))
            if order.total_cents > input.approval_above_cents:
                try:
                    await workflow.wait_condition(
                        lambda: self._is_approved_by_a_person is not None, timeout=input.approval_timeout
                    )
                except TimeoutError:
                    self._is_approved_by_a_person = False
                if not self._is_approved_by_a_person:
                    decision = decision.model_copy(
                        update={"is_approved": False, "reason": "The refund was not approved by a person"}
                    )

        if decision.is_approved:
            await self.execute_activity(
                RefundOrder, RefundOrderInput(order_id=decision.order_id), retry_policy=RetryPolicy(maximum_attempts=1)
            )

        await self.execute_activity(
            RecordRefundReview,
            RecordRefundReviewInput(
                refund_review_record=RefundReviewRecord(
                    review_id=workflow.info().workflow_id,
                    order_id=decision.order_id,
                    is_approved=decision.is_approved,
                    reason=decision.reason,
                )
            ),
        )

        writer = AgentLoop(
            workflow=self,
            model=input.model,
            system="You write the reply to a customer who asked for a refund.",
            tools=[],
            tenant_id=input.tenant_id,
        )
        prompt = f"The customer wrote:\n\n{input.request}\n\nThe decision:\n\n{decision.model_dump_json()}"
        reply = await writer.run([Message(role=Role.USER, parts=[Text(text=prompt)])])
        return RefundReviewOutput(decision=decision, reply=reply.text)
