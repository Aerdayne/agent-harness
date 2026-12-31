from datetime import timedelta
from typing import Protocol
from uuid import uuid4

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.exceptions import ActivityError

from demo.activities.get_order import GetOrder
from demo.activities.record_refund_review import RecordRefundReview
from demo.activities.refund_order import RefundOrder
from demo.activities.submit_refund_decision import RefundDecision, SubmitRefundDecision
from demo.types import RefundReviewRecord
from demo.workflows.refund_review import RefundReview, RefundReviewInput, RefundReviewOutput
from harness.agents.activities.compact_messages import CompactMessages
from harness.agents.activities.generate_model_response import GenerateModelResponse
from harness.model_client.middlewares.temporal_context_middleware import TemporalContextMiddleware
from harness.model_client.model_client import ModelClient
from harness.temporal.task_queues import TaskQueue
from harness.temporal.workers import Workers
from tests.factories.orders import create_order, create_paid_order
from tests.factories.replies import use_tool
from tests.support.fake_failing_order_repository import FakeFailingOrderRepository
from tests.support.fake_order_repository import FakeOrderRepository
from tests.support.fake_refund_review_repository import FakeRefundReviewRepository
from tests.support.running_workers import running_workers
from tests.support.scripted_models.scripted_model import Reject, Say, ScriptedModel, SentToolResult


def describe_refund_review() -> None:
    class ReviewRefund(Protocol):
        async def __call__(
            self,
            scripted_model: ScriptedModel,
            request: str,
            *,
            is_approved_by_a_person: bool | None = None,
            approval_timeout: timedelta = timedelta(days=2),
        ) -> RefundReviewOutput: ...

    @pytest.fixture
    def task_queue() -> str:
        return f"refund-review-{uuid4()}"

    @pytest.fixture
    def review_id() -> str:
        return f"refund-review-{uuid4()}"

    @pytest.fixture
    def order_repository() -> FakeOrderRepository:
        return FakeOrderRepository([create_paid_order("A1")])

    @pytest.fixture
    def refund_review_repository() -> FakeRefundReviewRepository:
        return FakeRefundReviewRepository()

    @pytest.fixture
    def review(
        client: Client,
        task_queue: str,
        review_id: str,
        order_repository: FakeOrderRepository,
        refund_review_repository: FakeRefundReviewRepository,
    ) -> ReviewRefund:
        async def review_refund(
            scripted_model: ScriptedModel,
            request: str,
            *,
            is_approved_by_a_person: bool | None = None,
            approval_timeout: timedelta = timedelta(days=2),
        ) -> RefundReviewOutput:
            model_client = ModelClient(
                {scripted_model.provider: [TemporalContextMiddleware(), scripted_model.execution_middleware()]}
            )
            async with running_workers(
                Workers(
                    client,
                    workflow_task_queue=task_queue,
                    workflows=[RefundReview],
                    activities=[
                        GenerateModelResponse(model_client).execute,
                        CompactMessages(model_client).execute,
                        GetOrder(order_repository).execute,
                        SubmitRefundDecision(order_repository).execute,
                        RefundOrder(order_repository).execute,
                        RecordRefundReview(refund_review_repository).execute,
                    ],
                    activity_slots=dict.fromkeys(TaskQueue, 10),
                    graceful_shutdown_timeout=timedelta(0),
                )
            ):
                handle = await client.start_workflow(
                    RefundReview.run,
                    RefundReviewInput(
                        tenant_id="acme",
                        model=scripted_model.model,
                        request=request,
                        approval_timeout=approval_timeout,
                    ),
                    id=review_id,
                    task_queue=task_queue,
                )
                if is_approved_by_a_person is not None:
                    await handle.signal(RefundReview.submit_approval, is_approved_by_a_person)
                return await handle.result()

        return review_refund

    async def it_ends_with_the_decision_of_the_finish_tool(
        scripted_model_class: type[ScriptedModel], review: ReviewRefund
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("GetOrder", order_id="A1")],
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                [Say(text="We have refunded order A1.")],
            ]
        )

        output = await review(scripted_model, "A1 arrived broken, please refund.")

        assert output.decision == RefundDecision(order_id="A1", is_approved=True, reason="Arrived broken")
        assert len(scripted_model.requests) == 3

    async def it_asks_a_model_that_answers_in_text_to_call_the_finish_tool(
        scripted_model_class: type[ScriptedModel], review: ReviewRefund
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [Say(text="This should be refunded.")],
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                [Say(text="We have refunded order A1.")],
            ]
        )

        output = await review(scripted_model, "A1 arrived broken, please refund.")

        assert output.decision.is_approved
        assert scripted_model.sent_user_texts(1)[-1] == "Call SubmitRefundDecision to finish."

    async def it_lets_the_finish_tool_reject_a_decision(
        scripted_model_class: type[ScriptedModel], review: ReviewRefund
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("SubmitRefundDecision", order_id="B2", is_approved=True, reason="Customer asked")],
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=False, reason="Wrong order named")],
                [Say(text="We could not find order B2.")],
            ]
        )

        output = await review(scripted_model, "Refund B2.")

        assert output.decision == RefundDecision(order_id="A1", is_approved=False, reason="Wrong order named")
        assert scripted_model.sent_tool_results(1) == [
            SentToolResult(call_id="call_SubmitRefundDecision_B2_True_Customer asked", content="No order B2")
        ]

    async def it_refunds_an_approved_order_without_the_model_calling_a_refund_tool(
        scripted_model_class: type[ScriptedModel], review: ReviewRefund, order_repository: FakeOrderRepository
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                [Say(text="We have refunded order A1.")],
            ]
        )

        await review(scripted_model, "A1 arrived broken, please refund.")

        assert order_repository.refund_count == 1
        assert await order_repository.find("A1") == create_paid_order("A1").model_copy(update={"status": "REFUNDED"})

    async def it_does_not_refund_when_the_decision_is_a_rejection(
        scripted_model_class: type[ScriptedModel], review: ReviewRefund, order_repository: FakeOrderRepository
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=False, reason="No reason given")],
                [Say(text="We cannot refund order A1.")],
            ]
        )

        output = await review(scripted_model, "Refund A1.")

        assert order_repository.refund_count == 0
        assert output.reply == "We cannot refund order A1."

    async def it_writes_the_reply_from_the_request_and_the_decision_alone(
        scripted_model_class: type[ScriptedModel], review: ReviewRefund
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("GetOrder", order_id="A1")],
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                [Say(text="We have refunded order A1.")],
            ]
        )

        output = await review(scripted_model, "A1 arrived broken, please refund.")

        assert output.reply == "We have refunded order A1."
        assert scripted_model.sent_user_texts(2) == [
            "The customer wrote:\n\nA1 arrived broken, please refund.\n\n"
            + 'The decision:\n\n{"order_id":"A1","is_approved":true,"reason":"Arrived broken"}'
        ]
        assert scripted_model.sent_tool_call_ids(2) == []

    async def it_records_the_review_under_the_identifier_of_the_workflow(
        scripted_model_class: type[ScriptedModel],
        review: ReviewRefund,
        review_id: str,
        refund_review_repository: FakeRefundReviewRepository,
    ) -> None:
        scripted_model = scripted_model_class(
            [
                [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                [Say(text="We have refunded order A1.")],
            ]
        )

        await review(scripted_model, "A1 arrived broken, please refund.")

        assert refund_review_repository.saved == {
            review_id: RefundReviewRecord(review_id=review_id, order_id="A1", is_approved=True, reason="Arrived broken")
        }

    def describe_when_the_order_is_above_the_approval_limit() -> None:
        @pytest.fixture
        def order_repository() -> FakeOrderRepository:
            return FakeOrderRepository([create_order(order_id="A1", status="PAID", total_cents=50_000)])

        @pytest.fixture
        def scripted_model(scripted_model_class: type[ScriptedModel]) -> ScriptedModel:
            return scripted_model_class(
                [
                    [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                    [Say(text="Here is the outcome for order A1.")],
                ]
            )

        async def it_refunds_after_a_person_approves(
            scripted_model: ScriptedModel, review: ReviewRefund, order_repository: FakeOrderRepository
        ) -> None:
            output = await review(scripted_model, "A1 arrived broken, please refund.", is_approved_by_a_person=True)

            assert order_repository.refund_count == 1
            assert output.decision == RefundDecision(order_id="A1", is_approved=True, reason="Arrived broken")

        async def it_does_not_refund_when_a_person_rejects(
            scripted_model: ScriptedModel,
            review: ReviewRefund,
            review_id: str,
            order_repository: FakeOrderRepository,
            refund_review_repository: FakeRefundReviewRepository,
        ) -> None:
            output = await review(scripted_model, "A1 arrived broken, please refund.", is_approved_by_a_person=False)

            assert order_repository.refund_count == 0
            assert output.decision == RefundDecision(
                order_id="A1", is_approved=False, reason="The refund was not approved by a person"
            )
            assert refund_review_repository.saved[review_id].is_approved is False
            assert '"is_approved":false' in scripted_model.sent_user_texts(1)[0]

        async def it_does_not_refund_when_nobody_answers_in_time(
            scripted_model: ScriptedModel, review: ReviewRefund, order_repository: FakeOrderRepository
        ) -> None:
            output = await review(
                scripted_model, "A1 arrived broken, please refund.", approval_timeout=timedelta(seconds=1)
            )

            assert order_repository.refund_count == 0
            assert output.decision.is_approved is False

    def describe_when_the_reply_cannot_be_written() -> None:
        async def it_fails_with_the_refund_made_and_recorded(
            scripted_model_class: type[ScriptedModel],
            review: ReviewRefund,
            review_id: str,
            order_repository: FakeOrderRepository,
            refund_review_repository: FakeRefundReviewRepository,
        ) -> None:
            scripted_model = scripted_model_class(
                [
                    [use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")],
                    Reject(message="The prompt is too long"),
                ]
            )

            with pytest.raises(WorkflowFailureError):
                await review(scripted_model, "A1 arrived broken, please refund.")

            assert order_repository.refund_count == 1
            assert refund_review_repository.saved == {
                review_id: RefundReviewRecord(
                    review_id=review_id, order_id="A1", is_approved=True, reason="Arrived broken"
                )
            }

    def describe_when_the_refund_fails() -> None:
        @pytest.fixture
        def order_repository() -> FakeOrderRepository:
            return FakeFailingOrderRepository([create_paid_order("A1")])

        async def it_fails_after_one_attempt_and_records_nothing(
            scripted_model_class: type[ScriptedModel],
            review: ReviewRefund,
            order_repository: FakeOrderRepository,
            refund_review_repository: FakeRefundReviewRepository,
        ) -> None:
            scripted_model = scripted_model_class(
                [[use_tool("SubmitRefundDecision", order_id="A1", is_approved=True, reason="Arrived broken")]]
            )

            with pytest.raises(WorkflowFailureError) as failure:
                await review(scripted_model, "A1 arrived broken, please refund.")

            assert isinstance(failure.value.cause, ActivityError)
            assert order_repository.refund_count == 1
            assert len(scripted_model.requests) == 1
            assert refund_review_repository.save_count == 0
