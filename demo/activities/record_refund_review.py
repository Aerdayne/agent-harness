from typing import ClassVar, override

from demo.repositories.refund_review_repository import RefundReviewRepository
from demo.types import RefundReviewRecord
from harness.temporal.base_activity import BaseActivity
from harness.temporal.base_input import BaseInput
from harness.temporal.task_queues import TaskQueue


class RecordRefundReviewInput(BaseInput):
    refund_review_record: RefundReviewRecord


class RecordRefundReview(BaseActivity[RecordRefundReviewInput, None]):
    task_queue: ClassVar[TaskQueue] = TaskQueue.WITHIN_1_MINUTE

    _refund_review_repository: RefundReviewRepository

    def __init__(self, refund_review_repository: RefundReviewRepository) -> None:
        self._refund_review_repository = refund_review_repository

    @override
    async def execute(self, input: RecordRefundReviewInput) -> None:
        await self._refund_review_repository.save(input.refund_review_record)
