from typing import Protocol

from demo.types import RefundReviewRecord


class RefundReviewRepository(Protocol):
    async def save(self, refund_review_record: RefundReviewRecord) -> None: ...
