from demo.types import RefundReviewRecord


class FakeRefundReviewRepository:
    save_count: int
    saved: dict[str, RefundReviewRecord]

    def __init__(self) -> None:
        self.save_count = 0
        self.saved = {}

    async def save(self, refund_review_record: RefundReviewRecord) -> None:
        self.save_count += 1
        self.saved[refund_review_record.review_id] = refund_review_record
