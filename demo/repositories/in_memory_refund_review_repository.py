from demo.types import RefundReviewRecord


class InMemoryRefundReviewRepository:
    _refund_review_records: dict[str, RefundReviewRecord]

    def __init__(self) -> None:
        self._refund_review_records = {}

    async def save(self, refund_review_record: RefundReviewRecord) -> None:
        self._refund_review_records[refund_review_record.review_id] = refund_review_record
