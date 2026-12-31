from pydantic import BaseModel


class Order(BaseModel):
    order_id: str
    status: str
    total_cents: int


class RefundReviewRecord(BaseModel):
    review_id: str
    order_id: str
    is_approved: bool
    reason: str
