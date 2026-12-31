from demo.types import Order


def create_order(*, order_id: str, status: str, total_cents: int) -> Order:
    return Order(order_id=order_id, status=status, total_cents=total_cents)


def create_paid_order(order_id: str) -> Order:
    return create_order(order_id=order_id, status="PAID", total_cents=4200)


def create_refunded_order(order_id: str) -> Order:
    return create_order(order_id=order_id, status="REFUNDED", total_cents=4200)
