import uuid
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from sqlalchemy import select
from datetime import datetime
from .database import get_db
from .models import Order, OrderStatus, OutboxEvent
from .schemas import CreateOrderRequest, OrderResponse

router = APIRouter(prefix="/api/orders", tags=["orders"])

@router.post("", status_code=202)
def create_order(payload: CreateOrderRequest, db: Session = Depends(get_db)):
    if not payload.items:
        raise HTTPException(status_code=400, detail="Items cannot be empty")

    order_id = str(uuid.uuid4())
    event_id = str(uuid.uuid4())
    now = datetime.utcnow()

    order = Order(
        id=order_id,
        user_id=payload.user_id,
        items=[item.model_dump() for item in payload.items],
        status=OrderStatus.PENDING,
        created_at=now,
        updated_at=now,
        event_id=event_id,
    )

    event_payload = {
        "event_id": event_id,
        "order_id": order_id,
        "user_id": payload.user_id,
        "items": [item.model_dump() for item in payload.items],
        "created_at": now.isoformat(),
    }

    outbox_event = OutboxEvent(
        id=event_id,
        aggregate_type="Order",
        aggregate_id=order_id,
        event_type="OrderCreated",
        payload=event_payload,
        created_at=now,
        processed=False,
    )

    try:
        db.add(order)
        db.add(outbox_event)
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(status_code=500, detail="Failed to create order")

    return {"order_id": order_id, "status": order.status.value}

@router.get("/{order_id}", response_model=OrderResponse)
def get_order(order_id: str, db: Session = Depends(get_db)):
    stmt = select(Order).where(Order.id == order_id)
    order = db.execute(stmt).scalar_one_or_none()
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")

    return OrderResponse(
        order_id=order.id,
        status=order.status.value,
        items=order.items,
        created_at=order.created_at.isoformat(),
        updated_at=order.updated_at.isoformat(),
    )
