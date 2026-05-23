from sqlalchemy.orm import Session
from sqlalchemy import select, update
from datetime import datetime
from .models import Inventory, Order, ProcessedEvent, OrderStatus
from .config import CONSUMER_GROUP_ID

def has_processed_event(db: Session, event_id: str) -> bool:
    stmt = select(ProcessedEvent).where(
        ProcessedEvent.consumer_id == CONSUMER_GROUP_ID,
        ProcessedEvent.event_id == event_id,
    )
    return db.execute(stmt).scalar_one_or_none() is not None

def mark_event_processed(db: Session, event_id: str):
    pe = ProcessedEvent(
        consumer_id=CONSUMER_GROUP_ID,
        event_id=event_id,
        processed_at=datetime.utcnow(),
    )
    db.add(pe)
    db.commit()

def deduct_inventory_idempotently(db: Session, order_id: str, items: list, event_id: str) -> bool:
    if has_processed_event(db, event_id):
        return True

    stmt = select(Order).where(Order.id == order_id)
    order = db.execute(stmt).scalar_one_or_none()
    if not order:
        return False

    # Check stock
    for item in items:
        sku = item["sku"]
        qty = int(item["quantity"])
        inv = db.execute(select(Inventory).where(Inventory.sku == sku)).scalar_one_or_none()
        if not inv or inv.stock < qty:
            db.execute(
                update(Order)
                .where(Order.id == order_id)
                .values(status=OrderStatus.FAILED, updated_at=datetime.utcnow())
            )
            db.commit()
            mark_event_processed(db, event_id)
            return False

    # Deduct stock
    for item in items:
        sku = item["sku"]
        qty = int(item["quantity"])
        inv = db.execute(select(Inventory).where(Inventory.sku == sku)).scalar_one()
        inv.stock -= qty
        inv.last_updated_at = datetime.utcnow()
        db.add(inv)

    db.execute(
        update(Order)
        .where(Order.id == order_id)
        .values(status=OrderStatus.PROCESSING, updated_at=datetime.utcnow())
    )
    db.commit()
    mark_event_processed(db, event_id)
    return True
