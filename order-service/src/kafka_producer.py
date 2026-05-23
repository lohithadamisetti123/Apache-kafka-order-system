import json
from kafka import KafkaProducer
from .config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_ORDERS
from .database import SessionLocal
from .models import OutboxEvent
from sqlalchemy import select
from datetime import datetime
import time

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def publish_order_created_event(order_data: dict, event_id: str):
    producer.send(
        KAFKA_TOPIC_ORDERS,
        key=event_id.encode("utf-8"),
        value=order_data,
    )
    producer.flush()

def process_outbox_events():
    db = SessionLocal()
    try:
        while True:
            stmt = select(OutboxEvent).where(OutboxEvent.processed == False)  # noqa: E712
            events = db.execute(stmt).scalars().all()
            for event in events:
                if event.event_type == "OrderCreated":
                    publish_order_created_event(event.payload, event.id)
                    event.processed = True
                    event.created_at = event.created_at or datetime.utcnow()
                    db.add(event)
                    db.commit()
            time.sleep(2)
    finally:
        db.close()
