import json
import time
from kafka import KafkaConsumer, KafkaProducer
from sqlalchemy import select
from datetime import datetime
from .config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS,
    KAFKA_TOPIC_INVENTORY_UPDATED,
    KAFKA_TOPIC_ORDER_FAILED,
    KAFKA_TOPIC_DLQ_NOTIFICATION,
    CONSUMER_GROUP_ID,
)
from .database import SessionLocal
from .models import ProcessedEvent

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def _has_processed(db, event_id: str) -> bool:
    stmt = select(ProcessedEvent).where(
        ProcessedEvent.consumer_id == CONSUMER_GROUP_ID,
        ProcessedEvent.event_id == event_id,
    )
    return db.execute(stmt).scalar_one_or_none() is not None

def _mark_processed(db, event_id: str):
    pe = ProcessedEvent(
        consumer_id=CONSUMER_GROUP_ID,
        event_id=event_id,
        processed_at=datetime.utcnow(),
    )
    db.add(pe)
    db.commit()

def _consume_topic(topic: str):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    for message in consumer:
        db = SessionLocal()
        try:
            event = message.value
            event_id = event.get("event_id") or str(message.offset)
            if _has_processed(db, event_id):
                db.close()
                continue

            retries = 0
            max_retries = 3
            backoff = 1

            while retries <= max_retries:
                try:
                    print(
                        f"[Notification] topic={topic} event_id={event_id} payload={event}",
                        flush=True,
                    )
                    _mark_processed(db, event_id)
                    break
                except Exception as e:
                    retries += 1
                    if retries > max_retries:
                        producer.send(
                            KAFKA_TOPIC_DLQ_NOTIFICATION,
                            key=str(event_id).encode("utf-8"),
                            value={"event": event, "error": str(e)},
                        )
                        producer.flush()
                        break
                    time.sleep(backoff)
                    backoff *= 2
        finally:
            db.close()

def consume_notification_events():
    import threading
    topics = [
        KAFKA_TOPIC_ORDERS,
        KAFKA_TOPIC_INVENTORY_UPDATED,
        KAFKA_TOPIC_ORDER_FAILED,
    ]
    for t in topics:
        thread = threading.Thread(target=_consume_topic, args=(t,), daemon=True)
        thread.start()
