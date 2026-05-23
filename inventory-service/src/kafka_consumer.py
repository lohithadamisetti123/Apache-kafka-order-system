import json
import time
from kafka import KafkaConsumer, KafkaProducer
from .config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS,
    KAFKA_TOPIC_INVENTORY_UPDATED,
    KAFKA_TOPIC_ORDER_FAILED,
    KAFKA_TOPIC_DLQ_INVENTORY,
    CONSUMER_GROUP_ID,
)
from .database import SessionLocal
from .inventory_logic import deduct_inventory_idempotently

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def consume_order_created_events():
    consumer = KafkaConsumer(
        KAFKA_TOPIC_ORDERS,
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
            event_id = event["event_id"]
            order_id = event["order_id"]
            items = event["items"]

            retries = 0
            max_retries = 3
            backoff = 1

            while retries <= max_retries:
                try:
                    success = deduct_inventory_idempotently(db, order_id, items, event_id)
                    if success:
                        producer.send(
                            KAFKA_TOPIC_INVENTORY_UPDATED,
                            key=event_id.encode("utf-8"),
                            value={"event_id": event_id, "order_id": order_id},
                        )
                    else:
                        producer.send(
                            KAFKA_TOPIC_ORDER_FAILED,
                            key=event_id.encode("utf-8"),
                            value={
                                "event_id": event_id,
                                "order_id": order_id,
                                "reason": "Insufficient stock",
                            },
                        )
                    producer.flush()
                    break
                except Exception as e:  # transient
                    retries += 1
                    if retries > max_retries:
                        producer.send(
                            KAFKA_TOPIC_DLQ_INVENTORY,
                            key=event_id.encode("utf-8"),
                            value={"event": event, "error": str(e)},
                        )
                        producer.flush()
                        break
                    time.sleep(backoff)
                    backoff *= 2
        finally:
            db.close()
