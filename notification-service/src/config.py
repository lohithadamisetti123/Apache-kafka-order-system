import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "orders")
KAFKA_TOPIC_INVENTORY_UPDATED = os.getenv("KAFKA_TOPIC_INVENTORY_UPDATED", "inventory-updated")
KAFKA_TOPIC_ORDER_FAILED = os.getenv("KAFKA_TOPIC_ORDER_FAILED", "order-failed")
KAFKA_TOPIC_DLQ_NOTIFICATION = os.getenv("KAFKA_TOPIC_DLQ_NOTIFICATION", "notification-dlq")

CONSUMER_GROUP_ID = "notification-service-group"

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "orderdb")
MYSQL_USER = os.getenv("MYSQL_USER", "user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "password")
