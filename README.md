# Apache Kafka Order System – Event-Driven Microservices

A microservices-based order management system built with **FastAPI**, **Apache Kafka**, **MySQL**, and **Docker**, demonstrating an **event-driven architecture (EDA)** with idempotent consumers, dead-letter queues (DLQs), and asynchronous inter-service communication.

## 🎯 Project Goals

- Demonstrate a clean **event-driven architecture** using Apache Kafka.
- Implement **asynchronous communication** between order, inventory, and notification services.
- Use **idempotent consumers** to avoid duplicate processing.
- Provide **dead-letter queues (DLQs)** for failed events.
- Containerize everything with **Docker Compose** for easy local development and deployment.

---

## 🏗️ Architecture Overview

```
+----------------+       POST /api/orders       +----------------+
|  Order Service | ---------------------------> |     MySQL      |
|  (FastAPI)     |                             +----------------+
+-------+--------+
        |
        |  OrderCreated event (JSON)
        v
+----------------+       InventoryUpdated      +----------------+
|    Kafka       | --------------------------> | Inventory svc  |
| (orders topic) |  (inventory-updated topic) |  (FastAPI)     |
+----------------+                             +-------+--------+
                                                     |
                                                     | Event
                                                     v
                                            +----------------+
                                            | Notification   |
                                            |     svc        |
                                            |   (FastAPI)    |
                                            +----------------+
```

### Main Kafka Topics

- `orders` – Order events (OrderCreated)
- `inventory-updated` – Inventory update events
- `order-failed` – Failed order events
- `notification-dlq` – Dead-letter queue for notification failures
- `inventory-dlq` – Dead-letter queue for inventory failures
- `__consumer_offsets` – Kafka internal consumer group offsets

---

## 🛠️ Tech Stack

| Layer              | Technology                      |
|--------------------|---------------------------------|
| Language           | Python 3.11                     |
| Web Framework      | FastAPI + Uvicorn               |
| Database           | MySQL 8.0                       |
| Message Broker     | Apache Kafka 7.6.0 (Confluent)  |
| Coordination       | Zookeeper                       |
| Containerization   | Docker + Docker Compose         |
| Testing            | pytest (optional)               |

---

## 🚀 Getting Started

### Prerequisites

- Docker & Docker Compose
- Git
- (Optional) Python 3.11+ for local development

### 1. Clone the Repository

```bash
git clone https://github.com/lohithadamisetti123/Apache-kafka-order-system.git
cd Apache-kafka-order-system
```

### 2. Environment Variables

Create a `.env` file in the root directory (or use the existing one):

```env
# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# Order Service
ORDER_SERVICE_PORT=8080
DATABASE_URL=mysql+pymysql://user:password@mysql:3306/orderdb

# Inventory Service
INVENTORY_SERVICE_PORT=8081

# Notification Service
NOTIFICATION_SERVICE_PORT=8082
```

Adjust as needed for your environment.

### 3. Start All Services

```bash
docker-compose up --build
```

This will start:

- Zookeeper
- Kafka
- MySQL
- Order Service (port 8080)
- Inventory Service (port 8081)
- Notification Service (port 8082)

Wait until all services show `Application startup complete` and `Uvicorn running`.

---

## 🧪 API Endpoints

### Order Service (port 8080)

#### Create an Order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user-123",
    "items": [
      {"sku": "SKU-1", "quantity": 2},
      {"sku": "SKU-2", "quantity": 1}
    ]
  }'
```

Response:

```json
{
  "order_id": "6da9ee71-e4db-4298-93e0-05b68c3ea144",
  "status": "PENDING"
}
```

#### Get Order by ID

```bash
curl http://localhost:8080/api/orders/6da9ee71-e4db-4298-93e0-05b68c3ea144
```

Response:

```json
{
  "order_id": "6da9ee71-e4db-4298-93e0-05b68c3ea144",
  "status": "PENDING",
  "items": [
    {"sku": "SKU-1", "quantity": 2},
    {"sku": "SKU-2", "quantity": 1}
  ],
  "created_at": "2026-05-28T14:54:12",
  "updated_at": "2026-05-28T14:54:12"
}
```

#### Health Check

```bash
curl http://localhost:8080/health
```

Response:

```json
{"status":"ok"}
```

### Inventory Service (port 8081)

#### Health Check

```bash
curl http://localhost:8081/health
```

### Notification Service (port 8082)

#### Health Check

```bash
curl http://localhost:8082/health
```

---

## 📦 Kafka Topics & Events

### OrderCreated Event (topic: `orders`)

```json
{
  "order_id": "6da9ee71-e4db-4298-93e0-05b68c3ea144",
  "user_id": "user-123",
  "items": [
    {"sku": "SKU-1", "quantity": 2},
    {"sku": "SKU-2", "quantity": 1}
  ],
  "event_id": "2fe7edaf-299d-494c-97c0-f4bf30f30373",
  "created_at": "2026-05-28T14:54:12.730745"
}
```

### InventoryUpdated Event (topic: `inventory-updated`)

```json
{
  "order_id": "6da9ee71-e4db-4298-93e0-05b68c3ea144",
  "event_id": "2fe7edaf-299d-494c-97c0-f4bf30f30373"
}
```

### List Kafka Topics

```bash
docker exec -it apache-kafka-order-system-kafka-1 \
  bash -lc "kafka-topics --bootstrap-server kafka:9092 --list"
```

Expected output:

```text
__consumer_offsets
inventory-updated
order-failed
orders
```

---

## 🔍 Observability & Logs

### View All Logs

```bash
docker-compose logs -f
```

### View Specific Service Logs

```bash
docker-compose logs -f order-service
docker-compose logs -f inventory-service
docker-compose logs -f notification-service
```

### Consume Messages from Kafka Topics

```bash
# Consume from orders topic
docker exec -it apache-kafka-order-system-kafka-1 \
  bash -lc "kafka-console-consumer --bootstrap-server kafka:9092 \
  --topic orders --from-beginning --timeout-ms 10000"
```

---

## 🧩 Key Design Decisions

### Event-Driven Communication

- Services **do not call each other directly** via HTTP.
- They communicate via **events** published to Kafka.
- This ensures **loose coupling** and better resilience.

### Idempotent Consumers

- Each consumer uses `event_id` to detect and ignore duplicate events.
- Prevents multiple processing of the same event due to retries or network issues.

### Dead-Letter Queues (DLQs)

- Failed events are sent to DLQ topics (`notification-dlq`, `inventory-dlq`).
- Allows manual inspection and replay without blocking the main flow.

### Database-per-Service Pattern

- Each service has its own database schema.
- Order service owns the `orders` table.
- Inventory service manages its own inventory data.

---

## 🧪 Testing (Optional)

If tests are implemented:

```bash
# Run tests in order-service
docker-compose exec order-service pytest

# Run tests in inventory-service
docker-compose exec inventory-service pytest

# Run tests in notification-service
docker-compose exec notification-service pytest
```

---

## 🧹 Cleanup

To stop and remove all containers and volumes:

```bash
docker-compose down -v
```

To remove only containers:

```bash
docker-compose down
```

---

## 📁 Project Structure

```text
Apache-kafka-order-system/
├── docker-compose.yml
├── .env
├── sql/
│   └── init.sql
├── order-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py
│       ├── models.py
│       ├── schemas.py
│       └── consumption/
│           └── consumer.py
├── inventory-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py
│       ├── models.py
│       ├── schemas.py
│       └── consumption/
│           └── consumer.py
├── notification-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/
│       ├── main.py
│       └── consumption/
│           └── consumer.py
└── README.md
```

---

## ✅ How to Verify Everything Works

1. All containers are running:

   ```bash
   docker ps
   ```

2. Health endpoints return OK:

   ```bash
   curl http://localhost:8080/health
   curl http://localhost:8081/health
   curl http://localhost:8082/health
   ```

3. Create an order and check status:

   ```bash
   curl -X POST http://localhost:8080/api/orders \
     -H "Content-Type: application/json" \
     -d '{"user_id":"user-123","items":[{"sku":"SKU-1","quantity":1}]}'

   curl http://localhost:8080/api/orders/<order_id>
   ```

4. Check Kafka topics:

   ```bash
   docker exec -it apache-kafka-order-system-kafka-1 \
     bash -lc "kafka-topics --bootstrap-server kafka:9092 --list"
   ```

5. Check notification logs:

   ```bash
   docker-compose logs -f notification-service
   ```

You should see `[Notification] topic=orders` and `[Notification] topic=inventory-updated` entries.

---

## 📝 Notes

- The `version` field in `docker-compose.yml` is obsolete in newer Docker Compose versions but harmless.
- Zookeeper logs about “Unable to read additional data from client” are normal and do not indicate problems.
- Container health status may show as “unhealthy” during startup; this is expected and resolves once services are fully ready.
