# Order Service API Docs

## POST /api/orders

Create a new order.

Request body:
```json
{
  "user_id": "uuid-or-string",
  "items": [
    { "sku": "SKU-1", "quantity": 2 },
    { "sku": "SKU-2", "quantity": 1 }
  ]
}
```

Responses:
- 202 Accepted:
```json
{
  "order_id": "generated-uuid",
  "status": "PENDING"
}
```

- 400 Bad Request: invalid payload
- 500 Internal Server Error: failed to persist order

## GET /api/orders/{orderId}

Get an order by ID.

Response 200 OK:
```json
{
  "order_id": "uuid",
  "status": "PENDING|PROCESSING|COMPLETED|FAILED",
  "items": [...],
  "created_at": "ISO8601",
  "updated_at": "ISO8601"
}
```

Response 404 Not Found: unknown order.
