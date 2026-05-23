from pydantic import BaseModel, Field, conint
from typing import List

class OrderItem(BaseModel):
    sku: str = Field(..., min_length=1)
    quantity: conint(gt=0)

class CreateOrderRequest(BaseModel):
    user_id: str = Field(..., min_length=1)
    items: List[OrderItem]

class OrderResponse(BaseModel):
    order_id: str
    status: str
    items: list
    created_at: str
    updated_at: str
