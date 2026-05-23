from sqlalchemy.orm import declarative_base
from sqlalchemy import Column, String, Integer, DateTime, JSON, Enum
from datetime import datetime
import enum

Base = declarative_base()

class Inventory(Base):
    __tablename__ = "inventory"
    sku = Column(String(64), primary_key=True)
    name = Column(String(255), nullable=False)
    stock = Column(Integer, nullable=False)
    last_updated_at = Column(DateTime, nullable=False, default=datetime.utcnow)

class OrderStatus(str, enum.Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"

class Order(Base):
    __tablename__ = "orders"
    id = Column(String(36), primary_key=True)
    user_id = Column(String(36), nullable=False)
    items = Column(JSON, nullable=False)
    status = Column(Enum(OrderStatus), nullable=False)
    created_at = Column(DateTime, nullable=False)
    updated_at = Column(DateTime, nullable=False)
    event_id = Column(String(36), nullable=False)

class ProcessedEvent(Base):
    __tablename__ = "processed_events"
    consumer_id = Column(String(64), primary_key=True)
    event_id = Column(String(36), primary_key=True)
    processed_at = Column(DateTime, nullable=False, default=datetime.utcnow)
