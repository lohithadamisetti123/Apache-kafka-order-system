from sqlalchemy.orm import declarative_base
from sqlalchemy import Column, String, DateTime
from datetime import datetime

Base = declarative_base()

class ProcessedEvent(Base):
    __tablename__ = "processed_events"
    consumer_id = Column(String(64), primary_key=True)
    event_id = Column(String(36), primary_key=True)
    processed_at = Column(DateTime, nullable=False, default=datetime.utcnow)
