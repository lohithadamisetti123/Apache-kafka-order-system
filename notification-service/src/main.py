import threading
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from .kafka_consumer import consume_notification_events

app = FastAPI(title="Notification Service", version="1.0.0")

@app.on_event("startup")
def startup_event():
    thread = threading.Thread(target=consume_notification_events, daemon=True)
    thread.start()

@app.get("/health")
def health():
    return JSONResponse({"status": "ok"})
