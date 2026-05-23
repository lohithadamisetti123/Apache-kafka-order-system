import threading
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from .kafka_consumer import consume_order_created_events

app = FastAPI(title="Inventory Service", version="1.0.0")

@app.on_event("startup")
def startup_event():
    thread = threading.Thread(target=consume_order_created_events, daemon=True)
    thread.start()

@app.get("/health")
def health():
    return JSONResponse({"status": "ok"})
