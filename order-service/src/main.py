import threading
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from .api_orders import router as orders_router
from .kafka_producer import process_outbox_events

app = FastAPI(title="Order Service", version="1.0.0")

@app.on_event("startup")
def startup_event():
    thread = threading.Thread(target=process_outbox_events, daemon=True)
    thread.start()

@app.get("/health")
def health():
    return JSONResponse({"status": "ok"})

app.include_router(orders_router)
