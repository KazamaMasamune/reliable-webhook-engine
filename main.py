"""FastAPI layer. All real logic lives in engine.py - this file is thin.

Run:  uvicorn main:app --reload
Docs: http://127.0.0.1:8000/docs
"""
import os

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from engine import WebhookEngine

app = FastAPI(title="Reliable Webhook Delivery Engine")
engine = WebhookEngine(
    db_path=os.environ.get("WEBHOOK_DB", "webhooks.db"),
    secret=os.environ.get("WEBHOOK_SECRET", "dev-secret"),
)


class EventIn(BaseModel):
    url: str
    payload: dict
    idempotency_key: str | None = None


@app.post("/events", status_code=202)
def submit_event(body: EventIn):
    event, created = engine.submit(body.url, body.payload, body.idempotency_key)
    return {"id": event["id"], "status": event["status"], "created": created}


@app.get("/events/{event_id}")
def get_event(event_id: str):
    event = engine.get(event_id)
    if event is None:
        raise HTTPException(404, "event not found")
    return event


@app.get("/events")
def list_events(status: str | None = None):
    return engine.list_events(status)


@app.post("/process")
def process():
    """Run one worker pass. In production this would be a loop / cron / queue worker."""
    return {"processed": engine.process_due()}
