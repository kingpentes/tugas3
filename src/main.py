from contextlib import asynccontextmanager
import asyncio
from fastapi import FastAPI, Query
from typing import Union, List
from src.models import Event, Stats
from src.store import init_db, get_events, get_stats, record_received
from src.pubsub import get_event_queue, reset_event_queue, event_worker

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    # Reset and create a fresh queue for this event loop
    reset_event_queue()
    queue = get_event_queue()
    # Start the consumer worker in the background
    worker_task = asyncio.create_task(event_worker())
    yield
    # Wait for the queue to finish processing before shutting down
    await queue.join()
    worker_task.cancel()
    try:
        await worker_task
    except asyncio.CancelledError:
        pass

app = FastAPI(title="Pub-Sub Log Aggregator", lifespan=lifespan)

@app.post("/publish")
async def publish_event(payload: Union[Event, List[Event]]):
    events = payload if isinstance(payload, list) else [payload]
    record_received(len(events))
    
    queue = get_event_queue()
    for event in events:
        await queue.put(event)
        
    return {"message": f"Successfully queued {len(events)} events"}

@app.get("/events")
def list_events(topic: str = Query(None)):
    return get_events(topic)

@app.get("/stats", response_model=Stats)
def fetch_stats():
    return get_stats()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("src.main:app", host="0.0.0.0", port=8080)
