import asyncio
import logging
from src.models import Event
from src.store import insert_event_if_unique

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Queue is created lazily per event loop to avoid binding issues in tests
event_queue: asyncio.Queue = None

def get_event_queue() -> asyncio.Queue:
    """Get or create the event queue for the current event loop."""
    global event_queue
    if event_queue is None:
        event_queue = asyncio.Queue()
    return event_queue

def reset_event_queue():
    """Reset the queue (used between tests to avoid event loop conflicts)."""
    global event_queue
    event_queue = None

async def event_worker():
    queue = get_event_queue()
    logger.info("Starting event consumer worker...")
    while True:
        event = await queue.get()
        try:
            is_unique = insert_event_if_unique(event)
            if not is_unique:
                logger.warning(f"Duplicate event detected and dropped: topic={event.topic}, event_id={event.event_id}")
            else:
                logger.info(f"Event processed successfully: topic={event.topic}, event_id={event.event_id}")
        except Exception as e:
            logger.error(f"Error processing event: {e}")
        finally:
            queue.task_done()
