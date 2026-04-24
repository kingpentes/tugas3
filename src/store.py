import sqlite3
import json
import os
import time
import threading
from typing import List, Dict, Any, Tuple
from src.models import Event

DB_PATH = os.getenv("DB_PATH", "dedup.db")
START_TIME = time.time()

# Thread-local storage for reusing connections within the same thread
_local = threading.local()

def _connect():
    """Get or create a SQLite connection for the current thread.
    Reuses the connection to avoid the overhead of opening a new one per query."""
    if not hasattr(_local, 'conn') or _local.conn is None:
        conn = sqlite3.connect(DB_PATH, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        _local.conn = conn
    return _local.conn

def close_connection():
    """Close the thread-local connection (used in tests cleanup)."""
    if hasattr(_local, 'conn') and _local.conn is not None:
        try:
            _local.conn.close()
        except Exception:
            pass
        _local.conn = None

def init_db():
    conn = _connect()
    cursor = conn.cursor()
    # Table to store unique events
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            topic TEXT NOT NULL,
            event_id TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            source TEXT NOT NULL,
            payload TEXT NOT NULL,
            UNIQUE(topic, event_id)
        )
    """)
    # Table to store stats/counters (simple key-value)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stats (
            key TEXT PRIMARY KEY,
            value INTEGER NOT NULL
        )
    """)
    
    # Initialize stats if not exist
    cursor.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('received', 0)")
    cursor.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('unique_processed', 0)")
    cursor.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('duplicate_dropped', 0)")
    
    conn.commit()

def increment_stat(key: str, count: int = 1):
    conn = _connect()
    conn.execute("UPDATE stats SET value = value + ? WHERE key = ?", (count, key))
    conn.commit()

def insert_event_if_unique(event: Event) -> bool:
    """Returns True if the event was inserted (unique), False if duplicate.
    Uses a single transaction for both insert and stat update to reduce overhead."""
    conn = _connect()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "INSERT INTO events (topic, event_id, timestamp, source, payload) VALUES (?, ?, ?, ?, ?)",
            (event.topic, event.event_id, event.timestamp.isoformat(), event.source, json.dumps(event.payload))
        )
        cursor.execute("UPDATE stats SET value = value + 1 WHERE key = 'unique_processed'")
        conn.commit()
        return True
    except sqlite3.IntegrityError:
        conn.rollback()
        cursor = conn.cursor()
        cursor.execute("UPDATE stats SET value = value + 1 WHERE key = 'duplicate_dropped'")
        conn.commit()
        return False

def record_received(count: int = 1):
    increment_stat('received', count)

def get_events(topic: str = None) -> List[Dict[str, Any]]:
    conn = _connect()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    if topic:
        cursor.execute("SELECT * FROM events WHERE topic = ? ORDER BY id ASC", (topic,))
    else:
        cursor.execute("SELECT * FROM events ORDER BY id ASC")
        
    rows = cursor.fetchall()
    conn.row_factory = None  # Reset for other queries
    result = []
    for row in rows:
        result.append({
            "topic": row["topic"],
            "event_id": row["event_id"],
            "timestamp": row["timestamp"],
            "source": row["source"],
            "payload": json.loads(row["payload"])
        })
    return result

def get_stats() -> Dict[str, Any]:
    conn = _connect()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    
    cursor.execute("SELECT key, value FROM stats")
    stats_rows = cursor.fetchall()
    stats_dict = {row["key"]: row["value"] for row in stats_rows}
    
    cursor.execute("SELECT DISTINCT topic FROM events")
    topics = [row["topic"] for row in cursor.fetchall()]
    conn.row_factory = None  # Reset for other queries
    
    return {
        "received": stats_dict.get("received", 0),
        "unique_processed": stats_dict.get("unique_processed", 0),
        "duplicate_dropped": stats_dict.get("duplicate_dropped", 0),
        "topics": topics,
        "uptime": time.time() - START_TIME
    }
