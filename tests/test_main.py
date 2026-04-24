import pytest
import time
from fastapi.testclient import TestClient
import os
import sqlite3

# Set test DB path before importing app
os.environ["DB_PATH"] = "test_dedup.db"

from src.main import app
from src.store import init_db, insert_event_if_unique, get_stats, get_events, DB_PATH, _connect, close_connection
from src.pubsub import reset_event_queue
from src.models import Event
from datetime import datetime


def _reset_db():
    """Clear all data from the database tables instead of deleting the file.
    This avoids Windows file locking issues with SQLite WAL mode."""
    init_db()  # Ensure tables exist
    conn = _connect()
    conn.execute("DELETE FROM events")
    conn.execute("DELETE FROM stats")
    conn.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('received', 0)")
    conn.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('unique_processed', 0)")
    conn.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('duplicate_dropped', 0)")
    conn.commit()


@pytest.fixture(autouse=True)
def setup_teardown():
    # Reset queue and DB before each test
    reset_event_queue()
    _reset_db()

    yield

    # Reset queue and close connections after test
    reset_event_queue()
    close_connection()


# ============================================================
# Test 1: Publish single event — basic API functionality
# ============================================================
def test_publish_single_event():
    """Verifikasi publish single event berhasil dan response benar."""
    with TestClient(app) as client:
        event = {
            "topic": "test_topic",
            "event_id": "event-1",
            "timestamp": "2023-01-01T12:00:00Z",
            "source": "test_source",
            "payload": {"key": "value"}
        }
        response = client.post("/publish", json=event)
        assert response.status_code == 200
        assert "Successfully queued 1 events" in response.json()["message"]


# ============================================================
# Test 2: Deduplication & idempotency — core requirement
# ============================================================
def test_deduplication_and_idempotency():
    """Kirim event duplikat 3x, pastikan hanya 1x diproses."""
    with TestClient(app) as client:
        event = {
            "topic": "test_topic",
            "event_id": "event-2",
            "timestamp": "2023-01-01T12:00:00Z",
            "source": "test_source",
            "payload": {"key": "value"}
        }
        # Send 3 times (simulating at-least-once delivery)
        client.post("/publish", json=event)
        client.post("/publish", json=event)
        client.post("/publish", json=event)

        # Give worker a moment to process the queue
        time.sleep(0.5)

        # Check stats — received=3, unique=1, dropped=2
        stats = client.get("/stats").json()
        assert stats["received"] == 3
        assert stats["unique_processed"] == 1
        assert stats["duplicate_dropped"] == 2

        # Check events — only 1 event stored
        events = client.get("/events").json()
        assert len(events) == 1
        assert events[0]["event_id"] == "event-2"


# ============================================================
# Test 3: GET /events filter by topic
# ============================================================
def test_get_events_by_topic():
    """Verifikasi filter topic pada GET /events."""
    with TestClient(app) as client:
        event1 = {"topic": "t1", "event_id": "e1", "timestamp": "2023-01-01T12:00:00Z", "source": "s1", "payload": {}}
        event2 = {"topic": "t2", "event_id": "e2", "timestamp": "2023-01-01T12:00:00Z", "source": "s2", "payload": {}}

        client.post("/publish", json=[event1, event2])

        time.sleep(0.5)

        res = client.get("/events?topic=t1").json()
        assert len(res) == 1
        assert res[0]["topic"] == "t1"

        # Also verify all events returned without filter
        all_events = client.get("/events").json()
        assert len(all_events) == 2


# ============================================================
# Test 4: Validasi skema event — missing fields & invalid data
# ============================================================
def test_invalid_schema():
    """Event tanpa event_id atau timestamp invalid harus ditolak 422."""
    with TestClient(app) as client:
        # Missing event_id
        invalid_event = {
            "topic": "test_topic",
            "timestamp": "2023-01-01T12:00:00Z",
            "source": "test_source",
            "payload": {}
        }
        response = client.post("/publish", json=invalid_event)
        assert response.status_code == 422  # Unprocessable Entity

        # Missing topic
        invalid_event2 = {
            "event_id": "e1",
            "timestamp": "2023-01-01T12:00:00Z",
            "source": "test_source",
            "payload": {}
        }
        response2 = client.post("/publish", json=invalid_event2)
        assert response2.status_code == 422

        # Invalid timestamp format
        invalid_event3 = {
            "topic": "test_topic",
            "event_id": "e1",
            "timestamp": "not-a-date",
            "source": "test_source",
            "payload": {}
        }
        response3 = client.post("/publish", json=invalid_event3)
        assert response3.status_code == 422


# ============================================================
# Test 5: GET /stats konsisten dengan data
# ============================================================
def test_stats_consistency():
    """Verifikasi GET /stats menampilkan data yang konsisten."""
    with TestClient(app) as client:
        # Initially, stats should be zero
        stats_before = client.get("/stats").json()
        assert stats_before["received"] == 0
        assert stats_before["unique_processed"] == 0
        assert stats_before["duplicate_dropped"] == 0
        assert stats_before["topics"] == []
        assert "uptime" in stats_before
        assert stats_before["uptime"] >= 0

        # Publish events to two different topics
        events = [
            {"topic": "logs", "event_id": "l1", "timestamp": "2023-01-01T12:00:00Z", "source": "s1", "payload": {}},
            {"topic": "logs", "event_id": "l2", "timestamp": "2023-01-01T12:00:01Z", "source": "s1", "payload": {}},
            {"topic": "metrics", "event_id": "m1", "timestamp": "2023-01-01T12:00:02Z", "source": "s2", "payload": {}},
        ]
        client.post("/publish", json=events)

        time.sleep(0.5)

        stats_after = client.get("/stats").json()
        assert stats_after["received"] == 3
        assert stats_after["unique_processed"] == 3
        assert stats_after["duplicate_dropped"] == 0
        assert sorted(stats_after["topics"]) == ["logs", "metrics"]


# ============================================================
# Test 6: Persistensi dedup store setelah restart (simulasi)
# ============================================================
def test_dedup_persistence_after_restart():
    """Simulasi restart: insert event, reinit DB, coba insert lagi — harus tetap dedup."""
    # Phase 1: Insert event directly into the store
    event = Event(
        topic="persist_topic",
        event_id="persist-1",
        timestamp=datetime(2023, 1, 1, 12, 0, 0),
        source="test",
        payload={"data": "original"}
    )
    result1 = insert_event_if_unique(event)
    assert result1 is True  # First insert should succeed

    # Phase 2: Simulate restart — reinitialize the DB (reconnect)
    # This simulates container restart where SQLite file persists
    init_db()

    # Phase 3: Try to insert the same event again after "restart"
    result2 = insert_event_if_unique(event)
    assert result2 is False  # Should be rejected as duplicate

    # Phase 4: Verify data is still intact
    events = get_events("persist_topic")
    assert len(events) == 1
    assert events[0]["event_id"] == "persist-1"


# ============================================================
# Test 7: Batch publish — multiple events in a single request
# ============================================================
def test_batch_publish():
    """Verifikasi batch publish (list of events) bekerja dengan benar."""
    with TestClient(app) as client:
        events = [
            {"topic": "batch", "event_id": f"b-{i}", "timestamp": "2023-01-01T12:00:00Z", "source": "s1", "payload": {"idx": i}}
            for i in range(10)
        ]
        response = client.post("/publish", json=events)
        assert response.status_code == 200
        assert "Successfully queued 10 events" in response.json()["message"]

        time.sleep(0.5)

        stored_events = client.get("/events?topic=batch").json()
        assert len(stored_events) == 10


# ============================================================
# Test 8: Stress test >= 5.000 event dengan >= 20% duplikasi
# ============================================================
def test_stress_5000_events():
    """Proses >= 5.000 event dengan >= 20% duplikasi, assert waktu eksekusi wajar."""
    with TestClient(app) as client:
        UNIQUE_COUNT = 5000
        # Generate 5000 unique events + 1250 duplicates (25% duplikasi) = 6250 total
        events = []
        for i in range(UNIQUE_COUNT):
            evt = {
                "topic": "stress",
                "event_id": f"stress-{i}",
                "timestamp": "2023-06-15T10:00:00Z",
                "source": "stress-publisher",
                "payload": {"seq": i}
            }
            events.append(evt)
            # Add duplicate for every 4th event (~25% duplikasi)
            if i % 4 == 0:
                events.append(evt)

        TOTAL_EVENTS = len(events)  # 5000 + 1250 = 6250
        EXPECTED_DUPLICATES = TOTAL_EVENTS - UNIQUE_COUNT  # 1250

        # Send in batches of 500 to avoid request size issues
        BATCH_SIZE = 500
        start_time = time.time()

        for batch_start in range(0, TOTAL_EVENTS, BATCH_SIZE):
            batch = events[batch_start:batch_start + BATCH_SIZE]
            response = client.post("/publish", json=batch)
            assert response.status_code == 200

        # Wait for worker to finish processing all events
        time.sleep(15)

        elapsed = time.time() - start_time

        # Verify stats
        stats = client.get("/stats").json()
        assert stats["received"] == TOTAL_EVENTS
        assert stats["unique_processed"] == UNIQUE_COUNT
        assert stats["duplicate_dropped"] == EXPECTED_DUPLICATES

        # Assert waktu eksekusi wajar (< 60 detik untuk 6250 events)
        assert elapsed < 60, f"Processing took too long: {elapsed:.2f}s"

        # Verify all unique events are stored
        stored = client.get("/events?topic=stress").json()
        assert len(stored) == UNIQUE_COUNT
