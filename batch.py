import urllib.request
import json

BASE_URL = "http://localhost:8080"
endpoint = "/publish"
url = f"{BASE_URL}{endpoint}"

batch = [
    {"topic": "logs", "event_id": "log-1", "timestamp": "2024-01-01T12:00:00Z", "source": "demo", "payload": {}}, 
    {"topic": "logs", "event_id": "log-2", "timestamp": "2024-01-01T12:01:00Z", "source": "demo", "payload": {}}, 
    {"topic": "alerts", "event_id": "alert-1", "timestamp": "2024-01-01T12:02:00Z", "source": "demo", "payload": {"level": "critical"}}
]

print("\n[Mengirim Batch Event]")
req = urllib.request.Request(
    url, 
    data=json.dumps(batch).encode("utf-8"), 
    headers={"Content-Type": "application/json"}, 
    method="POST"
)

try:
    with urllib.request.urlopen(req) as response:
        result = json.loads(response.read().decode())
        print(f"[SUCCESS] Respons dari {endpoint}:")
        print(json.dumps(result, indent=2))
except Exception as e:
    print(f"[ERROR] {e}")
