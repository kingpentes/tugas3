import urllib.request
import json

BASE_URL = "http://localhost:8080"
endpoint = "/publish"
url = f"{BASE_URL}{endpoint}"

event = {
    "topic": "sensors", 
    "event_id": "evt-001", 
    "timestamp": "2024-01-01T12:00:00Z", 
    "source": "demo", 
    "payload": {"temp": 25}
}

print("\n[Mengirim Event Pertama: evt-001]")
req = urllib.request.Request(
    url, 
    data=json.dumps(event).encode("utf-8"), 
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
