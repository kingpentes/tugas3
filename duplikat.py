import urllib.request
import json
import time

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

print("\n[Mengirim Duplikat 3x untuk evt-001]")

for i in range(3):
    print(f"\n Mengirim duplikat ke-{i+1}...")
    req = urllib.request.Request(
        url, 
        data=json.dumps(event).encode("utf-8"), 
        headers={"Content-Type": "application/json"}, 
        method="POST"
    )
    try:
        with urllib.request.urlopen(req) as response:
            result = json.loads(response.read().decode())
            print(f"[SUCCESS] Respons: {json.dumps(result)}")
    except Exception as e:
        print(f"[ERROR] {e}")
    time.sleep(0.5)

print("\n Selesai mengirim duplikat.")
