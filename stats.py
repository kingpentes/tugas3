import urllib.request
import json

BASE_URL = "http://localhost:8080"
endpoint = "/stats"
url = f"{BASE_URL}{endpoint}"

print(f"\n[Mengecek {endpoint}]")
req = urllib.request.Request(url, method="GET")

try:
    with urllib.request.urlopen(req) as response:
        result = json.loads(response.read().decode())
        print(f"[SUCCESS] Respons dari {endpoint}:")
        print(json.dumps(result, indent=2))
except Exception as e:
    print(f"[ERROR] {e}")
