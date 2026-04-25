# Pub-Sub Log Aggregator

Layanan Pub-Sub Log Aggregator sederhana berbasis FastAPI dan Python yang mendukung idempotency dan deduplication. Komponen sistem berjalan di dalam Docker container secara lokal.

## Fitur
- **At-least-once delivery tolerance:** Menerima pengiriman event duplikat dan secara otomatis mencegah pemrosesan ulang berdasarkan pasang kombinasi (`topic`, `event_id`).
- **Idempotency & Persistency:** Status dedup disimpan di dalam database SQLite lokal yang tahan dari crash/restart.
- **REST API Endpoint:** `/publish`, `/events`, `/stats`.

## Asumsi dan Keputusan Desain
1. **Idempotency & Deduplication:** Menggunakan relasional database SQLite lokal yang menyimpan log unik dan secara otomatis mereject jika ada duplikasi pada index `UNIQUE(topic, event_id)` (Integrity Error). SQLite sangat ringan, embedded, dan persisten jika diset volumee melalui Docker.
2. **In-Memory Queue (asyncio.Queue):** Publisher dan subscriber/consumer dipisahkan melalui Queue internal. Endpoint HTTP hanya meng-enqueue event, mempercepat response rate (`O(1)`), sedangkan worker memproses dan menyimpan ke SQLite di belakang layar.
3. **Total Ordering:** Sistem saat ini tidak membutuhkan total ordering yang ketat dan menggunakan `id` auto-increment default di SQLite untuk urutan berdasarkan waktu *insertion* yang diterima oleh system.

## Endpoints
- `POST /publish` - Menerima payload batch (List) atau single object.
- `GET /events?topic=<topic>` - Mengembalikan daftar event unik (topic bersifat opsional).
- `GET /stats` - Menampilkan status total received, duplicate_dropped, dll.

## Cara Menjalankan

### Cara 1: Menggunakan Docker Compose (Bonus & Paling Mudah)
Jalankan Aggregator beserta service Dummy Publisher secara otomatis:
```bash
docker-compose up --build
```
*(Dummy publisher akan mensimulasikan pengiriman 5.000+ event dengan ~25% duplikasi ke aggregator di dalam internal network Docker).*

### Cara 2: Docker Standalone
Build Image:
```bash
docker build -t uts-aggregator .
```
Jalankan Container (SQLite storage tidak otomatis persisten tanpa `-v` di standalone):
```bash
docker run -p 8080:8080 -v $(pwd)/data:/app/data uts-aggregator
```

## Menjalankan Unit Tests (Local)
Mengingat aplikasi Python dijalankan dengan environment yang berbeda-beda, test disarankan dijalankan di virtualenv:
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
pytest tests/
```

## Link Video Demo
https://www.youtube.com/watch?v=hkogbixWMUA
