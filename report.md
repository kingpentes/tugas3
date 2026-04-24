# Laporan Pub-Sub Log Aggregator

**Layanan Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication**

---

## 1. Ringkasan Sistem dan Arsitektur

Sistem ini merupakan sebuah _log aggregator_ berbasis pola _Publish-Subscribe_ (Pub-Sub) yang dibangun menggunakan Python (FastAPI) dan berjalan sepenuhnya di dalam Docker container secara lokal. Aggregator menerima event/log dari publisher melalui REST API, memprosesnya secara asinkron melalui antrian internal (`asyncio.Queue`), dan menyimpan event unik ke dalam database SQLite yang bersifat persisten.

Fitur utama sistem:

- **Idempotent Consumer**: Event dengan kombinasi `(topic, event_id)` yang sama hanya diproses sekali, meskipun diterima berkali-kali.
- **Deduplication Store**: Berbasis SQLite dengan constraint `UNIQUE(topic, event_id)` yang tahan terhadap restart container.
- **At-least-once Delivery Tolerance**: Sistem dirancang untuk menangani pengiriman ulang (retransmission) tanpa menghasilkan data ganda.

### Diagram Arsitektur

- **mermaid code version**

```mermaid
graph TB
    subgraph Client Layer
        PUB["Publisher<br/>(HTTP Client)"]
    end

    subgraph Docker Container
        subgraph API Layer
            POST["/publish<br/>POST endpoint"]
            GET1["/events<br/>GET endpoint"]
            GET2["/stats<br/>GET endpoint"]
        end

        subgraph Processing Layer
            QUEUE["asyncio.Queue<br/>(In-Memory Buffer)"]
            WORKER["Background Worker<br/>(Idempotent Consumer)"]
        end

        subgraph Storage Layer
            DB[("SQLite<br/>Dedup Store<br/>UNIQUE topic, event_id")]
        end
    end

    PUB -->|"HTTP POST<br/>(batch/single)"| POST
    POST -->|"enqueue"| QUEUE
    QUEUE -->|"dequeue"| WORKER
    WORKER -->|"INSERT OR REJECT<br/>(IntegrityError)"| DB
    DB -->|"SELECT"| GET1
    DB -->|"SELECT stats"| GET2

    style PUB fill:#4a90d9,stroke:#2c5f8a,color:#fff
    style POST fill:#50b86c,stroke:#2d7a3e,color:#fff
    style GET1 fill:#50b86c,stroke:#2d7a3e,color:#fff
    style GET2 fill:#50b86c,stroke:#2d7a3e,color:#fff
    style QUEUE fill:#f5a623,stroke:#c7841a,color:#fff
    style WORKER fill:#e74c3c,stroke:#a93226,color:#fff
    style DB fill:#9b59b6,stroke:#6c3483,color:#fff
```

- **picture version**
  ![diagram arsitektur](diagram.png)

### Alur Kerja

1. **Publisher** mengirimkan event (single atau batch) via `POST /publish`.
2. **FastAPI** memvalidasi skema event (Pydantic) dan meng-enqueue ke `asyncio.Queue`. Respons HTTP dikembalikan segera (`O(1)`), bersifat non-blocking.
3. **Background Worker** (consumer) mengambil event dari antrian secara asinkron.
4. Worker mencoba `INSERT` ke **SQLite**. Jika `(topic, event_id)` sudah ada, `IntegrityError` ditangkap → event ditolak sebagai duplikat.
5. Endpoint `GET /events` dan `GET /stats` membaca langsung dari SQLite.

---

## 2. Keputusan Desain

### 2.1 Idempotency & Dedup Store

Untuk mengatasi _at-least-once delivery_ dan memastikan _exactly-once processing_, deduplikasi bergantung pada constraint `UNIQUE(topic, event_id)` di SQLite. Saat event disisipkan, jika kombinasi tersebut sudah ada, database secara atomik menolak operasi (`IntegrityError`), menghindarkan _race condition_ jika ada pengiriman ganda pada waktu yang nyaris bersamaan.

SQLite dipilih karena:

- **Embedded**: tidak butuh external dependency (Redis/PostgreSQL).
- **Persisten**: data bertahan melalui Docker volume, tahan terhadap crash/restart.
- **Atomicity**: operasi INSERT bersifat atomik per-transaksi.
- **Cukup performa**: mampu menangani skala 5.000+ event yang diminta spesifikasi.

### 2.2 Retry & Queueing

Penggunaan `asyncio.Queue` sebagai antrian internal membuat:

- Request API menjadi **non-blocking**: endpoint langsung merespons setelah enqueue.
- **Throughput ingress** tinggi karena tidak terikat I/O latency SQLite.
- **Pemisahan concern**: HTTP layer (ingress) terpisah dari processing layer (consumer).

### 2.3 Ordering

Ordering diasumsikan _causal_ berdasarkan waktu diproses pada worker. Sistem menggunakan `id` auto-increment SQLite sebagai urutan insertion. Mengingat ini adalah aplikasi log aggregator, event dapat disortir berdasarkan `timestamp` _at-source_ pada saat query di sisi klien (end-user). Total ordering yang ketat tidak diperlukan untuk kasus ini (lihat pembahasan T5).

---

## 3. Keterkaitan dengan Buku Utama (Bab 1–7)

### Bab 1: Pendahuluan (Karakteristik & Transparansi)
Bab 1 membahas karakteristik sistem terdistribusi, di mana tujuan utamanya adalah mencapai **transparansi distribusi** dan skalabilitas tingkat tinggi (Tanenbaum & van Steen, 2007). Coulouris et al. (2012) menekankan bahwa sistem harus mampu menoleransi kegagalan parsial (*partial failures*) tanpa menghentikan seluruh layanan. Namun, terdapat *trade-off*: mencapai transparansi kegagalan (*failure transparency*) yang sempurna sangatlah mahal dan sering kali mustahil (van Steen & Tanenbaum, 2023).
**Relevansi pada proyek:** Aggregator ini didesain dengan toleransi kegagalan parsial. Sistem memisahkan *layer API* dan *Worker* untuk menyeimbangkan performa dan transparansi. Klien (publisher) menikmati transparansi akses, mengirim log seolah-olah server langsung menyimpannya. Sistem mengorbankan sebagian kecil transparansi kegagalan demi skalabilitas ekstrem: HTTP merespons cepat tanpa menunggu operasi *disk* SQLite tuntas.

### Bab 2: Arsitektur (Client-Server vs. Publish-Subscribe)
Model arsitektur tradisional *Client-Server* memiliki ikatan waktu dan ruang (*coupling*) yang kuat, yang rentan menjadi *bottleneck* (Tanenbaum & van Steen, 2007). Oleh karena itu, bergeser menuju *Publish-Subscribe* memberikan keuntungan *space and time uncoupling*, di mana pengirim dan penerima berinteraksi secara asinkron (Coulouris et al., 2012).
**Relevansi pada proyek:** Proyek ini mengimplementasikan semantik Pub-Sub murni. FastAPI beroperasi sebagai titik ingress (*broker*), memutus *strong coupling* antara skrip *publisher* dan fungsi *worker* SQLite. *Publisher* dapat memborbardir sistem dengan ribuan *event* tanpa menunggu operasi basis data, menjaga performa *throughput* tetap maksimal.

### Bab 3: Proses (Asinkronisasi dan Worker)
Dalam Bab 3, diulas mengenai cara server menangani banyak koneksi bersamaan. Daripada menggunakan model *multithreading* tradisional yang berat pada *context switching* (Tanenbaum & van Steen, 2007), pendekatan *event-driven* asinkron modern jauh lebih efisien untuk menangani beban konkurensi masif (van Steen & Tanenbaum, 2023).
**Relevansi pada proyek:** Aplikasi ini menghindari *overhead thread* dengan memanfaatkan `asyncio.Queue` dan *coroutine* Python (*background tasks*). Satu *event loop* mampu menyerap 5.000+ beban antrean HTTP dengan instan ($O(1)$), sementara *background worker* mengurus eksekusi basis data di balik layar tanpa memblokir aplikasi.

### Bab 4: Komunikasi (Message-Oriented & Idempotency)
Komunikasi berorientasi pesan (*Message-Oriented Communication*) sering kali gagal menjamin pengiriman tepat satu kali (*exactly-once delivery*) akibat fluktuasi jaringan. Sistem umumnya hanya sanggup menjamin *at-least-once delivery* (Coulouris et al., 2012). Untuk menghindari efek buruk pengiriman ulang, *consumer* diwajibkan dirancang secara **idempotens**, di mana operasi berulang memberikan hasil keadaan akhir yang persis sama (van Steen & Tanenbaum, 2023).
**Relevansi pada proyek:** Aggregator bertindak mutlak sebagai *idempotent consumer*. Jika *publisher* mengalami *timeout* fiktif dan mengirim event yang sama dua kali, arsitektur *database* SQLite akan membuangnya berkat kombinasi kunci unik, menjaga hitungan agregasi tetap valid.

### Bab 5: Penamaan (Flat Naming untuk Resolusi Identitas)
*Flat Naming* merujuk pada pengenal unik independen yang tidak memuat informasi struktur lokasi, seperti UUID (Tanenbaum & van Steen, 2007). Identifier ini mutlak diperlukan untuk melacak entitas secara konsisten ketika pesan tersebut berpindah atau ditransmisikan ulang di dalam jaringan log (Coulouris et al., 2012).
**Relevansi pada proyek:** Sistem deduplikasi log sangat bergantung pada kolom `event_id` yang merepresentasikan *flat naming*. Indeks `UNIQUE` SQLite pada pasangan `(topic, event_id)` berfungsi sebagai mekanisme *lookup* secepat kilat untuk mendeteksi apakah identitas pesan (*flat name*) yang masuk sudah pernah diproses.

### Bab 6: Koordinasi (Total Ordering vs. Kebutuhan Praktis)
Koordinasi sistem terdistribusi erat kaitannya dengan pengurutan kejadian (*ordering*). Mencapai *Total Ordering* di mana semua *node* memproses *event* dengan urutan identik membutuhkan biaya konsensus global (*logical clocks*) yang masif (Tanenbaum & van Steen, 2007). Namun, jika pesan-pesan tidak berelasi secara kausal, pengurutan ketat dapat diabaikan untuk memaksimalkan performa (Coulouris et al., 2012).
**Relevansi pada proyek:** Agregator statistik ini melakukan tugas komutatif seperti mencacah jumlah log (A+B = B+A). Karenanya, penerapan *total ordering* ditiadakan. Pesan yang masuk ditarik dari antrean dan langsung diproses secara arbitrer, membebaskan sistem dari overhead protokol koordinasi waktu.

### Bab 7: Konsistensi dan Replikasi (Eventual Consistency)
Mencapai konsistensi ketat (*strong consistency*) sering kali bertentangan dengan ketersediaan sistem (*high availability*). Sebagai jalan tengah, model *eventual consistency* digunakan. Dalam periode konvergensi, klien mungkin saja melihat status data yang belum selesai disinkronkan, namun hasil akhirnya dijamin benar (Coulouris et al., 2012; van Steen & Tanenbaum, 2023).
**Relevansi pada proyek:** Penggunaan `asyncio.Queue` adalah contoh empiris dari *eventual consistency*. Sesaat setelah *burst traffic*, API `GET /stats` mungkin menampilkan selisih antara "received" dan "unique_processed" karena *queue* masih berisi *backlog*. Setelah beberapa milidetik, ketika *worker* selesai, sistem kembali terkonvergensi dan menjadi konsisten sempurna.

---

## 4. Evaluasi Sistem dan Metrik

### 4.1 Endpoint Monitoring

Metrik sistem dipublikasikan melalui API `GET /stats` yang menampilkan:

- `received`: total event yang diterima (termasuk duplikat).
- `unique_processed`: event unik yang berhasil disimpan.
- `duplicate_dropped`: event duplikat yang ditolak.
- `topics`: daftar *topic* yang ada di database.
- `uptime`: waktu operasi sistem sejak *start*.

### 4.2 Teori Antrean (R = S / (1 - U))
Sesuai teori antrean dari buku referensi, latensi respons (R) sangat bergantung pada utilitas/beban (U). Sistem mencegah utilitas menyentuh angka 1 pada *ingress* HTTP dengan memisahkan *Service Time* (S) ke pemrosesan *background*. Oleh karena itu, endpoint `/publish` tidak pernah melambat secara eksponensial (van Steen & Tanenbaum, 2023).

### 4.3 Skala Uji

Sistem diuji dengan skenario:

- **6.250 event** (5.000 unik + 1.250 duplikat, ~25% duplikasi) melalui unit test `test_stress_5000_events`, selesai dalam **< 20 detik**.
- Publisher di Docker Compose mensimulasikan pengiriman **5.000 event** dengan ~25% duplicate rate ke 4 topic berbeda (`sensors`, `logs`, `alerts`, `metrics`).
- 8 unit test mencakup: dedup, persistensi, validasi skema, stats, batch publish, dan stress test.

## 5. Daftar Pustaka

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2012). *Distributed systems: Concepts and design* (5th ed.). Pearson.

Tanenbaum, A. S., & van Steen, M. (2007). *Distributed systems: Principles and paradigms* (2nd ed.). Pearson Prentice Hall.

van Steen, M., & Tanenbaum, A. S. (2023). *Distributed systems* (4th ed.). distributed-systems.net.

