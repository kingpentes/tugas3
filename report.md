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

## 3. Keterkaitan dengan Teori Sistem Terdistribusi (Bab 1–7)

### T1 — Karakteristik Sistem Terdistribusi dan Trade-off Desain

Sistem terdistribusi modern dipahami melalui "pandangan ekspansif" (expansive view), di mana penambahan sumber daya dilakukan untuk meningkatkan skalabilitas dan dependabilitas. Dalam arsitektur _log aggregator_ berbasis Pub-Sub, _resource sharing_ menjadi fundamental. _Distribution transparency_ memainkan peran krusial: _relocation transparency_ memungkinkan node penyimpan log dipindahkan tanpa memutus fungsionalitas, dan _access transparency_ menyembunyikan representasi data antar-OS. Namun, arsitek menghadapi trade-off; _loose coupling_ di Pub-Sub meningkatkan skalabilitas namun mempersulit transparansi kegagalan (_failure transparency_) akibat tidak adanya jam global (van Steen & Tanenbaum, 2023).

**Relevansi pada proyek ini:**
Sistem aggregator ini memisahkan API dan Worker, sebuah upaya menyeimbangkan kebutuhan skalabilitas (_loose coupling_) dengan manajemen sinkronisasi. Klien (publisher) menikmati transparansi akses tanpa perlu peduli backend apa yang berjalan. Namun sebagai kompromi (trade-off) atas performa tinggi, sistem mengorbankan sebagian transparansi kegagalan—jika _worker_ terlambat memproses antrean, API tetap mengembalikan respons sukses meskipun log sebenarnya belum tersimpan di SQLite.

### T2 — Perbandingan Arsitektur Client-Server vs. Publish-Subscribe

Arsitektur _Client-Server_ (layered) memiliki keterhubungan (coupling) ruang dan waktu yang kuat; klien harus mengetahui alamat server secara eksplisit dan berjalan sinkron (_blocking_). Sebaliknya, model _Publish-Subscribe_ (event-based) menggunakan pendekatan integratif melalui perantara (_broker_). Publisher dan subscriber bersifat anonim (keterhubungan lemah/loose coupling) dan berinteraksi secara asinkron (_non-blocking_). Pemisahan aliran data ini menghindari bottleneck I/O pada satu server tunggal dan mendukung _size scalability_ yang jauh lebih baik untuk distribusi data masif (Coulouris et al., 2012; van Steen & Tanenbaum, 2023).

**Relevansi pada proyek ini:**
Proyek ini mengimplementasikan semantik Pub-Sub. FastAPI bertindak sebagai layer _broker_ (ingress), memutus _strong coupling_ antara penghasil log (skrip publisher) dan pemroses akhir (Worker + SQLite). Publisher mengirim event via HTTP tanpa peduli seberapa cepat Worker bisa menulis ke disk (asinkron). Distribusi beban pemrosesan ini menjaga _throughput_ sistem tetap tinggi tanpa mengalami blokir saat traffic memuncak.

### T3 — Semantik Pengiriman (At-Least-Once vs. Exactly-Once) dan Idempotensi

Semantik _at-least-once_ menjamin pesan sampai minimal satu kali, namun berisiko duplikasi. Di sisi lain, semantik _exactly-once_ sangat mahal dan sering mustahil diwujudkan tanpa koordinasi berat (seperti 2PC). Sebagai mitigasi arsitektural terhadap keterbatasan komunikasi, mekanisme _idempotent consumer_ menjadi esensial. Operasi disebut idempotens jika eksekusi berulang dengan input yang sama menghasilkan status sistem akhir yang identik. Ini secara efektif melakukan _masking_ terhadap kegagalan pengiriman ulang tanpa koordinasi global (van Steen & Tanenbaum, 2007).

**Relevansi pada proyek ini:**
Aggregator dirancang secara eksplisit sebagai _idempotent consumer_. Jika publisher mengirim ulang event yang sama (retransmisi), _background worker_ tidak akan menghasilkan data analitik ganda di SQLite. Sistem menolak duplikasi secara logis, memungkinkan agregator menolerir garansi _at-least-once_ dari jaringan yang buruk secara aman, tanpa biaya komputasi semantik _exactly-once_ yang mahal.

### T4 — Skema Penamaan (Topic & Event_ID) dan Dampaknya Terhadap Deduplikasi

Sistem terdistribusi menggunakan _Structured Naming_ hierarkis untuk topik (memudahkan resolusi nama) dan _Flat Naming_ (seperti UUID) untuk identitas pesan. Sifat utama _flat names_ adalah _location-independent_—identitas konstan tidak peduli di mana data disimpan. Sifat ini secara langsung menentukan keefektifan mekanisme deduplikasi di sisi _consumer_. Dengan ID yang tetap sama walau dikirim melalui rute berbeda, _consumer_ cukup menggunakan _lookup table_ sederhana untuk membuang pesan yang pernah diproses (Coulouris et al., 2012).

**Relevansi pada proyek ini:**
Sistem ini memisahkan organisasi dengan _structured naming_ (kolom `topic`) dan identitas dengan _flat naming_ (kolom `event_id`). Deduplikasi diimplementasikan melalui _lookup_ indeks atomik (`UNIQUE` constraint) di SQLite pada kombinasi `(topic, event_id)`. Tanpa ID pesan yang _location-independent_, deduplikasi data log tidak akan pernah tercapai karena sistem tak bisa membedakan pesan kembar dari transmisi ganda.

### T5 — Urutan Total (Total Ordering) dan Pendekatan Praktis

Memaksakan _total ordering_ (semua pesan diterima dalam urutan persis sama) membebani performa karena butuh konsensus global. Pendekatan praktis untuk log independen lebih menitikberatkan pada _causal ordering_ berdasar relasi _happened-before_ melalui jam logis (Lamport Clocks). Untuk kejadian yang konkuren, urutan pengiriman dibiarkan arbitrer, memungkinkan pemrosesan paralel dan mengurangi latensi sistem secara signifikan dibandingkan penggunaan _sequencer_ terpusat (van Steen & Tanenbaum, 2023).

**Relevansi pada proyek ini:**
Karena tujuan utamanya adalah metrik statistik (seperti menghitung volume per topik), agregator ini membiarkan urutan eksekusi pesan dari antrean terjadi secara arbitrer tanpa memaksakan _total ordering_ yang mahal. Data analitik bersifat komutatif (A+B = B+A). Untuk urutan kronologis historis, klien dapat membaca atribut `timestamp` orisinal di dalam JSON _payload_, membebaskan aggregator dari sinkronisasi _clock_ global.

### T6 — Mode Kegagalan (Failure Modes) dan Strategi Mitigasi

Gangguan sistem mencakup _node crash_, pesan ganda, dan kedatangan asinkron. Mitigasi dibedakan menjadi _masking_ (menyembunyikan kegagalan via redundansi/replikasi) dan _recovery_ (pemulihan via _checkpointing_ dan penyimpanan persisten). Transparansi kegagalan penuh mustahil di lingkungan tak andal, sehingga penggunaan antrean pesan persisten dan penyimpanan konsisten berkala (_checkpointing_) adalah kunci agar pesan yang belum diproses tidak hilang saat _broker_ gagal (van Steen & Tanenbaum, 2007).

**Relevansi pada proyek ini:**
Mitigasi utama di proyek ini berbasis _recovery_ untuk _crash failures_ dan _masking_ untuk komunikasi. _Dedup store_ di dalam SQLite berfungsi ganda sebagai penyimpan data analitik sekaligus "checkpointing state" persisten melalui Docker volume. Ketika container _crash_, status terakhir tidak hilang. Sementara itu, duplikasi transmisi (omission) disembunyikan (_masking_) secara otomatis oleh sistem deduplikasi, seolah-olah pengiriman berjalan sempurna.

### T7 — Eventual Consistency, Idempotensi, dan Deduplikasi

_Eventual consistency_ adalah kompromi ketika ketersediaan (availability) lebih diprioritaskan ketimbang konsistensi ketat (Coulouris et al., 2012). Konsekuensinya adalah "ketidakkonsistenan sementara" (temporary inconsistency) di mana sinkronisasi terjadi asinkron di belakang layar. Di tengah masa konvergensi ini, mekanisme idempotensi di sisi aplikasi dan deduplikasi di sisi middleware harus bekerja sinergis membuang pesan duplikat agar status akhir basis data tetap akurat (van Steen & Tanenbaum, 2023).

**Relevansi pada proyek ini:**
Arsitektur antrean internal `asyncio.Queue` secara langsung mendemonstrasikan fenomena _temporary inconsistency_ dari model _eventual consistency_. Jika klien memanggil GET `/stats` bersamaan dengan masuknya lonjakan log (burst), angka yang tampil belum mencerminkan _state_ sesungguhnya. Namun, asalkan suplai event selesai di- _dequeue_ (konvergen), jaminan idempotensi di sisi Worker memastikan hasil akhirnya 100% konsisten, akurat, dan bersih dari redudansi.

### T8 — Metrik Evaluasi Sistem dan Implikasi Keputusan Desain

Evaluasi kinerja didasarkan pada metrik _throughput_ (X) dan latensi (R). Secara matematis melalui teori antrean, waktu respons dihitung sebagai R = S / (1 - U) di mana S = waktu servis aktual dan U = utilitas (beban). Ketika U mendekati 1, antrean bertambah dan latensi R meningkat secara eksponensial. Implikasinya krusial: jika R melonjak tajam saat S stabil, berarti masalah di antrean (_scaling out_ dibutuhkan); jika S tinggi, diperlukan _scaling up_ pada CPU (van Steen & Tanenbaum, 2007).

**Relevansi pada proyek ini:**
Desain _background worker_ mengoptimalkan S (Service Time) menggunakan fungsi SQLite lokal dan memutus utilitas masuk (U) dengan buffer di `asyncio.Queue`. Hasil uji stres 5.000+ event menunjukkan bahwa R (HTTP Response Time) tetap stabil dan tidak mengalami lonjakan eksponensial, karena desain asynchronous menahan beban masuk U dari antrean basis data. Hal ini memvalidasi kompromi teknis yang diambil.

---

## 4. Analisis Performa dan Metrik

### 4.1 Endpoint Monitoring

Metrik sistem dipublikasikan melalui API `GET /stats` yang menampilkan:

- `received`: total event yang diterima (termasuk duplikat).
- `unique_processed`: event unik yang berhasil disimpan.
- `duplicate_dropped`: event duplikat yang ditolak.
- `topics`: daftar topic unik yang ada di sistem.
- `uptime`: waktu aktif server dalam detik.

### 4.2 Arsitektur Performa

Dengan memisahkan ingestion (HTTP layer) dari processing (worker), beban API `POST /publish` tidak terikat oleh I/O latency SQLite. Alur:

1. **Ingress**: Pydantic validation + enqueue → **~microsecond** per event.
2. **Processing**: Dequeue + SQLite INSERT → **~1–5ms** per event (termasuk disk sync).
3. **Net effect**: API tetap responsif meskipun worker sedang memproses backlog.

### 4.3 Skala Uji

Sistem diuji dengan skenario:

- **6.250 event** (5.000 unik + 1.250 duplikat, ~25% duplikasi) melalui unit test `test_stress_5000_events`, selesai dalam **< 20 detik**.
- Publisher di Docker Compose mensimulasikan pengiriman **5.000 event** dengan ~25% duplicate rate ke 4 topic berbeda (`sensors`, `logs`, `alerts`, `metrics`).
- 8 unit test mencakup: dedup, persistensi, validasi skema, stats, batch publish, dan stress test.

Waktu startup aplikasi (cold start) dalam Docker: **~0.3–0.5 detik**.

---

## 5. Referensi

Tanenbaum, A. S., & Van Steen, M. (2007). _Distributed Systems: Principles and Paradigms_ (2nd ed.). Pearson Prentice Hall.

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2012). _Distributed Systems: Concepts and Design_ (5th ed.). Pearson.
