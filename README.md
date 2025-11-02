# Sistem Sinkronisasi Terdistribusi
Sebuah prototipe sistem terdistribusi yang mengimplementasikan berbagai mekanisme sinkronisasi, dibangun menggunakan Python, FastAPI, Docker, dan Redis. Proyek ini mensimulasikan tantangan dunia nyata dalam konsistensi data, fault tolerance, dan load balancing.

## 🚀 Fitur Utama
1. Distributed Lock Manager: Implementasi algoritma konsensus Raft untuk mengelola shared dan exclusive lock secara konsisten di seluruh cluster.
2. Distributed Queue System: Sistem antrian yang fault-tolerant dan skalabel menggunakan Consistent Hashing (uhashring) untuk distribusi beban dan Redis sebagai backing store yang persisten.
3. Distributed Cache Coherence: Simulasi protokol koherensi cache MESI (Modified, Exclusive, Shared, Invalid) untuk menjaga konsistensi data antar node cache.

## 🛠️ Teknologi
1. Bahasa: Python 3.10+ (dengan asyncio)
2. Framework API: FastAPI
3. Containerization: Docker & Docker Compose
4. Shared State / Broker: Redis
5. Testing: Pytest, Pytest-Asyncio, Pytest-Mock
6. Load Testing: Locust
7. Hashing: uhashring

---

## ⚡ Menjalankan Sistem (via Docker)
### 1. Clone Repositori
```
git clone https://github.com/glenngladly26/distributed-sync-system.git
cd distributed-sync-system
```

### 2. Konfigurasi
Sebelum menjalankan, salin file .env.example menjadi .env. File ini berisi konfigurasi peers dan URL Redis.
```
# (Windows PowerShell)
Copy-Item .env.example .env

# (Linux/macOS)
cp .env.example .env
```

### 3 Build dan Running
Pindah ke direktori docker dan jalankan docker-compose.
```
cd docker
docker-compose up --build -d
```
Anda dapat melihat log gabungan dengan docker-compose logs -f atau log node spesifik dengan docker-compose logs -f node1.

---

### 📖 Dokumentasi API (Swagger)
Setelah sistem berjalan, Anda dapat mengakses dokumentasi API interaktif (Swagger UI) untuk setiap komponen melalui browser Anda:
---
Lock Manager (Raft):
```
http://localhost:8081/docs
http://localhost:8082/docs
http://localhost:8083/docs
```
Catatan: Hanya node Leader yang akan menerima request POST /request_lock

---

Queue System (Hashing):
```
http://localhost:9001/docs
http://localhost:9002/docs
http://localhost:9003/docs
```
---

Cache Coherence (MESI):
```
http://localhost:7001/docs
http://localhost:7002/docs
http://localhost:7003/docs
```
---

## 🔬 Menjalankan Pengujian
### 1. Unit Testing (Pytest)
Tes ini memverifikasi logika internal setiap modul secara terisolasi (tidak perlu menjalankan Docker).

#### Kembali ke Root Directory:
```
# Jika Anda berada di folder docker/, kembali ke root
cd ..
```

#### Aktifkan Virtual Environment (vEnv): 
Ganti path venv jika berbeda
```
# (Windows PowerShell)
& C:/Users/admin/Documents/distributed-sync-system/venv/Scripts/Activate.ps1

# (Linux/macOS)
source venv/bin/activate
```

#### Jalankan Pytest:
Jalankan semua unit test dengan mode verbose.
```
pytest -v tests/unit/
```

### 2. Performance Testing (Locust)
Tes ini menjalankan skenario beban kerja terhadap sistem yang sedang berjalan di Docker. Pastikan venv Anda aktif.

#### Lock Manager (Raft):
Catatan: Pastikan --host menargetkan Leader Raft yang aktif. Cek log Docker untuk melihat siapa yang terpilih, misal node1 di port 8081.
```
locust -f benchmarks/load_test_scenarios.py RaftLockUser --host http://localhost:8081
```

#### Queue System (Hashing):
Targetkan node mana saja, sistem akan me-redirect.
```
locust -f benchmarks/load_test_scenarios.py QueueUser --host http://localhost:9001
```

#### Cache Coherence (MESI):
Targetkan node mana saja
```
locust -f benchmarks/load_test_scenarios.py CacheUser --host http://localhost:7001
```

#### Buka Web UI Locust:
Setelah menjalankan salah satu perintah di atas, buka browser Anda di: http://localhost:8089