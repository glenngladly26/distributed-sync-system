import random
import uuid
from locust import HttpUser, task, between, TaskSet

# -----------------------------------------------------------------
# USER 1: Menguji Raft Lock Manager (Komponen A)
# -----------------------------------------------------------------
class LockUserTasks(TaskSet):
    """
    Skenario pengujian untuk Distributed Lock Manager (Raft).
    """
    
    def on_start(self):
        """Dipanggil saat pengguna simulasi dimulai."""
        self.client_id = str(uuid.uuid4())

    @task(10)
    def low_contention_lock(self):
        """
        Skenario 1: Kontensi Rendah
        Setiap pengguna meminta lock unik miliknya sendiri.
        Ini mengukur throughput konsensus Raft (seberapa cepat Leader bisa commit log).
        """
        lock_name = f"lock_for_{self.client_id}"
        
        # 1. Acquire Lock
        with self.client.post(
            "/request_lock",
            json={
                "op": "acquire",
                "lock_name": lock_name,
                "client_id": self.client_id,
                "mode": "exclusive"
            },
            catch_response=True, # Tangkap respons 'error' (bukan leader)
            name="/request_lock [acquire, low_contention]"
        ) as response:
            if not (response.status_code == 200 or response.status_code == 202):
                response.failure(f"Failed to acquire lock: {response.status_code}")
                return

        # 2. Release Lock
        self.client.post(
            "/request_lock",
            json={
                "op": "release",
                "lock_name": lock_name,
                "client_id": self.client_id
            },
            name="/request_lock [release, low_contention]"
        )

    @task(2)
    def high_contention_lock(self):
        """
        Skenario 2: Kontensi Tinggi
        Semua pengguna memperebutkan 5 lock "panas" (hot locks).
        Ini mengukur seberapa baik sistem menangani antrian lock.
        """
        lock_name = f"HOT_LOCK_{random.randint(1, 5)}" # 5 lock yang diperebutkan
        
        # 1. Acquire Lock
        with self.client.post(
            "/request_lock",
            json={
                "op": "acquire",
                "lock_name": lock_name,
                "client_id": self.client_id,
                "mode": "exclusive"
            },
            catch_response=True,
            name="/request_lock [acquire, HIGH_CONTENTION]"
        ) as response:
            if not (response.status_code == 200 or response.status_code == 202):
                response.failure(f"Failed to acquire lock: {response.status_code}")
                return

        # 2. Release Lock
        self.client.post(
            "/request_lock",
            json={
                "op": "release",
                "lock_name": lock_name,
                "client_id": self.client_id
            },
            name="/request_lock [release, HIGH_CONTENTION]"
        )

class RaftLockUser(HttpUser):
    """
    Pengguna Locust yang menargetkan Raft Lock Manager.
    Anda harus mengarahkan host ke Leader, misal: http://localhost:8081
    """
    tasks = [LockUserTasks]
    wait_time = between(0.5, 2.0)

# -----------------------------------------------------------------
# USER 2: Menguji Distributed Queue (Komponen B)
# -----------------------------------------------------------------
class QueueUserTasks(TaskSet):
    """
    Skenario pengujian untuk Distributed Queue System (Consistent Hashing).
    """
    
    @task(5)
    def spread_load_enqueue_dequeue(self):
        """
        Skenario 1: Beban Tersebar (Banyak Topik)
        Pengguna mengirim ke 1000 topik acak. Ini menguji skalabilitas horizontal.
        """
        topic = f"topic_{random.randint(1, 1000)}"
        message = {"user_id": str(uuid.uuid4()), "value": random.random()}
        
        # Enqueue
        self.client.post(
            f"/enqueue/{topic}",
            json={"message": message},
            name="/enqueue [spread_load]"
        )
        
        # Dequeue
        self.client.get(
            f"/dequeue/{topic}",
            name="/dequeue [spread_load]"
        )

    @task(1)
    def hot_topic_enqueue_dequeue(self):
        """
        Skenario 2: Topik Panas (Satu Topik)
        Semua pengguna mengirim ke satu topik yang sama.
        Ini menguji performa satu node (dan Redis).
        """
        topic = "HOT_TOPIC"
        message = {"user_id": str(uuid.uuid4()), "value": random.random()}
        
        # Enqueue
        self.client.post(
            f"/enqueue/{topic}",
            json={"message": message},
            name="/enqueue [HOT_TOPIC]"
        )
        
        # Dequeue
        self.client.get(
            f"/dequeue/{topic}",
            name="/dequeue [HOT_TOPIC]"
        )

class QueueUser(HttpUser):
    """
    Pengguna Locust yang menargetkan Queue System.
    Anda bisa menargetkan node mana saja, misal: http://localhost:9001
    """
    tasks = [QueueUserTasks]
    wait_time = between(0.1, 1.0)

# -----------------------------------------------------------------
# USER 3: Menguji Cache Coherence (Komponen C)
# -----------------------------------------------------------------
class CacheUserTasks(TaskSet):
    """
    Skenario pengujian untuk Distributed Cache (MESI).
    """
    
    @task(9) # 90% Read
    def read_heavy_workload(self):
        """
        Skenario 1: Beban Baca-Intensif (90% Read, 10% Write)
        Mensimulasikan beban kerja aplikasi web pada umumnya.
        """
        key = f"cache_key_{random.randint(1, 10)}"
        
        if random.random() < 0.90:
            # 90% adalah READ
            self.client.get(
                f"/cache/{key}",
                name="/cache/{key} [GET, read_heavy]"
            )
        else:
            # 10% adalah WRITE
            self.client.post(
                f"/cache/{key}",
                json={"value": str(uuid.uuid4())},
                name="/cache/{key} [POST, read_heavy]"
            )
            
    @task(2) # 20%
    def write_heavy_workload(self):
        """
        Skenario 2: Beban Tulis-Intensif (50% Read, 50% Write)
        Mensimulasikan beban kerja analitik/backend. Ini akan berat!
        """
        key = "WRITE_HEAVY_KEY"
        
        if random.random() < 0.50:
            # 50% READ
            self.client.get(
                f"/cache/{key}",
                name="/cache/{key} [GET, write_heavy]"
            )
        else:
            # 50% WRITE
            self.client.post(
                f"/cache/{key}",
                json={"value": str(uuid.uuid4())},
                name="/cache/{key} [POST, write_heavy]"
            )

class CacheUser(HttpUser):
    """
    Pengguna Locust yang menargetkan Cache System.
    Arahkan ke salah satu node, misal: http://localhost:7001
    """
    tasks = [CacheUserTasks]
    wait_time = between(0.2, 1.0)
