import asyncio
import logging
from enum import Enum
from collections import OrderedDict
import redis.asyncio as redis

from communication.message_passing import P2PClient

class MesiState(str, Enum):
    MODIFIED = "M"
    EXCLUSIVE = "E"
    SHARED = "S"
    INVALID = "I"

class CacheNode:
    def __init__(self, node_id: str, peers: dict, redis_pool: redis.ConnectionPool, max_size=100):
        self.node_id = node_id
        self.peers = peers # Dict { 'cnode2': 'http://...' }
        self.client = P2PClient()
        self.redis = redis.Redis(connection_pool=redis_pool)
        
        # Implementasi LRU Cache
        self.cache: OrderedDict[str, str] = OrderedDict()
        self.cache_states: dict[str, MesiState] = {}
        self.max_size = max_size
        logging.info(f"[{self.node_id}] CacheNode diinisialisasi dengan peers: {peers.keys()}")

    async def _evict_if_needed(self):
        """Eviksi item LRU jika cache penuh."""
        if len(self.cache) >= self.max_size:
            # popitem(last=False) -> First In (Least Recently Used)
            evicted_key, evicted_value = self.cache.popitem(last=False)
            evicted_state = self.cache_states.pop(evicted_key)
            logging.warning(f"[{self.node_id}] Cache penuh. Eviksi LRU: {evicted_key}")
            
            # PENTING: Write-Back jika data 'Modified'
            if evicted_state == MesiState.MODIFIED:
                logging.info(f"[{self.node_id}] Write-Back {evicted_key} ke Redis sebelum eviksi.")
                await self.redis.set(evicted_key, evicted_value)

    async def read(self, key: str) -> str | None:
        """Logika READ dari cache (Client-facing)."""
        state = self.cache_states.get(key, MesiState.INVALID)

        if state == MesiState.MODIFIED or state == MesiState.EXCLUSIVE or state == MesiState.SHARED:
            # Cache Hit!
            self.cache.move_to_end(key) # Update LRU
            logging.info(f"[{self.node_id}] Cache HIT ({state.value}) untuk {key}")
            return self.cache[key]

        # Cache Miss (State == INVALID)
        logging.info(f"[{self.node_id}] Cache MISS untuk {key}. Memulai protokol READ.")
        
        # 1. Broadcast 'Bus Read' ke semua peer untuk 'snoop'
        tasks = []
        for peer_id, peer_url in self.peers.items():
            payload = {"action": "READ", "key": key}
            tasks.append(self.client.send_bus_signal(f"{peer_url}/bus/signal", payload))
        
        # Kumpulkan respons dari semua peer
        responses = await asyncio.gather(*tasks)
        peer_states = [res.get("remote_state", "I") for res in responses]

        # 2. Ambil data dari Redis (Memori Utama)
        # Peer manapun yang memiliki state 'M' akan flush ke Redis sebelum merespons (lihat _handle_bus_signal)
        # Ini menjamin data dari Redis sekarang up-to-date
        value = await self.redis.get(key)
        if value is None:
            return None # Tidak ada di cache atau Redis
        
        value = value.decode('utf-8')

        # 3. Tentukan state baru
        # Jika ada peer lain yang memiliki data (state 'S' atau 'M' atau 'E'), state kita menjadi 'S'
        # 'any' memeriksa apakah ada state selain 'I'
        if any(s != MesiState.INVALID for s in peer_states):
            new_state = MesiState.SHARED
        else:
            new_state = MesiState.EXCLUSIVE

        logging.info(f"[{self.node_id}] Fetched {key} from Redis. New state: {new_state.value}")
        
        # 4. Simpan ke cache
        await self._evict_if_needed()
        self.cache[key] = value
        self.cache_states[key] = new_state
        self.cache.move_to_end(key)
        
        return value

    async def write(self, key: str, value: str):
        """Logika WRITE ke cache (Client-facing)."""
        state = self.cache_states.get(key, MesiState.INVALID)

        if state == MesiState.EXCLUSIVE or state == MesiState.MODIFIED:
            # Hit! Tidak perlu broadcast, kita adalah pemilik eksklusif
            logging.info(f"[{self.node_id}] Cache WRITE-HIT ({state.value}) untuk {key}. Write lokal.")
        
        elif state == MesiState.SHARED:
            # Hit, tapi di-share. Kita harus membatalkan (invalidate) cache peer.
            logging.info(f"[{self.node_id}] Cache WRITE-HIT (S). Broadcast INVALIDATE untuk {key}.")
            tasks = []
            for peer_id, peer_url in self.peers.items():
                payload = {"action": "INVALIDATE", "key": key}
                tasks.append(self.client.send_bus_signal(f"{peer_url}/bus/signal", payload))
            await asyncio.gather(*tasks) # Tunggu semua ACK

        elif state == MesiState.INVALID:
            # Cache Miss (Write Miss).
            # Kita perlu 'Read For Ownership' -> dapatkan data + invalidate peer lain
            logging.info(f"[{self.node_id}] Cache WRITE-MISS (I). Broadcast INVALIDATE untuk {key}.")
            tasks = []
            for peer_id, peer_url in self.peers.items():
                payload = {"action": "INVALIDATE", "key": key}
                tasks.append(self.client.send_bus_signal(f"{peer_url}/bus/signal", payload))
            await asyncio.gather(*tasks)
            # Catatan: Implementasi penuh akan fetch data dulu jika ini partial write.
            # Kita asumsikan full write (menimpa seluruh data).

        # Terapkan write secara lokal
        await self._evict_if_needed()
        self.cache[key] = value
        self.cache_states[key] = MesiState.MODIFIED
        self.cache.move_to_end(key)

    async def handle_bus_signal(self, action: str, key: str) -> dict:
        """Reaksi 'Snooping' saat menerima sinyal dari peer."""
        state = self.cache_states.get(key, MesiState.INVALID)
        
        if action == "READ":
            logging.info(f"[{self.node_id}] Snoop: Peer READ {key}. State lokal: {state.value}")
            if state == MesiState.MODIFIED:
                # FLUSH! Tulis kembali data kita ke Redis agar peer bisa membacanya
                logging.warning(f"[{self.node_id}] Snoop: FLUSH {key} ke Redis.")
                await self.redis.set(key, self.cache[key])
                self.cache_states[key] = MesiState.SHARED
            elif state == MesiState.EXCLUSIVE:
                self.cache_states[key] = MesiState.SHARED
            
            return {"remote_state": self.cache_states.get(key, MesiState.INVALID)}

        elif action == "INVALIDATE":
            logging.info(f"[{self.node_id}] Snoop: Peer WRITE {key}. INVALIDATE lokal.")
            if state != MesiState.INVALID:
                self.cache_states[key] = MesiState.INVALID
                # Hapus dari cache untuk menghemat memori
                if key in self.cache:
                    del self.cache[key]
                    del self.cache_states[key]
            
            return {"remote_state": "I"}

        return {"remote_state": state}