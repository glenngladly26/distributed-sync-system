import sys
import os
import asyncio
import uvicorn
import logging
import redis.asyncio as redis
from fastapi import FastAPI, Response, status, Request
from pydantic import BaseModel
from contextlib import asynccontextmanager

# Import
from nodes.cache_node import CacheNode
from utils.config import settings, parse_peer_config

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# --- Ambil Konfigurasi dari Environment ---
NODE_ID = os.environ.get("NODE_ID")
PORT = os.environ.get("PORT")

if not NODE_ID or not PORT:
    print("Error: Env variables NODE_ID dan PORT harus di-set.")
    print("Contoh: $env:NODE_ID='cnode1'; $env:PORT='7001'; python src/main_cache.py")
    sys.exit(1)
    
PORT = int(PORT)

# --- Setup Peers & Redis dari Config ---
all_peers_map = parse_peer_config(settings.CACHE_PEERS)
peers = {pid: url for pid, url in all_peers_map.items() if pid != NODE_ID}
REDIS_URL = settings.REDIS_URL

# --- Inisialisasi Redis Pool dan Node ---
redis_pool = redis.ConnectionPool.from_url(REDIS_URL, max_connections=20)
node = CacheNode(NODE_ID, peers, redis_pool, max_size=10)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Tidak ada yang perlu dijalankan saat startup atau shutdown khusus untuk cache node
    yield
    # (Anda bisa menambahkan logika shutdown di sini jika perlu)
    logging.info(f"Mematikan {NODE_ID}...")

# --- Inisialisasi FastAPI App ---
app = FastAPI(title=f"Distributed Cache Node - {NODE_ID}", lifespan=lifespan)

# --- Model Data ---
class WriteRequest(BaseModel):
    value: str

class BusSignalRequest(BaseModel):
    action: str # "READ" atau "INVALIDATE"
    key: str

# --- API Endpoints ---

@app.get("/cache/{key}", status_code=status.HTTP_200_OK)
async def http_read(key: str, response: Response):
    """(Klien-facing) Baca data dari cache."""
    value = await node.read(key)
    if value is not None:
        return {"key": key, "value": value}
    else:
        response.status_code = status.HTTP_404_NOT_FOUND
        return {"error": "Key not found in cache or main memory"}

@app.post("/cache/{key}", status_code=status.HTTP_201_CREATED)
async def http_write(key: str, payload: WriteRequest):
    """(Klien-facing) Tulis data ke cache."""
    await node.write(key, payload.value)
    return {"status": "written", "key": key, "value": payload.value}

@app.post("/bus/signal")
async def http_bus_signal(payload: BusSignalRequest):
    """(Internal) Endpoint untuk 'snooping' antar node."""
    logging.debug(f"[{NODE_ID}] Menerima Bus Signal: {payload.action} {payload.key}")
    return await node.handle_bus_signal(payload.action, payload.key)

# --- Menjalankan Server ---
if __name__ == "__main__":
    uvicorn.run(
        "main_cache:app",
        host="0.0.0.0",
        port=PORT,
        reload=False
    )