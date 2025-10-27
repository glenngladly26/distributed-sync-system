import sys
import os
import asyncio
import uvicorn
import logging
import redis.asyncio as redis
from fastapi import FastAPI, Response, status, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel
from contextlib import asynccontextmanager

# Import
from nodes.queue_node import QueueNode
from utils.consistent_hasher import ConsistentHasher
from utils.config import settings, parse_peer_config
from fastapi.middleware.cors import CORSMiddleware

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# --- Konfigurasi ---
NODE_ID = os.environ.get("NODE_ID")
PORT = os.environ.get("PORT")

if not NODE_ID or not PORT:
    print("Error: Env variables NODE_ID dan PORT harus di-set.")
    print("Contoh: $env:NODE_ID='qnode1'; $env:PORT='9001'; python src/main_queue.py")
    sys.exit(1)
    
PORT = int(PORT)

# --- Setup Peers & Hash Ring ---
node_urls = parse_peer_config(settings.QUEUE_PEERS)
REDIS_URL = settings.REDIS_URL
hasher = ConsistentHasher(node_urls)

# --- Inisialisasi Redis Pool dan Node ---
redis_pool = redis.ConnectionPool.from_url(REDIS_URL, max_connections=20)
node = QueueNode(NODE_ID, redis_pool)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Tidak ada yang perlu dijalankan saat startup
    yield
    # Kode ini berjalan saat shutdown
    logging.info(f"Menutup koneksi Redis untuk {NODE_ID}...")
    await node.close_redis()

# --- Inisialisasi FastAPI App ---
app = FastAPI(title=f"Distributed Queue - {NODE_ID}", lifespan=lifespan)

# Tambahkan Middleware CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Model Data ---
class EnqueueRequest(BaseModel):
    message: dict

# --- API Endpoints ---

@app.post("/enqueue/{topic}", status_code=status.HTTP_202_ACCEPTED)
async def http_enqueue(topic: str, payload: EnqueueRequest, request: Request, response: Response):
    target_node_id = hasher.get_node(topic)
    
    if target_node_id != NODE_ID:
        target_url = hasher.get_node_url(topic)
        redirect_url = f"{target_url}{request.url.path}"
        logging.warning(f"[{NODE_ID}] Redirecting ENQUEUE {topic} ke {target_node_id}")
        return RedirectResponse(url=redirect_url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)

    list_length = await node.enqueue(topic, payload.message)
    if list_length > 0:
        return {"status": "enqueued", "topic": topic, "queue_length": list_length}
    else:
        response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
        return {"status": "error", "message": "Gagal menyimpan ke Redis"}

@app.get("/dequeue/{topic}", status_code=status.HTTP_200_OK)
async def http_dequeue(topic: str, request: Request, response: Response):
    target_node_id = hasher.get_node(topic)
    
    if target_node_id != NODE_ID:
        target_url = hasher.get_node_url(topic)
        redirect_url = f"{target_url}{request.url.path}"
        logging.warning(f"[{NODE_ID}] Redirecting DEQUEUE {topic} ke {target_node_id}")
        return RedirectResponse(url=redirect_url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)

    message = await node.dequeue(topic, timeout=10)
    
    if message:
        return {"status": "dequeued", "topic": topic, "message": message}
    else:
        response.status_code = status.HTTP_204_NO_CONTENT
        return response

@app.get("/health")
def health_check():
    return {"node_id": NODE_ID, "status": "ok"}

# --- Menjalankan Server ---
if __name__ == "__main__":
    uvicorn.run(
        "main_queue:app",
        host="0.0.0.0",
        port=PORT,
        reload=False
    )