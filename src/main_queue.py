import sys
import os # <--- DIUBAH (Import sys tidak lagi diperlukan, os diperlukan)
import asyncio
import uvicorn
import logging
import redis.asyncio as redis
from fastapi import FastAPI, Response, status, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

# Import
from nodes.queue_node import QueueNode
from utils.consistent_hasher import ConsistentHasher
from utils.config import settings, parse_peer_config
from fastapi.middleware.cors import CORSMiddleware

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# --- Konfigurasi (DIUBAH) ---
# Mengambil config dari environment variables dan file .env
NODE_ID = os.environ.get("NODE_ID")
PORT = os.environ.get("PORT")

if not NODE_ID or not PORT:
    print("Error: Env variables NODE_ID dan PORT harus di-set.")
    print("Contoh: $env:NODE_ID='qnode1'; $env:PORT='9001'; python src/main_queue.py")
    sys.exit(1)
    
PORT = int(PORT)

# --- Setup Peers & Hash Ring (DIUBAH) ---
# Mengambil config dari settings (file .env)
node_urls = parse_peer_config(settings.QUEUE_PEERS)
REDIS_URL = settings.REDIS_URL # Mengambil REDIS_URL dari settings

# Global Hasher (dibaca oleh semua request)
hasher = ConsistentHasher(node_urls)

# --- Inisialisasi FastAPI App, Redis Pool, dan Queue Node ---
app = FastAPI(title=f"Distributed Queue - {NODE_ID}")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Mengizinkan semua origin
    allow_credentials=True,
    allow_methods=["*"],  # Mengizinkan semua method (GET, POST, OPTIONS, dll)
    allow_headers=["*"],  # Mengizinkan semua header
)

# Menggunakan REDIS_URL dari settings
redis_pool = redis.ConnectionPool.from_url(REDIS_URL, max_connections=20) 

# Global Node (singleton untuk app ini)
node = QueueNode(NODE_ID, redis_pool)

@app.on_event("shutdown")
async def shutdown_event():
    await node.close_redis()

# --- Model Data ---
class EnqueueRequest(BaseModel):
    message: dict

# --- API Endpoints (TIDAK BERUBAH) ---

@app.post("/enqueue/{topic}", status_code=status.HTTP_202_ACCEPTED)
async def http_enqueue(topic: str, payload: EnqueueRequest, request: Request, response: Response):
    """
    Titik masuk untuk mengirim pesan.
    Akan me-redirect jika node ini bukan pemiliknya.
    """
    target_node_id = hasher.get_node(topic)
    
    if target_node_id != NODE_ID:
        # Jika bukan saya pemiliknya, redirect ke node yang benar
        target_url = hasher.get_node_url(topic)
        redirect_url = f"{target_url}{request.url.path}"
        logging.warning(f"[{NODE_ID}] Redirecting ENQUEUE {topic} ke {target_node_id}")
        return RedirectResponse(url=redirect_url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)

    # Jika saya adalah pemiliknya, proses
    list_length = await node.enqueue(topic, payload.message)
    if list_length > 0:
        return {"status": "enqueued", "topic": topic, "queue_length": list_length}
    else:
        response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
        return {"status": "error", "message": "Gagal menyimpan ke Redis"}

@app.get("/dequeue/{topic}", status_code=status.HTTP_200_OK)
async def http_dequeue(topic: str, request: Request, response: Response):
    """
    Titik masuk untuk mengambil pesan.
    Akan me-redirect jika node ini bukan pemiliknya.
    """
    target_node_id = hasher.get_node(topic)
    
    if target_node_id != NODE_ID:
        # Redirect
        target_url = hasher.get_node_url(topic)
        redirect_url = f"{target_url}{request.url.path}"
        logging.warning(f"[{NODE_ID}] Redirecting DEQUEUE {topic} ke {target_node_id}")
        return RedirectResponse(url=redirect_url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)

    # Jika saya pemiliknya, proses
    message = await node.dequeue(topic, timeout=10) # Timeout 10 detik
    
    if message:
        return {"status": "dequeued", "topic": topic, "message": message}
    else:
        response.status_code = status.HTTP_204_NO_CONTENT
        return response

@app.get("/health")
def health_check():
    """Untuk health check (opsional tapi bagus)"""
    return {"node_id": NODE_ID, "status": "ok"}


# --- Menjalankan Server (TIDAK BERUBAH) ---
if __name__ == "__main__":
    logging.info(f"Menjalankan Queue Node {NODE_ID} di http://localhost:{PORT}")
    
    uvicorn.run(
        "main_queue:app",
        host="localhost",
        port=PORT,
        reload=False
    )