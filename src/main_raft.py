import sys
import os
import asyncio
import uvicorn
import logging
from fastapi import FastAPI, Response, status
from contextlib import asynccontextmanager

# Import RaftNode dan models
from consensus.raft import RaftNode
from nodes.lock_manager import LockManager
from models import RequestVotePayload, AppendEntriesPayload, ClientRequestPayload
from utils.config import settings, parse_peer_config

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# --- Ambil Konfigurasi dari Environment ---
NODE_ID = os.environ.get("NODE_ID")
PORT = os.environ.get("PORT")

if not NODE_ID or not PORT:
    print("Error: Env variables NODE_ID dan PORT harus di-set.")
    print("Contoh: $env:NODE_ID='node1'; $env:PORT='8081'; python src/main_raft.py")
    sys.exit(1)

PORT = int(PORT)

# --- Setup Peers dari Config ---
all_peers_map = parse_peer_config(settings.RAFT_PEERS)
peers = {pid: url for pid, url in all_peers_map.items() if pid != NODE_ID}

# --- Inisialisasi Raft Node ---
node = RaftNode(NODE_ID, peers)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Kode ini berjalan saat startup
    logging.info(f"Memulai Raft node loop untuk {NODE_ID}...")
    asyncio.create_task(node.run())
    
    yield
    
    # Kode ini berjalan saat shutdown
    logging.info(f"Mematikan {NODE_ID}...")

# --- Inisialisasi FastAPI App ---
app = FastAPI(title=f"Raft Lock Manager - {NODE_ID}", lifespan=lifespan)

# --- API Endpoints ---

@app.post("/request_vote")
async def rpc_request_vote(payload: RequestVotePayload):
    return await node.handle_request_vote(payload)

@app.post("/append_entries")
async def rpc_append_entries(payload: AppendEntriesPayload):
    return await node.handle_append_entries(payload)

@app.post("/request_lock", status_code=status.HTTP_200_OK)
async def client_lock_request(payload: ClientRequestPayload, response: Response):
    result = await node.handle_client_request(payload)
    if result.get("error"):
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"error": "Bukan Leader. Coba lagi nanti."}
    if result.get("status") == "waiting":
        response.status_code = status.HTTP_202_ACCEPTED
    return result

# --- Menjalankan Server ---
if __name__ == "__main__":
    uvicorn.run(
        "main_raft:app",  
        host="0.0.0.0",  # <- PERBAIKAN PENTING
        port=PORT,
        reload=False
    )