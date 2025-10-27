import sys
import os
import asyncio
import uvicorn
import logging
from fastapi import FastAPI, Response, status

# Import RaftNode dan models
from consensus.raft import RaftNode
from nodes.lock_manager import LockManager
from models import RequestVotePayload, AppendEntriesPayload, ClientRequestPayload
# Import config BARU
from utils.config import settings, parse_peer_config

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# --- Ambil Konfigurasi dari Environment ---
# Kita harus memberi tahu skrip ini 'siapa dia' melalui env var
NODE_ID = os.environ.get("NODE_ID")
PORT = os.environ.get("PORT")

if not NODE_ID or not PORT:
    print("Error: Env variables NODE_ID dan PORT harus di-set.")
    print("Contoh: $env:NODE_ID='node1'; $env:PORT='8081'; python src/main_raft.py")
    sys.exit(1)

PORT = int(PORT)

# --- Setup Peers dari Config ---
# 'settings.RAFT_PEERS' diambil dari file .env
all_peers_map = parse_peer_config(settings.RAFT_PEERS)
peers = {pid: url for pid, url in all_peers_map.items() if pid != NODE_ID}

# --- Inisialisasi FastAPI App dan Raft Node ---
app = FastAPI(title=f"Raft Lock Manager - {NODE_ID}")
node = RaftNode(NODE_ID, peers)


@app.on_event("startup")
async def startup_event():
    logging.info(f"Memulai Raft node loop untuk {NODE_ID}...")
    asyncio.create_task(node.run())

# --- API Endpoints (TIDAK BERUBAH) ---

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
    logging.info(f"Menjalankan FastAPI server untuk {NODE_ID} di http://localhost:{PORT}")
    uvicorn.run(
        "main_raft:app", 
        host="localhost",
        port=PORT,
        reload=False
    )