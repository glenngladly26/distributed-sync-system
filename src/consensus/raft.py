import asyncio
import random
import aiohttp
from enum import Enum
import logging

from models import RequestVotePayload, AppendEntriesPayload, ClientRequestPayload
from communication.message_passing import P2PClient
from nodes.lock_manager import LockManager

# Setup logging dasar
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

class NodeState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3

class RaftNode:
    def __init__(self, node_id, peers):
        self.node_id = node_id  
        self.peers = peers
        self.state = NodeState.FOLLOWER
        self.current_term = 0
        self.voted_for = None
        self.log = []  
        self.commit_index = 0
        self.last_applied = 0
        
        self.lock_manager = LockManager(node_id)
        self.client = P2PClient() 

        self.election_timeout = self._reset_election_timeout()
        self.last_heartbeat = asyncio.get_event_loop().time()

        self.next_index = {peer_id: 1 for peer_id in self.peers}
        self.match_index = {peer_id: 0 for peer_id in self.peers}

    def _reset_election_timeout(self):
        return random.uniform(5.0, 10.0)

    # --- Logika Utama (State Transitions) ---

    async def run(self):
        logging.info(f"[{self.node_id}] Memulai sebagai {self.state}")
        while True:
            if self.state == NodeState.FOLLOWER:
                await self.run_follower()
            elif self.state == NodeState.CANDIDATE:
                await self.run_candidate()
            elif self.state == NodeState.LEADER:
                await self.run_leader()

    async def run_follower(self):
        time_elapsed = asyncio.get_event_loop().time() - self.last_heartbeat
        if time_elapsed > self.election_timeout:
            logging.warning(f"[{self.node_id}] Timeout! ({(time_elapsed):.2f}s > {self.election_timeout:.2f}s). Menjadi kandidat.")
            self.state = NodeState.CANDIDATE
        await asyncio.sleep(0.1) 

    async def run_candidate(self):
        logging.info(f"[{self.node_id}] Memulai pemilihan untuk Term {self.current_term + 1}")
        self.current_term += 1
        self.voted_for = self.node_id
        votes_received = 1
        
        self.election_timeout = self._reset_election_timeout()
        self.last_heartbeat = asyncio.get_event_loop().time()

        tasks = [self._send_request_vote(peer_id) for peer_id in self.peers]
        results = await asyncio.gather(*tasks)

        for (granted, term) in results:
            if term > self.current_term:
                logging.info(f"[{self.node_id}] Mundur ke Follower (term {term} lebih baru)")
                self.state = NodeState.FOLLOWER
                self.current_term = term
                return
            if granted:
                votes_received += 1

        majority = (len(self.peers) + 1) // 2 + 1
        if votes_received >= majority:
            logging.info(f"[{self.node_id}] Terpilih sebagai Leader untuk Term {self.current_term} (votes: {votes_received})")
            self.state = NodeState.LEADER
            self.next_index = {peer_id: len(self.log) + 1 for peer_id in self.peers}
            self.match_index = {peer_id: 0 for peer_id in self.peers}
        else:
            logging.info(f"[{self.node_id}] Pemilihan gagal (votes: {votes_received}). Kembali ke Follower.")
            self.state = NodeState.FOLLOWER

    async def run_leader(self):
        tasks = [self._send_append_entries(peer_id) for peer_id in self.peers]
        await asyncio.gather(*tasks)
        
        self._check_commit()

        await asyncio.sleep(1.0) 

    # --- Logika RPC (Pengirim - Tetap menggunakan aiohttp) ---

    async def _send_request_vote(self, peer_id):
        """Mengirim RPC RequestVote ke peer."""
        url = f"{self.peers[peer_id]}/request_vote"
        payload = {
            'term': self.current_term,
            'candidate_id': self.node_id,
            'last_log_index': len(self.log),
            'last_log_term': self.log[-1]['term'] if self.log else 0
        }
        # Gunakan klien terpusat
        return await self.client.send_request_vote(url, payload)

    async def _send_append_entries(self, peer_id):
        """Mengirim RPC AppendEntries (termasuk heartbeat)."""
        url = f"{self.peers[peer_id]}/append_entries"
        
        # TODO: Logika untuk mengirim entri log yang sebenarnya
        entries = [] 
        
        payload = {
            'term': self.current_term,
            'leader_id': self.node_id,
            'prev_log_index': 0, # TODO: Perlu implementasi penuh
            'prev_log_term': 0,  # TODO: Perlu implementasi penuh
            'entries': entries,
            'leader_commit': self.commit_index
        }
        
        data = await self.client.send_append_entries(url, payload)
        if data and not data['success'] and data['term'] > self.current_term:
            logging.info(f"[{self.node_id}] Mundur ke Follower (term {data['term']} lebih baru)")
            self.state = NodeState.FOLLOWER
            self.current_term = data['term']

    # --- Logika RPC (Penerima / Server - Diubah untuk FastAPI) ---

    async def handle_request_vote(self, payload: RequestVotePayload):
        data = payload.dict()
        logging.debug(f"[{self.node_id}] Menerima RequestVote from {data['candidate_id']} for term {data['term']}")

        vote_granted = False
        if data['term'] < self.current_term:
            vote_granted = False
        elif data['term'] > self.current_term:
            self.state = NodeState.FOLLOWER
            self.current_term = data['term']
            self.voted_for = None

        if (self.voted_for is None or self.voted_for == data['candidate_id']):
            # TODO: Tambahkan pengecekan kelengkapan log
            vote_granted = True
            self.voted_for = data['candidate_id']
            self.last_heartbeat = asyncio.get_event_loop().time() 
            logging.info(f"[{self.node_id}] Memberikan vote ke {data['candidate_id']} untuk term {data['term']}")
        
        return {'term': self.current_term, 'vote_granted': vote_granted}

    async def handle_append_entries(self, payload: AppendEntriesPayload):
        data = payload.dict()

        if data['term'] < self.current_term:
            return {'term': self.current_term, 'success': False}

        self.last_heartbeat = asyncio.get_event_loop().time()
        
        if self.state != NodeState.FOLLOWER:
            logging.info(f"[{self.node_id}] Menerima AppendEntries dari Leader {data['leader_id']}, kembali ke Follower.")
            self.state = NodeState.FOLLOWER
            self.current_term = data['term']
        
        # TODO: Logika replikasi log

        if data['leader_commit'] > self.commit_index:
            self.commit_index = min(data['leader_commit'], len(self.log))
            self._apply_committed_logs()

        return {'term': self.current_term, 'success': True}

    def _apply_committed_logs(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self.log[self.last_applied - 1]['command']
            logging.info(f"[{self.node_id}] Menerapkan log {self.last_applied}: {command}")
            self.lock_manager.apply(command)
            
    def _check_commit(self):
        # TODO: Implementasi logika commit
        pass

    # --- API Klien (Diubah untuk FastAPI) ---

    async def handle_client_request(self, payload: ClientRequestPayload):
        if self.state != NodeState.LEADER:
            return {'error': 'Bukan Leader. Coba lagi nanti.'}

        command = payload.dict()
        # Konversi Enum ke string
        command['op'] = command['op'].value
        if command['mode']:
             command['mode'] = command['mode'].value
             
        logging.info(f"[{self.node_id}] Menerima permintaan klien: {command}")
        
        log_entry = {'term': self.current_term, 'command': command}
        self.log.append(log_entry)
        
        tasks = [self._send_append_entries(peer_id) for peer_id in self.peers]
        await asyncio.gather(*tasks) 
        
        # TODO: Implementasi commit yang benar (jangan apply langsung)
        result = self.lock_manager.apply(command)

        return result