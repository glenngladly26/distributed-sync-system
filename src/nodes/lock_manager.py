import logging
from enum import Enum
from collections import deque

class LockState(Enum):
    FREE = 0
    SHARED = 1
    EXCLUSIVE = 2

class LockManager:
    def __init__(self, node_id):
        self.node_id = node_id
        # State utama dari semua lock
        # self.locks['res_A'] = {'state': LockState.EXCLUSIVE, 'owners': {'client_1'}}
        self.locks = {}
        # Antrian permintaan yang menunggu
        # self.wait_queue['res_A'] = deque([('client_2', 'shared'), ...])
        self.wait_queue = {}
        # Untuk deteksi deadlock
        # self.client_waits_for['client_2'] = 'res_A'
        self.client_waits_for = {}

    def apply(self, command):
        """
        Titik masuk tunggal untuk mengubah state.
        Dipanggil oleh Raft SETELAH command di-commit.
        """
        op = command.get('op')
        lock_name = command.get('lock_name')
        client_id = command.get('client_id')
        
        if op == 'acquire':
            mode = command.get('mode')
            return self._acquire(lock_name, client_id, mode)
        elif op == 'release':
            return self._release(lock_name, client_id)
        else:
            return {'status': 'error', 'message': 'Operasi tidak dikenal'}

    def _acquire(self, lock_name, client_id, mode):
        if lock_name not in self.locks:
            self.locks[lock_name] = {'state': LockState.FREE, 'owners': set()}
            self.wait_queue[lock_name] = deque()

        lock = self.locks[lock_name]
        
        # Cek apakah bisa langsung dapat lock
        can_grant = False
        if lock['state'] == LockState.FREE:
            can_grant = True
        elif lock['state'] == LockState.SHARED and mode == 'shared':
            can_grant = True

        if can_grant and not self.wait_queue[lock_name]:
            # Berikan lock
            lock['state'] = LockState.EXCLUSIVE if mode == 'exclusive' else LockState.SHARED
            lock['owners'].add(client_id)
            logging.info(f"[{self.node_id}] Lock {lock_name} ({mode}) diberikan ke {client_id}")
            return {'status': 'granted', 'lock': lock_name}
        else:
            # Masukkan ke antrian tunggu
            self.wait_queue[lock_name].append((client_id, mode))
            self.client_waits_for[client_id] = lock_name # Untuk deadlock
            logging.info(f"[{self.node_id}] {client_id} menunggu lock {lock_name} ({mode})")
            return {'status': 'waiting', 'lock': lock_name}

    def _release(self, lock_name, client_id):
        if lock_name not in self.locks or client_id not in self.locks[lock_name]['owners']:
            return {'status': 'error', 'message': 'Lock tidak dimiliki'}

        lock = self.locks[lock_name]
        lock['owners'].remove(client_id)
        
        if self.client_waits_for.get(client_id) == lock_name:
             del self.client_waits_for[client_id]

        if not lock['owners']:
            lock['state'] = LockState.FREE
            logging.info(f"[{self.node_id}] Lock {lock_name} dilepas oleh {client_id}. Status: FREE")
            # Coba proses antrian
            self._process_wait_queue(lock_name)
        else:
            logging.info(f"[{self.node_id}] Lock {lock_name} dilepas (shared) oleh {client_id}")
            
        return {'status': 'released', 'lock': lock_name}

    def _process_wait_queue(self, lock_name):
        """Coba berikan lock ke permintaan yang menunggu."""
        if not self.wait_queue.get(lock_name):
            return

        lock = self.locks[lock_name]
        
        if not self.wait_queue[lock_name]: return

        waiting_client, waiting_mode = self.wait_queue[lock_name][0]
        
        if waiting_mode == 'exclusive':
            if lock['state'] == LockState.FREE:
                self.wait_queue[lock_name].popleft()
                self._acquire(lock_name, waiting_client, waiting_mode)
        
        elif waiting_mode == 'shared':
            while self.wait_queue[lock_name] and self.wait_queue[lock_name][0][1] == 'shared':
                waiting_client_sh, mode_sh = self.wait_queue[lock_name].popleft()
                self._acquire(lock_name, waiting_client_sh, mode_sh)
                
    def detect_deadlock(self):
        """
        Implementasi Deadlock Detection menggunakan Wait-For-Graph.
        Jalankan ini secara periodik HANYA PADA LEADER.
        """
        adj = {} 
        
        for waiting_client, resource in self.client_waits_for.items():
            if resource not in self.locks: continue
            
            owners = self.locks[resource]['owners']
            for owner_client in owners:
                if waiting_client not in adj:
                    adj[waiting_client] = []
                adj[waiting_client].append(owner_client)

        path = set()
        visited = set()

        def dfs(node):
            path.add(node)
            visited.add(node)
            for neighbour in adj.get(node, []):
                if neighbour not in visited:
                    if dfs(neighbour):
                        return True
                elif neighbour in path:
                    return True
            path.remove(node)
            return False

        for client in adj.keys():
            if client not in visited:
                if dfs(client):
                    logging.error(f"[{self.node_id}] DEADLOCK terdeteksi melibatkan {client} dan path {path}")
                    return True
        
        return False