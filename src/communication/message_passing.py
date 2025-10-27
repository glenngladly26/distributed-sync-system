import aiohttp
import logging

class P2PClient:
    """
    Klien terpusat untuk komunikasi peer-to-peer (antar node).
    Menggunakan aiohttp.
    """
    
    def __init__(self):
        # Dalam aplikasi produksi, Anda mungkin ingin mengelola satu ClientSession
        # tapi untuk kesederhanaan, kita akan buat per request.
        logging.info("P2PClient diinisialisasi.")

    async def send_request_vote(self, target_url: str, payload: dict) -> tuple:
        """Mengirim RPC RequestVote ke peer."""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(target_url, json=payload, timeout=1.0) as response:
                    if response.status == 200:
                        data = await response.json()
                        return data['vote_granted'], data['term']
        except Exception as e:
            logging.error(f"Gagal mengirim RequestVote ke {target_url}: {e}")
        return False, 0

    async def send_append_entries(self, target_url: str, payload: dict) -> dict | None:
        """Mengirim RPC AppendEntries ke peer."""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(target_url, json=payload, timeout=1.0) as response:
                    if response.status == 200:
                        return await response.json()
        except Exception as e:
            logging.error(f"Gagal mengirim AppendEntries ke {target_url}: {e}")
        return None
    
    async def send_bus_signal(self, target_url: str, payload: dict) -> dict | None:
        """Mengirim sinyal 'bus' (Read/Invalidate) ke peer cache."""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(target_url, json=payload, timeout=1.0) as response:
                    # Kita mengharapkan respons JSON yang memberitahu kita state peer
                    if response.status == 200:
                        return await response.json()
        except Exception as e:
            logging.error(f"Gagal mengirim Bus Signal ke {target_url}: {e}")
        # Jika gagal, asumsikan peer tidak memiliki data (state 'I')
        return {"remote_state": "I"}