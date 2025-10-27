import redis.asyncio as redis
import logging
import asyncio

class QueueNode:
    def __init__(self, node_id: str, redis_pool: redis.ConnectionPool):
        self.node_id = node_id
        self.redis = redis.Redis(connection_pool=redis_pool)
        logging.info(f"[{self.node_id}] QueueNode terhubung ke Redis.")

    def get_queue_name(self, topic: str) -> str:
        """Helper untuk konsistensi nama kunci di Redis"""
        return f"queue:{topic}"

    async def enqueue(self, topic: str, message: dict) -> int:
        """
        Mendorong pesan ke dalam antrian (daftar) di Redis.
        Memenuhi: Persistence (#3), Multiple Producers (#2)
        """
        try:
            q_name = self.get_queue_name(topic)
            # Serialize message (misal ke JSON string)
            message_str = str(message) # Simplifikasi, idealnya json.dumps
            
            logging.info(f"[{self.node_id}] ENQUEUE ke {q_name}")
            list_length = await self.redis.lpush(q_name, message_str)
            return list_length
        except Exception as e:
            logging.error(f"[{self.node_id}] Gagal enqueue ke {topic}: {e}")
            return -1

    async def dequeue(self, topic: str, timeout: int = 30) -> str | None:
        """
        Menarik pesan dari antrian menggunakan blocking pop.
        Memenuhi: Multiple Consumers (#2)
        """
        try:
            q_name = self.get_queue_name(topic)
            logging.info(f"[{self.node_id}] DEQUEUE (menunggu) dari {q_name}")
            
            # BRPOP adalah 'Blocking Right Pop'
            # Ini efisien, koneksi akan idle sampai ada data.
            result = await self.redis.brpop(q_name, timeout=timeout)
            
            if result:
                source_queue, message = result
                logging.info(f"[{self.node_id}] DEQUEUE {q_name} mendapat pesan.")
                return message.decode('utf-8')
            else:
                logging.warning(f"[{self.node_id}] DEQUEUE {q_name} timeout.")
                return None
        except Exception as e:
            logging.error(f"[{self.node_id}] Gagal dequeue dari {topic}: {e}")
            return None

    async def close_redis(self):
        """Tutup koneksi saat shutdown."""
        await self.redis.close()