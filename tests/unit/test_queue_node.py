import pytest
import pytest_asyncio
from unittest.mock import MagicMock, AsyncMock

from src.nodes.queue_node import QueueNode

# Tanda ini memberi tahu pytest untuk menangani semua tes di file ini
# sebagai tes asyncio.
pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def mocked_redis_pool(mocker):
    """
    Fixture ini membuat 'pool' Redis palsu (mock)
    dan 'klien' Redis palsu.
    """
    # Buat mock untuk klien Redis. Kita butuh AsyncMock untuk metode async.
    mock_redis_client = MagicMock()
    mock_redis_client.lpush = AsyncMock(return_value=1) # Pura-pura lpush berhasil
    mock_redis_client.brpop = AsyncMock(return_value=(b'queue:test', b'pesan tes'))
    mock_redis_client.close = AsyncMock()

    # Buat mock untuk pool koneksi
    mock_pool = MagicMock()
    
    # Perintahkan 'redis.Redis' untuk mengembalikan klien palsu kita
    # Ini adalah bagian 'patching' yang penting
    mocker.patch('redis.asyncio.Redis', return_value=mock_redis_client)
    
    return mock_pool, mock_redis_client

@pytest_asyncio.fixture
async def queue_node(mocked_redis_pool):
    """Menyediakan instance QueueNode dengan koneksi Redis palsu."""
    mock_pool, _ = mocked_redis_pool
    # 'node_id' tidak terlalu penting di sini
    node = QueueNode(node_id="test_qnode", redis_pool=mock_pool)
    return node


async def test_enqueue_calls_redis_lpush(queue_node, mocked_redis_pool):
    """
    Tes Skenario: Memanggil node.enqueue().
    Hasil: Harus memanggil redis.lpush() dengan argumen yang benar.
    """
    # Arrange
    _, mock_redis_client = mocked_redis_pool
    topic = "pesanan"
    message = {"id": 123, "item": "buku"}

    # Act
    result_len = await queue_node.enqueue(topic, message)

    # Assert
    assert result_len == 1 # Memastikan return value dari mock (1) diteruskan
    
    # Verifikasi bahwa redis.lpush dipanggil TEPAT SATU KALI
    mock_redis_client.lpush.assert_called_once()
    
    # Verifikasi argumen yang digunakan untuk memanggil lpush
    mock_redis_client.lpush.assert_called_with(
        "queue:pesanan",         # Argumen pertama (nama antrian)
        str(message)             # Argumen kedua (pesan yang diserialisasi)
    )

async def test_dequeue_calls_redis_brpop(queue_node, mocked_redis_pool):
    """
    Tes Skenario: Memanggil node.dequeue() saat ada pesan.
    Hasil: Harus memanggil redis.brpop() dan mengembalikan pesan.
    """
    # Arrange
    _, mock_redis_client = mocked_redis_pool
    topic = "balasan"
    
    # Kita konfigurasikan mock brpop untuk mengembalikan pesan spesifik
    mock_redis_client.brpop.return_value = (b'queue:balasan', b'{"status": "ok"}')

    # Act
    message = await queue_node.dequeue(topic, timeout=5)

    # Assert
    assert message == '{"status": "ok"}' # Memastikan pesan di-decode
    
    # Verifikasi brpop dipanggil dengan argumen yang benar
    mock_redis_client.brpop.assert_called_once_with("queue:balasan", timeout=5)

async def test_dequeue_handles_timeout(queue_node, mocked_redis_pool):
    """
    Tes Skenario: Memanggil node.dequeue() tetapi brpop timeout.
    Hasil: Harus mengembalikan None.
    """
    # Arrange
    _, mock_redis_client = mocked_redis_pool
    
    # Konfigurasikan mock brpop untuk mengembalikan None (tanda timeout)
    mock_redis_client.brpop.return_value = None

    # Act
    message = await queue_node.dequeue("topik_kosong", timeout=5)

    # Assert
    assert message is None
    mock_redis_client.brpop.assert_called_once_with("queue:topik_kosong", timeout=5)