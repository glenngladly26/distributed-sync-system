import pytest
from src.utils.consistent_hasher import ConsistentHasher
from src.utils.config import parse_peer_config, settings

# Fixture ini akan menyediakan instance 'ConsistentHasher' yang sudah dikonfigurasi
@pytest.fixture
def queue_hasher():
    """Menyediakan instance ConsistentHasher untuk cluster antrian."""
    # Kita gunakan 'settings' dari config.py untuk data yang realistis
    node_urls = parse_peer_config(settings.QUEUE_PEERS)
    return ConsistentHasher(node_urls)

def test_hasher_initialization(queue_hasher):
    """
    Tes Skenario: Periksa apakah hasher diinisialisasi dengan benar.
    Hasil: Harus berisi 3 node yang kita tentukan di .env.
    """
    # Verifikasi bahwa 'nodes' di dalam class adalah dict yang kita harapkan
    assert len(queue_hasher.nodes) == 3
    assert "qnode1" in queue_hasher.nodes
    assert "qnode2" in queue_hasher.nodes
    assert "qnode3" in queue_hasher.nodes
    
    # Verifikasi bahwa URL-nya benar (menggunakan nama service, bukan localhost)
    assert queue_hasher.nodes["qnode1"] == "http://qnode1:9001"

def test_get_node_is_consistent(queue_hasher):
    """
    Tes Skenario: Panggil get_node() DUA KALI dengan kunci yang SAMA.
    Hasil: Harus SELALU mengembalikan node yang SAMA.
    """
    # Arrange
    key = "topik_pesanan_penting"

    # Act
    node_call_1 = queue_hasher.get_node(key)
    node_call_2 = queue_hasher.get_node(key)

    # Assert
    assert node_call_1 == node_call_2
    
def test_get_node_is_valid(queue_hasher):
    """
    Tes Skenario: Panggil get_node() dengan kunci acak.
    Hasil: Node yang dikembalikan harus salah satu dari node yang ada.
    """
    # Arrange
    key = "kunci_acak_string_apapun_12345"
    valid_nodes = ["qnode1", "qnode2", "qnode3"]
    
    # Act
    node = queue_hasher.get_node(key)
    
    # Assert
    assert node in valid_nodes

def test_get_node_url_is_valid(queue_hasher):
    """
    Tes Skenario: Panggil get_node_url() dengan kunci acak.
    Hasil: URL yang dikembalikan harus salah satu dari URL node yang ada.
    """
    # Arrange
    key = "kunci_acak_lainnya_xyz"
    valid_urls = [
        "http://qnode1:9001",
        "http://qnode2:9002",
        "http://qnode3:9003"
    ]
    
    # Act
    url = queue_hasher.get_node_url(key)
    
    # Assert
    assert url in valid_urls