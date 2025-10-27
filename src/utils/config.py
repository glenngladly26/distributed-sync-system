from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    # Membaca file .env
    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8')

    # Raft settings
    RAFT_PEERS: str = "node1:8081,node2:8082,node3:8083"
    
    # Queue settings
    QUEUE_PEERS: str = "qnode1:9001,qnode2:9002,qnode3:9003"
    REDIS_URL: str = "redis://localhost:6379"

    CACHE_PEERS: str = "cnode1:7001,cnode2:7002,cnode3:7003"

# Buat satu instance 'settings' yang akan diimpor oleh file lain
settings = Settings()

# Anda bisa tambahkan fungsi helper di sini jika mau
def parse_peer_config(peer_string: str) -> dict:
    """Mengubah string 'id:port,id:port' menjadi dict {id: url}"""
    node_urls = {}
    if not peer_string:
        return node_urls
        
    for p in peer_string.split(','):
        p_id, p_port = p.split(':')
        node_urls[p_id] = f"http://localhost:{p_port}"
    return node_urls