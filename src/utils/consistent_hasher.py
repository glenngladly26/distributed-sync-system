from uhashring import HashRing

class ConsistentHasher:
    def __init__(self, node_urls: dict):
        """
        Inisialisasi cincin hash.
        :param node_urls: Kamus berisi { 'node_id': 'http://url:port' }
        """
        self.nodes = node_urls
        self.ring = HashRing(nodes=list(self.nodes.keys()))
        print(f"Consistent Hashing Ring dibuat dengan nodes: {list(self.nodes.keys())}")

    def get_node(self, key: str) -> str:
        """
        Mendapatkan node_id yang bertanggung jawab atas kunci ini.
        """
        return self.ring.get_node(key)

    def get_node_url(self, key: str) -> str:
        """
        Mendapatkan URL lengkap dari node yang bertanggung jawab.
        """
        node_id = self.get_node(key)
        return self.nodes[node_id]