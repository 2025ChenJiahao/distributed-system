import hashlib
import bisect
import math
import redis
import json

class ConsistentHash:
    def __init__(self, nodes=None, replicas=3, use_redis=False, redis_host='localhost', redis_port=6379):
        """
        初始化一致性哈希环
        :param nodes: 初始节点列表
        :param replicas: 每个节点的虚拟节点数
        :param use_redis: 是否使用Redis作为分布式存储
        :param redis_host: Redis主机地址
        :param redis_port: Redis端口
        """
        self.replicas = replicas
        self.ring = []  # 哈希环，存储虚拟节点的哈希值
        self.node_map = {}  # 虚拟节点到实际节点的映射
        self.use_redis = use_redis
        self.redis_client = None
        
        # 初始化Redis连接
        if use_redis:
            try:
                self.redis_client = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
                self.redis_client.ping()
                print("Redis连接成功")
                # 从Redis加载哈希环数据
                self._load_from_redis()
            except Exception as e:
                print(f"Redis连接失败，将使用本地存储: {e}")
                self.use_redis = False
        
        # 如果Redis加载失败或未使用Redis，使用本地初始化
        if not self.use_redis or not self.ring:
            if nodes:
                for node in nodes:
                    self.add_node(node)
    
    def _hash(self, key):
        """
        计算键的哈希值
        :param key: 要哈希的键
        :return: 哈希值
        """
        return int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)
    
    def add_node(self, node):
        """
        添加节点到哈希环
        :param node: 节点标识
        """
        for i in range(self.replicas):
            virtual_node = f"{node}:{i}"
            hash_val = self._hash(virtual_node)
            bisect.insort(self.ring, hash_val)
            self.node_map[hash_val] = node
        
        # 同步到Redis
        if self.use_redis:
            self._save_to_redis()
    
    def remove_node(self, node):
        """
        从哈希环中移除节点
        :param node: 节点标识
        """
        for i in range(self.replicas):
            virtual_node = f"{node}:{i}"
            hash_val = self._hash(virtual_node)
            if hash_val in self.node_map:
                self.ring.remove(hash_val)
                del self.node_map[hash_val]
        
        # 同步到Redis
        if self.use_redis:
            self._save_to_redis()
    
    def get_node(self, key):
        """
        获取键对应的节点
        :param key: 要查找的键
        :return: 对应的节点
        """
        if not self.ring:
            return None
        
        hash_val = self._hash(key)
        idx = bisect.bisect_right(self.ring, hash_val)
        if idx == len(self.ring):
            idx = 0
        return self.node_map[self.ring[idx]]
    
    def get_nodes(self, key, count=1):
        """
        获取键对应的多个节点（用于副本）
        :param key: 要查找的键
        :param count: 需要的节点数
        :return: 节点列表
        """
        if not self.ring:
            return []
        
        nodes = []
        seen = set()
        
        hash_val = self._hash(key)
        idx = bisect.bisect_right(self.ring, hash_val)
        
        while len(nodes) < count and len(seen) < len(self.node_map):
            if idx == len(self.ring):
                idx = 0
            
            node = self.node_map[self.ring[idx]]
            if node not in seen:
                nodes.append(node)
                seen.add(node)
            
            idx += 1
        
        return nodes
    
    def get_ring_distribution(self):
        """
        获取哈希环上的节点分布
        :return: 节点分布字典
        """
        distribution = {}
        for hash_val, node in self.node_map.items():
            if node not in distribution:
                distribution[node] = 0
            distribution[node] += 1
        return distribution
    
    def _save_to_redis(self):
        """
        将哈希环数据保存到Redis
        """
        if self.redis_client:
            try:
                # 保存哈希环
                self.redis_client.set('consistent_hash:ring', json.dumps(self.ring))
                # 保存节点映射
                node_map_serializable = {str(k): v for k, v in self.node_map.items()}
                self.redis_client.set('consistent_hash:node_map', json.dumps(node_map_serializable))
            except Exception as e:
                print(f"保存到Redis失败: {e}")
    
    def _load_from_redis(self):
        """
        从Redis加载哈希环数据
        """
        if self.redis_client:
            try:
                # 加载哈希环
                ring_data = self.redis_client.get('consistent_hash:ring')
                if ring_data:
                    self.ring = json.loads(ring_data)
                
                # 加载节点映射
                node_map_data = self.redis_client.get('consistent_hash:node_map')
                if node_map_data:
                    node_map_serializable = json.loads(node_map_data)
                    self.node_map = {int(k): v for k, v in node_map_serializable.items()}
            except Exception as e:
                print(f"从Redis加载失败: {e}")
    
    def save_data(self, key, value):
        """
        保存数据到对应节点
        :param key: 数据键
        :param value: 数据值
        """
        node = self.get_node(key)
        if node:
            if self.use_redis:
                # 使用Redis存储数据
                try:
                    self.redis_client.hset(f'node:{node}:data', key, json.dumps(value))
                    # 保存备份数据
                    self.redis_client.hset('backup:data', key, json.dumps(value))
                except Exception as e:
                    print(f"保存数据到Redis失败: {e}")
            return node
        return None
    
    def get_data(self, key):
        """
        从对应节点获取数据
        :param key: 数据键
        :return: 数据值
        """
        node = self.get_node(key)
        if node:
            if self.use_redis:
                # 从Redis获取数据
                try:
                    data = self.redis_client.hget(f'node:{node}:data', key)
                    if data:
                        return json.loads(data)
                    # 如果节点数据不存在，尝试从备份获取
                    backup_data = self.redis_client.hget('backup:data', key)
                    if backup_data:
                        return json.loads(backup_data)
                except Exception as e:
                    print(f"从Redis获取数据失败: {e}")
        return None
    
    def get_node_data_keys(self, node):
        """
        获取节点的所有数据键
        :param node: 节点标识
        :return: 数据键列表
        """
        if self.use_redis:
            try:
                return self.redis_client.hkeys(f'node:{node}:data')
            except Exception as e:
                print(f"获取节点数据键失败: {e}")
        return []
    
    def remove_node_data(self, node):
        """
        移除节点的所有数据
        :param node: 节点标识
        """
        if self.use_redis:
            try:
                self.redis_client.delete(f'node:{node}:data')
            except Exception as e:
                print(f"移除节点数据失败: {e}")
