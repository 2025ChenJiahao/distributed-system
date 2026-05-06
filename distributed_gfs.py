"""
分布式GFS实现 - 哈希环聚类存储
核心特性：
1. 哈希环聚类展示：同一节点数据集中成一簇
2. 节点失效转移：顺时针迁移到最近在线节点
3. 节点恢复归位：自动重新认领原数据
4. 负载均衡：优先挂载到最小负载节点
"""
import os
import json
import shutil
from collections import defaultdict
from datetime import datetime

class DistributedGFS:
    def __init__(self, base_dir='storage'):
        self.base_dir = base_dir
        self.nodes = {}  # node_id -> {is_alive, email_ids, original_ids}
        self.hash_ring = {}  # node_id -> (start_hash, end_hash)
        self.email_map = {}  # email_id -> node_id
        self.original_location = {}  # email_id -> original_node_id (固定不变)
        self.temp_location = {}  # email_id -> temp_node_id
        self.backup_map = {}  # email_id -> backup_node_id (备份节点)
        self.pending_transfers = []
        
        # 10种颜色标识，用于可视化界面
        self.node_colors = {
            'node_1': '#FF6B6B',  # 红色
            'node_2': '#4ECDC4',  # 青色
            'node_3': '#45B7D1',  # 蓝色
            'node_4': '#96CEB4',  # 绿色
            'node_5': '#FFEAA7',  # 黄色
            'node_6': '#DDA0DD',  # 紫色
            'node_7': '#98D8C8',  # 蓝绿色
            'node_8': '#F7DC6F',  # 金黄色
            'node_9': '#BB8FCE',  # 紫罗兰色
            'node_10': '#85C1E9'  # 天蓝色
        }
        
        self._init_from_storage()
        self._load_state()
        self._scan_existing_emails()
    
    def save_state(self):
        """保存系统状态"""
        state = {
            'nodes': self.nodes,
            'hash_ring': self.hash_ring,
            'email_map': self.email_map,
            'original_location': self.original_location,
            'temp_location': self.temp_location,
            'backup_map': self.backup_map
        }
        state_file = os.path.join(self.base_dir, 'state.json')
        with open(state_file, 'w', encoding='utf-8') as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
        print("  SUCCESS: 系统状态已保存")
    
    def _load_state(self):
        """加载系统状态"""
        state_file = os.path.join(self.base_dir, 'state.json')
        if os.path.exists(state_file):
            try:
                with open(state_file, 'r', encoding='utf-8') as f:
                    state = json.load(f)
                self.nodes = state.get('nodes', self.nodes)
                self.hash_ring = state.get('hash_ring', self.hash_ring)
                self.email_map = state.get('email_map', self.email_map)
                self.original_location = state.get('original_location', self.original_location)
                self.temp_location = state.get('temp_location', self.temp_location)
                self.backup_map = state.get('backup_map', self.backup_map)
                
                # 清理重复数据
                for node_id in self.nodes:
                    # 使用set去重
                    self.nodes[node_id]['email_ids'] = list(set(self.nodes[node_id].get('email_ids', [])))
                    self.nodes[node_id]['original_ids'] = list(set(self.nodes[node_id].get('original_ids', [])))
                
                # email_map也应该去重
                self.email_map = dict(zip(self.email_map.keys(), self.email_map.keys()))
                
                print("  SUCCESS: 系统状态已加载")
            except:
                print("  ERROR: 加载系统状态失败")
    
    def _init_from_storage(self):
        """从存储初始化"""
        if not os.path.exists(self.base_dir):
            os.makedirs(self.base_dir)
        
        metadata_file = os.path.join(self.base_dir, 'metadata.json')
        if os.path.exists(metadata_file):
            with open(metadata_file, 'r', encoding='utf-8') as f:
                metadata = json.load(f)
                nodes = metadata.get('nodes', [])
                if nodes:
                    for node in nodes:
                        if isinstance(node, dict) and 'id' in node:
                            node_id = f'node_{node["id"]}'
                            self._register_node(node_id)
                        elif isinstance(node, str):
                            # 处理字符串格式的节点
                            self._register_node(node)
                else:
                    for i in range(1, 5):
                        self._register_node(f'node_{i}')
        else:
            for i in range(1, 5):
                self._register_node(f'node_{i}')
        
        self._build_hash_ring()
        self._scan_existing_emails()
    
    def _register_node(self, node_id):
        """注册节点"""
        if node_id not in self.nodes:
            self.nodes[node_id] = {
                'is_alive': True,
                'email_ids': [],  # 列表，存储当前归属该节点的邮件ID
                'original_ids': []  # 列表，存储原始归属该节点的邮件ID
            }
    
    def _build_hash_ring(self):
        """构建一致性哈希环"""
        self.hash_ring = {}
        self.virtual_nodes = {}  # 虚拟节点映射: 虚拟节点哈希 -> 真实节点
        
        # 每个真实节点创建128个虚拟节点，解决数据倾斜问题
        for node_id in self.nodes.keys():
            for i in range(128):
                # 为每个虚拟节点计算哈希
                virtual_node = f"{node_id}_v{i}"
                node_hash = self._hash_function(virtual_node)
                self.virtual_nodes[node_hash] = node_id
        
        # 按哈希值排序虚拟节点
        self.sorted_virtual_nodes = sorted(self.virtual_nodes.keys())
        
        # 为每个节点创建备份目录
        for node_id in self.nodes.keys():
            backup_dir = os.path.join(self.base_dir, f"{node_id}_backup")
            os.makedirs(backup_dir, exist_ok=True)

    def _scan_existing_emails(self):
        """仅扫描并建立内存索引，严禁在此处创建或更新备份文件"""
        for node_id in self.nodes:
            node_dir = os.path.join(self.base_dir, node_id)
            if not os.path.exists(node_dir): continue

            for filename in os.listdir(node_dir):
                if filename.endswith('.json') and filename.startswith('email_'):
                    try:
                        with open(os.path.join(node_dir, filename), 'r', encoding='utf-8') as f:
                            email = json.load(f)
                            email_id = email.get('id')
                            if email_id:
                                self.email_map[email_id] = node_id
                                if email_id not in self.nodes[node_id]['email_ids']:
                                    self.nodes[node_id]['email_ids'].append(email_id)
                                # 仅记录原始归属，不写磁盘
                                original_node = self.get_node_for_email(email_id)
                                self.original_location[email_id] = original_node
                    except:
                        pass
    
    def _hash_function(self, key):
        """计算一致性哈希值"""
        import hashlib
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % (2**32)
    
    def get_node_for_email(self, email_id):
        """获取邮件应属于的节点（一致性哈希方式）"""
        if not self.sorted_virtual_nodes:
            return list(self.nodes.keys())[0] if self.nodes else None
        
        email_hash = self._hash_function(str(email_id))
        
        # 顺时针查找最近的虚拟节点
        for vnode_hash in self.sorted_virtual_nodes:
            if vnode_hash >= email_hash:
                return self.virtual_nodes[vnode_hash]
        
        # 如果没有找到，返回第一个虚拟节点对应的真实节点
        return self.virtual_nodes[self.sorted_virtual_nodes[0]]
    
    def store_email(self, email_id, label, text):
        """存储邮件"""
        # 使用一致性哈希选择存储节点
        target_node = self.get_node_for_email(email_id)
        
        if not self.nodes[target_node]['is_alive']:
            target_node = self._find_next_available(target_node)
            if not target_node:
                return False, "No available node"
        
        # 找到备份节点（顺时针下一个节点）
        backup_node = self._find_backup_node(target_node)
        
        node_dir = os.path.join(self.base_dir, target_node)
        os.makedirs(node_dir, exist_ok=True)
        
        # 创建备份目录
        backup_dir = os.path.join(self.base_dir, f"{target_node}_backup")
        os.makedirs(backup_dir, exist_ok=True)
        
        email_data = {
            'id': email_id,
            'label': label,
            'text': text,
            'stored_at': datetime.now().isoformat(),
            'primary_node': target_node,
            'backup_node': backup_node
        }
        
        # 保存到主节点
        filepath = os.path.join(node_dir, f'email_{email_id}.json')
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(email_data, f, ensure_ascii=False, indent=2)
        
        # 保存到备份目录
        backup_filepath = os.path.join(backup_dir, f'email_{email_id}.json')
        with open(backup_filepath, 'w', encoding='utf-8') as f:
            json.dump(email_data, f, ensure_ascii=False, indent=2)
        
        self.email_map[email_id] = target_node
        self.backup_map[email_id] = backup_node
        if email_id not in self.original_location:
            self.original_location[email_id] = target_node
            if email_id not in self.nodes[target_node]['original_ids']:
                self.nodes[target_node]['original_ids'].append(email_id)
        if email_id not in self.nodes[target_node]['email_ids']:
            self.nodes[target_node]['email_ids'].append(email_id)
        
        # 自动保存状态
        self.save_state()
        
        return True, f"Stored to {target_node}, backed up to {backup_node}"
    
    def _find_next_available(self, failed_node):
        """找到顺时针最近的在线节点"""
        sorted_nodes = sorted(self.nodes.keys())
        failed_idx = sorted_nodes.index(failed_node)
        
        for i in range(1, len(sorted_nodes)):
            next_idx = (failed_idx + i) % len(sorted_nodes)
            candidate = sorted_nodes[next_idx]
            if self.nodes[candidate]['is_alive']:
                return candidate
        return None
    
    def _find_backup_node(self, primary_node):
        """找到备份节点（顺时针下一个节点）"""
        sorted_nodes = sorted(self.nodes.keys())
        primary_idx = sorted_nodes.index(primary_node)
        backup_idx = (primary_idx + 1) % len(sorted_nodes)
        return sorted_nodes[backup_idx]
    
    def _get_least_loaded_node(self):
        """获取数据量最少的节点"""
        min_count = float('inf')
        min_nodes = []
        
        for node_id, node_info in self.nodes.items():
            count = len(node_info['email_ids'])
            if count < min_count:
                min_count = count
                min_nodes = [node_id]
            elif count == min_count:
                min_nodes.append(node_id)
        
        # 当多个节点数据量相同时，按照节点Id从小到大的顺序选择存储节点
        min_nodes.sort()
        return min_nodes[0]
    
    def get_all_emails(self):
        """获取所有邮件（直接扫描存储文件，忽略节点存活状态）"""
        emails = []
        # 直接扫描storage目录下的所有节点文件夹，不依赖内存中的is_alive状态
        if not os.path.exists(self.base_dir):
            return emails
        
        for node_dir_name in os.listdir(self.base_dir):
            # 跳过backup目录和非node目录
            if node_dir_name.endswith('_backup') or not node_dir_name.startswith('node_'):
                continue
            
            node_dir = os.path.join(self.base_dir, node_dir_name)
            if not os.path.isdir(node_dir):
                continue
            
            for filename in os.listdir(node_dir):
                if filename.endswith('.json') and filename.startswith('email_'):
                    filepath = os.path.join(node_dir, filename)
                    try:
                        with open(filepath, 'r', encoding='utf-8') as f:
                            email = json.load(f)
                            emails.append(email)
                    except:
                        pass
        return emails
    
    def set_node_status(self, node_id, is_alive):
        """设置节点状态"""
        if node_id not in self.nodes:
            return
        
        current = self.nodes[node_id]['is_alive']
        self.nodes[node_id]['is_alive'] = is_alive
        
        if current and not is_alive:
            self._failover_node(node_id)
        elif not current and is_alive:
            self._restore_node(node_id)
        
        self.save_state()

    def _failover_node(self, failed_node):
        """故障转移：数据转移到新节点原始目录，并从旧节点原始目录物理删除"""
        temp_node = self._find_next_available(failed_node)
        if not temp_node: return

        emails_to_move = list(self.nodes[failed_node]['email_ids'])

        for email_id in emails_to_move:
            # 1. 获取数据源（读原目录或备份目录）
            email = self._read_email_from_node(failed_node, email_id)
            if not email:
                # 如果主目录读不到，从备份目录捞，但不要动备份目录
                backup_src = os.path.join(self.base_dir, f"{failed_node}_backup", f'email_{email_id}.json')
                if os.path.exists(backup_src):
                    with open(backup_src, 'r', encoding='utf-8') as f:
                        email = json.load(f)

            if email:
                # 2. 写入接管节点的原始文件夹 (node_2/)
                target_dir = os.path.join(self.base_dir, temp_node)
                os.makedirs(target_dir, exist_ok=True)
                with open(os.path.join(target_dir, f'email_{email_id}.json'), 'w', encoding='utf-8') as f:
                    json.dump(email, f, ensure_ascii=False, indent=2)

                # 3. 【核心修改】物理删除原故障节点的原始文件
                old_main_path = os.path.join(self.base_dir, failed_node, f'email_{email_id}.json')
                if os.path.exists(old_main_path):
                    os.remove(old_main_path)

                # 4. 更新内存状态
                self.email_map[email_id] = temp_node
                self.nodes[temp_node]['email_ids'].append(email_id)
                if email_id in self.nodes[failed_node]['email_ids']:
                    self.nodes[failed_node]['email_ids'].remove(email_id)

        self.save_state()

    def _restore_node(self, restored_node):
        """节点恢复：强制用【备份文件夹】覆盖【原始文件夹】"""
        print(f"--- 正在执行全系统备份覆盖恢复 ---")

        for node_id in self.nodes:
            node_dir = os.path.join(self.base_dir, node_id)
            backup_dir = os.path.join(self.base_dir, f"{node_id}_backup")

            # 如果备份文件夹存在，则执行覆盖逻辑
            if os.path.exists(backup_dir):
                # 1. 物理删除原始文件夹（清空故障转移期间乱入的数据）
                if os.path.exists(node_dir):
                    shutil.rmtree(node_dir)
                os.makedirs(node_dir)

                # 2. 从备份文件夹全量拷贝回原始文件夹
                self.nodes[node_id]['email_ids'] = []  # 重置内存
                for filename in os.listdir(backup_dir):
                    if filename.endswith('.json'):
                        shutil.copy2(os.path.join(backup_dir, filename), os.path.join(node_dir, filename))

                        # 重新建立内存映射
                        e_id = filename.replace('email_', '').replace('.json', '')
                        self.email_map[e_id] = node_id
                        self.nodes[node_id]['email_ids'].append(e_id)

        self.save_state()



    def _read_email_from_node(self, node_id, email_id):
        """从节点读取邮件"""
        filepath = os.path.join(self.base_dir, node_id, f'email_{email_id}.json')
        if os.path.exists(filepath):
            with open(filepath, 'r', encoding='utf-8') as f:
                return json.load(f)
        return None
    
    def _get_total_count(self):
        """获取总数据块数（直接扫描存储文件）"""
        count = 0
        if not os.path.exists(self.base_dir):
            return 0
        
        for node_dir_name in os.listdir(self.base_dir):
            if node_dir_name.endswith('_backup') or not node_dir_name.startswith('node_'):
                continue
            
            node_dir = os.path.join(self.base_dir, node_dir_name)
            if not os.path.isdir(node_dir):
                continue
            
            for filename in os.listdir(node_dir):
                if filename.endswith('.json') and filename.startswith('email_'):
                    count += 1
        return count
    
    def get_node_status(self):
        """获取节点状态（直接扫描存储文件）"""
        result = []
        
        # 直接扫描storage目录下的所有节点文件夹
        if os.path.exists(self.base_dir):
            for node_dir_name in os.listdir(self.base_dir):
                if node_dir_name.endswith('_backup') or not node_dir_name.startswith('node_'):
                    continue
                
                node_id = node_dir_name
                node_dir = os.path.join(self.base_dir, node_dir_name)
                if not os.path.isdir(node_dir):
                    continue
                
                # 计算该节点的邮件数
                email_count = 0
                for filename in os.listdir(node_dir):
                    if filename.endswith('.json') and filename.startswith('email_'):
                        email_count += 1
                
                # 获取节点的is_alive状态
                is_alive = self.nodes.get(node_id, {}).get('is_alive', True)
                original_count = len(self.nodes.get(node_id, {}).get('original_ids', []))
                
                result.append({
                    'node_id': node_id,
                    'is_alive': is_alive,
                    'email_count': email_count,
                    'original_count': original_count
                })
        
        # 确保所有内存中的节点都被包含
        for node_id, info in self.nodes.items():
            if not any(r['node_id'] == node_id for r in result):
                result.append({
                    'node_id': node_id,
                    'is_alive': info['is_alive'],
                    'email_count': 0,
                    'original_count': len(info['original_ids'])
                })
        
        return result

    def get_hash_ring_data(self):
        """获取哈希环可视化数据 - 扇区比例按数据量占比分配"""
        ring_data = []

        # 1. 获取所有节点及其物理邮件计数
        all_nodes_status = []
        total_emails = 0

        for node_id in sorted(self.nodes.keys()):
            # 直接通过磁盘扫描获取最准确的计数，确保与“分布摘要”严格对齐
            emails = self.get_node_emails(node_id)
            count = len(emails)
            total_emails += count
            all_nodes_status.append({
                'node_id': node_id,
                'count': count,
                'emails': emails
            })

        # 2. 计算每个节点的起始和结束角度
        current_angle = 0
        node_count = len(all_nodes_status)

        for i, node_data in enumerate(all_nodes_status):
            node_id = node_data['node_id']
            email_count = node_data['count']

            # 计算角度：如果没有数据，则平分一个极小的保底占比，或者根据总数按比例分配
            if total_emails > 0:
                # 比例 = 节点邮件数 / 总邮件数 * 360度
                angle_width = (email_count / total_emails) * 360
            else:
                # 如果全系统没数据，则所有节点平分
                angle_width = 360 / node_count

            start_angle = current_angle
            end_angle = current_angle + angle_width
            current_angle = end_angle  # 更新下一个起始点

            # 构建显示用的邮件简要信息
            emails_display = [{
                'id': e.get('id'),
                'label': e.get('label'),
                'text': e.get('text', '')[:50]
            } for e in node_data['emails']]

            ring_data.append({
                'node_id': node_id,
                'is_alive': self.nodes[node_id]['is_alive'],
                'start_angle': start_angle,
                'end_angle': end_angle,
                'emails': emails_display,
                'email_count': email_count,
                'color': self.node_colors.get(node_id, '#888888')
            })

        return ring_data
    
    def get_min_load_node(self):
        """获取负载最小的节点"""
        min_load = float('inf')
        min_node = None
        
        for node_id, info in self.nodes.items():
            if info['is_alive']:
                load = len(info['email_ids'])
                if load < min_load:
                    min_load = load
                    min_node = node_id
        
        return min_node
    
    def get_distribution_summary(self):
        """获取分布摘要（直接扫描存储文件）"""
        total = self._get_total_count()
        summary = {
            'total': total,
            'nodes': {}
        }
        
        # 直接扫描storage目录下的所有节点文件夹
        if os.path.exists(self.base_dir):
            for node_dir_name in os.listdir(self.base_dir):
                if node_dir_name.endswith('_backup') or not node_dir_name.startswith('node_'):
                    continue
                
                node_id = node_dir_name
                node_dir = os.path.join(self.base_dir, node_dir_name)
                if not os.path.isdir(node_dir):
                    continue
                
                # 计算该节点的邮件数
                email_count = 0
                for filename in os.listdir(node_dir):
                    if filename.endswith('.json') and filename.startswith('email_'):
                        email_count += 1
                
                # 获取节点的is_alive状态
                is_alive = self.nodes.get(node_id, {}).get('is_alive', True)
                original_count = len(self.nodes.get(node_id, {}).get('original_ids', []))
                
                summary['nodes'][node_id] = {
                    'is_alive': is_alive,
                    'email_count': email_count,
                    'original_count': original_count
                }
        
        # 确保所有内存中的节点都被包含
        for node_id, info in self.nodes.items():
            if node_id not in summary['nodes']:
                summary['nodes'][node_id] = {
                    'is_alive': info['is_alive'],
                    'email_count': 0,
                    'original_count': len(info['original_ids'])
                }
        
        return summary
    
    def get_node_emails(self, node_id):
        """获取节点的邮件数据（直接扫描存储文件）"""
        emails = []
        node_dir = os.path.join(self.base_dir, node_id)
        if not os.path.exists(node_dir) or not os.path.isdir(node_dir):
            return []
        
        # 直接扫描该节点目录下的所有邮件文件
        for filename in os.listdir(node_dir):
            if filename.endswith('.json') and filename.startswith('email_'):
                filepath = os.path.join(node_dir, filename)
                try:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        email = json.load(f)
                    emails.append(email)
                except:
                    pass
        
        return emails
    
    def add_node(self, node_id):
        """添加节点"""
        if node_id in self.nodes:
            return False, f"节点 {node_id} 已存在"
        
        print(f"\n{'='*60}")
        print(f"  ADD NODE: 添加节点 {node_id}")
        print(f"{'='*60}")
        
        # 注册新节点
        self._register_node(node_id)
        
        # 构建新的哈希环（包含新节点）
        old_virtual_nodes = self.virtual_nodes.copy()
        old_sorted_virtual_nodes = self.sorted_virtual_nodes.copy()
        
        # 重新构建哈希环
        self._build_hash_ring()
        
        # 计算新节点的虚拟节点
        new_node_virtual_nodes = []
        for i in range(128):
            virtual_node = f"{node_id}_v{i}"
            node_hash = self._hash_function(virtual_node)
            new_node_virtual_nodes.append(node_hash)
        
        # 计算需要从其他节点迁移的数据
        emails_to_move = []
        
        # 遍历所有邮件，检查是否需要迁移到新节点
        for email_id, current_node in self.email_map.items():
            # 计算邮件应该属于的节点
            target_node = self.get_node_for_email(email_id)
            
            # 如果目标节点是新节点，需要迁移
            if target_node == node_id:
                email = self._read_email_from_node(current_node, email_id)
                if email:
                    emails_to_move.append((email, current_node, node_id))
        
        # 迁移数据
        moved_count = 0
        total_before = self._get_total_count()
        print(f"  [迁移前] 总数据块: {total_before}")
        print(f"  待迁移到新节点 {node_id}: {len(emails_to_move)} 个数据块")
        
        for email, source_node, target_node in emails_to_move:
            email_id = email.get('id')
            if email_id:
                # 保存邮件到新节点
                target_dir = os.path.join(self.base_dir, target_node)
                os.makedirs(target_dir, exist_ok=True)
                
                target_filepath = os.path.join(target_dir, f'email_{email_id}.json')
                with open(target_filepath, 'w', encoding='utf-8') as f:
                    json.dump(email, f, ensure_ascii=False, indent=2)
                
                # 更新映射
                self.email_map[email_id] = target_node
                if email_id not in self.nodes[target_node]['email_ids']:
                    self.nodes[target_node]['email_ids'].append(email_id)
                
                # 从源节点删除
                source_filepath = os.path.join(self.base_dir, source_node, f'email_{email_id}.json')
                if os.path.exists(source_filepath):
                    os.remove(source_filepath)
                
                if email_id in self.nodes[source_node]['email_ids']:
                    self.nodes[source_node]['email_ids'].remove(email_id)
                
                # 创建备份
                backup_dir = os.path.join(self.base_dir, f"{target_node}_backup")
                os.makedirs(backup_dir, exist_ok=True)
                backup_filepath = os.path.join(backup_dir, f'email_{email_id}.json')
                with open(backup_filepath, 'w', encoding='utf-8') as f:
                    json.dump(email, f, ensure_ascii=False, indent=2)
                
                moved_count += 1
                print(f"    MOVE: email_{email_id}: {source_node} → {target_node}")
        
        total_after = self._get_total_count()
        print(f"  [迁移后] 总数据块: {total_after}")
        if total_before == total_after:
            print(f"  SUCCESS: 总数验证: PASSED!")
        else:
            print(f"  ERROR: 总数验证: FAILED!")
        
        print(f"  SUCCESS: 节点 {node_id} 添加成功，迁移了 {moved_count} 个数据块")
        print(f"{'='*60}\n")
        
        # 保存状态
        self.save_state()
        
        return True, f"节点 {node_id} 添加成功，迁移了 {moved_count} 个数据块"
    
    def remove_node(self, node_id):
        """删除节点"""
        if node_id not in self.nodes:
            return False, f"节点 {node_id} 不存在"
        
        # 确保节点存在且有其他节点可用
        if len(self.nodes) <= 1:
            return False, "至少需要保留一个节点"
        
        print(f"\n{'='*60}")
        print(f"  REMOVE NODE: 删除节点 {node_id}")
        print(f"{'='*60}")
        
        # 计算顺时针方向的下一个节点
        sorted_nodes = sorted(self.nodes.keys())
        node_idx = sorted_nodes.index(node_id)
        next_node_idx = (node_idx + 1) % len(sorted_nodes)
        next_node = sorted_nodes[next_node_idx]
        
        print(f"  顺时针下一个节点: {next_node}")
        
        # 收集需要迁移的数据
        emails_to_move = []
        for email_id in self.nodes[node_id]['email_ids']:
            email = self._read_email_from_node(node_id, email_id)
            if email:
                emails_to_move.append((email, node_id, next_node))
        
        # 迁移数据
        moved_count = 0
        total_before = self._get_total_count()
        print(f"  [迁移前] 总数据块: {total_before}")
        print(f"  待迁移到节点 {next_node}: {len(emails_to_move)} 个数据块")
        
        for email, source_node, target_node in emails_to_move:
            email_id = email.get('id')
            if email_id:
                # 保存邮件到目标节点
                target_dir = os.path.join(self.base_dir, target_node)
                os.makedirs(target_dir, exist_ok=True)
                
                target_filepath = os.path.join(target_dir, f'email_{email_id}.json')
                with open(target_filepath, 'w', encoding='utf-8') as f:
                    json.dump(email, f, ensure_ascii=False, indent=2)
                
                # 更新映射
                self.email_map[email_id] = target_node
                if email_id not in self.nodes[target_node]['email_ids']:
                    self.nodes[target_node]['email_ids'].append(email_id)
                
                # 从源节点删除
                source_filepath = os.path.join(self.base_dir, source_node, f'email_{email_id}.json')
                if os.path.exists(source_filepath):
                    os.remove(source_filepath)
                
                # 创建备份
                backup_dir = os.path.join(self.base_dir, f"{target_node}_backup")
                os.makedirs(backup_dir, exist_ok=True)
                backup_filepath = os.path.join(backup_dir, f'email_{email_id}.json')
                with open(backup_filepath, 'w', encoding='utf-8') as f:
                    json.dump(email, f, ensure_ascii=False, indent=2)
                
                moved_count += 1
                print(f"    MOVE: email_{email_id}: {source_node} → {target_node}")
        
        # 从节点列表中移除
        del self.nodes[node_id]
        
        # 重新构建哈希环
        self._build_hash_ring()
        
        # 删除节点目录和备份目录
        node_dir = os.path.join(self.base_dir, node_id)
        if os.path.exists(node_dir):
            shutil.rmtree(node_dir)
        
        backup_dir = os.path.join(self.base_dir, f"{node_id}_backup")
        if os.path.exists(backup_dir):
            shutil.rmtree(backup_dir)
        
        total_after = self._get_total_count()
        print(f"  [迁移后] 总数据块: {total_after}")
        if total_before == total_after:
            print(f"  SUCCESS: 总数验证: PASSED!")
        else:
            print(f"  ERROR: 总数验证: FAILED!")
        
        print(f"  SUCCESS: 节点 {node_id} 删除成功，迁移了 {moved_count} 个数据块到 {next_node}")
        print(f"{'='*60}\n")
        
        # 保存状态
        self.save_state()
        
        return True, f"节点 {node_id} 删除成功，迁移了 {moved_count} 个数据块到 {next_node}"
    
    def _rebalance_data(self):
        """重新平衡数据分布"""
        print(f"\n{'='*60}")
        print(f"  REBALANCE: 重新平衡数据分布")
        print(f"{'='*60}")
        
        # 收集所有邮件并检查是否需要迁移
        emails_to_move = []
        for node_id in self.nodes:
            node_dir = os.path.join(self.base_dir, node_id)
            if not os.path.exists(node_dir):
                continue
            
            for filename in os.listdir(node_dir):
                if filename.endswith('.json'):
                    filepath = os.path.join(node_dir, filename)
                    try:
                        with open(filepath, 'r', encoding='utf-8') as f:
                            email = json.load(f)
                            email_id = email.get('id')
                            if email_id:
                                # 计算邮件应该属于的节点
                                target_node = self.get_node_for_email(email_id)
                                
                                # 如果当前节点不是目标节点，需要迁移
                                if target_node != node_id and self.nodes[target_node]['is_alive']:
                                    emails_to_move.append((email, node_id, target_node))
                    except:
                        pass
        
        # 迁移需要移动的邮件
        moved_count = 0
        for email, source_node, target_node in emails_to_move:
            email_id = email.get('id')
            if email_id:
                # 保存邮件到新节点
                target_dir = os.path.join(self.base_dir, target_node)
                os.makedirs(target_dir, exist_ok=True)
                
                target_filepath = os.path.join(target_dir, f'email_{email_id}.json')
                with open(target_filepath, 'w', encoding='utf-8') as f:
                    json.dump(email, f, ensure_ascii=False, indent=2)
                
                # 更新映射
                self.email_map[email_id] = target_node
                self.nodes[target_node]['email_ids'].append(email_id)
                
                # 从源节点删除
                source_filepath = os.path.join(self.base_dir, source_node, f'email_{email_id}.json')
                if os.path.exists(source_filepath):
                    os.remove(source_filepath)
                
                if email_id in self.nodes[source_node]['email_ids']:
                    self.nodes[source_node]['email_ids'].remove(email_id)
                
                moved_count += 1
                print(f"    MOVE: email_{email_id}: {source_node} → {target_node}")
        
        print(f"  SUCCESS: 数据重新平衡完成，迁移了 {moved_count} 个邮件")
        print(f"{'='*60}\n")
        
        # 自动保存状态
        self.save_state()
