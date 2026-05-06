"""
分布式朴素贝叶斯邮件分类系统 - 双模式初始化脚本
模式一: simple - 使用 test_emails 文件夹数据
模式二: email - 使用 emails_data 文件夹数据
"""
import os
import sys
import json
import hashlib
import argparse
from pathlib import Path

class ProjectInitializer:
    def __init__(self, base_dir='storage'):
        self.base_dir = base_dir
        self.emails = []
        
    def clear_storage(self):
        """清空现有存储和模型训练中间结果"""
        # 清空存储目录
        if os.path.exists(self.base_dir):
            import shutil
            shutil.rmtree(self.base_dir)
        os.makedirs(self.base_dir, exist_ok=True)
        print(f"✅ 已清空存储目录: {self.base_dir}")
        
        # 清空模型训练中间结果
        mapreduce_work_dir = 'mapreduce_work'
        if os.path.exists(mapreduce_work_dir):
            import shutil
            shutil.rmtree(mapreduce_work_dir)
        os.makedirs(mapreduce_work_dir, exist_ok=True)
        print(f"✅ 已清空模型训练中间结果: {mapreduce_work_dir}")
    
    def generate_simple_data(self):
        """模式一：使用 test_emails 文件夹中的数据"""
        print("\n📦 使用 test_emails 文件夹中的数据...")
        
        test_folder = "test_emails"
        if not os.path.exists(test_folder):
            print(f"❌ 错误：文件夹 {test_folder} 不存在！")
            return 0
        
        files = [f for f in os.listdir(test_folder) if f.endswith('.txt') or f.endswith('.json')]
        if not files:
            print("❌ 错误：文件夹中没有找到文本文件或JSON文件！")
            return 0
        
        imported_emails = []
        for i, filename in enumerate(files):
            filepath = os.path.join(test_folder, filename)
            try:
                if filename.endswith('.json'):
                    with open(filepath, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                        text = data.get('text', '')
                        label = data.get('label', 'normal')
                else:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        text = f.read()
                        # 根据文件名判断标签
                        if 'spam' in filename.lower():
                            label = 'spam'
                        else:
                            label = 'normal'
                

                
                imported_emails.append({
                    'id': i + 1,
                    'label': label,
                    'text': text,
                    'source': f'test_emails_{filename}'
                })
            except Exception as e:
                print(f"⚠️ 处理文件 {filename} 时出错：{e}")
                continue
        
        if not imported_emails:
            print("❌ 错误：没有找到符合要求的邮件文件！")
            return 0
        
        self.emails = imported_emails
        print(f"✅ 导入了 {len(imported_emails)} 封邮件")
        
        return len(self.emails)
    
    def generate_email_data(self):
        """模式二：使用 emails_data 文件夹中的数据"""
        print("\n📦 使用 emails_data 文件夹中的数据...")
        
        email_data_folder = "emails_data"
        if not os.path.exists(email_data_folder):
            print(f"❌ 错误：文件夹 {email_data_folder} 不存在！")
            return 0
        
        files = [f for f in os.listdir(email_data_folder) if f.endswith('.txt') or f.endswith('.json')]
        if not files:
            print("❌ 错误：文件夹中没有找到文本文件或JSON文件！")
            return 0
        
        imported_emails = []
        for i, filename in enumerate(files):
            filepath = os.path.join(email_data_folder, filename)
            try:
                if filename.endswith('.json'):
                    with open(filepath, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                        text = data.get('text', '')
                        label = data.get('label', 'normal')
                else:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        text = f.read()
                        # 根据文件名判断标签
                        if 'spam' in filename.lower():
                            label = 'spam'
                        else:
                            label = 'normal'
                
                # 移除内容长度检查，导入所有文件
                # if len(text) < 400:
                #     print(f"⚠️ 跳过文件 {filename}：内容不足400字")
                #     continue
                
                imported_emails.append({
                    'id': i + 1,
                    'label': label,
                    'text': text,
                    'source': f'email_data_{filename}'
                })
            except Exception as e:
                print(f"⚠️ 处理文件 {filename} 时出错：{e}")
                continue
        
        if not imported_emails:
            print("❌ 错误：没有找到符合要求的邮件文件！")
            return 0
        
        self.emails = imported_emails
        print(f"✅ 导入了 {len(imported_emails)} 封邮件")
        
        return len(self.emails)
    
    def distribute_to_nodes(self, num_nodes=4, emails_per_node=None):
        """分布式分配数据到各节点（聚类方式）"""
        print(f"\n📊 分配数据到{num_nodes}个节点...")
        
        nodes = [f'node_{i+1}' for i in range(num_nodes)]
        
        for node in nodes:
            # 创建节点目录
            node_dir = os.path.join(self.base_dir, node)
            os.makedirs(node_dir, exist_ok=True)
            # 创建备份目录
            backup_dir = os.path.join(self.base_dir, f"{node}_backup")
            os.makedirs(backup_dir, exist_ok=True)
        
        # 如果指定了每个节点的邮件数量，则使用指定值
        if emails_per_node is not None:
            print(f"   每个节点分配 {emails_per_node} 个数据块")
        else:
            emails_per_node = len(self.emails) // num_nodes
        
        for i, email in enumerate(self.emails):
            node_idx = min(i // emails_per_node, num_nodes - 1)
            node = nodes[node_idx]
            
            # 计算备份节点（顺时针下一个节点）
            backup_idx = (node_idx + 1) % num_nodes
            backup_node = nodes[backup_idx]
            
            node_dir = os.path.join(self.base_dir, node)
            filename = f"email_{email['id']}.json"
            filepath = os.path.join(node_dir, filename)
            
            # 确保邮件数据包含主节点和备份节点信息
            email['primary_node'] = node
            email['backup_node'] = backup_node
            
            # 保存到主节点
            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(email, f, ensure_ascii=False, indent=2)
            
            # 保存到备份节点的备份目录
            backup_dir = os.path.join(self.base_dir, f"{node}_backup")
            backup_filepath = os.path.join(backup_dir, filename)
            with open(backup_filepath, 'w', encoding='utf-8') as f:
                json.dump(email, f, ensure_ascii=False, indent=2)
        
        for node in nodes:
            node_dir = os.path.join(self.base_dir, node)
            count = len([f for f in os.listdir(node_dir) if f.endswith('.json')])
            # 检查备份目录
            backup_dir = os.path.join(self.base_dir, f"{node}_backup")
            backup_count = len([f for f in os.listdir(backup_dir) if f.endswith('.json')])
            print(f"  ✅ {node}: {count}个数据块, 备份: {backup_count}个")
        
        metadata = {
            'total': len(self.emails),
            'nodes': nodes,
            'spam_count': sum(1 for e in self.emails if e['label'] == 'spam'),
            'normal_count': sum(1 for e in self.emails if e['label'] == 'normal')
        }
        
        with open(os.path.join(self.base_dir, 'metadata.json'), 'w', encoding='utf-8') as f:
            json.dump(metadata, f, ensure_ascii=False, indent=2)
        
        print(f"\n✅ 总计: {metadata['total']}个数据块")
        print(f"   垃圾邮件: {metadata['spam_count']}封")
        print(f"   正常邮件: {metadata['normal_count']}封")
        
        return metadata
    
    def init_cluster_state(self):
        """初始化集群状态文件"""
        state_file = os.path.join(self.base_dir, 'cluster_state.json')
        state = {
            'nodes': {},
            'hash_ring': {},
            'total_emails': len(self.emails)
        }
        
        for i in range(4):
            node_id = f'node_{i+1}'
            state['nodes'][node_id] = {
                'is_alive': True,
                'email_ids': []
            }
        
        # 均匀分配邮件到各个节点
        emails_per_node = len(self.emails) // 4
        for email in self.emails:
            for node_id in state['nodes']:
                if len(state['nodes'][node_id]['email_ids']) < emails_per_node:
                    state['nodes'][node_id]['email_ids'].append(email['id'])
                    break
        
        with open(state_file, 'w', encoding='utf-8') as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
        
        print(f"\n✅ 集群状态已初始化")
    
    def run(self, mode='simple', folder_path=None, sample_mode=False):
        """执行初始化"""
        print("=" * 60)
        print(f"  分布式朴素贝叶斯邮件分类系统 - 初始化")
        print(f"  模式: {mode}")
        print("=" * 60)
        
        self.clear_storage()
        
        if mode == 'simple':
            total = self.generate_simple_data()
        elif mode == 'email':
            total = self.generate_email_data()
        elif mode == 'external':
            total = self.import_external_data(folder_path, sample_mode)
        elif mode == 'batch':
            total = self.import_batch_data()
        else:
            print(f"\n❌ 错误：未知模式 {mode}！")
            return False
        
        # 模式一不检查样本数量，其他模式仍需检查
        if mode != 'simple' and total < 40:
            print(f"\n❌ 错误：样本数量{total}不足40条，不满足初始约束！")
            return False
        
        # 模式一每个节点分配2个邮件，其他模式均匀分配
        if mode == 'simple':
            metadata = self.distribute_to_nodes(num_nodes=4, emails_per_node=2)
        else:
            metadata = self.distribute_to_nodes(num_nodes=4)
        
        self.init_cluster_state()
        
        print("\n" + "=" * 60)
        print(f"  ✅ 初始化完成！")
        print(f"  总数据块: {metadata['total']}")
        print(f"  节点数量: {len(metadata['nodes'])}")
        print("=" * 60)
        
        return True

    def import_external_data(self, folder_path, sample_mode=False):
        """模式三：从外部文件夹导入邮件数据"""
        print(f"\n📦 从外部文件夹导入邮件数据: {folder_path}")
        
        if not os.path.exists(folder_path):
            print(f"❌ 错误：文件夹 {folder_path} 不存在！")
            return 0
        
        files = [f for f in os.listdir(folder_path) if f.endswith('.txt') or f.endswith('.json')]
        if not files:
            print("❌ 错误：文件夹中没有找到文本文件或JSON文件！")
            return 0
        
        imported_emails = []
        for i, filename in enumerate(files):
            filepath = os.path.join(folder_path, filename)
            try:
                if filename.endswith('.json'):
                    with open(filepath, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                        text = data.get('text', '')
                        label = data.get('label', 'normal')
                else:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        text = f.read()
                        # 根据文件名判断标签
                        if 'spam' in filename.lower():
                            label = 'spam'
                        else:
                            label = 'normal'
                

                
                imported_emails.append({
                    'id': i + 1,
                    'label': label,
                    'text': text,
                    'source': f'external_{filename}'
                })
            except Exception as e:
                print(f"⚠️ 处理文件 {filename} 时出错：{e}")
                continue
        
        if not imported_emails:
            print("❌ 错误：没有找到符合要求的邮件文件！")
            return 0
        
        if sample_mode and len(imported_emails) > 40:
            import random
            random.seed(42)
            self.emails = random.sample(imported_emails, 40)
            print(f"✅ 随机选择了40封邮件")
        else:
            self.emails = imported_emails
            print(f"✅ 导入了 {len(imported_emails)} 封邮件")
        
        return len(self.emails)
    
    def import_batch_data(self):
        """模式四：批量导入001-010文件夹中的邮件数据"""
        print("\n📦 批量导入001-010文件夹中的邮件数据...")
        
        # 定义文件夹范围
        folders = [f"{i:03d}" for i in range(1, 11)]  # 001-010
        base_path = "."
        
        imported_emails = []
        email_id = 1
        
        for folder in folders:
            folder_path = os.path.join(base_path, folder)
            if not os.path.exists(folder_path):
                print(f"⚠️ 文件夹 {folder} 不存在，跳过")
                continue
            
            print(f"  处理文件夹: {folder}")
            
            # 处理所有文件，不管有没有扩展名
            files = os.listdir(folder_path)
            if not files:
                print(f"  ⚠️ 文件夹 {folder} 中没有找到文件")
                continue
            
            for filename in files:
                filepath = os.path.join(folder_path, filename)
                try:
                    # 尝试使用GBK编码读取
                    try:
                        with open(filepath, 'r', encoding='gbk') as f:
                            text = f.read()
                    except:
                        # 尝试其他编码
                        with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
                            text = f.read()
                    
                    # 只保留中文内容
                    import re
                    chinese_text = ''.join(re.findall(r'[\u4e00-\u9fa5]', text))
                    
                    # 跳过空内容
                    if not chinese_text:
                        continue
                    
                    # 标签暂时默认为normal，后续可以根据需要修改
                    label = 'normal'
                    
                    imported_emails.append({
                        'id': email_id,
                        'label': label,
                        'text': chinese_text,
                        'source': f'{folder}_{filename}'
                    })
                    
                    email_id += 1
                    
                    # 每处理100封邮件打印一次进度
                    if len(imported_emails) % 100 == 0:
                        print(f"  已处理 {len(imported_emails)} 封邮件")
                    
                except Exception as e:
                    print(f"  ⚠️ 处理文件 {filename} 时出错：{e}")
                    continue
        
        if not imported_emails:
            print("❌ 错误：没有找到符合要求的邮件文件！")
            return 0
        
        self.emails = imported_emails
        print(f"✅ 批量导入了 {len(imported_emails)} 封邮件")
        
        return len(self.emails)

def main():
    parser = argparse.ArgumentParser(description='分布式朴素贝叶斯邮件分类系统初始化')
    parser.add_argument('--mode', choices=['simple', 'email', 'external', 'batch'], default='simple',
                       help='初始化模式: simple(使用test_emails)、email(使用emails_data)、external(从外部文件夹导入) 或 batch(批量导入001-010文件夹)')
    parser.add_argument('--folder', type=str, help='外部数据文件夹路径（仅在external模式下使用）')
    parser.add_argument('--sample', action='store_true', help='是否随机采样40条（仅在external模式下使用）')
    
    args = parser.parse_args()
    
    initializer = ProjectInitializer()
    
    if args.mode == 'external':
        if not args.folder:
            print("❌ 错误：使用external模式时必须指定 --folder 参数！")
            print("用法示例：python project_init.py --mode external --folder path/to/emails")
            print("如果要随机采样40条：python project_init.py --mode external --folder path/to/emails --sample")
            sys.exit(1)
        success = initializer.run(mode=args.mode, folder_path=args.folder, sample_mode=args.sample)
    else:
        success = initializer.run(mode=args.mode)
    
    if success:
        print("\n🎉 初始化成功！现在可以启动系统了：")
        print("  1. python acceptor_node.py acceptor_1 8503")
        print("  2. python acceptor_node.py acceptor_2 8504")
        print("  3. python acceptor_node.py acceptor_3 8505")
        print("  4. python physical_paxos_server.py")
        print("  5. streamlit run app.py")
    else:
        print("\n❌ 初始化失败！")
        sys.exit(1)

if __name__ == '__main__':
    main()