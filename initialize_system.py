
import os
import json
import hashlib

def create_initial_data():
    """创建初始训练数据"""
    # 初始垃圾邮件数据
    spam_emails = [
        ("恭喜您中奖了，请点击链接领奖！", "spam"),
        ("限时优惠，只需99元，错过再等一年", "spam"),
        ("您的账户已被盗，请立即修改密码", "spam"),
        ("免费领取iPhone，点击立即参与", "spam"),
        ("您的信用卡需要验证，请提供卡号", "spam"),
        ("投资1000元，日赚10000元", "spam"),
        ("恭喜获得抽奖机会，点击参与", "spam"),
        ("您的电脑已感染病毒，请立即修复", "spam")
    ]
    
    # 初始正常邮件数据
    normal_emails = [
        ("明天开会，请准时参加", "normal"),
        ("这份文件请查收，很重要", "normal"),
        ("周末有空吗，一起吃饭", "normal"),
        ("项目进度如何，请更新一下", "normal"),
        ("这是本次会议的纪要，请查阅", "normal"),
        ("请确认一下订单信息", "normal"),
        ("关于合同条款，我们讨论一下", "normal"),
        ("感谢您的反馈，我们会尽快处理", "normal")
    ]
    
    return spam_emails + normal_emails

def create_node_folders():
    """创建4个节点文件夹"""
    nodes = ["node_1", "node_2", "node_3", "node_4"]
    for node in nodes:
        node_path = os.path.join(os.path.dirname(__file__), "storage", node)
        if not os.path.exists(node_path):
            os.makedirs(node_path)
            print(f"Created folder: {node_path}")
    return nodes

def initialize_consistent_hash_ring(nodes, data):
    """初始化一致性哈希环，均匀分布数据"""
    ring = {}
    virtual_nodes = 100

    # 创建虚拟节点
    for node in nodes:
        for i in range(virtual_nodes):
            key = f"{node}_{i}"
            hash_val = int(hashlib.md5(key.encode()).hexdigest(), 16) % 1000
            ring[hash_val] = node

    # 排序哈希环
    sorted_ring = sorted(ring.items())

    # 分布数据到节点
    node_data = {node: [] for node in nodes}

    for idx, (text, label) in enumerate(data):
        file_hash = hashlib.md5(text.encode()).hexdigest()
        hash_val = int(file_hash, 16) % 1000

        # 找到顺时针最近的节点
        assigned_node = None
        for ring_hash, node in sorted_ring:
            if ring_hash >= hash_val:
                assigned_node = node
                break
        if not assigned_node:
            assigned_node = sorted_ring[0][1]

        # 保存数据到节点
        file_data = {
            "id": idx + 1,
            "label": label,
            "text": text,
            "version": 1,
            "created_at": "2026-04-21"
        }
        node_data[assigned_node].append(file_data)

    # 写入文件
    for node, files in node_data.items():
        for file_data in files:
            file_path = os.path.join(os.path.dirname(__file__), "storage", node, f"email_{file_data['id']}.json")
            with open(file_path, "w", encoding="utf-8") as f:
                json.dump(file_data, f, ensure_ascii=False, indent=2)

    print(f"Data distributed: {len(data)} emails")
    for node in nodes:
        print(f"  {node}: {len(node_data[node])} emails")

    return node_data

def create_mapreduce_work_dir():
    """创建MapReduce工作目录"""
    work_dir = os.path.join(os.path.dirname(__file__), "mapreduce_work")
    if not os.path.exists(work_dir):
        os.makedirs(work_dir)
    
    # 创建子目录
    for i in range(1, 4):
        node_dir = os.path.join(work_dir, f"worker_{i}")
        if not os.path.exists(node_dir):
            os.makedirs(node_dir)
    
    print(f"Created MapReduce work directory: {work_dir}")
    return work_dir

def save_system_state(node_data):
    """保存系统状态"""
    state_file = os.path.join(os.path.dirname(__file__), "storage", "system_state.json")
    state = {
        "nodes": ["node_1", "node_2", "node_3", "node_4"],
        "total_emails": sum(len(files) for files in node_data.values()),
        "email_ids": list(range(1, sum(len(files) for files in node_data.values()) + 1)),
        "node_mapping": {node: [f["id"] for f in files] for node, files in node_data.items()}
    }
    with open(state_file, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    print(f"System state saved to: {state_file}")




def main():
    print("=" * 60)
    print("  Initializing Distributed Cloud System")
    print("=" * 60)
    
    # 1. 创建初始数据
    print("\n1. Creating initial training data...")
    initial_data = create_initial_data()
    print(f"   Created {len(initial_data)} emails")
    
    # 2. 创建节点文件夹
    print("\n2. Creating node folders...")
    nodes = create_node_folders()
    
    # 3. 创建MapReduce工作目录
    print("\n3. Creating MapReduce work directory...")
    create_mapreduce_work_dir()
    
    # 4. 用一致性哈希环分布数据
    print("\n4. Distributing data via consistent hash ring...")
    node_data = initialize_consistent_hash_ring(nodes, initial_data)
    
    # 5. 保存系统状态
    print("\n5. Saving system state...")
    save_system_state(node_data)
    
    print("\n" + "=" * 60)
    print("  System initialization completed!")
    print("=" * 60)
    print("\nYou can now start the system with: streamlit run app.py")

if __name__ == "__main__":
    main()
