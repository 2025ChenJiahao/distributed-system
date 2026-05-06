#!/usr/bin/env python3
"""
初始化小数据集（8个邮件）
用于测试节点添加和删除功能，以及哈希环故障转移
"""
import os
import json
import shutil

# 清空存储目录
base_dir = 'storage'
if os.path.exists(base_dir):
    shutil.rmtree(base_dir)
os.makedirs(base_dir, exist_ok=True)

# 创建8个测试邮件
emails = [
    {'id': 1, 'label': 'normal', 'text': '这是一封正常邮件，内容是关于项目进度的讨论。项目进展顺利，团队成员都很努力。下周将进行中期评审，希望大家做好准备。'},  
    {'id': 2, 'label': 'spam', 'text': '恭喜您获得大奖！请点击链接领取奖金。这是一个难得的机会，不要错过。立即行动吧！'},  
    {'id': 3, 'label': 'normal', 'text': '会议通知：明天上午10点在会议室A召开团队会议，讨论下季度工作计划。请所有团队成员准时参加。'},  
    {'id': 4, 'label': 'spam', 'text': '您的账户存在安全风险，请立即登录验证。点击以下链接进行验证，否则账户将被冻结。'},  
    {'id': 5, 'label': 'normal', 'text': '周报已发送，请查收。本周完成了三个任务，下周计划完成剩余的两个任务。'},  
    {'id': 6, 'label': 'spam', 'text': '限时优惠！全场商品五折起，点击链接查看详情。数量有限，先到先得。'},  
    {'id': 7, 'label': 'normal', 'text': '技术分享会将在本周五下午2点举行，主题是分布式系统设计。欢迎大家参加并积极参与讨论。'},  
    {'id': 8, 'label': 'spam', 'text': '您已被选中为幸运用户，获得价值1000元的礼品卡。请填写以下信息领取奖品。'}
]

# 初始节点
nodes = ['node_1', 'node_2', 'node_3', 'node_4']

# 为每个节点创建目录和备份目录
for node in nodes:
    node_dir = os.path.join(base_dir, node)
    os.makedirs(node_dir, exist_ok=True)
    # 创建备份目录
    backup_dir = os.path.join(base_dir, f"{node}_backup")
    os.makedirs(backup_dir, exist_ok=True)

# 简单的哈希函数：id % 4 分配到不同节点
for email in emails:
    email_id = email['id']
    node_idx = (email_id - 1) % len(nodes)
    node_id = nodes[node_idx]
    
    # 找到备份节点（顺时针下一个节点）
    backup_idx = (node_idx + 1) % len(nodes)
    backup_node = nodes[backup_idx]
    
    # 添加备份信息
    email['primary_node'] = node_id
    email['backup_node'] = backup_node
    
    # 保存邮件到主节点
    filepath = os.path.join(base_dir, node_id, f'email_{email_id}.json')
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(email, f, ensure_ascii=False, indent=2)
    
    # 保存邮件到备份目录
    backup_filepath = os.path.join(base_dir, f"{node_id}_backup", f'email_{email_id}.json')
    with open(backup_filepath, 'w', encoding='utf-8') as f:
        json.dump(email, f, ensure_ascii=False, indent=2)

# 创建元数据文件
metadata = {
    'total': len(emails),
    'nodes': nodes,
    'spam_count': sum(1 for e in emails if e['label'] == 'spam'),
    'normal_count': sum(1 for e in emails if e['label'] == 'normal')
}

metadata_file = os.path.join(base_dir, 'metadata.json')
with open(metadata_file, 'w', encoding='utf-8') as f:
    json.dump(metadata, f, ensure_ascii=False, indent=2)

print("=" * 60)
print("  📦 小数据集初始化完成")
print("=" * 60)
print(f"  ✅ 已创建 {len(emails)} 个邮件")
print(f"  ✅ 垃圾邮件: {metadata['spam_count']} 封")
print(f"  ✅ 正常邮件: {metadata['normal_count']} 封")
print(f"  ✅ 初始节点: {nodes}")
print(f"  ✅ 数据已分配到各节点")
print("=" * 60)
print("\n现在可以启动系统进行测试：")
print("  streamlit run app.py")
print("\n测试步骤：")
print("1. 查看初始节点状态")
print("2. 模拟节点故障，观察数据转移")
print("3. 恢复节点，观察数据归位")
print("4. 添加新节点，观察数据重新平衡")
print("5. 删除节点，观察数据转移")