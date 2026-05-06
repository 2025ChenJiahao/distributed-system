"""
物理隔离Paxos服务器
与分布在不同设备上的Acceptor节点通信
完全符合Paxos协议规范
"""
import socket
import threading
import json
import time
import os
from flask import Flask, request, jsonify
from datetime import datetime

# 导入分布式GFS
from distributed_gfs import DistributedGFS

# 初始化GFS实例
dgfs = DistributedGFS()

# Flask服务器配置
app = Flask(__name__)

# 物理隔离的Acceptor节点配置
# 请根据实际局域网IP修改
acceptors = [
    {'id': 'acceptor_1', 'host': '127.0.0.1', 'port': 8503, 'is_alive': True},
    {'id': 'acceptor_2', 'host': '127.0.0.1', 'port': 8504, 'is_alive': True},
    {'id': 'acceptor_3', 'host': '127.0.0.1', 'port': 8505, 'is_alive': True}
]

# 全局Paxos状态
paxos_state = {
    'proposals': {},  # proposal_id -> {value, client_id, status}
    'decisions': {},  # proposal_id -> value (最终决定的提案)
    'next_proposal_id': 1,
    'last_update': datetime.now().isoformat(),
    'proposal_history': []  # 所有提案的完整历史
}

# 客户端连接管理
clients = {}  # client_id -> {'last_seen': timestamp, 'name': device_name}
CLIENT_TIMEOUT = 60  # 客户端超时时间（秒）

# 定期检查Acceptor状态的线程
acceptor_check_thread = None

def send_to_acceptor(acceptor, message, timeout=60):
    """向Acceptor发送消息"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((acceptor['host'], acceptor['port']))
        
        sock.send(json.dumps(message).encode('utf-8'))
        response = sock.recv(8192)
        sock.close()
        
        result = json.loads(response.decode('utf-8'))
        print(f"[Acceptor {acceptor['id']}] 返回: {result}")
        return result
    except socket.timeout:
        print(f"[Acceptor {acceptor['id']}] 超时！")
        return {'ok': False, 'error': 'timeout'}
    except ConnectionRefusedError:
        print(f"[Acceptor {acceptor['id']}] 连接被拒绝！")
        acceptor['is_alive'] = False
        return {'ok': False, 'error': 'connection_refused'}
    except Exception as e:
        print(f"[Acceptor {acceptor['id']}] 错误: {e}")
        return {'ok': False, 'error': str(e)}

def check_acceptor_status(acceptor):
    """检查Acceptor状态"""
    try:
        response = send_to_acceptor(acceptor, {'type': 'status'})
        if 'error' not in response:
            acceptor['is_alive'] = True
            return True
        else:
            acceptor['is_alive'] = False
            return False
    except Exception as e:
        acceptor['is_alive'] = False
        return False

@app.route('/api/health', methods=['GET'])
def health():
    """健康检查"""
    return jsonify({'status': 'ok', 'server': 'Distributed Paxos Server'})

@app.route('/api/acceptors', methods=['GET'])
def get_acceptors():
    """获取所有Acceptor状态"""
    # 检查每个Acceptor的状态
    for acceptor in acceptors:
        check_acceptor_status(acceptor)
    
    return jsonify({
        'success': True,
        'acceptors': acceptors
    })

@app.route('/api/proposals/submit', methods=['POST'])
def submit_proposal():
    """提交提案 - 完整Paxos协议"""
    global paxos_state

    data = request.json
    value = data.get('value')
    client_id = data.get('client_id', 'unknown')
    device_name = data.get('device_name', '未知设备')

    if not value:
        return jsonify({'success': False, 'error': 'Value is required'})

    proposal_id = paxos_state['next_proposal_id']
    paxos_state['next_proposal_id'] += 1
    paxos_state['last_update'] = datetime.now().isoformat()

    print(f"\n{'='*80}")
    print(f"  📨 收到新提案 #{proposal_id}")
    print(f"  📝 值: '{value}'")
    print(f"  📱 来自: {device_name}({client_id})")
    print(f"{'='*80}")

    # 记录提案
    proposal_info = {
        'proposal_id': proposal_id,
        'value': value,
        'client_id': client_id,
        'device_name': device_name,
        'status': 'pending',
        'timestamp': datetime.now().isoformat()
    }

    # 检查Acceptor状态
    for acceptor in acceptors:
        check_acceptor_status(acceptor)
    
    # 过滤出在线的Acceptor
    online_acceptors = [a for a in acceptors if a['is_alive']]
    if len(online_acceptors) < 2:
        return jsonify({
            'success': False,
            'proposal_id': proposal_id,
            'status': 'insufficient_acceptors',
            'message': f'在线Acceptor不足，需要至少2个，当前在线: {len(online_acceptors)}'
        })
    
    majority = len(online_acceptors) // 2 + 1
    print(f"\n📊 在线Acceptor: {len(online_acceptors)}, 多数派: {majority}")

    # ========== Phase 1: Prepare ==========
    print(f"\n{'='*80}")
    print(f"  🎯 阶段 1: PREPARE")
    print(f"{'='*80}")
    
    prepare_ok_count = 0
    prepare_responses = []

    for acceptor in online_acceptors:
        print(f"\n📤 发送 PREPARE 请求到 {acceptor['id']} (proposal_id={proposal_id})")
        response = send_to_acceptor(acceptor, {
            'type': 'prepare',
            'proposal_id': proposal_id
        })
        
        if response.get('ok'):
            prepare_ok_count += 1
            prepare_responses.append({
                'acceptor_id': acceptor['id'],
                'ok': True,
                'accepted_id': response.get('accepted_id', -1),
                'accepted_value': response.get('accepted_value')
            })
            print(f"✅ {acceptor['id']} 接受 PREPARE")
        else:
            prepare_responses.append({
                'acceptor_id': acceptor['id'],
                'ok': False,
                'reason': response.get('reason', 'unknown')
            })
            print(f"❌ {acceptor['id']} 拒绝 PREPARE: {response.get('reason', 'unknown')}")

    print(f"\n📊 PREPARE阶段结果: {prepare_ok_count}/{len(online_acceptors)} 票通过")

    if prepare_ok_count >= majority:
        print(f"\n✅ PREPARE阶段通过！进入 ACCEPT 阶段")
        
        # ========== Phase 2: Accept ==========
        print(f"\n{'='*80}")
        print(f"  🎯 阶段 2: ACCEPT")
        print(f"{'='*80}")
        
        # Paxos规则: 如果有Acceptor已经接受过提案，使用最高编号的那个值
        print(f"\n📋 检查已接受的提案...")
        final_value = value
        highest_accepted_id = -1
        has_accepted_value = False
        
        for resp in prepare_responses:
            if resp.get('ok') and resp.get('accepted_id') > highest_accepted_id:
                if resp.get('accepted_value') is not None:
                    highest_accepted_id = resp['accepted_id']
                    final_value = resp['accepted_value']
                    has_accepted_value = True
                    print(f"  • 发现已接受的提案 #{highest_accepted_id}, value: '{final_value}'")
        
        if has_accepted_value:
            print(f"\n⚠️  使用已接受的值: '{final_value}' (来自提案 #{highest_accepted_id})")
        else:
            print(f"\n✅ 无已接受的提案，使用新值: '{final_value}'")
        
        # 发送Accept请求
        accept_ok_count = 0
        for acceptor in online_acceptors:
            print(f"\n📤 发送 ACCEPT 请求到 {acceptor['id']}")
            response = send_to_acceptor(acceptor, {
                'type': 'accept',
                'proposal_id': proposal_id,
                'value': final_value
            })
            
            if response.get('ok'):
                accept_ok_count += 1
                print(f"✅ {acceptor['id']} 接受 ACCEPT")
            else:
                print(f"❌ {acceptor['id']} 拒绝 ACCEPT: {response.get('reason', 'unknown')}")

        print(f"\n📊 ACCEPT阶段结果: {accept_ok_count}/{len(online_acceptors)} 票通过")

        if accept_ok_count >= majority:
            # 提案通过！
            paxos_state['decisions'][proposal_id] = final_value
            proposal_info['status'] = 'accepted'
            proposal_info['final_value'] = final_value
            paxos_state['proposal_history'].append(proposal_info)
            print(f"\n{'='*80}")
            print(f"  🎉 提案 #{proposal_id} 通过！")
            print(f"  📝 最终值: '{final_value}'")
            print(f"  📱 来自: {device_name}")
            print(f"{'='*80}")
            
            # 将通过的提案存储到分布式GFS中
            print(f"  📤 存储提案到分布式GFS...")
            try:
                # 生成唯一的邮件ID
                all_emails = dgfs.get_all_emails()
                if all_emails:
                    email_id = max(e['id'] for e in all_emails) + 1
                else:
                    email_id = 1
                
                # 提取提案的标签和文本
                if isinstance(final_value, dict):
                    label = final_value.get('label', 'normal')
                    text = final_value.get('text', '')
                else:
                    label = 'normal'
                    text = str(final_value)
                
                # 存储到GFS
                success, msg = dgfs.store_email(email_id, label, text)
                if success:
                    print(f"  ✅ 提案已成功存储到GFS: {msg}")
                    # 更新GFS状态
                    dgfs.save_state()
                else:
                    print(f"  ❌ 存储到GFS失败: {msg}")
            except Exception as e:
                print(f"  ❌ 存储到GFS时出错: {e}")

            return jsonify({
                'success': True,
                'proposal_id': proposal_id,
                'value': final_value,
                'status': 'accepted',
                'message': f'🎉 提案通过！最终值: {final_value} (赞成票: {accept_ok_count}/{len(online_acceptors)})'
            })
        else:
            # 提案被拒绝
            proposal_info['status'] = 'rejected'
            paxos_state['proposal_history'].append(proposal_info)
            print(f"\n{'='*80}")
            print(f"  ❌ 提案 #{proposal_id} 被拒绝！")
            print(f"     赞成票: {accept_ok_count}/{len(online_acceptors)}, 需要: {majority}")
            print(f"{'='*80}")
            
            return jsonify({
                'success': False,
                'proposal_id': proposal_id,
                'value': final_value,
                'status': 'rejected',
                'message': f'❌ 提案被拒绝！赞成票不足 (需要{majority}票，实际{accept_ok_count}票)'
            })
    else:
        # 提案被拒绝
        proposal_info['status'] = 'rejected'
        paxos_state['proposal_history'].append(proposal_info)
        print(f"\n{'='*80}")
        print(f"  ❌ 提案 #{proposal_id} 被拒绝！")
        print(f"     PREPARE赞成票: {prepare_ok_count}/{len(online_acceptors)}, 需要: {majority}")
        print(f"{'='*80}")
        
        return jsonify({
            'success': False,
            'proposal_id': proposal_id,
            'value': value,
            'status': 'rejected',
            'message': f'❌ 提案被拒绝！Prepare阶段赞成票不足 (需要{majority}票，实际{prepare_ok_count}票)'
        })

@app.route('/api/state', methods=['GET'])
def get_state():
    """获取当前状态"""
    global paxos_state, clients

    # 清理超时的客户端
    now = datetime.now().timestamp()
    active_clients = {}

    for cid, info in clients.items():
        if now - info['last_seen'] < CLIENT_TIMEOUT:
            active_clients[cid] = info

    clients = active_clients

    # 检查Acceptor状态
    for acceptor in acceptors:
        check_acceptor_status(acceptor)

    return jsonify({
        'success': True,
        'state': {
            'acceptors': acceptors,
            'decisions': paxos_state['decisions'],
            'proposal_history': paxos_state['proposal_history'],
            'next_proposal_id': paxos_state['next_proposal_id'],
            'active_clients': len(clients),
            'client_list': [{'id': cid, 'name': info['name']} for cid, info in clients.items()],
            'last_update': paxos_state['last_update']
        }
    })

@app.route('/api/history', methods=['GET'])
def get_history():
    """获取历史提案"""
    global paxos_state
    return jsonify({
        'success': True,
        'history': paxos_state['proposal_history']
    })

@app.route('/api/reset', methods=['POST'])
def reset_all():
    """重置所有Acceptor和状态"""
    for acceptor in acceptors:
        try:
            send_to_acceptor(acceptor, {'type': 'reset'})
        except:
            pass
    
    global paxos_state
    paxos_state = {
        'proposals': {},
        'decisions': {},
        'next_proposal_id': 1,
        'last_update': datetime.now().isoformat(),
        'proposal_history': []
    }
    
    return jsonify({
        'success': True,
        'message': 'All acceptors and state reset successfully'
    })

def check_acceptors_status():
    """定期检查Acceptor状态（每5秒一次）"""
    while True:
        try:
            print(f"\n{'='*70}")
            print(f"  ❤️ 检查Acceptor状态 (每5秒一次)")
            print(f"{'='*70}")
            
            for acceptor in acceptors:
                try:
                    # 发送健康检查请求
                    response = send_to_acceptor(acceptor, {'type': 'status'})
                    if 'error' not in response:
                        acceptor['is_alive'] = True
                        print(f"  ✅ {acceptor['id']}: 在线")
                    else:
                        acceptor['is_alive'] = False
                        print(f"  ❌ {acceptor['id']}: 离线 ({response.get('error', 'unknown')})")
                except Exception as e:
                    acceptor['is_alive'] = False
                    print(f"  ❌ {acceptor['id']}: 离线 ({str(e)[:30]}...)")
            
            print(f"{'='*70}")
        except Exception as e:
            print(f"  ⚠️ 检查Acceptor状态时出错: {e}")
        
        # 每5秒检查一次
        time.sleep(5)

def start_server_thread():
    """在后台线程启动Flask服务器"""
    global acceptor_check_thread
    
    # 启动Acceptor状态检查线程
    acceptor_check_thread = threading.Thread(target=check_acceptors_status, daemon=True)
    acceptor_check_thread.start()
    
    print("="*80)
    print("  Paxos协调服务器启动")
    print("="*80)
    print("\n服务器地址: http://127.0.0.1:8502")
    print("\nAPI端点:")
    print("  • GET  /api/health      - 健康检查")
    print("  • GET  /api/acceptors   - Acceptor状态")
    print("  • POST /api/proposals/submit  - 提交提案")
    print("  • GET  /api/state       - 获取状态")
    print("  • GET  /api/history     - 获取历史")
    print("  • POST /api/reset       - 重置所有")
    print("  • Acceptor健康检查: 每5秒一次")
    print("="*80 + "\n")
    
    # 在主线程运行Flask（为了简单）
    app.run(host='0.0.0.0', port=8502, use_reloader=False, debug=False)

if __name__ == '__main__':
    print(f"\n{'='*80}")
    print(f"  🚀 Paxos服务器启动中...")
    print(f"{'='*80}")
    print(f"\n📋 系统信息:")
    print(f"  • 配置了 {len(acceptors)} 个Acceptor")
    print(f"  • 多数派: {(len(acceptors) // 2 + 1)}")
    print(f"\n{'='*80}")
    print(f"\n正在启动...\n")
    
    try:
        start_server_thread()
    except KeyboardInterrupt:
        print(f"\n{'='*80}")
        print(f"  👋 服务器停止")
        print(f"{'='*80}")
