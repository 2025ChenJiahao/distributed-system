"""
分布式Paxos HTTP服务器
使用HTTP长轮询实现跨网络一致性
"""
import streamlit as st
import requests
import threading
import time
import json
import os
from flask import Flask, request, jsonify
from datetime import datetime

# Flask服务器配置
app = Flask(__name__)

# GFS实例（延迟初始化，单例模式）
gfs_instance = None

def get_gfs():
    """获取GFS实例（单例模式，确保与主应用共享同一实例）"""
    global gfs_instance
    if gfs_instance is None:
        try:
            from distributed_gfs import DistributedGFS
            # 使用与app.py相同的base_dir，确保数据一致
            gfs_instance = DistributedGFS(base_dir='storage')
            print(f"[GFS] GFS实例初始化成功，base_dir=storage")
        except Exception as e:
            print(f"[ERROR] 无法初始化GFS: {e}")
            import traceback
            traceback.print_exc()
            return None
    return gfs_instance

# 全局Paxos状态
paxos_state = {
    'acceptors': {
        'acceptor_1': {'promised_id': -1, 'accepted_id': -1, 'accepted_value': None, 'is_alive': True},
        'acceptor_2': {'promised_id': -1, 'accepted_id': -1, 'accepted_value': None, 'is_alive': True},
        'acceptor_3': {'promised_id': -1, 'accepted_id': -1, 'accepted_value': None, 'is_alive': True}
    },
    'proposals': {},  # proposal_id -> {value, client_id, status}
    'decisions': {},  # proposal_id -> value (最终决定的提案)
    'next_proposal_id': 1,
    'last_update': datetime.now().isoformat(),
    'proposal_history': [],  # 所有提案的完整历史
    'vote_log': []  # 投票日志
}

# 客户端连接管理
clients = {}  # client_id -> {'last_seen': timestamp, 'name': device_name}
CLIENT_TIMEOUT = 60  # 客户端超时时间（秒）

# Acceptor节点配置
ACCEPTORS = [
    {'id': 'acceptor_1', 'port': 8503},
    {'id': 'acceptor_2', 'port': 8504},
    {'id': 'acceptor_3', 'port': 8505}
]

@app.route('/api/health', methods=['GET'])
def health():
    """健康检查"""
    return jsonify({'status': 'ok', 'server': 'Distributed Paxos Server'})

@app.route('/api/proposals/submit', methods=['POST'])
def submit_proposal():
    """提交提案"""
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

    print(f"[提案 #{proposal_id}] '{value}' from {device_name}({client_id})")

    # 记录提案
    proposal_info = {
        'proposal_id': proposal_id,
        'value': value,
        'client_id': client_id,
        'device_name': device_name,
        'status': 'pending',
        'timestamp': datetime.now().isoformat()
    }

    # ========== Phase 1: Prepare ==========
    prepare_ok_count = 0
    prepare_responses = []

    for acceptor_id, acceptor in paxos_state['acceptors'].items():
        if acceptor['is_alive']:
            if proposal_id > acceptor['promised_id']:
                acceptor['promised_id'] = proposal_id
                prepare_ok_count += 1
                prepare_responses.append({
                    'acceptor_id': acceptor_id,
                    'ok': True,
                    'accepted_id': acceptor['accepted_id'],
                    'accepted_value': acceptor['accepted_value']
                })
            else:
                prepare_responses.append({
                    'acceptor_id': acceptor_id,
                    'ok': False
                })

    majority = len(paxos_state['acceptors']) // 2 + 1

    if prepare_ok_count >= majority:
        # ========== Phase 2: Accept ==========
        accepted_values = [r['accepted_value'] for r in prepare_responses
                         if r.get('accepted_value') is not None]

        final_value = accepted_values[0] if accepted_values else value

        accept_ok_count = 0
        for acceptor_id, acceptor in paxos_state['acceptors'].items():
            if acceptor['is_alive']:
                if proposal_id >= acceptor['promised_id']:
                    acceptor['accepted_id'] = proposal_id
                    acceptor['accepted_value'] = final_value
                    accept_ok_count += 1

        if accept_ok_count >= majority:
            # 提案通过！
            paxos_state['decisions'][proposal_id] = final_value
            proposal_info['status'] = 'accepted'
            paxos_state['proposal_history'].append(proposal_info)
            print(f"[提案 #{proposal_id}] ✓ 通过！值: '{final_value}' (来自{device_name})")

            # 记录投票日志
            vote_log_entry = {
                'proposal_id': proposal_id,
                'value': final_value,
                'device_name': device_name,
                'timestamp': datetime.now().isoformat(),
                'status': 'accepted'
            }
            paxos_state['vote_log'].append(vote_log_entry)

            # 将通过的提案添加到GFS节点
            gfs = get_gfs()
            if gfs and isinstance(final_value, dict):
                email_id = final_value.get('id') or int(time.time())
                label = final_value.get('label', 'normal')
                text = final_value.get('text', '')
                success, msg = gfs.store_email(email_id, label, text)
                if success:
                    print(f"[GFS] ✓ 邮件已添加到节点: ID={email_id}, label={label}")
                else:
                    print(f"[GFS] ✗ 添加失败: {msg}")

            return jsonify({
                'success': True,
                'proposal_id': proposal_id,
                'value': final_value,
                'status': 'accepted',
                'message': f'✓ 提案通过！来自{device_name}'
            })
        else:
            proposal_info['status'] = 'rejected'
            paxos_state['proposal_history'].append(proposal_info)
            
            # 记录投票日志（被拒绝）
            vote_log_entry = {
                'proposal_id': proposal_id,
                'value': value,
                'device_name': device_name,
                'timestamp': datetime.now().isoformat(),
                'status': 'rejected'
            }
            paxos_state['vote_log'].append(vote_log_entry)
            
            return jsonify({
                'success': False,
                'proposal_id': proposal_id,
                'value': value,
                'status': 'rejected',
                'message': 'Accept阶段失败'
            })
    else:
        proposal_info['status'] = 'prepare_failed'
        paxos_state['proposal_history'].append(proposal_info)
        
        # 记录投票日志（Prepare阶段失败）
        vote_log_entry = {
            'proposal_id': proposal_id,
            'value': value,
            'device_name': device_name,
            'timestamp': datetime.now().isoformat(),
            'status': 'prepare_failed'
        }
        paxos_state['vote_log'].append(vote_log_entry)
        
        return jsonify({
            'success': False,
            'proposal_id': proposal_id,
            'value': value,
            'status': 'prepare_failed',
            'message': f'Prepare阶段失败，未达到多数派 (来自{device_name})'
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

    return jsonify({
        'success': True,
        'state': {
            'acceptors': paxos_state['acceptors'],
            'decisions': paxos_state['decisions'],
            'proposal_history': paxos_state['proposal_history'],
            'next_proposal_id': paxos_state['next_proposal_id'],
            'active_clients': len(clients),
            'client_list': [{'id': cid, 'name': info['name']} for cid, info in clients.items()],
            'last_update': paxos_state['last_update']
        }
    })

@app.route('/api/heartbeat', methods=['POST'])
def heartbeat():
    """客户端心跳"""
    global clients

    data = request.json
    client_id = data.get('client_id', 'unknown')
    device_name = data.get('device_name', '未知设备')

    clients[client_id] = {
        'last_seen': datetime.now().timestamp(),
        'name': device_name
    }

    return jsonify({
        'success': True,
        'server_time': datetime.now().isoformat(),
        'active_clients': len(clients)
    })

@app.route('/api/decisions', methods=['GET'])
def get_decisions():
    """获取所有已通过提案"""
    return jsonify({
        'success': True,
        'decisions': paxos_state['decisions']
    })

@app.route('/api/votes', methods=['GET'])
def get_votes():
    """获取投票日志"""
    return jsonify({
        'success': True,
        'vote_log': paxos_state['vote_log']
    })

@app.route('/api/proposals/approved', methods=['GET'])
def get_approved_proposals():
    """获取通过的提案列表"""
    approved_proposals = []
    for proposal in paxos_state['proposal_history']:
        if proposal.get('status') == 'accepted':
            approved_proposals.append(proposal)
    return jsonify({
        'success': True,
        'approved_proposals': approved_proposals
    })

@app.route('/api/history', methods=['GET'])
def get_history():
    """获取提案历史"""
    return jsonify({
        'success': True,
        'history': paxos_state['proposal_history']
    })

@app.route('/api/acceptors', methods=['GET'])
def get_acceptors():
    """获取Acceptor状态（心跳机制保证实时性）"""
    return jsonify({
        'success': True,
        'acceptors': paxos_state['acceptors'],
        'server_time': datetime.now().isoformat()
    })

def run_server(port=8502):
    """运行Flask服务器"""
    import logging
    # 配置Flask日志，只输出错误信息
    log = logging.getLogger('werkzeug')
    log.setLevel(logging.ERROR)
    app.run(host='0.0.0.0', port=port, debug=False, use_reloader=False)

def check_acceptors_status():
    """定期检查Acceptor状态（每10秒一次）"""
    import requests
    while True:
        try:
            print(f"\n{'='*70}")
            print(f"  ❤️ 检查Acceptor状态 (每10秒一次)")
            print(f"{'='*70}")
            
            for acceptor in ACCEPTORS:
                acceptor_id = acceptor['id']
                port = acceptor['port']
                http_port = port + 1000
                
                try:
                    url = f'http://localhost:{http_port}/api/health'
                    response = requests.get(url, timeout=0.5)
                    
                    if response.status_code == 200:
                        data = response.json()
                        print(f"  ✅ {acceptor_id}: 在线")
                    else:
                        print(f"  ❌ {acceptor_id}: 离线 (HTTP {response.status_code})")
                except Exception as e:
                    print(f"  ❌ {acceptor_id}: 离线 ({str(e)[:30]}...)")
            
            print(f"{'='*70}")
        except Exception as e:
            print(f"  ⚠️ 检查Acceptor状态时出错: {e}")
        
        # 每10秒检查一次
        time.sleep(10)

def start_server_thread(port=8502):
    """在新线程中启动服务器"""
    server_thread = threading.Thread(target=run_server, args=(port,), daemon=True)
    server_thread.start()
    
    # 启动Acceptor状态检查线程
    acceptor_check_thread = threading.Thread(target=check_acceptors_status, daemon=True)
    acceptor_check_thread.start()
    
    print(f"分布式Paxos HTTP服务器已在端口 {port} 启动")
    print(f"API端点:")
    print(f"  - 健康检查: GET  /api/health")
    print(f"  - 提交提案: POST /api/proposals/submit")
    print(f"  - 获取状态: GET  /api/state")
    print(f"  - 发送心跳: POST /api/heartbeat")
    print(f"  - 获取历史: GET  /api/history")
    print(f"  - Acceptor状态: GET  /api/acceptors")
    print(f"  - Acceptor健康检查: 每10秒一次")
    return server_thread

if __name__ == '__main__':
    start_server_thread()
    print("按 Ctrl+C 停止服务器")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("服务器已停止")
