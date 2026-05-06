"""
分布式Paxos HTTP客户端
用于连接HTTP服务器的Streamlit客户端
"""
import streamlit as st
import requests
import threading
import time
import json
from datetime import datetime
import random
import socket

class DistributedPaxosClient:
    """分布式Paxos HTTP客户端"""

    def __init__(self, server_url):
        """
        初始化客户端
        :param server_url: 服务器URL，例如 http://192.168.1.100:8502
        """
        self.server_url = server_url.rstrip('/')
        self.client_id = f"client_{random.randint(1000, 9999)}_{int(time.time())}"
        self.device_name = socket.gethostname()

        # 状态
        self.acceptors = {}
        self.decisions = {}
        self.proposal_history = []
        self.last_update = None
        self.connected = False
        self.last_proposal_result = None
        self.active_clients = []

        # 心跳线程
        self.heartbeat_thread = None
        self.running = False

        # 轮询线程
        self.polling_thread = None
        self.on_update_callbacks = []
        self.on_proposal_callbacks = []  # 提案结果回调

    def connect(self):
        """连接到服务器"""
        try:
            response = requests.get(f"{self.server_url}/api/health", timeout=5)
            if response.status_code == 200:
                self.connected = True
                self.start_heartbeat()
                self.start_polling()
                print(f"成功连接到 {self.server_url}")
                return True
        except Exception as e:
            print(f"连接失败: {e}")
            self.connected = False
            return False

    def disconnect(self):
        """断开连接"""
        self.running = False
        self.connected = False
        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=1)
        if self.polling_thread:
            self.polling_thread.join(timeout=1)

    def start_heartbeat(self):
        """启动心跳线程"""
        self.running = True
        self.heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        self.heartbeat_thread.start()

    def _heartbeat_loop(self):
        """心跳循环"""
        while self.running:
            try:
                requests.post(
                    f"{self.server_url}/api/heartbeat",
                    json={'client_id': self.client_id, 'device_name': self.device_name},
                    timeout=5
                )
            except Exception as e:
                print(f"心跳失败: {e}")
            time.sleep(10)  # 每10秒发送一次心跳

    def start_polling(self):
        """启动状态轮询"""
        self.running = True
        self.polling_thread = threading.Thread(target=self._polling_loop, daemon=True)
        self.polling_thread.start()

    def _polling_loop(self):
        """轮询循环"""
        while self.running:
            try:
                old_decisions = self.decisions.copy()
                old_history_len = len(self.proposal_history)

                self._fetch_state()

                # 检查是否有新的提案通过
                for pid, value in self.decisions.items():
                    if pid not in old_decisions:
                        # 发现新的提案通过，触发回调
                        for callback in self.on_proposal_callbacks:
                            try:
                                callback(pid, value, 'accepted')
                            except Exception as e:
                                print(f"提案回调错误: {e}")

                # 检查提案历史变化
                if len(self.proposal_history) > old_history_len:
                    new_entries = self.proposal_history[old_history_len:]
                    for entry in new_entries:
                        if entry.get('status') == 'accepted':
                            for callback in self.on_proposal_callbacks:
                                try:
                                    callback(entry['proposal_id'], entry['value'], 'accepted')
                                except Exception as e:
                                    print(f"提案回调错误: {e}")

            except Exception as e:
                print(f"轮询失败: {e}")
            time.sleep(3)  # 每3秒轮询一次

    def _fetch_state(self):
        """获取服务器状态"""
        try:
            response = requests.get(f"{self.server_url}/api/state", timeout=5)
            if response.status_code == 200:
                data = response.json()
                if data.get('success'):
                    state = data.get('state', {})
                    self.acceptors = state.get('acceptors', {})
                    self.decisions = state.get('decisions', {})
                    self.proposal_history = state.get('proposal_history', [])
                    self.last_update = state.get('last_update')
                    self.active_clients = state.get('client_list', [])

                    # 通知回调
                    for callback in self.on_update_callbacks:
                        try:
                            callback(self.acceptors, self.decisions, self.proposal_history)
                        except Exception as e:
                            print(f"回调错误: {e}")
        except Exception as e:
            print(f"获取状态失败: {e}")

    def submit_proposal(self, value):
        """
        提交提案
        :param value: 提案值
        :return: 提案结果
        """
        if not self.connected:
            return {'success': False, 'error': 'Not connected to server'}

        try:
            response = requests.post(
                f"{self.server_url}/api/proposals/submit",
                json={'value': value, 'client_id': self.client_id, 'device_name': self.device_name},
                timeout=10
            )
            result = response.json()
            self.last_proposal_result = result
            return result
        except Exception as e:
            return {'success': False, 'error': str(e)}

    def get_state(self):
        """获取当前状态"""
        return {
            'acceptors': self.acceptors,
            'decisions': self.decisions,
            'proposal_history': self.proposal_history,
            'last_update': self.last_update,
            'connected': self.connected,
            'active_clients': self.active_clients
        }

    def get_decisions(self):
        """获取所有已通过提案"""
        return self.decisions

    def get_proposal_history(self):
        """获取提案历史"""
        return self.proposal_history

    def get_proposal_result(self):
        """获取上次提案结果"""
        return self.last_proposal_result

    def is_connected(self):
        """检查是否连接"""
        return self.connected

    def add_update_callback(self, callback):
        """添加状态更新回调"""
        self.on_update_callbacks.append(callback)

    def add_proposal_callback(self, callback):
        """添加提案结果回调（用于弹窗通知）"""
        self.on_proposal_callbacks.append(callback)

    def get_client_info(self):
        """获取客户端信息"""
        return {
            'client_id': self.client_id,
            'device_name': self.device_name,
            'active_clients': self.active_clients
        }


def create_client(server_url):
    """创建并连接客户端"""
    client = DistributedPaxosClient(server_url)
    client.connect()
    return client


# 测试代码
if __name__ == '__main__':
    # 测试连接
    server_url = "http://localhost:8502"
    client = DistributedPaxosClient(server_url)

    if client.connect():
        print("连接成功！")

        # 提交提案
        result = client.submit_proposal("测试提案")
        print(f"提案结果: {result}")

        # 获取状态
        state = client.get_state()
        print(f"当前状态: {state}")
    else:
        print("连接失败")
