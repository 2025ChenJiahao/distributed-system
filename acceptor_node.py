import socket
import threading
import json
import time
import sys
import http.server
import socketserver

class Acceptor:
    def __init__(self, acceptor_id, port, auto_mode=True):
        self.acceptor_id = acceptor_id
        self.port = port
        self.http_port = port + 1000  # HTTP服务器端口
        self.promised_id = -1  # 承诺过的最高提案编号
        self.accepted_id = -1  # 已接受的提案编号
        self.accepted_value = None  # 已接受的提案值
        self.is_alive = True
        self.server_socket = None
        self.running = False
        self.auto_mode = auto_mode  # True=自动投票，False=手动投票
        self.pending_votes = {}
        self.lock = threading.Lock()
        self.http_server = None
    
    def start(self):
        """启动Acceptor服务"""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(('0.0.0.0', self.port))
        self.server_socket.listen(5)
        self.running = True
        
        # 启动HTTP服务器
        self.start_http_server()
        
        print(f"\n{'='*70}")
        print(f"  🗳️ Paxos Acceptor {self.acceptor_id} 已启动")
        print(f"  📡 监听端口: {self.port}")
        print(f"  🌐 HTTP端口: {self.http_port}")
        print(f"  🎯 模式: {'自动投票' if self.auto_mode else '手动投票'}")
        print(f"{'='*70}")
        print(f"\n📋 当前状态:")
        print(f"  • promised_id: {self.promised_id}")
        print(f"  • accepted_id: {self.accepted_id}")
        print(f"  • accepted_value: {self.accepted_value}")
        print(f"\n{'='*70}")
        print(f"等待来自Proposer的请求...\n")
        
        while self.running:
            try:
                client_socket, address = self.server_socket.accept()
                
                client_thread = threading.Thread(
                    target=self.handle_client,
                    args=(client_socket, address)
                )
                client_thread.daemon = True
                client_thread.start()
            except Exception as e:
                if self.running:
                    print(f"\n❌ [Acceptor {self.acceptor_id}] 接受连接错误: {e}")
                break
    
    def handle_client(self, client_socket, address):
        """处理客户端连接"""
        try:
            while self.running:
                data = client_socket.recv(8192)
                if not data:
                    break
                
                message = json.loads(data.decode('utf-8'))
                response = self.process_message(message, client_socket)
                client_socket.send(json.dumps(response).encode('utf-8'))
        except Exception as e:
            if self.running:
                print(f"⚠️ [Acceptor {self.acceptor_id}] 处理连接错误: {e}")
        finally:
            client_socket.close()
    
    def process_message(self, message, client_sock=None):
        """处理消息"""
        msg_type = message.get('type')
        
        if msg_type == 'prepare':
            return self.handle_prepare(message)
        elif msg_type == 'accept':
            return self.handle_accept(message)
        elif msg_type == 'status':
            return self.get_status()
        elif msg_type == 'reset':
            return self.reset()
        else:
            return {'error': 'Unknown message type'}
    
    def handle_prepare(self, message):
        """处理Prepare请求"""
        proposal_id = message.get('proposal_id')
        
        if self.auto_mode:
            return self._handle_prepare_auto(proposal_id)
        else:
            return self._handle_prepare_manual(proposal_id)
    
    def _handle_prepare_auto(self, proposal_id):
        """自动投票 - Prepare"""
        print(f"\n{'='*70}")
        print(f"  📥 [Acceptor {self.acceptor_id}] 收到 PREPARE 请求")
        print(f"  🔢 提案编号: {proposal_id}")
        print(f"  📋 当前状态:")
        print(f"    • promised_id: {self.promised_id}")
        print(f"    • accepted_id: {self.accepted_id}")
        print(f"    • accepted_value: {self.accepted_value}")
        print(f"{'='*70}")
        
        if proposal_id > self.promised_id:
            self.promised_id = proposal_id
            print(f"\n✅ 提案 #{proposal_id} > 承诺编号 {self.promised_id} → 承诺接受")
            response = {
                'ok': True,
                'accepted_id': self.accepted_id,
                'accepted_value': self.accepted_value
            }
            print(f"📤 响应: {response}")
        else:
            print(f"\n❌ 提案 #{proposal_id} ≤ 承诺编号 {self.promised_id} → 拒绝")
            response = {'ok': False, 'reason': 'promised_id higher'}
            print(f"📤 响应: {response}")
        
        print(f"{'='*70}\n")
        return response
    
    def _handle_prepare_manual(self, proposal_id):
        """手动投票 - Prepare"""
        print(f"\n{'='*70}")
        print(f"  📥 [Acceptor {self.acceptor_id}] 收到 PREPARE 请求")
        print(f"  🔢 提案编号: {proposal_id}")
        print(f"  📋 当前状态:")
        print(f"    • promised_id: {self.promised_id}")
        print(f"    • accepted_id: {self.accepted_id}")
        print(f"    • accepted_value: {self.accepted_value}")
        print(f"{'='*70}")
        
        # 首先检查提案编号
        if proposal_id < self.promised_id:
            print(f"\n❌ 提案 #{proposal_id} < 承诺编号 {self.promised_id} → 拒绝")
            print(f"{'='*70}\n")
            return {'ok': False, 'reason': 'promised_id higher'}
        
        print(f"\n  ⚠️ 提案 #{proposal_id} ≥ 承诺编号 {self.promised_id}")
        
        # 获取用户输入 - 使用input()函数
        print(f"\n  {'='*70}")
        print(f"  🎯 阶段 1: PREPARE - 请投票")
        print(f"  📋 提案编号: {proposal_id}")
        print(f"  {'='*70}")
        print(f"  >>> 输入 'y' = 通过, 'n' = 拒绝")
        print(f"  >>> 按回车键确认...")
        
        try:
            vote = input(">>> 等待输入 (y/n): ").strip().lower()
            
            if vote == 'y':
                print(f"\n✅ [Acceptor {self.acceptor_id}] 投票: 通过 ✓")
                self.promised_id = proposal_id
                response = {
                    'ok': True,
                    'accepted_id': self.accepted_id,
                    'accepted_value': self.accepted_value
                }
            elif vote == 'n':
                print(f"\n❌ [Acceptor {self.acceptor_id}] 投票: 拒绝 ✗")
                response = {'ok': False, 'reason': 'voted_no'}
            else:
                print(f"\n⚠️ 无效输入 '{vote}'，默认通过 ✓")
                self.promised_id = proposal_id
                response = {
                    'ok': True,
                    'accepted_id': self.accepted_id,
                    'accepted_value': self.accepted_value
                }
        except Exception as e:
            print(f"\n⚠️ 输入错误: {e}，默认通过 ✓")
            self.promised_id = proposal_id
            response = {
                'ok': True,
                'accepted_id': self.accepted_id,
                'accepted_value': self.accepted_value
            }
        
        print(f"\n📤 响应: {response}")
        print(f"{'='*70}\n")
        return response
    
    def handle_accept(self, message):
        """处理Accept请求"""
        proposal_id = message.get('proposal_id')
        value = message.get('value')
        
        if self.auto_mode:
            return self._handle_accept_auto(proposal_id, value)
        else:
            return self._handle_accept_manual(proposal_id, value)
    
    def _handle_accept_auto(self, proposal_id, value):
        """自动投票 - Accept"""
        print(f"\n{'='*70}")
        print(f"  📥 [Acceptor {self.acceptor_id}] 收到 ACCEPT 请求")
        print(f"  🔢 提案编号: {proposal_id}")
        print(f"  📝 提案值: '{value}'")
        print(f"  📋 当前状态:")
        print(f"    • promised_id: {self.promised_id}")
        print(f"    • accepted_id: {self.accepted_id}")
        print(f"    • accepted_value: {self.accepted_value}")
        print(f"{'='*70}")
        
        if proposal_id >= self.promised_id:
            self.promised_id = proposal_id
            self.accepted_id = proposal_id
            self.accepted_value = value
            print(f"\n✅ 提案 #{proposal_id} ≥ 承诺编号 {self.promised_id} → 接受")
            print(f"📌 已接受提案: #{proposal_id} = '{value}'")
            response = {'ok': True}
        else:
            print(f"\n❌ 提案 #{proposal_id} < 承诺编号 {self.promised_id} → 拒绝")
            response = {'ok': False, 'reason': 'promised_id higher'}
        
        print(f"📤 响应: {response}")
        print(f"{'='*70}\n")
        return response
    
    def _handle_accept_manual(self, proposal_id, value):
        """手动投票 - Accept"""
        print(f"\n{'='*70}")
        print(f"  📥 [Acceptor {self.acceptor_id}] 收到 ACCEPT 请求")
        print(f"  🔢 提案编号: {proposal_id}")
        print(f"  📝 提案值: '{value}'")
        print(f"  📋 当前状态:")
        print(f"    • promised_id: {self.promised_id}")
        print(f"    • accepted_id: {self.accepted_id}")
        print(f"    • accepted_value: {self.accepted_value}")
        print(f"{'='*70}")
        
        # 首先检查提案编号
        if proposal_id < self.promised_id:
            print(f"\n❌ 提案 #{proposal_id} < 承诺编号 {self.promised_id} → 拒绝")
            print(f"{'='*70}\n")
            return {'ok': False, 'reason': 'promised_id higher'}
        
        print(f"\n  ✅ 提案 #{proposal_id} ≥ 承诺编号 {self.promised_id}")
        
        # 获取用户输入 - 使用input()函数
        print(f"\n  {'='*70}")
        print(f"  🎯 阶段 2: ACCEPT - 请投票")
        print(f"  📋 提案编号: {proposal_id}")
        print(f"  📝 提案值: '{value}'")
        print(f"  {'='*70}")
        print(f"  >>> 输入 'y' = 通过, 'n' = 拒绝")
        print(f"  >>> 按回车键确认...")
        
        try:
            vote = input(">>> 等待输入 (y/n): ").strip().lower()
            
            if vote == 'y':
                print(f"\n✅ [Acceptor {self.acceptor_id}] 投票: 通过 ✓")
                self.promised_id = proposal_id
                self.accepted_id = proposal_id
                self.accepted_value = value
                response = {'ok': True}
            elif vote == 'n':
                print(f"\n❌ [Acceptor {self.acceptor_id}] 投票: 拒绝 ✗")
                response = {'ok': False, 'reason': 'voted_no'}
            else:
                print(f"\n⚠️ 无效输入 '{vote}'，默认通过 ✓")
                self.promised_id = proposal_id
                self.accepted_id = proposal_id
                self.accepted_value = value
                response = {'ok': True}
        except Exception as e:
            print(f"\n⚠️ 输入错误: {e}，默认通过 ✓")
            self.promised_id = proposal_id
            self.accepted_id = proposal_id
            self.accepted_value = value
            response = {'ok': True}
        
        if response.get('ok'):
            print(f"\n📌 已接受提案: #{proposal_id} = '{value}'")
        
        print(f"\n📤 响应: {response}")
        print(f"{'='*70}\n")
        return response
    
    def get_status(self):
        """获取状态"""
        return {
            'acceptor_id': self.acceptor_id,
            'promised_id': self.promised_id,
            'accepted_id': self.accepted_id,
            'accepted_value': self.accepted_value,
            'is_alive': self.is_alive,
            'auto_mode': self.auto_mode
        }
    
    def reset(self):
        """重置Acceptor状态"""
        with self.lock:
            self.promised_id = -1
            self.accepted_id = -1
            self.accepted_value = None
            self.pending_votes.clear()
        print(f"\n{'='*70}")
        print(f"  🔄 [Acceptor {self.acceptor_id}] 状态已重置")
        print(f"{'='*70}\n")
        return {'ok': True}
    
    def start_http_server(self):
        """启动HTTP服务器"""
        class AcceptorHTTPHandler(http.server.BaseHTTPRequestHandler):
            def __init__(self, *args, acceptor=None, **kwargs):
                self.acceptor = acceptor
                super().__init__(*args, **kwargs)
            
            def log_message(self, format, *args):
                """禁用默认的日志输出"""
                pass  # 不输出任何日志
            
            def do_GET(self):
                if self.path == '/api/health':
                    self.send_response(200)
                    self.send_header('Content-type', 'application/json')
                    self.end_headers()
                    response = {
                        'status': 'ok',
                        'acceptor_id': self.acceptor.acceptor_id,
                        'is_alive': self.acceptor.is_alive
                    }
                    self.wfile.write(json.dumps(response).encode('utf-8'))
                elif self.path == '/api/status':
                    self.send_response(200)
                    self.send_header('Content-type', 'application/json')
                    self.end_headers()
                    response = {
                        'acceptor_id': self.acceptor.acceptor_id,
                        'promised_id': self.acceptor.promised_id,
                        'accepted_id': self.acceptor.accepted_id,
                        'accepted_value': self.acceptor.accepted_value,
                        'is_alive': self.acceptor.is_alive,
                        'auto_mode': self.acceptor.auto_mode
                    }
                    self.wfile.write(json.dumps(response).encode('utf-8'))
                else:
                    self.send_response(404)
                    self.end_headers()
        
        # 创建HTTP服务器
        handler = lambda *args, **kwargs: AcceptorHTTPHandler(*args, acceptor=self, **kwargs)
        self.http_server = socketserver.TCPServer(('0.0.0.0', self.http_port), handler)
        
        # 在新线程中启动HTTP服务器
        http_thread = threading.Thread(target=self.http_server.serve_forever, daemon=True)
        http_thread.start()
        print(f"  🌐 HTTP服务器已启动，监听端口: {self.http_port}")
        print(f"  🌐 健康检查: GET http://localhost:{self.http_port}/api/health")
        print(f"  🌐 状态查询: GET http://localhost:{self.http_port}/api/status")
    
    def stop(self):
        """停止服务"""
        self.running = False
        if self.server_socket:
            self.server_socket.close()
        if self.http_server:
            self.http_server.shutdown()
        print(f"[Acceptor {self.acceptor_id}] 已停止")

if __name__ == '__main__':
    auto_mode = False  # 默认强制手动模式
    
    if len(sys.argv) < 3:
        print("\n用法: python acceptor_node.py <acceptor_id> <port> [--manual]")
        print("示例:")
        print("  电脑: python acceptor_node.py acceptor_1 8503 --manual")
        print("  手机: python acceptor_node.py acceptor_2 8504 --manual")
        print("  平板: python acceptor_node.py acceptor_3 8505 --manual")
        print("\n💡 默认使用手动投票模式！")
        sys.exit(1)
    
    acceptor_id = sys.argv[1]
    port = int(sys.argv[2])
    
    # 检查是否有 --manual 参数
    if len(sys.argv) > 3 and sys.argv[3] == '--manual':
        auto_mode = False
    
    acceptor = Acceptor(acceptor_id, port, auto_mode=auto_mode)
    
    try:
        acceptor.start()
    except KeyboardInterrupt:
        print(f"\n[Acceptor {acceptor_id}] 收到停止信号")
        acceptor.stop()
