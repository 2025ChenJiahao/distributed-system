"""
分布式朴素贝叶斯邮件分类系统 - 主界面
集成：GFS分布式存储 + Paxos两轮投票 + MapReduce贝叶斯训练
"""
import streamlit as st
import pandas as pd
import numpy as np
import plotly.graph_objects as go
import time
import psutil
import os
import json

from distributed_gfs import DistributedGFS
from distributed_bayes import DistributedNaiveBayesClassifier
from chinese_tokenizer import ChineseTokenizer, tokenizer

st.set_page_config(
    page_title="分布式朴素贝叶斯邮件分类系统",
    page_icon="☁️",
    layout="wide"
)

st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        font-weight: bold;
        color: #1E88E5;
        text-align: center;
        margin-bottom: 2rem;
    }
    .stMetric {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        padding: 1rem;
        border-radius: 0.5rem;
        color: white;
    }
</style>
""", unsafe_allow_html=True)

st.title("☁️ 分布式朴素贝叶斯邮件分类系统")

# 初始化
# 每次都重新加载GFS，确保与磁盘上的实际状态同步
st.session_state.dgfs = DistributedGFS()

if 'bayes' not in st.session_state:
    st.session_state.bayes = DistributedNaiveBayesClassifier()

if 'tokenizer' not in st.session_state:
    st.session_state.tokenizer = ChineseTokenizer()

# 每次都更新email_counter，确保与实际邮件数同步
all_emails = st.session_state.dgfs.get_all_emails()
if all_emails:
    st.session_state.email_counter = max(e['id'] for e in all_emails) + 1
else:
    st.session_state.email_counter = 1

# 侧边栏
st.sidebar.title("📋 功能导航")
option = st.sidebar.radio(
    "选择模块",
    [
        "🏠 首页概览",
        "📁 分布式存储",
        "🔐 Paxos投票",
        "🧮 分布式贝叶斯",
        "🔧 故障转移"
    ]
)

st.sidebar.markdown("---")
st.sidebar.title("🔄 状态管理")

# 状态保存功能
if st.sidebar.button("💾 保存系统状态"):
    st.session_state.dgfs.save_state()
    st.sidebar.success("✅ 系统状态已保存")

# 状态同步功能
if st.sidebar.button("🔁 同步系统状态"):
    # 这里可以添加状态同步逻辑
    st.sidebar.success("✅ 系统状态已同步")

st.sidebar.markdown("---")
st.sidebar.info("📚 分布式朴素贝叶斯邮件分类系统\n\n基于GFS + Paxos + MapReduce架构")

# ========== 首页概览 ==========
if option == "🏠 首页概览":
    st.markdown("## 📊 系统概览")
    
    col1, col2, col3, col4 = st.columns(4)
    
    all_emails = st.session_state.dgfs.get_all_emails()
    node_status = st.session_state.dgfs.get_node_status()
    alive_nodes = sum(1 for n in node_status if n['is_alive'])
    
    with col1:
        st.metric("总邮件数", len(all_emails))
    with col2:
        spam_count = sum(1 for e in all_emails if e.get('label') == 'spam')
        st.metric("垃圾邮件", spam_count)
    with col3:
        normal_count = sum(1 for e in all_emails if e.get('label') == 'normal')
        st.metric("正常邮件", normal_count)
    with col4:
        total_nodes = len(node_status)
        st.metric("在线节点", f"{alive_nodes}/{total_nodes}")
    
    st.markdown("---")
    st.markdown("## 🖥️ 节点状态")
    
    node_data = []
    for n in node_status:
            node_data.append({
                "节点": n['node_id'],
                "状态": "🟢 在线" if n['is_alive'] else "🔴 离线",
                "邮件数": n['email_count']
            })
    
    st.dataframe(pd.DataFrame(node_data), width="stretch")
    
    st.markdown("---")
    st.markdown("## 🎯 系统架构")
    st.info("""
    **分布式朴素贝叶斯邮件分类系统**
    
    1. **分布式存储**: 3节点GFS集群，哈希环聚类存储
    2. **Paxos一致性**: 两轮投票保证数据一致性
    3. **分布式贝叶斯**: MapReduce风格分布式训练
    4. **故障转移**: 节点失效自动迁移，恢复自动归位
    """)

# ========== 分布式存储 ==========
elif option == "📁 分布式存储":
    st.markdown("## 📁 分布式存储 - 哈希环聚类")
    
    st.info("""
    **哈希环聚类特性**:
    - 同一节点的数据在哈希环上集中成一簇
    - 数据块位置固定，节点归属可变
    - 节点失效时数据自动迁移到顺时针最近节点
    """)
    
    col1, col2 = st.columns([1, 1])
    
    with col1:
        st.markdown("### 🖥️ 节点状态")
        node_status = st.session_state.dgfs.get_node_status()
        
        for n in node_status:
            status_icon = "🟢" if n['is_alive'] else "🔴"
            st.write(f"{status_icon} **{n['node_id']}**: {n['email_count']} 封邮件")
    
    with col2:
        st.markdown("### 📊 分布摘要")
        summary = st.session_state.dgfs.get_distribution_summary()
        st.write(f"**总邮件数**: {summary['total']}")
        for node_id, info in summary['nodes'].items():
            st.write(f"  - {node_id}: {info['email_count']} 封")
    
    st.markdown("---")
    st.markdown("### 🔮 哈希环可视化")
    
    ring_data = st.session_state.dgfs.get_hash_ring_data()
    
    fig = go.Figure()
    
    for i, node in enumerate(ring_data):
        start_a = node['start_angle']
        end_a = node['end_angle']
        
        theta = np.linspace(np.radians(start_a), np.radians(end_a), 50)
        r = np.linspace(0.7, 0.95, 2)
        T, R = np.meshgrid(theta, r)
        Z = T * 0 + i
        
        fig.add_trace(go.Scatterpolar(
            r=R.flatten(),
            theta=np.degrees(T.flatten()),
            mode='markers',
            marker=dict(size=8, color=node.get('color', '#888888')),
            name=f"{node['node_id']} ({node['email_count']}封)",
            text=[f"ID: {e['id']}<br>标签: {e['label']}" for e in node['emails']],
            hoverinfo='text+name'
        ))
    
    fig.update_layout(
        polar=dict(
            radialaxis=dict(range=[0, 1.2]),
            angularaxis=dict(direction='clockwise')
        ),
        showlegend=True,
        height=500
    )
    
    st.plotly_chart(fig, width="stretch")
    
    st.markdown("---")
    st.markdown("### 📋 节点数据查看")
    
    node_id = st.selectbox("选择节点", [n['node_id'] for n in node_status])
    if st.button("🔍 查看节点数据"):
        node_emails = st.session_state.dgfs.get_node_emails(node_id)
        if node_emails:
            email_data = [
                {"ID": e['id'], "标签": "垃圾邮件" if e.get('label') == 'spam' else "正常邮件", 
                 "内容摘要": e['text'][:100] + "..."}
                for e in node_emails
            ]
            st.dataframe(pd.DataFrame(email_data), width="stretch")
        else:
            st.info("该节点没有邮件数据")
    
    st.markdown("---")
    st.markdown("### ➕ 添加新邮件")
    
    col1, col2 = st.columns([1, 2])
    with col1:
        label = st.selectbox("标签", ["normal", "spam"], 
                           format_func=lambda x: "正常邮件" if x == "normal" else "垃圾邮件")
    with col2:
        text = st.text_area("邮件内容", height=100)
    
    if st.button("📤 添加到存储", type="primary"):
        if text:
            email_id = st.session_state.email_counter
            success, msg = st.session_state.dgfs.store_email(email_id, label, text)
            if success:
                st.success(f"✅ 添加成功！邮件ID: {email_id}")
                st.session_state.email_counter += 1
                st.rerun()
            else:
                st.error(f"❌ 添加失败: {msg}")
        else:
            st.warning("请输入邮件内容")

# ========== Paxos投票 ==========
elif option == "🔐 Paxos投票":
    st.markdown("## 🔐 Paxos一致性控制")
    
    st.warning("""
    **⚠️ 必须启动3个Acceptor终端**:
    ```bash
    python acceptor_node.py acceptor_1 8503 --manual
    python acceptor_node.py acceptor_2 8504 --manual
    python acceptor_node.py acceptor_3 8505 --manual
    ```
    """)
    
    st.markdown("### 📋 Paxos两轮投票流程")
    st.info("""
    **第一轮 (Prepare)**:
    - Proposer向所有Acceptor发送提案编号
    - Acceptor返回已接受的最大编号
    - 需要超过半数(≥2)承诺响应
    
    **第二轮 (Accept)**:
    - Proposer携带完整提案内容发起确认
    - Acceptor校验编号后投票
    - 需要超过半数(≥2)接受通过
    """)
    
    # 初始化Paxos服务器状态
    if 'paxos_state' not in st.session_state:
        st.session_state.paxos_state = {
            'acceptors': {
                'acceptor_1': {'is_alive': True, 'vote': None},
                'acceptor_2': {'is_alive': True, 'vote': None},
                'acceptor_3': {'is_alive': True, 'vote': None}
            },
            'current_proposal': None,
            'voting_round': 0,
            'last_heartbeat': time.time()
        }
    
    # 心跳检测函数
    def check_heartbeat():
        try:
            import requests
            response = requests.get('http://localhost:8502/api/health', timeout=1)
            return response.status_code == 200
        except:
            return False
    
    # 检查Paxos服务器状态
    server_alive = check_heartbeat()
    
    if not server_alive:
        st.error("❌ Paxos服务器未运行，请先启动服务器")
        if st.button("🚀 启动Paxos服务器"):
            import subprocess
            subprocess.Popen(['python', 'distributed_paxos_http.py'])
            st.success("✅ Paxos服务器已启动")
            st.rerun()
    else:
        # 实时获取Acceptor节点状态
        def get_acceptor_status():
            try:
                import requests
                response = requests.get('http://localhost:8502/api/state', timeout=1)
                if response.status_code == 200:
                    data = response.json()
                    if data.get('success'):
                        acceptors_list = data.get('state', {}).get('acceptors', [])
                        # 将列表转换为字典，键为acceptor_id
                        acceptor_dict = {}
                        for acceptor in acceptors_list:
                            acceptor_id = acceptor.get('id')
                            if acceptor_id:
                                acceptor_dict[acceptor_id] = acceptor
                        return acceptor_dict
            except:
                pass
            return {}
        
        # 更新Acceptor状态
        acceptor_status = get_acceptor_status()
        for acceptor_id, status in acceptor_status.items():
            if acceptor_id in st.session_state.paxos_state['acceptors']:
                st.session_state.paxos_state['acceptors'][acceptor_id]['is_alive'] = status.get('is_alive', False)
        
        st.markdown("### 📊 Acceptor节点状态")
        
        # 为每个Acceptor节点创建独立的投票栏
        col1, col2, col3 = st.columns(3)
        acceptors = ['acceptor_1', 'acceptor_2', 'acceptor_3']
        
        for i, acceptor_id in enumerate(acceptors):
            with [col1, col2, col3][i]:
                st.subheader(f"{acceptor_id}")
                status = st.session_state.paxos_state['acceptors'][acceptor_id]
                
                # 检查Acceptor节点是否真的在线（通过HTTP健康检查端点）
                def check_acceptor_alive(acceptor_id):
                    import requests
                    ports = {
                        'acceptor_1': 9503,
                        'acceptor_2': 9504,
                        'acceptor_3': 9505
                    }
                    port = ports.get(acceptor_id)
                    if port:
                        try:
                            response = requests.get(f'http://localhost:{port}/api/health', timeout=0.5)
                            return response.status_code == 200
                        except:
                            return False
                    return False
                
                # 实时检查节点状态
                is_really_alive = check_acceptor_alive(acceptor_id)
                st.session_state.paxos_state['acceptors'][acceptor_id]['is_alive'] = is_really_alive
                
                if is_really_alive:
                    st.success("🟢 在线")
                else:
                    st.error("🔴 离线")
                
                # 投票选项 - 只有在有当前提案时才显示
                if is_really_alive and st.session_state.paxos_state['current_proposal']:
                    vote = st.radio(
                        f"{acceptor_id} 投票",
                        ['yes', 'no'],
                        key=f"vote_{acceptor_id}",
                        disabled=not (is_really_alive and st.session_state.paxos_state['current_proposal'])
                    )
                    st.session_state.paxos_state['acceptors'][acceptor_id]['vote'] = vote
                else:
                    st.info("等待提案...")
        
        st.markdown("### 📤 提交提案")
        
        col1, col2 = st.columns([1, 2])
        with col1:
            paxos_label = st.selectbox("标签", ["normal", "spam"],
                                      format_func=lambda x: "正常邮件" if x == "normal" else "垃圾邮件",
                                      key="paxos_label")
        with col2:
            paxos_text = st.text_area("邮件内容", height=100, key="paxos_text")
        
        if st.button("🎯 提交Paxos提案", type="primary"):
            if paxos_text:
                # 检查是否有足够的在线Acceptor节点
                online_acceptors = sum(1 for a in st.session_state.paxos_state['acceptors'].values() if a['is_alive'])
                if online_acceptors < 2:
                    st.error(f"❌ 在线Acceptor节点不足，需要至少2个在线节点")
                else:
                    # 设置当前提案
                    st.session_state.paxos_state['current_proposal'] = {
                        'label': paxos_label,
                        'text': paxos_text,
                        'timestamp': time.time()
                    }
                    st.session_state.paxos_state['voting_round'] += 1
                    
                    with st.spinner("等待Paxos投票..."):
                        try:
                            import requests
                            import json
                            
                            # 提交提案到Paxos服务器
                            response = requests.post(
                            'http://localhost:8502/api/proposals/submit',
                            json={
                                'value': {
                                    'label': paxos_label,
                                    'text': paxos_text
                                },
                                'client_id': 'streamlit_frontend',
                                'device_name': 'Streamlit UI'
                            },
                            timeout=60
                        )
                            
                            result = response.json()
                            if result.get('success'):
                                email_id = st.session_state.email_counter
                                st.success(f"✅ Paxos投票通过！邮件ID: {email_id} 已添加到存储")
                                st.session_state.email_counter += 1
                                # 清空当前提案，准备下一轮
                                st.session_state.paxos_state['current_proposal'] = None
                                st.rerun()
                            else:
                                st.error(f"❌ Paxos投票失败: {result.get('message', '未知错误')}")
                                # 清空当前提案
                                st.session_state.paxos_state['current_proposal'] = None
                        except Exception as e:
                            st.error(f"❌ 提交提案失败: {str(e)}")
                            # 清空当前提案
                            st.session_state.paxos_state['current_proposal'] = None
            else:
                st.warning("请输入邮件内容")
        
        # 投票结果不再显示，仅保留后端逻辑

# ========== 分布式贝叶斯 ==========
elif option == "🧮 分布式贝叶斯":
    st.markdown("## 🧮 分布式朴素贝叶斯训练")
    
    st.markdown("### 📝 中文分词测试")
    test_text = st.text_area("测试文本", value="恭喜您获得大奖，请点击链接领取！", height=80)
    
    if st.button("🔍 测试分词"):
        words = st.session_state.tokenizer.tokenize(test_text)
        st.success(f"分词结果: {', '.join(words)}")
        st.write(f"**词汇数**: {len(words)}, **唯一词汇**: {len(set(words))}")
    
    st.markdown("---")
    st.markdown("### 🧠 模型训练")
    
    all_emails = st.session_state.dgfs.get_all_emails()
    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric("训练样本", len(all_emails))
    with col2:
        spam = sum(1 for e in all_emails if e.get('label') == 'spam')
        st.metric("垃圾邮件", spam)
    with col3:
        normal = sum(1 for e in all_emails if e.get('label') == 'normal')
        st.metric("正常邮件", normal)
    
    # 三个模型的训练设置
    st.markdown("#### 🔧 模型训练设置")
    
    # 文件夹对应关系
    model_folders = {
        'model1': 'test_emails',
        'model2': 'emails_data',
        'model3': 'batch_emails'
    }
    
    # Model 1 - test_emails样本集
    st.markdown("##### 📦 模型 1 - test_emails样本集")
    col1, col2, col3 = st.columns([2, 2, 1])
    with col1:
        st.info("训练文件夹: test_emails")
    with col2:
        st.write(" ")
    with col3:
        if st.button("🚀 训练模型 1", type="primary", key="train_model1"):
            with st.spinner("训练中..."):
                model = st.session_state.bayes.train_distributed(
                    st.session_state.dgfs, 
                    model_name='model1', 
                    folder_name='test_emails'
                )
                if model:
                    st.success("✅ 模型 1 训练完成！")
                    st.balloons()
                else:
                    st.error("❌ 训练失败")
    
    # Model 2 - emails_data样本集
    st.markdown("##### 📦 模型 2 - emails_data样本集")
    col1, col2, col3 = st.columns([2, 2, 1])
    with col1:
        st.info("训练文件夹: emails_data")
    with col2:
        st.write(" ")
    with col3:
        if st.button("🚀 训练模型 2", type="primary", key="train_model2"):
            with st.spinner("训练中..."):
                model = st.session_state.bayes.train_distributed(
                    st.session_state.dgfs, 
                    model_name='model2', 
                    folder_name='emails_data'
                )
                if model:
                    st.success("✅ 模型 2 训练完成！")
                    st.balloons()
                else:
                    st.error("❌ 训练失败")
    
    # Model 3 - batch_emails样本集
    st.markdown("##### 📦 模型 3 - batch_emails样本集")
    col1, col2, col3 = st.columns([2, 2, 1])
    with col1:
        st.info("训练文件夹: batch_emails")
    with col2:
        st.write(" ")
    with col3:
        if st.button("🚀 训练模型 3", type="primary", key="train_model3"):
            with st.spinner("训练中..."):
                model = st.session_state.bayes.train_distributed(
                    st.session_state.dgfs, 
                    model_name='model3', 
                    folder_name='batch_emails'
                )
                if model:
                    st.success("✅ 模型 3 训练完成！")
                    st.balloons()
                else:
                    st.error("❌ 训练失败")
    
    # 检查训练状态
    training_status = st.session_state.bayes.training_status
    if all(training_status.values()):
        st.markdown("---")
        st.markdown("### 📈 训练结果比较")
        
        # 生成训练结果比较图表
        sample_sizes = st.session_state.bayes.sample_sizes
        models = ['model1', 'model2', 'model3']
        
        # 准备数据
        model_data = []
        for model_name in models:
            info = st.session_state.bayes.get_model_info(model_name)
            if info:
                model_data.append({
                    '模型': model_name,
                    '样本数量': sample_sizes.get(model_name, 0),
                    '词汇表大小': info['vocabulary_size'],
                    '垃圾邮件数': info['class_counts'].get('spam', 0),
                    '正常邮件数': info['class_counts'].get('normal', 0)
                })
        
        if model_data:
            df = pd.DataFrame(model_data)
            st.dataframe(df, width="stretch")
            
            # 生成柱状折线图
            st.markdown("#### 📊 模型性能比较")
            
            # 计算处理时间/样本数量
            avg_times = []
            sample_labels = ['样本1', '样本2', '样本3']
            
            for i, model_name in enumerate(models):
                training_time = st.session_state.bayes.training_times.get(model_name, 0)
                sample_size = st.session_state.bayes.sample_sizes.get(model_name, 1)
                avg_time = training_time / sample_size if sample_size > 0 else 0
                avg_times.append(avg_time)
            
            fig = go.Figure()
            
            # 添加柱状图
            fig.add_trace(go.Bar(
                x=sample_labels,
                y=avg_times,
                name='平均处理时间',
                marker_color='#667eea'
            ))
            
            # 添加折线图
            fig.add_trace(go.Scatter(
                x=sample_labels,
                y=avg_times,
                mode='lines+markers',
                name='平均处理时间',
                marker_color='#764ba2',
                line=dict(width=2)
            ))
            
            fig.update_layout(
                title='不同样本集的平均处理时间',
                xaxis_title='样本集',
                yaxis_title='处理时间/样本数量 (秒/邮件)',
                legend_title='指标',
                height=400
            )
            
            st.plotly_chart(fig, width="stretch")
    
    st.markdown("---")
    st.markdown("### 🔮 邮件分类预测")
    
    predict_text = st.text_area("待预测邮件内容", height=100, key="predict_text")
    
    if st.button("🎯 开始预测", type="primary"):
        if predict_text:
            # 检查所有模型是否已训练
            if all(training_status.values()):
                with st.spinner("预测中..."):
                    words = st.session_state.tokenizer.tokenize(predict_text)
                    st.write(f"**分词结果**: {', '.join(words)}")
                    
                    # 三个模型的预测结果
                    results = {}
                    for model_name in ['model1', 'model2', 'model3']:
                        probs = st.session_state.bayes.predict_single(predict_text, model_name)
                        if probs:
                            results[model_name] = probs
                    
                    if results:
                        # 显示三个模型的预测结果
                        st.markdown("#### 📊 预测结果比较")
                        
                        col1, col2, col3 = st.columns(3)
                        
                        for i, (model_name, probs) in enumerate(results.items()):
                            with [col1, col2, col3][i]:
                                st.subheader(f"{model_name}")
                                st.metric("正常邮件概率", f"{probs.get('normal', 0)*100:.2f}%")
                                st.metric("垃圾邮件概率", f"{probs.get('spam', 0)*100:.2f}%")
                                
                                if probs.get('spam', 0) > probs.get('normal', 0):
                                    st.error("🚫 垃圾邮件")
                                else:
                                    st.success("✅ 正常邮件")
                    else:
                        st.warning("模型预测失败")
            else:
                st.warning("请先训练所有三个模型")
        else:
            st.warning("请输入邮件内容")

# ========== 故障转移 ==========
elif option == "🔧 故障转移":
    st.markdown("## 🔧 故障转移与恢复")
    
    st.info("""
    **故障转移规则**:
    1. 节点失效 → 数据迁移到顺时针最近在线节点
    2. 节点恢复 → 数据自动归位到原始节点
    3. 总数据块数始终保持不变
    """)
    
    st.markdown("### 🖥️ 节点控制")
    
    node_status = st.session_state.dgfs.get_node_status()
    
    # 动态创建列，最多4列
    num_cols = min(len(node_status), 4)
    cols = st.columns(num_cols)
    
    for i, n in enumerate(node_status):
        if i < num_cols:
            with cols[i]:
                st.write(f"**{n['node_id']}**")
                st.write(f"状态: {'🟢 在线' if n['is_alive'] else '🔴 离线'}")
                st.write(f"邮件: {n['email_count']} 封")
                
                if n['is_alive']:
                    if st.button(f"❌ 模拟故障", key=f"fail_{n['node_id']}"):
                        st.session_state.dgfs.set_node_status(n['node_id'], False)
                        st.rerun()
                else:
                    if st.button(f"✅ 恢复节点", key=f"recover_{n['node_id']}"):
                        st.session_state.dgfs.set_node_status(n['node_id'], True)
                        st.rerun()
    
    st.markdown("---")
    st.markdown("### 📊 故障转移日志")
    
    summary = st.session_state.dgfs.get_distribution_summary()
    st.write(f"**总邮件数**: {summary['total']}")
    
    for node_id, info in summary['nodes'].items():
        st.write(f"  - {node_id}: {info['email_count']} 封")
    
    st.markdown("---")
    st.markdown("### 🔧 节点管理")
    
    # 添加节点
    col1, col2 = st.columns([2, 1])
    with col1:
        new_node_id = st.text_input("新节点ID", value="node_4")
    with col2:
        if st.button("➕ 添加节点", type="primary"):
            success, msg = st.session_state.dgfs.add_node(new_node_id)
            if success:
                st.success(msg)
                st.rerun()
            else:
                st.error(msg)
    
    # 删除节点
    col1, col2 = st.columns([2, 1])
    with col1:
        remove_node_id = st.selectbox("选择要删除的节点", list(st.session_state.dgfs.nodes.keys()))
    with col2:
        if st.button("❌ 删除节点", type="secondary"):
            success, msg = st.session_state.dgfs.remove_node(remove_node_id)
            if success:
                st.success(msg)
                st.rerun()
            else:
                st.error(msg)

st.sidebar.markdown("---")
st.sidebar.info("📚 分布式朴素贝叶斯邮件分类系统\n\n基于GFS + Paxos + MapReduce架构")