# 分布式云架构朴素贝叶斯邮件分类系统

## 系统简介

本系统是一个基于Python的分布式云架构系统，实现了以下核心功能：

- **GFS分布式存储**：4个存储节点，真实文件存储，可视化哈希环
- **Paxos一致性算法**：3个物理隔离Acceptor，两阶段手动投票（共6次输入）
- **MapReduce贝叶斯算法**：3个Worker节点，真实中间文件输出
- **故障转移机制**：节点故障自动迁移到顺时针最近节点，数据自动恢复
- **高可用性与负载均衡**：集群监控，智能负载分配

## 系统架构

```
┌─────────────────────────────────────────────────────────────┐
│                    分布式云系统                               |
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌───────────┐  ┌───────────┐  ┌───────────┐                │
│  │  Acceptor │  │  Acceptor │  │  Acceptor │                │
│  │     1     │  │     2     │  │     3     │                │
│  │  (8503)   │  │  (8504)   │  │  (8505)   │                │
│  └─────┬─────┘  └─────┬─────┘  └─────┬─────┘                │
│        └───────────────┼───────────────┘                    │
│                        ▼                                    │
│              ┌─────────────────┐                            │
│              │  Paxos Server   │                            │
│              │    (8502)       │                            │
│              └────────┬────────┘                            │
│                       │                                     │
│        ┌──────────────┼──────────────┐                      │
│        ▼              ▼              ▼                      │
│  ┌───────────┐ ┌───────────┐ ┌───────────┐ ┌───────────┐    │
│  │   Node 1  │ │   Node 2  │ │   Node 3  │ │   Node 4  │    │
│  │ storage/  │ │ storage/  │ │ storage/  │ │ storage/  │    │
│  │  node_1   │ │  node_2   │ │  node_3   │ │  node_4   │    │
│  └───────────┘ └───────────┘ └───────────┘ └───────────┘    │
│                                                             │
│  ┌─────────────────────────────────────────────┐            │
│  │           Streamlit 应用 (8501)              │            │
│  │  • 首页概览  • GFS分布式存储  • Paxos          │             │
│  │  • MapReduce  • 故障处理  • 高可用性           │            │  
│  └─────────────────────────────────────────────┘            │
└─────────────────────────────────────────────────────────────┘
```

## 快速开始

### 1.检查python环境

```bash
"Cloud_4\bat\0_step-py-version.bat"
```

### 2. 安装依赖

```bash
"Cloud_4\bat\1_step-streamlit.bat"
"Cloud_4\bat\2_step-install.bat"
```

### 3. 一键启动（推荐）

```bash
"Cloud_4\bat\5_step-启动三个Accpetor服务.bat"
```

### 4. 内网穿透

```powershell
"Cloud_4\bat\6_step-ssh_serveo.bat"
```

### 5. 访问应用

打开浏览器访问：http://localhost:8501

## 核心功能

### 1. GFS分布式存储

**功能特性**：
- 4个独立存储节点，真实文件存储
- 一致性哈希环数据分布
- 节点故障自动转移
- 节点新增/删除自动迁移

**文件位置**：`storage/node_1/` 到 `storage/node_4/`

**操作**：
1. 选择"📁 GFS分布式存储"
2. 在"文件上传"标签页输入标签和内容
3. 点击"直接存入分布式存储"

### 2. Paxos一致性算法

**功能特性**：
- 3个物理隔离的Acceptor节点
- 两阶段投票（Prepare + Accept）
- 共6次手动输入（3个Acceptor × 2阶段）
- 需要≥2票通过才能生效

**操作流程**：
1. 选择"🔐 Paxos一致性算法"
2. 输入标签和邮件内容
3. 点击"开始Paxos投票"
4. 在3个Acceptor终端中输入y或n

### 3. MapReduce贝叶斯算法

**功能特性**：
- Worker 1：数据清洗
- Worker 2：词频统计
- Worker 3：键值对生成
- 所有中间结果保存为真实文件

**文件位置**：`mapreduce_work/worker_1/` 等

**操作**：
1. 选择"🧮 MapReduce贝叶斯"
2. 点击"开始MapReduce训练"
3. 查看各Worker的中间结果

### 4. 故障转移机制

**功能特性**：
- 节点故障时数据自动迁移到顺时针最近节点
- 节点恢复时数据自动移回原节点
- 版本控制：新版本不会覆盖旧版本

**操作**：

1. 选择"🔧 故障处理与容错"
2. 点击"模拟xx崩溃"模拟故障
3. 点击"恢复xx"恢复节点

### 5. 邮件分类预测

**功能特性**：
- 基于朴素贝叶斯分类
- 实时预测概率
- 支持正常邮件/垃圾邮件分类

**操作**：
1. 选择"🧮 MapReduce贝叶斯"
2. 输入待预测的邮件内容
3. 点击"开始预测"

## 系统文件结构

```
Cloud_4/
├── storage/                          # 分布式存储
│   ├── node_1/                      # 节点1存储
│   │   └── email_*.json             # 邮件文件
│   ├── node_2/
│   ├── node_3/
│   ├── node_4/
│   └── system_state.json             # 系统状态
│
├── mapreduce_work/                  # MapReduce工作区
│   ├── worker_1/
│   │   └── cleaned_data.json        # 清洗后的数据
│   ├── worker_2/
│   │   └── word_counts.json         # 词频统计
│   ├── worker_3/
│   │   └── kv_pairs.json           # 键值对
│   └── model_*.json                # 训练好的模型
│
├── app.py                           # Streamlit主应用
├── acceptor_node.py                  # Acceptor节点
├── mapreduce_bayes.py               # MapReduce贝叶斯
├── chinese_tokenizer				#中文分词词
├── initialize_system.py              # 系统初始化
├── real_gfs.py                       # 真实GFS实现
├── real_mapreduce.py                 # 真实MapReduce实现
├── gfs.py                           # GFS分布式存储
├── physical_paxos_server.py          # Paxos服务器
├── paxos.py                          # Paxos算法
├── START_SYSTEM.bat                  # 一键启动脚本
├── requirements.txt                   # 依赖列表
└── README.md                         # 本文档
```





## 故障模拟场景

### 场景1：节点故障
1. Node 1发生故障
2. Node 1的数据自动迁移到Node 2
3. 查看storage/node_2/，确认数据已迁移

### 场景2：节点恢复
1. Node 1恢复上线
2. 数据从备份移回Node 1
3. 查看storage/node_1/，确认数据已恢复

### 场景3：Paxos投票
1. 提交提案"邮件内容"
2. 3个Acceptor各输入2次y/n
3. 提案通过后，数据真实写入存储

## 技术栈

- **后端**：Python 3.10+
- **可视化**：Streamlit + Plotly
- **算法**：Paxos + MapReduce + Naive Bayes
- **存储**：JSON文件（真实文件存储）
- **并发**：Socket + Threading

## 注意事项

1. **首次运行**：需要先运行 `python initialize_system.py`
2. **Paxos投票**：每个提案需要6次输入（3个Acceptor × 2阶段）
3. **手动模式**：Acceptor需要使用 `--manual` 参数
4. **端口占用**：确保8501-8505端口未被占用
5. **数据持久化**：系统重启后数据保持在storage文件夹中

## 常见问题

**Q: 初始化失败？**
A: 检查Python版本，确保3.8+

**Q: Acceptor连接失败？**
A: 确保3个Acceptor都在运行

**Q: 预测失败？**
A: 需要先训练模型

**Q: 端口被占用？**
A: 使用 `--server.port` 指定其他端口

## 依赖说明

```
streamlit
pandas
numpy
plotly
psutil
redis
flask
matplotlib
jieba
```

## 版本信息

- **版本**：v2.0
- **更新日期**：2026-04-21
- **开发环境**：Windows 11 / Python 3.10+
- **IDE**：Visual Studio Code
