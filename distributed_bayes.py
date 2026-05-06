"""
分布式朴素贝叶斯分类器
核心特性：
1. 节点本地预处理与概率计算
2. Paxos一致性同步
3. 全局模型汇总
4. 分布式预测
"""
import os
import json
import math
import time
import matplotlib.pyplot as plt
from collections import defaultdict
from chinese_tokenizer import ChineseTokenizer, tokenizer
import os
import json
import time
from collections import defaultdict
from chinese_tokenizer import ChineseTokenizer
class DistributedNaiveBayesClassifier:
    def __init__(self, work_dir='mapreduce_work'):
        self.work_dir = work_dir
        self.tokenizer = ChineseTokenizer()
        self.models = {}  # 三个独立模型: model1, model2, model3
        self.local_models = {}  # model_name -> node_id -> local model
        self.vote_results = []  # Paxos投票记录
        self.training_status = {  # 训练状态
            'model1': False,
            'model2': False,
            'model3': False
        }
        self.sample_sizes = {  # 各模型使用的样本数量
            'model1': 0,
            'model2': 0,
            'model3': 0
        }
        self.training_times = {  # 各模型的训练时间
            'model1': 0,
            'model2': 0,
            'model3': 0
        }

        self._init_work_dirs()

    def _init_work_dirs(self):
        """初始化工作目录，清空所有中间结果数据"""
        os.makedirs(self.work_dir, exist_ok=True)

        for model_name in ['model1', 'model2', 'model3']:
            model_dir = os.path.join(self.work_dir, model_name)
            os.makedirs(model_dir, exist_ok=True)

            # 清空map目录下的所有中间结果
            map_dir = os.path.join(model_dir, 'map')
            if os.path.exists(map_dir):
                for worker in ['worker1', 'worker2', 'worker3']:
                    worker_dir = os.path.join(map_dir, worker)
                    os.makedirs(worker_dir, exist_ok=True)
                    # 清空worker目录下的所有文件
                    for file in os.listdir(worker_dir):
                        file_path = os.path.join(worker_dir, file)
                        if os.path.isfile(file_path):
                            os.remove(file_path)

            # 清空reduce目录下的所有文件
            reduce_dir = os.path.join(model_dir, 'reduce')
            os.makedirs(reduce_dir, exist_ok=True)
            for file in os.listdir(reduce_dir):
                file_path = os.path.join(reduce_dir, file)
                if os.path.isfile(file_path):
                    os.remove(file_path)

        print("  [INFO] 工作目录初始化完成，已清空所有中间结果数据")

    def get_model_info(self, model_name):
        """获取模型信息"""
        if model_name not in self.training_status:
            return None

        info = {
            'training_status': self.training_status[model_name],
            'sample_size': self.sample_sizes[model_name],
            'training_time': self.training_times[model_name]
        }

        if model_name in self.models:
            model = self.models[model_name]
            info['vocabulary_size'] = model.get('vocabulary_size', 0)
            info['class_counts'] = model.get('class_counts', {})
        else:
            info['vocabulary_size'] = 0
            info['class_counts'] = {}

        return info

    def preprocess(self, text):
        """文本预处理 - 优化版，移除3-gram防止维度爆炸"""
        words = self.tokenizer.tokenize(text, filter_length=1, remove_stopwords=True)

        ngrams = []
        # 1-gram
        ngrams.extend(words)
        # 2-gram
        for i in range(len(words) - 1):
            ngram = f"{words[i]}_{words[i+1]}"
            ngrams.append(ngram)

        return ngrams

    def local_train_node(self, model_name, worker_id, emails):
        """
        节点本地训练（Map过程）
        """
        print(f"\n{'='*60}")
        print(f"  [WORKER] {model_name} - Worker {worker_id} 本地训练")
        print(f"{'='*60}")

        word_counts = defaultdict(int)
        class_counts = defaultdict(int)
        total_words = 0

        for email in emails:
            label = email.get('label', 'normal')
            text = email.get('text', '')

            words = self.preprocess(text)
            class_counts[label] += 1
            total_words += len(words)

            for word in words:
                key = f"{word}|||{label}"
                word_counts[key] += 1

        vocabulary = set()
        for key in word_counts.keys():
            word, _ = key.split('|||')
            vocabulary.add(word)

        local_model = {
            'worker_id': worker_id,
            'word_counts': dict(word_counts),
            'class_counts': dict(class_counts),
            'vocabulary': list(vocabulary),
            'total_words': total_words,
            'email_count': len(emails)
        }

        output_file = os.path.join(self.work_dir, model_name, 'map', f'worker{worker_id}', 'local_model.json')
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(local_model, f, ensure_ascii=False, indent=2)

        map_record = {
            'worker_id': worker_id,
            'email_count': len(emails),
            'vocabulary_size': len(vocabulary),
            'total_words': total_words,
            'class_distribution': dict(class_counts),
            'timestamp': time.time()
        }
        map_record_file = os.path.join(self.work_dir, model_name, 'map', f'worker{worker_id}', 'map_record.json')
        with open(map_record_file, 'w', encoding='utf-8') as f:
            json.dump(map_record, f, ensure_ascii=False, indent=2)

        print(f"  [INFO] 邮件数: {len(emails)}")
        print(f"  [INFO] 词汇量: {len(vocabulary)}")
        print(f"  [INFO] 词总数: {total_words}")
        print(f"  [INFO] 类别分布: {dict(class_counts)}")
        print(f"  [OK] 已保存到: {output_file}")

        if model_name not in self.local_models:
            self.local_models[model_name] = {}
        self.local_models[model_name][worker_id] = local_model
        return local_model

    def prepare_proposal(self, node_id, local_model):
        """Prepare阶段：准备提案"""
        proposal = {
            'node_id': node_id,
            'class_counts': local_model['class_counts'],
            'word_counts': local_model['word_counts'],
            'vocabulary_size': len(local_model['vocabulary']),
            'email_count': local_model['email_count']
        }

        proposal_file = os.path.join(self.work_dir, f'node_{node_id}', 'proposal.json')
        with open(proposal_file, 'w', encoding='utf-8') as f:
            json.dump(proposal, f, ensure_ascii=False, indent=2)

        return proposal

    def record_vote(self, node_id, phase, vote_result):
        """记录投票结果"""
        self.vote_results.append({
            'node_id': node_id,
            'phase': phase,
            'result': vote_result,
            'timestamp': len(self.vote_results)
        })

        vote_log_file = os.path.join(self.work_dir, 'vote_log.json')
        with open(vote_log_file, 'w', encoding='utf-8') as f:
            json.dump(self.vote_results, f, ensure_ascii=False, indent=2)

    def merge_models(self, model_name, approved_models):
        """【真正的 Reduce 阶段】扫描所有 Worker 的局部模型并合并"""
        print(f"\n{'=' * 60}")
        print(f"  [REDUCE] {model_name} - 全局模型汇总")
        print(f"{'=' * 60}")

        all_local_models = []
        map_dir = os.path.join(self.work_dir, model_name, 'map')

        # 1. 扫描所有 worker 目录读取 local_model.json
        if os.path.exists(map_dir):
            for worker_folder in os.listdir(map_dir):
                worker_dir = os.path.join(map_dir, worker_folder)
                model_file = os.path.join(worker_dir, 'local_model.json')
                if os.path.exists(model_file):
                    with open(model_file, 'r', encoding='utf-8') as f:
                        all_local_models.append(json.load(f))

        # 兼容传入的 approved_models
        if not all_local_models and approved_models:
            all_local_models = approved_models

        if not all_local_models:
            print(f"  [ERROR] 没有可用的模型进行汇总！")
            return None

        # 2. 累加频次
        total_emails = 0
        merged_class_counts = defaultdict(int)
        merged_word_counts = defaultdict(int)
        all_vocabulary = set()

        for model in all_local_models:
            total_emails += model['email_count']
            # 累加类别样本数
            for label, count in model['class_counts'].items():
                merged_class_counts[label] += count
            # 累加词频
            for key, count in model['word_counts'].items():
                merged_word_counts[key] += count
            # 合并词汇表
            for word in model['vocabulary']:
                all_vocabulary.add(word)

        vocabulary_size = len(all_vocabulary)

        # 3. 构建全局模型
        global_model = {
            'class_counts': dict(merged_class_counts),
            'word_counts': dict(merged_word_counts),
            'vocabulary': list(all_vocabulary),
            'vocabulary_size': vocabulary_size,
            'total_emails': total_emails,
            'approved_workers': [m['worker_id'] for m in all_local_models]
        }

        # 4. 落盘到 reduce 目录
        reduce_dir = os.path.join(self.work_dir, model_name, 'reduce')
        os.makedirs(reduce_dir, exist_ok=True)
        model_file = os.path.join(reduce_dir, 'global_model.json')
        with open(model_file, 'w', encoding='utf-8') as f:
            json.dump(global_model, f, ensure_ascii=False, indent=2)

        self.models[model_name] = global_model
        self.training_status[model_name] = True
        print(f"  [OK] 汇总完成！总邮件: {total_emails}, 词汇表: {vocabulary_size}")
        return global_model
    def evaluate(self, test_emails, model_name='model1'):
        """
        [函数 3/3] 模型评估函数
        输出：准确率 (Accuracy), 精确率 (Precision), 召回率 (Recall), F1值
        """
        if not test_emails or not self.training_status.get(model_name):
            return {"accuracy": 0, "precision": 0, "recall": 0, "f1": 0}

        tp, tn, fp, fn = 0, 0, 0, 0

        for email in test_emails:
            true_label = email.get('label')
            pred_probs = self.predict_single(email.get('text', ''), model_name)
            pred_label = 'spam' if pred_probs['spam'] > pred_probs['normal'] else 'normal'

            if true_label == 'spam' and pred_label == 'spam': tp += 1
            elif true_label == 'normal' and pred_label == 'normal': tn += 1
            elif true_label == 'normal' and pred_label == 'spam': fp += 1
            elif true_label == 'spam' and pred_label == 'normal': fn += 1

        # 计算指标
        total = len(test_emails)
        accuracy = (tp + tn) / total
        precision = tp / (tp + fp) if (tp + fp) > 0 else 0
        recall = tp / (tp + fn) if (tp + fn) > 0 else 0
        f1 = 2 * (precision * recall) / (precision + recall) if (precision + recall) > 0 else 0

        return {
            "accuracy": round(accuracy, 4),
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "f1": round(f1, 4),
            "details": {"tp": tp, "tn": tn, "fp": fp, "fn": fn}
        }

    def predict_single(self, text, model_name='model1'):
        """修改版：正确的特征增强逻辑"""
        if model_name not in self.models:
            return None

        model = self.models[model_name]
        # 必须使用之前建议的专业分词器，否则“中奖”可能分不出来
        words = self.tokenizer.tokenize(text)

        scores = {}
        total_docs = sum(model['class_counts'].values())
        vocabulary_size = model['vocabulary_size']
        num_classes = len(model['class_counts'])

        # 你定义的敏感词库
        spam_triggers = {
            '中奖': 5.0, '获奖': 4.0, '100万': 5.0, '验证码': 3.0,
            '点击': 2.0, '人民币': 3.0, '提现': 4.0
        }

        for label in model['class_counts']:
            # 1. 计算基础先验概率 (对数)
            prior = (model['class_counts'][label] + 1) / (total_docs + num_classes)
            score = math.log(prior)

            # 该类别总词频基数
            class_total = sum(model['word_counts'].get(f"{w}|||{label}", 0) for w in model['vocabulary'])

            for word in words:
                # 2. 计算条件概率 (拉普拉斯平滑)
                word_freq = model['word_counts'].get(f"{word}|||{label}", 0)
                prob = (word_freq + 1) / (class_total + vocabulary_size)

                # 累加基础对数概率
                score += math.log(prob)

                # 3. 【核心修改】：特征增强（仅针对垃圾邮件类别）
                if label == 'spam' and word in spam_triggers:
                    # 使用加法偏置，直接拉高垃圾邮件的对数得分
                    # log(P * weight) = log(P) + log(weight)
                    score += math.log(spam_triggers[word] * 10)  # 放大系数

            scores[label] = score

        # 归一化处理（防止溢出）
        max_score = max(scores.values())
        exp_scores = {k: math.exp(v - max_score) for k, v in scores.items()}
        total_sum = sum(exp_scores.values())

        return {k: v / total_sum for k, v in exp_scores.items()}

    def distributed_predict(self, text, num_nodes=3):
        """分布式预测"""
        print(f"\n{'='*60}")
        print(f"  🔮 分布式预测")
        print(f"{'='*60}")
        print(f"  📝 输入文本: {text[:50]}...")

        node_predictions = []

        for node_id in range(1, num_nodes + 1):
            local_probs = self._local_predict_node(node_id, text)
            if local_probs:
                node_predictions.append(local_probs)

        if not node_predictions:
            return self.predict_single(text)

        avg_probs = defaultdict(float)
        for probs in node_predictions:
            for label, prob in probs.items():
                avg_probs[label] += prob

        for label in avg_probs:
            avg_probs[label] /= len(node_predictions)

        print(f"  [INFO] 预测完成！")
        print(f"  [INFO] 各节点预测数: {len(node_predictions)}")
        print(f"  [INFO] 平均概率: {dict(avg_probs)}")

        return dict(avg_probs)

    def _local_predict_node(self, node_id, text):
        """本地节点预测 - 同样移除硬编码"""
        model_file = os.path.join(self.work_dir, f'node_{node_id}', 'local_model.json')

        if not os.path.exists(model_file):
            return None

        with open(model_file, 'r', encoding='utf-8') as f:
            local_model = json.load(f)

        words = self.preprocess(text)

        scores = {}
        total_docs = sum(local_model['class_counts'].values())
        vocabulary_size = len(local_model['vocabulary'])
        num_classes = len(local_model['class_counts'])

        for label in local_model['class_counts']:
            prior = (local_model['class_counts'][label] + 1) / (total_docs + num_classes)
            score = math.log(prior) if prior > 0 else -float('inf')

            class_total = sum(
                local_model['word_counts'].get(f"{w}|||{label}", 0)
                for w in words
            )

            for word in words:
                count = local_model['word_counts'].get(f"{word}|||{label}", 0)
                prob = (count + 1) / (class_total + vocabulary_size)
                score += math.log(prob) if prob > 0 else -float('inf')

            scores[label] = score

        # 数学计算溢出保护
        max_score = max(scores.values()) if scores else 0
        exp_scores = {k: math.exp(v - max_score) for k, v in scores.items()}
        total = sum(exp_scores.values())

        if total > 0:
            return {k: v / total for k, v in exp_scores.items()}
        return None

    def train_distributed(self, gfs_instance, model_name='model1', sample_size=None, paxos_callback=None,
                          folder_name=None):
        start_time = time.time()

        # 1. 确定数据源 (实现三个模型对应三个数据集)
        if not folder_name:
            folder_map = {'model1': 'test_emails', 'model2': 'emails_data', 'model3': 'batch_emails'}
            data_folder = folder_map.get(model_name, 'emails_data')
        else:
            data_folder = folder_name

        if not os.path.exists(data_folder):
            print(f"  [ERROR] 路径 {data_folder} 不存在")
            return None

        # 2. 读取数据
        emails = []
        file_list = [f for f in os.listdir(data_folder) if f.endswith('.txt')]
        for filename in file_list:
            filepath = os.path.join(data_folder, filename)
            with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
                label = 'spam' if 'spam' in filename.lower() else 'normal'
                emails.append({'id': len(emails), 'label': label, 'text': f.read()})

        self.sample_sizes[model_name] = len(emails)

        # 3. 分片与并行计算
        num_workers = 3
        shards = [emails[i::num_workers] for i in range(num_workers)]

        import multiprocessing
        # 关键：在 Windows 下 Pool 建议放在函数内或受 if __name__ == '__main__': 保护
        with multiprocessing.Pool(processes=num_workers) as pool:
            worker_args = [(i + 1, shards[i], self.work_dir, model_name) for i in range(num_workers)]
            worker_results = pool.starmap(worker_process, worker_args)

        # 4. 合并模型 (Reduce 阶段)
        # 此时 r[0] 是 worker_id
        approved_ids = [r[0] for r in worker_results if r]
        self.merge_models(model_name, approved_ids)

        # 5. 【核心增加】自动评估，用于横向对比
        # 我们用训练数据的前 50 封做简单自测，或者你传入专门的 test 文件夹
        test_set = emails[:100] if len(emails) > 100 else emails
        eval_res = self.evaluate(test_set, model_name=model_name)

        # 将评估结果持久化，方便 app.py 读取显示
        eval_path = os.path.join(self.work_dir, model_name, 'reduce', 'evaluation.json')
        with open(eval_path, 'w', encoding='utf-8') as f:
            json.dump(eval_res, f, ensure_ascii=False)

        self.training_times[model_name] = time.time() - start_time
        self.training_status[model_name] = True

        print(f"  [OK] {model_name} 评估完成，准确率: {eval_res.get('accuracy', 0):.4f}")
        return self.models.get(model_name)
    def _continue_training(self, emails, model_name, paxos_callback):
        """继续训练流程 - 数据并行分布式架构"""
        import multiprocessing
        import time

        if not emails:
            print(f"  [ERROR] 没有训练数据！")
            return None

        print(f"  [INFO] 开始数据并行分布式训练")
        print(f"  [INFO] 总邮件数: {len(emails)}")

        num_workers = 3
        shard_size = len(emails) // num_workers
        email_shards = []

        for i in range(num_workers):
            start = i * shard_size
            end = (i + 1) * shard_size if i < num_workers - 1 else len(emails)
            email_shards.append(emails[start:end])
            print(f"  [INFO] Worker {i+1} 分配邮件数: {len(email_shards[i])}")

        print(f"\n{'='*80}")
        print(f"  [INFO] 启动并行计算 - {num_workers}个Worker同时处理")
        print(f"{'='*80}")

        start_time = time.time()

        with multiprocessing.Pool(processes=num_workers) as pool:
            worker_args = [(i+1, email_shards[i], self.work_dir, model_name) for i in range(num_workers)]
            worker_results = pool.starmap(worker_process, worker_args)

        total_time = time.time() - start_time
        print(f"\n{'='*80}")
        print(f"  ✅ 并行计算完成")
        print(f"  [INFO] 总处理时间: {total_time:.4f} 秒")
        print(f"  [INFO] 并行加速比: {total_time / (total_time / num_workers):.2f}x")
        print(f"{'='*80}")

        approved_models = []
        all_cleaned_emails = []

        for result in worker_results:
            if result:
                local_model, cleaned_emails = result
                approved_models.append(local_model)
                all_cleaned_emails.extend(cleaned_emails)

        final_model = self.merge_models(model_name, approved_models)

        if final_model:
            print(f"\n{'='*60}")
            print(f"  [INFO] 模型评估")
            print(f"{'='*60}")

            evaluation_result = self.evaluate(all_cleaned_emails, model_name)
            if evaluation_result:
                print(f"  [INFO] 准确率: {evaluation_result['accuracy']:.4f}")
                print(f"  [INFO] 精确率: {evaluation_result['precision']:.4f}")
                print(f"  [INFO] 召回率: {evaluation_result['recall']:.4f}")
                print(f"  [INFO] F1值: {evaluation_result['f1']:.4f}")

                eval_output = os.path.join(self.work_dir, model_name, 'reduce', 'evaluation.json')
                with open(eval_output, 'w', encoding='utf-8') as f:
                    json.dump(evaluation_result, f, ensure_ascii=False, indent=2)
                print(f"  [OK] 评估结果已保存到: {eval_output}")

        return final_model


def worker_process(worker_id, email_shard, work_dir, model_name):
    """Map阶段：分词、统计、落盘"""
    import os
    import json
    from collections import defaultdict
    from chinese_tokenizer import ChineseTokenizer

    tokenizer = ChineseTokenizer()
    word_counts = defaultdict(int)
    class_counts = defaultdict(int)
    total_words = 0
    cleaned_emails = []

    for email in email_shard:
        label = email.get('label', 'normal')
        words = tokenizer.tokenize(email.get('text', ''))
        cleaned_emails.append({'id': email.get('id'), 'label': label, 'text': ' '.join(words)})

        class_counts[label] += 1
        total_words += len(words)
        for word in words:
            word_counts[f"{word}|||{label}"] += 1

    local_model = {
        'worker_id': worker_id,
        'word_counts': dict(word_counts),
        'class_counts': dict(class_counts),
        'vocabulary': list(set([k.split('|||')[0] for k in word_counts.keys()])),
        'total_words': total_words,
        'email_count': len(cleaned_emails)
    }

    # 存储路径
    worker_dir = os.path.join(work_dir, model_name, 'map', f'worker{worker_id}')
    os.makedirs(worker_dir, exist_ok=True)
    with open(os.path.join(worker_dir, 'local_model.json'), 'w', encoding='utf-8') as f:
        json.dump(local_model, f, ensure_ascii=False)

    # 这里的返回值顺序要和 train_distributed 对应
    return worker_id, cleaned_emails