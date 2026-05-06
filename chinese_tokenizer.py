import re
import os
from collections import defaultdict
from typing import List, Dict, Tuple, Optional


class ChineseTokenizer:
    """专业中文分词器 - 支持多模式分词"""
    
    def __init__(self, mode='standard'):
        """
        初始化中文分词器
        :param mode: 分词模式 ('simple' 简单模式, 'standard' 标准模式, 'precision' 精确模式)
        """
        self.mode = mode
        
        # 中文停用词表
        self.stopwords = self._load_stopwords()
        
        # 常用词性过滤（仅保留名词、动词、形容词等有意义的词）
        self.keep_pos = {
            'n',    # 名词
            'v',    # 动词  
            'a',    # 形容词
            'd',    # 副词
            'ad',   # 副形词
            'an',   # 名形词
            'vn',   # 动名词
            'ng',   # 名语素
            'b',    # 区别词
            'f',    # 方位词
            'nr',    # 人名
            'ns',    # 地名
            'nt',    # 机构团体
            'nw',    # 作品名
            'nz',    # 其他专名
        }
        
        # 尝试导入jieba（如果可用）
        self.jieba_available = False
        try:
            import jieba
            import jieba.posseg
            self.jieba = jieba
            self.jieba.posseg = jieba.posseg
            self.jieba_available = True
            # 初始化jieba
            jieba.initialize()
        except ImportError:
            print("Jieba not available, using built-in tokenizer")
    
    def _load_stopwords(self) -> set:
        """加载停用词表"""
        # 标准中文停用词
        stopwords = {
            "的", "了", "在", "是", "我", "有", "和", "就", "不", "人", "都", "一", "一个", "上", "也", "很", "到", "说", "要", "去", "你", "会", "着", "没有", "看", "好", "自己", "这", "那", "他", "来", "吧", "吗", "呢", "啊", "哦", "嗯",
            "是", "的", "之", "于", "以", "着", "得", "个", "各", "给", "跟", "和", "或", "及", "跟", "与", "与", "与", "与",
            "能", "会", "可", "可以", "能够", "能够", "能", "能够",
            "是", "有", "在", "就", "也", "都", "还", "又", "再", "已", "已经", "曾", "曾经", "刚", "刚刚", "就", "就",
            "很", "太", "真", "非常", "特别", "最", "更", "更加", "比较", "比较",
            "这", "那", "些", "些", "个", "个", "们",
            "我", "你", "他", "她", "它", "我们", "你们", "他们", "她们",
            "的", "地", "得", "地", "得", "得",
            "吗", "吧", "呢", "啊", "哦", "呀", "噢", "喔",
            "啦", "嘛", "啊",
        }
        
        # 尝试加载外部停用词文件
        stopwords_file = os.path.join(os.path.dirname(__file__), 'stopwords.txt')
        if os.path.exists(stopwords_file):
            try:
                with open(stopwords_file, 'r', encoding='utf-8') as f:
                    for line in f:
                        word = line.strip()
                        if word:
                            stopwords.add(word)
            except Exception as e:
                print(f"Warning: Could not load stopwords file: {e}")
        
        return stopwords
    
    def _clean_text(self, text: str) -> str:
        """
        文本预处理"""
        # 转小写
        text = text.lower()
        
        # 去除特殊字符
        text = re.sub(r'[^\w\s]', '', text)
        
        # 去除数字
        text = re.sub(r'\d+', '', text)
        
        # 去除多余空格
        text = re.sub(r'\s+', ' ', text).strip()
        
        return text
    
    def _simple_tokenize(self, text: str) -> List[str]:
        """简单分词（无jieba时使用）"""
        # 基于规则的简单中文分词
        words = []
        
        # 正则表达式匹配中文字符
        chinese_pattern = re.compile(r'[\u4e00-\u9fff]+')
        matches = chinese_pattern.findall(text)
        
        # 英文按空格分割
        english_parts = re.split(r'[\s\W]', text)
        
        for part in english_parts:
            if part and len(part) > 0:
                if part.isascii() and len(part) > 0:
                    words.append(part)
        
        # 中文处理：简单的单字分割（备用）
        for match in matches:
            if len(match) <= 2:
                words.append(match)
            else:
                # 简单地拆分成2字词语（保守）
                for i in range(len(match) - 1):
                    words.append(match[i:i+2])
        
        return words
    
    def tokenize(self, text: str, remove_stopwords: bool = True, 
                 filter_length: int = 2, keep_pos: Optional[List[str]] = None) -> List[str]:
        """
        专业分词函数
        :param text: 待分词文本
        :param remove_stopwords: 是否去除停用词
        :param filter_length: 过滤长度
        :param keep_pos: 保留的词性列表
        :return: 分词结果
        """
        # 文本预处理
        text = self._clean_text(text)
        
        words = []
        
        if self.jieba_available:
            try:
                if self.mode == 'precision':
                    words = list(self.jieba.cut(text, cut_all=False))
                elif self.mode == 'full':
                    words = list(self.jieba.cut(text, cut_all=True))
                else:
                    words = list(self.jieba.cut(text))
            except:
                words = self._simple_tokenize(text)
        else:
            words = self._simple_tokenize(text)
        
        # 后处理
        result = []
        for word in words:
            # 过滤
            if len(word) < filter_length:
                continue
            
            # 停用词过滤
            if remove_stopwords and word in self.stopwords:
                continue
            
            result.append(word)
        
        return result
    
    def tokenize_with_pos(self, text: str, remove_stopwords: bool = True, 
                           filter_length: int = 2) -> List[Tuple[str, str]]:
        """
        分词并获取词性
        :param text: 待分词文本
        :param remove_stopwords: 是否去除停用词
        :param filter_length: 过滤长度
        :return: (词, 词性) 列表
        """
        if not self.jieba_available:
            words = self.tokenize(text, remove_stopwords, filter_length)
            return [(word, 'x') for word in words]
        
        words_with_pos = []
        
        try:
            pairs = self.jieba.posseg.cut(text)
            for word, pos in pairs:
                if len(word) < filter_length:
                    continue
                if remove_stopwords and word in self.stopwords:
                    continue
                
                words_with_pos.append((word, pos))
        except:
            words = self.tokenize(text, remove_stopwords, filter_length)
            words_with_pos = [(word, 'x') for word in words]
        
        return words_with_pos
    
    def get_word_counts(self, texts: List[Tuple[str, str]]) -> Dict[Tuple[str, str], int]:
        """
        统计词频
        :param texts: 文本列表 [(text, label)]
        :return: 词频统计 {(word, label): count
        """
        counts = defaultdict(int)
        
        for text, label in texts:
            words = self.tokenize(text)
            for word in words:
                counts[(word, label)] += 1
        
        return counts
    
    def get_vocabulary(self, texts: List[Tuple[str, str]]) -> set:
        """
        获取词汇表
        :param texts: 文本列表 [(text, label)]
        :return: 词汇集合
        """
        vocabulary = set()
        
        for text, _ in texts:
            words = self.tokenize(text)
            vocabulary.update(words)
        
        return vocabulary


class AdvancedChineseTokenizer(ChineseTokenizer):
    """高级中文分词器 - 支持多种分词策略"""
    
    def __init__(self, mode='standard'):
        super().__init__(mode)
    
    def tokenize_ngram(self, text: str, n: int = 2) -> List[str]:
        """
        n-gram分词
        :param text: 文本
        :param n: n-gram大小
        :return: n-gram结果
        """
        words = self.tokenize(text)
        ngrams = []
        
        # 单个词
        ngrams.extend(words)
        
        # n-gram
        for i in range(len(words) - n + 1):
            ngram = ' '.join(words[i:i+n])
            ngrams.append(ngram)
        
        return ngrams
    
    def get_important_words(self, text: str, top_k: int = 10) -> List[Tuple[str, int]]:
        """
        提取重要词汇
        :param text: 文本
        :param top_k: 返回数量
        :return: 重要词列表
        """
        words = self.tokenize(text)
        word_count = defaultdict(int)
        
        for word in words:
            word_count[word] += 1
        
        sorted_words = sorted(word_count.items(), 
                              key=lambda x: x[1], reverse=True)
        
        return sorted_words[:top_k]
    
    def extract_keywords(self, text: str, top_k: int = 10, 
                           use_tfidf: bool = True) -> List[str]:
        """关键词提取（简化版）"""
        words = self.get_important_words(text, top_k * 2)
        
        # 简单关键词提取：优先选择长度适中的词
        keywords = []
        for word, count in words:
            if len(word) >= 2:
                keywords.append(word)
                if len(keywords) >= top_k:
                    break
        
        return keywords


def create_tokenizer(mode='standard') -> ChineseTokenizer:
    """
    创建分词器工厂函数
    :param mode: 模式
    :return: 分词器实例
    """
    return ChineseTokenizer(mode)


# 创建全局分词器
tokenizer = create_tokenizer('standard')
